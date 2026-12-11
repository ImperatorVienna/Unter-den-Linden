use crate::request::{valid_messages_provider_block, CodecError};
use crate::{OutputEvent, ReasoningContinuation, TextProtocol, Usage};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};

const MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;

#[derive(Default)]
struct SseParser {
    pending: Vec<u8>,
    data: Vec<String>,
    event: Option<String>,
}

struct Frame {
    event: Option<String>,
    data: String,
}

impl SseParser {
    fn push(&mut self, bytes: &[u8]) -> Result<Vec<Frame>, CodecError> {
        if self.pending.len().saturating_add(bytes.len()) > MAX_FRAME_BYTES {
            return Err(CodecError::StreamTooLarge);
        }
        self.pending.extend_from_slice(bytes);
        let mut frames = Vec::new();
        while let Some(pos) = self.pending.iter().position(|byte| *byte == b'\n') {
            let mut line = self.pending.drain(..=pos).collect::<Vec<_>>();
            line.pop();
            if line.last() == Some(&b'\r') {
                line.pop();
            }
            let line = std::str::from_utf8(&line)
                .map_err(|_| CodecError::InvalidEvent("SSE line is not UTF-8"))?;
            if line.is_empty() {
                if !self.data.is_empty() {
                    frames.push(Frame {
                        event: self.event.take(),
                        data: self.data.join("\n"),
                    });
                    self.data.clear();
                } else {
                    self.event = None;
                }
                continue;
            }
            if line.starts_with(':') {
                continue;
            }
            let (field, value) = line.split_once(':').unwrap_or((line, ""));
            let value = value.strip_prefix(' ').unwrap_or(value);
            match field {
                "data" => self.data.push(value.to_owned()),
                "event" => self.event = Some(value.to_owned()),
                _ => {}
            }
            if self.data.iter().map(String::len).sum::<usize>() > MAX_FRAME_BYTES {
                return Err(CodecError::StreamTooLarge);
            }
        }
        Ok(frames)
    }

    fn finish(&mut self) -> Result<Vec<Frame>, CodecError> {
        if !self.pending.is_empty() {
            let remaining = std::mem::take(&mut self.pending);
            let mut bytes = remaining;
            bytes.push(b'\n');
            let mut frames = self.push(&bytes)?;
            if !self.data.is_empty() {
                frames.push(Frame {
                    event: self.event.take(),
                    data: self.data.join("\n"),
                });
                self.data.clear();
            }
            return Ok(frames);
        }
        if self.data.is_empty() {
            Ok(Vec::new())
        } else {
            let frame = Frame {
                event: self.event.take(),
                data: self.data.join("\n"),
            };
            self.data.clear();
            Ok(vec![frame])
        }
    }
}

#[derive(Default)]
struct ToolAccum {
    id: Option<String>,
    name: Option<String>,
    arguments: String,
    ui_started: bool,
    ui_emitted_bytes: usize,
}

#[derive(Default)]
struct ChatState {
    text_open: bool,
    reasoning_open: bool,
    tools: BTreeMap<usize, ToolAccum>,
    finish_reason: Option<String>,
    usage: Option<Usage>,
}

#[derive(Default)]
struct PendingResponseTool {
    call: ToolAccum,
    item_id: Option<String>,
    output_index: Option<u64>,
    added: bool,
    ambiguous: bool,
}

struct EmittedResponseTool {
    item_id: Option<String>,
    output_index: Option<u64>,
    name: String,
    input: Value,
}

#[derive(Default)]
struct ResponsesState {
    text_open: HashMap<String, bool>,
    text_done: HashSet<String>,
    reasoning_open: HashMap<String, bool>,
    reasoning_done: HashSet<String>,
    reasoning_pending: HashSet<String>,
    reasoning_final_text: HashMap<String, String>,
    tools: HashMap<String, PendingResponseTool>,
    emitted_tools: HashMap<String, EmittedResponseTool>,
    tool_seen: bool,
}

enum MessageBlock {
    Text,
    Reasoning {
        signature: Option<String>,
    },
    RedactedThinking {
        data: String,
    },
    Tool(ToolAccum),
    Provider {
        block: Value,
        input_fragments: Option<String>,
    },
}

#[derive(Default)]
struct MessagesState {
    blocks: BTreeMap<usize, MessageBlock>,
    finish_reason: Option<String>,
    usage: Option<Usage>,
}

enum WireState {
    Chat(ChatState),
    Responses(Box<ResponsesState>),
    Messages(MessagesState),
}

/// Incrementally consumes byte chunks from one SSE response. The caller supplies
/// bytes; this type neither opens connections nor reads credentials.
pub struct StreamDecoder {
    protocol: TextProtocol,
    sse: SseParser,
    state: WireState,
    terminal: bool,
}

impl StreamDecoder {
    pub fn new(protocol: TextProtocol) -> Self {
        let state = match protocol {
            TextProtocol::ChatCompletions => WireState::Chat(ChatState::default()),
            TextProtocol::Responses => WireState::Responses(Box::default()),
            TextProtocol::Messages => WireState::Messages(MessagesState::default()),
        };
        Self {
            protocol,
            sse: SseParser::default(),
            state,
            terminal: false,
        }
    }

    pub fn push_chunk(&mut self, bytes: &[u8]) -> Result<Vec<OutputEvent>, CodecError> {
        let frames = self.sse.push(bytes)?;
        let mut result = Vec::new();
        for frame in frames {
            result.extend(self.consume(frame)?);
        }
        Ok(result)
    }

    /// Explicitly close a transport stream. A missing terminal event is an error.
    pub fn finish(mut self) -> Result<Vec<OutputEvent>, CodecError> {
        let frames = self.sse.finish()?;
        let mut result = Vec::new();
        for frame in frames {
            result.extend(self.consume(frame)?);
        }
        if !self.terminal {
            return Err(CodecError::IncompleteStream);
        }
        Ok(result)
    }

    fn consume(&mut self, frame: Frame) -> Result<Vec<OutputEvent>, CodecError> {
        if self.terminal {
            if frame.data == "[DONE]" {
                return Ok(Vec::new());
            }
            return Err(CodecError::InvalidEvent("content after terminal event"));
        }
        if frame.data == "[DONE]" {
            if self.protocol != TextProtocol::ChatCompletions {
                return Err(CodecError::InvalidEvent("unexpected DONE marker"));
            }
            self.terminal = true;
            let WireState::Chat(state) = &mut self.state else {
                unreachable!()
            };
            return complete_chat(state);
        }
        let data: Value = serde_json::from_str(&frame.data).map_err(|_| CodecError::InvalidJson)?;
        let event_type = if matches!(
            self.protocol,
            TextProtocol::Responses | TextProtocol::Messages
        ) && data.get("type").is_none()
            && !data["error"].is_null()
        {
            "error"
        } else {
            data["type"]
                .as_str()
                .or(frame.event.as_deref())
                .unwrap_or("")
        };
        if self.protocol == TextProtocol::ChatCompletions && data["error"].is_object() {
            self.terminal = true;
            let message =
                string_field(&data["error"], "message").unwrap_or("provider stream error");
            return Ok(vec![
                OutputEvent::ProviderError {
                    message: message.into(),
                },
                OutputEvent::Finish {
                    reason: "error".into(),
                    usage: None,
                },
            ]);
        }
        let events = match &mut self.state {
            WireState::Chat(state) => chat_event(state, &data)?,
            WireState::Responses(state) => responses_event(state, event_type, &data, &frame.data)?,
            WireState::Messages(state) => messages_event(state, event_type, &data)?,
        };
        self.terminal = matches!(
            event_type,
            "response.completed" | "response.incomplete" | "response.failed" | "message_stop"
        ) || (self.protocol == TextProtocol::Messages && event_type == "error")
            || (self.protocol == TextProtocol::Responses
                && matches!(event_type, "response.error" | "error"));
        Ok(events)
    }
}

fn string_field<'a>(value: &'a Value, key: &str) -> Option<&'a str> {
    value.get(key).and_then(Value::as_str)
}

fn messages_error_message(value: &Value) -> String {
    let error = &value["error"];
    let kind = string_field(error, "type").filter(|text| !text.is_empty());
    let message = string_field(error, "message").filter(|text| !text.is_empty());
    match (kind, message) {
        (Some(kind), Some(message)) => format!("{kind}: {message}"),
        (Some(kind), None) => kind.to_owned(),
        (None, Some(message)) => message.to_owned(),
        (None, None) => error
            .as_str()
            .filter(|text| !text.is_empty())
            .map(str::to_owned)
            .or_else(|| error.as_number().map(ToString::to_string))
            .unwrap_or_else(|| "Anthropic Messages stream error".into()),
    }
}

fn error_text(value: &Value) -> Option<String> {
    match value {
        Value::String(text) if !text.is_empty() => Some(text.clone()),
        Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

fn responses_error_message(value: &Value, raw_frame: &str) -> String {
    let nested = value
        .get("error")
        .filter(|error| !error.is_null())
        .or_else(|| value.pointer("/response/error"));
    let message = value.get("message").and_then(error_text).or_else(|| {
        nested.and_then(|error| {
            if error.is_string() {
                error_text(error)
            } else {
                error.get("message").and_then(error_text)
            }
        })
    });
    let code = value
        .get("code")
        .and_then(error_text)
        .or_else(|| nested.and_then(|error| error.get("code").and_then(error_text)));
    match (code, message) {
        (Some(code), Some(message)) => format!("{code}: {message}"),
        (Some(code), None) => code,
        (None, Some(message)) => message,
        (None, None) => raw_frame.to_owned(),
    }
}

fn number_field(value: &Value, key: &str) -> Option<u64> {
    value.get(key).and_then(Value::as_u64)
}

fn chat_usage(value: &Value) -> Option<Usage> {
    if value.is_null() {
        return None;
    }
    let input = number_field(value, "prompt_tokens");
    let output = number_field(value, "completion_tokens");
    let read = number_field(&value["prompt_tokens_details"], "cached_tokens")
        .or_else(|| number_field(value, "prompt_cache_hit_tokens"))
        .or_else(|| number_field(value, "cached_tokens"));
    let write = number_field(&value["prompt_tokens_details"], "cache_write_tokens")
        .or_else(|| number_field(value, "cache_created_input_tokens"));
    Some(Usage {
        input_tokens: input,
        output_tokens: output,
        non_cached_input_tokens: input
            .map(|n| n.saturating_sub(read.unwrap_or(0).saturating_add(write.unwrap_or(0)))),
        cache_read_input_tokens: read,
        cache_write_input_tokens: write,
        reasoning_tokens: number_field(&value["completion_tokens_details"], "reasoning_tokens"),
        total_tokens: number_field(value, "total_tokens")
            .or_else(|| input.zip(output).map(|(a, b)| a + b)),
    })
}

fn chat_event(state: &mut ChatState, value: &Value) -> Result<Vec<OutputEvent>, CodecError> {
    let mut events = Vec::new();
    let choice = value["choices"]
        .as_array()
        .and_then(|choices| choices.first());
    if let Some(usage) = value.get("usage").and_then(chat_usage).or_else(|| {
        choice
            .and_then(|choice| choice.get("usage"))
            .and_then(chat_usage)
    }) {
        state.usage = Some(usage);
    }
    let Some(choice) = choice else {
        return Ok(events);
    };
    let delta = &choice["delta"];
    let has_content = string_field(delta, "content").is_some_and(|s| !s.is_empty())
        || string_field(delta, "reasoning_content").is_some_and(|s| !s.is_empty())
        || delta["tool_calls"]
            .as_array()
            .is_some_and(|items| !items.is_empty());
    if state.finish_reason.is_some() && has_content {
        return Err(CodecError::InvalidEvent("Chat content after finish reason"));
    }
    let reasoning = ["reasoning_content", "reasoning", "reasoning_text"]
        .iter()
        .find_map(|key| string_field(delta, key).filter(|text| !text.is_empty()));
    if let Some(text) = reasoning {
        if !state.reasoning_open {
            events.push(OutputEvent::ReasoningStart {
                id: "reasoning-0".into(),
            });
            state.reasoning_open = true;
        }
        events.push(OutputEvent::ReasoningDelta {
            id: "reasoning-0".into(),
            text: text.into(),
        });
    }
    if let Some(text) = string_field(delta, "content").filter(|s| !s.is_empty()) {
        if !state.text_open {
            events.push(OutputEvent::TextStart {
                id: "text-0".into(),
            });
            state.text_open = true;
        }
        events.push(OutputEvent::TextDelta {
            id: "text-0".into(),
            text: text.into(),
        });
    }
    if let Some(tools) = delta["tool_calls"].as_array() {
        for (position, part) in tools.iter().enumerate() {
            let index = number_field(part, "index")
                .map(|n| n as usize)
                .unwrap_or(position);
            let entry = state.tools.entry(index).or_default();
            if let Some(id) = string_field(part, "id").filter(|s| !s.is_empty()) {
                if entry.id.as_deref().is_some_and(|old| old != id) {
                    return Err(CodecError::InvalidEvent("conflicting Chat tool ID"));
                }
                entry.id = Some(id.into());
            }
            if let Some(name) = string_field(&part["function"], "name").filter(|s| !s.is_empty()) {
                if entry.name.as_deref().is_some_and(|old| old != name) {
                    return Err(CodecError::InvalidEvent("conflicting Chat tool name"));
                }
                entry.name = Some(name.into());
            }
            if let Some(args) = string_field(&part["function"], "arguments") {
                entry.arguments.push_str(args);
            }
            emit_tool_input(entry, &mut events);
        }
    }
    if let Some(reason) = string_field(choice, "finish_reason") {
        state.finish_reason = Some(
            match reason {
                "stop" => "stop",
                "length" => "length",
                "tool_calls" | "function_call" => "tool-calls",
                "content_filter" => "content-filter",
                _ => "unknown",
            }
            .into(),
        );
    }
    Ok(events)
}

fn complete_chat(state: &mut ChatState) -> Result<Vec<OutputEvent>, CodecError> {
    let reason = state
        .finish_reason
        .take()
        .ok_or(CodecError::IncompleteStream)?;
    let mut events = Vec::new();
    if state.reasoning_open {
        events.push(OutputEvent::ReasoningEnd {
            id: "reasoning-0".into(),
            text: None,
            continuation: None,
        });
    }
    if state.text_open {
        events.push(OutputEvent::TextEnd {
            id: "text-0".into(),
            text: None,
        });
    }
    for (_, tool) in std::mem::take(&mut state.tools) {
        events.extend(complete_tool_input(tool, None)?);
    }
    events.push(OutputEvent::Finish {
        reason,
        usage: state.usage.take(),
    });
    Ok(events)
}

fn emit_tool_input(tool: &mut ToolAccum, events: &mut Vec<OutputEvent>) {
    let (Some(id), Some(name)) = (tool.id.as_deref(), tool.name.as_deref()) else {
        return;
    };
    if !tool.ui_started {
        events.push(OutputEvent::ToolInputStart {
            id: id.to_owned(),
            name: name.to_owned(),
        });
        tool.ui_started = true;
    }
    if tool.ui_emitted_bytes < tool.arguments.len() {
        events.push(OutputEvent::ToolInputDelta {
            id: id.to_owned(),
            text: tool.arguments[tool.ui_emitted_bytes..].to_owned(),
        });
        tool.ui_emitted_bytes = tool.arguments.len();
    }
}

fn complete_tool_input(
    mut tool: ToolAccum,
    final_arguments: Option<String>,
) -> Result<Vec<OutputEvent>, CodecError> {
    let mut events = Vec::new();
    // Late identities may reveal buffered fragments only at completion.
    emit_tool_input(&mut tool, &mut events);
    if let Some(arguments) = final_arguments {
        tool.arguments = arguments;
    }
    let text = if tool.arguments.is_empty() {
        "{}".to_owned()
    } else {
        tool.arguments.clone()
    };
    let call = tool_event(tool)?;
    let OutputEvent::ToolCall { id, .. } = &call else {
        unreachable!()
    };
    events.push(OutputEvent::ToolInputEnd {
        id: id.clone(),
        text: Some(text),
    });
    events.push(call);
    Ok(events)
}

fn tool_event(tool: ToolAccum) -> Result<OutputEvent, CodecError> {
    let id = tool
        .id
        .ok_or(CodecError::InvalidEvent("tool call has no ID"))?;
    let name = tool
        .name
        .ok_or(CodecError::InvalidEvent("tool call has no name"))?;
    let input = if tool.arguments.is_empty() {
        Value::Object(Default::default())
    } else {
        serde_json::from_str(&tool.arguments)
            .map_err(|_| CodecError::InvalidEvent("invalid streamed tool arguments"))?
    };
    Ok(OutputEvent::ToolCall { id, name, input })
}

fn response_usage(value: &Value) -> Option<Usage> {
    if value.is_null() {
        return None;
    }
    let input = number_field(value, "input_tokens");
    let output = number_field(value, "output_tokens");
    let read = number_field(&value["input_tokens_details"], "cached_tokens");
    let write = number_field(&value["input_tokens_details"], "cache_write_tokens");
    Some(Usage {
        input_tokens: input,
        output_tokens: output,
        non_cached_input_tokens: input
            .map(|n| n.saturating_sub(read.unwrap_or(0).saturating_add(write.unwrap_or(0)))),
        cache_read_input_tokens: read,
        cache_write_input_tokens: write,
        reasoning_tokens: number_field(&value["output_tokens_details"], "reasoning_tokens"),
        total_tokens: number_field(value, "total_tokens")
            .or_else(|| input.zip(output).map(|(a, b)| a + b)),
    })
}

fn response_content_key(value: &Value) -> String {
    let key = response_item_key(value);
    match number_field(value, "content_index") {
        Some(index) => format!("{key}:{index}"),
        None => key,
    }
}

fn response_item_key(value: &Value) -> String {
    string_field(value, "item_id")
        .filter(|id| !id.is_empty())
        .or_else(|| string_field(&value["item"], "id").filter(|id| !id.is_empty()))
        .map(str::to_owned)
        .unwrap_or_else(|| {
            format!(
                "output-{}",
                number_field(value, "output_index").unwrap_or(0)
            )
        })
}

fn response_tool_key(value: &Value) -> String {
    number_field(value, "output_index")
        .map(|index| format!("output-{index}"))
        .unwrap_or_else(|| response_item_key(value))
}

fn record_response_tool_identity(
    pending: &mut PendingResponseTool,
    item_id: Option<&str>,
    output_index: Option<u64>,
) {
    if let Some(item_id) = item_id.filter(|id| !id.is_empty()) {
        if pending.item_id.as_deref().is_some_and(|old| old != item_id) {
            pending.ambiguous = true;
        }
        pending.item_id = Some(item_id.to_owned());
    }
    if let Some(output_index) = output_index {
        if pending.output_index.is_some_and(|old| old != output_index) {
            pending.ambiguous = true;
        }
        pending.output_index = Some(output_index);
    }
}

fn record_response_tool_call(pending: &mut PendingResponseTool, item: &Value) {
    if let Some(id) = string_field(item, "call_id").filter(|id| !id.is_empty()) {
        if pending.call.id.as_deref().is_some_and(|old| old != id) {
            pending.ambiguous = true;
        }
        pending.call.id = Some(id.to_owned());
    }
    if let Some(name) = string_field(item, "name").filter(|name| !name.is_empty()) {
        if pending.call.name.as_deref().is_some_and(|old| old != name) {
            pending.ambiguous = true;
        }
        pending.call.name = Some(name.to_owned());
    }
}

struct FinalResponseTool {
    index: u64,
    item_id: Option<String>,
    id: String,
    name: String,
    arguments: String,
    input: Value,
}

fn completed_response_tools(
    state: &ResponsesState,
    response: &Value,
) -> Result<Vec<OutputEvent>, CodecError> {
    let Some(output) = response["output"].as_array() else {
        return if state.tools.is_empty() {
            Ok(Vec::new())
        } else {
            Err(CodecError::InvalidEvent("unfinished Responses tool call"))
        };
    };
    let mut final_tools = Vec::new();
    let mut final_ids = HashSet::new();
    for (index, item) in output.iter().enumerate() {
        if string_field(item, "type") != Some("function_call") {
            continue;
        }
        let id = string_field(item, "call_id")
            .filter(|id| !id.is_empty())
            .ok_or(CodecError::InvalidEvent("Responses tool call has no ID"))?;
        if !final_ids.insert(id.to_owned()) {
            return Err(CodecError::InvalidEvent(
                "ambiguous Responses tool call completion",
            ));
        }
        if string_field(item, "status").is_some_and(|status| status != "completed") {
            return Err(CodecError::InvalidEvent(
                "incomplete final Responses tool call",
            ));
        }
        if let Some(emitted) = state.emitted_tools.get(id) {
            let final_item_id = string_field(item, "id").filter(|id| !id.is_empty());
            if emitted
                .item_id
                .as_deref()
                .is_some_and(|old| final_item_id != Some(old))
                || emitted.output_index.is_some_and(|old| old != index as u64)
            {
                return Err(CodecError::InvalidEvent(
                    "ambiguous Responses tool call completion",
                ));
            }
            if string_field(item, "name").is_some_and(|name| name != emitted.name) {
                return Err(CodecError::InvalidEvent(
                    "conflicting Responses completed tool call",
                ));
            }
            if let Some(arguments) = string_field(item, "arguments") {
                let input: Value = serde_json::from_str(arguments).map_err(|_| {
                    CodecError::InvalidEvent("invalid final Responses tool arguments")
                })?;
                if input != emitted.input {
                    return Err(CodecError::InvalidEvent(
                        "conflicting Responses completed tool call",
                    ));
                }
            }
            continue;
        }
        let name = string_field(item, "name")
            .filter(|name| !name.is_empty())
            .ok_or(CodecError::InvalidEvent("Responses tool call has no name"))?;
        let arguments = string_field(item, "arguments").ok_or(CodecError::InvalidEvent(
            "Responses tool call has no final arguments",
        ))?;
        let input = serde_json::from_str(arguments)
            .map_err(|_| CodecError::InvalidEvent("invalid final Responses tool arguments"))?;
        final_tools.push(FinalResponseTool {
            index: index as u64,
            item_id: string_field(item, "id")
                .filter(|id| !id.is_empty())
                .map(str::to_owned),
            id: id.to_owned(),
            name: name.to_owned(),
            arguments: arguments.to_owned(),
            input,
        });
    }
    if state.emitted_tools.keys().any(|id| !final_ids.contains(id)) {
        return Err(CodecError::InvalidEvent("unfinished Responses tool call"));
    }
    let mut matched = HashMap::new();
    for pending in state.tools.values() {
        if pending.ambiguous
            || (pending.call.id.is_none()
                && pending.item_id.is_none()
                && pending.output_index.is_none())
        {
            return Err(CodecError::InvalidEvent(
                "ambiguous Responses tool call completion",
            ));
        }
        let mut matches = final_tools.iter().enumerate().filter(|(_, final_tool)| {
            pending
                .call
                .id
                .as_deref()
                .is_none_or(|id| id == final_tool.id)
                && pending
                    .call
                    .name
                    .as_deref()
                    .is_none_or(|name| name == final_tool.name)
                && pending
                    .item_id
                    .as_deref()
                    .is_none_or(|id| final_tool.item_id.as_deref() == Some(id))
                && pending
                    .output_index
                    .is_none_or(|index| index == final_tool.index)
        });
        let Some((index, _)) = matches.next() else {
            return Err(CodecError::InvalidEvent("unfinished Responses tool call"));
        };
        if matches.next().is_some() || matched.insert(index, pending).is_some() {
            return Err(CodecError::InvalidEvent(
                "ambiguous Responses tool call completion",
            ));
        }
    }
    let mut events = Vec::new();
    for (index, tool) in final_tools.into_iter().enumerate() {
        if state.emitted_tools.contains_key(&tool.id) {
            continue;
        }
        let pending = matched.get(&index).copied();
        if pending.is_none_or(|pending| !pending.call.ui_started) {
            events.push(OutputEvent::ToolInputStart {
                id: tool.id.clone(),
                name: tool.name.clone(),
            });
            if let Some(arguments) = pending
                .map(|pending| pending.call.arguments.as_str())
                .filter(|arguments| !arguments.is_empty())
            {
                events.push(OutputEvent::ToolInputDelta {
                    id: tool.id.clone(),
                    text: arguments.to_owned(),
                });
            }
        }
        events.push(OutputEvent::ToolInputEnd {
            id: tool.id.clone(),
            text: Some(tool.arguments),
        });
        events.push(OutputEvent::ToolCall {
            id: tool.id,
            name: tool.name,
            input: tool.input,
        });
    }
    Ok(events)
}

fn emit_response_message_text(
    state: &mut ResponsesState,
    key: &str,
    item: &Value,
    events: &mut Vec<OutputEvent>,
) {
    let Some(content) = item["content"].as_array() else {
        return;
    };
    for (index, part) in content.iter().enumerate() {
        let text = match string_field(part, "type") {
            Some("output_text") => string_field(part, "text"),
            Some("refusal") => string_field(part, "refusal").or_else(|| string_field(part, "text")),
            _ => continue,
        };
        let indexed = format!("{key}:{index}");
        let content_key = if index > 0
            || state.text_open.contains_key(&indexed)
            || state.text_done.contains(&indexed)
        {
            indexed
        } else {
            key.to_owned()
        };
        if state.text_done.insert(content_key.clone()) {
            if state.text_open.remove(&content_key).is_none() {
                events.push(OutputEvent::TextStart {
                    id: content_key.clone(),
                });
            }
            events.push(OutputEvent::TextEnd {
                id: content_key,
                text: text.map(str::to_owned),
            });
        }
    }
}

fn responses_event(
    state: &mut ResponsesState,
    event_type: &str,
    value: &Value,
    raw_frame: &str,
) -> Result<Vec<OutputEvent>, CodecError> {
    let mut events = Vec::new();
    let key = response_item_key(value);
    match event_type {
        "response.output_item.added" => {
            let item = &value["item"];
            match string_field(item, "type") {
                Some("message") => {}
                Some("reasoning") => {
                    state.reasoning_pending.insert(key);
                }
                Some("function_call") => {
                    let pending = state.tools.entry(response_tool_key(value)).or_default();
                    if pending.added {
                        pending.ambiguous = true;
                    }
                    pending.added = true;
                    record_response_tool_identity(
                        pending,
                        string_field(item, "id"),
                        number_field(value, "output_index"),
                    );
                    record_response_tool_call(pending, item);
                    emit_tool_input(&mut pending.call, &mut events);
                }
                _ => {}
            }
        }
        "response.output_text.delta" | "response.refusal.delta" => {
            let key = response_content_key(value);
            if state.text_done.contains(&key) {
                return Err(CodecError::InvalidEvent(
                    "Responses text delta after completed content",
                ));
            }
            if let Some(text) = string_field(value, "delta").filter(|s| !s.is_empty()) {
                if state.text_open.insert(key.clone(), true).is_none() {
                    events.push(OutputEvent::TextStart { id: key.clone() });
                }
                events.push(OutputEvent::TextDelta {
                    id: key,
                    text: text.into(),
                });
            }
        }
        "response.output_text.done" | "response.refusal.done" => {
            let key = response_content_key(value);
            if state.text_done.insert(key.clone()) {
                if state.text_open.remove(&key).is_none() {
                    events.push(OutputEvent::TextStart { id: key.clone() });
                }
                let text = if event_type == "response.refusal.done" {
                    string_field(value, "refusal").or_else(|| string_field(value, "text"))
                } else {
                    string_field(value, "text")
                };
                events.push(OutputEvent::TextEnd {
                    id: key,
                    text: text.map(str::to_owned),
                });
            }
        }
        "response.reasoning_summary_text.delta" | "response.reasoning_text.delta" => {
            let key = response_item_key(value);
            state.reasoning_pending.insert(key.clone());
            if let Some(text) = string_field(value, "delta").filter(|s| !s.is_empty()) {
                if state.reasoning_open.insert(key.clone(), true).is_none() {
                    events.push(OutputEvent::ReasoningStart { id: key.clone() });
                }
                events.push(OutputEvent::ReasoningDelta {
                    id: key,
                    text: text.into(),
                });
            }
        }
        "response.reasoning_summary_text.done" | "response.reasoning_text.done" => {
            let key = response_item_key(value);
            state.reasoning_pending.insert(key.clone());
            if state.reasoning_open.insert(key.clone(), true).is_none() {
                events.push(OutputEvent::ReasoningStart { id: key.clone() });
            }
            if let Some(text) = string_field(value, "text") {
                state
                    .reasoning_final_text
                    .entry(key)
                    .or_default()
                    .push_str(text);
            }
        }
        "response.function_call_arguments.delta" => {
            if let Some(args) = string_field(value, "delta") {
                let pending = state.tools.entry(response_tool_key(value)).or_default();
                record_response_tool_identity(
                    pending,
                    string_field(value, "item_id"),
                    number_field(value, "output_index"),
                );
                pending.call.arguments.push_str(args);
                emit_tool_input(&mut pending.call, &mut events);
            }
        }
        "response.output_item.done" => {
            let item = &value["item"];
            if string_field(item, "type") == Some("function_call") {
                let mut pending = state
                    .tools
                    .remove(&response_tool_key(value))
                    .unwrap_or_default();
                record_response_tool_identity(
                    &mut pending,
                    string_field(item, "id"),
                    number_field(value, "output_index"),
                );
                record_response_tool_call(&mut pending, item);
                if pending.ambiguous {
                    return Err(CodecError::InvalidEvent(
                        "ambiguous Responses tool call completion",
                    ));
                }
                if string_field(item, "status").is_some_and(|status| status != "completed") {
                    return Err(CodecError::InvalidEvent(
                        "incomplete Responses tool call item",
                    ));
                }
                let arguments = string_field(item, "arguments").ok_or(CodecError::InvalidEvent(
                    "Responses tool call has no final arguments",
                ))?;
                let tool_events = complete_tool_input(pending.call, Some(arguments.to_owned()))?;
                let Some(OutputEvent::ToolCall { id, name, input }) = tool_events.last() else {
                    unreachable!()
                };
                if id.is_empty() || name.is_empty() || state.emitted_tools.contains_key(id) {
                    return Err(CodecError::InvalidEvent(
                        "ambiguous Responses tool call completion",
                    ));
                }
                state.emitted_tools.insert(
                    id.clone(),
                    EmittedResponseTool {
                        item_id: pending.item_id,
                        output_index: pending.output_index,
                        name: name.clone(),
                        input: input.clone(),
                    },
                );
                events.extend(tool_events);
                state.tool_seen = true;
            } else if string_field(item, "type") == Some("message") {
                emit_response_message_text(state, &key, item, &mut events);
            } else if string_field(item, "type") == Some("reasoning") {
                let id = string_field(item, "id")
                    .filter(|value| !value.is_empty())
                    .ok_or(CodecError::InvalidEvent(
                        "Responses reasoning item has no ID",
                    ))?;
                if key != id {
                    return Err(CodecError::InvalidEvent(
                        "Responses reasoning item ID mismatch",
                    ));
                }
                if string_field(item, "encrypted_content")
                    .filter(|value| !value.is_empty())
                    .is_none()
                {
                    return Err(CodecError::InvalidEvent(
                        "Responses reasoning item lacks completed encrypted_content",
                    ));
                }
                if !state.reasoning_done.insert(key.clone()) {
                    return Err(CodecError::InvalidEvent(
                        "duplicate Responses reasoning item",
                    ));
                }
                state.reasoning_pending.remove(&key);
                if state.reasoning_open.remove(&key).is_none() {
                    events.push(OutputEvent::ReasoningStart { id: key.clone() });
                }
                let text = item["summary"]
                    .as_array()
                    .or_else(|| item["content"].as_array())
                    .map(|parts| {
                        parts
                            .iter()
                            .filter_map(|part| string_field(part, "text"))
                            .collect::<String>()
                    })
                    .or_else(|| state.reasoning_final_text.remove(&key));
                events.push(OutputEvent::ReasoningEnd {
                    id: key,
                    text,
                    continuation: Some(ReasoningContinuation::Responses { item: item.clone() }),
                });
            }
        }
        "response.completed" | "response.incomplete" | "response.failed" => {
            let response = &value["response"];
            let completion_has_unseen_reasoning =
                response["output"].as_array().is_some_and(|items| {
                    items.iter().any(|item| {
                        string_field(item, "type") == Some("reasoning")
                            && string_field(item, "id")
                                .is_none_or(|id| !state.reasoning_done.contains(id))
                    })
                });
            if !state.reasoning_pending.is_empty()
                || !state.reasoning_open.is_empty()
                || completion_has_unseen_reasoning
            {
                return Err(CodecError::InvalidEvent(
                    "unfinished Responses reasoning item",
                ));
            }
            if event_type == "response.completed" {
                if string_field(response, "status").is_some_and(|status| status != "completed") {
                    return Err(CodecError::InvalidEvent("non-completed Responses terminal"));
                }
                let recovered = completed_response_tools(state, response)?;
                if !recovered.is_empty() {
                    state.tool_seen = true;
                    events.extend(recovered);
                }
                state.tools.clear();
                if let Some(output) = response["output"].as_array() {
                    for (index, item) in output.iter().enumerate() {
                        if string_field(item, "type") != Some("message") {
                            continue;
                        }
                        if string_field(item, "status").is_some_and(|status| status != "completed")
                        {
                            return Err(CodecError::InvalidEvent(
                                "incomplete final Responses message",
                            ));
                        }
                        let key = string_field(item, "id")
                            .filter(|id| !id.is_empty())
                            .map(str::to_owned)
                            .unwrap_or_else(|| format!("output-{index}"));
                        emit_response_message_text(state, &key, item, &mut events);
                    }
                }
            } else if !state.tools.is_empty() {
                return Err(CodecError::InvalidEvent("unfinished Responses tool call"));
            }
            for (id, _) in std::mem::take(&mut state.text_open) {
                events.push(OutputEvent::TextEnd { id, text: None });
            }
            let usage = response_usage(&response["usage"]);
            let reason = match event_type {
                "response.failed" => {
                    events.push(OutputEvent::ProviderError {
                        message: responses_error_message(value, raw_frame),
                    });
                    "error"
                }
                "response.incomplete" => {
                    if string_field(&response["incomplete_details"], "reason")
                        == Some("max_output_tokens")
                    {
                        "length"
                    } else {
                        "unknown"
                    }
                }
                _ if state.tool_seen => "tool-calls",
                _ => "stop",
            };
            events.push(OutputEvent::Finish {
                reason: reason.into(),
                usage,
            });
        }
        "response.error" | "error" => {
            for (id, _) in std::mem::take(&mut state.text_open) {
                events.push(OutputEvent::TextEnd { id, text: None });
            }
            events.push(OutputEvent::ProviderError {
                message: responses_error_message(value, raw_frame),
            });
            events.push(OutputEvent::Finish {
                reason: "error".into(),
                usage: None,
            });
        }
        _ => {}
    }
    Ok(events)
}

fn messages_usage(value: &Value, previous: Option<Usage>) -> Option<Usage> {
    if value.is_null() {
        return previous;
    }
    let mut result = previous.unwrap_or_default();
    if let Some(non_cached) = number_field(value, "input_tokens") {
        result.non_cached_input_tokens = Some(non_cached);
    }
    if let Some(read) = number_field(value, "cache_read_input_tokens") {
        result.cache_read_input_tokens = Some(read);
    }
    if let Some(write) = number_field(value, "cache_creation_input_tokens") {
        result.cache_write_input_tokens = Some(write);
    }
    result.input_tokens = Some(
        result.non_cached_input_tokens.unwrap_or(0)
            + result.cache_read_input_tokens.unwrap_or(0)
            + result.cache_write_input_tokens.unwrap_or(0),
    );
    if let Some(output) = number_field(value, "output_tokens") {
        result.output_tokens = Some(output);
    }
    if let Some(reasoning) = number_field(&value["output_tokens_details"], "thinking_tokens") {
        result.reasoning_tokens = Some(reasoning);
    }
    result.total_tokens = result
        .input_tokens
        .zip(result.output_tokens)
        .map(|(a, b)| a + b);
    Some(result)
}

fn messages_event(
    state: &mut MessagesState,
    event_type: &str,
    value: &Value,
) -> Result<Vec<OutputEvent>, CodecError> {
    let mut events = Vec::new();
    match event_type {
        "message_start" => {
            state.usage = messages_usage(&value["message"]["usage"], state.usage.take());
        }
        "content_block_start" => {
            let index = number_field(value, "index")
                .ok_or(CodecError::InvalidEvent("missing block index"))?
                as usize;
            if state.blocks.contains_key(&index) {
                return Err(CodecError::InvalidEvent(
                    "duplicate Messages content block start",
                ));
            }
            let block = &value["content_block"];
            state.blocks.insert(
                index,
                match string_field(block, "type") {
                    Some("text") => {
                        let id = format!("text-{index}");
                        events.push(OutputEvent::TextStart { id: id.clone() });
                        if let Some(text) = string_field(block, "text").filter(|s| !s.is_empty()) {
                            events.push(OutputEvent::TextDelta {
                                id,
                                text: text.into(),
                            });
                        }
                        MessageBlock::Text
                    }
                    Some("thinking") => {
                        let id = format!("reasoning-{index}");
                        events.push(OutputEvent::ReasoningStart { id: id.clone() });
                        if let Some(text) =
                            string_field(block, "thinking").filter(|s| !s.is_empty())
                        {
                            events.push(OutputEvent::ReasoningDelta {
                                id,
                                text: text.into(),
                            });
                        }
                        MessageBlock::Reasoning {
                            signature: string_field(block, "signature")
                                .filter(|value| !value.is_empty())
                                .map(str::to_owned),
                        }
                    }
                    Some("redacted_thinking") => MessageBlock::RedactedThinking {
                        data: string_field(block, "data").unwrap_or("").to_owned(),
                    },
                    Some("tool_use") => {
                        let arguments = if block["input"].is_null() {
                            String::new()
                        } else {
                            block["input"].to_string()
                        };
                        let mut tool = ToolAccum {
                            id: string_field(block, "id").map(str::to_owned),
                            name: string_field(block, "name").map(str::to_owned),
                            ui_emitted_bytes: arguments.len(),
                            arguments,
                            ..Default::default()
                        };
                        emit_tool_input(&mut tool, &mut events);
                        MessageBlock::Tool(tool)
                    }
                    Some("server_tool_use") => {
                        events.push(OutputEvent::ProviderActivity);
                        MessageBlock::Provider {
                            block: block.clone(),
                            input_fragments: None,
                        }
                    }
                    Some(kind) if kind.ends_with("_tool_result") => {
                        events.push(OutputEvent::ProviderActivity);
                        MessageBlock::Provider {
                            block: block.clone(),
                            input_fragments: None,
                        }
                    }
                    _ => {
                        return Err(CodecError::InvalidEvent(
                            "unsupported Messages content block",
                        ))
                    }
                },
            );
        }
        "content_block_delta" => {
            let index = number_field(value, "index")
                .ok_or(CodecError::InvalidEvent("missing block index"))?
                as usize;
            let block = state
                .blocks
                .get_mut(&index)
                .ok_or(CodecError::InvalidEvent("delta without block start"))?;
            let delta = &value["delta"];
            match (block, string_field(delta, "type")) {
                (MessageBlock::Text, Some("text_delta")) => {
                    if let Some(text) = string_field(delta, "text") {
                        events.push(OutputEvent::TextDelta {
                            id: format!("text-{index}"),
                            text: text.into(),
                        });
                    }
                }
                (MessageBlock::Reasoning { .. }, Some("thinking_delta")) => {
                    if let Some(text) = string_field(delta, "thinking") {
                        events.push(OutputEvent::ReasoningDelta {
                            id: format!("reasoning-{index}"),
                            text: text.into(),
                        });
                    }
                }
                (MessageBlock::Reasoning { signature }, Some("signature_delta")) => {
                    let value = string_field(delta, "signature")
                        .filter(|value| !value.is_empty())
                        .ok_or(CodecError::InvalidEvent("empty Messages signature_delta"))?;
                    if signature.replace(value.to_owned()).is_some() {
                        return Err(CodecError::InvalidEvent(
                            "duplicate Messages signature_delta",
                        ));
                    }
                }
                (MessageBlock::Tool(tool), Some("input_json_delta")) => {
                    let fragment = string_field(delta, "partial_json").ok_or(
                        CodecError::InvalidEvent("missing Messages tool input fragment"),
                    )?;
                    if tool.arguments == "{}" {
                        tool.arguments.clear();
                        tool.ui_emitted_bytes = 0;
                    }
                    tool.arguments.push_str(fragment);
                    emit_tool_input(tool, &mut events);
                }
                (MessageBlock::Tool(_), _) => {
                    // A tool-use block is executable only when every streamed
                    // input delta was understood. Ignoring a new or mismatched
                    // variant could turn the initial `{}` into a real call.
                    return Err(CodecError::InvalidEvent(
                        "unsupported Messages tool input delta",
                    ));
                }
                (
                    MessageBlock::Provider {
                        block,
                        input_fragments,
                    },
                    Some("input_json_delta"),
                ) if string_field(block, "type") == Some("server_tool_use") => {
                    let fragment = string_field(delta, "partial_json").ok_or(
                        CodecError::InvalidEvent("missing server tool input fragment"),
                    )?;
                    input_fragments
                        .get_or_insert_with(String::new)
                        .push_str(fragment);
                }
                (MessageBlock::Provider { .. }, _) => {
                    return Err(CodecError::InvalidEvent(
                        "unsupported streamed Messages provider block delta",
                    ));
                }
                _ => {}
            }
        }
        "content_block_stop" => {
            let index = number_field(value, "index")
                .ok_or(CodecError::InvalidEvent("missing block index"))?
                as usize;
            let block = state
                .blocks
                .remove(&index)
                .ok_or(CodecError::InvalidEvent("stop without block start"))?;
            match block {
                MessageBlock::Text => events.push(OutputEvent::TextEnd {
                    id: format!("text-{index}"),
                    text: None,
                }),
                MessageBlock::Reasoning { signature } => {
                    let signature = signature.ok_or(CodecError::InvalidEvent(
                        "Messages thinking lacks signature",
                    ))?;
                    events.push(OutputEvent::ReasoningEnd {
                        id: format!("reasoning-{index}"),
                        text: None,
                        continuation: Some(ReasoningContinuation::Messages { signature }),
                    });
                }
                MessageBlock::RedactedThinking { data } => {
                    if data.is_empty() {
                        return Err(CodecError::InvalidEvent(
                            "Messages redacted thinking lacks data",
                        ));
                    }
                    events.push(OutputEvent::RedactedThinking { data });
                }
                MessageBlock::Tool(tool) => events.extend(complete_tool_input(tool, None)?),
                MessageBlock::Provider {
                    mut block,
                    input_fragments,
                } => {
                    if let Some(fragments) = input_fragments {
                        let input: Value = serde_json::from_str(&fragments).map_err(|_| {
                            CodecError::InvalidEvent("invalid streamed server tool input")
                        })?;
                        block["input"] = input;
                    }
                    if !valid_messages_provider_block(&block) {
                        return Err(CodecError::InvalidEvent("invalid Messages provider block"));
                    }
                    events.push(OutputEvent::ProviderBlock {
                        protocol: TextProtocol::Messages,
                        block,
                    });
                }
            }
        }
        "message_delta" => {
            state.usage = messages_usage(&value["usage"], state.usage.take());
            if let Some(reason) = string_field(&value["delta"], "stop_reason") {
                state.finish_reason = Some(
                    match reason {
                        "end_turn" | "stop_sequence" => "stop",
                        "pause_turn" => "pause",
                        "max_tokens" | "model_context_window_exceeded" => "length",
                        "tool_use" => "tool-calls",
                        "refusal" => "content-filter",
                        _ => "unknown",
                    }
                    .into(),
                );
            }
        }
        "message_stop" => {
            if !state.blocks.is_empty() {
                return Err(CodecError::InvalidEvent(
                    "unfinished Messages content block",
                ));
            }
            events.push(OutputEvent::Finish {
                reason: state
                    .finish_reason
                    .take()
                    .unwrap_or_else(|| "unknown".into()),
                usage: state.usage.take(),
            });
        }
        "error" => {
            events.push(OutputEvent::ProviderError {
                message: messages_error_message(value),
            });
            events.push(OutputEvent::Finish {
                reason: "error".into(),
                usage: state.usage.take(),
            });
        }
        _ => {}
    }
    Ok(events)
}
