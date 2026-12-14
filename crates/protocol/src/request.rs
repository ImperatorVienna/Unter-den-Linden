use crate::{ReasoningContinuation, TextProtocol};
use base64::Engine;
use serde_json::{json, Map, Value};
use std::{
    collections::{HashMap, HashSet},
    fmt,
};

/// A complete turn is sent on every request; provider-side response IDs are never used.
#[derive(Clone, Debug, PartialEq)]
pub struct TurnRequest {
    pub model: String,
    pub system: Vec<String>,
    pub messages: Vec<Message>,
    pub tools: Vec<ToolDefinition>,
    pub tool_choice: Option<ToolChoice>,
    pub max_output_tokens: Option<u32>,
    /// Ask the provider for the readable form of the model's reasoning where
    /// the protocol has a field for it: Responses `reasoning.summary: auto`,
    /// Messages adaptive thinking with `display: summarized`. Chat Completions
    /// providers stream `reasoning_content` without being asked, so nothing is
    /// added there.
    pub readable_reasoning: bool,
    /// Request fields of the chosen thinking-effort and speed levels, from the
    /// catalog. Empty sends the provider defaults. Merged after encoding; see
    /// `REASONING_PARAM_KEYS` and `SPEED_PARAM_KEYS` for the fields they may set.
    pub reasoning_params: Map<String, Value>,
    pub temperature: Option<f64>,
    pub top_p: Option<f64>,
    pub stop: Vec<String>,
    /// How the model accepts context changes mid-conversation, from the
    /// catalog. The default folds them into user text.
    pub context_updates: ContextUpdates,
}

/// Append-only forms a model accepts for context that changes during a
/// conversation, so the request prefix it already saw stays byte-identical.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ContextUpdates {
    /// A system-level message after the latest user turn: Messages and Chat
    /// Completions `system`, Responses `developer` (always available there).
    pub system_messages: bool,
    /// Messages `tool_addition` blocks carrying a whole tool definition in
    /// such a system message, leaving the top-level `tools` unchanged.
    pub inline_tools: bool,
}

/// The beta that enables `tool_addition` by value. The only place its name
/// is spelled; the catalog flag turns the feature off.
pub const INLINE_TOOLS_BETA: &str = "inline-tools-2026-09-15";

impl TurnRequest {
    pub fn new(model: impl Into<String>) -> Self {
        Self {
            model: model.into(),
            system: Vec::new(),
            messages: Vec::new(),
            tools: Vec::new(),
            tool_choice: None,
            max_output_tokens: None,
            readable_reasoning: false,
            reasoning_params: Map::new(),
            temperature: None,
            top_p: None,
            stop: Vec::new(),
            context_updates: ContextUpdates::default(),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Role {
    System,
    User,
    Assistant,
    Tool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Message {
    pub role: Role,
    pub content: Vec<ContentPart>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MediaKind {
    Image,
    Video,
    Audio,
    Document,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Media {
    pub kind: MediaKind,
    pub mime_type: String,
    /// Either an HTTP(S) URL or a complete data URL. File IDs are not inferred.
    pub location: String,
    pub filename: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ToolResult {
    Text(String),
    Content(Vec<ContentPart>),
}

#[derive(Clone, Debug, PartialEq)]
pub enum ContentPart {
    Text(String),
    Media(Media),
    Reasoning {
        text: String,
        continuation: Option<ReasoningContinuation>,
    },
    RedactedThinking {
        data: String,
    },
    ToolCall {
        id: String,
        name: String,
        input: Value,
    },
    /// Opaque provider-managed assistant block, for same-protocol replay only.
    ProviderBlock {
        protocol: TextProtocol,
        block: Value,
    },
    ToolResult {
        id: String,
        name: String,
        result: ToolResult,
        is_error: bool,
    },
    /// A tool that became available mid-conversation, in a system message.
    /// Sent by value where the model accepts it in place, otherwise merged
    /// into the request's top-level tools (see `resolve_context_updates`).
    ToolAddition(ToolDefinition),
}

#[derive(Clone, Debug, PartialEq)]
pub struct ToolDefinition {
    pub name: String,
    pub description: String,
    pub input_schema: Value,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ToolChoice {
    Auto,
    None,
    Required,
    Named(String),
}

#[derive(Clone, Debug, PartialEq)]
pub struct EncodedRequest {
    pub protocol: TextProtocol,
    pub path: &'static str,
    pub body: Value,
    /// Provider beta names the body depends on (Messages `anthropic-beta`).
    pub betas: Vec<&'static str>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CodecError {
    InvalidRequest(&'static str),
    Unsupported {
        protocol: TextProtocol,
        detail: &'static str,
    },
    InvalidMedia(&'static str),
    InvalidEvent(&'static str),
    InvalidJson,
    StreamTooLarge,
    IncompleteStream,
}

impl fmt::Display for CodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidRequest(detail) => write!(f, "invalid model request: {detail}"),
            Self::Unsupported { protocol, detail } => {
                write!(f, "unsupported {protocol:?} content: {detail}")
            }
            Self::InvalidMedia(detail) => write!(f, "invalid media: {detail}"),
            Self::InvalidEvent(detail) => write!(f, "invalid stream event: {detail}"),
            Self::InvalidJson => f.write_str("invalid JSON in model stream"),
            Self::StreamTooLarge => f.write_str("model stream frame exceeds size limit"),
            Self::IncompleteStream => f.write_str("model stream ended before terminal event"),
        }
    }
}

impl std::error::Error for CodecError {}

pub fn encode_request(
    protocol: TextProtocol,
    request: &TurnRequest,
) -> Result<EncodedRequest, CodecError> {
    if request.model.is_empty() {
        return Err(CodecError::InvalidRequest("model ID is empty"));
    }
    if request.temperature.is_some_and(|n| !n.is_finite())
        || request.top_p.is_some_and(|n| !n.is_finite())
    {
        return Err(CodecError::InvalidRequest("generation value is not finite"));
    }
    if let Some(choice) = &request.tool_choice {
        if request.tools.is_empty() {
            return Err(CodecError::InvalidRequest("tool choice requires tools"));
        }
        if let ToolChoice::Named(name) = choice {
            if !request.tools.iter().any(|tool| tool.name == *name) {
                return Err(CodecError::InvalidRequest(
                    "named tool choice is not in the tool catalog",
                ));
            }
        }
    }
    if request.reasoning_params.keys().any(|key| {
        !crate::catalog::REASONING_PARAM_KEYS.contains(&key.as_str())
            && !crate::catalog::SPEED_PARAM_KEYS.contains(&key.as_str())
    }) {
        return Err(CodecError::InvalidRequest(
            "reasoning level sets a field it does not own",
        ));
    }
    let mut resolved = request.clone();
    resolve_context_updates(protocol, &mut resolved);
    let request = &resolved;
    let mut betas = Vec::new();
    if request.messages.iter().any(|message| {
        message
            .content
            .iter()
            .any(|part| matches!(part, ContentPart::ToolAddition(_)))
    }) {
        betas.push(INLINE_TOOLS_BETA);
    }
    let mut body = match protocol {
        TextProtocol::ChatCompletions => encode_chat(request)?,
        TextProtocol::Responses => encode_responses(request)?,
        TextProtocol::Messages => encode_messages(request)?,
    };
    // Objects merge so a level's `reasoning.effort` keeps the core's
    // `reasoning.summary` (and `output_config.effort` its `thinking.display`);
    // any other value replaces the field.
    for (key, value) in &request.reasoning_params {
        merge_json(&mut body[key.as_str()], value);
    }
    Ok(EncodedRequest {
        protocol,
        path: protocol.gateway_path(),
        body,
        betas,
    })
}

/// Whether the system message at `index` goes out as a system-level message
/// rather than user text. A run of system messages is placed as one: it
/// must follow a user turn or tool result and be last or followed by the
/// assistant. Responses accepts `developer` anywhere.
fn native_system(protocol: TextProtocol, request: &TurnRequest, index: usize) -> bool {
    if protocol == TextProtocol::Responses {
        return true;
    }
    if !request.context_updates.system_messages {
        return false;
    }
    let messages = &request.messages;
    let before = messages[..index]
        .iter()
        .rev()
        .find(|message| message.role != Role::System);
    let after = messages[index + 1..]
        .iter()
        .find(|message| message.role != Role::System);
    matches!(
        before.map(|message| message.role),
        Some(Role::User | Role::Tool)
    ) && after.is_none_or(|message| message.role == Role::Assistant)
}

/// Give every tool addition its final form for this model, in place and
/// without changing the message count: kept by value only in a system
/// message the Messages model takes natively with `inline_tools`; otherwise
/// merged into `tools`, where a later definition replaces one of the same
/// name. Idempotent; `encode_request` applies it, and a caller fingerprinting
/// the prefix applies it first so it hashes what is sent.
pub fn resolve_context_updates(protocol: TextProtocol, request: &mut TurnRequest) {
    let inline = protocol == TextProtocol::Messages && request.context_updates.inline_tools;
    for index in 0..request.messages.len() {
        if request.messages[index].role != Role::System
            || (inline && native_system(protocol, request, index))
        {
            continue;
        }
        let content = std::mem::take(&mut request.messages[index].content);
        let mut kept = Vec::with_capacity(content.len());
        for part in content {
            match part {
                ContentPart::ToolAddition(tool) => {
                    match request
                        .tools
                        .iter_mut()
                        .find(|known| known.name == tool.name)
                    {
                        Some(known) => *known = tool,
                        None => request.tools.push(tool),
                    }
                }
                other => kept.push(other),
            }
        }
        request.messages[index].content = kept;
    }
}

/// Size of the actual `tools` JSON array emitted by one gateway protocol.
/// The token count is an advisory one-token-per-three-bytes estimate, not a
/// provider tokenizer result. It excludes the surrounding request and counts
/// exactly the definitions supplied by the caller; include local and MCP tools
/// together when measuring a full model step.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ToolWireEstimate {
    pub serialized_bytes: usize,
    pub estimated_tokens: usize,
}

/// Encode the supplied definitions through the same path as a model request,
/// then measure its `tools` array. This preserves protocol-specific wrappers,
/// field names, and schema serialization without contacting a provider.
/// Measure all tools together for the total; per-service arrays have their own
/// brackets and therefore are not exactly additive.
pub fn estimate_tool_wire(
    protocol: TextProtocol,
    tools: &[ToolDefinition],
) -> Result<ToolWireEstimate, CodecError> {
    if tools.is_empty() {
        return Ok(ToolWireEstimate {
            serialized_bytes: 0,
            estimated_tokens: 0,
        });
    }
    let mut request = TurnRequest::new("tool-budget-measurement");
    request.tools = tools.to_vec();
    let encoded = encode_request(protocol, &request)?;
    let serialized_bytes = encoded
        .body
        .get("tools")
        .ok_or(CodecError::InvalidRequest("encoded tools are missing"))?
        .to_string()
        .len();
    Ok(ToolWireEstimate {
        serialized_bytes,
        estimated_tokens: serialized_bytes.div_ceil(3),
    })
}

fn unsupported(protocol: TextProtocol, detail: &'static str) -> CodecError {
    CodecError::Unsupported { protocol, detail }
}

fn media_location(media: &Media) -> Result<&str, CodecError> {
    let value = media.location.as_str();
    if value.starts_with("https://")
        || value.starts_with("http://")
        || (value.starts_with("data:") && value.contains(";base64,"))
    {
        return Ok(value);
    }
    Err(CodecError::InvalidMedia(
        "expected an HTTP(S) URL or base64 data URL",
    ))
}

fn data_url(media: &Media) -> Result<(&str, &str), CodecError> {
    let value = media_location(media)?;
    let tail = value
        .strip_prefix("data:")
        .ok_or(CodecError::InvalidMedia("Messages requires inline data"))?;
    let (mime, encoded) = tail
        .split_once(";base64,")
        .ok_or(CodecError::InvalidMedia("invalid base64 data URL"))?;
    if mime != media.mime_type || encoded.is_empty() {
        return Err(CodecError::InvalidMedia("data URL media type mismatch"));
    }
    base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .map_err(|_| CodecError::InvalidMedia("invalid base64 payload"))?;
    Ok((mime, encoded))
}

fn tool_result_text(value: &ToolResult) -> String {
    match value {
        ToolResult::Text(text) => text.clone(),
        ToolResult::Content(parts) => parts
            .iter()
            .filter_map(|part| match part {
                ContentPart::Text(text) => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n"),
    }
}

/// Which files a model takes is the gateway's decision (each model's file rules), not the protocol's: every protocol
/// encodes every kind of attachment in its own form, and a provider that does not take one answers for itself.
fn chat_media(media: &Media) -> Result<Value, CodecError> {
    let location = media_location(media)?;
    match media.kind {
        MediaKind::Image => Ok(json!({"type":"image_url","image_url":{"url":location}})),
        MediaKind::Video => Ok(json!({"type":"video_url","video_url":{"url":location}})),
        // Chat Completions takes audio only inline, as base64 data with its format named.
        MediaKind::Audio => {
            let (_, encoded) = data_url(media)?;
            Ok(
                json!({"type":"input_audio","input_audio":{"data":encoded,"format":audio_format(&media.mime_type)}}),
            )
        }
        MediaKind::Document => {
            let filename = document_filename(media);
            if location.starts_with("data:") {
                Ok(json!({"type":"file","file":{"filename":filename,"file_data":location}}))
            } else {
                Ok(json!({"type":"file","file":{"filename":filename,"file_url":location}}))
            }
        }
    }
}

fn audio_format(mime: &str) -> &str {
    match mime {
        "audio/mpeg" => "mp3",
        "audio/mp4" => "m4a",
        other => other.strip_prefix("audio/").unwrap_or(other),
    }
}

fn document_filename(media: &Media) -> &str {
    media.filename.as_deref().unwrap_or(
        if media.mime_type.eq_ignore_ascii_case("application/pdf") {
            "document.pdf"
        } else {
            "file"
        },
    )
}

fn chat_tool_choice(choice: &ToolChoice) -> Value {
    match choice {
        ToolChoice::Auto => json!("auto"),
        ToolChoice::None => json!("none"),
        ToolChoice::Required => json!("required"),
        ToolChoice::Named(name) => json!({"type":"function","function":{"name":name}}),
    }
}

fn encode_chat(request: &TurnRequest) -> Result<Value, CodecError> {
    let mut messages = Vec::<Value>::new();
    for system in &request.system {
        messages.push(json!({"role":"system","content":system}));
    }
    let mut has_tool_history = false;
    for (index, message) in request.messages.iter().enumerate() {
        match message.role {
            Role::System if native_system(TextProtocol::ChatCompletions, request, index) => {
                let text = only_text(&message.content, TextProtocol::ChatCompletions)?;
                match messages.last_mut() {
                    Some(last) if last["role"] == "system" && index > 0 => {
                        let joined =
                            format!("{}\n\n{text}", last["content"].as_str().unwrap_or(""));
                        last["content"] = json!(joined);
                    }
                    _ => messages.push(json!({"role":"system","content":text})),
                }
            }
            Role::System => {
                let text = wrapped_system_update(&message.content, TextProtocol::ChatCompletions)?;
                messages.push(json!({"role":"user","content":text}));
            }
            Role::User => {
                let mut content = Vec::<Value>::new();
                let mut plain = String::new();
                let mut has_media = false;
                for part in &message.content {
                    match part {
                        ContentPart::Text(text) => {
                            plain.push_str(text);
                            content.push(json!({"type":"text","text":text}));
                        }
                        ContentPart::Media(media) => {
                            has_media = true;
                            content.push(chat_media(media)?);
                        }
                        _ => return Err(unsupported(TextProtocol::ChatCompletions, "user part")),
                    }
                }
                messages.push(json!({"role":"user","content":if has_media { Value::Array(content) } else { json!(plain) }}));
            }
            Role::Assistant => {
                let mut text = String::new();
                let mut reasoning = String::new();
                let mut tool_calls = Vec::<Value>::new();
                for part in &message.content {
                    match part {
                        ContentPart::Text(value) => text.push_str(value),
                        ContentPart::Reasoning {
                            text: value,
                            continuation: None,
                        } => reasoning.push_str(value),
                        ContentPart::Reasoning { .. } | ContentPart::RedactedThinking { .. } => {
                            return Err(unsupported(
                                TextProtocol::ChatCompletions,
                                "provider-specific reasoning continuation",
                            ))
                        }
                        ContentPart::ToolCall { id, name, input } => {
                            has_tool_history = true;
                            tool_calls.push(json!({
                                "type":"function","id":id,
                                "function":{"name":name,"arguments":input.to_string()}
                            }));
                        }
                        _ => {
                            return Err(unsupported(
                                TextProtocol::ChatCompletions,
                                "assistant part",
                            ))
                        }
                    }
                }
                let mut item = json!({"role":"assistant","content":if tool_calls.is_empty() {json!(text)} else if text.is_empty() {Value::Null} else {json!(text)}});
                if !reasoning.is_empty() {
                    item["reasoning_content"] = json!(reasoning);
                }
                if !tool_calls.is_empty() {
                    item["tool_calls"] = json!(tool_calls);
                }
                messages.push(item);
            }
            Role::Tool => {
                has_tool_history = true;
                for part in &message.content {
                    let ContentPart::ToolResult { id, result, .. } = part else {
                        return Err(unsupported(TextProtocol::ChatCompletions, "tool part"));
                    };
                    messages.push(
                        json!({"role":"tool","tool_call_id":id,"content":tool_result_text(result)}),
                    );
                    if let ToolResult::Content(parts) = result {
                        let mut attachments = Vec::new();
                        for part in parts {
                            if let ContentPart::Media(media) = part {
                                attachments.push(chat_media(media)?);
                            }
                        }
                        if !attachments.is_empty() {
                            messages.push(json!({"role":"user","content":attachments}));
                        }
                    }
                }
            }
        }
    }
    let mut body = json!({
        "model":request.model,
        "messages":messages,
        "stream":true,
        "stream_options":{"include_usage":true}
    });
    if !request.tools.is_empty() || has_tool_history {
        body["tools"] = json!(request.tools.iter().map(|tool| json!({
            "type":"function",
            "function":{"name":tool.name,"description":tool.description,"parameters":tool.input_schema}
        })).collect::<Vec<_>>());
    }
    if !request.tools.is_empty() {
        if let Some(choice) = &request.tool_choice {
            body["tool_choice"] = chat_tool_choice(choice);
        }
    }
    insert_generation(&mut body, request, "max_tokens", "stop");
    Ok(body)
}

fn wrapped_system_update(
    parts: &[ContentPart],
    protocol: TextProtocol,
) -> Result<String, CodecError> {
    let text = only_text(parts, protocol)?;
    let escaped = text
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;");
    Ok(format!("<system-update>\n{escaped}\n</system-update>"))
}

fn only_text(parts: &[ContentPart], protocol: TextProtocol) -> Result<String, CodecError> {
    let mut result = String::new();
    for part in parts {
        if let ContentPart::Text(text) = part {
            result.push_str(text);
        } else {
            return Err(unsupported(protocol, "system update must contain text"));
        }
    }
    Ok(result)
}

fn responses_media(media: &Media) -> Result<Value, CodecError> {
    let location = media_location(media)?;
    match media.kind {
        MediaKind::Image => Ok(json!({"type":"input_image","image_url":location})),
        MediaKind::Video => Ok(json!({"type":"input_video","video_url":location})),
        MediaKind::Audio => Ok(json!({"type":"input_audio","audio_url":location})),
        MediaKind::Document => {
            let filename = document_filename(media);
            if location.starts_with("data:") {
                Ok(json!({"type":"input_file","filename":filename,"file_data":location}))
            } else {
                Ok(json!({"type":"input_file","filename":filename,"file_url":location}))
            }
        }
    }
}

fn responses_tool_output(result: &ToolResult) -> Result<Value, CodecError> {
    match result {
        ToolResult::Text(text) => Ok(json!(text)),
        ToolResult::Content(parts) => {
            let mut output = Vec::new();
            for part in parts {
                output.push(match part {
                    ContentPart::Text(text) => json!({"type":"input_text","text":text}),
                    ContentPart::Media(media) => responses_media(media)?,
                    _ => return Err(unsupported(TextProtocol::Responses, "tool result item")),
                });
            }
            Ok(Value::Array(output))
        }
    }
}

fn responses_tool_choice(choice: &ToolChoice) -> Value {
    match choice {
        ToolChoice::Auto => json!("auto"),
        ToolChoice::None => json!("none"),
        ToolChoice::Required => json!("required"),
        ToolChoice::Named(name) => json!({"type":"function","name":name}),
    }
}

fn encode_responses(request: &TurnRequest) -> Result<Value, CodecError> {
    if !request.stop.is_empty() {
        return Err(unsupported(TextProtocol::Responses, "stop sequences"));
    }
    let mut input = Vec::<Value>::new();
    for message in &request.messages {
        match message.role {
            Role::System => input.push(json!({
                "type":"message","role":"developer",
                "content":only_text(&message.content,TextProtocol::Responses)?
            })),
            Role::User => {
                let mut content = Vec::new();
                for part in &message.content {
                    content.push(match part {
                        ContentPart::Text(text) => json!({"type":"input_text","text":text}),
                        ContentPart::Media(media) => responses_media(media)?,
                        _ => return Err(unsupported(TextProtocol::Responses, "user part")),
                    });
                }
                if !content.is_empty() {
                    input.push(json!({"type":"message","role":"user","content":content}));
                }
            }
            Role::Assistant => {
                let mut text = Vec::new();
                for part in &message.content {
                    match part {
                        ContentPart::Text(value) => {
                            text.push(json!({"type":"output_text","text":value}))
                        }
                        ContentPart::Reasoning {
                            continuation: Some(ReasoningContinuation::Responses { item }),
                            ..
                        } => {
                            flush_response_text(&mut text, &mut input);
                            let valid = item["type"] == "reasoning"
                                && item["id"].as_str().is_some_and(|id| !id.is_empty())
                                && item["encrypted_content"]
                                    .as_str()
                                    .is_some_and(|value| !value.is_empty());
                            if !valid {
                                return Err(CodecError::InvalidRequest(
                                    "invalid completed Responses reasoning item",
                                ));
                            }
                            input.push(item.clone());
                        }
                        ContentPart::Reasoning {
                            continuation: None, ..
                        } => {
                            return Err(CodecError::InvalidRequest(
                                "Responses reasoning lacks encrypted continuation",
                            ))
                        }
                        ContentPart::Reasoning { .. } | ContentPart::RedactedThinking { .. } => {
                            return Err(unsupported(
                                TextProtocol::Responses,
                                "reasoning belongs to a different provider",
                            ))
                        }
                        ContentPart::ToolCall {
                            id,
                            name,
                            input: args,
                        } => {
                            flush_response_text(&mut text, &mut input);
                            input.push(json!({"type":"function_call","call_id":id,"name":name,"arguments":args.to_string()}));
                        }
                        _ => return Err(unsupported(TextProtocol::Responses, "assistant part")),
                    }
                }
                flush_response_text(&mut text, &mut input);
            }
            Role::Tool => {
                for part in &message.content {
                    let ContentPart::ToolResult { id, result, .. } = part else {
                        return Err(unsupported(TextProtocol::Responses, "tool part"));
                    };
                    input.push(json!({"type":"function_call_output","call_id":id,"output":responses_tool_output(result)?}));
                }
            }
        }
    }
    let mut body = json!({
        "model":request.model,"input":input,"stream":true,"store":false,
        "include":["reasoning.encrypted_content"]
    });
    let instructions = request.system.join("\n");
    if !instructions.is_empty() {
        body["instructions"] = json!(instructions);
    }
    if request.readable_reasoning {
        body["reasoning"] = json!({"summary":"auto"});
    }
    if !request.tools.is_empty() {
        body["tools"] = json!(request
            .tools
            .iter()
            .map(|tool| json!({
                "type":"function","name":tool.name,"description":tool.description,
                "parameters":tool.input_schema,"strict":false
            }))
            .collect::<Vec<_>>());
        if let Some(choice) = &request.tool_choice {
            body["tool_choice"] = responses_tool_choice(choice);
        }
    }
    insert_generation(&mut body, request, "max_output_tokens", "stop");
    Ok(body)
}

fn flush_response_text(parts: &mut Vec<Value>, input: &mut Vec<Value>) {
    if !parts.is_empty() {
        input.push(json!({"type":"message","role":"assistant","status":"completed","content":std::mem::take(parts)}));
    }
}

fn anthropic_media(media: &Media) -> Result<Value, CodecError> {
    let location = media_location(media)?;
    if location.starts_with("http://") || location.starts_with("https://") {
        let kind = if media.kind == MediaKind::Image {
            "image"
        } else {
            "document"
        };
        return Ok(json!({"type":kind,"source":{"type":"url","url":location}}));
    }
    let (mime, encoded) = data_url(media)?;
    if media.kind == MediaKind::Image {
        return Ok(
            json!({"type":"image","source":{"type":"base64","media_type":mime,"data":encoded}}),
        );
    }
    if mime == "application/pdf" {
        return Ok(
            json!({"type":"document","source":{"type":"base64","media_type":mime,"data":encoded},"title":media.filename}),
        );
    }
    if mime == "text/plain" {
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .map_err(|_| CodecError::InvalidMedia("invalid base64 payload"))?;
        let text = String::from_utf8(bytes)
            .map_err(|_| CodecError::InvalidMedia("text file is not UTF-8"))?;
        return Ok(
            json!({"type":"document","source":{"type":"text","media_type":"text/plain","data":text},"title":media.filename}),
        );
    }
    // Messages has one block for any other file (Office, video): it carries the file's own type.
    Ok(
        json!({"type":"document","source":{"type":"base64","media_type":mime,"data":encoded},"title":media.filename}),
    )
}

pub(crate) fn valid_messages_provider_block(block: &Value) -> bool {
    let Some(kind) = block.get("type").and_then(Value::as_str) else {
        return false;
    };
    if kind == "server_tool_use" {
        return block
            .get("id")
            .and_then(Value::as_str)
            .is_some_and(|id| !id.is_empty())
            && block
                .get("name")
                .and_then(Value::as_str)
                .is_some_and(|name| !name.is_empty())
            && block.get("input").is_some_and(Value::is_object);
    }
    kind.ends_with("_tool_result")
        && kind.len() > "_tool_result".len()
        && block
            .get("tool_use_id")
            .and_then(Value::as_str)
            .is_some_and(|id| !id.is_empty())
        && block.get("content").is_some()
}

fn anthropic_tool_choice(choice: &ToolChoice) -> Value {
    match choice {
        ToolChoice::Auto => json!({"type":"auto"}),
        ToolChoice::None => json!({"type":"none"}),
        ToolChoice::Required => json!({"type":"any"}),
        ToolChoice::Named(name) => json!({"type":"tool","name":name}),
    }
}

fn scrub_tool_id(id: &str) -> String {
    id.chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-') {
                ch
            } else {
                '_'
            }
        })
        .collect()
}

fn messages_tool_ids(request: &TurnRequest) -> Result<HashMap<String, String>, CodecError> {
    let mut raw_ids = Vec::new();
    let mut seen = HashSet::new();
    let mut used = HashSet::new();
    for message in &request.messages {
        for part in &message.content {
            let id = match part {
                ContentPart::ToolCall { id, .. } | ContentPart::ToolResult { id, .. } => id,
                _ => continue,
            };
            if id.is_empty() {
                return Err(CodecError::InvalidRequest("tool ID is empty"));
            }
            if seen.insert(id.as_str()) {
                raw_ids.push(id);
            }
            if scrub_tool_id(id) == *id {
                used.insert(id.clone());
            }
        }
    }

    let mut mapped = HashMap::new();
    for raw in raw_ids {
        let candidate = scrub_tool_id(raw);
        if candidate == *raw {
            mapped.insert(raw.clone(), candidate);
            continue;
        }
        let mut unique = candidate.clone();
        let mut suffix = 1usize;
        while used.contains(&unique) {
            unique = format!("{candidate}_{suffix}");
            suffix = suffix
                .checked_add(1)
                .ok_or(CodecError::InvalidRequest("too many colliding tool IDs"))?;
        }
        used.insert(unique.clone());
        mapped.insert(raw.clone(), unique);
    }
    Ok(mapped)
}

fn encode_messages(request: &TurnRequest) -> Result<Value, CodecError> {
    let tool_ids = messages_tool_ids(request)?;
    let mut messages = Vec::<Value>::new();
    for (index, message) in request.messages.iter().enumerate() {
        match message.role {
            Role::System if native_system(TextProtocol::Messages, request, index) => {
                let mut blocks = Vec::new();
                for part in &message.content {
                    blocks.push(match part {
                        ContentPart::Text(text) => json!({"type":"text","text":text}),
                        ContentPart::ToolAddition(tool) => json!({
                            "type":"tool_addition",
                            "tool":{"type":"tool_definition","definition":{
                                "name":tool.name,"description":tool.description,
                                "input_schema":tool.input_schema
                            }}
                        }),
                        _ => return Err(unsupported(TextProtocol::Messages, "system part")),
                    });
                }
                match messages.last_mut() {
                    Some(last) if last["role"] == "system" => {
                        last["content"]
                            .as_array_mut()
                            .expect("array")
                            .extend(blocks);
                    }
                    _ => messages.push(json!({"role":"system","content":blocks})),
                }
            }
            Role::System => {
                let text = wrapped_system_update(&message.content, TextProtocol::Messages)?;
                append_anthropic_user(&mut messages, json!({"type":"text","text":text}));
            }
            Role::User => {
                let mut content = Vec::new();
                for part in &message.content {
                    content.push(match part {
                        ContentPart::Text(text) => json!({"type":"text","text":text}),
                        ContentPart::Media(media) => anthropic_media(media)?,
                        _ => return Err(unsupported(TextProtocol::Messages, "user part")),
                    });
                }
                if !content.is_empty() {
                    messages.push(json!({"role":"user","content":content}));
                }
            }
            Role::Assistant => {
                let mut content = Vec::new();
                for part in &message.content {
                    content.push(match part {
                        ContentPart::Text(text) => json!({"type":"text","text":text}),
                        ContentPart::Reasoning {
                            text,
                            continuation: Some(ReasoningContinuation::Messages { signature }),
                        } if !signature.is_empty() => {
                            json!({"type":"thinking","thinking":text,"signature":signature})
                        }
                        ContentPart::Reasoning {
                            continuation: None, ..
                        } => {
                            return Err(CodecError::InvalidRequest(
                                "Messages thinking lacks signature",
                            ))
                        }
                        ContentPart::Reasoning {
                            continuation: Some(ReasoningContinuation::Messages { .. }),
                            ..
                        } => {
                            return Err(CodecError::InvalidRequest(
                                "Messages thinking lacks signature",
                            ))
                        }
                        ContentPart::Reasoning { .. } => {
                            return Err(unsupported(
                                TextProtocol::Messages,
                                "reasoning belongs to a different provider",
                            ))
                        }
                        ContentPart::RedactedThinking { data } if !data.is_empty() => {
                            json!({"type":"redacted_thinking","data":data})
                        }
                        ContentPart::RedactedThinking { .. } => {
                            return Err(CodecError::InvalidRequest(
                                "Messages redacted thinking lacks data",
                            ))
                        }
                        ContentPart::ProviderBlock { protocol, block } => {
                            if *protocol != TextProtocol::Messages {
                                return Err(unsupported(
                                    TextProtocol::Messages,
                                    "provider block belongs to a different protocol",
                                ));
                            }
                            if !valid_messages_provider_block(block) {
                                return Err(CodecError::InvalidRequest(
                                    "invalid Messages provider block",
                                ));
                            }
                            block.clone()
                        }
                        ContentPart::ToolCall { id, name, input } => {
                            let mapped_id = tool_ids
                                .get(id)
                                .ok_or(CodecError::InvalidRequest("tool ID is missing"))?;
                            json!({"type":"tool_use","id":mapped_id,"name":name,"input":input})
                        }
                        _ => return Err(unsupported(TextProtocol::Messages, "assistant part")),
                    });
                }
                if !content.is_empty() {
                    messages.push(json!({"role":"assistant","content":content}));
                }
            }
            Role::Tool => {
                for part in &message.content {
                    let ContentPart::ToolResult {
                        id,
                        result,
                        is_error,
                        ..
                    } = part
                    else {
                        return Err(unsupported(TextProtocol::Messages, "tool part"));
                    };
                    let result_content = match result {
                        ToolResult::Text(text) => json!(text),
                        ToolResult::Content(parts) => {
                            let mut content = Vec::new();
                            for part in parts {
                                content.push(match part {
                                    ContentPart::Text(text) => json!({"type":"text","text":text}),
                                    ContentPart::Media(media) => anthropic_media(media)?,
                                    _ => {
                                        return Err(unsupported(
                                            TextProtocol::Messages,
                                            "tool result item",
                                        ))
                                    }
                                });
                            }
                            Value::Array(content)
                        }
                    };
                    let mapped_id = tool_ids
                        .get(id)
                        .ok_or(CodecError::InvalidRequest("tool ID is missing"))?;
                    append_anthropic_user(
                        &mut messages,
                        json!({
                            "type":"tool_result","tool_use_id":mapped_id,
                            "content":result_content,"is_error":is_error
                        }),
                    );
                }
            }
        }
    }
    let system = request
        .system
        .iter()
        .filter(|s| !s.is_empty())
        .map(|s| json!({"type":"text","text":s}))
        .collect::<Vec<_>>();
    let mut body = json!({
        "model":request.model,"messages":messages,"stream":true,
        "max_tokens":request.max_output_tokens.unwrap_or(32_000)
    });
    if !system.is_empty() {
        body["system"] = Value::Array(system);
    }
    if !request.tools.is_empty() {
        body["tools"] = json!(request
            .tools
            .iter()
            .map(|tool| json!({
                "name":tool.name,"description":tool.description,"input_schema":tool.input_schema
            }))
            .collect::<Vec<_>>());
        if let Some(choice) = &request.tool_choice {
            body["tool_choice"] = anthropic_tool_choice(choice);
        }
    }
    if let Some(value) = request.temperature {
        body["temperature"] = json!(value);
    }
    if let Some(value) = request.top_p {
        body["top_p"] = json!(value);
    }
    if !request.stop.is_empty() {
        body["stop_sequences"] = json!(request.stop);
    }
    // Current Claude models think adaptively but return empty thinking text
    // unless a summary is asked for.
    if request.readable_reasoning {
        body["thinking"] = json!({"type":"adaptive","display":"summarized"});
    }
    Ok(body)
}

fn append_anthropic_user(messages: &mut Vec<Value>, block: Value) {
    if let Some(last) = messages.last_mut() {
        if last["role"] == "user" {
            last["content"].as_array_mut().expect("array").push(block);
            return;
        }
    }
    messages.push(json!({"role":"user","content":[block]}));
}

fn insert_generation(body: &mut Value, request: &TurnRequest, max_field: &str, stop_field: &str) {
    let obj: &mut Map<String, Value> = body.as_object_mut().expect("request object");
    if let Some(max) = request.max_output_tokens {
        obj.insert(max_field.into(), json!(max));
    }
    if let Some(temp) = request.temperature {
        obj.insert("temperature".into(), json!(temp));
    }
    if let Some(top_p) = request.top_p {
        obj.insert("top_p".into(), json!(top_p));
    }
    if !request.stop.is_empty() {
        obj.insert(stop_field.into(), json!(request.stop));
    }
}

fn merge_json(target: &mut Value, value: &Value) {
    match (target, value) {
        (Value::Object(target), Value::Object(value)) => {
            for (key, value) in value {
                merge_json(target.entry(key.clone()).or_insert(Value::Null), value);
            }
        }
        (target, value) => *target = value.clone(),
    }
}
