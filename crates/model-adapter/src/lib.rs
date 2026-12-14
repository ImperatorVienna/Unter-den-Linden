//! Bridges the synchronous durable executor with the cancellable streaming
//! transport. A host must run `step` on a blocking worker, never a Tokio event
//! worker. Only explicitly recognized legacy history is projected.

use base64::Engine;
use linden_executor::ProviderFailure;
use linden_executor::{
    compaction::{GeneratedSummary, SummaryGenerator},
    Cancellation, ModelClient, ModelContext, ModelFailure,
};
use linden_model_http::{GatewayModelClient, RelayRefusal, RetryPolicy, TransportError};
use linden_protocol::{
    resolve_context_updates, ContentPart, ContextUpdates, Media, MediaKind, Message, OutputEvent,
    OutputPart, ReasoningContinuation, Role, TextProtocol, ToolChoice, ToolDefinition, ToolResult,
    TurnOutput, TurnRequest,
};
use linden_session_store::{is_settled, MessageRecord};
use serde_json::Value;
use std::{fmt, time::Duration};
use tokio::runtime::{Builder, Runtime};
use tokio_util::sync::CancellationToken;
use url::Url;

mod reasoning_binding;

#[derive(Clone, Debug)]
pub struct ModelSettings {
    pub protocol: TextProtocol,
    pub model_id: String,
    pub system: Vec<String>,
    pub tools: Vec<ToolDefinition>,
    pub max_output_tokens: Option<u32>,
}

/// Generation options supplied explicitly by the host for ordinary model steps.
/// The default leaves every option unset and preserves the existing wire request.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ModelGenerationOptions {
    pub tool_choice: Option<ToolChoice>,
    pub temperature: Option<f64>,
    pub top_p: Option<f64>,
    pub stop: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProjectionError {
    UnsupportedMessage { index: usize, kind: String },
    InvalidBody { index: usize },
    UnsupportedPart { index: usize, part_index: usize },
}

impl fmt::Display for ProjectionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedMessage { index, kind } => {
                write!(f, "unsupported history message {index} ({kind})")
            }
            Self::InvalidBody { index } => write!(f, "invalid history message body at {index}"),
            Self::UnsupportedPart { index, part_index } => write!(
                f,
                "unsupported history part {part_index} in message {index}"
            ),
        }
    }
}

impl std::error::Error for ProjectionError {}

/// A system record's text, then any tool definitions an instruction notice
/// added mid-conversation (`metadata.toolAdditions`, written by the store).
fn system_parts(body: &Value, index: usize) -> Result<Vec<ContentPart>, ProjectionError> {
    let mut parts = text_parts(body, index)?;
    if body["linden_instruction_notice"] != 1 {
        return Ok(parts);
    }
    let Some(additions) = body.pointer("/metadata/toolAdditions") else {
        return Ok(parts);
    };
    for tool in additions
        .as_array()
        .ok_or(ProjectionError::InvalidBody { index })?
    {
        let (Some(name), Some(description), Some(input_schema)) = (
            tool["name"].as_str(),
            tool["description"].as_str(),
            tool.get("input_schema").filter(|schema| schema.is_object()),
        ) else {
            return Err(ProjectionError::InvalidBody { index });
        };
        parts.push(ContentPart::ToolAddition(ToolDefinition {
            name: name.to_owned(),
            description: description.to_owned(),
            input_schema: input_schema.clone(),
        }));
    }
    Ok(parts)
}

fn text_parts(body: &Value, index: usize) -> Result<Vec<ContentPart>, ProjectionError> {
    if let Some(parts) = body.get("parts") {
        let parts = parts
            .as_array()
            .ok_or(ProjectionError::InvalidBody { index })?;
        return parts
            .iter()
            .enumerate()
            .map(
                |(part_index, part)| match part.get("type").and_then(Value::as_str) {
                    Some("text") => part
                        .get("text")
                        .and_then(Value::as_str)
                        .map(|text| ContentPart::Text(text.to_owned()))
                        .ok_or(ProjectionError::InvalidBody { index }),
                    _ => Err(ProjectionError::UnsupportedPart { index, part_index }),
                },
            )
            .collect();
    }
    body.get("text")
        .and_then(Value::as_str)
        .map(|text| vec![ContentPart::Text(text.to_owned())])
        .ok_or(ProjectionError::InvalidBody { index })
}

fn user_media_part(
    part: &Value,
    index: usize,
    part_index: usize,
) -> Result<ContentPart, ProjectionError> {
    let object = part
        .as_object()
        .ok_or(ProjectionError::InvalidBody { index })?;
    if object.keys().any(|key| {
        !matches!(
            key.as_str(),
            "type" | "kind" | "mime_type" | "location" | "filename"
        )
    }) {
        return Err(ProjectionError::UnsupportedPart { index, part_index });
    }
    let kind = match part.get("kind").and_then(Value::as_str) {
        Some("image") => MediaKind::Image,
        Some("video") => MediaKind::Video,
        Some("audio") => MediaKind::Audio,
        Some("document") => MediaKind::Document,
        _ => return Err(ProjectionError::InvalidBody { index }),
    };
    let mime_type = part
        .get("mime_type")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .ok_or(ProjectionError::InvalidBody { index })?;
    if (kind == MediaKind::Image && !mime_type.starts_with("image/"))
        || (kind == MediaKind::Video && !mime_type.starts_with("video/"))
        || (kind == MediaKind::Audio && !mime_type.starts_with("audio/"))
    {
        return Err(ProjectionError::InvalidBody { index });
    }
    let location = part
        .get("location")
        .and_then(Value::as_str)
        .ok_or(ProjectionError::InvalidBody { index })?;
    let valid_location = location.starts_with("https://")
        || location.starts_with("http://")
        || location
            .strip_prefix("data:")
            .and_then(|tail| tail.split_once(";base64,"))
            .is_some_and(|(mime, data)| mime == mime_type && !data.is_empty());
    if !valid_location {
        return Err(ProjectionError::InvalidBody { index });
    }
    let filename = match part.get("filename") {
        None | Some(Value::Null) => None,
        Some(Value::String(value)) => Some(value.clone()),
        _ => return Err(ProjectionError::InvalidBody { index }),
    };
    Ok(ContentPart::Media(Media {
        kind,
        mime_type: mime_type.to_owned(),
        location: location.to_owned(),
        filename,
    }))
}

fn valid_inline_text_name(name: &str) -> bool {
    !name.trim().is_empty()
        && name.encode_utf16().count() <= 200
        && name != "."
        && name != ".."
        && !name
            .chars()
            .any(|ch| ch.is_control() || matches!(ch, '/' | '\\'))
}

fn versioned_attachment_text(file: &Value) -> Option<String> {
    let mime = file.get("mime")?.as_str()?;
    let source = file.get("source")?.as_object()?;
    let source_type = source.get("type")?.as_str()?;
    let uri = match source_type {
        "inline" if source.len() == 1 => None,
        "uri" if source.len() == 2 => Some(source.get("uri")?.as_str()?),
        _ => return None,
    };
    let encoded = file.get("data")?.as_str()?;
    if source_type == "inline" && (encoded.is_empty() || encoded.len() > (50_000_000 / 3 + 1) * 4) {
        return None;
    }
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(encoded)
        .ok()?;
    if (source_type == "inline" && bytes.is_empty())
        || (source_type == "inline" && bytes.len() > 50_000_000)
        || base64::engine::general_purpose::STANDARD.encode(&bytes) != encoded
    {
        return None;
    }
    let body = std::str::from_utf8(&bytes).ok()?;
    let label = match mime {
        "application/x-directory" => format!(
            "Attached directory: {}",
            Url::parse(uri?).ok()?.to_file_path().ok()?.display()
        ),
        "text/plain" => {
            let name = file.get("name").and_then(Value::as_str);
            let label = match source_type {
                "inline" if valid_inline_text_name(name?) => name?,
                "uri" => name.or(uri)?,
                _ => return None,
            };
            format!("Attached file: {label}")
        }
        _ => return None,
    };
    let mut result = format!("\n\n{label}");
    if let Some(description) = file.get("description").and_then(Value::as_str) {
        result.push_str(&format!("\nDescription: {description}"));
    }
    if mime == "text/plain" || !body.is_empty() {
        result.push_str("\n\n");
        result.push_str(body);
    }
    Some(result)
}

fn versioned_attachment_matches(file: &Value, part: &Value) -> bool {
    let (Some(mime), Some(encoded)) = (
        file.get("mime").and_then(Value::as_str),
        file.get("data").and_then(Value::as_str),
    ) else {
        return false;
    };
    if matches!(mime, "text/plain" | "application/x-directory")
        && part.get("type").and_then(Value::as_str) == Some("text")
    {
        return versioned_attachment_text(file)
            .is_some_and(|text| part == &serde_json::json!({"type":"text","text":text}));
    }
    if file.pointer("/source/type").and_then(Value::as_str) != Some("inline")
        && file.pointer("/source/type").and_then(Value::as_str) != Some("uri")
    {
        return false;
    }
    let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(encoded) else {
        return false;
    };
    if bytes.is_empty() || base64::engine::general_purpose::STANDARD.encode(bytes) != encoded {
        return false;
    }
    part.get("type").and_then(Value::as_str) == Some("media")
        && part.get("mime_type").and_then(Value::as_str) == Some(mime)
        && part.get("location").and_then(Value::as_str)
            == Some(format!("data:{mime};base64,{encoded}").as_str())
        && part.get("filename") == Some(file.get("name").unwrap_or(&Value::Null))
}

fn user_parts_raw(body: &Value, index: usize) -> Result<Vec<ContentPart>, ProjectionError> {
    if body.pointer("/executor/version").and_then(Value::as_u64) != Some(1) {
        // Pre-engine Linden history keeps inline attachments in `files`. Keep
        // them on the original user turn when projecting subsequent messages.
        let Some(files) = body.get("files") else {
            return text_parts(body, index);
        };
        let files = files
            .as_array()
            .ok_or(ProjectionError::InvalidBody { index })?;
        if files.is_empty() {
            return text_parts(body, index);
        }
        if body.get("parts").is_some() {
            return Err(ProjectionError::InvalidBody { index });
        }
        let text = body
            .get("text")
            .and_then(Value::as_str)
            .ok_or(ProjectionError::InvalidBody { index })?;
        let mut content = vec![ContentPart::Text(text.to_owned())];
        for (part_index, file) in files.iter().enumerate() {
            let object = file
                .as_object()
                .ok_or(ProjectionError::InvalidBody { index })?;
            if object
                .keys()
                .any(|key| !matches!(key.as_str(), "data" | "mime" | "source" | "name"))
                || file.pointer("/source/type").and_then(Value::as_str) != Some("inline")
                || file["source"]
                    .as_object()
                    .is_none_or(|source| source.len() != 1)
            {
                return Err(ProjectionError::UnsupportedPart { index, part_index });
            }
            let data = file["data"]
                .as_str()
                .filter(|value| !value.is_empty())
                .ok_or(ProjectionError::InvalidBody { index })?;
            base64::engine::general_purpose::STANDARD
                .decode(data)
                .map_err(|_| ProjectionError::InvalidBody { index })?;
            let mime_type = file["mime"]
                .as_str()
                .filter(|value| !value.is_empty() && !value.contains([';', ',', '\n', '\r']))
                .ok_or(ProjectionError::InvalidBody { index })?;
            let kind = if mime_type.starts_with("image/") {
                MediaKind::Image
            } else if mime_type.starts_with("video/") {
                MediaKind::Video
            } else if mime_type.starts_with("audio/") {
                MediaKind::Audio
            } else {
                MediaKind::Document
            };
            let filename = file["name"]
                .as_str()
                .map(str::to_owned)
                .ok_or(ProjectionError::InvalidBody { index })?;
            content.push(ContentPart::Media(Media {
                kind,
                mime_type: mime_type.to_owned(),
                location: format!("data:{mime_type};base64,{data}"),
                filename: Some(filename),
            }));
        }
        return Ok(content);
    }
    let parts = body
        .get("parts")
        .and_then(Value::as_array)
        .ok_or(ProjectionError::InvalidBody { index })?;
    let plain = body
        .get("text")
        .and_then(Value::as_str)
        .ok_or(ProjectionError::InvalidBody { index })?;
    let mut combined_text = String::new();
    let mut content = Vec::with_capacity(parts.len());
    for (part_index, part) in parts.iter().enumerate() {
        match part.get("type").and_then(Value::as_str) {
            Some("text") => {
                let object = part
                    .as_object()
                    .ok_or(ProjectionError::InvalidBody { index })?;
                if object
                    .keys()
                    .any(|key| !matches!(key.as_str(), "type" | "text"))
                {
                    return Err(ProjectionError::UnsupportedPart { index, part_index });
                }
                let text = part
                    .get("text")
                    .and_then(Value::as_str)
                    .ok_or(ProjectionError::InvalidBody { index })?;
                combined_text.push_str(text);
                content.push(ContentPart::Text(text.to_owned()));
            }
            Some("media") => content.push(user_media_part(part, index, part_index)?),
            _ => return Err(ProjectionError::UnsupportedPart { index, part_index }),
        }
    }
    let files = body.get("files").and_then(Value::as_array);
    match files.filter(|files| !files.is_empty()) {
        Some(files) => {
            if parts.len() != files.len() + 1
                || parts[0] != serde_json::json!({"type":"text","text":plain})
                || !files
                    .iter()
                    .zip(parts.iter().skip(1))
                    .all(|(file, part)| versioned_attachment_matches(file, part))
            {
                return Err(ProjectionError::InvalidBody { index });
            }
        }
        None if combined_text != plain || content.is_empty() => {
            return Err(ProjectionError::InvalidBody { index });
        }
        None => {}
    }
    Ok(content)
}

fn user_parts(body: &Value, index: usize) -> Result<Vec<ContentPart>, ProjectionError> {
    let mut parts = user_parts_raw(body, index)?;
    let marker = &body["executor"]["trusted_skill_attachments"];
    if marker.is_null() {
        // Imported old history can contain cached skill text; it was not
        // resolved from this account's live catalog and must not gain new
        // instruction authority merely because it appears in a user row.
        return Ok(parts);
    }
    if marker != 1 || body.pointer("/executor/version").and_then(Value::as_u64) != Some(1) {
        return Err(ProjectionError::InvalidBody { index });
    }
    let skills = body["skills"]
        .as_array()
        .filter(|skills| !skills.is_empty() && skills.len() <= 16)
        .ok_or(ProjectionError::InvalidBody { index })?;
    let mut total = 0usize;
    let mut seen = std::collections::HashSet::new();
    for skill in skills {
        let object = skill
            .as_object()
            .ok_or(ProjectionError::InvalidBody { index })?;
        if object
            .keys()
            .any(|key| !matches!(key.as_str(), "id" | "name" | "text" | "mention"))
        {
            return Err(ProjectionError::InvalidBody { index });
        }
        let (Some(id), Some(name), Some(content)) = (
            skill["id"].as_str(),
            skill["name"].as_str(),
            skill["text"].as_str(),
        ) else {
            return Err(ProjectionError::InvalidBody { index });
        };
        total = total.saturating_add(name.len() + content.len());
        if id.is_empty()
            || id.len() > 200
            || id == "."
            || id == ".."
            || id
                .chars()
                .any(|ch| ch.is_control() || matches!(ch, '/' | '\\'))
            || !seen.insert(id)
            || total > 512 * 1024
        {
            return Err(ProjectionError::InvalidBody { index });
        }
        // Skill instructions are selected by the user, not by a trusted
        // system/developer role. Keep them in the same user turn as the text.
        parts.push(ContentPart::Text(format!(
            "Selected skill for this user turn: {name} ({id})\n{content}"
        )));
    }
    Ok(parts)
}

fn retired_code_tool(name: &str) -> bool {
    matches!(name, "execute" | "search")
}

fn historical_tool_record(id: &str, name: &str, state: &Value) -> String {
    format!(
        "Historical tool record (already recorded; never re-execute this call):\n{}",
        serde_json::json!({"id": id, "name": name, "state": state})
    )
}

fn legacy_assistant_parts(body: &Value, index: usize) -> Result<Vec<ContentPart>, ProjectionError> {
    if body.get("type").and_then(Value::as_str) != Some("assistant")
        || !is_settled("assistant", body)
    {
        return Err(ProjectionError::InvalidBody { index });
    }
    let parts = body
        .get("content")
        .and_then(Value::as_array)
        .ok_or(ProjectionError::InvalidBody { index })?;
    parts
        .iter()
        .enumerate()
        .map(|(part_index, part)| {
            let item = match part.get("type").and_then(Value::as_str) {
                Some("text") => ContentPart::Text(
                    part.get("text")
                        .and_then(Value::as_str)
                        .ok_or(ProjectionError::InvalidBody { index })?
                        .to_owned(),
                ),
                Some("reasoning") => ContentPart::Text(format!(
                    "Historical reasoning (provider continuation unavailable):\n{}",
                    part.get("text")
                        .and_then(Value::as_str)
                        .ok_or(ProjectionError::InvalidBody { index })?
                )),
                Some("tool") => {
                    let id = part
                        .get("id")
                        .and_then(Value::as_str)
                        .filter(|value| !value.is_empty())
                        .ok_or(ProjectionError::InvalidBody { index })?;
                    let name = part
                        .get("name")
                        .and_then(Value::as_str)
                        .filter(|value| !value.is_empty())
                        .ok_or(ProjectionError::InvalidBody { index })?;
                    let state = part
                        .get("state")
                        .and_then(Value::as_object)
                        .ok_or(ProjectionError::InvalidBody { index })?;
                    let status = state
                        .get("status")
                        .and_then(Value::as_str)
                        .ok_or(ProjectionError::InvalidBody { index })?;
                    let input = state
                        .get("input")
                        .ok_or(ProjectionError::InvalidBody { index })?;
                    let valid = match status {
                        "streaming" => input.is_string(),
                        "running" => input.is_object(),
                        "completed" => {
                            input.is_object()
                                && state.get("content").is_some_and(|content| {
                                    content.as_array().is_some_and(|items| {
                                        items.iter().all(|item| {
                                            match item.get("type").and_then(Value::as_str) {
                                                Some("text") => {
                                                    item.get("text").is_some_and(Value::is_string)
                                                }
                                                Some("file") => {
                                                    item.get("uri").is_some_and(Value::is_string)
                                                        && item
                                                            .get("mime")
                                                            .is_some_and(Value::is_string)
                                                }
                                                _ => false,
                                            }
                                        })
                                    })
                                })
                        }
                        "error" => {
                            input.is_object() && state.get("error").is_some_and(Value::is_object)
                        }
                        _ => false,
                    };
                    if !valid {
                        return Err(ProjectionError::InvalidBody { index });
                    }
                    let mut historical = serde_json::Map::new();
                    historical.insert("status".into(), Value::String(status.into()));
                    historical.insert("input".into(), input.clone());
                    if let Some(content) = state.get("content") {
                        historical.insert("content".into(), content.clone());
                    }
                    if let Some(error) = state.get("error") {
                        historical.insert("error".into(), error.clone());
                    }
                    ContentPart::Text(historical_tool_record(id, name, &Value::Object(historical)))
                }
                _ => return Err(ProjectionError::UnsupportedPart { index, part_index }),
            };
            Ok(item)
        })
        .collect()
}

/// A checkpoint changes only the model view. Original messages remain in
/// durable history for display/export. System records before the summarized
/// prefix survive so a model-produced summary cannot replace higher-priority
/// instructions; the recent tail is sent after the summary, in original order.
fn active_compaction(history: &[MessageRecord]) -> Result<Option<(usize, i64)>, ProjectionError> {
    let Some((index, record)) =
        history.iter().enumerate().rev().find(|(_, record)| {
            record.kind == "compaction" && record.body.get("checkpoint").is_some()
        })
    else {
        return Ok(None);
    };
    let checkpoint = &record.body["checkpoint"];
    let through_seq = checkpoint["through_seq"]
        .as_i64()
        .ok_or(ProjectionError::InvalidBody { index })?;
    let source_last_seq = checkpoint["source_last_seq"]
        .as_i64()
        .ok_or(ProjectionError::InvalidBody { index })?;
    if !is_settled("compaction", &record.body)
        || checkpoint["version"] != 1
        || through_seq < 1
        || source_last_seq < through_seq
        || source_last_seq >= record.seq
        || !history[..index]
            .iter()
            .any(|message| message.seq == through_seq)
        || !history[..index]
            .iter()
            .any(|message| message.seq == source_last_seq)
        || record
            .body
            .get("text")
            .and_then(Value::as_str)
            .is_none_or(str::is_empty)
    {
        return Err(ProjectionError::InvalidBody { index });
    }
    Ok(Some((index, through_seq)))
}

/// Whether `protocol` can replay this part as it is. Each provider accepts
/// back only its own reasoning form: Messages its signed thinking and
/// redacted thinking, Responses its encrypted reasoning item, Chat
/// Completions plain reasoning text. Text, tool calls and every other part
/// are always replayable.
fn replayable(protocol: TextProtocol, part: &ContentPart) -> bool {
    match part {
        ContentPart::Reasoning { continuation, .. } => match (protocol, continuation) {
            (TextProtocol::ChatCompletions, None) => true,
            (TextProtocol::Responses, Some(ReasoningContinuation::Responses { .. })) => true,
            (TextProtocol::Messages, Some(ReasoningContinuation::Messages { signature })) => {
                !signature.is_empty()
            }
            _ => false,
        },
        ContentPart::RedactedThinking { .. } => protocol == TextProtocol::Messages,
        _ => true,
    }
}

/// Removes the parts `protocol` cannot replay from one message; false when an
/// assistant message is left with nothing to send.
fn keep_replayable_parts(protocol: TextProtocol, message: &mut Message) -> bool {
    let before = message.content.len();
    message.content.retain(|part| replayable(protocol, part));
    !(message.role == Role::Assistant && before > 0 && message.content.is_empty())
}

/// Reasoning a provider cannot accept back is display-only: it stays in the
/// stored conversation but is left out of the request. This covers the
/// reasoning a stopped step streamed before its proof arrived (Anthropic sends
/// the signature only when a thinking block ends), reasoning another provider
/// produced before a model switch, and transferred records whose proofs were
/// cleared. Sending it would make the provider (or the encoder) reject the
/// whole request, so the conversation could never continue. An assistant
/// message that held only such reasoning is dropped. Text and tool calls are
/// never removed. See docs/spec/model-protocol.zh-CN.md, "思考回传".
pub fn keep_replayable_reasoning(protocol: TextProtocol, messages: &mut Vec<Message>) {
    messages.retain_mut(|message| keep_replayable_parts(protocol, message));
}

/// Maps only body formats whose semantics this core actually owns. Old settled
/// assistant tool records become non-callable historical text; their original
/// JSON stays in the store for display/export. Unknown variants fail closed.
pub fn project_history(history: &[MessageRecord]) -> Result<Vec<Message>, ProjectionError> {
    Ok(project_history_with_sources(history)?
        .into_iter()
        .map(|(_, message)| message)
        .collect())
}

/// Each projected message with the index of the record it came from.
fn project_history_with_sources(
    history: &[MessageRecord],
) -> Result<Vec<(usize, Message)>, ProjectionError> {
    let active = active_compaction(history)?;
    // Every compaction shortens the long tool results it saw: a summary those
    // it keeps after its summarized prefix, a trim-only compaction (whose
    // record carries no prompt content) all of them.
    let latest = |field: &str, pointer: &str| {
        history
            .iter()
            .rev()
            .find(|record| record.kind == "compaction" && record.body.get(field).is_some())
            .and_then(|record| record.body.pointer(pointer))
            .and_then(Value::as_i64)
            .unwrap_or(0)
    };
    let trimmed_through = latest("trim", "/trim/through_seq")
        .max(latest("checkpoint", "/checkpoint/source_last_seq"));
    let mut ordered = Vec::with_capacity(history.len());
    match active {
        None => ordered.extend(history.iter().enumerate()),
        Some((checkpoint_index, through_seq)) => {
            ordered.extend(history.iter().enumerate().filter(|(index, record)| {
                *index < checkpoint_index && record.seq <= through_seq && record.kind == "system"
            }));
            ordered.push((checkpoint_index, &history[checkpoint_index]));
            ordered.extend(
                history.iter().enumerate().filter(|(index, record)| {
                    *index != checkpoint_index && record.seq > through_seq
                }),
            );
            // Native instruction notices before the checkpoint are already
            // represented by the new frozen epoch baseline. Keep ordinary
            // historical system records and notices after the checkpoint.
            let checkpoint_seq = history[checkpoint_index].seq;
            ordered.retain(|(_, record)| {
                record.seq > checkpoint_seq
                    || record.kind != "system"
                    || record.body["linden_instruction_notice"] != 1
            });
        }
    }
    for (index, record) in &ordered {
        let body = &record.body;
        let valid = match record.kind.as_str() {
            "agent-switched" => body["agent"].is_string(),
            "model-switched" => {
                body["model"]["id"]
                    .as_str()
                    .is_some_and(|value| !value.is_empty())
                    && body["model"]["providerID"]
                        .as_str()
                        .is_some_and(|value| !value.is_empty())
            }
            "location-switched" => {
                body["location"]["directory"].is_string()
                    && body["location"].get("workspaceID").is_none()
            }
            "idle" => matches!(
                body["outcome"].as_str(),
                Some("succeeded" | "interrupted" | "failed")
            ),
            _ => continue,
        };
        if !valid
            || body["id"] != record.id
            || body["type"] != record.kind
            || !body["time"]["created"].is_i64()
        {
            return Err(ProjectionError::InvalidBody { index: *index });
        }
    }
    ordered
        .into_iter()
        // These are public transcript metadata, not model instructions. The
        // current session projection already carries its selected agent,
        // model and location; an idle marker and a failed old compaction have
        // no prompt content.
        .filter(|(_, record)| {
            !matches!(
                record.kind.as_str(),
                "agent-switched" | "model-switched" | "location-switched" | "idle"
            ) && !(record.kind == "compaction"
                && record.body.get("checkpoint").is_none()
                && (record.body["status"] == "failed" || record.body.get("trim").is_some()))
        })
        .map(|(index, record)| {
            let (role, content) = match record.kind.as_str() {
                "user" | "synthetic" => (Role::User, user_parts(&record.body, index)?),
                "skill" => {
                    if record.body["type"] != "skill"
                        || !record.body["skill"].is_string()
                        || !record.body["name"].is_string()
                    {
                        return Err(ProjectionError::InvalidBody { index });
                    }
                    (Role::User, text_parts(&record.body, index)?)
                }
                "system" => (Role::System, system_parts(&record.body, index)?),
                "shell" => {
                    let body = &record.body;
                    if body["type"] != "shell"
                        || !is_settled("shell", body)
                        || !body["shellID"].is_string()
                        || !body["command"].is_string()
                        || !body["time"]["created"].is_i64()
                        || body.get("output").is_some_and(|output| {
                            !output["output"].is_string()
                                || output["cursor"].as_u64().is_none()
                                || output["size"].as_u64().is_none()
                                || !output["truncated"].is_boolean()
                        })
                    {
                        return Err(ProjectionError::InvalidBody { index });
                    }
                    // A completed shell row is historical data, not a new
                    // command or a tool result to replay. Keep its output at
                    // user priority and preserve its position in the turn.
                    let historical = serde_json::json!({
                        "shellID": body["shellID"],
                        "command": body["command"],
                        "status": body["status"],
                        "output": body.get("output"),
                    });
                    (
                        Role::User,
                        vec![ContentPart::Text(format!(
                            "Historical local shell record (already executed; do not run again):\n{historical}"
                        ))],
                    )
                }
                // Summaries contain lower-trust user and tool content. Responses
                // maps System to developer, so a checkpoint must remain user data.
                "compaction" => {
                    if (record.body.get("status").is_some()
                        || record.body.get("checkpoint").is_some())
                        && !is_settled("compaction", &record.body)
                    {
                        return Err(ProjectionError::InvalidBody { index });
                    }
                    let parts = if record.body.get("checkpoint").is_none()
                        && record.body["status"] == "completed"
                    {
                        // Old public transcripts store the completed summary
                        // under `summary`; native checkpoints use `text`.
                        let summary = record.body["summary"]
                            .as_str()
                            .ok_or(ProjectionError::InvalidBody { index })?;
                        vec![ContentPart::Text(summary.to_owned())]
                    } else {
                        text_parts(&record.body, index)?
                    };
                    (Role::User, parts)
                },
                "assistant" => {
                    if record
                        .body
                        .pointer("/executor/version")
                        .and_then(Value::as_u64)
                        != Some(1)
                    {
                        (Role::Assistant, legacy_assistant_parts(&record.body, index)?)
                    } else {
                    let parts = record
                        .body
                        .get("parts")
                        .and_then(Value::as_array)
                        .ok_or(ProjectionError::InvalidBody { index })?;
                    let mut content = Vec::with_capacity(parts.len());
                    for (part_index, part) in parts.iter().enumerate() {
                        let item = match part.get("type").and_then(Value::as_str) {
                            Some("text") => ContentPart::Text(
                                part.get("text")
                                    .and_then(Value::as_str)
                                    .ok_or(ProjectionError::InvalidBody { index })?
                                    .to_owned(),
                            ),
                            Some("reasoning") => {
                                let continuation = match part.get("continuation") {
                                    None | Some(Value::Null) => None,
                                    Some(value) => Some(
                                        serde_json::from_value::<ReasoningContinuation>(
                                            value.clone(),
                                        )
                                        .map_err(|_| ProjectionError::InvalidBody { index })?,
                                    ),
                                };
                                ContentPart::Reasoning {
                                    text: part
                                        .get("text")
                                        .and_then(Value::as_str)
                                        .ok_or(ProjectionError::InvalidBody { index })?
                                        .to_owned(),
                                    continuation,
                                }
                            }
                            Some("redacted_thinking") => ContentPart::RedactedThinking {
                                data: part
                                    .get("data")
                                    .and_then(Value::as_str)
                                    .filter(|value| !value.is_empty())
                                    .ok_or(ProjectionError::InvalidBody { index })?
                                    .to_owned(),
                            },
                            Some("provider_block") => {
                                let protocol = serde_json::from_value::<TextProtocol>(
                                    part.get("protocol")
                                        .ok_or(ProjectionError::InvalidBody { index })?
                                        .clone(),
                                )
                                .map_err(|_| ProjectionError::InvalidBody { index })?;
                                let block = part
                                    .get("block")
                                    .filter(|block| block.is_object())
                                    .ok_or(ProjectionError::InvalidBody { index })?;
                                ContentPart::ProviderBlock {
                                    protocol,
                                    block: block.clone(),
                                }
                            }
                            Some("tool_call") => {
                                let id = part.get("id").and_then(Value::as_str)
                                    .ok_or(ProjectionError::InvalidBody { index })?;
                                let name = part.get("name").and_then(Value::as_str)
                                    .ok_or(ProjectionError::InvalidBody { index })?;
                                let input = part.get("input")
                                    .ok_or(ProjectionError::InvalidBody { index })?;
                                if retired_code_tool(name) {
                                    ContentPart::Text(historical_tool_record(
                                        id, name, &serde_json::json!({"status":"called","input":input})
                                    ))
                                } else {
                                    ContentPart::ToolCall {
                                        id: id.to_owned(), name: name.to_owned(), input: input.clone()
                                    }
                                }
                            },
                            _ => {
                                return Err(ProjectionError::UnsupportedPart { index, part_index })
                            }
                        };
                        content.push(item);
                    }
                    (Role::Assistant, content)
                    }
                }
                "tool" => {
                    if record
                        .body
                        .pointer("/executor/version")
                        .and_then(Value::as_u64)
                        != Some(1)
                    {
                        return Err(ProjectionError::InvalidBody { index });
                    }
                    let id = record
                        .body
                        .get("tool_call_id")
                        .and_then(Value::as_str)
                        .ok_or(ProjectionError::InvalidBody { index })?
                        .to_owned();
                    let name = record
                        .body
                        .get("name")
                        .and_then(Value::as_str)
                        .ok_or(ProjectionError::InvalidBody { index })?
                        .to_owned();
                    let stored = record
                        .body
                        .get("result")
                        .ok_or(ProjectionError::InvalidBody { index })?;
                    let trimmed = (record.seq <= trimmed_through)
                        .then(|| linden_feature_compaction::trim_tool_result(stored));
                    let result = trimmed.as_ref().unwrap_or(stored);
                    let is_error = record
                        .body
                        .get("is_error")
                        .and_then(Value::as_bool)
                        .ok_or(ProjectionError::InvalidBody { index })?;
                    if retired_code_tool(&name) {
                        (
                            Role::Assistant,
                            vec![ContentPart::Text(historical_tool_record(
                                &id,
                                &name,
                                &serde_json::json!({"status":if is_error { "error" } else { "completed" },"result":result}),
                            ))],
                        )
                    } else {
                        let (result, reported_error) = project_mcp_tool_result(result, index)?;
                        (
                            Role::Tool,
                            vec![ContentPart::ToolResult {
                                id,
                                name,
                                result,
                                is_error: is_error || reported_error,
                            }],
                        )
                    }
                }
                kind => {
                    return Err(ProjectionError::UnsupportedMessage {
                        index,
                        kind: kind.to_owned(),
                    })
                }
            };
            Ok((index, Message { role, content }))
        })
        .collect()
}

pub struct HttpModelAdapter {
    runtime: Runtime,
    client: GatewayModelClient,
    settings: ModelSettings,
    generation: ModelGenerationOptions,
    readable_reasoning: bool,
    reasoning_params: serde_json::Map<String, serde_json::Value>,
    on_event: Option<Box<dyn FnMut(OutputEvent) + Send>>,
    /// Prefix fingerprint of the last successful step; see `reasoning_binding`.
    reasoning_binding: Option<String>,
    context_updates: ContextUpdates,
    /// False for a model without tool support: tool additions in history
    /// are left out instead of becoming request tools.
    tool_additions: bool,
}

impl HttpModelAdapter {
    pub fn new(
        origin: &str,
        bearer: impl Into<String>,
        settings: ModelSettings,
    ) -> Result<Self, TransportError> {
        let client = GatewayModelClient::new(origin, bearer)?;
        let runtime = Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_| TransportError::ClientSetup)?;
        Ok(Self {
            runtime,
            client,
            settings,
            generation: ModelGenerationOptions::default(),
            readable_reasoning: false,
            reasoning_params: serde_json::Map::new(),
            on_event: None,
            reasoning_binding: None,
            context_updates: ContextUpdates::default(),
            tool_additions: true,
        })
    }

    /// Route a trusted desktop host's local text model through its fixed
    /// loopback `/local/v1` service; no HTTP request may configure this.
    pub fn new_local(
        origin: &str,
        bearer: impl Into<String>,
        settings: ModelSettings,
    ) -> Result<Self, TransportError> {
        let client = GatewayModelClient::new_local(origin, bearer)?;
        let runtime = Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_| TransportError::ClientSetup)?;
        Ok(Self {
            runtime,
            client,
            settings,
            generation: ModelGenerationOptions::default(),
            readable_reasoning: false,
            reasoning_params: serde_json::Map::new(),
            on_event: None,
            reasoning_binding: None,
            context_updates: ContextUpdates::default(),
            tool_additions: true,
        })
    }

    pub fn with_generation_options(mut self, options: ModelGenerationOptions) -> Self {
        self.generation = options;
        self
    }

    /// Request fields of the session's chosen thinking-effort level.
    pub fn with_reasoning_params(
        mut self,
        params: serde_json::Map<String, serde_json::Value>,
    ) -> Self {
        self.reasoning_params = params;
        self
    }

    /// Ask for the readable form of the model's reasoning; see
    /// `TurnRequest::readable_reasoning`.
    pub fn with_readable_reasoning(mut self, enabled: bool) -> Self {
        self.readable_reasoning = enabled;
        self
    }

    /// The selected model's append-only context forms, from the catalog.
    pub fn with_context_updates(mut self, updates: ContextUpdates) -> Self {
        self.context_updates = updates;
        self
    }

    /// Whether tools added mid-conversation reach this model at all.
    pub fn with_tool_additions(mut self, enabled: bool) -> Self {
        self.tool_additions = enabled;
        self
    }

    pub fn with_retry_policy(mut self, policy: RetryPolicy) -> Self {
        self.client = self.client.with_retry_policy(policy);
        self
    }

    pub fn on_event(mut self, callback: impl FnMut(OutputEvent) + Send + 'static) -> Self {
        self.on_event = Some(Box::new(callback));
        self
    }
}

fn model_failure(error: TransportError) -> ModelFailure {
    let kind = match &error {
        TransportError::Network => Some(ProviderFailure::Transport),
        TransportError::NetworkTimeout => Some(ProviderFailure::Timeout),
        TransportError::Relay(refusal) => Some(match refusal {
            RelayRefusal::SignIn => ProviderFailure::RelaySignIn,
            RelayRefusal::Off => ProviderFailure::RelayOff,
            RelayRefusal::Address => ProviderFailure::RelayAddress,
            RelayRefusal::Busy => ProviderFailure::RelayBusy,
        }),
        TransportError::HttpStatus(status) => match status.as_u16() {
            400 | 413 | 422 => Some(ProviderFailure::InvalidRequest),
            401 | 403 => Some(ProviderFailure::Auth),
            404 => Some(ProviderFailure::NoRoute),
            405 | 501 => Some(ProviderFailure::UnsupportedOperation),
            408 | 504 => Some(ProviderFailure::Timeout),
            429 => Some(ProviderFailure::RateLimit),
            502 | 503 => Some(ProviderFailure::Transport),
            _ => None,
        },
        _ => None,
    };
    match kind {
        Some(kind) => ModelFailure::Provider(kind),
        // Unknown provider responses must not expose response text or request
        // metadata; the executor projects this as a generic internal failure.
        None => ModelFailure::Failed("model step failed".into()),
    }
}

impl ModelClient for HttpModelAdapter {
    fn selected_model_id(&self) -> Option<&str> {
        Some(&self.settings.model_id)
    }

    fn reasoning_binding(&self) -> Option<&str> {
        self.reasoning_binding.as_deref()
    }

    fn step(
        &mut self,
        context: ModelContext<'_>,
        cancel: &dyn Cancellation,
    ) -> Result<TurnOutput, ModelFailure> {
        if cancel.is_cancelled() {
            return Err(ModelFailure::Cancelled);
        }
        let projected = project_history_with_sources(context.history)
            .map_err(|error| ModelFailure::Failed(error.to_string()))?;
        // Reasoning the selected protocol cannot replay is display-only (see
        // `keep_replayable_reasoning`); a message left empty goes with it, so
        // `stored` stays aligned with the messages actually sent.
        let projected = projected
            .into_iter()
            .filter_map(|(index, mut message)| {
                keep_replayable_parts(self.settings.protocol, &mut message)
                    .then_some((index, message))
            })
            .collect::<Vec<_>>();
        let stored = projected
            .iter()
            .map(|(index, _)| {
                let record = &context.history[*index];
                (record.kind == "assistant")
                    .then(|| record.body.pointer("/executor/reasoning_binding"))
                    .flatten()
                    .and_then(Value::as_str)
            })
            .collect::<Vec<_>>();
        let history = projected
            .into_iter()
            .map(|(_, message)| message)
            .collect::<Vec<_>>();
        self.reasoning_binding = None;
        let mut request = TurnRequest::new(self.settings.model_id.clone());
        request.system = self.settings.system.clone();
        request.messages = history;
        request.tools = self.settings.tools.clone();
        request.context_updates = self.context_updates;
        if !self.tool_additions {
            for message in &mut request.messages {
                message
                    .content
                    .retain(|part| !matches!(part, ContentPart::ToolAddition(_)));
            }
        }
        resolve_context_updates(self.settings.protocol, &mut request);
        let binding = reasoning_binding::bind(
            request.context_updates,
            &request.system,
            &request.tools,
            &mut request.messages,
            &stored,
        );
        request.max_output_tokens = self.settings.max_output_tokens;
        request.readable_reasoning = self.readable_reasoning;
        request.reasoning_params = self.reasoning_params.clone();
        request.tool_choice = self.generation.tool_choice.clone();
        request.temperature = self.generation.temperature;
        request.top_p = self.generation.top_p;
        request.stop = self.generation.stop.clone();
        let protocol = self.settings.protocol;
        let token = CancellationToken::new();
        let on_event = &mut self.on_event;
        let result = self.runtime.block_on(async {
            tokio::select! {
                result = self.client.stream_step(protocol, &request, &token, |event| {
                    if let Some(callback) = on_event.as_mut() { callback(event); }
                }) => result,
                _ = async {
                    loop {
                        if cancel.is_cancelled() { token.cancel(); return; }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                } => Err(TransportError::Cancelled),
            }
        });
        match result {
            Ok(output) => {
                self.reasoning_binding = Some(binding);
                Ok(output)
            }
            Err(TransportError::Cancelled) => Err(ModelFailure::Cancelled),
            Err(TransportError::ProviderQuota) => Err(ModelFailure::ProviderQuota),
            Err(TransportError::ContextOverflow) => Err(ModelFailure::ContextOverflow),
            Err(error) => Err(model_failure(error)),
        }
    }
}

impl SummaryGenerator for HttpModelAdapter {
    fn summarize(
        &mut self,
        prompt: &str,
        cancel: &dyn Cancellation,
    ) -> Result<GeneratedSummary, ModelFailure> {
        if cancel.is_cancelled() {
            return Err(ModelFailure::Cancelled);
        }
        let mut request = TurnRequest::new(self.settings.model_id.clone());
        request.system = self.settings.system.clone();
        request.messages = vec![Message {
            role: Role::User,
            content: vec![ContentPart::Text(prompt.to_owned())],
        }];
        request.max_output_tokens = self.settings.max_output_tokens;
        request.readable_reasoning = self.readable_reasoning;
        request.reasoning_params = self.reasoning_params.clone();
        // Summary generation is a single-purpose model request. Ordinary
        // registered tools are deliberately unavailable during this call.
        let token = CancellationToken::new();
        let result = self.runtime.block_on(async {
            tokio::select! {
                result = self.client.stream_step(self.settings.protocol, &request, &token, |_| {}) => result,
                _ = async {
                    loop {
                        if cancel.is_cancelled() { token.cancel(); return; }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                } => Err(TransportError::Cancelled),
            }
        });
        let output = match result {
            Ok(output) => output,
            Err(TransportError::Cancelled) => return Err(ModelFailure::Cancelled),
            Err(TransportError::ProviderQuota) => return Err(ModelFailure::ProviderQuota),
            Err(TransportError::ContextOverflow) => return Err(ModelFailure::ContextOverflow),
            Err(error) => return Err(model_failure(error)),
        };
        let usage = output.usage.clone();
        if output.provider_error.is_some() || output.finish_reason.as_deref() != Some("stop") {
            return Err(ModelFailure::Failed(
                "summary response did not finish normally".into(),
            ));
        }
        if output
            .parts
            .iter()
            .any(|part| matches!(part, OutputPart::ToolCall { .. }))
        {
            return Err(ModelFailure::Failed(
                "summary response tried to call a tool".into(),
            ));
        }
        let text = output
            .parts
            .into_iter()
            .filter_map(|part| match part {
                OutputPart::Text { text, .. } => Some(text),
                _ => None,
            })
            .collect::<String>();
        if text.trim().is_empty() {
            return Err(ModelFailure::Failed("summary response is empty".into()));
        }
        // A response without a usage report keeps the summary's usage unknown.
        Ok(GeneratedSummary {
            text,
            usage: Some(usage.unwrap_or_default()),
        })
    }
}

/// Keep ordinary tool JSON unchanged. Only an MCP result containing an image
/// needs structured projection: otherwise its Base64 would be injected as
/// ordinary text, and none of the three provider image paths would be used.
fn project_mcp_tool_result(
    result: &Value,
    index: usize,
) -> Result<(ToolResult, bool), ProjectionError> {
    const MAX_TEXT_BYTES: usize = 1024 * 1024;
    let reported_error = result
        .get("isError")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let Some(blocks) = result.get("content").and_then(Value::as_array) else {
        let projected = plain_tool_result(result);
        if matches!(&projected, ToolResult::Text(text) if text.len() > MAX_TEXT_BYTES) {
            return Err(ProjectionError::InvalidBody { index });
        }
        return Ok((projected, reported_error));
    };
    let has_image = blocks
        .iter()
        .any(|block| block.get("type").and_then(Value::as_str) == Some("image"));

    const MAX_BLOCKS: usize = 64;
    const MAX_IMAGE_BASE64_BYTES: usize = 8 * 1024 * 1024;
    const MAX_TOTAL_IMAGE_BYTES: usize = 16 * 1024 * 1024;
    const MAX_STRUCTURED_BYTES: usize = 128 * 1024;
    const MAX_OTHER_BLOCK_BYTES: usize = 128 * 1024;
    if blocks.len() > MAX_BLOCKS || result.get("isError").is_some_and(|flag| !flag.is_boolean()) {
        return Err(ProjectionError::InvalidBody { index });
    }
    let mut content = Vec::with_capacity(blocks.len() + 2);
    let mut total_image_bytes = 0usize;
    let mut total_text_bytes = 0usize;
    if reported_error {
        // Chat and Responses have no tool-result is_error field. Preserve the
        // MCP server's error classification in visible model text as well.
        content.push(ContentPart::Text("MCP tool reported an error.".into()));
    }
    for block in blocks {
        match block.get("type").and_then(Value::as_str) {
            Some("text") => {
                let text = block
                    .get("text")
                    .and_then(Value::as_str)
                    .ok_or(ProjectionError::InvalidBody { index })?;
                total_text_bytes = total_text_bytes.saturating_add(text.len());
                if total_text_bytes > MAX_TEXT_BYTES {
                    return Err(ProjectionError::InvalidBody { index });
                }
                content.push(ContentPart::Text(text.to_owned()));
            }
            Some("image") => {
                let mime = block
                    .get("mimeType")
                    .and_then(Value::as_str)
                    .ok_or(ProjectionError::InvalidBody { index })?;
                let encoded = block
                    .get("data")
                    .and_then(Value::as_str)
                    .filter(|data| !data.is_empty() && data.len() <= MAX_IMAGE_BASE64_BYTES)
                    .ok_or(ProjectionError::InvalidBody { index })?;
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(encoded)
                    .map_err(|_| ProjectionError::InvalidBody { index })?;
                total_image_bytes = total_image_bytes.saturating_add(bytes.len());
                if total_image_bytes > MAX_TOTAL_IMAGE_BYTES
                    || bytes.is_empty()
                    || base64::engine::general_purpose::STANDARD.encode(&bytes) != encoded
                    || !linden_session_store::media_validate::valid_image(mime, &bytes)
                {
                    return Err(ProjectionError::InvalidBody { index });
                }
                content.push(ContentPart::Media(Media {
                    kind: MediaKind::Image,
                    mime_type: mime.to_owned(),
                    location: format!("data:{mime};base64,{encoded}"),
                    filename: None,
                }));
            }
            Some(_) => {
                // Unknown binary payloads have no safe model-media mapping.
                // Never expose an opaque resource blob or audio data as Base64
                // text, even when its encoded representation is small.
                if block.get("data").is_some()
                    || block.get("blob").is_some()
                    || block.pointer("/resource/blob").is_some()
                    || block.pointer("/resource/data").is_some()
                {
                    return Err(ProjectionError::InvalidBody { index });
                }
                // Resource links and textual resource blocks remain bounded.
                let serialized = block.to_string();
                total_text_bytes = total_text_bytes.saturating_add(serialized.len());
                if serialized.len() > MAX_OTHER_BLOCK_BYTES || total_text_bytes > MAX_TEXT_BYTES {
                    return Err(ProjectionError::InvalidBody { index });
                }
                content.push(ContentPart::Text(format!(
                    "MCP content block: {serialized}"
                )));
            }
            None => return Err(ProjectionError::InvalidBody { index }),
        }
    }
    if let Some(structured) = result.get("structuredContent") {
        let serialized = structured.to_string();
        if serialized.len() > MAX_STRUCTURED_BYTES
            || total_text_bytes.saturating_add(serialized.len()) > MAX_TEXT_BYTES
        {
            return Err(ProjectionError::InvalidBody { index });
        }
        // Do not stringify the entire CallToolResult: that would add the
        // image's Base64 to the textual tool result as a second copy.
        content.push(ContentPart::Text(format!(
            "Structured MCP tool result: {serialized}"
        )));
    }
    if !has_image {
        // Preserve the established JSON text shape of ordinary MCP results,
        // but apply the same checked budget to their complete wire text.
        let serialized = result.to_string();
        if serialized.len() > MAX_TEXT_BYTES {
            return Err(ProjectionError::InvalidBody { index });
        }
        return Ok((ToolResult::Text(serialized), reported_error));
    }
    Ok((ToolResult::Content(content), reported_error))
}

fn plain_tool_result(result: &Value) -> ToolResult {
    ToolResult::Text(
        result
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| result.to_string()),
    )
}
