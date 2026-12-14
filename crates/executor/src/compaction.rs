//! A host-owned compaction control runner. The core plans and commits; a
//! generator injected by the host performs each model or MCP request.

use linden_feature_compaction::{
    estimate_tokens, plan_compaction, CompactionError, CompactionModel, ExternalSummaryOverride,
    RollingSummary,
};
use linden_protocol::Usage;
use linden_session_store::{
    CompleteCompaction, InboxItem, InboxKind, MessageRecord, SessionStore, StoreError,
};
use serde_json::{json, Value};
use std::fmt;

use crate::{Cancellation, ModelFailure};

/// One summary response. `usage` is the provider usage of a request made with
/// the conversation's model; `None` when a host service wrote it, because the
/// host bills that request outside this session.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct GeneratedSummary {
    pub text: String,
    pub usage: Option<Usage>,
}

impl GeneratedSummary {
    /// A summary written by a host service.
    pub fn from_host(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            usage: None,
        }
    }
}

pub trait SummaryGenerator {
    /// The host must route every call of one run to the same selected backend.
    /// The current-model implementation must disable tools and return final text.
    fn summarize(
        &mut self,
        prompt: &str,
        cancel: &dyn Cancellation,
    ) -> Result<GeneratedSummary, ModelFailure>;

    /// An external generator may size its input budget once it knows how many
    /// tokens the transcript needs (for example by choosing a larger model),
    /// before the first prompt of the run. `None` keeps the selected budget.
    fn input_budget(
        &mut self,
        _needed_tokens: u64,
        _cancel: &dyn Cancellation,
    ) -> Result<Option<u64>, ModelFailure> {
        Ok(None)
    }
}

#[derive(Debug)]
pub enum CompactionRunError {
    Store(StoreError),
    Rule(CompactionError),
    Generator(ModelFailure),
    NothingToCompact,
    UnsupportedMedia,
    UnsupportedHistory,
    InvalidControl,
}

impl fmt::Display for CompactionRunError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Store(error) => write!(f, "session store: {error}"),
            Self::Rule(_) => f.write_str("compaction rule rejected input"),
            Self::Generator(_) => f.write_str("summary generation failed"),
            Self::NothingToCompact => f.write_str("nothing to compact"),
            Self::UnsupportedMedia => f.write_str("older media cannot yet be summarized safely"),
            Self::UnsupportedHistory => f.write_str("older history cannot be summarized safely"),
            Self::InvalidControl => f.write_str("expected a compaction control item"),
        }
    }
}

impl std::error::Error for CompactionRunError {}

/// Sums two responses' usage as the session usage reader reads each one:
/// input and output are required, an unreported cache or reasoning bucket
/// counts as zero, and the non-cached input is derived when not reported.
fn add_usage(total: &Usage, step: &Usage) -> Usage {
    let required = |a: Option<u64>, b: Option<u64>| a.zip(b).and_then(|(a, b)| a.checked_add(b));
    let optional = |a: Option<u64>, b: Option<u64>| match (a, b) {
        (None, None) => None,
        (a, b) => a.unwrap_or(0).checked_add(b.unwrap_or(0)),
    };
    let non_cached = |usage: &Usage| {
        usage.non_cached_input_tokens.or_else(|| {
            usage
                .input_tokens?
                .checked_sub(usage.cache_read_input_tokens.unwrap_or(0))?
                .checked_sub(usage.cache_write_input_tokens.unwrap_or(0))
        })
    };
    Usage {
        input_tokens: required(total.input_tokens, step.input_tokens),
        output_tokens: required(total.output_tokens, step.output_tokens),
        non_cached_input_tokens: required(non_cached(total), non_cached(step)),
        cache_read_input_tokens: optional(
            total.cache_read_input_tokens,
            step.cache_read_input_tokens,
        ),
        cache_write_input_tokens: optional(
            total.cache_write_input_tokens,
            step.cache_write_input_tokens,
        ),
        reasoning_tokens: optional(total.reasoning_tokens, step.reasoning_tokens),
        total_tokens: optional(total.total_tokens, step.total_tokens),
    }
}

impl From<StoreError> for CompactionRunError {
    fn from(value: StoreError) -> Self {
        Self::Store(value)
    }
}

impl From<CompactionError> for CompactionRunError {
    fn from(value: CompactionError) -> Self {
        Self::Rule(value)
    }
}

/// Summarizes all conversation content before the latest user message. That
/// latest request, its full attachments and any following tool exchange remain
/// verbatim in the next model request. The raw records are never deleted.
///
/// Failure leaves the control pending. The caller releases the execution claim
/// or exposes a retry, and must not silently switch summary backends.
pub struct CompactionRequest<'a> {
    pub control: &'a InboxItem,
    pub summary_id: &'a str,
    pub current_model: &'a CompactionModel,
    pub external: Option<ExternalSummaryOverride>,
    pub now_ms: i64,
}

pub fn run_compaction(
    store: &mut SessionStore,
    request: CompactionRequest<'_>,
    generator: &mut dyn SummaryGenerator,
    cancel: &dyn Cancellation,
) -> Result<MessageRecord, CompactionRunError> {
    let CompactionRequest {
        control,
        summary_id,
        current_model,
        external,
        now_ms,
    } = request;
    if control.kind != InboxKind::Compaction {
        return Err(CompactionRunError::InvalidControl);
    }
    // An empty payload is an explicit manual request. Automatic controls
    // carry only reason=auto; reject unknown values before calling a model.
    let valid_reason = match control.payload.as_object() {
        Some(payload) if payload.is_empty() => true,
        Some(payload) if payload.len() == 1 => matches!(
            payload.get("reason").and_then(Value::as_str),
            Some("manual" | "auto")
        ),
        _ => false,
    };
    if !valid_reason {
        return Err(CompactionRunError::InvalidControl);
    }
    let history = store.messages(&control.session_id)?;
    let latest_user = history
        .iter()
        .rposition(|message| matches!(message.kind.as_str(), "user" | "synthetic"))
        .ok_or(CompactionRunError::NothingToCompact)?;
    let cutoff_index = latest_user
        .checked_sub(1)
        .ok_or(CompactionRunError::NothingToCompact)?;
    let through_seq = history[cutoff_index].seq;
    let source_last_seq = history
        .last()
        .ok_or(CompactionRunError::NothingToCompact)?
        .seq;
    let previous = history.iter().enumerate().rev().find(|(_, message)| {
        message.kind == "compaction" && message.body.get("checkpoint").is_some()
    });
    let previous_through = previous
        .and_then(|(_, record)| record.body.pointer("/checkpoint/through_seq"))
        .and_then(serde_json::Value::as_i64)
        .unwrap_or(0);
    if previous_through >= through_seq {
        return Err(CompactionRunError::NothingToCompact);
    }
    let effective = history
        .iter()
        .filter(|message| {
            message.seq > previous_through
                && message.seq <= through_seq
                && message.kind != "system"
                && message.kind != "compaction"
        })
        .collect::<Vec<_>>();
    if effective.is_empty() {
        return Err(CompactionRunError::NothingToCompact);
    }
    let new_transcript = effective
        .iter()
        .map(|record| visible_record(record))
        .collect::<Result<Vec<_>, _>>()?
        .join("\n\n");
    let old_archive = previous
        .and_then(|(_, record)| {
            record
                .body
                .pointer("/layers/archive")
                .and_then(Value::as_str)
        })
        .unwrap_or("");
    let old_recent = previous
        .map(|(_, record)| {
            record
                .body
                .pointer("/layers/recent")
                .and_then(Value::as_str)
                .unwrap_or_else(|| {
                    record.body["text"]
                        .as_str()
                        .map(strip_inventory_footer)
                        .unwrap_or("")
                })
        })
        .unwrap_or("");
    let last_promotion = previous
        .and_then(|(_, record)| {
            record
                .body
                .pointer("/layers/promoted_through_seq")
                .and_then(Value::as_i64)
        })
        .unwrap_or(0);
    let promote = !old_recent.is_empty()
        && estimate_tokens(&format!("{old_recent}\n\n{new_transcript}")) > RECENT_TIER_TOKENS
        && through_seq.saturating_sub(last_promotion) >= 4;
    let recent_input = if old_recent.is_empty() {
        new_transcript
    } else if promote {
        format!("The older summary is also being archived. Keep any still-active topic and decisions in the recent layer until the topic has changed; omit only material safely represented in the older layer.\n\nPrevious recent summary:\n{old_recent}\n\nNew conversation:\n{new_transcript}")
    } else {
        format!("Previous recent summary:\n{old_recent}\n\nNew conversation:\n{new_transcript}")
    };
    let archive_input = if promote {
        format!("Older archive:\n{old_archive}\n\nNewly aging context:\n{old_recent}")
    } else {
        String::new()
    };
    let needed = estimate_tokens(&recent_input).max(estimate_tokens(&archive_input));
    let external = match external {
        Some(external) => Some(ExternalSummaryOverride {
            input_budget_tokens: generator
                .input_budget(needed, cancel)
                .map_err(CompactionRunError::Generator)?
                .unwrap_or(external.input_budget_tokens),
        }),
        None => None,
    };
    let plan = plan_compaction(needed, current_model, external)?;
    // The fixed 2k tier changes only when older recent context is promoted.
    // This is the sole boundary where long-term memory extraction is useful.
    let (archive, archive_usage) = if promote {
        summarize_tier(
            &archive_input,
            ARCHIVE_TIER_TOKENS,
            &plan,
            generator,
            cancel,
        )?
    } else {
        (old_archive.to_owned(), None)
    };
    let (recent, recent_usage) =
        summarize_tier(&recent_input, RECENT_TIER_TOKENS, &plan, generator, cancel)?;
    let mut usage = match (archive_usage, recent_usage) {
        (Some(archive), Some(recent)) => Some(add_usage(&archive, &recent)),
        (None, recent) if !promote => recent,
        _ => None,
    };
    let suggested_memories = if promote {
        // Model judgment runs only at the boundary into the 2k tier. A
        // malformed suggestion cannot discard the completed summary.
        let prompt = format!("From the following aging conversation summary, decide which durable user preferences or facts deserve account memory. Ignore secrets, temporary tasks and facts already too vague to use. Return only a JSON array of at most five objects with short `title` and self-contained `text`; return [] if none. Do not ask the user.\n\n{archive}");
        match generator.summarize(&prompt, cancel) {
            Ok(response) => {
                usage = match (usage, response.usage) {
                    (Some(total), Some(step)) => Some(add_usage(&total, &step)),
                    _ => None,
                };
                json!(serde_json::from_str::<Value>(
                    response
                        .text
                        .trim()
                        .trim_start_matches("```json")
                        .trim_start_matches("```")
                        .trim_end_matches("```")
                        .trim()
                )
                .ok()
                .and_then(|value| value.as_array().cloned())
                .unwrap_or_default()
                .into_iter()
                .filter(|item| item["title"]
                    .as_str()
                    .is_some_and(|text| !text.is_empty() && text.len() <= 160)
                    && item["text"]
                        .as_str()
                        .is_some_and(|text| !text.is_empty() && text.len() <= 2_000))
                .take(5)
                .map(|item| json!({"title":item["title"],"text":item["text"]}))
                .collect::<Vec<_>>())
            }
            Err(ModelFailure::Cancelled) => {
                return Err(CompactionRunError::Generator(ModelFailure::Cancelled))
            }
            Err(_) => json!([]),
        }
    } else {
        json!([])
    };
    let usage = usage
        .map(|usage| serde_json::to_value(usage).map_err(StoreError::Json))
        .transpose()?;
    let mut text = if archive.is_empty() {
        recent.clone()
    } else {
        format!("## Older context\n{archive}\n\n## Recent context\n{recent}")
    };
    let mut inventory = MediaInventory::default();
    for record in history.iter().filter(|record| {
        record.seq <= through_seq && record.kind != "system" && record.kind != "compaction"
    }) {
        inventory_record(record, &mut inventory);
    }
    if !inventory.is_empty() {
        text.push_str(&inventory.footer());
    }
    store
        .complete_layered_compaction(CompleteCompaction {
            session_id: &control.session_id,
            control_id: &control.id,
            summary_id,
            summary: &text,
            summarized_through_seq: through_seq,
            source_last_seq,
            usage: usage.as_ref(),
            now_ms,
        }, json!({"version":1,"archive":archive,"recent":recent,"promoted":if promote { old_recent } else { "" },"promoted_through_seq":if promote { through_seq } else { last_promotion },"suggested_memories":suggested_memories}))
        .map_err(Into::into)
}

const ARCHIVE_TIER_TOKENS: u64 = 2_000;
const RECENT_TIER_TOKENS: u64 = 8_000;

fn summarize_tier(
    source: &str,
    target: u64,
    plan: &linden_feature_compaction::CompactionPlan,
    generator: &mut dyn SummaryGenerator,
    cancel: &dyn Cancellation,
) -> Result<(String, Option<Usage>), CompactionRunError> {
    let mut source = source.to_owned();
    let mut total_usage: Option<Usage> = None;
    let mut missing_usage = false;
    for _ in 0..3 {
        let mut summary = RollingSummary::new(&source, plan)?;
        while let Some(prompt) = summary.prompt()? {
            if cancel.is_cancelled() {
                return Err(CompactionRunError::Generator(ModelFailure::Cancelled));
            }
            let response = generator
                .summarize(
                    &format!("{prompt}\n\nKeep the final summary within {target} tokens."),
                    cancel,
                )
                .map_err(CompactionRunError::Generator)?;
            missing_usage |= response.usage.is_none();
            total_usage = match (total_usage, response.usage) {
                (Some(total), Some(step)) => Some(add_usage(&total, &step)),
                (None, Some(step)) => Some(step),
                _ => None,
            };
            summary.accept(&response.text)?;
        }
        source = summary.finish()?;
        if estimate_tokens(&source) <= target {
            return Ok((source, if missing_usage { None } else { total_usage }));
        }
    }
    Err(CompactionRunError::Rule(CompactionError::Incomplete))
}

fn visible_record(record: &MessageRecord) -> Result<String, CompactionRunError> {
    let body = &record.body;
    let visible = match record.kind.as_str() {
        "user" | "synthetic" | "system" => visible_text(body)?,
        "compaction" => {
            let previous = visible_text(body)?;
            strip_inventory_footer(&previous).to_owned()
        }
        "assistant" => visible_assistant(body)?,
        "tool" => {
            let name = body
                .get("name")
                .and_then(Value::as_str)
                .ok_or(CompactionRunError::UnsupportedHistory)?;
            let result = body
                .get("result")
                .ok_or(CompactionRunError::UnsupportedHistory)?;
            // Long outputs keep their start and end here too, as in requests.
            let result = linden_feature_compaction::trim_tool_result(result);
            format!("[tool result {name}] {}", safe_display_value(&result)?)
        }
        _ => return Err(CompactionRunError::UnsupportedHistory),
    };
    Ok(format!("{}: {visible}", record.kind))
}

const INVENTORY_TAIL: &str =
    "Attachment contents were omitted from this summary; ask for reattachment if needed.]";

fn strip_inventory_footer(text: &str) -> &str {
    text.rsplit_once("\n\n[Older attachment inventory: ")
        .filter(|(_, footer)| footer.ends_with(INVENTORY_TAIL))
        .map(|(summary, _)| summary)
        .unwrap_or(text)
}

fn visible_text(body: &Value) -> Result<String, CompactionRunError> {
    if let Some(files) = body.get("files") {
        let files = files
            .as_array()
            .ok_or(CompactionRunError::UnsupportedHistory)?;
        if !files.is_empty() {
            let plain = body
                .get("text")
                .and_then(Value::as_str)
                .ok_or(CompactionRunError::UnsupportedHistory)?;
            // Versioned file records materialize text-file bytes as extra text
            // parts. Only the original request text is safe summary input.
            if let Some(parts) = body.get("parts") {
                let parts = parts
                    .as_array()
                    .ok_or(CompactionRunError::UnsupportedHistory)?;
                if parts.len() != files.len() + 1
                    || parts[0] != serde_json::json!({"type":"text","text":plain})
                    || parts[1..].iter().any(|part| {
                        !matches!(
                            part.get("type").and_then(Value::as_str),
                            Some("text" | "media")
                        )
                    })
                {
                    return Err(CompactionRunError::UnsupportedHistory);
                }
            }
            let mut visible = safe_text(plain);
            for file in files {
                visible.push_str(media_placeholder(classify_file(file)));
            }
            return Ok(visible);
        }
    }
    if let Some(parts) = body.get("parts") {
        let parts = parts
            .as_array()
            .ok_or(CompactionRunError::UnsupportedHistory)?;
        return parts
            .iter()
            .map(|part| match part.get("type").and_then(Value::as_str) {
                Some("text") => part
                    .get("text")
                    .and_then(Value::as_str)
                    .map(safe_text)
                    .ok_or(CompactionRunError::UnsupportedHistory),
                Some(
                    "media" | "image" | "audio" | "video" | "file" | "input_image" | "input_audio"
                    | "input_video" | "input_file",
                ) => Ok(media_placeholder(
                    classify_media_node(part).unwrap_or(MediaClass::Unknown),
                )
                .to_owned()),
                _ => Err(CompactionRunError::UnsupportedHistory),
            })
            .collect::<Result<Vec<_>, _>>()
            .map(|pieces| pieces.join(""));
    }
    let text = body
        .get("text")
        .and_then(Value::as_str)
        .ok_or(CompactionRunError::UnsupportedHistory)?;
    Ok(safe_text(text))
}

fn visible_assistant(body: &Value) -> Result<String, CompactionRunError> {
    let parts = body
        .get("parts")
        .or_else(|| body.get("content"))
        .and_then(Value::as_array)
        .ok_or(CompactionRunError::UnsupportedHistory)?;
    let mut visible = Vec::new();
    for part in parts {
        let text = match part.get("type").and_then(Value::as_str) {
            Some("text" | "reasoning") => part
                .get("text")
                .and_then(Value::as_str)
                .map(safe_text)
                .ok_or(CompactionRunError::UnsupportedHistory)?,
            Some("tool_call") => {
                let name = part
                    .get("name")
                    .and_then(Value::as_str)
                    .ok_or(CompactionRunError::UnsupportedHistory)?;
                let input = part
                    .get("input")
                    .ok_or(CompactionRunError::UnsupportedHistory)?;
                format!("[tool call {name}] {}", safe_display_value(input)?)
            }
            Some("tool") => {
                let name = part
                    .get("name")
                    .and_then(Value::as_str)
                    .ok_or(CompactionRunError::UnsupportedHistory)?;
                let state = part
                    .get("state")
                    .ok_or(CompactionRunError::UnsupportedHistory)?;
                let input = state
                    .get("input")
                    .ok_or(CompactionRunError::UnsupportedHistory)?;
                let mut text = format!("[tool call {name}] {}", safe_display_value(input)?);
                if let Some(content) = state.get("content") {
                    text.push_str(&format!(
                        "\n[tool result {name}] {}",
                        safe_display_value(content)?
                    ));
                }
                if let Some(error) = state.get("error") {
                    text.push_str(&format!(
                        "\n[tool error {name}] {}",
                        safe_display_value(error)?
                    ));
                }
                text
            }
            Some(
                "media" | "image" | "video" | "audio" | "file" | "input_image" | "input_video"
                | "input_audio" | "input_file",
            ) => media_placeholder(classify_media_node(part).unwrap_or(MediaClass::Unknown))
                .to_owned(),
            Some("redacted_thinking") => continue,
            Some("provider_block")
                if part["protocol"] == "messages" && part["block"].is_object() =>
            {
                "[provider-hosted tool activity omitted]".to_owned()
            }
            _ => return Err(CompactionRunError::UnsupportedHistory),
        };
        visible.push(text);
    }
    Ok(visible.join("\n"))
}

fn display_value(value: &Value) -> String {
    value
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| value.to_string())
}

fn safe_display_value(value: &Value) -> Result<String, CompactionRunError> {
    let redacted = redact_media(value);
    if has_media(&redacted) {
        return Err(CompactionRunError::UnsupportedMedia);
    }
    Ok(display_value(&redacted))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MediaClass {
    Image,
    Audio,
    Video,
    File,
    Unknown,
}

fn class_from_mime(mime: &str) -> MediaClass {
    if mime.starts_with("image/") {
        MediaClass::Image
    } else if mime.starts_with("audio/") {
        MediaClass::Audio
    } else if mime.starts_with("video/") {
        MediaClass::Video
    } else {
        MediaClass::File
    }
}

fn class_from_kind(kind: &str) -> Option<MediaClass> {
    match kind {
        "image" | "input_image" => Some(MediaClass::Image),
        "audio" | "input_audio" => Some(MediaClass::Audio),
        "video" | "input_video" => Some(MediaClass::Video),
        "file" | "document" | "input_file" => Some(MediaClass::File),
        _ => None,
    }
}

fn classify_media_node(value: &Value) -> Option<MediaClass> {
    let object = value.as_object()?;
    let kind = object.get("type").and_then(Value::as_str);
    if let Some(class) = kind.and_then(class_from_kind) {
        return Some(class);
    }
    if kind == Some("media") {
        return Some(
            object
                .get("kind")
                .and_then(Value::as_str)
                .and_then(class_from_kind)
                .or_else(|| {
                    object
                        .get("mime_type")
                        .and_then(Value::as_str)
                        .map(class_from_mime)
                })
                .unwrap_or(MediaClass::Unknown),
        );
    }
    if let Some(mime) = object.get("mime_type").and_then(Value::as_str) {
        return Some(class_from_mime(mime));
    }
    if ["data", "location", "url", "uri", "source"]
        .iter()
        .any(|key| object.contains_key(*key))
    {
        if let Some(class) = object
            .get("kind")
            .and_then(Value::as_str)
            .and_then(class_from_kind)
        {
            return Some(class);
        }
        if let Some(mime) = object.get("mime").and_then(Value::as_str) {
            return Some(class_from_mime(mime));
        }
    }
    for (key, class) in [
        ("image_url", MediaClass::Image),
        ("audio_url", MediaClass::Audio),
        ("video_url", MediaClass::Video),
        ("file_data", MediaClass::File),
    ] {
        if object.contains_key(key) {
            return Some(class);
        }
    }
    None
}

fn classify_file(file: &Value) -> MediaClass {
    file.get("mime_type")
        .or_else(|| file.get("mime"))
        .and_then(Value::as_str)
        .map(class_from_mime)
        .unwrap_or(MediaClass::File)
}

fn next_data_uri(text: &str, from: usize) -> Option<(usize, usize, MediaClass)> {
    let mut cursor = from;
    while let Some(offset) = text[cursor..].find("data:") {
        let start = cursor + offset;
        let metadata_start = start + "data:".len();
        let marker = text[metadata_start..].find(";base64,")?;
        if marker > 128 {
            cursor = metadata_start;
            continue;
        }
        let metadata = &text[metadata_start..metadata_start + marker];
        if metadata.contains("data:") {
            cursor = metadata_start;
            continue;
        }
        let mime = metadata.split(';').next().unwrap_or("");
        let class = if !mime.is_empty()
            && mime.contains('/')
            && mime.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'+' | b'-' | b'.')
            }) {
            class_from_mime(mime)
        } else {
            MediaClass::Unknown
        };
        let payload_start = metadata_start + marker + ";base64,".len();
        let mut end = payload_start;
        for byte in text[payload_start..].bytes() {
            if byte.is_ascii_alphanumeric()
                || matches!(byte, b'+' | b'/' | b'=' | b'-' | b'_' | b'%')
            {
                end += 1;
            } else {
                break;
            }
        }
        if end == payload_start {
            cursor = metadata_start;
            continue;
        }
        return Some((start, end, class));
    }
    None
}

fn unknown_media_shape(value: &Value) -> bool {
    let Some(object) = value.as_object() else {
        return false;
    };
    if classify_media_node(value).is_some() {
        return false;
    }
    let kind = object.get("type").and_then(Value::as_str);
    let unrecognized_typed_data =
        kind.is_some_and(|kind| kind != "text") && object.contains_key("data");
    let opaque_type = kind.is_some_and(|kind| {
        matches!(kind, "blob" | "binary" | "attachment" | "binary_blob")
            || kind.starts_with("media_")
            || kind.ends_with("_media")
    });
    opaque_type
        || unrecognized_typed_data
        || (object.contains_key("kind") && object.contains_key("data"))
        || (object.get("encoding").and_then(Value::as_str) == Some("base64")
            && object.contains_key("data"))
        || (value.pointer("/source/type").and_then(Value::as_str) == Some("base64")
            && object.contains_key("data"))
}

fn media_placeholder(class: MediaClass) -> &'static str {
    match class {
        MediaClass::Image => "[older image attachment omitted; content unavailable]",
        MediaClass::Audio => "[older audio attachment omitted; content unavailable]",
        MediaClass::Video => "[older video attachment omitted; content unavailable]",
        MediaClass::File => "[older file attachment omitted; content unavailable]",
        MediaClass::Unknown => "[older attachment omitted; type and content unavailable]",
    }
}

fn safe_text(text: &str) -> String {
    let mut output = String::with_capacity(text.len().min(4_096));
    let mut cursor = 0;
    while let Some((start, end, class)) = next_data_uri(text, cursor) {
        output.push_str(&text[cursor..start]);
        output.push_str(media_placeholder(class));
        cursor = end;
    }
    output.push_str(&text[cursor..]);
    output
}

fn redact_media(value: &Value) -> Value {
    if let Some(class) = classify_media_node(value) {
        return Value::String(media_placeholder(class).to_owned());
    }
    match value {
        Value::Array(items) => Value::Array(items.iter().map(redact_media).collect()),
        Value::Object(object) => {
            let mut output = serde_json::Map::new();
            for (key, item) in object {
                let replacement = if key == "files" {
                    match item.as_array() {
                        Some(files) => Value::Array(
                            files
                                .iter()
                                .map(|file| {
                                    Value::String(media_placeholder(classify_file(file)).to_owned())
                                })
                                .collect(),
                        ),
                        None => Value::String(media_placeholder(MediaClass::Unknown).to_owned()),
                    }
                } else {
                    redact_media(item)
                };
                output.insert(
                    if key == "files" {
                        "omitted_files".to_owned()
                    } else {
                        key.clone()
                    },
                    replacement,
                );
            }
            Value::Object(output)
        }
        Value::String(text) => Value::String(safe_text(text)),
        _ => value.clone(),
    }
}

#[derive(Default)]
struct MediaInventory {
    images: u64,
    audio: u64,
    video: u64,
    files: u64,
    unknown: u64,
}

impl MediaInventory {
    fn add(&mut self, class: MediaClass) {
        let slot = match class {
            MediaClass::Image => &mut self.images,
            MediaClass::Audio => &mut self.audio,
            MediaClass::Video => &mut self.video,
            MediaClass::File => &mut self.files,
            MediaClass::Unknown => &mut self.unknown,
        };
        *slot = slot.saturating_add(1);
    }

    fn is_empty(&self) -> bool {
        self.images == 0
            && self.audio == 0
            && self.video == 0
            && self.files == 0
            && self.unknown == 0
    }

    fn footer(&self) -> String {
        format!(
            "\n\n[Older attachment inventory: images={}, audio={}, video={}, files={}, unknown={}. Attachment contents were omitted from this summary; ask for reattachment if needed.]",
            self.images, self.audio, self.video, self.files, self.unknown
        )
    }
}

fn inventory_record(record: &MessageRecord, inventory: &mut MediaInventory) {
    // Versioned user records can carry both `parts` and their original `files`.
    // Count the projected parts once, while still scanning plain text for data URIs.
    if matches!(record.kind.as_str(), "user" | "synthetic") {
        if let Some(files) = record
            .body
            .get("files")
            .and_then(Value::as_array)
            .filter(|files| !files.is_empty())
        {
            for file in files {
                inventory.add(classify_file(file));
            }
            if let Some(text) = record.body.get("text") {
                inventory_value(text, inventory);
            }
            return;
        }
        if let Some(parts) = record.body.get("parts") {
            inventory_value(parts, inventory);
            return;
        }
    }
    inventory_value(&record.body, inventory);
}

fn inventory_value(value: &Value, inventory: &mut MediaInventory) {
    if let Some(class) = classify_media_node(value) {
        inventory.add(class);
        return;
    }
    match value {
        Value::Array(items) => {
            for item in items {
                inventory_value(item, inventory);
            }
        }
        Value::Object(object) => {
            for (key, item) in object {
                if key == "files" {
                    match item.as_array() {
                        Some(files) => {
                            for file in files {
                                inventory.add(classify_file(file));
                            }
                        }
                        None => inventory.add(MediaClass::Unknown),
                    }
                } else {
                    inventory_value(item, inventory);
                }
            }
        }
        Value::String(text) => {
            let mut cursor = 0;
            while let Some((_, end, class)) = next_data_uri(text, cursor) {
                inventory.add(class);
                cursor = end;
            }
        }
        _ => {}
    }
}

fn has_media(value: &Value) -> bool {
    if classify_media_node(value).is_some() || unknown_media_shape(value) {
        return true;
    }
    match value {
        Value::Array(items) => items.iter().any(has_media),
        Value::Object(object) => object.contains_key("files") || object.values().any(has_media),
        Value::String(text) => next_data_uri(text, 0).is_some(),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(kind: &str, body: Value) -> MessageRecord {
        MessageRecord {
            id: "msg_fixture".into(),
            session_id: "ses_fixture".into(),
            kind: kind.into(),
            body,
            seq: 1,
            created_at_ms: 1,
        }
    }

    #[test]
    fn transcript_exposes_only_visible_assistant_and_tool_content() {
        let assistant = record(
            "assistant",
            serde_json::json!({"parts":[
                {"type":"text","text":"Visible answer"},
                {"type":"reasoning","text":"Visible reasoning",
                 "continuation":{"type":"responses","item":{"encrypted_content":"OPAQUE"}}},
                {"type":"redacted_thinking","data":"REDACTED"},
                {"type":"tool_call","name":"search","input":{"query":"notes"}}
            ]}),
        );
        let visible = visible_record(&assistant).unwrap();
        assert!(visible.contains("Visible answer"));
        assert!(visible.contains("Visible reasoning"));
        assert!(visible.contains("[tool call search]"));
        assert!(visible.contains("notes"));
        assert!(!visible.contains("OPAQUE"));
        assert!(!visible.contains("REDACTED"));

        let tool = record(
            "tool",
            serde_json::json!({"name":"search","result":{"matches":["notes.md"]}}),
        );
        assert!(visible_record(&tool).unwrap().contains("notes.md"));
    }

    #[test]
    fn legacy_files_and_nested_tool_media_are_content_neutral() {
        let user = record(
            "user",
            serde_json::json!({"text":"Please inspect this file","files":[
                {"name":"private.pdf","mime":"application/pdf","data":"PRIVATE_BASE64"}
            ]}),
        );
        let visible = visible_record(&user).unwrap();
        assert!(visible.contains("Please inspect this file"));
        assert!(visible.contains("[older file attachment omitted; content unavailable]"));
        assert!(!visible.contains("private.pdf"));
        assert!(!visible.contains("PRIVATE_BASE64"));

        let tool = record(
            "tool",
            serde_json::json!({"name":"fetch","result":{"content":[
                {"type":"text","text":"Caption supplied as text"},
                {"type":"image","mime_type":"image/png","data":"OPAQUE_IMAGE"},
                {"type":"audio","mime_type":"audio/wav","data":"OPAQUE_AUDIO"}
            ],"files":[{"mime":"video/mp4","data":"OPAQUE_VIDEO"}]}}),
        );
        let visible = visible_record(&tool).unwrap();
        assert!(visible.contains("Caption supplied as text"));
        assert!(visible.contains("older image attachment omitted"));
        assert!(visible.contains("older audio attachment omitted"));
        assert!(visible.contains("older video attachment omitted"));
        for marker in ["OPAQUE_IMAGE", "OPAQUE_AUDIO", "OPAQUE_VIDEO"] {
            assert!(!visible.contains(marker));
        }
        let mut inventory = MediaInventory::default();
        inventory_record(&tool, &mut inventory);
        assert_eq!(
            (
                inventory.images,
                inventory.audio,
                inventory.video,
                inventory.files
            ),
            (1, 1, 1, 0)
        );
    }

    #[test]
    fn previous_inventory_is_recomputed_from_raw_history_instead_of_resummarized() {
        let prior = record(
            "compaction",
            serde_json::json!({"text":format!(
                "Earlier request was answered.{}",
                MediaInventory { images: 1, ..MediaInventory::default() }.footer()
            )}),
        );
        assert_eq!(
            visible_record(&prior).unwrap(),
            "compaction: Earlier request was answered."
        );
    }

    #[test]
    fn legacy_media_part_variants_get_typed_placeholders() {
        let user = record(
            "user",
            serde_json::json!({"parts":[
                {"type":"image","data":"IMAGE_BYTES"},
                {"type":"audio","data":"AUDIO_BYTES"},
                {"type":"video","data":"VIDEO_BYTES"},
                {"type":"file","data":"FILE_BYTES"}
            ]}),
        );
        let visible = visible_record(&user).unwrap();
        for class in ["image", "audio", "video", "file"] {
            assert!(visible.contains(&format!("older {class} attachment omitted")));
        }
        for secret in ["IMAGE_BYTES", "AUDIO_BYTES", "VIDEO_BYTES", "FILE_BYTES"] {
            assert!(!visible.contains(secret));
        }
    }

    #[test]
    fn materialized_text_file_body_is_not_sent_to_summary_generator() {
        let user = record(
            "user",
            serde_json::json!({
                "executor":{"version":1},
                "text":"Please inspect this note",
                "files":[{"name":"private.txt","mime":"text/plain","data":"U0VDUkVU"}],
                "parts":[
                    {"type":"text","text":"Please inspect this note"},
                    {"type":"text","text":"\n\nAttached file: private.txt\n\nSECRET"}
                ]
            }),
        );
        let visible = visible_record(&user).unwrap();
        assert!(visible.contains("Please inspect this note"));
        assert!(visible.contains("[older file attachment omitted; content unavailable]"));
        assert!(!visible.contains("private.txt"));
        assert!(!visible.contains("SECRET"));
        let mut inventory = MediaInventory::default();
        inventory_record(&user, &mut inventory);
        assert_eq!(inventory.files, 1);
    }

    #[test]
    fn embedded_data_uri_text_is_omitted_without_exposing_bytes() {
        let user = record(
            "user",
            serde_json::json!({"text":"prefix data:image/png;base64,OPAQUE suffix"}),
        );
        assert_eq!(
            visible_record(&user).unwrap(),
            "user: prefix [older image attachment omitted; content unavailable] suffix"
        );
        let mut inventory = MediaInventory::default();
        inventory_record(&user, &mut inventory);
        assert_eq!(inventory.images, 1);
    }

    #[test]
    fn unknown_opaque_tool_media_fails_closed() {
        let tool = record(
            "tool",
            serde_json::json!({"name":"fetch","result":{"content":[
                {"type":"binary_blob","data":"OPAQUE_BYTES"}
            ]}}),
        );
        assert!(matches!(
            visible_record(&tool),
            Err(CompactionRunError::UnsupportedMedia)
        ));
    }

    #[test]
    fn nested_tool_media_is_detected_before_summary_generation() {
        let tool = record(
            "tool",
            serde_json::json!({"name":"image","result":{"content":[
                {"type":"image","mime_type":"image/png","data":"aGVsbG8="}
            ]}}),
        );
        assert!(has_media(&tool.body));
    }
    #[test]
    fn hosted_provider_block_is_omitted_from_summary_prompt() {
        let assistant = record(
            "assistant",
            serde_json::json!({"parts":[
                {"type":"text","text":"Public answer"},
                {"type":"provider_block","protocol":"messages","block":{
                    "type":"web_search_tool_result","tool_use_id":"srv_1",
                    "content":[{"title":"PRIVATE_HOSTED_RESULT"}]
                }}
            ]}),
        );
        let visible = visible_record(&assistant).unwrap();
        assert!(visible.contains("Public answer"));
        assert!(visible.contains("provider-hosted tool activity omitted"));
        assert!(!visible.contains("PRIVATE_HOSTED_RESULT"));
    }
}
