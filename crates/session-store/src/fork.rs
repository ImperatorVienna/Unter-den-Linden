//! Atomic old-session fork of a complete, publicly projectable prefix.
//! Internal tool results are copied only with their matching completed calls;
//! no pending request, tool attempt, or side effect is replayed.

use crate::{
    media_validate::{valid_image, valid_office_archive},
    session::{core_session_busy, core_tool_history_settled, get_session},
    transfer::{is_settled, messages},
    usage::assistant_usage,
    validate_session_id, CoreFork, ForkCoreSession, Result, SessionInfo, SessionStore, StoreError,
};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use url::Url;

fn copied_message_id(target_id: &str, seq: i64) -> String {
    format!("msg_fork_{}_{}", target_id.trim_start_matches("ses_"), seq)
}

fn fork_title(title: Option<&str>) -> Option<String> {
    let title = title?;
    if let Some((base, suffix)) = title.rsplit_once(" (fork #") {
        if !base.is_empty() {
            if let Some(number) = suffix
                .strip_suffix(')')
                .and_then(|part| part.parse::<u64>().ok())
            {
                if let Some(next) = number.checked_add(1) {
                    return Some(format!("{base} (fork #{next})"));
                }
            }
        }
    }
    Some(format!("{title} (fork #1)"))
}

// A cached skill entry is historical display data unless the current core
// materialized it with the trusted marker. Copying an unmarked entry must
// never grant it instruction authority in the forked transcript.
fn valid_attachment_mention(mention: &Value, text: &str) -> bool {
    let Some(object) = mention.as_object() else {
        return false;
    };
    if object.len() != 3
        || object
            .keys()
            .any(|key| !matches!(key.as_str(), "start" | "end" | "text"))
    {
        return false;
    }
    let (Some(start), Some(end), Some(label)) = (
        mention["start"]
            .as_u64()
            .and_then(|number| usize::try_from(number).ok()),
        mention["end"]
            .as_u64()
            .and_then(|number| usize::try_from(number).ok()),
        mention["text"].as_str(),
    ) else {
        return false;
    };
    start < end
        && !label.is_empty()
        && label.len() <= 512
        && end <= text.encode_utf16().count()
        && text
            .encode_utf16()
            .skip(start)
            .take(end - start)
            .eq(label.encode_utf16())
}

fn valid_skill_attachments(body: &Value) -> bool {
    let Some(skills) = body["skills"].as_array() else {
        return false;
    };
    let marker = body.pointer("/executor/trusted_skill_attachments");
    if skills.is_empty() {
        return marker.is_none();
    }
    if skills.len() > 16
        || marker.is_some_and(|marker| marker != 1)
        || (marker.is_some()
            && body.pointer("/executor/version").and_then(Value::as_u64) != Some(1))
    {
        return false;
    }
    let Some(text) = body["text"].as_str() else {
        return false;
    };
    let mut seen = HashSet::new();
    let mut total = 0usize;
    skills.iter().all(|skill| {
        let Some(fields) = skill.as_object() else {
            return false;
        };
        if fields
            .keys()
            .any(|key| !matches!(key.as_str(), "id" | "name" | "text" | "mention"))
        {
            return false;
        }
        let (Some(id), Some(name), Some(content)) = (
            skill["id"].as_str(),
            skill["name"].as_str(),
            skill["text"].as_str(),
        ) else {
            return false;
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
            return false;
        }
        skill
            .get("mention")
            .is_none_or(|mention| valid_attachment_mention(mention, text))
    })
}

// The current model history projector consumes old inline files as standard
// base64. Validate its exact accepted shape before copying a media-bearing turn.
fn valid_base64(data: &str) -> bool {
    let bytes = data.as_bytes();
    if bytes.is_empty() || !bytes.len().is_multiple_of(4) {
        return false;
    }
    let padding = bytes.iter().rev().take_while(|byte| **byte == b'=').count();
    if padding > 2
        || bytes[..bytes.len() - padding]
            .iter()
            .any(|byte| !matches!(byte, b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'+' | b'/'))
    {
        return false;
    }
    let value = |byte: u8| match byte {
        b'A'..=b'Z' => byte - b'A',
        b'a'..=b'z' => byte - b'a' + 26,
        b'0'..=b'9' => byte - b'0' + 52,
        b'+' => 62,
        b'/' => 63,
        _ => 0,
    };
    match padding {
        1 => value(bytes[bytes.len() - 2]) & 0b11 == 0,
        2 => value(bytes[bytes.len() - 3]) & 0b1111 == 0,
        _ => true,
    }
}

fn declared_office_matches(mime: &str, encoded: &str) -> bool {
    if !mime.starts_with("application/vnd.openxmlformats-officedocument.") {
        return true;
    }
    if encoded.len() > (MAX_IMPORTED_FILE_BYTES / 3 + 1) * 4 {
        return false;
    }
    STANDARD.decode(encoded).ok().is_some_and(|bytes| {
        bytes.len() <= MAX_IMPORTED_FILE_BYTES && valid_office_archive(mime, &bytes)
    })
}

fn fork_media_file(file: &Value) -> bool {
    let Some(object) = file.as_object() else {
        return false;
    };
    let mime = file["mime"].as_str();
    object
        .keys()
        .all(|key| matches!(key.as_str(), "data" | "mime" | "source" | "name"))
        && file["source"].as_object().is_some_and(|source| {
            source.len() == 1 && source.get("type").and_then(Value::as_str) == Some("inline")
        })
        && mime.is_some_and(|mime| !mime.is_empty() && !mime.contains([';', ',', '\n', '\r']))
        && file["name"].is_string()
        && file["data"].as_str().is_some_and(|data| {
            valid_base64(data) && mime.is_some_and(|mime| declared_office_matches(mime, data))
        })
}

fn versioned_media_pair(file: &Value, part: &Value) -> bool {
    let Some(file_object) = file.as_object() else {
        return false;
    };
    let Some(part_object) = part.as_object() else {
        return false;
    };
    let Some(mime) = file["mime"].as_str() else {
        return false;
    };
    let Some(data) = file["data"].as_str() else {
        return false;
    };
    let name = file.get("name");
    let description = file.get("description");
    let mention = file.get("mention");
    let kind = if mime.starts_with("image/") {
        "image"
    } else if mime.starts_with("video/") {
        "video"
    } else if mime.starts_with("audio/") {
        "audio"
    } else {
        "document"
    };
    file_object.keys().all(|key| {
        matches!(
            key.as_str(),
            "data" | "mime" | "source" | "name" | "description" | "mention"
        )
    }) && file["source"].as_object().is_some_and(|source| {
        source.len() == 1 && source.get("type").and_then(Value::as_str) == Some("inline")
    }) && !mime.is_empty()
        && !mime.contains([';', ',', '\n', '\r'])
        && valid_base64(data)
        && declared_office_matches(mime, data)
        && name.is_none_or(|name| name.as_str().is_some_and(|name| !name.is_empty()))
        && description.is_none_or(Value::is_string)
        && mention.is_none_or(|mention| {
            mention.as_object().is_some_and(|object| {
                object.len() == 3
                    && object["start"].as_u64().is_some()
                    && object["end"].as_u64().is_some()
                    && object["start"].as_u64() < object["end"].as_u64()
                    && object["text"].as_str().is_some_and(|text| !text.is_empty())
            })
        })
        && part_object.keys().all(|key| {
            matches!(
                key.as_str(),
                "type" | "kind" | "mime_type" | "location" | "filename"
            )
        })
        && part["type"] == "media"
        && part["kind"] == kind
        && part["mime_type"] == mime
        && part["location"] == format!("data:{mime};base64,{data}")
        && part["filename"] == name.cloned().unwrap_or(Value::Null)
}

const MAX_IMPORTED_FILES: usize = 256;
const MAX_IMPORTED_FILE_BYTES: usize = 50_000_000;
const MAX_IMPORTED_URI_FILE_BYTES: usize = 20 * 1024 * 1024;

fn imported_file_uri(uri: &str) -> bool {
    let Ok(url) = Url::parse(uri) else {
        return false;
    };
    if !uri.starts_with("file://")
        || url.scheme() != "file"
        || url.host_str().is_some_and(|host| !host.is_empty())
        || url.fragment().is_some()
        || url.to_file_path().is_err()
    {
        return false;
    }
    let (mut start, mut end) = (false, false);
    for (key, value) in url.query_pairs() {
        if value
            .parse::<usize>()
            .ok()
            .filter(|number| *number > 0)
            .is_none()
        {
            return false;
        }
        match key.as_ref() {
            "start" if !start => start = true,
            "end" if !end => end = true,
            _ => return false,
        }
    }
    true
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

// Check a materialized file/part pair without reopening its historical URI.
// This applies both to imported untrusted skill caches and to native trusted
// skill turns, whose existing marker may be retained only with matching data.
pub(crate) fn materialized_file_part(
    file: &Value,
    part: &Value,
    text: &str,
    total: &mut usize,
) -> bool {
    let Some(fields) = file.as_object() else {
        return false;
    };
    if fields.keys().any(|key| {
        !matches!(
            key.as_str(),
            "data" | "mime" | "source" | "name" | "description" | "mention"
        )
    }) {
        return false;
    }
    let (Some(encoded), Some(mime), Some(source)) = (
        file["data"].as_str(),
        file["mime"].as_str(),
        file["source"].as_object(),
    ) else {
        return false;
    };
    let uri = match source["type"].as_str() {
        Some("inline") if source.len() == 1 => None,
        Some("uri") if source.len() == 2 => {
            let Some(uri) = source["uri"].as_str().filter(|uri| imported_file_uri(uri)) else {
                return false;
            };
            Some(uri)
        }
        _ => return false,
    };
    let name = match file.get("name") {
        None if uri.is_none() => None,
        Some(Value::String(name)) if !name.is_empty() && name.encode_utf16().count() <= 200 => {
            Some(name.as_str())
        }
        _ => return false,
    };
    let description = match file.get("description") {
        None => None,
        Some(Value::String(description)) if description.len() <= 400_000 => {
            Some(description.as_str())
        }
        _ => return false,
    };
    if file
        .get("mention")
        .is_some_and(|mention| !valid_attachment_mention(mention, text))
        || encoded.len() > (MAX_IMPORTED_FILE_BYTES / 3 + 1) * 4
    {
        return false;
    }
    let Ok(bytes) = STANDARD.decode(encoded) else {
        return false;
    };
    if STANDARD.encode(&bytes) != encoded
        || bytes.len() > uri.map_or(MAX_IMPORTED_FILE_BYTES, |_| MAX_IMPORTED_URI_FILE_BYTES)
    {
        return false;
    }
    *total = total.saturating_add(bytes.len());
    if *total > MAX_IMPORTED_FILE_BYTES {
        return false;
    }
    match (uri, mime) {
        (uri, "text/plain")
            if uri.is_some() || (!bytes.is_empty() && name.is_some_and(valid_inline_text_name)) =>
        {
            let Ok(content) = std::str::from_utf8(&bytes) else {
                return false;
            };
            let mut expected = format!("\n\nAttached file: {}", name.unwrap_or_default());
            if let Some(description) = description {
                expected.push_str(&format!("\nDescription: {description}"));
            }
            expected.push_str("\n\n");
            expected.push_str(content);
            part == &serde_json::json!({"type":"text","text":expected})
        }
        (_, "image/png") if valid_image("image/png", &bytes) => {
            part == &serde_json::json!({
                "type":"media", "kind":"image", "mime_type":"image/png",
                "location":format!("data:image/png;base64,{encoded}"), "filename":name
            })
        }
        (_, mime) if valid_office_archive(mime, &bytes) => {
            part == &serde_json::json!({
                "type":"media", "kind":"document", "mime_type":mime,
                "location":format!("data:{mime};base64,{encoded}"), "filename":name
            })
        }
        _ => false,
    }
}

fn fork_user_message(body: &Value, id: &str) -> bool {
    if body["id"] != id
        || body["type"] != "user"
        || !body["text"].is_string()
        || !body["time"]["created"].is_i64()
        || !body
            .get("agents")
            .is_none_or(|agents| agents.as_array().is_some_and(Vec::is_empty))
        || !body
            .get("skills")
            .is_none_or(|_| valid_skill_attachments(body))
    {
        return false;
    }
    if body.pointer("/executor/version").and_then(Value::as_u64) == Some(1) {
        let (Some(files), Some(parts)) = (body["files"].as_array(), body["parts"].as_array())
        else {
            return false;
        };
        let aligned = parts.len() == files.len() + 1
            && parts[0].as_object().is_some_and(|part| {
                part.len() == 2 && part["type"] == "text" && part["text"] == body["text"]
            });
        if !aligned {
            return false;
        }
        if body["skills"]
            .as_array()
            .is_some_and(|skills| !skills.is_empty())
            && body
                .pointer("/executor/trusted_skill_attachments")
                .is_none()
        {
            if body["executor"]
                .as_object()
                .is_none_or(|executor| executor.len() != 1)
                || files.is_empty()
                || files.len() > MAX_IMPORTED_FILES
            {
                return false;
            }
            let mut total = 0usize;
            return files.iter().zip(parts.iter().skip(1)).all(|(file, part)| {
                materialized_file_part(
                    file,
                    part,
                    body["text"].as_str().unwrap_or_default(),
                    &mut total,
                )
            });
        }
        if files
            .iter()
            .zip(parts.iter().skip(1))
            .all(|(file, part)| versioned_media_pair(file, part))
        {
            return true;
        }
        // Both imported file-only turns and native trusted skill turns can
        // contain materialized URI text. The latter retains its original
        // skill marker only when every file still matches its model part.
        let trusted = body.pointer("/executor/trusted_skill_attachments") == Some(&Value::from(1));
        if (body["skills"].as_array().is_some_and(Vec::is_empty) || trusted)
            && !files.is_empty()
            && files.len() <= MAX_IMPORTED_FILES
            && body["executor"]
                .as_object()
                .is_some_and(|executor| executor.len() == if trusted { 2 } else { 1 })
        {
            let mut total = 0usize;
            return files.iter().zip(parts.iter().skip(1)).all(|(file, part)| {
                materialized_file_part(
                    file,
                    part,
                    body["text"].as_str().unwrap_or_default(),
                    &mut total,
                )
            });
        }
        return false;
    }
    if body.get("executor").is_some() || body.get("parts").is_some() {
        return false;
    }
    // Old public user rows may omit any of these optional arrays. No parts or
    // executor means there is no second, hidden model projection to restore.
    body.get("files")
        .is_none_or(|files| files.as_array().is_some_and(Vec::is_empty))
        || body["files"]
            .as_array()
            .is_some_and(|files| !files.is_empty() && files.iter().all(fork_media_file))
}

// Public event rows carry no assistant usage, but still need their own
// complete shape before they can be copied into a new durable transcript.
/// Copy validated history under fresh message IDs and remap checkpoint keep IDs.
fn copy_fork_messages(
    tx: &Transaction<'_>,
    target_id: &str,
    selected: &[crate::MessageRecord],
) -> Result<()> {
    for message in selected {
        let copied_id = copied_message_id(target_id, message.seq);
        // Inbox IDs and delivered message IDs share one global namespace.
        // A fork bypasses admit_inbox, so check both before writing a
        // copied message and report the same conflict for either case.
        let reserved: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM linden_inbox WHERE id=?1)
                    OR EXISTS(SELECT 1 FROM linden_message WHERE id=?1)",
            [&copied_id],
            |row| row.get(0),
        )?;
        if reserved {
            return Err(StoreError::Conflict(copied_id));
        }
        let mut body = message.body.clone();
        // Core inbox and executor rows do not carry a body ID. Preserve
        // that representation so a fork of this fork remains valid.
        if body.get("id").is_some() {
            body["id"] = Value::String(copied_id.clone());
        }
        if message.kind == "compaction" && body.get("checkpoint").is_some() {
            if let Some(keep_id) = body.pointer("/metadata/keepID").and_then(Value::as_str) {
                let kept = selected
                    .iter()
                    .find(|source| source.id == keep_id)
                    .expect("validated compaction keepID");
                body["metadata"]["keepID"] = Value::String(copied_message_id(target_id, kept.seq));
            }
        }
        tx.execute(
            "INSERT INTO linden_message (id,session_id,kind,body_json,seq,created_at_ms)
                 VALUES (?1,?2,?3,?4,?5,?6)",
            params![
                copied_id,
                target_id,
                message.kind,
                serde_json::to_string(&body)?,
                message.seq,
                message.created_at_ms
            ],
        )?;
    }
    Ok(())
}

// Text-only transfer and claim recovery use this deliberately narrow history
// validator: plain user/synthetic text and completed executor text output.
// Fork has an additional validator for fully settled tool groups below. A
// single unsupported row rejects the whole source, including rows after `before`.
pub(crate) fn validate_core_fork_history(history: &[crate::MessageRecord]) -> Result<()> {
    for message in history {
        if !is_settled(&message.kind, &message.body) {
            return Err(StoreError::Unsettled(message.id.clone()));
        }
        let body = &message.body;
        let safe = match message.kind.as_str() {
            "system" if crate::instruction_state::is_native_instruction_notice(message) => true,
            "user" | "synthetic" => body
                .as_object()
                .is_some_and(|object| object.len() == 1 && body["text"].is_string()),
            "assistant" => {
                let executor = body["executor"].as_object();
                let time = body["time"].as_object();
                let parts = body["parts"].as_array();
                body.as_object().is_some_and(|object| {
                    object.keys().all(|key| {
                        matches!(
                            key.as_str(),
                            "executor" | "parts" | "finish_reason" | "usage" | "cost" | "time"
                        )
                    })
                }) && executor.is_some()
                    && valid_assistant_executor(&body["executor"])
                    && time.is_some_and(|object| object.len() == 1)
                    && body["time"]["completed"]
                        .as_i64()
                        .is_some_and(|completed| completed >= message.created_at_ms)
                    && matches!(
                        body["finish_reason"].as_str(),
                        Some("stop" | "length" | "interrupted")
                    )
                    && body["cost"]
                        .as_f64()
                        .is_some_and(|cost| cost.is_finite() && cost >= 0.0)
                    && body.get("usage").is_some_and(|usage| {
                        usage.is_null() || (usage.is_object() && assistant_usage(body).is_some())
                    })
                    && parts.is_some_and(|parts| {
                        !parts.is_empty()
                            && parts.iter().all(|part| {
                                part.as_object().is_some_and(|object| {
                                    object
                                        .keys()
                                        .all(|key| matches!(key.as_str(), "type" | "id" | "text"))
                                }) && part["type"] == "text"
                                    && part["text"].is_string()
                                    && part
                                        .get("id")
                                        .is_none_or(|id| id.is_null() || id.is_string())
                            })
                    })
            }
            _ => false,
        };
        if !safe {
            return Err(StoreError::Unavailable(
                "Core fork history has an unsupported or incomplete message",
            ));
        }
    }
    Ok(())
}

// A core prompt can persist its already materialized inline attachments in
// the old public user body shape. Require the existing file/part proof and
// bounded bytes; historical URI attachments are copied without reopening them.
fn valid_core_fork_user(body: &Value, id: &str) -> bool {
    if body
        .as_object()
        .is_some_and(|object| object.len() == 1 && body["text"].is_string())
    {
        return true;
    }
    let Some(files) = body["files"].as_array() else {
        return false;
    };
    files.len() <= MAX_IMPORTED_FILES
        && files.iter().fold(0usize, |size, file| {
            size.saturating_add(file["data"].as_str().map_or(usize::MAX, str::len))
        }) <= (MAX_IMPORTED_FILE_BYTES / 3 + 1) * 4
        && fork_user_message(body, id)
}

fn valid_core_fork_compaction(
    message: &crate::MessageRecord,
    history: &[crate::MessageRecord],
) -> bool {
    let body = &message.body;
    if crate::compaction::is_trim_marker(body) {
        return crate::compaction::valid_trim_marker(body, message.seq, message.created_at_ms);
    }
    let Some(fields) = body.as_object() else {
        return false;
    };
    let checkpoint = &body["checkpoint"];
    let (Some(through), Some(source)) = (
        checkpoint["through_seq"].as_i64(),
        checkpoint["source_last_seq"].as_i64(),
    ) else {
        return false;
    };
    (fields.len() == 6
        || fields.len() == 7
            && body.get("layers").is_some_and(|layers| {
                crate::compaction::valid_layered_cache(
                    body["text"].as_str().unwrap_or_default(),
                    layers,
                    through,
                )
            }))
        && fields.keys().all(|key| {
            matches!(
                key.as_str(),
                "text" | "reason" | "checkpoint" | "usage" | "resume_pending" | "time" | "layers"
            )
        })
        && assistant_usage(body).is_some()
        && body["text"]
            .as_str()
            .is_some_and(|text| !text.trim().is_empty())
        && matches!(body["reason"].as_str(), Some("manual" | "auto"))
        && body["resume_pending"].is_boolean()
        && body["time"].as_object().is_some_and(|time| time.len() == 1)
        && body["time"]["completed"]
            .as_i64()
            .is_some_and(|completed| completed >= message.created_at_ms)
        && checkpoint
            .as_object()
            .is_some_and(|fields| fields.len() == 3)
        && checkpoint["version"] == 1
        && through > 0
        && source >= through
        && source.checked_add(1) == Some(message.seq)
        && history.iter().any(|prior| prior.seq == through)
        && history.iter().any(|prior| prior.seq == source)
}

fn valid_core_reasoning_part(part: &Value) -> bool {
    part.as_object().is_some_and(|fields| {
        fields
            .keys()
            .all(|key| matches!(key.as_str(), "type" | "id" | "text" | "continuation"))
    }) && part["type"] == "reasoning"
        && part["text"].is_string()
        && part
            .get("id")
            .is_none_or(|id| id.is_null() || id.is_string())
        && part.get("continuation").is_none_or(Value::is_null)
}

fn valid_core_fork_reasoning_assistant(message: &crate::MessageRecord) -> bool {
    let body = &message.body;
    let Some(fields) = body.as_object() else {
        return false;
    };
    let Some(parts) = body["parts"].as_array() else {
        return false;
    };
    fields.keys().all(|key| {
        matches!(
            key.as_str(),
            "executor" | "parts" | "finish_reason" | "usage" | "cost" | "time"
        )
    }) && valid_assistant_executor(&body["executor"])
        && body["time"].as_object().is_some_and(|time| time.len() == 1)
        && body["time"]["completed"]
            .as_i64()
            .is_some_and(|completed| completed >= message.created_at_ms)
        && matches!(
            body["finish_reason"].as_str(),
            Some("stop" | "length" | "interrupted")
        )
        && body["cost"]
            .as_f64()
            .is_some_and(|cost| cost.is_finite() && cost >= 0.0)
        && body.get("usage").is_some_and(|usage| {
            usage.is_null() || (usage.is_object() && assistant_usage(body).is_some())
        })
        && !parts.is_empty()
        && parts.iter().all(|part| {
            if valid_core_reasoning_part(part) {
                return true;
            }
            part.as_object().is_some_and(|fields| {
                fields
                    .keys()
                    .all(|key| matches!(key.as_str(), "type" | "id" | "text"))
            }) && part["type"] == "text"
                && part["text"].is_string()
                && part
                    .get("id")
                    .is_none_or(|id| id.is_null() || id.is_string())
        })
}

/// A core fork may copy completed executor tool groups, materialized prompt
/// media, and complete compaction checkpoints as history. Text-only transfer
/// and explicit claim recovery deliberately keep their narrower validator.
pub(crate) fn validate_core_fork_history_with_tools(
    history: &[crate::MessageRecord],
) -> Result<()> {
    let unsupported =
        || StoreError::Unavailable("Core fork history has an incomplete or unsupported tool group");
    let mut pending = HashMap::<String, (String, i64)>::new();
    for message in history {
        if !is_settled(&message.kind, &message.body) {
            return Err(StoreError::Unsettled(message.id.clone()));
        }
        if message.kind != "tool" && !pending.is_empty() {
            return Err(unsupported());
        }
        match message.kind.as_str() {
            "assistant"
                if message.body["parts"]
                    .as_array()
                    .is_some_and(|parts| parts.iter().any(|part| part["type"] == "tool_call")) =>
            {
                let body = &message.body;
                let Some(parts) = body["parts"].as_array() else {
                    return Err(unsupported());
                };
                if !body.as_object().is_some_and(|object| {
                    object.keys().all(|key| {
                        matches!(
                            key.as_str(),
                            "executor" | "parts" | "finish_reason" | "usage" | "cost" | "time"
                        )
                    })
                }) || !valid_assistant_executor(&body["executor"])
                    || !body["time"]
                        .as_object()
                        .is_some_and(|object| object.len() == 1)
                    || !body["time"]["completed"]
                        .as_i64()
                        .is_some_and(|completed| completed >= message.created_at_ms)
                    || !matches!(
                        body["finish_reason"].as_str(),
                        Some("stop" | "length" | "tool_calls" | "tool-calls")
                    )
                    || !body["cost"]
                        .as_f64()
                        .is_some_and(|cost| cost.is_finite() && cost >= 0.0)
                    || !body.get("usage").is_some_and(|usage| {
                        usage.is_null() || (usage.is_object() && assistant_usage(body).is_some())
                    })
                    || parts.is_empty()
                {
                    return Err(unsupported());
                }
                for part in parts {
                    let Some(fields) = part.as_object() else {
                        return Err(unsupported());
                    };
                    match part["type"].as_str() {
                        Some("text")
                            if fields
                                .keys()
                                .all(|key| matches!(key.as_str(), "type" | "id" | "text"))
                                && part["text"].is_string()
                                && part
                                    .get("id")
                                    .is_none_or(|id| id.is_null() || id.is_string()) => {}
                        Some("reasoning") if valid_core_reasoning_part(part) => {}
                        Some("tool_call")
                            if fields.keys().all(|key| {
                                matches!(key.as_str(), "type" | "id" | "name" | "input")
                            }) && fields.len() == 4
                                && part["id"]
                                    .as_str()
                                    .is_some_and(|id| !id.is_empty() && id.len() <= 256)
                                && part["name"].as_str().is_some_and(|name| !name.is_empty()) =>
                        {
                            let call_id = part["id"].as_str().expect("checked call ID");
                            if pending
                                .insert(
                                    call_id.to_owned(),
                                    (
                                        part["name"].as_str().expect("checked name").to_owned(),
                                        body["time"]["completed"].as_i64().expect("checked time"),
                                    ),
                                )
                                .is_some()
                            {
                                return Err(unsupported());
                            }
                        }
                        _ => return Err(unsupported()),
                    }
                }
            }
            "tool" => {
                let body = &message.body;
                if !body.as_object().is_some_and(|object| {
                    object.len() == 6
                        && object.keys().all(|key| {
                            matches!(
                                key.as_str(),
                                "executor"
                                    | "tool_call_id"
                                    | "name"
                                    | "result"
                                    | "is_error"
                                    | "time"
                            )
                        })
                }) || !body["executor"]
                    .as_object()
                    .is_some_and(|object| object.len() == 1 && body["executor"]["version"] == 1)
                    || !body["time"]
                        .as_object()
                        .is_some_and(|object| object.len() == 1)
                    || !body["is_error"].is_boolean()
                    || !body["time"]["completed"]
                        .as_i64()
                        .is_some_and(|completed| completed >= message.created_at_ms)
                {
                    return Err(unsupported());
                }
                let (Some(call_id), Some(name)) =
                    (body["tool_call_id"].as_str(), body["name"].as_str())
                else {
                    return Err(unsupported());
                };
                if !pending.get(call_id).is_some_and(|(expected, started)| {
                    expected == name && message.created_at_ms >= *started
                }) {
                    return Err(unsupported());
                }
                pending.remove(call_id);
            }
            "system" if crate::instruction_state::is_native_instruction_notice(message) => {}
            "user" if valid_core_fork_user(&message.body, &message.id) => {}
            "compaction" if valid_core_fork_compaction(message, history) => {}
            "assistant"
                if message.body["parts"]
                    .as_array()
                    .is_some_and(|parts| parts.iter().any(valid_core_reasoning_part))
                    && valid_core_fork_reasoning_assistant(message) => {}
            _ => validate_core_fork_history(std::slice::from_ref(message))?,
        }
    }
    if !pending.is_empty() {
        return Err(unsupported());
    }
    Ok(())
}

/// Requests are runtime state, not forked history. Accept only resolved
/// requests that belong to a copied, completed tool call; unrelated resolved
/// forms/questions continue to block the fork.
pub(crate) fn core_fork_requests_settled(
    tx: &Transaction<'_>,
    session_id: &str,
    history: &[crate::MessageRecord],
) -> Result<bool> {
    let mut calls = HashMap::<String, (Value, i64)>::new();
    let mut pending = HashMap::<String, String>::new();
    let mut result_at = HashMap::<String, i64>::new();
    for message in history {
        if message.kind == "assistant" {
            let Some(parts) = message.body["parts"].as_array() else {
                continue;
            };
            for part in parts.iter().filter(|part| part["type"] == "tool_call") {
                let (Some(id), Some(name)) = (part["id"].as_str(), part["name"].as_str()) else {
                    return Ok(false);
                };
                let base = format!("req:{}:{id}", message.id);
                let call = serde_json::json!({"id":id,"name":name,"input":part["input"]});
                if calls
                    .insert(base.clone(), (call, message.created_at_ms))
                    .is_some()
                    || pending.insert(id.to_owned(), base).is_some()
                {
                    return Ok(false);
                }
            }
        } else if message.kind == "tool" {
            let Some(base) = message.body["tool_call_id"]
                .as_str()
                .and_then(|id| pending.remove(id))
            else {
                return Ok(false);
            };
            result_at.insert(base, message.created_at_ms);
        }
    }
    let mut stmt = tx.prepare(
        "SELECT id,payload_json,status,response_json,created_at_ms,resolved_at_ms
         FROM linden_request WHERE session_id=?1",
    )?;
    let requests = stmt.query_map([session_id], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, Option<String>>(3)?,
            row.get::<_, i64>(4)?,
            row.get::<_, Option<i64>>(5)?,
        ))
    })?;
    let mut request_ids = HashMap::<String, String>::new();
    for request in requests {
        let (id, payload_json, status, response_json, created_at_ms, resolved_at_ms) = request?;
        let payload: Value = serde_json::from_str(&payload_json)?;
        let mut matches = calls.iter().filter(|(base, _)| {
            id == **base
                || id.strip_prefix(base.as_str()).is_some_and(|suffix| {
                    suffix.strip_prefix(':').is_some_and(|round| {
                        !round.is_empty() && round.bytes().all(|ch| ch.is_ascii_digit())
                    })
                })
        });
        let Some((base, (call, call_created_at_ms))) = matches.next() else {
            return Ok(false);
        };
        if matches.next().is_some()
            || status != "resolved"
            || response_json.is_none()
            || created_at_ms < *call_created_at_ms
            || !resolved_at_ms.is_some_and(|resolved| {
                resolved >= created_at_ms
                    && result_at
                        .get(base.as_str())
                        .is_some_and(|result| resolved <= *result)
            })
            || payload["tool_call"] != *call
        {
            return Ok(false);
        }
        request_ids.insert(id, base.clone());
    }
    let mut stmt =
        tx.prepare("SELECT id,state,request_id FROM linden_tool_attempt WHERE session_id=?1")?;
    let attempts = stmt.query_map([session_id], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, Option<String>>(2)?,
        ))
    })?;
    for attempt in attempts {
        let (id, state, request_id) = attempt?;
        if state != "started"
            || !calls.contains_key(&id)
            || request_id.is_some_and(|request_id| {
                !request_ids.get(&request_id).is_some_and(|base| base == &id)
            })
        {
            return Ok(false);
        }
    }
    Ok(true)
}

impl SessionStore {
    /// Fork provenance remains available even if the source is later deleted.
    pub fn get_core_fork(&self, id: &str) -> Result<Option<CoreFork>> {
        self.conn
            .query_row(
                "SELECT source_session_id,boundary_type,boundary_message_id
                   FROM linden_session_core_fork WHERE session_id=?1",
                [id],
                |row| {
                    Ok(CoreFork {
                        session_id: row.get(0)?,
                        boundary_type: row.get(1)?,
                        message_id: row.get(2)?,
                    })
                },
            )
            .optional()
            .map_err(Into::into)
    }

    /// Fork a core-only session under a new top-level ID. The HTTP caller
    /// holds the process-local active gate; BEGIN IMMEDIATE and durable checks
    /// reject concurrent/pending work before any new row can commit.
    pub fn fork_core_session(&mut self, input: ForkCoreSession) -> Result<(SessionInfo, CoreFork)> {
        validate_session_id(&input.target_id)?;
        if input.source_id == input.target_id {
            return Err(StoreError::Conflict(input.target_id));
        }
        if input.now_ms < 0 {
            return Err(StoreError::Invalid("invalid fork timestamp"));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let source = get_session(&tx, &input.source_id)?
            .ok_or_else(|| StoreError::NotFound(input.source_id.clone()))?;
        if source.mode.core().is_none() {
            return Err(StoreError::Unavailable("Core session mode is unclassified"));
        }
        if get_session(&tx, &input.target_id)?.is_some() {
            return Err(StoreError::Conflict(input.target_id));
        }
        if core_session_busy(&tx, &input.source_id)? {
            return Err(StoreError::Busy(input.source_id));
        }
        let pending_form: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM linden_form
              WHERE session_id=?1 AND json_extract(state_json,'$.status')='pending')",
            [&input.source_id],
            |row| row.get(0),
        )?;
        if pending_form {
            return Err(StoreError::Busy(input.source_id));
        }
        // A fork copies the message history alone: subagents, settled forms
        // and file snapshots stay with the source. Only a staged rewind,
        // which would change what is copied, blocks it.
        let dependent_state: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM linden_session_revert WHERE session_id=?1)",
            [&input.source_id],
            |row| row.get(0),
        )?;
        if dependent_state {
            return Err(StoreError::Unavailable("Core fork has a staged rewind"));
        }
        let history = messages(&tx, &input.source_id)?;
        if history.is_empty() {
            return Err(StoreError::Invalid("Cannot fork an empty session"));
        }
        validate_core_fork_history_with_tools(&history)?;
        if !core_tool_history_settled(&tx, &input.source_id)?
            || !core_fork_requests_settled(&tx, &input.source_id, &history)?
        {
            return Err(StoreError::Unavailable(
                "Core fork cannot verify settled tool attempts or requests",
            ));
        }
        let (selected, boundary_type, boundary_id) = match input.before.as_deref() {
            Some(before) => {
                let index = history
                    .iter()
                    .position(|message| message.id == before)
                    .ok_or(StoreError::Invalid("Fork boundary message not found"))?;
                if index == 0 {
                    return Err(StoreError::Invalid("Fork history would be empty"));
                }
                (&history[..index], "before", before.to_owned())
            }
            None => (
                &history[..],
                "through",
                history.last().expect("nonempty").id.clone(),
            ),
        };
        // A turn-only fork starts at the turn's user message, so the child
        // carries one question and its answer without the earlier ones.
        let selected = if input.turn {
            let start = selected
                .iter()
                .rposition(|message| message.kind == "user")
                .ok_or(StoreError::Invalid("Fork turn has no user message"))?;
            &selected[start..]
        } else {
            selected
        };
        validate_core_fork_history_with_tools(selected)?;
        let (selected_model_id, selected_agent): (Option<String>, Option<String>) = tx.query_row(
            "SELECT selected_model_id,agent FROM linden_session WHERE id=?1",
            [&input.source_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let permissions = source
            .permissions
            .as_ref()
            .map(serde_json::to_string)
            .transpose()?;
        let metadata = source
            .metadata
            .as_ref()
            .map(serde_json::to_string)
            .transpose()?;
        tx.execute(
            "INSERT INTO linden_session
               (id,parent_id,directory,title,permissions_json,metadata_json,
                created_at_ms,updated_at_ms,selected_model_id,mode,agent)
             VALUES (?1,NULL,?2,?3,?4,?5,?6,?6,?7,?8,?9)",
            params![
                input.target_id,
                source.directory,
                fork_title(source.title.as_deref()),
                permissions,
                metadata,
                input.now_ms,
                selected_model_id,
                source.mode.core().map(crate::CoreSessionMode::as_db),
                selected_agent
            ],
        )?;
        tx.execute(
            "INSERT INTO linden_session_core_fork
               (session_id,source_session_id,boundary_type,boundary_message_id)
             VALUES (?1,?2,?3,?4)",
            params![input.target_id, input.source_id, boundary_type, boundary_id],
        )?;
        copy_fork_messages(&tx, &input.target_id, selected)?;
        // API-managed entries are session state rather than message history.
        // Copy active values and removal tombstones, as the old fork snapshot
        // does, so a removed value cannot reappear in the child.
        tx.execute(
            "INSERT INTO linden_instruction_entry
               (session_id,key,value_json,removed,created_at_ms,updated_at_ms)
             SELECT ?1,key,value_json,removed,?2,?2
               FROM linden_instruction_entry WHERE session_id=?3",
            params![input.target_id, input.now_ms, input.source_id],
        )?;
        // The copied prefix occupies the child's visible sequence range.
        // Anchor inherited instruction values at its final row so rewinding
        // that prefix can invalidate the fork baseline.
        crate::instruction_state::derive_tx(
            &tx,
            &input.source_id,
            &input.target_id,
            selected.last().map_or(0, |message| message.seq),
        )?;
        let info = get_session(&tx, &input.target_id)?
            .ok_or_else(|| StoreError::NotFound(input.target_id.clone()))?;
        let provenance = CoreFork {
            session_id: input.source_id,
            boundary_type: boundary_type.to_owned(),
            message_id: boundary_id,
        };
        tx.commit()?;
        Ok((info, provenance))
    }
}
/// The executor's metadata on an assistant message: format version, the
/// selected model and its provider, and the prefix fingerprint its reasoning
/// proofs are bound to.
pub(crate) fn valid_assistant_executor(executor: &Value) -> bool {
    executor.as_object().is_some_and(|object| {
        object.keys().all(|key| {
            matches!(
                key.as_str(),
                "version" | "model_id" | "provider_id" | "reasoning_binding"
            )
        })
    }) && executor["version"] == 1
        && executor
            .get("model_id")
            .is_none_or(|id| id.as_str().is_some_and(|id| !id.is_empty()))
        && executor
            .get("provider_id")
            .is_none_or(|id| id.as_str().is_some_and(|id| !id.is_empty()))
        && executor.get("reasoning_binding").is_none_or(|binding| {
            binding.as_str().is_some_and(|binding| {
                binding.len() == 64 && binding.bytes().all(|byte| byte.is_ascii_hexdigit())
            })
        })
}
