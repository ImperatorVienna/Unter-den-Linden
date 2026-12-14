use crate::{
    session::get_session, validate_message_id, MessageRecord, Result, SessionStore, StoreError,
};
use rusqlite::{params, OptionalExtension, TransactionBehavior};
use serde_json::{json, Value};

pub(crate) fn valid_layered_cache(summary: &str, layers: &Value, through: i64) -> bool {
    let Some(fields) = layers.as_object() else {
        return false;
    };
    let (Some(archive), Some(recent)) = (layers["archive"].as_str(), layers["recent"].as_str())
    else {
        return false;
    };
    if fields.len() != 6
        || layers["version"] != 1
        || [
            archive,
            recent,
            layers["promoted"].as_str().unwrap_or_default(),
        ]
        .iter()
        .any(|text| text.len() > 64 * 1024)
        || layers["promoted"].as_str().is_none()
        || !layers["promoted_through_seq"]
            .as_i64()
            .is_some_and(|seq| seq >= 0 && seq <= through)
        || !layers["suggested_memories"]
            .as_array()
            .is_some_and(|items| {
                items.len() <= 5
                    && items.iter().all(|item| {
                        item.as_object().is_some_and(|fields| fields.len() == 2)
                            && item["title"].as_str().is_some_and(|text| text.len() <= 160)
                            && item["text"]
                                .as_str()
                                .is_some_and(|text| text.len() <= 2_000)
                    })
            })
    {
        return false;
    }
    let expected = if archive.is_empty() {
        recent.to_owned()
    } else {
        format!("## Older context\n{archive}\n\n## Recent context\n{recent}")
    };
    let Some(suffix) = summary.trim().strip_prefix(&expected) else {
        return false;
    };
    suffix.is_empty()
        || suffix.starts_with("\n\n[Older attachment inventory: ")
            && suffix.ends_with("Attachment contents were omitted from this summary; ask for reattachment if needed.]")
}

pub struct CompleteCompaction<'a> {
    pub session_id: &'a str,
    pub control_id: &'a str,
    pub summary_id: &'a str,
    pub summary: &'a str,
    pub summarized_through_seq: i64,
    pub source_last_seq: i64,
    /// Provider usage of the summary requests made with the conversation's
    /// model (the protocol `Usage` object, summed over rolling chunks).
    /// `None` when a host service wrote the summary: the host bills it
    /// outside this session, so it adds nothing to the session's usage.
    pub usage: Option<&'a Value>,
    pub now_ms: i64,
}

/// An automatic compaction that only trims long tool outputs: no summary is
/// written. Tool results up to `source_last_seq` keep their start and end in
/// later model requests; the conversation is otherwise kept as it is.
pub struct CompleteTrim<'a> {
    pub session_id: &'a str,
    pub control_id: &'a str,
    pub marker_id: &'a str,
    /// Shown where the old client shows a compaction summary.
    pub notice: &'a str,
    pub source_last_seq: i64,
    pub now_ms: i64,
}

impl SessionStore {
    /// Commits a generated summary and consumes its control item together. Raw
    /// messages stay in the database; the model adapter applies the checkpoint.
    /// `source_last_seq` must still be the final visible message at commit time.
    pub fn complete_compaction(&mut self, input: CompleteCompaction<'_>) -> Result<MessageRecord> {
        self.commit_compaction(input, false, None)
    }

    /// Store the reusable summary tiers inside the checkpoint record. Core
    /// transcript export carries this record unchanged to another device.
    pub fn complete_layered_compaction(
        &mut self,
        input: CompleteCompaction<'_>,
        layers: Value,
    ) -> Result<MessageRecord> {
        if !valid_layered_cache(input.summary, &layers, input.summarized_through_seq) {
            return Err(StoreError::Invalid("invalid compaction layers"));
        }
        self.commit_compaction(input, false, Some(layers))
    }

    /// Commits a trim-only compaction and consumes its control item together.
    /// The same control, history and request checks apply as for a summary.
    pub fn complete_trim(&mut self, input: CompleteTrim<'_>) -> Result<MessageRecord> {
        self.commit_compaction(
            CompleteCompaction {
                session_id: input.session_id,
                control_id: input.control_id,
                summary_id: input.marker_id,
                summary: input.notice,
                summarized_through_seq: input.source_last_seq,
                source_last_seq: input.source_last_seq,
                usage: None,
                now_ms: input.now_ms,
            },
            true,
            None,
        )
    }

    fn commit_compaction(
        &mut self,
        input: CompleteCompaction<'_>,
        trim_only: bool,
        layers: Option<Value>,
    ) -> Result<MessageRecord> {
        let CompleteCompaction {
            session_id,
            control_id,
            summary_id,
            summary,
            summarized_through_seq,
            source_last_seq,
            usage,
            now_ms,
        } = input;
        if usage.is_some_and(|usage| !usage.is_object()) {
            return Err(StoreError::Invalid("invalid compaction usage"));
        }
        validate_message_id(summary_id)?;
        let summary = summary.trim();
        if summary.is_empty() {
            return Err(StoreError::Invalid("compaction summary is empty"));
        }
        if summarized_through_seq < 1 || source_last_seq < summarized_through_seq {
            return Err(StoreError::Invalid("compaction boundary is empty"));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let session = get_session(&tx, session_id)?
            .ok_or_else(|| StoreError::NotFound(session_id.to_owned()))?;
        if session.staged_revert {
            return Err(StoreError::Conflict("session has a staged revert".into()));
        }
        let control: Option<(String, String)> = tx
            .query_row(
                "SELECT kind,payload_json FROM linden_inbox WHERE id=?1 AND session_id=?2",
                params![control_id, session_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let Some(("compaction", payload)) = control
            .as_ref()
            .map(|(kind, payload)| (kind.as_str(), payload.as_str()))
        else {
            return Err(StoreError::Conflict(control_id.to_owned()));
        };
        let payload: Value = serde_json::from_str(payload)?;
        let reason = match payload.as_object() {
            Some(payload) if payload.is_empty() => "manual",
            Some(payload) if payload.len() == 1 => {
                match payload.get("reason").and_then(Value::as_str) {
                    Some("manual") => "manual",
                    Some("auto") => "auto",
                    _ => return Err(StoreError::Invalid("invalid compaction control reason")),
                }
            }
            _ => return Err(StoreError::Invalid("invalid compaction control reason")),
        };
        let latest_seq: i64 = tx.query_row(
            "SELECT COALESCE(MAX(seq),0) FROM linden_message WHERE session_id=?1",
            [session_id],
            |row| row.get(0),
        )?;
        if latest_seq != source_last_seq {
            return Err(StoreError::Conflict(
                "compaction history changed during generation".into(),
            ));
        }
        let pending_request: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM linden_request WHERE session_id=?1 AND status='pending')",
            [session_id],
            |row| row.get(0),
        )?;
        if pending_request {
            return Err(StoreError::Busy(session_id.to_owned()));
        }
        let boundary_exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM linden_message WHERE session_id=?1 AND seq=?2)",
            params![session_id, summarized_through_seq],
            |row| row.get(0),
        )?;
        if !boundary_exists {
            return Err(StoreError::Invalid(
                "compaction boundary message is missing",
            ));
        }
        let latest_kind: String = tx.query_row(
            "SELECT kind FROM linden_message WHERE session_id=?1 AND seq=?2",
            params![session_id, source_last_seq],
            |row| row.get(0),
        )?;
        let resume_pending = matches!(latest_kind.as_str(), "user" | "synthetic" | "tool");
        let body = if trim_only {
            json!({
                "text": summary,
                "reason": reason,
                "trim": {"version": 1, "through_seq": source_last_seq},
                "resume_pending": resume_pending,
                "time": {"completed": now_ms},
            })
        } else {
            json!({
                "text": summary,
                "reason": reason,
                "checkpoint": {"version": 1, "through_seq": summarized_through_seq, "source_last_seq": source_last_seq},
                "usage": match usage {
                    Some(tokens) => json!({"source": "conversation", "tokens": tokens}),
                    None => json!({"source": "host"}),
                },
                "resume_pending": resume_pending,
                "time": {"completed": now_ms},
            })
        };
        let mut body = body;
        if let Some(layers) = layers {
            body["layers"] = layers;
        }
        let seq = source_last_seq
            .checked_add(1)
            .ok_or(StoreError::Invalid("message sequence overflow"))?;
        let id_in_use: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM linden_inbox WHERE id=?1)
              OR EXISTS(SELECT 1 FROM linden_message WHERE id=?1)",
            [summary_id],
            |row| row.get(0),
        )?;
        if id_in_use {
            return Err(StoreError::Conflict(summary_id.to_owned()));
        }
        tx.execute(
            "INSERT INTO linden_message (id,session_id,kind,body_json,seq,created_at_ms) VALUES (?1,?2,'compaction',?3,?4,?5)",
            params![summary_id, session_id, serde_json::to_string(&body)?, seq, now_ms],
        )?;
        // Both forms rewrite the prefix the provider saw (a summary replaces
        // turns, a trim shortens old tool results), so both start a new
        // instruction epoch: the current instructions and tools become the
        // baseline, and the notices before it leave the model view.
        crate::instruction_state::compact_tx(&tx, session_id, seq)?;
        tx.execute(
            "DELETE FROM linden_inbox WHERE id=?1 AND session_id=?2",
            params![control_id, session_id],
        )?;
        tx.execute(
            "UPDATE linden_session SET updated_at_ms=?2 WHERE id=?1",
            params![session_id, now_ms],
        )?;
        tx.commit()?;
        Ok(MessageRecord {
            id: summary_id.to_owned(),
            session_id: session_id.to_owned(),
            kind: "compaction".into(),
            body,
            seq,
            created_at_ms: now_ms,
        })
    }
}

/// A committed trim-only compaction (see `CompleteTrim`). Fork copies it;
/// transfer leaves it out, since trimming only shortens what a model reads.
pub(crate) fn is_trim_marker(body: &Value) -> bool {
    body.get("trim").is_some()
}

pub(crate) fn valid_trim_marker(body: &Value, seq: i64, created_at_ms: i64) -> bool {
    let Some(fields) = body.as_object() else {
        return false;
    };
    let through = body["trim"]["through_seq"].as_i64();
    fields.len() == 5
        && fields.keys().all(|key| {
            matches!(
                key.as_str(),
                "text" | "reason" | "trim" | "resume_pending" | "time"
            )
        })
        && body["text"]
            .as_str()
            .is_some_and(|text| !text.trim().is_empty())
        && matches!(body["reason"].as_str(), Some("manual" | "auto"))
        && body["resume_pending"].is_boolean()
        && body["time"].as_object().is_some_and(|time| time.len() == 1)
        && body["time"]["completed"]
            .as_i64()
            .is_some_and(|completed| completed >= created_at_ms)
        && body["trim"].as_object().is_some_and(|trim| trim.len() == 2)
        && body["trim"]["version"] == 1
        && through.is_some_and(|through| through > 0 && through < seq)
}
