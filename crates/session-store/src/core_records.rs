//! Transcript version 3: a core session's history as its own records, with
//! message IDs, times and tool records kept, for backups and for carrying a
//! conversation between devices. Nothing that grants authority travels with
//! it: no requests, tool attempts, instruction notices, leases, subagents or
//! file snapshots, and provider-bound reasoning proofs are left out. The same
//! history exported, imported elsewhere and exported again is identical.

use crate::{
    fork::validate_core_fork_history_with_tools,
    session::{core_session_busy, core_tool_history_settled, get_session},
    transfer::{insert_message, messages},
    validate_session_id, MessageRecord, NewMessage, Result, SessionInfo, SessionStore, StoreError,
};
use rusqlite::{params, Transaction, TransactionBehavior};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use std::{collections::HashSet, path::Path};

/// The record transcript version.
pub const CORE_RECORDS_VERSION: u8 = 3;
const MAX_RECORDS: usize = 65_536;
const MAX_RECORD_BYTES: usize = 192 * 1024 * 1024;
const MAX_TITLE_BYTES: usize = 1024;

/// One message as the core stores it. Compaction positions in `body` count
/// records of the whole transcript from 1.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CoreRecord {
    pub id: String,
    pub kind: String,
    pub created_at_ms: i64,
    pub body: Value,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CoreRecordTranscript {
    pub version: u8,
    pub title: Option<String>,
    pub messages: Vec<CoreRecord>,
}

/// A required nullable message boundary. Omitting it does not select an empty history.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct CoreRecordBoundary(pub Option<String>);

impl<'de> Deserialize<'de> for CoreRecordBoundary {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        match Value::deserialize(deserializer)? {
            Value::Null => Ok(Self(None)),
            Value::String(id) => Ok(Self(Some(id))),
            _ => Err(serde::de::Error::custom(
                "boundary must be a message ID or null",
            )),
        }
    }
}

/// Replace the history after `after` (all of it when null) with `messages`,
/// provided the current last message is still `expectedTail`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CoreRecordAppend {
    pub version: u8,
    pub after: CoreRecordBoundary,
    #[serde(rename = "expectedTail")]
    pub expected_tail: CoreRecordBoundary,
    pub messages: Vec<CoreRecord>,
}

/// Removes what only the provider can use from an executor step: the
/// reasoning binding, reasoning proofs and provider-private blocks. Reasoning
/// text stays.
fn without_provider_data(body: &mut Value) {
    if body.pointer("/executor/version").and_then(Value::as_u64) != Some(1) {
        return;
    }
    if let Some(executor) = body["executor"].as_object_mut() {
        executor.remove("reasoning_binding");
    }
    let Some(parts) = body["parts"].as_array_mut() else {
        return;
    };
    parts.retain(|part| {
        !matches!(
            part["type"].as_str(),
            Some("redacted_thinking" | "provider_block")
        )
    });
    for part in parts {
        // Reasoning proofs only verify with the provider and the exact prefix
        // they were made for.
        if part["type"] == "reasoning" {
            part["continuation"] = Value::Null;
        }
    }
}

/// A stored record as clients read it: everything but provider-only data.
pub fn readable_record(mut record: MessageRecord) -> MessageRecord {
    if record.kind == "assistant" {
        without_provider_data(&mut record.body);
    }
    record
}

/// A stored record in its carried form, or None when it is not carried.
fn carried(record: &MessageRecord) -> Option<(String, Value)> {
    let mut body = record.body.clone();
    match record.kind.as_str() {
        // Instruction notices carry host trust; the receiving host writes its own.
        "system" => return None,
        "assistant" if body.pointer("/executor/version").and_then(Value::as_u64) == Some(1) => {
            without_provider_data(&mut body);
            if body["parts"].as_array().is_none_or(Vec::is_empty) {
                return None;
            }
        }
        // A copied summary has nothing left to resume.
        "compaction" if body.get("resume_pending").is_some() => {
            body["resume_pending"] = Value::Bool(false);
        }
        _ => {}
    }
    Some((record.kind.clone(), body))
}

/// Rewrites the record positions a compaction names, from one numbering to
/// another; `map` returns None for a position with no counterpart.
fn renumber(body: &mut Value, map: impl Fn(i64) -> Option<i64>) -> Result<()> {
    let unsupported = || StoreError::Unavailable("Core record transcript has an unknown position");
    for pointer in [
        "/checkpoint/through_seq",
        "/checkpoint/source_last_seq",
        "/trim/through_seq",
        "/layers/promoted_through_seq",
    ] {
        if let Some(value) = body.pointer_mut(pointer) {
            let position = value.as_i64().ok_or_else(unsupported)?;
            if position > 0 {
                *value = Value::from(map(position).ok_or_else(unsupported)?);
            }
        }
    }
    Ok(())
}

impl CoreRecordTranscript {
    pub fn validate(&self) -> Result<()> {
        if self.version != CORE_RECORDS_VERSION
            || self
                .title
                .as_ref()
                .is_some_and(|title| title.len() > MAX_TITLE_BYTES)
        {
            return Err(StoreError::Invalid("invalid core record transcript"));
        }
        validate_records(&self.messages)
    }
}

impl CoreRecordAppend {
    pub fn validate(&self) -> Result<()> {
        if self.version != CORE_RECORDS_VERSION {
            return Err(StoreError::Invalid("invalid core record append"));
        }
        validate_records(&self.messages)
    }
}

fn validate_records(records: &[CoreRecord]) -> Result<()> {
    if records.len() > MAX_RECORDS {
        return Err(StoreError::Invalid("core record transcript is too long"));
    }
    let mut size = 0usize;
    let mut ids = HashSet::new();
    for record in records {
        crate::validate_message_id(&record.id)?;
        if !ids.insert(record.id.as_str()) {
            return Err(StoreError::Conflict(record.id.clone()));
        }
        if record.created_at_ms < 0
            || !matches!(
                record.kind.as_str(),
                "user" | "synthetic" | "assistant" | "tool" | "compaction"
            )
            // Only the native observer writes this marker.
            || record.body.get("linden_instruction_notice").is_some()
        {
            return Err(StoreError::Invalid("unsupported core record"));
        }
        size = size.saturating_add(serde_json::to_vec(&record.body)?.len());
    }
    if size > MAX_RECORD_BYTES {
        return Err(StoreError::Invalid("core record transcript is too large"));
    }
    Ok(())
}

/// The carried records of a history, numbered from 1, after a check that the
/// whole history is settled and supported.
fn export_records(history: &[MessageRecord]) -> Result<Vec<CoreRecord>> {
    let kept = history
        .iter()
        .filter_map(|record| carried(record).map(|carried| (record, carried)))
        .collect::<Vec<_>>();
    // A position names the last kept record at or before the stored one.
    let position = |seq: i64| {
        kept.iter()
            .rposition(|(record, _)| record.seq <= seq)
            .map(|index| index as i64 + 1)
    };
    let mut out = Vec::with_capacity(kept.len());
    for (record, (kind, mut body)) in kept.iter().cloned() {
        renumber(&mut body, position)?;
        out.push(CoreRecord {
            id: record.id.clone(),
            kind,
            created_at_ms: record.created_at_ms,
            body,
        });
    }
    validate_carried(&out, 0)?;
    Ok(out)
}

/// Checks records as the history they become, the first at `offset + 1`.
fn validate_carried(records: &[CoreRecord], offset: i64) -> Result<Vec<MessageRecord>> {
    let history = records
        .iter()
        .enumerate()
        .map(|(index, record)| MessageRecord {
            id: record.id.clone(),
            session_id: String::new(),
            kind: record.kind.clone(),
            body: record.body.clone(),
            seq: offset + index as i64 + 1,
            created_at_ms: record.created_at_ms,
        })
        .collect::<Vec<_>>();
    if history.iter().any(|record| {
        carried(record).is_none_or(|(_, body)| body != record.body) || record.kind == "system"
    }) {
        return Err(StoreError::Invalid(
            "core record is not in its carried form",
        ));
    }
    Ok(history)
}

/// Writes carried records after `prior` (the kept history, in order).
fn insert_records(
    tx: &Transaction<'_>,
    session_id: &str,
    prior: &[MessageRecord],
    records: &[CoreRecord],
) -> Result<()> {
    let mut seqs = prior.iter().map(|record| record.seq).collect::<Vec<_>>();
    for record in records {
        let mut body = record.body.clone();
        // Positions count the whole carried history from 1.
        renumber(&mut body, |position| {
            usize::try_from(position - 1)
                .ok()
                .and_then(|index| seqs.get(index).copied())
        })?;
        let inserted = insert_message(
            tx,
            &NewMessage {
                id: record.id.clone(),
                session_id: session_id.to_owned(),
                kind: record.kind.clone(),
                body,
                created_at_ms: record.created_at_ms,
            },
        )?;
        seqs.push(inserted.seq);
    }
    Ok(())
}

fn journal_session(tx: &Transaction<'_>, session_id: &str) -> Result<()> {
    tx.execute(
        "INSERT INTO linden_event_journal(kind,session_id,record_id)
         VALUES ('session',?1,?1)",
        [session_id],
    )?;
    tx.execute(
        "DELETE FROM linden_event_journal WHERE sequence <=
         (SELECT COALESCE(MAX(sequence),0)-4096 FROM linden_event_journal)",
        [],
    )?;
    Ok(())
}

/// Refuses a session that is running, waiting for an answer or rewinding.
fn settled_core_session(
    tx: &Transaction<'_>,
    id: &str,
    is_active: impl Fn(&str) -> bool,
) -> Result<SessionInfo> {
    let info = get_session(tx, id)?.ok_or_else(|| StoreError::NotFound(id.to_owned()))?;
    if info.mode.core().is_none() {
        return Err(StoreError::Unavailable("Core session mode is unclassified"));
    }
    let waiting: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM linden_form
              WHERE session_id=?1 AND json_extract(state_json,'$.status')='pending')
             OR EXISTS(SELECT 1 FROM linden_request WHERE session_id=?1 AND status='pending')
             OR EXISTS(SELECT 1 FROM linden_session_revert WHERE session_id=?1)",
        [id],
        |row| row.get(0),
    )?;
    if is_active(id) || core_session_busy(tx, id)? || waiting {
        return Err(StoreError::Busy(id.to_owned()));
    }
    if !core_tool_history_settled(tx, id)? {
        return Err(StoreError::Unavailable(
            "Core transfer has an incomplete tool attempt",
        ));
    }
    Ok(info)
}

impl SessionStore {
    /// The session's history as carried records. Subagents, settled requests
    /// and forms, and file snapshots stay here and do not block it.
    pub fn export_core_records(
        &mut self,
        id: &str,
        is_active: impl Fn(&str) -> bool,
    ) -> Result<CoreRecordTranscript> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let info = settled_core_session(&tx, id, is_active)?;
        let transcript = CoreRecordTranscript {
            version: CORE_RECORDS_VERSION,
            title: info.title,
            messages: export_records(&messages(&tx, id)?)?,
        };
        tx.commit()?;
        Ok(transcript)
    }

    /// A new top-level core session holding the carried records under their
    /// own IDs. A record ID already in this database is a conflict.
    pub fn import_core_records(
        &mut self,
        target_id: &str,
        directory: &str,
        data: &CoreRecordTranscript,
        settings: (&crate::SessionWorkspace, &Value),
        now_ms: i64,
    ) -> Result<SessionInfo> {
        validate_session_id(target_id)?;
        data.validate()?;
        validate_core_fork_history_with_tools(&validate_carried(&data.messages, 0)?)?;
        if now_ms < 0 || !Path::new(directory).is_absolute() {
            return Err(StoreError::Invalid("invalid core import destination"));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if get_session(&tx, target_id)?.is_some() {
            return Err(StoreError::Conflict(target_id.to_owned()));
        }
        let (workspace, rules) = settings;
        if !workspace.folders.is_empty() && !workspace.folders.iter().any(|f| f == directory) {
            return Err(StoreError::Invalid(
                "a working session's directory is one of its folders",
            ));
        }
        // The mode is set from the folders with the settings below.
        tx.execute(
            "INSERT INTO linden_session
               (id,parent_id,directory,title,permissions_json,metadata_json,
                created_at_ms,updated_at_ms,selected_model_id,mode)
             VALUES (?1,NULL,?2,?3,NULL,NULL,?4,?4,NULL,'chat')",
            params![target_id, directory, data.title.as_deref(), now_ms],
        )?;
        crate::workspace::write_workspace(&tx, target_id, workspace, rules, now_ms)?;
        insert_records(&tx, target_id, &[], &data.messages)?;
        journal_session(&tx, target_id)?;
        let info =
            get_session(&tx, target_id)?.ok_or_else(|| StoreError::NotFound(target_id.into()))?;
        tx.commit()?;
        Ok(info)
    }

    /// Replaces the history after a kept message with carried records. The
    /// removed messages take their tool attempts, settled requests and file
    /// snapshots with them; files on disk are not changed.
    pub fn append_core_records(
        &mut self,
        id: &str,
        input: &CoreRecordAppend,
        now_ms: i64,
        is_active: impl Fn(&str) -> bool,
    ) -> Result<(SessionInfo, bool)> {
        input.validate()?;
        if now_ms < 0 {
            return Err(StoreError::Invalid("invalid core record append"));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let info = settled_core_session(&tx, id, is_active)?;
        if info.parent_id.is_some() {
            return Err(StoreError::Unavailable(
                "A subagent's history follows its conversation",
            ));
        }
        let archived: bool = tx.query_row(
            "SELECT core_archived_at_ms IS NOT NULL FROM linden_session WHERE id=?1",
            [id],
            |row| row.get(0),
        )?;
        if archived {
            return Err(StoreError::Busy(id.to_owned()));
        }
        let history = messages(&tx, id)?;
        if input.expected_tail.0.as_deref() != history.last().map(|row| row.id.as_str()) {
            return Err(StoreError::Conflict("core append tail changed".into()));
        }
        let keep = match input.after.0.as_deref() {
            Some(after) => history
                .iter()
                .position(|row| row.id == after)
                .map(|index| index + 1)
                .ok_or_else(|| StoreError::Conflict("core append boundary not found".into()))?,
            None => 0,
        };
        // The kept prefix and the new records must read as one carried history.
        let mut whole = export_records(&history[..keep])?;
        if whole.len()
            != history[..keep]
                .iter()
                .filter(|row| row.kind != "system")
                .count()
        {
            return Err(StoreError::Unavailable(
                "Core append boundary keeps a message that is not carried",
            ));
        }
        whole.extend(input.messages.iter().cloned());
        validate_core_fork_history_with_tools(&validate_carried(&whole, 0)?)?;
        if keep == history.len() && input.messages.is_empty() {
            tx.commit()?;
            return Ok((info, false));
        }
        let boundary_seq = if keep == 0 { 0 } else { history[keep - 1].seq };
        for message in &history[keep..] {
            for part in message.body["parts"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|part| part["type"] == "tool_call")
            {
                let call_id = part["id"]
                    .as_str()
                    .ok_or(StoreError::Unavailable("Invalid source tool call ID"))?;
                let attempt_id = format!("req:{}:{call_id}", message.id);
                tx.execute(
                    "DELETE FROM linden_tool_attempt WHERE session_id=?1 AND id=?2",
                    params![id, attempt_id],
                )?;
                tx.execute(
                    "DELETE FROM linden_request WHERE session_id=?1 AND id=?2",
                    params![id, attempt_id],
                )?;
            }
            tx.execute(
                "DELETE FROM linden_session_git_snapshot WHERE session_id=?1 AND message_id=?2",
                params![id, message.id],
            )?;
        }
        let removed = tx.execute(
            "DELETE FROM linden_message WHERE session_id=?1 AND seq>?2",
            params![id, boundary_seq],
        )?;
        if removed > 0 {
            crate::instruction_state::rewind_tx(&tx, id, boundary_seq + 1)?;
        }
        // Positions count carried records; a kept instruction notice is not one.
        let prior = history[..keep]
            .iter()
            .filter(|row| row.kind != "system")
            .cloned()
            .collect::<Vec<_>>();
        insert_records(&tx, id, &prior, &input.messages)?;
        tx.execute(
            "UPDATE linden_session SET updated_at_ms=?2 WHERE id=?1",
            params![id, now_ms],
        )?;
        journal_session(&tx, id)?;
        let updated = get_session(&tx, id)?.ok_or_else(|| StoreError::NotFound(id.to_owned()))?;
        tx.commit()?;
        Ok((updated, true))
    }
}
