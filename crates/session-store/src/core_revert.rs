//! Bounded core-session rewind of settled history and optional work files.
//! The HTTP caller holds the process-local active-run gate; each mutation
//! repeats durable checks in an immediate SQLite transaction.

use crate::{
    fork::{core_fork_requests_settled, validate_core_fork_history_with_tools},
    is_settled,
    session::{core_tool_history_settled, get_session},
    transfer::messages,
    validate_message_id, Result, SessionInfo, SessionMode, SessionStore, StoreError,
};
use rusqlite::{params, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::Value;

/// A file rewind is durable before the worktree is touched. On restart the
/// host can compare the live tree with `clear` and `target` and finish or
/// cancel a partially applied multi-file restore.
#[derive(Clone, Debug, PartialEq)]
pub struct CoreFileRevertState {
    pub message_id: String,
    pub files: Vec<String>,
    pub clear: Value,
    pub target: Value,
}

type FileStageRow = (String, Option<String>, Option<String>, Option<String>);

fn core_quiet(tx: &Transaction<'_>, session_id: &str) -> Result<SessionInfo> {
    let session =
        get_session(tx, session_id)?.ok_or_else(|| StoreError::NotFound(session_id.to_owned()))?;
    if !matches!(session.mode, SessionMode::Chat | SessionMode::Work) {
        return Err(StoreError::Unavailable(
            "Session has no classified core chat or work mode",
        ));
    }
    let busy: bool = tx.query_row(
        "SELECT claimed_at_ms IS NOT NULL
             OR core_archived_at_ms IS NOT NULL
             OR EXISTS(SELECT 1 FROM linden_run
                        WHERE session_id=?1 AND status='accepted')
             OR EXISTS(SELECT 1 FROM linden_inbox WHERE session_id=?1)
             OR EXISTS(SELECT 1 FROM linden_request
                        WHERE session_id=?1 AND status='pending')
             OR EXISTS(SELECT 1 FROM linden_form
                        WHERE session_id=?1
                          AND json_extract(state_json,'$.status')='pending')
             OR EXISTS(SELECT 1 FROM linden_session_git_snapshot
                        WHERE session_id=?1 AND after_json IS NULL)
         FROM linden_session WHERE id=?1",
        [session_id],
        |row| row.get(0),
    )?;
    if busy {
        return Err(StoreError::Busy(session_id.to_owned()));
    }
    Ok(session)
}

/// What a rewind cannot leave behind: subagents and their jobs, forms, an
/// imported source. Requests and tool attempts of the kept history stay valid
/// (the discarded part is plain text, see `boundary_seq`), and a fork only
/// records where it was taken, so neither blocks a rewind.
fn dependent_state(tx: &Transaction<'_>, session: &SessionInfo) -> Result<()> {
    let dependent: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM linden_session WHERE parent_id=?1)
             OR EXISTS(SELECT 1 FROM linden_form WHERE session_id=?1)
             OR EXISTS(SELECT 1 FROM linden_subagent_job
                       WHERE parent_id=?1 OR child_id=?1)",
        [&session.id],
        |row| row.get(0),
    )?;
    if session.parent_id.is_some() || dependent {
        return Err(StoreError::Unavailable(
            "Core rewind has dependent child or form state",
        ));
    }
    Ok(())
}

fn suffix_snapshots_unchanged(
    tx: &Transaction<'_>,
    session_id: &str,
    boundary_seq: i64,
) -> Result<()> {
    let mut stmt = tx.prepare(
        "SELECT snapshot.before_json,snapshot.after_json,message.seq
         FROM linden_session_git_snapshot AS snapshot
         LEFT JOIN linden_message AS message
           ON message.id=snapshot.message_id AND message.session_id=snapshot.session_id
         WHERE snapshot.session_id=?1",
    )?;
    let snapshots = stmt.query_map([session_id], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, Option<String>>(1)?,
            row.get::<_, Option<i64>>(2)?,
        ))
    })?;
    for snapshot in snapshots {
        let (before, after, seq) = snapshot?;
        let Some(seq) = seq else {
            return Err(StoreError::Unavailable(
                "Core rewind has an orphaned file snapshot",
            ));
        };
        let Some(after) = after else {
            return Err(StoreError::Busy(session_id.to_owned()));
        };
        if seq >= boundary_seq {
            let before: Value = serde_json::from_str(&before)?;
            let after: Value = serde_json::from_str(&after)?;
            if before != after {
                return Err(StoreError::Unavailable(
                    "Core rewind cannot restore changed files",
                ));
            }
        }
    }
    Ok(())
}

fn stage_row(tx: &Transaction<'_>, session: &SessionInfo) -> Result<Option<String>> {
    let row: Option<(String, bool)> = tx
        .query_row(
            "SELECT message_id,
                    files_json IS NOT NULL OR clear_json IS NOT NULL OR target_json IS NOT NULL
             FROM linden_session_revert WHERE session_id=?1",
            [&session.id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    if row.is_some() != session.staged_revert {
        return Err(StoreError::Unavailable(
            "Core rewind marker is inconsistent",
        ));
    }
    match row {
        Some((boundary, false)) => Ok(Some(boundary)),
        Some(_) => Err(StoreError::Unavailable(
            "Core rewind cannot use a staged file restore",
        )),
        None => Ok(None),
    }
}

fn boundary_seq(tx: &Transaction<'_>, session_id: &str, boundary: &str) -> Result<i64> {
    let history = messages(tx, session_id)?;
    let index = history
        .iter()
        .position(|message| message.id == boundary)
        .ok_or(StoreError::Invalid(
            "Core rewind boundary message not found",
        ))?;
    for message in &history[..index] {
        if !is_settled(&message.kind, &message.body) {
            return Err(StoreError::Unsettled(message.id.clone()));
        }
        if !matches!(
            message.kind.as_str(),
            "user" | "synthetic" | "assistant" | "tool"
        ) && !crate::instruction_state::is_native_instruction_notice(message)
        {
            return Err(StoreError::Unavailable(
                "Core rewind retained history has an unsupported message kind",
            ));
        }
    }
    // A discarded suffix must be a complete, settled core history. Earlier tool
    // groups may remain, but none may straddle the boundary or be incomplete.
    let suffix = history[index..]
        .iter()
        .filter(|message| !crate::instruction_state::is_native_instruction_notice(message))
        .cloned()
        .collect::<Vec<_>>();
    validate_core_fork_history_with_tools(&suffix)?;
    if !core_tool_history_settled(tx, session_id)? {
        return Err(StoreError::Unavailable(
            "Core rewind retained history has unsettled tool state",
        ));
    }
    Ok(history[index].seq)
}

fn invalidate(tx: &Transaction<'_>, session_id: &str) -> Result<()> {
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

impl SessionStore {
    /// Read the durable core rewind boundary without changing history.
    pub fn core_revert_boundary(&self, session_id: &str) -> Result<Option<String>> {
        let session = get_session(&self.conn, session_id)?
            .ok_or_else(|| StoreError::NotFound(session_id.to_owned()))?;
        if !matches!(session.mode, SessionMode::Chat | SessionMode::Work) {
            return Err(StoreError::Unavailable(
                "Session has no classified core chat or work mode",
            ));
        }
        self.conn
            .query_row(
                "SELECT message_id FROM linden_session_revert WHERE session_id=?1",
                [session_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(Into::into)
    }

    /// Stage an inclusive boundary for a later text-history truncation.
    pub fn stage_core_revert(
        &mut self,
        session_id: &str,
        message_id: &str,
        now_ms: i64,
    ) -> Result<()> {
        validate_message_id(message_id)?;
        if now_ms < 0 {
            return Err(StoreError::Invalid("invalid core rewind timestamp"));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let session = core_quiet(&tx, session_id)?;
        stage_row(&tx, &session)?;
        dependent_state(&tx, &session)?;
        let seq = boundary_seq(&tx, session_id, message_id)?;
        suffix_snapshots_unchanged(&tx, session_id, seq)?;
        tx.execute(
            "INSERT INTO linden_session_revert(session_id,message_id,staged_at_ms)
             VALUES (?1,?2,?3)
             ON CONFLICT(session_id) DO UPDATE SET
               message_id=excluded.message_id,staged_at_ms=excluded.staged_at_ms",
            params![session_id, message_id, now_ms],
        )?;
        tx.execute(
            "UPDATE linden_session SET staged_revert=1,updated_at_ms=?2 WHERE id=?1",
            params![session_id, now_ms],
        )?;
        invalidate(&tx, session_id)?;
        tx.commit()?;
        Ok(())
    }

    /// Cancel a stage. With no stage, leave timestamp and journal unchanged.
    pub fn clear_core_revert(&mut self, session_id: &str, now_ms: i64) -> Result<bool> {
        if now_ms < 0 {
            return Err(StoreError::Invalid("invalid core rewind timestamp"));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let session = core_quiet(&tx, session_id)?;
        if stage_row(&tx, &session)?.is_none() {
            tx.commit()?;
            return Ok(false);
        }
        tx.execute(
            "DELETE FROM linden_session_revert WHERE session_id=?1",
            [session_id],
        )?;
        tx.execute(
            "UPDATE linden_session SET staged_revert=0,updated_at_ms=?2 WHERE id=?1",
            params![session_id, now_ms],
        )?;
        invalidate(&tx, session_id)?;
        tx.commit()?;
        Ok(true)
    }

    /// Delete the staged boundary and suffix in one transaction. Core rewind
    /// never restores files; changed suffix snapshots or dependent state reject it.
    pub fn commit_core_revert(&mut self, session_id: &str, now_ms: i64) -> Result<Option<String>> {
        if now_ms < 0 {
            return Err(StoreError::Invalid("invalid core rewind timestamp"));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let session = core_quiet(&tx, session_id)?;
        let Some(boundary) = stage_row(&tx, &session)? else {
            tx.commit()?;
            return Ok(None);
        };
        dependent_state(&tx, &session)?;
        let seq = boundary_seq(&tx, session_id, &boundary)?;
        suffix_snapshots_unchanged(&tx, session_id, seq)?;
        // Remove unchanged snapshot metadata before message rows. Both deletes
        // and the stage/journal updates commit atomically.
        tx.execute(
            "DELETE FROM linden_session_git_snapshot WHERE session_id=?1 AND message_id IN
             (SELECT id FROM linden_message WHERE session_id=?1 AND seq>=?2)",
            params![session_id, seq],
        )?;
        tx.execute(
            "DELETE FROM linden_message WHERE session_id=?1 AND seq>=?2",
            params![session_id, seq],
        )?;
        crate::instruction_state::rewind_tx(&tx, session_id, seq)?;
        tx.execute(
            "DELETE FROM linden_session_revert WHERE session_id=?1",
            [session_id],
        )?;
        tx.execute(
            "UPDATE linden_session SET staged_revert=0,updated_at_ms=?2 WHERE id=?1",
            params![session_id, now_ms],
        )?;
        invalidate(&tx, session_id)?;
        tx.commit()?;
        Ok(Some(boundary))
    }
}

fn file_dependent_state(tx: &Transaction<'_>, session: &SessionInfo) -> Result<()> {
    let dependent: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM linden_session WHERE parent_id=?1)
             OR EXISTS(SELECT 1 FROM linden_form WHERE session_id=?1)
             OR EXISTS(SELECT 1 FROM linden_subagent_job
                       WHERE parent_id=?1 OR child_id=?1)",
        [&session.id],
        |row| row.get(0),
    )?;
    if session.parent_id.is_some() || dependent {
        return Err(StoreError::Unavailable(
            "Core file rewind has dependent child or form state",
        ));
    }
    Ok(())
}

struct FileHistory {
    boundary_seq: i64,
    attempt_ids: Vec<String>,
    request_ids: Vec<String>,
}

fn request_belongs_to_attempt(request_id: &str, attempt_id: &str) -> bool {
    request_id == attempt_id
        || request_id
            .strip_prefix(attempt_id)
            .and_then(|suffix| suffix.strip_prefix(':'))
            .is_some_and(|round| !round.is_empty() && round.bytes().all(|ch| ch.is_ascii_digit()))
}

/// Return the inclusive user-message boundary and runtime records owned by
/// its suffix. A completed tool call owns its resolved approval rounds; those
/// records must be removed with the call, while retained calls keep theirs.
fn file_history(tx: &Transaction<'_>, session_id: &str, boundary: &str) -> Result<FileHistory> {
    let history = messages(tx, session_id)?;
    let index = history
        .iter()
        .position(|message| message.id == boundary)
        .ok_or(StoreError::Invalid(
            "Core file rewind boundary message not found",
        ))?;
    if history[index].kind != "user" {
        return Err(StoreError::Invalid(
            "Core file rewind boundary must be a user message",
        ));
    }
    validate_core_fork_history_with_tools(&history)?;
    if !core_tool_history_settled(tx, session_id)?
        || !core_fork_requests_settled(tx, session_id, &history)?
    {
        return Err(StoreError::Unavailable(
            "Core file rewind has unsettled tool or approval state",
        ));
    }
    let mut attempt_ids = Vec::new();
    for message in &history[index..] {
        if message.kind == "user" {
            let complete: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM linden_session_git_snapshot
                        WHERE session_id=?1 AND message_id=?2 AND after_json IS NOT NULL)",
                params![session_id, message.id],
                |row| row.get(0),
            )?;
            if !complete {
                return Err(StoreError::Unavailable(
                    "Core file rewind has a user turn without a complete snapshot",
                ));
            }
        }
        if message.kind == "assistant" {
            if let Some(parts) = message.body["parts"].as_array() {
                for part in parts.iter().filter(|part| part["type"] == "tool_call") {
                    let call = part["id"].as_str().ok_or(StoreError::Unavailable(
                        "Core file rewind tool call ID invalid",
                    ))?;
                    attempt_ids.push(format!("req:{}:{call}", message.id));
                }
            }
        }
    }
    let mut stmt = tx.prepare(
        "SELECT message.seq,message.kind,snapshot.after_json
         FROM linden_session_git_snapshot AS snapshot
         LEFT JOIN linden_message AS message
           ON message.id=snapshot.message_id AND message.session_id=snapshot.session_id
         WHERE snapshot.session_id=?1",
    )?;
    let snapshots = stmt.query_map([session_id], |row| {
        Ok((
            row.get::<_, Option<i64>>(0)?,
            row.get::<_, Option<String>>(1)?,
            row.get::<_, Option<String>>(2)?,
        ))
    })?;
    for snapshot in snapshots {
        let (seq, kind, after) = snapshot?;
        if seq.is_none() || kind.as_deref() != Some("user") {
            return Err(StoreError::Unavailable(
                "Core file rewind has an orphaned snapshot",
            ));
        }
        if after.is_none() {
            return Err(StoreError::Busy(session_id.to_owned()));
        }
    }
    let mut request_ids = Vec::new();
    let mut stmt = tx.prepare("SELECT id FROM linden_request WHERE session_id=?1")?;
    let requests = stmt.query_map([session_id], |row| row.get::<_, String>(0))?;
    for request in requests {
        let request = request?;
        // The shared validator has already tied every request to exactly one
        // complete call and checked its payload, chronology and resolution.
        if attempt_ids
            .iter()
            .any(|attempt| request_belongs_to_attempt(&request, attempt))
        {
            request_ids.push(request);
        }
    }
    Ok(FileHistory {
        boundary_seq: history[index].seq,
        attempt_ids,
        request_ids,
    })
}

fn file_stage_row(
    tx: &Transaction<'_>,
    session: &SessionInfo,
) -> Result<Option<CoreFileRevertState>> {
    let row: Option<FileStageRow> = tx
        .query_row(
            "SELECT message_id,files_json,clear_json,target_json
             FROM linden_session_revert WHERE session_id=?1",
            [&session.id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()?;
    if row.is_some() != session.staged_revert {
        return Err(StoreError::Unavailable(
            "Core file rewind marker is inconsistent",
        ));
    }
    match row {
        Some((message_id, Some(files), Some(clear), Some(target))) => {
            Ok(Some(CoreFileRevertState {
                message_id,
                files: serde_json::from_str(&files)?,
                clear: serde_json::from_str(&clear)?,
                target: serde_json::from_str(&target)?,
            }))
        }
        Some((_, None, None, None)) => Ok(None),
        Some(_) => Err(StoreError::Unavailable(
            "Core file rewind marker is incomplete",
        )),
        None => Ok(None),
    }
}

fn verify_file_snapshots(
    tx: &Transaction<'_>,
    session_id: &str,
    state: &CoreFileRevertState,
) -> Result<()> {
    let boundary: Option<(String, Option<String>)> = tx
        .query_row(
            "SELECT before_json,after_json FROM linden_session_git_snapshot
             WHERE session_id=?1 AND message_id=?2",
            params![session_id, state.message_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((before, Some(_))) = boundary else {
        return Err(StoreError::Unavailable(
            "Core file rewind boundary snapshot disappeared",
        ));
    };
    if serde_json::from_str::<Value>(&before)? != state.target {
        return Err(StoreError::Unavailable(
            "Core file rewind target snapshot changed",
        ));
    }
    let latest: Option<Option<String>> = tx
        .query_row(
            "SELECT snapshot.after_json FROM linden_session_git_snapshot AS snapshot
             JOIN linden_message AS message
               ON message.id=snapshot.message_id AND message.session_id=snapshot.session_id
             WHERE snapshot.session_id=?1 ORDER BY message.seq DESC LIMIT 1",
            [session_id],
            |row| row.get(0),
        )
        .optional()?;
    let Some(Some(latest)) = latest else {
        return Err(StoreError::Unavailable(
            "Core file rewind latest snapshot disappeared",
        ));
    };
    if serde_json::from_str::<Value>(&latest)? != state.clear {
        return Err(StoreError::Unavailable(
            "Core file rewind source snapshot changed",
        ));
    }
    Ok(())
}

impl SessionStore {
    pub fn core_file_revert_state(&self, session_id: &str) -> Result<Option<CoreFileRevertState>> {
        let session = get_session(&self.conn, session_id)?
            .ok_or_else(|| StoreError::NotFound(session_id.to_owned()))?;
        if session.mode != SessionMode::Work {
            return Ok(None);
        }
        let row: Option<FileStageRow> = self
            .conn
            .query_row(
                "SELECT message_id,files_json,clear_json,target_json
                 FROM linden_session_revert WHERE session_id=?1",
                [session_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()?;
        if row.is_some() != session.staged_revert {
            return Err(StoreError::Unavailable(
                "Core file rewind marker is inconsistent",
            ));
        }
        match row {
            Some((message_id, Some(files), Some(clear), Some(target))) => {
                Ok(Some(CoreFileRevertState {
                    message_id,
                    files: serde_json::from_str(&files)?,
                    clear: serde_json::from_str(&clear)?,
                    target: serde_json::from_str(&target)?,
                }))
            }
            Some((_, None, None, None)) | None => Ok(None),
            Some(_) => Err(StoreError::Unavailable(
                "Core file rewind marker is incomplete",
            )),
        }
    }

    pub fn stage_core_file_revert(
        &mut self,
        session_id: &str,
        state: &CoreFileRevertState,
        now_ms: i64,
    ) -> Result<()> {
        validate_message_id(&state.message_id)?;
        if now_ms < 0 || state.files.len() > 20_000 {
            return Err(StoreError::Invalid("invalid core file rewind stage"));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let session = core_quiet(&tx, session_id)?;
        if session.mode != SessionMode::Work {
            return Err(StoreError::Unavailable(
                "Core file rewind requires a work session",
            ));
        }
        if session.staged_revert {
            return Err(StoreError::Busy(session_id.to_owned()));
        }
        file_dependent_state(&tx, &session)?;
        file_history(&tx, session_id, &state.message_id)?;
        verify_file_snapshots(&tx, session_id, state)?;
        tx.execute(
            "INSERT INTO linden_session_revert
             (session_id,message_id,staged_at_ms,files_json,clear_json,target_json)
             VALUES (?1,?2,?3,?4,?5,?6)",
            params![
                session_id,
                state.message_id,
                now_ms,
                serde_json::to_string(&state.files)?,
                serde_json::to_string(&state.clear)?,
                serde_json::to_string(&state.target)?
            ],
        )?;
        tx.execute(
            "UPDATE linden_session SET staged_revert=1,updated_at_ms=?2 WHERE id=?1",
            params![session_id, now_ms],
        )?;
        invalidate(&tx, session_id)?;
        tx.commit()?;
        Ok(())
    }

    pub fn clear_core_file_revert(&mut self, session_id: &str, now_ms: i64) -> Result<bool> {
        if now_ms < 0 {
            return Err(StoreError::Invalid("invalid core file rewind timestamp"));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let session = core_quiet(&tx, session_id)?;
        if file_stage_row(&tx, &session)?.is_none() {
            tx.commit()?;
            return Ok(false);
        }
        tx.execute(
            "DELETE FROM linden_session_revert WHERE session_id=?1",
            [session_id],
        )?;
        tx.execute(
            "UPDATE linden_session SET staged_revert=0,updated_at_ms=?2 WHERE id=?1",
            params![session_id, now_ms],
        )?;
        invalidate(&tx, session_id)?;
        tx.commit()?;
        Ok(true)
    }

    pub fn commit_core_file_revert(
        &mut self,
        session_id: &str,
        now_ms: i64,
    ) -> Result<Option<String>> {
        if now_ms < 0 {
            return Err(StoreError::Invalid("invalid core file rewind timestamp"));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let session = core_quiet(&tx, session_id)?;
        let Some(staged) = file_stage_row(&tx, &session)? else {
            tx.commit()?;
            return Ok(None);
        };
        file_dependent_state(&tx, &session)?;
        let history = file_history(&tx, session_id, &staged.message_id)?;
        verify_file_snapshots(&tx, session_id, &staged)?;
        for attempt in history.attempt_ids {
            tx.execute(
                "DELETE FROM linden_tool_attempt WHERE session_id=?1 AND id=?2",
                params![session_id, attempt],
            )?;
        }
        for request in history.request_ids {
            tx.execute(
                "DELETE FROM linden_request WHERE session_id=?1 AND id=?2",
                params![session_id, request],
            )?;
        }
        tx.execute(
            "DELETE FROM linden_session_git_snapshot WHERE session_id=?1 AND message_id IN
             (SELECT id FROM linden_message WHERE session_id=?1 AND seq>=?2)",
            params![session_id, history.boundary_seq],
        )?;
        tx.execute(
            "DELETE FROM linden_message WHERE session_id=?1 AND seq>=?2",
            params![session_id, history.boundary_seq],
        )?;
        crate::instruction_state::rewind_tx(&tx, session_id, history.boundary_seq)?;
        tx.execute(
            "DELETE FROM linden_session_revert WHERE session_id=?1",
            [session_id],
        )?;
        tx.execute(
            "UPDATE linden_session SET staged_revert=0,updated_at_ms=?2 WHERE id=?1",
            params![session_id, now_ms],
        )?;
        invalidate(&tx, session_id)?;
        tx.commit()?;
        Ok(Some(staged.message_id))
    }
}
