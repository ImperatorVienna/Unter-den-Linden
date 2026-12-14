//! Durable identity for one guarded parent tool attempt and its child, for
//! core parent sessions.
//! The child, prompt, and notification key commit together: restart never
//! guesses that an unlinked child belongs to a particular parent tool call.

use crate::{
    session::get_session, validate_message_id, validate_session_id, CreateSession, Result,
    SessionStore, StoreError,
};
use rusqlite::{params, OptionalExtension, Row, TransactionBehavior};
use serde_json::Value;
use std::path::Path;

#[derive(Clone, Debug, PartialEq)]
pub struct SubagentJob {
    pub attempt_id: String,
    pub parent_id: String,
    pub child_id: String,
    pub input: Value,
    pub background: bool,
    pub prompt_id: String,
    pub notification_id: String,
    pub created_at_ms: i64,
}

#[derive(Clone, Debug)]
pub struct CreateSubagentJob {
    pub attempt_id: String,
    pub parent_id: String,
    pub child: CreateSession,
    pub agent: String,
    pub reuse_existing_child: bool,
    pub input: Value,
    pub background: bool,
    pub prompt_id: String,
    pub prompt: Value,
    pub notification_id: String,
    pub now_ms: i64,
}

fn from_row(row: &Row<'_>) -> rusqlite::Result<SubagentJob> {
    let raw: String = row.get(3)?;
    let input = serde_json::from_str(&raw).map_err(|_| rusqlite::Error::InvalidQuery)?;
    Ok(SubagentJob {
        attempt_id: row.get(0)?,
        parent_id: row.get(1)?,
        child_id: row.get(2)?,
        input,
        background: row.get::<_, i64>(4)? != 0,
        prompt_id: row.get(5)?,
        notification_id: row.get(6)?,
        created_at_ms: row.get(7)?,
    })
}

impl SessionStore {
    pub fn subagent_job(&self, attempt_id: &str) -> Result<Option<SubagentJob>> {
        self.conn
            .query_row(
                "SELECT attempt_id,parent_id,child_id,input_json,background,prompt_id,notification_id,created_at_ms
                 FROM linden_subagent_job WHERE attempt_id=?1",
                [attempt_id],
                from_row,
            )
            .optional()
            .map_err(Into::into)
    }

    pub fn subagent_jobs(&self) -> Result<Vec<SubagentJob>> {
        let mut stmt = self.conn.prepare(
            "SELECT attempt_id,parent_id,child_id,input_json,background,prompt_id,notification_id,created_at_ms
             FROM linden_subagent_job ORDER BY created_at_ms,attempt_id",
        )?;
        let rows = stmt.query_map([], from_row)?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    /// The parent attempt is already `started` before this transaction. An
    /// existing attempt returns its original job; a new job inserts the child,
    /// user prompt and notification key in one commit. No child-side effect
    /// happens before this commit.
    pub fn create_subagent_job(&mut self, input: CreateSubagentJob) -> Result<SubagentJob> {
        validate_session_id(&input.parent_id)?;
        validate_session_id(&input.child.id)?;
        validate_message_id(&input.prompt_id)?;
        validate_message_id(&input.notification_id)?;
        if !input.attempt_id.starts_with("req:")
            || input.child.parent_id.as_deref() != Some(&input.parent_id)
            || input.prompt_id == input.notification_id
            || !input.input.is_object()
            || input.now_ms < 0
        {
            return Err(StoreError::Invalid("invalid subagent job"));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(existing) = tx
            .query_row(
                "SELECT attempt_id,parent_id,child_id,input_json,background,prompt_id,notification_id,created_at_ms
                 FROM linden_subagent_job WHERE attempt_id=?1",
                [&input.attempt_id],
                from_row,
            )
            .optional()?
        {
            if existing.parent_id != input.parent_id
                || existing.input != input.input
                || existing.background != input.background
            {
                return Err(StoreError::Conflict(input.attempt_id));
            }
            return Ok(existing);
        }
        let started: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM linden_tool_attempt AS attempt
               JOIN linden_session AS parent ON parent.id=attempt.session_id
               WHERE attempt.id=?1 AND attempt.session_id=?2 AND attempt.state='started'
                 AND parent.claimed_at_ms IS NOT NULL)",
            params![input.attempt_id, input.parent_id],
            |row| row.get(0),
        )?;
        if !started {
            return Err(StoreError::Conflict(input.attempt_id));
        }
        let parent = get_session(&tx, &input.parent_id)?
            .ok_or_else(|| StoreError::NotFound(input.parent_id.clone()))?;
        if parent.mode.core().is_none() {
            return Err(StoreError::Invalid("subagent parent has no core mode"));
        }
        let child_id = &input.child.id;
        if input.reuse_existing_child {
            let child = get_session(&tx, child_id)?
                .ok_or_else(|| StoreError::NotFound(child_id.clone()))?;
            if child.parent_id.as_deref() != Some(&input.parent_id) || child.mode != parent.mode {
                return Err(StoreError::Conflict(child_id.clone()));
            }
            let busy: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM linden_session WHERE id=?1 AND claimed_at_ms IS NOT NULL)
                   OR EXISTS(SELECT 1 FROM linden_inbox WHERE session_id=?1)
                   OR EXISTS(SELECT 1 FROM linden_request WHERE session_id=?1 AND status='pending')
                   OR EXISTS(SELECT 1 FROM linden_run WHERE session_id=?1 AND status='accepted')",
                [child_id],
                |row| row.get(0),
            )?;
            if busy {
                return Err(StoreError::Busy(child_id.clone()));
            }
            // A child is used by at most one durable job. Reusing a child
            // already tied to another attempt would make outcome ownership
            // ambiguous after a crash.
            let linked: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM linden_subagent_job WHERE child_id=?1)",
                [child_id],
                |row| row.get(0),
            )?;
            if linked {
                return Err(StoreError::Conflict(child_id.clone()));
            }
            tx.execute(
                "UPDATE linden_session SET idle_outcome=NULL WHERE id=?1",
                [child_id],
            )?;
        } else {
            if get_session(&tx, child_id)?.is_some() {
                return Err(StoreError::Conflict(child_id.clone()));
            }
            let directory = input
                .child
                .directory
                .as_deref()
                .ok_or(StoreError::Invalid("subagent directory is required"))?;
            if !Path::new(directory).is_absolute() {
                return Err(StoreError::Invalid("subagent directory must be absolute"));
            }
            if directory != parent.directory {
                return Err(StoreError::Invalid("subagent location differs from parent"));
            }
            let permissions = input
                .child
                .permissions
                .as_ref()
                .map(serde_json::to_string)
                .transpose()?;
            let metadata = input
                .child
                .metadata
                .as_ref()
                .map(serde_json::to_string)
                .transpose()?;
            // A child inherits its parent's mode and model choice.
            tx.execute(
                "INSERT INTO linden_session
                 (id,parent_id,directory,title,permissions_json,metadata_json,created_at_ms,updated_at_ms,
                  mode,selected_model_id)
                 SELECT ?1,?2,?3,?4,?5,?6,?7,?7,mode,selected_model_id FROM linden_session WHERE id=?2",
                params![child_id,input.parent_id,directory,input.child.title,permissions,metadata,input.now_ms],
            )?;
            tx.execute(
                "UPDATE linden_session SET agent=?2 WHERE id=?1",
                params![child_id, input.agent],
            )?;
        }
        tx.execute(
            "INSERT INTO linden_subagent_job
             (attempt_id,parent_id,child_id,input_json,background,prompt_id,notification_id,created_at_ms)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
            params![input.attempt_id,input.parent_id,child_id,serde_json::to_string(&input.input)?,
                i64::from(input.background),input.prompt_id,input.notification_id,input.now_ms],
        )?;
        tx.execute(
            "INSERT INTO linden_inbox
             (id,session_id,kind,payload_json,delivery,enqueued_seq,created_at_ms)
             VALUES (?1,?2,'user',?3,'steer',
                (SELECT COALESCE(MAX(enqueued_seq),0)+1 FROM linden_inbox WHERE session_id=?2),?4)",
            params![
                input.prompt_id,
                child_id,
                serde_json::to_string(&input.prompt)?,
                input.now_ms
            ],
        )?;
        tx.commit()?;
        self.subagent_job(&input.attempt_id)?
            .ok_or(StoreError::Conflict(input.attempt_id))
    }
}
