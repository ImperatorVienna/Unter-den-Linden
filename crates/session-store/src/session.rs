use crate::{
    optional_json, validate_session_id, CoreSessionMode, CoreSessionMoveResult,
    CoreSessionUpdateResult, CreateSession, Result, SessionInfo, SessionMode, SessionState,
    SessionStore, SessionWorkspace, StoreError, UpdateCoreSession,
};
use rusqlite::{params, Connection, OptionalExtension, Row, TransactionBehavior};
use std::collections::{HashMap, HashSet};
use std::path::Path;

pub(crate) fn session_from_row(row: &Row<'_>) -> rusqlite::Result<SessionInfo> {
    Ok(SessionInfo {
        id: row.get(0)?,
        mode: match row.get::<_, String>("session_mode")?.as_str() {
            "chat" => SessionMode::Chat,
            "work" => SessionMode::Work,
            "unclassified" => SessionMode::Unclassified,
            _ => return Err(rusqlite::Error::InvalidQuery),
        },
        parent_id: row.get(1)?,
        directory: row.get(2)?,
        title: row.get(3)?,
        permissions: optional_json(row.get(4)?)?,
        metadata: optional_json(row.get(5)?)?,
        created_at_ms: row.get(6)?,
        updated_at_ms: row.get(7)?,
        staged_revert: row.get::<_, i64>(8)? != 0,
    })
}

pub(crate) fn get_session(conn: &Connection, id: &str) -> Result<Option<SessionInfo>> {
    conn.query_row(
        "SELECT id,parent_id,directory,title,permissions_json,metadata_json,created_at_ms,updated_at_ms,staged_revert,COALESCE(mode,'unclassified') AS session_mode FROM linden_session WHERE id=?1",
        [id],
        session_from_row,
    )
    .optional()
    .map_err(Into::into)
}

fn core_subtree(conn: &Connection, id: &str) -> Result<Vec<String>> {
    let mut stmt = conn.prepare(
        "WITH RECURSIVE subtree(id) AS (
           SELECT id FROM linden_session WHERE id=?1
           UNION ALL
           SELECT child.id FROM linden_session child JOIN subtree ON child.parent_id=subtree.id
         ) SELECT id FROM subtree",
    )?;
    let rows = stmt.query_map([id], |row| row.get(0))?;
    rows.collect::<std::result::Result<Vec<_>, _>>()
        .map_err(Into::into)
}

pub(crate) fn core_session_busy(conn: &Connection, id: &str) -> Result<bool> {
    conn.query_row(
        "SELECT claimed_at_ms IS NOT NULL OR staged_revert != 0
          OR EXISTS(SELECT 1 FROM linden_run WHERE session_id=?1 AND status='accepted')
          OR EXISTS(SELECT 1 FROM linden_inbox WHERE session_id=?1)
          OR EXISTS(SELECT 1 FROM linden_request WHERE session_id=?1 AND status='pending')
          OR EXISTS(SELECT 1 FROM linden_session_git_snapshot WHERE session_id=?1 AND after_json IS NULL)
         FROM linden_session WHERE id=?1",
        [id],
        |row| row.get(0),
    )
    .map_err(Into::into)
}

/// Whether a session is running, about to run, or still taking its Git
/// snapshot: work that deleting the session would cut off.
pub(crate) fn core_session_running(conn: &Connection, id: &str) -> Result<bool> {
    conn.query_row(
        "SELECT claimed_at_ms IS NOT NULL
          OR EXISTS(SELECT 1 FROM linden_run WHERE session_id=?1 AND status='accepted')
          OR EXISTS(SELECT 1 FROM linden_session_git_snapshot WHERE session_id=?1 AND after_json IS NULL)
         FROM linden_session WHERE id=?1",
        [id],
        |row| row.get(0),
    )
    .map_err(Into::into)
}

/// Tool attempts remain in SQLite after their results are recorded. Only
/// executor v1 call/result groups can prove that every durable invocation has
/// completed; a missing, duplicated, or unrelated row leaves a move or fork unsafe.
pub(crate) fn core_tool_history_settled(conn: &Connection, session_id: &str) -> Result<bool> {
    let mut stmt = conn.prepare("SELECT id FROM linden_tool_attempt WHERE session_id=?1")?;
    let attempts = stmt
        .query_map([session_id], |row| row.get::<_, String>(0))?
        .collect::<std::result::Result<HashSet<_>, _>>()?;
    let mut seen_attempt_ids = HashSet::new();
    let mut completed = HashSet::new();
    let mut pending = HashMap::<String, (String, i64, String)>::new();
    for message in crate::transfer::messages(conn, session_id)? {
        if !crate::transfer::is_settled(&message.kind, &message.body) {
            return Ok(false);
        }
        match message.kind.as_str() {
            "assistant" => {
                if !pending.is_empty() {
                    return Ok(false);
                }
                if message
                    .body
                    .pointer("/executor/version")
                    .and_then(serde_json::Value::as_u64)
                    != Some(1)
                {
                    continue;
                }
                let Some(parts) = message.body["parts"].as_array() else {
                    return Ok(false);
                };
                for part in parts.iter().filter(|part| part["type"] == "tool_call") {
                    let (Some(call_id), Some(name), Some(completed_at_ms)) = (
                        part["id"].as_str(),
                        part["name"].as_str(),
                        message.body["time"]["completed"].as_i64(),
                    ) else {
                        return Ok(false);
                    };
                    let attempt_id = format!("req:{}:{call_id}", message.id);
                    if !matches!(
                        message.body["finish_reason"].as_str(),
                        Some("stop" | "length" | "tool_calls" | "tool-calls")
                    ) || call_id.is_empty()
                        || call_id.len() > 256
                        || name.is_empty()
                        || part.get("input").is_none()
                        || completed_at_ms < message.created_at_ms
                        || !seen_attempt_ids.insert(attempt_id.clone())
                        || pending.contains_key(call_id)
                    {
                        return Ok(false);
                    }
                    pending.insert(
                        call_id.to_owned(),
                        (name.to_owned(), completed_at_ms, attempt_id),
                    );
                }
            }
            "tool" => {
                let (Some(call_id), Some(name), Some(completed_at_ms)) = (
                    message.body["tool_call_id"].as_str(),
                    message.body["name"].as_str(),
                    message.body["time"]["completed"].as_i64(),
                ) else {
                    return Ok(false);
                };
                if message
                    .body
                    .pointer("/executor/version")
                    .and_then(serde_json::Value::as_u64)
                    != Some(1)
                    || message.body.get("result").is_none()
                    || !message.body["is_error"].is_boolean()
                    || !pending
                        .get(call_id)
                        .is_some_and(|(expected_name, started, _)| {
                            name == expected_name
                                && message.created_at_ms >= *started
                                && completed_at_ms >= message.created_at_ms
                        })
                {
                    return Ok(false);
                }
                let Some((_, _, attempt_id)) = pending.remove(call_id) else {
                    return Ok(false);
                };
                if attempts.contains(&attempt_id) {
                    completed.insert(attempt_id);
                }
            }
            _ if !pending.is_empty() => return Ok(false),
            _ => {}
        }
    }
    Ok(pending.is_empty() && attempts == completed)
}

impl SessionStore {
    pub fn get_session(&self, id: &str) -> Result<Option<SessionInfo>> {
        get_session(&self.conn, id)
    }

    /// Duplicate creation returns the existing row without changing its fields.
    pub fn create_session(&mut self, input: CreateSession) -> Result<SessionInfo> {
        self.create_session_inner(input, None, false)
    }

    /// Create a core session. A root comes with its workspace settings and
    /// the permission rules derived from them; its mode follows its folders
    /// (work with folders, chat without), and its directory is the current
    /// folder or, without folders, its chat location. A child takes no
    /// settings and follows its root.
    pub fn create_core_session(
        &mut self,
        input: CreateSession,
        settings: Option<(&SessionWorkspace, &serde_json::Value)>,
    ) -> Result<SessionInfo> {
        self.create_session_inner(input, settings, true)
    }

    fn create_session_inner(
        &mut self,
        input: CreateSession,
        settings: Option<(&SessionWorkspace, &serde_json::Value)>,
        core_api: bool,
    ) -> Result<SessionInfo> {
        validate_session_id(&input.id)?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(existing) = get_session(&tx, &input.id)? {
            if core_api && existing.mode.core().is_none() {
                return Err(StoreError::Conflict(input.id));
            }
            tx.commit()?;
            return Ok(existing);
        }
        let parent = input
            .parent_id
            .as_ref()
            .map(|id| get_session(&tx, id))
            .transpose()?
            .flatten();
        if input.parent_id.is_some() && parent.is_none() {
            return Err(StoreError::NotFound(input.parent_id.unwrap_or_default()));
        }
        let mode = if core_api {
            match (&parent, settings) {
                (Some(_), Some(_)) => {
                    return Err(StoreError::Invalid(
                        "a child session follows its root's settings",
                    ))
                }
                (Some(parent), None) => Some(
                    parent
                        .mode
                        .core()
                        .ok_or(StoreError::Invalid("parent session has no core mode"))?,
                ),
                (None, None) => {
                    return Err(StoreError::Invalid(
                        "a root core session needs its workspace settings",
                    ))
                }
                (None, Some((workspace, _))) if workspace.folders.is_empty() => {
                    Some(CoreSessionMode::Chat)
                }
                (None, Some((workspace, _))) => {
                    if !input
                        .directory
                        .as_ref()
                        .is_some_and(|directory| workspace.folders.contains(directory))
                    {
                        return Err(StoreError::Invalid(
                            "a working session's directory is one of its folders",
                        ));
                    }
                    Some(CoreSessionMode::Work)
                }
            }
        } else {
            None
        };
        if let Some(parent) = &parent {
            let archived: bool = tx.query_row(
                "SELECT core_archived_at_ms IS NOT NULL FROM linden_session WHERE id=?1",
                [&parent.id],
                |row| row.get(0),
            )?;
            if archived {
                return Err(StoreError::Busy(parent.id.clone()));
            }
        }
        let directory = input
            .directory
            .or_else(|| parent.as_ref().map(|value| value.directory.clone()))
            .ok_or(StoreError::Invalid(
                "directory is required for a root session",
            ))?;
        if !Path::new(&directory).is_absolute() {
            return Err(StoreError::Invalid("directory must be an absolute path"));
        }
        let permissions = input
            .permissions
            .or_else(|| parent.as_ref().and_then(|value| value.permissions.clone()));
        let metadata = input
            .metadata
            .or_else(|| parent.as_ref().and_then(|value| value.metadata.clone()));
        let permissions_json = permissions
            .as_ref()
            .map(serde_json::to_string)
            .transpose()?;
        let metadata_json = metadata.as_ref().map(serde_json::to_string).transpose()?;
        let inherited_model_id: Option<String> = input
            .parent_id
            .as_ref()
            .map(|id| {
                tx.query_row(
                    "SELECT selected_model_id FROM linden_session WHERE id=?1",
                    [id],
                    |row| row.get(0),
                )
            })
            .transpose()?
            .flatten();
        let agent = if core_api && parent.is_none() {
            Some("chat")
        } else {
            None
        };
        tx.execute(
            "INSERT INTO linden_session (id,parent_id,directory,title,permissions_json,metadata_json,created_at_ms,updated_at_ms,selected_model_id,mode,agent) VALUES (?1,?2,?3,?4,?5,?6,?7,?7,?8,?9,?10)",
            params![input.id, input.parent_id, directory, input.title, permissions_json, metadata_json, input.now_ms, inherited_model_id, mode.map(CoreSessionMode::as_db), agent],
        )?;
        if let Some((workspace, rules)) = settings {
            crate::workspace::write_workspace(&tx, &input.id, workspace, rules, input.now_ms)?;
        }
        let session = get_session(&tx, &input.id)?.ok_or(StoreError::NotFound(input.id))?;
        tx.commit()?;
        Ok(session)
    }

    /// Read the durable model choice of a core-only session. A missing choice
    /// uses the trusted default at its first run admission.
    pub fn core_model_id(&self, id: &str) -> Result<Option<String>> {
        let model_id: Option<Option<String>> = self
            .conn
            .query_row(
                "SELECT selected_model_id FROM linden_session WHERE id=?1",
                [id],
                |row| row.get(0),
            )
            .optional()?;
        let model_id = model_id.ok_or_else(|| StoreError::NotFound(id.to_owned()))?;
        Ok(model_id)
    }

    /// Persist a catalog model for a core-only session only while it is idle.
    /// The caller also holds the in-process active-run gate and validates the
    /// model against the host-owned catalog.
    pub fn switch_core_model_when_idle(
        &mut self,
        id: &str,
        model_id: &str,
        now_ms: i64,
    ) -> Result<Option<String>> {
        if model_id.is_empty() {
            return Err(StoreError::Invalid("model ID must not be empty"));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current: Option<Option<String>> = tx
            .query_row(
                "SELECT selected_model_id FROM linden_session WHERE id=?1",
                [id],
                |row| row.get(0),
            )
            .optional()?;
        let current = current.ok_or_else(|| StoreError::NotFound(id.to_owned()))?;
        let busy: bool = tx.query_row(
            "SELECT claimed_at_ms IS NOT NULL
                 OR EXISTS(SELECT 1 FROM linden_run WHERE session_id=?1 AND status='accepted')
                 OR EXISTS(SELECT 1 FROM linden_inbox WHERE session_id=?1)
                 OR EXISTS(SELECT 1 FROM linden_request WHERE session_id=?1 AND status='pending')
             FROM linden_session WHERE id=?1",
            [id],
            |row| row.get(0),
        )?;
        if busy {
            return Err(StoreError::Busy(id.to_owned()));
        }
        if current.as_deref() != Some(model_id) {
            tx.execute(
                "UPDATE linden_session SET selected_model_id=?2,updated_at_ms=?3 WHERE id=?1",
                params![id, model_id, now_ms],
            )?;
        }
        tx.commit()?;
        Ok(current)
    }

    /// Read the archive timestamp for a session.
    pub fn session_archive_at_ms(&self, id: &str) -> Result<Option<i64>> {
        self.conn
            .query_row(
                "SELECT core_archived_at_ms FROM linden_session WHERE id=?1",
                [id],
                |row| row.get(0),
            )
            .optional()?
            .ok_or_else(|| StoreError::NotFound(id.to_owned()))
    }

    /// Edit only core-owned presentation fields. The process-local active
    /// gate is held by the HTTP caller; BEGIN IMMEDIATE catches durable work
    /// started by another connection. No path or permissions are accepted.
    pub fn update_core_session(
        &mut self,
        id: &str,
        input: UpdateCoreSession,
        is_active: impl Fn(&str) -> bool,
    ) -> Result<CoreSessionUpdateResult> {
        if input.now_ms < 0
            || input
                .metadata
                .as_ref()
                .is_some_and(|value| !value.is_object())
        {
            return Err(StoreError::Invalid("invalid core session update"));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let before = get_session(&tx, id)?.ok_or_else(|| StoreError::NotFound(id.to_owned()))?;
        let current_archive: Option<i64> = tx.query_row(
            "SELECT core_archived_at_ms FROM linden_session WHERE id=?1",
            [id],
            |row| row.get(0),
        )?;
        let subtree = core_subtree(&tx, id)?;
        if input
            .archived
            .is_some_and(|archived| archived != current_archive.is_some())
            && subtree.len() > 1
        {
            return Err(StoreError::Busy(id.to_owned()));
        }
        for member in &subtree {
            if is_active(member) || core_session_busy(&tx, member)? {
                return Err(StoreError::Busy(member.clone()));
            }
        }
        let title_changed = input
            .title
            .as_ref()
            .is_some_and(|title| before.title.as_ref() != Some(title));
        let metadata_changed = input
            .metadata
            .as_ref()
            .is_some_and(|metadata| before.metadata.as_ref() != Some(metadata));
        let archive_changed = input
            .archived
            .is_some_and(|archived| archived != current_archive.is_some());
        if title_changed || metadata_changed || archive_changed {
            let title = input.title.or(before.title);
            let metadata = input.metadata.or(before.metadata);
            let metadata_json = metadata.as_ref().map(serde_json::to_string).transpose()?;
            let archive = match input.archived {
                Some(true) if archive_changed => Some(input.now_ms),
                Some(false) if archive_changed => None,
                _ => current_archive,
            };
            tx.execute(
                "UPDATE linden_session SET title=?2,metadata_json=?3,
                   core_archived_at_ms=?4,updated_at_ms=?5 WHERE id=?1",
                params![id, title, metadata_json, archive, input.now_ms],
            )?;
        }
        let info = get_session(&tx, id)?.ok_or_else(|| StoreError::NotFound(id.to_owned()))?;
        let archive: Option<i64> = tx.query_row(
            "SELECT core_archived_at_ms FROM linden_session WHERE id=?1",
            [id],
            |row| row.get(0),
        )?;
        tx.commit()?;
        Ok(CoreSessionUpdateResult {
            info,
            archived_at_ms: archive,
            title_changed,
            metadata_changed,
            archive_changed,
        })
    }

    /// Remove exactly one settled core-only session. A parent with children
    /// must be handled explicitly, never silently cascaded through this API.
    /// All dependent SQLite records are removed by foreign-key cascades in
    /// this transaction; a durable deletion invalidation remains in the log.
    /// Deletes a core conversation with its subagents, deepest first, and
    /// returns their IDs. Waiting input, questions and a staged revert go with
    /// it; a session that is running or about to run keeps the tree in place.
    pub fn delete_core_session(
        &mut self,
        id: &str,
        is_active: impl Fn(&str) -> bool,
    ) -> Result<Vec<String>> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        get_session(&tx, id)?.ok_or_else(|| StoreError::NotFound(id.to_owned()))?;
        let subtree = {
            let mut stmt = tx.prepare(
                "WITH RECURSIVE subtree(id,depth) AS (
                   SELECT id,0 FROM linden_session WHERE id=?1
                   UNION ALL
                   SELECT child.id,subtree.depth+1
                   FROM linden_session child JOIN subtree ON child.parent_id=subtree.id
                 )
                 SELECT id FROM subtree ORDER BY depth DESC,id DESC",
            )?;
            let rows = stmt.query_map([id], |row| row.get::<_, String>(0))?;
            rows.collect::<std::result::Result<Vec<_>, _>>()?
        };
        for session_id in &subtree {
            if is_active(session_id) || core_session_running(&tx, session_id)? {
                return Err(StoreError::Busy(session_id.clone()));
            }
        }
        for session_id in &subtree {
            tx.execute("DELETE FROM linden_session WHERE id=?1", [session_id])?;
        }
        tx.commit()?;
        Ok(subtree)
    }

    pub fn session_state(&self, id: &str) -> Result<SessionState> {
        self.conn
            .query_row(
                "SELECT agent,idle_outcome,idle_at_ms,viewed_at_ms FROM linden_session WHERE id=?1",
                [id],
                |row| {
                    Ok(SessionState {
                        agent: row.get(0)?,
                        idle_outcome: row.get(1)?,
                        idle_at_ms: row.get(2)?,
                        viewed_at_ms: row.get(3)?,
                    })
                },
            )
            .optional()?
            .ok_or_else(|| StoreError::NotFound(id.to_owned()))
    }

    /// Records that someone viewed the session now. Viewing is allowed at
    /// any time, also while a reply runs, and does not count as an update.
    pub fn mark_session_viewed(&mut self, id: &str, now_ms: i64) -> Result<SessionState> {
        let changed = self.conn.execute(
            "UPDATE linden_session SET viewed_at_ms=?2 WHERE id=?1",
            params![id, now_ms],
        )?;
        if changed == 0 {
            return Err(StoreError::NotFound(id.to_owned()));
        }
        self.session_state(id)
    }

    /// Move a settled core conversation: the root and every subagent that
    /// shares its location. Only the workspace settings call this, when the
    /// current folder changes. The whole tree must be idle; the caller
    /// validates the destination and holds the active run gate. A directory
    /// string is never a filesystem authorization.
    pub fn move_core_conversation_when_idle(
        &mut self,
        id: &str,
        directory: &str,
        now_ms: i64,
        is_active: impl Fn(&str) -> bool,
    ) -> Result<CoreSessionMoveResult> {
        if now_ms < 0 || !Path::new(directory).is_absolute() {
            return Err(StoreError::Invalid("invalid core move destination"));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let before = get_session(&tx, id)?.ok_or_else(|| StoreError::NotFound(id.to_owned()))?;
        if before.mode.core().is_none() {
            return Err(StoreError::Unavailable("Core session mode is unclassified"));
        }
        if before.parent_id.is_some() {
            return Err(StoreError::Invalid(
                "a subagent follows its conversation's folders",
            ));
        }
        let tree = {
            let mut statement = tx.prepare(
                "WITH RECURSIVE subtree(id,depth) AS (
                   SELECT ?1,0 UNION ALL
                   SELECT child.id,depth+1 FROM linden_session child
                     JOIN subtree ON child.parent_id=subtree.id WHERE depth<64
                 ) SELECT id FROM subtree ORDER BY depth,id",
            )?;
            let rows = statement.query_map([id], |row| row.get::<_, String>(0))?;
            rows.collect::<std::result::Result<Vec<_>, _>>()?
        };
        for session in &tree {
            if is_active(session) || core_session_busy(&tx, session)? {
                return Err(StoreError::Busy(session.clone()));
            }
            if !core_tool_history_settled(&tx, session)? {
                return Err(StoreError::Unavailable(
                    "Core move cannot verify settled tool attempts",
                ));
            }
        }
        let changed = before.directory != directory;
        if changed {
            for session in &tree {
                let moved = tx.execute(
                    "UPDATE linden_session SET directory=?2,updated_at_ms=?3
                     WHERE id=?1 AND directory=?4",
                    params![session, directory, now_ms, before.directory],
                )?;
                if moved > 0 {
                    tx.execute(
                        "INSERT INTO linden_event_journal(kind,session_id,record_id)
                         VALUES ('session',?1,?1)",
                        [session],
                    )?;
                }
            }
            tx.execute(
                "DELETE FROM linden_event_journal WHERE sequence <=
                 (SELECT COALESCE(MAX(sequence),0)-4096 FROM linden_event_journal)",
                [],
            )?;
        }
        let info = get_session(&tx, id)?.ok_or_else(|| StoreError::NotFound(id.to_owned()))?;
        tx.commit()?;
        Ok(CoreSessionMoveResult { info, changed })
    }

    /// Change the agent of any session while no executor owns it. The
    /// caller must first validate the chosen agent against its executable
    /// startup catalog and hold the process-local active-run gate.
    pub fn switch_agent(&mut self, id: &str, agent: &str, now_ms: i64) -> Result<Option<String>> {
        if agent.trim().is_empty() {
            return Err(StoreError::Invalid("agent must not be empty"));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (claimed, previous): (Option<i64>, Option<String>) = tx
            .query_row(
                "SELECT claimed_at_ms,agent FROM linden_session WHERE id=?1",
                [id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?
            .ok_or_else(|| StoreError::NotFound(id.to_owned()))?;
        if claimed.is_some() {
            return Err(StoreError::Busy(id.to_owned()));
        }
        if previous.as_deref() != Some(agent) {
            tx.execute(
                "UPDATE linden_session SET agent=?2,updated_at_ms=?3 WHERE id=?1",
                params![id, agent, now_ms],
            )?;
            // A mode change starts a fresh instruction epoch. Otherwise the
            // append-only tool set would keep the previous agent's tools in
            // model requests, including Engineering-only MCP definitions.
            tx.execute(
                "DELETE FROM linden_session_instruction_state WHERE session_id=?1",
                [id],
            )?;
        }
        tx.commit()?;
        Ok(previous)
    }

    /// Replace the agent `from` with `to`, and nothing else. A session whose
    /// agent no longer exists falls back this way at the start of its next
    /// run; the caller holds the run's own claim, before the first step. Like
    /// a mode switch it starts a fresh instruction epoch. Returns whether the
    /// agent changed.
    pub fn replace_agent(&mut self, id: &str, from: &str, to: &str, now_ms: i64) -> Result<bool> {
        if to.trim().is_empty() {
            return Err(StoreError::Invalid("agent must not be empty"));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let changed = tx.execute(
            "UPDATE linden_session SET agent=?3,updated_at_ms=?4 WHERE id=?1 AND agent=?2",
            params![id, from, to, now_ms],
        )? > 0;
        if changed {
            tx.execute(
                "DELETE FROM linden_session_instruction_state WHERE session_id=?1",
                [id],
            )?;
        }
        tx.commit()?;
        Ok(changed)
    }

    pub fn list_sessions(&self) -> Result<Vec<SessionInfo>> {
        let mut stmt = self.conn.prepare(
            "SELECT id,parent_id,directory,title,permissions_json,metadata_json,created_at_ms,updated_at_ms,staged_revert,COALESCE(mode,'unclassified') AS session_mode FROM linden_session ORDER BY updated_at_ms DESC,id DESC",
        )?;
        let rows = stmt.query_map([], session_from_row)?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    pub fn stage_revert(&mut self, session_id: &str, staged: bool) -> Result<()> {
        let changed = self.conn.execute(
            "UPDATE linden_session SET staged_revert=?2 WHERE id=?1 AND claimed_at_ms IS NULL",
            params![session_id, i64::from(staged)],
        )?;
        if changed == 0 {
            if get_session(&self.conn, session_id)?.is_none() {
                return Err(StoreError::NotFound(session_id.to_owned()));
            }
            return Err(StoreError::Busy(session_id.to_owned()));
        }
        Ok(())
    }
}
