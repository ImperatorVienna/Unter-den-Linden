use crate::{
    parse_json,
    session::get_session,
    transfer::{get_message, insert_message},
    NewMessage, NewRequest, RequestKind, RequestRecord, RequestStatus, Result, SessionStore,
    StoreError, ToolAttemptRecord, ToolAttemptState,
};
use rusqlite::{params, Connection, OptionalExtension, Row, TransactionBehavior};
use serde_json::{json, Value};

fn request_from_row(row: &Row<'_>) -> rusqlite::Result<RequestRecord> {
    let kind: String = row.get(2)?;
    let status: String = row.get(4)?;
    let response: Option<String> = row.get(5)?;
    Ok(RequestRecord {
        id: row.get(0)?,
        session_id: row.get(1)?,
        kind: RequestKind::parse(&kind).ok_or(rusqlite::Error::InvalidQuery)?,
        payload: parse_json(&row.get::<_, String>(3)?)?,
        status: RequestStatus::from_str(&status).ok_or(rusqlite::Error::InvalidQuery)?,
        response: response.map(|value| parse_json(&value)).transpose()?,
        created_at_ms: row.get(6)?,
        resolved_at_ms: row.get(7)?,
    })
}

fn get_request(conn: &Connection, id: &str) -> Result<Option<RequestRecord>> {
    conn.query_row(
        "SELECT id,session_id,kind,payload_json,status,response_json,created_at_ms,resolved_at_ms FROM linden_request WHERE id=?1",
        [id],
        request_from_row,
    )
    .optional()
    .map_err(Into::into)
}

impl SessionStore {
    /// Read a pending or resolved request without exposing records from another session.
    /// The executor uses this after a restart to consume a previously recorded answer.
    pub fn request(&self, session_id: &str, id: &str) -> Result<Option<RequestRecord>> {
        if get_session(&self.conn, session_id)?.is_none() {
            return Err(StoreError::NotFound(session_id.to_owned()));
        }
        match get_request(&self.conn, id)? {
            Some(record) if record.session_id != session_id => {
                Err(StoreError::Conflict(id.to_owned()))
            }
            record => Ok(record),
        }
    }

    pub fn record_request(&mut self, input: NewRequest) -> Result<RequestRecord> {
        if input.id.trim().is_empty() {
            return Err(StoreError::Invalid("request ID is required"));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if get_session(&tx, &input.session_id)?.is_none() {
            return Err(StoreError::NotFound(input.session_id));
        }
        if let Some(existing) = get_request(&tx, &input.id)? {
            if existing.session_id == input.session_id && existing.kind == input.kind {
                return Ok(existing);
            }
            return Err(StoreError::Conflict(input.id));
        }
        tx.execute(
            "INSERT INTO linden_request (id,session_id,kind,payload_json,status,created_at_ms) VALUES (?1,?2,?3,?4,'pending',?5)",
            params![input.id,input.session_id,input.kind.as_str(),serde_json::to_string(&input.payload)?,input.now_ms],
        )?;
        let recorded = get_request(&tx, &input.id)?.ok_or(StoreError::Conflict(input.id))?;
        tx.commit()?;
        Ok(recorded)
    }

    /// Park a failed compaction behind a durable, user-visible question. The
    /// original control stays pending so a retry can resume it after a crash.
    /// A pending question is unique to its control; a later failed retry may
    /// create another request with a fresh ID. `failure` says why the summary
    /// failed (`{reason, ...}`) so a host can tell the user in their language.
    pub fn record_compaction_failure_request(
        &mut self,
        session_id: &str,
        control_id: &str,
        request_id: &str,
        backend: &Value,
        failure: &Value,
        now_ms: i64,
    ) -> Result<RequestRecord> {
        if !backend.is_object() || backend.to_string().len() > 1024 {
            return Err(StoreError::Invalid("invalid compaction backend identity"));
        }
        if !failure["reason"].is_string() || failure.to_string().len() > 1024 {
            return Err(StoreError::Invalid("invalid compaction failure"));
        }
        if !request_id.starts_with("req:compaction:") || request_id.len() > 256 {
            return Err(StoreError::Invalid("invalid compaction request ID"));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if get_session(&tx, session_id)?.is_none() {
            return Err(StoreError::NotFound(session_id.to_owned()));
        }
        let control_is_pending: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM linden_inbox WHERE id=?1 AND session_id=?2 AND kind='compaction')",
            params![control_id, session_id],
            |row| row.get(0),
        )?;
        if !control_is_pending {
            return Err(StoreError::Conflict(control_id.to_owned()));
        }
        let pending = {
            let mut stmt = tx.prepare(
                "SELECT id,session_id,kind,payload_json,status,response_json,created_at_ms,resolved_at_ms
                 FROM linden_request WHERE session_id=?1 AND status='pending' ORDER BY created_at_ms,id",
            )?;
            let rows = stmt.query_map([session_id], request_from_row)?;
            rows.collect::<std::result::Result<Vec<_>, _>>()?
        };
        if let Some(existing) = pending.into_iter().next() {
            if existing.kind == RequestKind::Question
                && existing.id.starts_with("req:compaction:")
                && existing.payload["owner"] == "compaction"
                && existing.payload["controlID"] == control_id
            {
                return Ok(existing);
            }
            return Err(StoreError::Busy(session_id.to_owned()));
        }
        if get_request(&tx, request_id)?.is_some() {
            return Err(StoreError::Conflict(request_id.to_owned()));
        }
        let payload = json!({
            "owner": "compaction",
            "controlID": control_id,
            "backend": backend,
            "failure": failure,
            "request": {"questions": [{
                "header": "Compaction",
                "question": "Compaction failed. Retry the summary or cancel this turn?",
                "options": [
                    {"label":"Retry","description":"Try the same compaction control again."},
                    {"label":"Cancel","description":"Stop this turn without changing the conversation."}
                ]
            }]}
        });
        tx.execute(
            "INSERT INTO linden_request (id,session_id,kind,payload_json,status,created_at_ms)
             VALUES (?1,?2,'question',?3,'pending',?4)",
            params![
                request_id,
                session_id,
                serde_json::to_string(&payload)?,
                now_ms
            ],
        )?;
        let request = get_request(&tx, request_id)?
            .ok_or_else(|| StoreError::Conflict(request_id.to_owned()))?;
        tx.commit()?;
        Ok(request)
    }

    /// The latest answered retry pins the selected backend across a resumed
    /// run. A selector failure before the first selection is represented by
    /// {"type":"unselected"}; it does not pin a backend.
    pub fn compaction_retry_backend(
        &self,
        session_id: &str,
        control_id: &str,
    ) -> Result<Option<Value>> {
        if get_session(&self.conn, session_id)?.is_none() {
            return Err(StoreError::NotFound(session_id.to_owned()));
        }
        let mut stmt = self.conn.prepare(
            "SELECT payload_json,response_json FROM linden_request
             WHERE session_id=?1 AND status='resolved' AND kind='question'
             ORDER BY rowid DESC",
        )?;
        let rows = stmt.query_map([session_id], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        for row in rows {
            let (payload, response) = row?;
            let payload: Value = serde_json::from_str(&payload)?;
            if payload["owner"] != "compaction" || payload["controlID"] != control_id {
                continue;
            }
            let response: Value = serde_json::from_str(&response)?;
            if response == json!({"answers":[["Retry"]]}) {
                let backend = payload
                    .get("backend")
                    .filter(|value| value.is_object())
                    .ok_or(StoreError::Invalid(
                        "compaction backend identity is missing",
                    ))?;
                return Ok(Some(backend.clone()));
            }
            return Ok(None);
        }
        Ok(None)
    }

    /// First answer wins. Retry leaves the compaction control and execution
    /// claim intact; cancel removes the control and releases the claim in the
    /// same SQLite transaction, so neither choice can be half-applied.
    pub fn resolve_compaction_failure_request(
        &mut self,
        session_id: &str,
        request_id: &str,
        response: Value,
        now_ms: i64,
    ) -> Result<(RequestRecord, bool)> {
        let answer = response
            .as_object()
            .filter(|object| object.len() == 1)
            .and_then(|object| object.get("answers"))
            .and_then(Value::as_array)
            .filter(|answers| answers.len() == 1)
            .and_then(|answers| answers[0].as_array())
            .filter(|answers| answers.len() == 1)
            .and_then(|answers| answers[0].as_str())
            .ok_or(StoreError::Invalid("invalid compaction answer"))?;
        let retry = match answer {
            "Retry" => true,
            "Cancel" => false,
            _ => return Err(StoreError::Invalid("invalid compaction answer")),
        };
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let request = get_request(&tx, request_id)?
            .ok_or_else(|| StoreError::NotFound(request_id.to_owned()))?;
        if request.session_id != session_id
            || request.kind != RequestKind::Question
            || request.status != RequestStatus::Pending
            || !request.id.starts_with("req:compaction:")
            || request.payload["owner"] != "compaction"
        {
            return Err(StoreError::Conflict(request_id.to_owned()));
        }
        let control_id = request.payload["controlID"]
            .as_str()
            .ok_or(StoreError::Invalid(
                "compaction control identity is missing",
            ))?;
        let control_is_pending: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM linden_inbox WHERE id=?1 AND session_id=?2 AND kind='compaction')",
            params![control_id, session_id],
            |row| row.get(0),
        )?;
        if !control_is_pending {
            return Err(StoreError::Conflict(control_id.to_owned()));
        }
        tx.execute(
            "UPDATE linden_request SET status='resolved',response_json=?3,resolved_at_ms=?4
             WHERE id=?1 AND session_id=?2 AND status='pending'",
            params![
                request_id,
                session_id,
                serde_json::to_string(&response)?,
                now_ms
            ],
        )?;
        if !retry {
            tx.execute(
                "DELETE FROM linden_inbox WHERE id=?1 AND session_id=?2 AND kind='compaction'",
                params![control_id, session_id],
            )?;
            tx.execute(
                "UPDATE linden_session SET claimed_at_ms=NULL,resume_attempts=0,updated_at_ms=?2
                 WHERE id=?1",
                params![session_id, now_ms],
            )?;
        }
        let resolved = get_request(&tx, request_id)?
            .ok_or_else(|| StoreError::NotFound(request_id.to_owned()))?;
        tx.commit()?;
        Ok((resolved, retry))
    }

    /// Dismiss a native question without starting another model step. The
    /// terminal tool result closes the unfinished call, so a later prompt
    /// cannot replay it. Resolution and completion are one transaction.
    pub fn dismiss_native_question(
        &mut self,
        session_id: &str,
        request_id: &str,
        message_id: &str,
        now_ms: i64,
    ) -> Result<RequestRecord> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if get_session(&tx, session_id)?.is_none() {
            return Err(StoreError::NotFound(session_id.to_owned()));
        }
        let request = get_request(&tx, request_id)?
            .ok_or_else(|| StoreError::NotFound(request_id.to_owned()))?;
        if request.session_id != session_id || request.kind != RequestKind::Question {
            return Err(StoreError::Conflict(request_id.to_owned()));
        }
        if request.status != RequestStatus::Pending {
            return Err(StoreError::Conflict(request_id.to_owned()));
        }
        let call = request
            .payload
            .get("tool_call")
            .ok_or(StoreError::Invalid("question call is missing"))?;
        let call_id = call
            .get("id")
            .and_then(serde_json::Value::as_str)
            .ok_or(StoreError::Invalid("question call ID is missing"))?;
        if call.get("name").and_then(serde_json::Value::as_str) != Some("question")
            || !request_id.starts_with("req:")
        {
            return Err(StoreError::Invalid("not a native question"));
        }
        // A manual-policy question is the second durable request for the same
        // call. Try the exact call ID first: model-provided IDs may end in :1.
        let suffix = format!(":{call_id}");
        let assistant_id = request_id
            .strip_prefix("req:")
            .and_then(|value| {
                value.strip_suffix(&suffix).or_else(|| {
                    value
                        .strip_suffix(":1")
                        .and_then(|round| round.strip_suffix(&suffix))
                })
            })
            .ok_or(StoreError::Invalid("question call identity is invalid"))?;
        let assistant = get_message(&tx, assistant_id)?
            .ok_or_else(|| StoreError::NotFound(assistant_id.to_owned()))?;
        let calls = assistant.body["parts"]
            .as_array()
            .ok_or(StoreError::Invalid("question assistant parts are missing"))?
            .iter()
            .filter(|part| part["type"] == "tool_call")
            .collect::<Vec<_>>();
        if calls.len() != 1 || calls[0]["id"] != call_id || calls[0]["name"] != "question" {
            return Err(StoreError::Unavailable(
                "Multi-tool question dismissal is not safely supported",
            ));
        }
        let terminal = serde_json::json!({"cancelled":true});
        tx.execute(
            "UPDATE linden_request SET status='resolved',response_json=?3,resolved_at_ms=?4 WHERE id=?1 AND session_id=?2 AND status='pending'",
            params![request_id,session_id,serde_json::to_string(&terminal)?,now_ms],
        )?;
        insert_message(
            &tx,
            &NewMessage {
                id: message_id.to_owned(),
                session_id: session_id.to_owned(),
                kind: "tool".into(),
                body: serde_json::json!({
                    "executor":{"version":1},
                    "tool_call_id":call_id,
                    "name":"question",
                    "result":{"error":"question cancelled"},
                    "is_error":true,
                    "time":{"completed":now_ms}
                }),
                created_at_ms: now_ms,
            },
        )?;
        // The normal runner keeps its durable claim while waiting for a
        // question. A no-message dismissal terminates that run without a
        // model continuation, so release the claim in this same transaction.
        // Otherwise the next prompt's permission refresh sees a false Busy.
        tx.execute(
            "UPDATE linden_session SET updated_at_ms=?2,claimed_at_ms=NULL,resume_attempts=0 WHERE id=?1",
            params![session_id, now_ms],
        )?;
        let resolved = get_request(&tx, request_id)?
            .ok_or_else(|| StoreError::NotFound(request_id.to_owned()))?;
        tx.commit()?;
        Ok(resolved)
    }

    /// Native executor requests keep an old session drain logically active
    /// while the new executor is parked for a user answer. Standalone forms
    /// and arbitrary host-created requests do not own such a drain.
    pub fn pending_native_request_sessions(&self) -> Result<Vec<String>> {
        let mut stmt = self.conn.prepare(
            "SELECT id,session_id,payload_json FROM linden_request WHERE status='pending' ORDER BY session_id,id",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?;
        let mut sessions = std::collections::BTreeSet::new();
        for row in rows {
            let (id, session_id, payload) = row?;
            let payload: Value = serde_json::from_str(&payload)?;
            if payload
                .get("tool_call")
                .and_then(Value::as_object)
                .and_then(|call| call.get("id"))
                .and_then(Value::as_str)
                .is_some()
                || (id.starts_with("req:compaction:") && payload["owner"] == "compaction")
            {
                sessions.insert(session_id);
            }
        }
        Ok(sessions.into_iter().collect())
    }

    /// Pending MCP input-required questions of every session, oldest first.
    /// The old host lists them beside the global MCP forms.
    pub fn pending_mcp_input_requests(&self) -> Result<Vec<RequestRecord>> {
        let mut stmt = self.conn.prepare(
            "SELECT id,session_id,kind,payload_json,status,response_json,created_at_ms,resolved_at_ms FROM linden_request WHERE status='pending' AND kind='question' AND json_extract(payload_json,'$.request.type')='mcp_input_required' ORDER BY created_at_ms,id",
        )?;
        let rows = stmt.query_map([], request_from_row)?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    pub fn pending_requests(&self, session_id: &str) -> Result<Vec<RequestRecord>> {
        if get_session(&self.conn, session_id)?.is_none() {
            return Err(StoreError::NotFound(session_id.to_owned()));
        }
        let mut stmt = self.conn.prepare(
            "SELECT id,session_id,kind,payload_json,status,response_json,created_at_ms,resolved_at_ms FROM linden_request WHERE session_id=?1 AND status='pending' ORDER BY created_at_ms,id",
        )?;
        let rows = stmt.query_map([session_id], request_from_row)?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    /// Save an exact allow rule for each resource and resolve this pending
    /// permission as a one-time approval in the same transaction. The tool
    /// continuation understands `once`, while future calls read the ordered
    /// session rules. A wildcard in a request must never become a broad grant.
    pub fn resolve_permission_always(
        &mut self,
        session_id: &str,
        id: &str,
        now_ms: i64,
        active: bool,
    ) -> Result<(RequestRecord, Value)> {
        if active {
            return Err(StoreError::Busy(session_id.to_owned()));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let session = get_session(&tx, session_id)?
            .ok_or_else(|| StoreError::NotFound(session_id.to_owned()))?;
        let request = get_request(&tx, id)?.ok_or_else(|| StoreError::NotFound(id.to_owned()))?;
        if request.session_id != session_id
            || request.kind != RequestKind::Permission
            || request.status != RequestStatus::Pending
        {
            return Err(StoreError::Conflict(id.to_owned()));
        }
        let mut permissions = match session.permissions {
            None => Vec::new(),
            Some(Value::Array(rules)) => rules,
            Some(_) => return Err(StoreError::Invalid("Session permissions are invalid")),
        };
        permissions.extend(remembered_rules(&request.payload)?);
        let permissions = Value::Array(permissions);
        tx.execute(
            "UPDATE linden_session SET permissions_json=?2,updated_at_ms=?3 WHERE id=?1",
            params![session_id, serde_json::to_string(&permissions)?, now_ms],
        )?;
        tx.execute(
            "UPDATE linden_request SET status='resolved',response_json=?3,resolved_at_ms=?4 WHERE id=?1 AND session_id=?2 AND kind='permission' AND status='pending'",
            params![id, session_id, serde_json::to_string(&json!({"decision":"once"}))?, now_ms],
        )?;
        let resolved = get_request(&tx, id)?.ok_or_else(|| StoreError::NotFound(id.to_owned()))?;
        tx.commit()?;
        Ok((resolved, permissions))
    }

    /// First resolution wins; retrying never overwrites the prior answer.
    pub fn resolve_request(
        &mut self,
        session_id: &str,
        id: &str,
        response: Value,
        now_ms: i64,
    ) -> Result<RequestRecord> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing = get_request(&tx, id)?.ok_or_else(|| StoreError::NotFound(id.to_owned()))?;
        if existing.session_id != session_id {
            return Err(StoreError::Conflict(id.to_owned()));
        }
        if existing.status == RequestStatus::Resolved {
            return Ok(existing);
        }
        tx.execute(
            "UPDATE linden_request SET status='resolved',response_json=?3,resolved_at_ms=?4 WHERE id=?1 AND session_id=?2 AND status='pending'",
            params![id,session_id,serde_json::to_string(&response)?,now_ms],
        )?;
        let resolved = get_request(&tx, id)?.ok_or_else(|| StoreError::NotFound(id.to_owned()))?;
        tx.commit()?;
        Ok(resolved)
    }
}

fn get_tool_attempt(conn: &Connection, id: &str) -> Result<Option<ToolAttemptRecord>> {
    conn.query_row(
        "SELECT id,session_id,state,pause_count,request_id FROM linden_tool_attempt WHERE id=?1",
        [id],
        |row| {
            let state: String = row.get(2)?;
            let state = match state.as_str() {
                "started" => ToolAttemptState::Started,
                "awaiting" => ToolAttemptState::Awaiting,
                _ => return Err(rusqlite::Error::InvalidQuery),
            };
            Ok(ToolAttemptRecord {
                id: row.get(0)?,
                session_id: row.get(1)?,
                state,
                pause_count: row.get(3)?,
                request_id: row.get(4)?,
            })
        },
    )
    .optional()
    .map_err(Into::into)
}

impl SessionStore {
    pub fn tool_attempt(&self, session_id: &str, id: &str) -> Result<Option<ToolAttemptRecord>> {
        if get_session(&self.conn, session_id)?.is_none() {
            return Err(StoreError::NotFound(session_id.to_owned()));
        }
        match get_tool_attempt(&self.conn, id)? {
            Some(record) if record.session_id != session_id => {
                Err(StoreError::Conflict(id.to_owned()))
            }
            record => Ok(record),
        }
    }

    /// Persist an invocation intent before calling a backend. A `started`
    /// attempt is never retried automatically after a crash or cancellation.
    pub fn begin_tool_attempt(
        &mut self,
        session_id: &str,
        id: &str,
        from_request_id: Option<&str>,
    ) -> Result<()> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if get_session(&tx, session_id)?.is_none() {
            return Err(StoreError::NotFound(session_id.to_owned()));
        }
        match get_tool_attempt(&tx, id)? {
            None if from_request_id.is_none() => {
                tx.execute(
                    "INSERT INTO linden_tool_attempt (id,session_id,state) VALUES (?1,?2,'started')",
                    params![id, session_id],
                )?;
            }
            Some(attempt)
                if attempt.session_id == session_id
                    && attempt.state == ToolAttemptState::Awaiting
                    && attempt.request_id.as_deref() == from_request_id =>
            {
                let request_id = from_request_id.ok_or(StoreError::Invalid("missing request"))?;
                let request = get_request(&tx, request_id)?
                    .ok_or_else(|| StoreError::NotFound(request_id.to_owned()))?;
                if request.session_id != session_id || request.status != RequestStatus::Resolved {
                    return Err(StoreError::Conflict(id.to_owned()));
                }
                tx.execute(
                    "UPDATE linden_tool_attempt SET state='started' WHERE id=?1 AND session_id=?2",
                    params![id, session_id],
                )?;
            }
            _ => return Err(StoreError::Conflict(id.to_owned())),
        }
        tx.commit()?;
        Ok(())
    }

    /// Atomically expose a new user request and mark the invocation paused.
    /// Repeated input rounds receive distinct immutable request IDs.
    pub fn record_tool_pause(
        &mut self,
        session_id: &str,
        id: &str,
        kind: RequestKind,
        payload: Value,
        now_ms: i64,
    ) -> Result<RequestRecord> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let attempt =
            get_tool_attempt(&tx, id)?.ok_or_else(|| StoreError::NotFound(id.to_owned()))?;
        if attempt.session_id != session_id || attempt.state != ToolAttemptState::Started {
            return Err(StoreError::Conflict(id.to_owned()));
        }
        let request_id = if attempt.pause_count == 0 {
            id.to_owned()
        } else {
            format!("{id}:{}", attempt.pause_count)
        };
        tx.execute(
            "INSERT INTO linden_request (id,session_id,kind,payload_json,status,created_at_ms) VALUES (?1,?2,?3,?4,'pending',?5)",
            params![request_id, session_id, kind.as_str(), serde_json::to_string(&payload)?, now_ms],
        )?;
        tx.execute(
            "UPDATE linden_tool_attempt SET state='awaiting',pause_count=pause_count+1,request_id=?3 WHERE id=?1 AND session_id=?2",
            params![id, session_id, request_id],
        )?;
        let request = get_request(&tx, &request_id)?
            .ok_or_else(|| StoreError::NotFound(request_id.clone()))?;
        tx.commit()?;
        Ok(request)
    }
}

/// The `allow` rules that remembering a permission request saves: its exact
/// action with each exact resource. Shell requests cannot be remembered.
pub fn remembered_rules(payload: &Value) -> Result<Vec<Value>> {
    let payload = payload.get("request").unwrap_or(payload);
    let exact = |value: &str, limit: usize| {
        !value.is_empty()
            && value.len() <= limit
            && !value.contains('*')
            && !value.contains('?')
            && !value.chars().any(char::is_control)
    };
    let action = payload
        .get("action")
        .and_then(Value::as_str)
        .filter(|value| exact(value, 256))
        .ok_or(StoreError::Invalid("Saved permission action must be exact"))?;
    // A shell card includes a command and live lease identities. Saving
    // its root as an action/resource rule would authorize different
    // commands later, so only an explicit one-time answer is valid.
    // A card that marks itself `onceOnly` (a script's code) likewise
    // approves only what it shows.
    if action == "shell" || payload.get("tool").and_then(Value::as_str) == Some("shell") {
        return Err(StoreError::Invalid("Shell permission cannot be saved"));
    }
    if payload.get("onceOnly").and_then(Value::as_bool) == Some(true) {
        return Err(StoreError::Invalid(
            "This permission can only be given once",
        ));
    }
    let resources = payload
        .get("resources")
        .and_then(Value::as_array)
        .filter(|items| !items.is_empty() && items.len() <= 32)
        .ok_or(StoreError::Invalid(
            "Saved permission resources must be exact",
        ))?;
    let mut permissions = Vec::new();
    for resource in resources {
        let resource =
            resource
                .as_str()
                .filter(|value| exact(value, 4096))
                .ok_or(StoreError::Invalid(
                    "Saved permission resources must be exact",
                ))?;
        let mut rule = json!({
            "action": action,
            "resource": resource,
            "effect": "allow",
        });
        if resource.starts_with("mcp:") {
            let registration_id = payload
                .get("registrationID")
                .and_then(Value::as_str)
                .filter(|value| exact(value, 256))
                .ok_or(StoreError::Invalid(
                    "Saved MCP permission requires a registration identity",
                ))?;
            rule["registrationID"] = json!(registration_id);
        }
        permissions.push(rule);
    }
    Ok(permissions)
}

#[cfg(test)]
mod tests {
    use super::remembered_rules;
    use serde_json::json;

    #[test]
    fn cards_that_show_exact_commands_or_code_cannot_be_remembered() {
        let read = json!({"action":"read","tool":"read","resources":["/work/notes.txt"]});
        assert!(remembered_rules(&read).is_ok());
        let shell = json!({"action":"shell","tool":"shell","resources":["shell:/work"]});
        assert!(remembered_rules(&shell).is_err());
        let script = json!({"request":{"action":"script","tool":"script",
            "resources":["local:script"],"scriptCode":"return 1;","onceOnly":true}});
        assert!(remembered_rules(&script).is_err());
    }
}
