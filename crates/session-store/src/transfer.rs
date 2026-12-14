use crate::{
    parse_json, session::get_session, validate_message_id, MessageRecord, NewMessage, Result,
    SessionStore, StoreError,
};
use rusqlite::{params, Connection, OptionalExtension, Row, Transaction, TransactionBehavior};
use serde_json::Value;

fn message_from_row(row: &Row<'_>) -> rusqlite::Result<MessageRecord> {
    Ok(MessageRecord {
        id: row.get(0)?,
        session_id: row.get(1)?,
        kind: row.get(2)?,
        body: parse_json(&row.get::<_, String>(3)?)?,
        seq: row.get(4)?,
        created_at_ms: row.get(5)?,
    })
}

pub(crate) fn get_message(conn: &Connection, id: &str) -> Result<Option<MessageRecord>> {
    conn.query_row(
        "SELECT id,session_id,kind,body_json,seq,created_at_ms FROM linden_message WHERE id=?1",
        [id],
        message_from_row,
    )
    .optional()
    .map_err(Into::into)
}

pub(crate) fn messages(conn: &Connection, session_id: &str) -> Result<Vec<MessageRecord>> {
    let mut stmt = conn.prepare(
        "SELECT id,session_id,kind,body_json,seq,created_at_ms FROM linden_message WHERE session_id=?1 ORDER BY seq",
    )?;
    let rows = stmt.query_map([session_id], message_from_row)?;
    rows.collect::<std::result::Result<Vec<_>, _>>()
        .map_err(Into::into)
}

/// Whether a stored message has a durable terminal state.
pub fn is_settled(kind: &str, body: &Value) -> bool {
    match kind {
        "assistant" => body
            .pointer("/time/completed")
            .and_then(Value::as_i64)
            .is_some(),
        "shell" => matches!(
            body.get("status").and_then(Value::as_str),
            Some("completed" | "failed" | "killed")
        ),
        "compaction" => match body.get("status") {
            Some(status) => matches!(status.as_str(), Some("completed" | "failed")),
            None => {
                (body.get("checkpoint").is_some_and(Value::is_object)
                    || body.get("trim").is_some_and(Value::is_object))
                    && body
                        .pointer("/time/completed")
                        .and_then(Value::as_i64)
                        .is_some()
            }
        },
        _ => true,
    }
}

pub(crate) fn insert_message(tx: &Transaction<'_>, message: &NewMessage) -> Result<MessageRecord> {
    validate_message_id(&message.id)?;
    let already_pending: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM linden_inbox WHERE id=?1)",
        [&message.id],
        |row| row.get(0),
    )?;
    if already_pending || get_message(tx, &message.id)?.is_some() {
        return Err(StoreError::Conflict(message.id.clone()));
    }
    let seq: i64 = tx.query_row(
        "SELECT COALESCE(MAX(seq),0)+1 FROM linden_message WHERE session_id=?1",
        [&message.session_id],
        |row| row.get(0),
    )?;
    tx.execute(
        "INSERT INTO linden_message (id,session_id,kind,body_json,seq,created_at_ms) VALUES (?1,?2,?3,?4,?5,?6)",
        params![message.id,message.session_id,message.kind,serde_json::to_string(&message.body)?,seq,message.created_at_ms],
    )?;
    Ok(MessageRecord {
        id: message.id.clone(),
        session_id: message.session_id.clone(),
        kind: message.kind.clone(),
        body: message.body.clone(),
        seq,
        created_at_ms: message.created_at_ms,
    })
}

impl SessionStore {
    pub fn record_message(&mut self, message: NewMessage, now_ms: i64) -> Result<MessageRecord> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if get_session(&tx, &message.session_id)?.is_none() {
            return Err(StoreError::NotFound(message.session_id));
        }
        let recorded = insert_message(&tx, &message)?;
        tx.execute(
            "UPDATE linden_session SET updated_at_ms=?2 WHERE id=?1",
            params![message.session_id, now_ms],
        )?;
        tx.commit()?;
        Ok(recorded)
    }

    pub fn messages(&self, session_id: &str) -> Result<Vec<MessageRecord>> {
        if get_session(&self.conn, session_id)?.is_none() {
            return Err(StoreError::NotFound(session_id.to_owned()));
        }
        messages(&self.conn, session_id)
    }
}
