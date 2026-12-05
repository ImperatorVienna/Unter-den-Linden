//! Durable host forms created independently from a model tool.
//! Native `question` requests remain owned by `linden_request`; this table
//! cannot make a model turn await an unrelated host form.

use crate::{parse_json, session::get_session, Result, SessionStore, StoreError};
use rusqlite::{params, OptionalExtension, Row, TransactionBehavior};
use serde_json::Value;

#[derive(Clone, Debug, PartialEq)]
pub struct FormRecord {
    pub form: Value,
    pub state: Value,
    pub created_at_ms: i64,
}

fn from_row(row: &Row<'_>) -> rusqlite::Result<FormRecord> {
    let form: String = row.get(0)?;
    let state: String = row.get(1)?;
    Ok(FormRecord {
        form: parse_json(&form)?,
        state: parse_json(&state)?,
        created_at_ms: row.get(2)?,
    })
}

impl SessionStore {
    pub fn create_form(
        &mut self,
        session_id: &str,
        form: Value,
        now_ms: i64,
    ) -> Result<FormRecord> {
        let id = form
            .get("id")
            .and_then(Value::as_str)
            .ok_or(StoreError::Invalid("form ID is required"))?;
        if !id.starts_with("frm_") || id.len() <= 4 {
            return Err(StoreError::Invalid("form ID must start with frm_"));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if get_session(&tx, session_id)?.is_none() {
            return Err(StoreError::NotFound(session_id.to_owned()));
        }
        let existing: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM linden_form WHERE id=?1)",
            [id],
            |row| row.get(0),
        )?;
        if existing {
            return Err(StoreError::Conflict(id.to_owned()));
        }
        let pending = serde_json::json!({"status":"pending"});
        tx.execute(
            "INSERT INTO linden_form (id,session_id,form_json,state_json,created_at_ms) VALUES (?1,?2,?3,?4,?5)",
            params![id, session_id, serde_json::to_string(&form)?, serde_json::to_string(&pending)?, now_ms],
        )?;
        tx.commit()?;
        Ok(FormRecord {
            form,
            state: pending,
            created_at_ms: now_ms,
        })
    }

    pub fn form(&self, session_id: &str, id: &str) -> Result<Option<FormRecord>> {
        if get_session(&self.conn, session_id)?.is_none() {
            return Err(StoreError::NotFound(session_id.to_owned()));
        }
        self.conn
            .query_row(
                "SELECT form_json,state_json,created_at_ms FROM linden_form WHERE id=?1 AND session_id=?2",
                params![id, session_id],
                from_row,
            )
            .optional()
            .map_err(Into::into)
    }

    pub fn pending_forms(&self, session_id: &str) -> Result<Vec<FormRecord>> {
        if get_session(&self.conn, session_id)?.is_none() {
            return Err(StoreError::NotFound(session_id.to_owned()));
        }
        let mut query = self.conn.prepare(
            "SELECT form_json,state_json,created_at_ms FROM linden_form WHERE session_id=?1 AND json_extract(state_json,'$.status')='pending' ORDER BY created_at_ms,id"
        )?;
        let rows = query.query_map([session_id], from_row)?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    /// First settlement wins. This transaction also isolates forms with the
    /// same ID from requests in another session.
    pub fn settle_form(
        &mut self,
        session_id: &str,
        id: &str,
        state: Value,
        now_ms: i64,
    ) -> Result<FormRecord> {
        if !matches!(
            state.get("status").and_then(Value::as_str),
            Some("answered" | "cancelled")
        ) {
            return Err(StoreError::Invalid("invalid terminal form state"));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if get_session(&tx, session_id)?.is_none() {
            return Err(StoreError::NotFound(session_id.to_owned()));
        }
        let form = tx
            .query_row(
                "SELECT form_json,state_json,created_at_ms FROM linden_form WHERE id=?1 AND session_id=?2",
                params![id, session_id],
                from_row,
            )
            .optional()?
            .ok_or_else(|| StoreError::NotFound(id.to_owned()))?;
        if form.state.get("status").and_then(Value::as_str) != Some("pending") {
            return Err(StoreError::Conflict(id.to_owned()));
        }
        tx.execute(
            "UPDATE linden_form SET state_json=?3,resolved_at_ms=?4 WHERE id=?1 AND session_id=?2",
            params![id, session_id, serde_json::to_string(&state)?, now_ms],
        )?;
        tx.commit()?;
        Ok(FormRecord {
            form: form.form,
            state,
            created_at_ms: form.created_at_ms,
        })
    }
}
