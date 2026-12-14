use crate::{session, Result, SessionStore, StoreError};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::Serialize;
use serde_json::Value;

pub const MAX_INSTRUCTION_ENTRY_VALUE_BYTES: usize = 256 * 1024;

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct InstructionEntry {
    pub key: String,
    pub value: Value,
}

fn validate_key(key: &str) -> Result<()> {
    let mut bytes = key.bytes();
    if !bytes
        .next()
        .is_some_and(|first| first.is_ascii_lowercase() || first.is_ascii_digit())
        || !bytes.all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'.' | b'_' | b'-')
        })
    {
        return Err(StoreError::Invalid(
            "instruction entry key must match ^[a-z0-9][a-z0-9._-]*$",
        ));
    }
    Ok(())
}

fn ensure_core_session(conn: &Connection, session_id: &str) -> Result<()> {
    let info = session::get_session(conn, session_id)?
        .ok_or_else(|| StoreError::NotFound(session_id.to_owned()))?;
    if info.mode.core().is_none() {
        return Err(StoreError::Unavailable(
            "instruction entries require a classified core session",
        ));
    }
    Ok(())
}

impl SessionStore {
    /// Active API-managed instruction values in stable client-key order.
    pub fn list_instruction_entries(&self, session_id: &str) -> Result<Vec<InstructionEntry>> {
        ensure_core_session(&self.conn, session_id)?;
        let mut stmt = self.conn.prepare(
            "SELECT key,value_json FROM linden_instruction_entry
              WHERE session_id=?1 AND removed=0 ORDER BY key",
        )?;
        let rows = stmt.query_map([session_id], |row| {
            let raw: String = row.get(1)?;
            Ok(InstructionEntry {
                key: row.get(0)?,
                value: crate::parse_json(&raw)?,
            })
        })?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    /// Upsert a JSON value. Repeating an identical value leaves its row and
    /// timestamp unchanged. JSON null is an active value, not a tombstone.
    pub fn put_instruction_entry(
        &mut self,
        session_id: &str,
        key: &str,
        value: &Value,
        now_ms: i64,
    ) -> Result<bool> {
        validate_key(key)?;
        if now_ms < 0 {
            return Err(StoreError::Invalid("invalid instruction entry timestamp"));
        }
        let value_json = serde_json::to_string(value)?;
        if value_json.len() > MAX_INSTRUCTION_ENTRY_VALUE_BYTES {
            return Err(StoreError::InstructionEntryValueTooLarge {
                actual_bytes: value_json.len(),
                max_bytes: MAX_INSTRUCTION_ENTRY_VALUE_BYTES,
            });
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        ensure_core_session(&tx, session_id)?;
        // JSON objects are values, not serialized byte strings: a client may
        // reorder object properties without changing the instruction entry.
        let current: Option<(Option<String>, i64)> = tx
            .query_row(
                "SELECT value_json,removed FROM linden_instruction_entry
                  WHERE session_id=?1 AND key=?2",
                params![session_id, key],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        if let Some((Some(raw), 0)) = current {
            if serde_json::from_str::<Value>(&raw)? == *value {
                tx.commit()?;
                return Ok(false);
            }
        }
        let changed = tx.execute(
            "INSERT INTO linden_instruction_entry
               (session_id,key,value_json,removed,created_at_ms,updated_at_ms)
             VALUES (?1,?2,?3,0,?4,?4)
             ON CONFLICT(session_id,key) DO UPDATE SET
               value_json=excluded.value_json,
               removed=0,
               updated_at_ms=excluded.updated_at_ms
             WHERE linden_instruction_entry.removed=1
                OR linden_instruction_entry.value_json!=excluded.value_json",
            params![session_id, key, value_json, now_ms],
        )? != 0;
        tx.commit()?;
        Ok(changed)
    }

    /// Remove an active entry while keeping a tombstone for fork snapshots.
    /// Removing an absent or already removed entry is a durable no-op.
    pub fn remove_instruction_entry(
        &mut self,
        session_id: &str,
        key: &str,
        now_ms: i64,
    ) -> Result<bool> {
        validate_key(key)?;
        if now_ms < 0 {
            return Err(StoreError::Invalid("invalid instruction entry timestamp"));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        ensure_core_session(&tx, session_id)?;
        let changed = tx.execute(
            "UPDATE linden_instruction_entry
                SET value_json=NULL,removed=1,updated_at_ms=?3
              WHERE session_id=?1 AND key=?2 AND removed=0",
            params![session_id, key, now_ms],
        )? != 0;
        tx.commit()?;
        Ok(changed)
    }

    /// Current sources for one model step. Omitted keys let the instruction
    /// observer emit a removal notice from its previous persisted state.
    pub fn load_active_instruction_entry_sources(
        &self,
        session_id: &str,
    ) -> Result<Vec<(String, Value)>> {
        self.list_instruction_entries(session_id).map(|entries| {
            entries
                .into_iter()
                .map(|entry| (format!("api/{}", entry.key), entry.value))
                .collect()
        })
    }
}
