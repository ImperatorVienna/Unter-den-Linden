//! Durable metadata for per-user-message Git snapshots. File bytes stay in
//! the repository object database, pinned by refs/linden/snapshots/*.
use crate::{
    parse_json, session::get_session, validate_message_id, Result, SessionStore, StoreError,
};
use rusqlite::{params, OptionalExtension};
use serde_json::Value;

#[derive(Clone, Debug)]
pub struct GitSnapshotRecord {
    pub message_id: String,
    pub directory: String,
    pub before: Value,
    pub after: Option<Value>,
}

fn from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<GitSnapshotRecord> {
    Ok(GitSnapshotRecord {
        message_id: row.get(0)?,
        directory: row.get(1)?,
        before: parse_json(&row.get::<_, String>(2)?)?,
        after: row
            .get::<_, Option<String>>(3)?
            .map(|text| parse_json(&text))
            .transpose()?,
    })
}

impl SessionStore {
    pub fn git_snapshot_before(
        &mut self,
        session_id: &str,
        message_id: &str,
        directory: &str,
        snapshot: &Value,
    ) -> Result<()> {
        validate_message_id(message_id)?;
        if get_session(&self.conn, session_id)?.is_none() {
            return Err(StoreError::NotFound(session_id.to_owned()));
        }
        self.conn.execute(
            "INSERT OR IGNORE INTO linden_session_git_snapshot(session_id,message_id,directory,before_json)
             VALUES (?1,?2,?3,?4)",
            params![session_id,message_id,directory,serde_json::to_string(snapshot)?],
        )?;
        Ok(())
    }

    pub fn git_snapshot(
        &self,
        session_id: &str,
        message_id: &str,
    ) -> Result<Option<GitSnapshotRecord>> {
        self.conn.query_row(
            "SELECT message_id,directory,before_json,after_json FROM linden_session_git_snapshot
             WHERE session_id=?1 AND message_id=?2",
            params![session_id,message_id],from_row,
        ).optional().map_err(Into::into)
    }

    pub fn pending_git_snapshot(&self, session_id: &str) -> Result<Option<GitSnapshotRecord>> {
        self.conn.query_row(
            "SELECT message_id,directory,before_json,after_json FROM linden_session_git_snapshot
             WHERE session_id=?1 AND after_json IS NULL ORDER BY rowid DESC LIMIT 1",
            [session_id],from_row,
        ).optional().map_err(Into::into)
    }

    pub fn latest_git_snapshot(&self, session_id: &str) -> Result<Option<GitSnapshotRecord>> {
        self.conn.query_row(
            "SELECT message_id,directory,before_json,after_json FROM linden_session_git_snapshot
             WHERE session_id=?1 ORDER BY rowid DESC LIMIT 1",
            [session_id],from_row,
        ).optional().map_err(Into::into)
    }

    pub fn git_snapshot_after(
        &mut self,
        session_id: &str,
        message_id: &str,
        snapshot: &Value,
    ) -> Result<()> {
        let changed = self.conn.execute(
            "UPDATE linden_session_git_snapshot SET after_json=?3
             WHERE session_id=?1 AND message_id=?2 AND after_json IS NULL",
            params![session_id, message_id, serde_json::to_string(snapshot)?],
        )?;
        if changed != 1 {
            return Err(StoreError::Unavailable("Pending Git snapshot unavailable"));
        }
        Ok(())
    }
}
