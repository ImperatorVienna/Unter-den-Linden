//! Bounded state invalidations for opt-in SSE replay. The payload of a run,
//! request, inbox, or model entry is never copied into this journal.

use crate::{Result, SessionStore, StoreError};
use rusqlite::{params, TransactionBehavior};

/// At most this many committed invalidations remain available for replay.
pub const JOURNAL_CAPACITY: i64 = 4096;
const MAX_BATCH: usize = 256;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StateJournalEvent {
    pub cursor: String,
    pub kind: String,
    pub session_id: String,
    pub record_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StateJournalBatch {
    /// Cursor of the last returned event, or the database head if no events
    /// were returned. A resync response always points at the current head.
    pub cursor: String,
    pub events: Vec<StateJournalEvent>,
    pub resync_required: bool,
}

impl SessionStore {
    /// Read one consistent snapshot. `None` establishes a fresh cursor at the
    /// head; a caller must query authoritative state before trusting it.
    /// Foreign, malformed, future, or evicted cursors require resync instead
    /// of silently skipping any committed state changes.
    pub fn journal_since(
        &mut self,
        after: Option<&str>,
        limit: usize,
    ) -> Result<StateJournalBatch> {
        if limit == 0 {
            return Err(StoreError::Invalid("journal limit must be positive"));
        }
        let limit = i64::try_from(limit.min(MAX_BATCH)).expect("bounded journal batch");
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Deferred)?;
        let database_id: String = tx.query_row(
            "SELECT database_id FROM linden_event_journal_meta WHERE id=1",
            [],
            |row| row.get(0),
        )?;
        let (first, head): (Option<i64>, Option<i64>) = tx.query_row(
            "SELECT MIN(sequence), MAX(sequence) FROM linden_event_journal",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        let head = head.unwrap_or(0);
        let parsed = after.and_then(|value| {
            let (origin, sequence) = value.split_once(':')?;
            if origin != database_id {
                return None;
            }
            let sequence = sequence.parse::<i64>().ok()?;
            (sequence >= 0).then_some(sequence)
        });
        let resync_required = after.is_some()
            && !parsed.is_some_and(|sequence| {
                sequence <= head && first.is_none_or(|first| sequence >= first - 1)
            });
        let mut events = Vec::new();
        if let Some(after_sequence) = parsed.filter(|_| !resync_required) {
            let mut stmt = tx.prepare(
                "SELECT sequence,kind,session_id,record_id FROM linden_event_journal
                 WHERE sequence>?1 ORDER BY sequence LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![after_sequence, limit], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })?;
            for row in rows {
                let (sequence, kind, session_id, record_id) = row?;
                events.push(StateJournalEvent {
                    cursor: format!("{database_id}:{sequence}"),
                    kind,
                    session_id,
                    record_id,
                });
            }
        }
        let cursor = events
            .last()
            .map(|event| event.cursor.clone())
            .unwrap_or_else(|| format!("{database_id}:{head}"));
        tx.commit()?;
        Ok(StateJournalBatch {
            cursor,
            events,
            resync_required,
        })
    }
}
