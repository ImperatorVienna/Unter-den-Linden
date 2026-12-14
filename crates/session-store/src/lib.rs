//! Durable, single-process session state for the Linden Rust core.
//!
//! The API leaves model execution, filesystem authorization and
//! network transport to their own components.

mod claim;
mod core_revert;
pub use core_revert::CoreFileRevertState;
mod core_records;
pub use core_records::{
    readable_record, CoreRecord, CoreRecordAppend, CoreRecordBoundary, CoreRecordTranscript,
    CORE_RECORDS_VERSION,
};
mod exclusive_owner;
pub use exclusive_owner::{ExclusiveDatabaseLock, ExclusiveDatabaseOwner};
mod compaction;
pub use compaction::{CompleteCompaction, CompleteTrim};
mod fork;
mod git_snapshot;
mod inbox;
mod instruction_entry;
pub use instruction_entry::{InstructionEntry, MAX_INSTRUCTION_ENTRY_VALUE_BYTES};
mod instruction_state;
pub use instruction_state::{
    hash_instruction_value, InstructionBlob, InstructionHash, InstructionNotice,
    InstructionObservation, InstructionState, GOAL_KEY, TOOLS_KEY, TOOL_AVAILABILITY_KEY,
};
mod goal;
mod workspace;
pub use goal::{Goal, GoalStatus, SetGoal, MAX_GOAL_OBJECTIVE_CHARS};
pub use workspace::{ApprovalMode, SessionWorkspace, MAX_WORKSPACE_FOLDERS};
mod task;
pub use task::{NewTask, TaskEnd, TaskKind, TaskRecord, TaskState};
mod journal;
pub use journal::{StateJournalBatch, StateJournalEvent, JOURNAL_CAPACITY};
mod form;
pub use form::FormRecord;
pub mod media_validate;
mod usage;
pub use usage::SessionUsage;
mod model;
mod request;
pub use request::remembered_rules;
mod run;
pub use run::{CoreClaimRecoveryCandidate, RunRecord, RunTerminalStatus};
mod session;
mod subagent_job;
pub use subagent_job::{CreateSubagentJob, SubagentJob};
mod transfer;
pub use transfer::is_settled;

pub use model::*;

use rusqlite::{Connection, OptionalExtension};
use std::path::Path;
use std::time::Duration;

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("database error: {0}")]
    Database(#[from] rusqlite::Error),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("session not found: {0}")]
    NotFound(String),
    #[error("record already exists or has a conflicting identity: {0}")]
    Conflict(String),
    #[error("session is busy: {0}")]
    Busy(String),
    #[error("invalid input: {0}")]
    Invalid(&'static str),
    #[error("instruction entry value is {actual_bytes} bytes; the limit is {max_bytes} bytes")]
    InstructionEntryValueTooLarge {
        actual_bytes: usize,
        max_bytes: usize,
    },
    #[error("message is not settled: {0}")]
    Unsettled(String),
    #[error("session resource is unavailable: {0}")]
    Unavailable(&'static str),
    #[error("database has an unknown schema; open a new Linden core database")]
    UnknownDatabase,
}

pub type Result<T> = std::result::Result<T, StoreError>;

/// A `SessionStore` is not shared between processes. The caller must enforce
/// exclusive ownership before recovering persisted execution claims.
pub struct SessionStore {
    conn: Connection,
}

impl SessionStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let conn = Connection::open(path)?;
        Self::initialize(conn)
    }

    pub fn in_memory() -> Result<Self> {
        Self::initialize(Connection::open_in_memory()?)
    }

    /// Open a second connection to this store's file for a worker in the same
    /// process. File-backed workers can wait for a model or tool without
    /// holding the HTTP handlers' connection mutex. In-memory databases have
    /// no file to reopen and return `None`.
    pub fn reopen_for_worker(&self) -> Result<Option<Self>> {
        match self.conn.path() {
            Some(path) if !path.is_empty() => Self::open(path).map(Some),
            _ => Ok(None),
        }
    }

    fn initialize(conn: Connection) -> Result<Self> {
        conn.busy_timeout(Duration::from_secs(5))?;
        conn.execute_batch("PRAGMA foreign_keys = ON;")?;
        let version: i64 = conn.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if version == 0 {
            let existing: Option<String> = conn
                .query_row(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' LIMIT 1",
                    [],
                    |row| row.get(0),
                )
                .optional()?;
            if existing.is_some() {
                return Err(StoreError::UnknownDatabase);
            }
            conn.execute_batch(include_str!("schema.sql"))?;
        } else if (31..=33).contains(&version) {
            if version == 31 {
                conn.execute_batch(include_str!("migrate_32.sql"))?;
            }
            if version <= 32 {
                conn.execute_batch(include_str!("migrate_33.sql"))?;
            }
            conn.execute_batch(include_str!("migrate_34.sql"))?;
        } else if version != 34 {
            return Err(StoreError::UnknownDatabase);
        }
        Ok(Self { conn })
    }
}

fn validate_session_id(id: &str) -> Result<()> {
    if !id.starts_with("ses") || id.is_empty() {
        return Err(StoreError::Invalid("session ID must start with ses"));
    }
    Ok(())
}

fn validate_message_id(id: &str) -> Result<()> {
    if !id.starts_with("msg_") {
        return Err(StoreError::Invalid("message ID must start with msg_"));
    }
    Ok(())
}

fn parse_json(text: &str) -> rusqlite::Result<serde_json::Value> {
    serde_json::from_str(text).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(
            text.len(),
            rusqlite::types::Type::Text,
            Box::new(error),
        )
    })
}

fn optional_json(text: Option<String>) -> rusqlite::Result<Option<serde_json::Value>> {
    text.map(|value| parse_json(&value)).transpose()
}
