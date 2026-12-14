//! Background tasks of a session (`docs/background-tasks-design.zh-CN.md`).
//! The work itself (a shell process and its log, later an MCP task) belongs to
//! the engine that started it; this table keeps what the session, its host and
//! the model may ask about afterwards, for every kind alike.

use crate::{session::get_session, Result, SessionStore, StoreError};
use rusqlite::{params, OptionalExtension, Row};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskKind {
    /// A background `shell` command.
    Shell,
}

impl TaskKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Shell => "shell",
        }
    }

    fn parse(value: &str) -> rusqlite::Result<Self> {
        match value {
            "shell" => Ok(Self::Shell),
            _ => Err(rusqlite::Error::InvalidQuery),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskState {
    Running,
    /// Ended by itself and succeeded (a shell command exited with code 0).
    Completed,
    /// Ended by itself and failed (a non-zero exit code or a signal).
    Failed,
    /// Stopped by the model, the host or the user.
    Cancelled,
    Timeout,
    /// The engine stopped or the work folder was revoked while it ran.
    Interrupted,
}

impl TaskState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::Timeout => "timeout",
            Self::Interrupted => "interrupted",
        }
    }

    /// The task ended on its own (rather than being stopped or cut off), so
    /// its result is worth a new turn.
    pub const fn ended_by_itself(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Timeout)
    }

    fn parse(value: &str) -> rusqlite::Result<Self> {
        Ok(match value {
            "running" => Self::Running,
            "completed" => Self::Completed,
            "failed" => Self::Failed,
            "cancelled" => Self::Cancelled,
            "timeout" => Self::Timeout,
            "interrupted" => Self::Interrupted,
            _ => return Err(rusqlite::Error::InvalidQuery),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskRecord {
    pub id: String,
    pub session_id: String,
    pub kind: TaskKind,
    /// What the task is, as shown to the user and the model (the command).
    pub label: String,
    pub timeout_ms: u64,
    pub state: TaskState,
    pub exit_code: Option<i32>,
    pub signal: Option<i32>,
    pub started_at_ms: i64,
    pub finished_at_ms: Option<i64>,
}

pub struct NewTask<'a> {
    pub id: &'a str,
    pub session_id: &'a str,
    pub kind: TaskKind,
    pub label: &'a str,
    pub timeout_ms: u64,
    pub now_ms: i64,
}

/// How a task ended.
pub struct TaskEnd {
    pub state: TaskState,
    pub exit_code: Option<i32>,
    pub signal: Option<i32>,
}

const COLUMNS: &str =
    "id,session_id,kind,label,timeout_ms,state,exit_code,signal,started_at_ms,finished_at_ms";

fn from_row(row: &Row<'_>) -> rusqlite::Result<TaskRecord> {
    Ok(TaskRecord {
        id: row.get(0)?,
        session_id: row.get(1)?,
        kind: TaskKind::parse(&row.get::<_, String>(2)?)?,
        label: row.get(3)?,
        timeout_ms: row.get::<_, i64>(4)?.try_into().unwrap_or(0),
        state: TaskState::parse(&row.get::<_, String>(5)?)?,
        exit_code: row.get(6)?,
        signal: row.get(7)?,
        started_at_ms: row.get(8)?,
        finished_at_ms: row.get(9)?,
    })
}

fn validate_task_id(id: &str) -> Result<()> {
    if id.len() > 5
        && id.len() <= 64
        && id.starts_with("task_")
        && id[5..]
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    {
        Ok(())
    } else {
        Err(StoreError::Invalid("invalid task ID"))
    }
}

impl SessionStore {
    pub fn record_task_start(&mut self, task: NewTask<'_>) -> Result<TaskRecord> {
        validate_task_id(task.id)?;
        if get_session(&self.conn, task.session_id)?.is_none() {
            return Err(StoreError::NotFound(task.session_id.to_owned()));
        }
        self.conn.execute(
            "INSERT INTO linden_session_task(id,session_id,kind,label,timeout_ms,state,started_at_ms)
             VALUES (?1,?2,?3,?4,?5,'running',?6)",
            params![
                task.id,
                task.session_id,
                task.kind.as_str(),
                task.label,
                i64::try_from(task.timeout_ms).unwrap_or(i64::MAX),
                task.now_ms
            ],
        )?;
        self.task(task.session_id, task.id)?
            .ok_or_else(|| StoreError::NotFound(task.id.to_owned()))
    }

    /// Settles a running task once. Returns the settled record, or `None` when
    /// it was already settled (or never recorded).
    pub fn finish_task(
        &mut self,
        id: &str,
        end: TaskEnd,
        now_ms: i64,
    ) -> Result<Option<TaskRecord>> {
        if end.state == TaskState::Running {
            return Err(StoreError::Invalid("a finished task cannot be running"));
        }
        let changed = self.conn.execute(
            "UPDATE linden_session_task SET state=?2,exit_code=?3,signal=?4,finished_at_ms=?5
             WHERE id=?1 AND state='running'",
            params![id, end.state.as_str(), end.exit_code, end.signal, now_ms],
        )?;
        if changed == 0 {
            return Ok(None);
        }
        self.conn
            .query_row(
                &format!("SELECT {COLUMNS} FROM linden_session_task WHERE id=?1"),
                [id],
                from_row,
            )
            .optional()
            .map_err(Into::into)
    }

    pub fn task(&self, session_id: &str, id: &str) -> Result<Option<TaskRecord>> {
        self.conn
            .query_row(
                &format!("SELECT {COLUMNS} FROM linden_session_task WHERE session_id=?1 AND id=?2"),
                params![session_id, id],
                from_row,
            )
            .optional()
            .map_err(Into::into)
    }

    pub fn task_exists(&self, id: &str) -> Result<bool> {
        self.conn
            .query_row(
                "SELECT 1 FROM linden_session_task WHERE id=?1",
                [id],
                |_| Ok(()),
            )
            .optional()
            .map(|row| row.is_some())
            .map_err(Into::into)
    }

    /// The session's tasks, oldest first.
    pub fn tasks(&self, session_id: &str) -> Result<Vec<TaskRecord>> {
        let mut statement = self.conn.prepare(&format!(
            "SELECT {COLUMNS} FROM linden_session_task WHERE session_id=?1
             ORDER BY started_at_ms, rowid"
        ))?;
        let rows = statement.query_map([session_id], from_row)?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(Into::into)
    }

    /// Called once at startup by the engine that owns this database: no task
    /// of an earlier engine can still be running.
    pub fn interrupt_running_tasks(&mut self, now_ms: i64) -> Result<Vec<TaskRecord>> {
        let running = {
            let mut statement = self.conn.prepare(&format!(
                "SELECT {COLUMNS} FROM linden_session_task WHERE state='running' ORDER BY rowid"
            ))?;
            let rows = statement.query_map([], from_row)?;
            rows.collect::<rusqlite::Result<Vec<_>>>()?
        };
        let mut settled = Vec::with_capacity(running.len());
        for task in running {
            let end = TaskEnd {
                state: TaskState::Interrupted,
                exit_code: None,
                signal: None,
            };
            if let Some(task) = self.finish_task(&task.id, end, now_ms)? {
                settled.push(task);
            }
        }
        Ok(settled)
    }
}
