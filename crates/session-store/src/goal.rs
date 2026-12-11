//! A session's goal: what the core keeps working toward across turns until
//! the model reports it done with evidence, its budget runs out, or the user
//! pauses or clears it. Only the user (through the host) sets, pauses,
//! resumes or clears a goal; the model can only report it complete.

use crate::{session::get_session, Result, SessionStore, StoreError};
use rusqlite::{params, OptionalExtension, Row};

pub const MAX_GOAL_OBJECTIVE_CHARS: usize = 4000;
const MAX_REASON_CHARS: usize = 2000;
const MAX_EVIDENCE_CHARS: usize = 8000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GoalStatus {
    Active,
    /// Paused by the user, or by the core with a reason (no progress, the
    /// continuation limit, a failed turn).
    Paused,
    /// The token or time budget is used up. Not complete.
    BudgetLimited,
    Complete,
}

impl GoalStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Paused => "paused",
            Self::BudgetLimited => "budget_limited",
            Self::Complete => "complete",
        }
    }

    fn parse(value: &str) -> rusqlite::Result<Self> {
        Ok(match value {
            "active" => Self::Active,
            "paused" => Self::Paused,
            "budget_limited" => Self::BudgetLimited,
            "complete" => Self::Complete,
            _ => return Err(rusqlite::Error::InvalidQuery),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Goal {
    pub session_id: String,
    /// New for every goal the user sets; stale accounting for an earlier goal
    /// is ignored.
    pub goal_id: String,
    pub objective: String,
    pub status: GoalStatus,
    pub token_budget: Option<u64>,
    pub time_budget_ms: Option<u64>,
    pub tokens_used: u64,
    pub time_used_ms: u64,
    /// Automatic continuations since the user last wrote or resumed.
    pub continuations: u32,
    pub last_continued_at_ms: Option<i64>,
    pub reason: Option<String>,
    pub evidence: Option<String>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    tokens_baseline: Option<u64>,
    active_since_ms: Option<i64>,
}

impl Goal {
    /// Time used including the current active stretch.
    pub fn time_used_at(&self, now_ms: i64) -> u64 {
        let running = self
            .active_since_ms
            .map_or(0, |since| u64::try_from(now_ms - since).unwrap_or(0));
        self.time_used_ms.saturating_add(running)
    }

    pub fn over_budget(&self, now_ms: i64) -> bool {
        self.token_budget
            .is_some_and(|budget| self.tokens_used >= budget)
            || self
                .time_budget_ms
                .is_some_and(|budget| self.time_used_at(now_ms) >= budget)
    }
}

/// A goal the user sets. `tokens_now` is the session's token total so far,
/// when known; the goal counts tokens from there.
#[derive(Clone, Copy, Debug)]
pub struct SetGoal<'a> {
    pub goal_id: &'a str,
    pub objective: &'a str,
    pub token_budget: Option<u64>,
    pub time_budget_ms: Option<u64>,
    pub tokens_now: Option<u64>,
    pub now_ms: i64,
}

const COLUMNS: &str = "session_id,goal_id,objective,status,token_budget,time_budget_ms,tokens_baseline,tokens_used,time_used_ms,active_since_ms,continuations,last_continued_at_ms,reason,evidence,created_at_ms,updated_at_ms";

fn unsigned(value: Option<i64>) -> Option<u64> {
    value.and_then(|value| u64::try_from(value).ok())
}

fn signed(value: Option<u64>) -> Option<i64> {
    value.map(|value| i64::try_from(value).unwrap_or(i64::MAX))
}

fn from_row(row: &Row<'_>) -> rusqlite::Result<Goal> {
    Ok(Goal {
        session_id: row.get(0)?,
        goal_id: row.get(1)?,
        objective: row.get(2)?,
        status: GoalStatus::parse(&row.get::<_, String>(3)?)?,
        token_budget: unsigned(row.get(4)?),
        time_budget_ms: unsigned(row.get(5)?),
        tokens_baseline: unsigned(row.get(6)?),
        tokens_used: unsigned(row.get(7)?).unwrap_or(0),
        time_used_ms: unsigned(row.get(8)?).unwrap_or(0),
        active_since_ms: row.get(9)?,
        continuations: u32::try_from(row.get::<_, i64>(10)?).unwrap_or(u32::MAX),
        last_continued_at_ms: row.get(11)?,
        reason: row.get(12)?,
        evidence: row.get(13)?,
        created_at_ms: row.get(14)?,
        updated_at_ms: row.get(15)?,
    })
}

fn clip(text: &str, limit: usize) -> String {
    text.chars().take(limit).collect()
}

impl SessionStore {
    pub fn goal(&self, session_id: &str) -> Result<Option<Goal>> {
        self.conn
            .query_row(
                &format!("SELECT {COLUMNS} FROM linden_session_goal WHERE session_id=?1"),
                [session_id],
                from_row,
            )
            .optional()
            .map_err(Into::into)
    }

    fn expect_goal(&self, session_id: &str) -> Result<Goal> {
        self.goal(session_id)?
            .ok_or_else(|| StoreError::NotFound(session_id.to_owned()))
    }

    /// Sets a new active goal, replacing any earlier one.
    pub fn set_goal(&mut self, session_id: &str, new: &SetGoal<'_>) -> Result<Goal> {
        let SetGoal {
            goal_id,
            objective,
            token_budget,
            time_budget_ms,
            tokens_now,
            now_ms,
        } = *new;
        let objective = objective.trim();
        if objective.is_empty() || objective.chars().count() > MAX_GOAL_OBJECTIVE_CHARS {
            return Err(StoreError::Invalid(
                "goal objective must be 1 to 4000 characters",
            ));
        }
        if token_budget == Some(0) || time_budget_ms == Some(0) {
            return Err(StoreError::Invalid("a goal budget must be positive"));
        }
        if goal_id.is_empty() || goal_id.len() > 64 {
            return Err(StoreError::Invalid("invalid goal ID"));
        }
        if get_session(&self.conn, session_id)?.is_none() {
            return Err(StoreError::NotFound(session_id.to_owned()));
        }
        self.conn.execute(
            "INSERT INTO linden_session_goal(session_id,goal_id,objective,status,token_budget,
               time_budget_ms,tokens_baseline,tokens_used,time_used_ms,active_since_ms,
               continuations,created_at_ms,updated_at_ms)
             VALUES (?1,?2,?3,'active',?4,?5,?6,0,0,?7,0,?7,?7)
             ON CONFLICT(session_id) DO UPDATE SET goal_id=excluded.goal_id,
               objective=excluded.objective,status='active',token_budget=excluded.token_budget,
               time_budget_ms=excluded.time_budget_ms,tokens_baseline=excluded.tokens_baseline,
               tokens_used=0,time_used_ms=0,active_since_ms=excluded.active_since_ms,
               continuations=0,last_continued_at_ms=NULL,reason=NULL,evidence=NULL,
               created_at_ms=excluded.created_at_ms,updated_at_ms=excluded.updated_at_ms",
            params![
                session_id,
                goal_id,
                objective,
                signed(token_budget),
                signed(time_budget_ms),
                signed(tokens_now),
                now_ms
            ],
        )?;
        self.expect_goal(session_id)
    }

    pub fn clear_goal(&mut self, session_id: &str) -> Result<bool> {
        Ok(self.conn.execute(
            "DELETE FROM linden_session_goal WHERE session_id=?1",
            [session_id],
        )? > 0)
    }

    /// Records tokens and time used so far by the goal `goal_id`. Returns the
    /// goal, or `None` when the session's goal is a different one now.
    pub fn record_goal_usage(
        &mut self,
        session_id: &str,
        goal_id: &str,
        tokens_now: Option<u64>,
        now_ms: i64,
    ) -> Result<Option<Goal>> {
        let Some(goal) = self.goal(session_id)? else {
            return Ok(None);
        };
        if goal.goal_id != goal_id {
            return Ok(None);
        }
        // Without a known baseline (usage was unknown when it was set), the
        // first known total becomes the baseline.
        let (baseline, used) = match (goal.tokens_baseline, tokens_now) {
            (Some(baseline), Some(now)) => (Some(baseline), now.saturating_sub(baseline)),
            (None, Some(now)) => (Some(now), goal.tokens_used),
            (baseline, None) => (baseline, goal.tokens_used),
        };
        let time = goal.time_used_at(now_ms);
        let since = goal.active_since_ms.map(|_| now_ms);
        self.conn.execute(
            "UPDATE linden_session_goal SET tokens_baseline=?2,tokens_used=?3,time_used_ms=?4,
               active_since_ms=?5,updated_at_ms=?6 WHERE session_id=?1",
            params![
                session_id,
                signed(baseline),
                signed(Some(used)),
                signed(Some(time)),
                since,
                now_ms
            ],
        )?;
        self.goal(session_id)
    }

    /// Moves an active goal to `status` (paused, budget_limited or complete),
    /// banking its active time. Returns `None` when the goal is not active or
    /// is a different one now.
    pub fn settle_goal(
        &mut self,
        session_id: &str,
        goal_id: Option<&str>,
        status: GoalStatus,
        reason: Option<&str>,
        evidence: Option<&str>,
        now_ms: i64,
    ) -> Result<Option<Goal>> {
        if status == GoalStatus::Active {
            return Err(StoreError::Invalid("use resume_goal to make a goal active"));
        }
        let Some(goal) = self.goal(session_id)? else {
            return Ok(None);
        };
        if goal.status != GoalStatus::Active || goal_id.is_some_and(|id| id != goal.goal_id) {
            return Ok(None);
        }
        self.conn.execute(
            "UPDATE linden_session_goal SET status=?2,time_used_ms=?3,active_since_ms=NULL,
               reason=?4,evidence=?5,updated_at_ms=?6 WHERE session_id=?1",
            params![
                session_id,
                status.as_str(),
                signed(Some(goal.time_used_at(now_ms))),
                reason.map(|text| clip(text, MAX_REASON_CHARS)),
                evidence.map(|text| clip(text, MAX_EVIDENCE_CHARS)),
                now_ms
            ],
        )?;
        self.goal(session_id)
    }

    /// Resumes a paused goal; the continuation count starts again.
    pub fn resume_goal(&mut self, session_id: &str, now_ms: i64) -> Result<Option<Goal>> {
        let changed = self.conn.execute(
            "UPDATE linden_session_goal SET status='active',active_since_ms=?2,continuations=0,
               reason=NULL,updated_at_ms=?2 WHERE session_id=?1 AND status='paused'",
            params![session_id, now_ms],
        )?;
        if changed == 0 {
            return Ok(None);
        }
        self.goal(session_id)
    }

    /// One automatic continuation of goal `goal_id` was queued.
    pub fn count_goal_continuation(
        &mut self,
        session_id: &str,
        goal_id: &str,
        now_ms: i64,
    ) -> Result<()> {
        self.conn.execute(
            "UPDATE linden_session_goal SET continuations=continuations+1,
               last_continued_at_ms=?3,updated_at_ms=?3
             WHERE session_id=?1 AND goal_id=?2",
            params![session_id, goal_id, now_ms],
        )?;
        Ok(())
    }

    /// The user wrote: the run of automatic continuations starts again.
    pub fn reset_goal_continuations(&mut self, session_id: &str, now_ms: i64) -> Result<()> {
        self.conn.execute(
            "UPDATE linden_session_goal SET continuations=0,last_continued_at_ms=NULL,
               updated_at_ms=?2 WHERE session_id=?1 AND continuations>0",
            params![session_id, now_ms],
        )?;
        Ok(())
    }
}
