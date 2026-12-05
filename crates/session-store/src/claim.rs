use crate::{session::get_session, ExecutionClaim, ExecutionEnd, Result, SessionStore, StoreError};
use rusqlite::{params, OptionalExtension, TransactionBehavior};

impl SessionStore {
    /// Claim is idempotent and does not change session activity ordering.
    pub fn claim_execution(&mut self, session_id: &str, now_ms: i64) -> Result<ExecutionClaim> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if get_session(&tx, session_id)?.is_none() {
            return Err(StoreError::NotFound(session_id.to_owned()));
        }
        tx.execute(
            "UPDATE linden_session SET claimed_at_ms=?2 WHERE id=?1 AND claimed_at_ms IS NULL",
            params![session_id, now_ms],
        )?;
        tx.execute(
            "UPDATE linden_session SET idle_outcome=NULL WHERE id=?1",
            [session_id],
        )?;
        let claim = tx.query_row(
            "SELECT claimed_at_ms,resume_attempts FROM linden_session WHERE id=?1",
            [session_id],
            |row| {
                Ok(ExecutionClaim {
                    session_id: session_id.to_owned(),
                    claimed_at_ms: row.get(0)?,
                    resume_attempts: row.get(1)?,
                })
            },
        )?;
        tx.commit()?;
        Ok(claim)
    }

    /// Read the durable claim for one session, including child sessions.
    /// This does not acquire, recover, or release the claim.
    pub fn has_execution_claim(&self, session_id: &str) -> Result<bool> {
        self.conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM linden_session WHERE id=?1 AND claimed_at_ms IS NOT NULL)",
                [session_id],
                |row| row.get(0),
            )
            .map_err(Into::into)
    }

    pub fn recoverable_claims(&self) -> Result<Vec<ExecutionClaim>> {
        let mut stmt = self.conn.prepare(
            "SELECT id,claimed_at_ms,resume_attempts FROM linden_session WHERE claimed_at_ms IS NOT NULL AND parent_id IS NULL ORDER BY claimed_at_ms,id",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(ExecutionClaim {
                session_id: row.get(0)?,
                claimed_at_ms: row.get(1)?,
                resume_attempts: row.get(2)?,
            })
        })?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    /// Only children with a durable guarded parent-tool job can be resumed
    /// automatically. Unlinked pre-v13 children remain untouched: there is
    /// no safe way to associate their outcome with a parent invocation.
    pub fn recoverable_subagent_claims(&self) -> Result<Vec<ExecutionClaim>> {
        let mut stmt = self.conn.prepare(
            "WITH RECURSIVE depth(id,n) AS (
               SELECT id,0 FROM linden_session WHERE parent_id IS NULL
               UNION ALL SELECT child.id,parent.n+1 FROM linden_session AS child
                 JOIN depth AS parent ON child.parent_id=parent.id
             )
             SELECT session.id,session.claimed_at_ms,session.resume_attempts
             FROM linden_session AS session
             JOIN linden_subagent_job AS job ON job.child_id=session.id
             JOIN depth ON depth.id=session.id
             WHERE session.claimed_at_ms IS NOT NULL
             ORDER BY depth.n DESC,session.claimed_at_ms,session.id",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(ExecutionClaim {
                session_id: row.get(0)?,
                claimed_at_ms: row.get(1)?,
                resume_attempts: row.get(2)?,
            })
        })?;
        rows.collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    }

    /// Recovery of a parent is deferred while a descendant has an unfinished
    /// claim. Job-linked background completions are restored by their durable
    /// notification ID; unlinked older descendants still cannot be guessed.
    pub fn has_claimed_descendant(&self, session_id: &str) -> Result<bool> {
        self.conn
            .query_row(
                "WITH RECURSIVE descendants(id) AS (
                   SELECT id FROM linden_session WHERE parent_id=?1
                   UNION
                   SELECT child.id FROM linden_session AS child
                   JOIN descendants AS parent ON child.parent_id=parent.id
                 )
                 SELECT EXISTS(SELECT 1 FROM linden_session AS session
                   JOIN descendants ON descendants.id=session.id
                   WHERE session.claimed_at_ms IS NOT NULL)",
                [session_id],
                |row| row.get(0),
            )
            .map_err(Into::into)
    }

    /// A coordinator must confirm the prior process is gone before using this.
    /// A durable child job committed before the child was scheduled also
    /// blocks parent recovery while its prompt remains without an outcome.
    /// This covers a crash between atomic job creation and child run admission.
    pub fn has_unscheduled_subagent_descendant(&self, session_id: &str) -> Result<bool> {
        self.conn
            .query_row(
                "WITH RECURSIVE descendants(id) AS (
               SELECT id FROM linden_session WHERE parent_id=?1
               UNION SELECT child.id FROM linden_session AS child
                 JOIN descendants AS parent ON child.parent_id=parent.id
             )
             SELECT EXISTS(SELECT 1 FROM linden_subagent_job AS job
               JOIN descendants ON descendants.id=job.child_id
               JOIN linden_session AS child ON child.id=job.child_id
               WHERE child.claimed_at_ms IS NULL AND child.idle_outcome IS NULL)",
                [session_id],
                |row| row.get(0),
            )
            .map_err(Into::into)
    }

    /// A parent must not recover while any descendant owns an execution claim
    /// or a durable subagent job has no terminal outcome yet. The latter also
    /// covers a child run accepted after its prompt was persisted but before
    /// it acquired a claim. Evaluate both conditions in one SQLite snapshot:
    /// two separate reads could miss a child transitioning between states.
    pub fn has_unfinished_descendant_work(&self, session_id: &str) -> Result<bool> {
        self.conn
            .query_row(
                "WITH RECURSIVE descendants(id) AS (
                   SELECT id FROM linden_session WHERE parent_id=?1
                   UNION
                   SELECT child.id FROM linden_session AS child
                   JOIN descendants AS parent ON child.parent_id=parent.id
                 )
                 SELECT EXISTS(SELECT 1 FROM linden_session AS child
                   JOIN descendants ON descendants.id=child.id
                   LEFT JOIN linden_subagent_job AS job ON job.child_id=child.id
                   WHERE child.claimed_at_ms IS NOT NULL
                      OR (job.child_id IS NOT NULL AND child.idle_outcome IS NULL))",
                [session_id],
                |row| row.get(0),
            )
            .map_err(Into::into)
    }

    /// An attempt is recorded before retrying model/tool work.
    pub fn increment_resume_attempts(&mut self, session_id: &str) -> Result<i64> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let attempts: Option<i64> = tx.query_row(
            "UPDATE linden_session SET resume_attempts=resume_attempts+1 WHERE id=?1 AND claimed_at_ms IS NOT NULL RETURNING resume_attempts",
            [session_id],
            |row| row.get(0),
        ).optional()?;
        let attempts = attempts
            .ok_or_else(|| StoreError::Conflict("session has no execution claim".to_owned()))?;
        tx.commit()?;
        Ok(attempts)
    }

    /// Shutdown interruption deliberately keeps the write-ahead claim.
    pub fn end_execution(&mut self, session_id: &str, outcome: ExecutionEnd) -> Result<()> {
        if get_session(&self.conn, session_id)?.is_none() {
            return Err(StoreError::NotFound(session_id.to_owned()));
        }
        if outcome == ExecutionEnd::ShutdownInterrupted {
            return Ok(());
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE linden_session SET claimed_at_ms=NULL,resume_attempts=0 WHERE id=?1",
            [session_id],
        )?;
        let result = match outcome {
            ExecutionEnd::Completed => "succeeded",
            ExecutionEnd::UserInterrupted => "interrupted",
            ExecutionEnd::Failed => "failed",
            ExecutionEnd::ShutdownInterrupted => unreachable!(),
        };
        tx.execute(
            "UPDATE linden_session SET idle_outcome=?2,idle_at_ms=CAST((julianday('now')-2440587.5)*86400000 AS INTEGER) WHERE id=?1",
            params![session_id, result],
        )?;
        tx.commit()?;
        Ok(())
    }
}
