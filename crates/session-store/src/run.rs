//! Durable run outcomes and explicitly coordinated crash recovery. Opening a
//! SQLite connection alone never transfers an execution claim.

use crate::{
    fork::validate_core_fork_history, session::get_session, transfer::messages,
    ExclusiveDatabaseLock, Result, SessionStore, StoreError,
};
use rusqlite::{params, OptionalExtension, TransactionBehavior};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunTerminalStatus {
    Completed,
    AwaitingRequest,
    AwaitingControl,
    StepLimit,
    Interrupted,
    Failed,
}

impl RunTerminalStatus {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::AwaitingRequest => "awaiting_request",
            Self::AwaitingControl => "awaiting_control",
            Self::StepLimit => "step_limit",
            Self::Interrupted => "interrupted",
            Self::Failed => "failed",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunRecord {
    pub id: String,
    pub session_id: String,
    pub owner_id: String,
    pub status: String,
    pub failure_code: Option<String>,
    pub accepted_at_ms: i64,
    pub finished_at_ms: Option<i64>,
}

fn read_run(row: &rusqlite::Row<'_>) -> rusqlite::Result<RunRecord> {
    Ok(RunRecord {
        id: row.get(0)?,
        session_id: row.get(1)?,
        owner_id: row.get(2)?,
        status: row.get(3)?,
        failure_code: row.get(4)?,
        accepted_at_ms: row.get(5)?,
        finished_at_ms: row.get(6)?,
    })
}

fn safe_failure_code(code: &str) -> bool {
    matches!(
        code,
        "internal"
            | "provider.auth"
            | "provider.rate-limit"
            | "provider.invalid-request"
            | "provider.transport"
            | "provider.timeout"
            | "provider.quota"
            | "provider.content-filter"
            | "provider.unsupported-operation"
            | "provider.no-route"
            | "provider.relay-signin"
            | "provider.relay-off"
            | "provider.relay-address"
            | "provider.relay-busy"
    )
}

/// Compare-and-swap token for an orphaned core run whose persisted model is
/// unavailable. The model ID and both claim generation fields must match at
/// commit; a read-only preview never itself authorizes mutation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoreClaimRecoveryCandidate {
    pub model_id: String,
    pub run_id: String,
    pub claimed_at_ms: i64,
    pub resume_attempts: i64,
}

const MAX_RECOVERY_ATTEMPTS: i64 = 10;

enum AdmissionModelSelection<'a> {
    Unchecked,
    Core {
        expected: Option<&'a str>,
        freeze_default: Option<&'a str>,
    },
}

impl SessionStore {
    /// Called only by the host that has acquired the same-database sidecar
    /// lock and opened the store while holding it. A plain store reopen is not
    /// evidence of process ownership. Existing run owners are not backfilled.
    pub(crate) fn register_exclusive_run_owner_after_lock(
        &mut self,
        identity: Option<(String, String, String, String)>,
    ) -> Result<String> {
        let (lock_device, lock_inode, database_device, database_inode) = identity
            .map(|(a, b, c, d)| (Some(a), Some(b), Some(c), Some(d)))
            .unwrap_or((None, None, None, None));
        let owner_id: String = self.conn.query_row(
            "INSERT INTO linden_exclusive_run_owner
               (owner_id,lock_device,lock_inode,database_device,database_inode)
             VALUES (lower(hex(randomblob(16))),?1,?2,?3,?4) RETURNING owner_id",
            params![lock_device, lock_inode, database_device, database_inode],
            |row| row.get(0),
        )?;
        Ok(owner_id)
    }

    /// Inspection does not mutate state. Only a previously marked exclusive
    /// owner can be considered orphaned by a newly locked CLI process.
    pub fn core_claim_recovery_candidate(
        &self,
        session_id: &str,
        current_owner_id: &str,
    ) -> Result<Option<CoreClaimRecoveryCandidate>> {
        core_claim_recovery_candidate(&self.conn, session_id, current_owner_id)
    }

    /// Explicitly abandon one old run with an indeterminate outcome. Caller
    /// must hold the CLI lock and process-local active gate. This does not
    /// replay model or tool work or select another model. A run-update trigger
    /// writes a durable journal event in the same SQLite transaction.
    pub fn abandon_orphaned_core_model_claim(
        &mut self,
        lock: &ExclusiveDatabaseLock,
        session_id: &str,
        current_owner_id: &str,
        expected: &CoreClaimRecoveryCandidate,
        now_ms: i64,
    ) -> Result<()> {
        if now_ms < 0 {
            return Err(StoreError::Invalid("invalid recovery time"));
        }
        if !lock.is_current() {
            return Err(StoreError::Unavailable(
                "Exclusive database lock was replaced",
            ));
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current = core_claim_recovery_candidate(&tx, session_id, current_owner_id)?
            .ok_or_else(|| StoreError::Conflict("session has no execution claim".into()))?;
        if current != *expected {
            return Err(StoreError::Conflict("execution claim changed".into()));
        }
        let changed = tx.execute(
            "UPDATE linden_run SET status='failed',failure_code='internal',
               finished_at_ms=MAX(accepted_at_ms,?3)
             WHERE id=?1 AND session_id=?2 AND status='accepted'",
            params![expected.run_id, session_id, now_ms],
        )?;
        if changed != 1 {
            return Err(StoreError::Conflict("accepted run changed".into()));
        }
        let changed = tx.execute(
            "UPDATE linden_session SET claimed_at_ms=NULL,resume_attempts=0,
               updated_at_ms=MAX(updated_at_ms,?5)
             WHERE id=?1 AND claimed_at_ms=?2 AND resume_attempts=?3
               AND selected_model_id=?4",
            params![
                session_id,
                expected.claimed_at_ms,
                expected.resume_attempts,
                expected.model_id,
                now_ms,
            ],
        )?;
        if changed != 1 {
            return Err(StoreError::Conflict("execution claim changed".into()));
        }
        if !lock.is_current() {
            return Err(StoreError::Unavailable(
                "Exclusive database lock was replaced",
            ));
        }
        tx.commit()?;
        Ok(())
    }

    /// Persist a run before returning HTTP 202 or publishing its started event.
    /// The owner identifies this ServerState instance, not an OS process or a
    /// right to recover an earlier execution claim.
    pub fn accept_run(
        &mut self,
        session_id: &str,
        run_id: &str,
        owner_id: &str,
        now_ms: i64,
    ) -> Result<()> {
        self.accept_run_inner(
            session_id,
            run_id,
            owner_id,
            now_ms,
            AdmissionModelSelection::Unchecked,
            false,
        )?;
        Ok(())
    }

    /// Atomically verify a core-only model choice, or freeze the trusted
    /// default on its first admitted run. A concurrent model switch causes a
    /// conflict before model or tool work begins.
    pub fn accept_run_with_core_model_selection(
        &mut self,
        session_id: &str,
        run_id: &str,
        owner_id: &str,
        now_ms: i64,
        expected_model_id: Option<&str>,
        freeze_default_model_id: Option<&str>,
    ) -> Result<()> {
        self.accept_run_inner(
            session_id,
            run_id,
            owner_id,
            now_ms,
            AdmissionModelSelection::Core {
                expected: expected_model_id,
                freeze_default: freeze_default_model_id,
            },
            false,
        )?;
        Ok(())
    }

    /// Recover a core-only run only after the CLI holds the exclusive
    /// same-database lock, retaining its persisted model identity.
    pub fn accept_recovery_run_with_core_model_selection(
        &mut self,
        session_id: &str,
        run_id: &str,
        owner_id: &str,
        now_ms: i64,
        expected_model_id: Option<&str>,
        freeze_default_model_id: Option<&str>,
    ) -> Result<bool> {
        self.accept_run_inner(
            session_id,
            run_id,
            owner_id,
            now_ms,
            AdmissionModelSelection::Core {
                expected: expected_model_id,
                freeze_default: freeze_default_model_id,
            },
            true,
        )
    }

    fn accept_run_inner(
        &mut self,
        session_id: &str,
        run_id: &str,
        owner_id: &str,
        now_ms: i64,
        model_selection: AdmissionModelSelection<'_>,
        recovery: bool,
    ) -> Result<bool> {
        let core_selection = match model_selection {
            AdmissionModelSelection::Unchecked => None,
            AdmissionModelSelection::Core {
                expected,
                freeze_default,
            } => Some((expected, freeze_default)),
        };
        if !run_id.starts_with("run_") || owner_id.is_empty() || now_ms < 0 {
            return Err(StoreError::Invalid("invalid run identity"));
        }
        if let Some((expected, freeze)) = core_selection {
            if (expected.is_some() && freeze.is_some()) || (expected.is_none() && freeze.is_none())
            {
                return Err(StoreError::Invalid("conflicting core model selection"));
            }
        }
        // BEGIN IMMEDIATE serializes admission across connections/processes.
        // The in-process ActiveRun gate is not sufficient for a shared file.
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let claimed_at: Option<Option<i64>> = tx
            .query_row(
                "SELECT claimed_at_ms FROM linden_session WHERE id=?1",
                [session_id],
                |row| row.get(0),
            )
            .optional()?;
        let claimed_at = claimed_at.ok_or_else(|| StoreError::NotFound(session_id.to_owned()))?;
        let archived: bool = tx.query_row(
            "SELECT core_archived_at_ms IS NOT NULL FROM linden_session WHERE id=?1",
            [session_id],
            |row| row.get(0),
        )?;
        if archived {
            return Err(StoreError::Busy(session_id.to_owned()));
        }
        let unfinished: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM linden_run WHERE session_id=?1 AND status='accepted')",
            [session_id],
            |row| row.get(0),
        )?;
        if recovery {
            if claimed_at.is_none() {
                return Err(StoreError::Conflict(
                    "session has no execution claim".into(),
                ));
            }
            // An old owner may be resumed only through the same
            // sidecar and database inodes. Recreating a deleted sidecar does
            // not prove the old process is gone: it may still hold the old
            // inode and execute a tool concurrently.
            let prior_owner: Option<String> = tx
                .query_row(
                    "SELECT owner_id FROM linden_run WHERE session_id=?1
                     ORDER BY rowid DESC LIMIT 1",
                    [session_id],
                    |row| row.get(0),
                )
                .optional()?;
            let Some(prior_owner) = prior_owner else {
                return Err(StoreError::Unavailable(
                    "Previous run has no exclusive-owner proof",
                ));
            };
            if !same_exclusive_lock_identity(&tx, &prior_owner, owner_id)? {
                return Err(StoreError::Unavailable(
                    "Exclusive owner continuity is unproven",
                ));
            }
            let attempts: i64 = tx.query_row(
                "UPDATE linden_session SET resume_attempts=CASE WHEN resume_attempts>=?2 THEN ?2+1 ELSE resume_attempts+1 END WHERE id=?1 AND claimed_at_ms IS NOT NULL RETURNING resume_attempts",
                params![session_id, MAX_RECOVERY_ATTEMPTS],
                |row| row.get(0),
            )?;
            // A crashed run has no durable terminal result. Its failed/internal
            // row retains owner, run ID and acceptance time for audit; it cannot
            // block the successor's normal admission after this transaction.
            tx.execute(
                "UPDATE linden_run SET status='failed',failure_code='internal',finished_at_ms=?2 WHERE session_id=?1 AND status='accepted'",
                params![session_id, now_ms],
            )?;
            if attempts > MAX_RECOVERY_ATTEMPTS {
                tx.execute(
                    "UPDATE linden_session SET claimed_at_ms=NULL,resume_attempts=0 WHERE id=?1",
                    [session_id],
                )?;
                tx.execute(
                    "UPDATE linden_session SET idle_outcome='failed',idle_at_ms=CAST((julianday('now')-2440587.5)*86400000 AS INTEGER) WHERE id=?1",
                    [session_id],
                )?;
                tx.commit()?;
                return Ok(false);
            }
        } else if unfinished {
            return Err(StoreError::Conflict(session_id.to_owned()));
        }
        if claimed_at.is_some() && !recovery {
            // A retained executor claim may be continued only by the same
            // ServerState instance. rowid reflects insertion order even when
            // two runs have equal millisecond timestamps.
            let latest_owner: Option<String> = tx
                .query_row(
                    "SELECT owner_id FROM linden_run WHERE session_id=?1 ORDER BY rowid DESC LIMIT 1",
                    [session_id],
                    |row| row.get(0),
                )
                .optional()?;
            if latest_owner.as_deref() != Some(owner_id) {
                return Err(StoreError::Conflict(session_id.to_owned()));
            }
        }
        if let Some((expected, freeze)) = core_selection {
            if let Some(default_id) = freeze {
                let changed = tx.execute(
                    "UPDATE linden_session SET selected_model_id=?2,updated_at_ms=?3
                     WHERE id=?1 AND selected_model_id IS NULL",
                    params![session_id, default_id, now_ms],
                )?;
                if changed != 1 {
                    return Err(StoreError::Conflict(session_id.to_owned()));
                }
            } else if let Some(expected_id) = expected {
                let stored: Option<String> = tx.query_row(
                    "SELECT selected_model_id FROM linden_session WHERE id=?1",
                    [session_id],
                    |row| row.get(0),
                )?;
                if stored.as_deref() != Some(expected_id) {
                    return Err(StoreError::Conflict(session_id.to_owned()));
                }
            }
        }
        tx.execute(
            "INSERT INTO linden_run(id,session_id,owner_id,status,accepted_at_ms)
             VALUES (?1,?2,?3,'accepted',?4)",
            params![run_id, session_id, owner_id, now_ms],
        )?;
        tx.commit()?;
        Ok(true)
    }

    /// Commit the terminal state before publishing an SSE terminal event.
    /// Only a fixed category may be stored for failures; never store provider
    /// response bodies, user text, tool output, URLs or credentials here.
    pub fn finish_run(
        &mut self,
        session_id: &str,
        run_id: &str,
        owner_id: &str,
        status: RunTerminalStatus,
        failure_code: Option<&str>,
        now_ms: i64,
    ) -> Result<()> {
        if now_ms < 0
            || (status == RunTerminalStatus::Failed) != failure_code.is_some()
            || failure_code.is_some_and(|code| !safe_failure_code(code))
        {
            return Err(StoreError::Invalid("invalid run terminal state"));
        }
        let changed = self.conn.execute(
            "UPDATE linden_run SET status=?4,failure_code=?5,finished_at_ms=?6
             WHERE id=?1 AND session_id=?2 AND owner_id=?3 AND status='accepted'",
            params![
                run_id,
                session_id,
                owner_id,
                status.as_str(),
                failure_code,
                now_ms
            ],
        )?;
        if changed != 1 {
            return Err(StoreError::Conflict(
                "run was not accepted by this owner".into(),
            ));
        }
        Ok(())
    }

    /// Settle only claimless runs from an earlier CLI owner whose persisted
    /// sidecar and SQLite file identities match this fresh CLI lock. Legacy
    /// unmarked owners remain indeterminate, not silently terminalized.
    pub fn settle_claimless_accepted_runs_after_exclusive_lock(
        &mut self,
        lock: &ExclusiveDatabaseLock,
        current_owner_id: &str,
        now_ms: i64,
    ) -> Result<usize> {
        if now_ms < 0 {
            return Err(StoreError::Invalid("invalid run terminal time"));
        }
        if !lock.is_current() {
            return Err(StoreError::Unavailable(
                "Exclusive database lock was replaced",
            ));
        }
        let identity = lock.identity().ok_or(StoreError::Unavailable(
            "Exclusive owner identity is unavailable",
        ))?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if exclusive_owner_identity(&tx, current_owner_id)?
            != Some((
                Some(identity.0.clone()),
                Some(identity.1.clone()),
                Some(identity.2.clone()),
                Some(identity.3.clone()),
            ))
        {
            return Err(StoreError::Unavailable(
                "Current owner has no exclusive lock proof",
            ));
        }
        let settled = tx.execute(
            "UPDATE linden_run SET status='failed',failure_code='internal',
               finished_at_ms=MAX(accepted_at_ms,?1)
             WHERE status='accepted' AND owner_id<>?2
               AND EXISTS (
                 SELECT 1 FROM linden_session AS session
                 WHERE session.id=linden_run.session_id AND session.claimed_at_ms IS NULL
               )
               AND EXISTS (
                 SELECT 1 FROM linden_exclusive_run_owner AS owner
                 WHERE owner.owner_id=linden_run.owner_id
                   AND owner.lock_device=?3 AND owner.lock_inode=?4
                   AND owner.database_device=?5 AND owner.database_inode=?6
               )",
            params![
                now_ms,
                current_owner_id,
                identity.0,
                identity.1,
                identity.2,
                identity.3,
            ],
        )?;
        if !lock.is_current() {
            return Err(StoreError::Unavailable(
                "Exclusive database lock was replaced",
            ));
        }
        tx.commit()?;
        Ok(settled)
    }

    /// Read-only count of the accepted-without-claim crash window. Such rows
    /// cannot be safely replayed from a claim sweep.
    pub fn unclaimed_accepted_run_count(&self) -> Result<i64> {
        self.conn
            .query_row(
                "SELECT COUNT(*) FROM linden_run AS run
                 JOIN linden_session AS session ON session.id=run.session_id
                 WHERE run.status='accepted' AND session.claimed_at_ms IS NULL",
                [],
                |row| row.get(0),
            )
            .map_err(Into::into)
    }

    /// Session-scoped lookup prevents one conversation from reading another's
    /// run ID. The HTTP layer projects a foreign owner's unfinished run as
    /// indeterminate without mutating this row or its execution claim.
    pub fn run(&self, session_id: &str, run_id: &str) -> Result<Option<RunRecord>> {
        self.conn
            .query_row(
                "SELECT id,session_id,owner_id,status,failure_code,accepted_at_ms,finished_at_ms
                 FROM linden_run WHERE id=?1 AND session_id=?2",
                params![run_id, session_id],
                read_run,
            )
            .optional()
            .map_err(Into::into)
    }

    /// Discover the most recently admitted run, including a recovery successor.
    /// Row insertion order is authoritative when attempts share a timestamp.
    pub fn latest_run(&self, session_id: &str) -> Result<Option<RunRecord>> {
        self.conn
            .query_row(
                "SELECT id,session_id,owner_id,status,failure_code,accepted_at_ms,finished_at_ms
                 FROM linden_run WHERE session_id=?1 ORDER BY rowid DESC LIMIT 1",
                [session_id],
                read_run,
            )
            .optional()
            .map_err(Into::into)
    }
}

type OwnerIdentity = (
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
);

fn exclusive_owner_identity(
    conn: &rusqlite::Connection,
    owner_id: &str,
) -> Result<Option<OwnerIdentity>> {
    conn.query_row(
        "SELECT lock_device,lock_inode,database_device,database_inode
         FROM linden_exclusive_run_owner WHERE owner_id=?1",
        [owner_id],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )
    .optional()
    .map_err(Into::into)
}

fn same_exclusive_lock_identity(
    conn: &rusqlite::Connection,
    previous_owner: &str,
    current_owner: &str,
) -> Result<bool> {
    let previous = exclusive_owner_identity(conn, previous_owner)?;
    let current = exclusive_owner_identity(conn, current_owner)?;
    Ok(previous.is_some_and(|identity| {
        identity.0.is_some()
            && identity.1.is_some()
            && identity.2.is_some()
            && identity.3.is_some()
            && current.as_ref() == Some(&identity)
    }))
}

/// Reject every durable dependency that may represent pending input, an
/// already-started external effect, or a history the new core cannot replay.
/// The strict historical check intentionally limits this first recovery API to
/// unambiguous plain-text conversations.
fn core_claim_recovery_candidate(
    conn: &rusqlite::Connection,
    session_id: &str,
    current_owner_id: &str,
) -> Result<Option<CoreClaimRecoveryCandidate>> {
    let session = get_session(conn, session_id)?
        .ok_or_else(|| StoreError::NotFound(session_id.to_owned()))?;
    let (model_id, claimed_at_ms, resume_attempts, archived): (
        Option<String>,
        Option<i64>,
        i64,
        bool,
    ) = conn.query_row(
        "SELECT selected_model_id,claimed_at_ms,resume_attempts,
                core_archived_at_ms IS NOT NULL
         FROM linden_session WHERE id=?1",
        [session_id],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )?;
    let Some(claimed_at_ms) = claimed_at_ms else {
        return Ok(None);
    };
    let Some(model_id) = model_id else {
        return Err(StoreError::Unavailable("Claim has no persisted core model"));
    };
    if session.parent_id.is_some() || session.staged_revert || archived || resume_attempts < 0 {
        return Err(StoreError::Unavailable(
            "Core claim has dependent or archived state",
        ));
    }
    let dependent: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM linden_session WHERE parent_id=?1)
          OR EXISTS(SELECT 1 FROM linden_inbox WHERE session_id=?1)
          OR EXISTS(SELECT 1 FROM linden_request WHERE session_id=?1)
          OR EXISTS(SELECT 1 FROM linden_tool_attempt WHERE session_id=?1)
          OR EXISTS(SELECT 1 FROM linden_subagent_job WHERE parent_id=?1 OR child_id=?1)
          OR EXISTS(SELECT 1 FROM linden_session_revert WHERE session_id=?1)
          OR EXISTS(SELECT 1 FROM linden_session_git_snapshot WHERE session_id=?1)
          OR EXISTS(SELECT 1 FROM linden_form WHERE session_id=?1)
          OR EXISTS(SELECT 1 FROM linden_session_core_fork
                       WHERE session_id=?1 OR source_session_id=?1)",
        [session_id],
        |row| row.get(0),
    )?;
    if dependent {
        return Err(StoreError::Unavailable(
            "Core claim has pending or dependent work",
        ));
    }
    validate_core_fork_history(&messages(conn, session_id)?)
        .map_err(|_| StoreError::Unavailable("Core claim history is incomplete or unsupported"))?;
    let mut stmt = conn.prepare(
        "SELECT id,owner_id FROM linden_run
         WHERE session_id=?1 AND status='accepted' ORDER BY rowid DESC LIMIT 2",
    )?;
    let runs = stmt
        .query_map([session_id], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let [(run_id, owner_id)] = runs.as_slice() else {
        return Err(StoreError::Unavailable("Claim has no unique accepted run"));
    };
    let latest_id: String = conn.query_row(
        "SELECT id FROM linden_run WHERE session_id=?1 ORDER BY rowid DESC LIMIT 1",
        [session_id],
        |row| row.get(0),
    )?;
    if &latest_id != run_id || owner_id == current_owner_id {
        return Err(StoreError::Busy(session_id.to_owned()));
    }
    if !same_exclusive_lock_identity(conn, owner_id, current_owner_id)? {
        return Err(StoreError::Unavailable(
            "Old run has no continuous exclusive-owner proof",
        ));
    }
    Ok(Some(CoreClaimRecoveryCandidate {
        model_id,
        run_id: run_id.clone(),
        claimed_at_ms,
        resume_attempts,
    }))
}
