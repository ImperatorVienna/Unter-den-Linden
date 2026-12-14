//! Deferred session moves and startup recovery.

use super::{lock_store, now_ms, ordinary_directory, ServerState};
use axum::http::StatusCode;
use linden_session_store::{InboxItem, InboxKind};
use serde_json::json;
use std::time::{Duration, Instant};

const MOVE_WAKE_WINDOW: Duration = Duration::from_secs(180);

pub(super) fn validated_core_destination(item: &InboxItem) -> Option<String> {
    let requested = item.payload.pointer("/location/directory")?.as_str()?;
    let target = ordinary_directory(requested).ok()?;
    (target.to_str() == Some(requested)).then(|| requested.to_owned())
}

#[derive(Default)]
struct MoveRecoverySummary {
    pub recovered: usize,
    pub invalid: usize,
    pub deferred: usize,
}

/// Reconcile a lone, unclaimed move after the CLI has acquired
/// exclusive ownership of the SQLite file. A queued prompt, another control,
/// an unfinished run, or a child job must retain its original execution order.
/// This path changes session metadata only: it never builds a tool runtime or
/// grants the new directory as a host work root.
impl ServerState {
    pub fn recover_unclaimed_moves_after_exclusive_lock(
        &self,
    ) -> Result<(usize, usize, usize), &'static str> {
        if !self
            .exclusive_database_lock
            .as_ref()
            .is_some_and(|lock| lock.is_current())
        {
            return Err("exclusive database ownership is required");
        }
        let mut store = lock_store(self).map_err(|_| "move recovery store lock failed")?;
        let sessions = store
            .list_sessions()
            .map_err(|_| "move recovery session scan failed")?;
        let mut summary = MoveRecoverySummary::default();
        for session in sessions {
            let pending = store
                .inbox(&session.id)
                .map_err(|_| "move recovery inbox scan failed")?;
            if !pending.iter().any(|item| item.kind == InboxKind::Move) {
                continue;
            }
            let archived = store
                .session_archive_at_ms(&session.id)
                .map_err(|_| "move recovery archive lookup failed")?
                .is_some();
            let unfinished = store
                .latest_run(&session.id)
                .map_err(|_| "move recovery run lookup failed")?
                .is_some_and(|run| {
                    matches!(
                        run.status.as_str(),
                        "accepted" | "awaiting_request" | "awaiting_control" | "step_limit"
                    )
                });
            if pending.len() != 1
                || archived
                || session.staged_revert
                || unfinished
                || store
                    .has_execution_claim(&session.id)
                    .map_err(|_| "move recovery claim lookup failed")?
                || store
                    .has_unfinished_descendant_work(&session.id)
                    .map_err(|_| "move recovery descendant lookup failed")?
                || !store
                    .pending_requests(&session.id)
                    .map_err(|_| "move recovery request lookup failed")?
                    .is_empty()
            {
                summary.deferred += 1;
                continue;
            }
            let item = &pending[0];
            let Some(directory) = validated_core_destination(item) else {
                summary.invalid += 1;
                continue;
            };
            store
                .complete_control(&session.id, &item.id, Some(&directory), now_ms())
                .map_err(|_| "move recovery commit failed")?;
            summary.recovered += 1;
        }
        Ok((summary.recovered, summary.invalid, summary.deferred))
    }
}

pub(super) fn wake_pending_move(state: ServerState, session_id: String, item_id: String) {
    tokio::spawn(async move {
        // A model step may take longer than the old ten-second retry window.
        // Keep checking this exact control until it is consumed or the bounded
        // retry window expires after the active runner releases its claim.
        let deadline = Instant::now() + MOVE_WAKE_WINDOW;
        loop {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let pending = match lock_store(&state)
                .and_then(|store| store.inbox(&session_id).map_err(Into::into))
            {
                Ok(items) => items.iter().any(|item| item.id == item_id),
                Err(error) => {
                    state.publish(
                        "session.turn.failed",
                        json!({"sessionID":session_id,"message":error.message}),
                    );
                    return;
                }
            };
            if !pending {
                return;
            }
            match super::turn::schedule(&state, &session_id) {
                Ok(_) => return,
                Err(error)
                    if error.status == StatusCode::CONFLICT && error.tag == "SessionBusyError" => {}
                Err(error) => {
                    state.publish(
                        "session.turn.failed",
                        json!({"sessionID":session_id,"message":error.message}),
                    );
                    return;
                }
            }
            if Instant::now() >= deadline {
                state.publish(
                    "session.turn.failed",
                    json!({"sessionID":session_id,"message":"move remains pending; retry the turn route"}),
                );
                return;
            }
        }
    });
}
