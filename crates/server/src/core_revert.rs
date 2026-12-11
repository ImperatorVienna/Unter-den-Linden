//! Staged core-session rewind. History-only rewind is available in chat and
//! work; work file rewind uses engine-owned snapshots and an exact host lease.
//! File rewind is a coding feature: builds without `coding` refuse it.

use super::{lock_store, now_ms, parse_body, ApiError, ServerState};
#[cfg(feature = "coding")]
use crate::work::git_snapshot::{self, Snapshot};
use axum::extract::{rejection::JsonRejection, Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use linden_session_store::{CoreFileRevertState, SessionInfo, SessionMode};
use serde::Deserialize;
use serde_json::{json, Value};
use std::path::PathBuf;

/// A build without the `coding` feature keeps conversation rewind but cannot restore files with it.
#[cfg(not(feature = "coding"))]
const NO_FILE_REWIND: ApiError =
    ApiError::unavailable_reason("File rewind is not part of this build");

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct StageInput {
    #[serde(rename = "messageID")]
    message_id: String,
    files: Option<bool>,
}

fn active_gate<'a>(
    state: &'a ServerState,
    session_id: &str,
) -> Result<std::sync::MutexGuard<'a, std::collections::HashSet<String>>, ApiError> {
    let active = state.active.lock().map_err(|_| ApiError::unavailable())?;
    if active.contains(session_id) {
        return Err(ApiError {
            status: StatusCode::CONFLICT,
            tag: "SessionBusyError",
            message: "Session is busy",
            id: Some(session_id.to_owned()),
        });
    }
    Ok(active)
}

fn file_lease(
    state: &ServerState,
    session: &SessionInfo,
) -> Result<super::pre_session::WorkLeasePermit, ApiError> {
    if session.mode != SessionMode::Work {
        return Err(ApiError::unavailable_reason(
            "File rewind requires a work session",
        ));
    }
    let root = PathBuf::from(&session.directory);
    if !state
        .prompt_attachment_roots
        .as_ref()
        .is_some_and(|allowed| allowed(session).iter().any(|path| path == &root))
    {
        return Err(ApiError::unavailable_reason(
            "Work directory authorization is unavailable",
        ));
    }
    let grants = state
        .pre_session_work_grants
        .as_ref()
        .ok_or_else(|| ApiError::unavailable_reason("Work directory lease is unavailable"))?;
    let id = grants
        .current_grant(&root)
        .ok_or_else(|| ApiError::unavailable_reason("Work directory lease is unavailable"))?;
    grants
        .acquire_exact(&root, id)
        .ok_or_else(|| ApiError::unavailable_reason("Work directory lease changed"))
}

fn missing_message(session_id: &str, message_id: &str) -> Response {
    (
        StatusCode::NOT_FOUND,
        Json(json!({
            "_tag":"MessageNotFoundError",
            "sessionID":session_id,
            "messageID":message_id,
            "message":"Message not found",
        })),
    )
        .into_response()
}

#[cfg(feature = "coding")]
fn file_snapshots(
    store: &linden_session_store::SessionStore,
    session: &SessionInfo,
    boundary_id: &str,
) -> Result<(Snapshot, Snapshot), ApiError> {
    let history = store.messages(&session.id)?;
    let index = history
        .iter()
        .position(|item| item.id == boundary_id)
        .ok_or_else(|| ApiError::unavailable_reason("File rewind boundary disappeared"))?;
    if history[index].kind != "user" {
        return Err(ApiError::invalid(
            "File rewind boundary must be a user message",
        ));
    }
    let mut boundary = None;
    let mut latest = None;
    for message in history[index..].iter().filter(|item| item.kind == "user") {
        let record = store
            .git_snapshot(&session.id, &message.id)?
            .ok_or_else(|| ApiError::unavailable_reason("File rewind turn snapshot missing"))?;
        if record.directory != session.directory {
            return Err(ApiError::unavailable_reason(
                "File rewind turn directory changed",
            ));
        }
        let before: Snapshot = serde_json::from_value(record.before)
            .map_err(|_| ApiError::unavailable_reason("File rewind snapshot invalid"))?;
        let after: Snapshot = serde_json::from_value(
            record
                .after
                .ok_or_else(|| ApiError::unavailable_reason("File rewind snapshot incomplete"))?,
        )
        .map_err(|_| ApiError::unavailable_reason("File rewind snapshot invalid"))?;
        if !before.same_location(&after) {
            return Err(ApiError::unavailable_reason(
                "File rewind snapshot locations differ",
            ));
        }
        before
            .verify_pinned(&record.directory, &session.id, &message.id, "before")
            .map_err(|_| ApiError::unavailable_reason("File rewind before snapshot unavailable"))?;
        after
            .verify_pinned(&record.directory, &session.id, &message.id, "after")
            .map_err(|_| ApiError::unavailable_reason("File rewind after snapshot unavailable"))?;
        if boundary.is_none() {
            boundary = Some(before);
        }
        latest = Some(after);
    }
    let boundary =
        boundary.ok_or_else(|| ApiError::unavailable_reason("File rewind boundary missing"))?;
    let latest = latest
        .ok_or_else(|| ApiError::unavailable_reason("File rewind latest snapshot missing"))?;
    if !boundary.same_location(&latest) {
        return Err(ApiError::unavailable_reason(
            "File rewind spans different work directories",
        ));
    }
    Ok((boundary, latest))
}

#[cfg(feature = "coding")]
fn checked_staged_snapshots(
    store: &linden_session_store::SessionStore,
    session: &SessionInfo,
    staged: &CoreFileRevertState,
) -> Result<(Snapshot, Snapshot), ApiError> {
    let (target, latest) = file_snapshots(store, session, &staged.message_id)?;
    let clear: Snapshot = serde_json::from_value(staged.clear.clone())
        .map_err(|_| ApiError::unavailable_reason("File rewind source snapshot invalid"))?;
    let stored_target: Snapshot = serde_json::from_value(staged.target.clone())
        .map_err(|_| ApiError::unavailable_reason("File rewind target snapshot invalid"))?;
    if !target.same_state(&stored_target) || !latest.same_state(&clear) {
        return Err(ApiError::unavailable_reason(
            "File rewind staged snapshots no longer match history",
        ));
    }
    let changed = clear
        .changed_files(&stored_target)
        .map_err(|_| ApiError::unavailable_reason("File rewind locations differ"))?;
    if changed != staged.files {
        return Err(ApiError::unavailable_reason(
            "File rewind staged file list is inconsistent",
        ));
    }
    Ok((clear, stored_target))
}

/// Stages a rewind that also restores the work folder to the boundary turn's snapshot.
#[cfg(feature = "coding")]
fn stage_files(
    store: &mut linden_session_store::SessionStore,
    info: &SessionInfo,
    message_id: &str,
) -> Result<Vec<String>, ApiError> {
    let (target, latest) = file_snapshots(store, info, message_id)?;
    let current = git_snapshot::capture(&info.directory, None)
        .map_err(|_| ApiError::unavailable_reason("Work folder snapshot unavailable"))?
        .ok_or_else(|| ApiError::unavailable_reason("Work folder snapshot unavailable"))?;
    if !current.same_state(&latest) {
        return Err(ApiError::unavailable_reason(
            "Work folder changed after the last completed turn",
        ));
    }
    let files = current
        .changed_files(&target)
        .map_err(|_| ApiError::unavailable_reason("File rewind locations differ"))?;
    git_snapshot::preflight_restore_layout(&current, &target)
        .map_err(|_| ApiError::unavailable_reason("File rewind layout is unsafe"))?;
    let staged = CoreFileRevertState {
        message_id: message_id.to_owned(),
        files: files.clone(),
        clear: serde_json::to_value(&current).map_err(|_| ApiError::unavailable())?,
        target: serde_json::to_value(&target).map_err(|_| ApiError::unavailable())?,
    };
    store.stage_core_file_revert(&info.id, &staged, now_ms())?;
    if git_snapshot::restore_staged_rewind(&current, &target, true).is_err() {
        // The durable marker remains. GET/DELETE/commit can recover once
        // the disk is again demonstrably one of the two saved states.
        return Err(ApiError::unavailable_reason(
            "File rewind restoration failed; staged state retained for recovery",
        ));
    }
    Ok(files)
}

#[cfg(not(feature = "coding"))]
fn stage_files(
    _: &mut linden_session_store::SessionStore,
    _: &SessionInfo,
    _: &str,
) -> Result<Vec<String>, ApiError> {
    Err(NO_FILE_REWIND)
}

/// Puts the work folder of a staged file rewind back to its original state (`restore == false`) or to the boundary.
#[cfg(feature = "coding")]
fn settle_files(
    store: &linden_session_store::SessionStore,
    info: &SessionInfo,
    staged: &CoreFileRevertState,
    restore: bool,
) -> Result<(), ApiError> {
    let (clear, target) = checked_staged_snapshots(store, info, staged)?;
    git_snapshot::restore_staged_rewind(&clear, &target, restore).map_err(|_| {
        ApiError::unavailable_reason(if restore {
            "File rewind restoration failed; staged state retained"
        } else {
            "File rewind cancellation failed; staged state retained"
        })
    })
}

#[cfg(not(feature = "coding"))]
fn settle_files(
    _: &linden_session_store::SessionStore,
    _: &SessionInfo,
    _: &CoreFileRevertState,
    _: bool,
) -> Result<(), ApiError> {
    Err(NO_FILE_REWIND)
}

pub(super) async fn stage(
    State(state): State<ServerState>,
    Path(session_id): Path<String>,
    input: Result<Json<StageInput>, JsonRejection>,
) -> Result<Response, ApiError> {
    let input = parse_body(input)?;
    if !input.message_id.starts_with("msg_") {
        return Err(ApiError::invalid("Invalid revert boundary message ID"));
    }
    // A missing choice must never turn a history-only action into a file
    // restore. Both modes require an explicit decision from the host.
    let Some(restore_files) = input.files else {
        return Err(ApiError::unavailable_reason(
            "Choose files=true or files=false for core rewind",
        ));
    };
    let info = lock_store(&state)?
        .get_session(&session_id)?
        .ok_or_else(|| ApiError::session_not_found(session_id.clone()))?;
    // The host callback may read the store. Acquire its exact work lease before
    // taking the active -> store locks used by turn admission.
    // Refused before any lease or lock in a build without file rewind.
    #[cfg(not(feature = "coding"))]
    if restore_files {
        return Err(NO_FILE_REWIND);
    }
    let _lease = if restore_files {
        Some(file_lease(&state, &info)?)
    } else {
        None
    };
    let active = active_gate(&state, &session_id)?;
    let mut store = lock_store(&state)?;
    if store.get_session(&session_id)? != Some(info.clone()) {
        return Err(ApiError::unavailable_reason(
            "Session changed while acquiring file rewind authorization",
        ));
    }
    let history = store.messages(&session_id)?;
    if !history.iter().any(|item| item.id == input.message_id) {
        return Ok(missing_message(&session_id, &input.message_id));
    }
    let files = if restore_files {
        stage_files(&mut store, &info, &input.message_id)?
    } else {
        store.stage_core_revert(&session_id, &input.message_id, now_ms())?;
        Vec::new()
    };
    drop(store);
    drop(active);
    let public_files = files
        .iter()
        .map(|file| json!({"file":file}))
        .collect::<Vec<_>>();
    let revert = json!({"messageID":input.message_id,"files":public_files});
    state.publish(
        "session.revert.staged",
        json!({"sessionID":session_id,"revert":revert}),
    );
    Ok(Json(json!({"data":revert})).into_response())
}

pub(super) async fn get(
    State(state): State<ServerState>,
    Path(session_id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let store = lock_store(&state)?;
    let boundary = store.core_revert_boundary(&session_id)?;
    let file = store.core_file_revert_state(&session_id)?;
    Ok(Json(json!({
        "data":boundary.map(|message_id| json!({
            "messageID":message_id,
            "files":file.map_or_else(Vec::new, |state| state.files.into_iter()
                .map(|file| json!({"file":file})).collect::<Vec<_>>())
        }))
    })))
}

pub(super) async fn clear(
    State(state): State<ServerState>,
    Path(session_id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let (info, file) = {
        let store = lock_store(&state)?;
        let info = store
            .get_session(&session_id)?
            .ok_or_else(|| ApiError::session_not_found(session_id.clone()))?;
        let file = store.core_file_revert_state(&session_id)?;
        (info, file)
    };
    let _lease = if file.is_some() {
        Some(file_lease(&state, &info)?)
    } else {
        None
    };
    let active = active_gate(&state, &session_id)?;
    let mut store = lock_store(&state)?;
    if store.get_session(&session_id)? != Some(info.clone())
        || store.core_file_revert_state(&session_id)? != file
    {
        return Err(ApiError::unavailable_reason(
            "Session changed while acquiring file rewind authorization",
        ));
    }
    let cleared = if let Some(staged) = file {
        settle_files(&store, &info, &staged, false)?;
        store.clear_core_file_revert(&session_id, now_ms())?
    } else {
        store.clear_core_revert(&session_id, now_ms())?
    };
    drop(store);
    drop(active);
    if cleared {
        state.publish("session.revert.cleared", json!({"sessionID":session_id}));
    }
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn commit(
    State(state): State<ServerState>,
    Path(session_id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let (info, file) = {
        let store = lock_store(&state)?;
        let info = store
            .get_session(&session_id)?
            .ok_or_else(|| ApiError::session_not_found(session_id.clone()))?;
        let file = store.core_file_revert_state(&session_id)?;
        (info, file)
    };
    let _lease = if file.is_some() {
        Some(file_lease(&state, &info)?)
    } else {
        None
    };
    let active = active_gate(&state, &session_id)?;
    let mut store = lock_store(&state)?;
    if store.get_session(&session_id)? != Some(info.clone())
        || store.core_file_revert_state(&session_id)? != file
    {
        return Err(ApiError::unavailable_reason(
            "Session changed while acquiring file rewind authorization",
        ));
    }
    let boundary = if let Some(staged) = file {
        settle_files(&store, &info, &staged, true)?;
        store.commit_core_file_revert(&session_id, now_ms())?
    } else {
        store.commit_core_revert(&session_id, now_ms())?
    };
    drop(store);
    drop(active);
    if let Some(boundary) = boundary {
        state.publish(
            "session.revert.committed",
            json!({"sessionID":session_id,"to":boundary}),
        );
    }
    Ok(StatusCode::NO_CONTENT)
}
