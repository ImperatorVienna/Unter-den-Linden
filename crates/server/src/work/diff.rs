//! File changes for an explicit Work session. Captures live in the engine's
//! snapshot repository, so the selected folder need not contain `.git`.

use crate::{lock_store, ApiError, ServerState};
use axum::extract::{rejection::QueryRejection, Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use linden_session_store::{is_settled, SessionInfo, SessionMode};
use serde::Deserialize;
use serde_json::json;
use std::path::PathBuf;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DiffQuery {
    from: Option<String>,
    to: Option<String>,
    context: Option<usize>,
}

fn unavailable() -> ApiError {
    ApiError::unavailable_reason("Session file diff requires complete, verifiable snapshots")
}

fn work_lease(
    state: &ServerState,
    session: &SessionInfo,
) -> Result<crate::pre_session::WorkLeasePermit, ApiError> {
    if session.mode != SessionMode::Work {
        return Err(ApiError::unavailable_reason(
            "Session file diff requires a work session",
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

fn valid_message_id(id: &str) -> bool {
    id.starts_with("msg_")
        && id.len() <= 128
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}

fn missing_anchor(session_id: &str, message_id: &str) -> Response {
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

pub(crate) async fn get(
    State(state): State<ServerState>,
    Path(session_id): Path<String>,
    query: Result<Query<DiffQuery>, QueryRejection>,
) -> Result<Response, ApiError> {
    let Query(query) = query.map_err(|_| ApiError::invalid("Invalid session diff query"))?;
    if query
        .from
        .as_deref()
        .is_some_and(|id| !valid_message_id(id))
        || query.to.as_deref().is_some_and(|id| !valid_message_id(id))
    {
        return Err(ApiError::invalid("Invalid session diff message ID"));
    }
    if query.context.is_some_and(|value| value > 2_147_483_647) {
        return Err(ApiError::invalid("Invalid session diff context"));
    }
    // The trusted host's root callback may read the session store. Acquire its
    // exact lease before taking the active -> store locks used by turn admission.
    let info = lock_store(&state)?
        .get_session(&session_id)?
        .ok_or_else(|| ApiError::session_not_found(session_id.clone()))?;
    let _lease = work_lease(&state, &info)?;
    let active = state.active.lock().map_err(|_| unavailable())?;
    let store = lock_store(&state).map_err(|_| unavailable())?;
    if store.get_session(&session_id).map_err(|_| unavailable())? != Some(info.clone())
        || active.contains(&session_id)
        || info.staged_revert
        || store
            .has_execution_claim(&session_id)
            .map_err(|_| unavailable())?
        || !store
            .inbox(&session_id)
            .map_err(|_| unavailable())?
            .is_empty()
        || !store
            .pending_requests(&session_id)
            .map_err(|_| unavailable())?
            .is_empty()
        || store
            .pending_git_snapshot(&session_id)
            .map_err(|_| unavailable())?
            .is_some()
    {
        return Err(unavailable());
    }
    let messages = store.messages(&session_id).map_err(|_| unavailable())?;
    if messages.is_empty() {
        if let Some(id) = query.from.as_deref().or(query.to.as_deref()) {
            return Ok(missing_anchor(&session_id, id));
        }
        if store
            .latest_git_snapshot(&session_id)
            .map_err(|_| unavailable())?
            .is_some()
        {
            return Err(unavailable());
        }
        return Ok(Json(json!({"data":[]})).into_response());
    }
    let users = messages
        .iter()
        .filter(|message| message.kind == "user")
        .collect::<Vec<_>>();
    let resolve = |id: &str| -> Result<usize, Box<Response>> {
        let message = messages
            .iter()
            .find(|message| message.id == id)
            .ok_or_else(|| Box::new(missing_anchor(&session_id, id)))?;
        if message.kind != "user" {
            return Err(Box::new(
                (
                    StatusCode::BAD_REQUEST,
                    Json(json!({
                        "_tag":"InvalidRequestError",
                        "message":"Session diff anchor is not a user message",
                    })),
                )
                    .into_response(),
            ));
        }
        users
            .iter()
            .position(|user| user.id == id)
            .ok_or_else(|| Box::new(missing_anchor(&session_id, id)))
    };
    let first = match query.from.as_deref() {
        Some(id) => match resolve(id) {
            Ok(index) => index,
            Err(response) => return Ok(*response),
        },
        None => users.len().checked_sub(1).ok_or_else(unavailable)?,
    };
    let last = match query.to.as_deref() {
        Some(id) => match resolve(id) {
            Ok(index) => index,
            Err(response) => return Ok(*response),
        },
        None => first,
    };
    if last < first {
        return Err(ApiError::invalid("Session diff end precedes its start"));
    }
    let end_seq = users.get(last + 1).map_or(i64::MAX, |message| message.seq);
    if messages.iter().any(|message| {
        message.seq >= users[first].seq
            && message.seq < end_seq
            && (message.kind == "location-switched" || !is_settled(&message.kind, &message.body))
    }) {
        return Err(unavailable());
    }
    let records = users[first..=last]
        .iter()
        .map(|message| {
            store
                .git_snapshot(&session_id, &message.id)
                .map_err(|_| unavailable())?
                .ok_or_else(unavailable)
        })
        .collect::<Result<Vec<_>, _>>()?;
    drop(store);
    drop(active);

    let mut before = None;
    let mut after = None;
    for (message, record) in users[first..=last].iter().zip(&records) {
        if record.directory != info.directory {
            return Err(unavailable());
        }
        let start: crate::work::git_snapshot::Snapshot =
            serde_json::from_value(record.before.clone()).map_err(|_| unavailable())?;
        let end: crate::work::git_snapshot::Snapshot =
            serde_json::from_value(record.after.clone().ok_or_else(unavailable)?)
                .map_err(|_| unavailable())?;
        if !start.same_location(&end) {
            return Err(unavailable());
        }
        start
            .verify_pinned(&record.directory, &session_id, &message.id, "before")
            .map_err(|_| unavailable())?;
        end.verify_pinned(&record.directory, &session_id, &message.id, "after")
            .map_err(|_| unavailable())?;
        if before.is_none() {
            before = Some(start);
        }
        after = Some(end);
    }
    let files = crate::work::git_snapshot::diff(
        &before.ok_or_else(unavailable)?,
        &after.ok_or_else(unavailable)?,
        query.context,
    )
    .map_err(|_| unavailable())?;
    let body = json!({"data":files});
    if serde_json::to_vec(&body).map_err(|_| unavailable())?.len() > 10_000_000 {
        return Err(unavailable());
    }
    // The lease remains held through Git reads. Also reject an intervening
    // history edit, move, or fresh run before returning the stored projection.
    if state
        .prompt_attachment_roots
        .as_ref()
        .is_none_or(|allowed| {
            !allowed(&info)
                .iter()
                .any(|path| path == &PathBuf::from(&info.directory))
        })
    {
        return Err(unavailable());
    }
    let active = state.active.lock().map_err(|_| unavailable())?;
    let store = lock_store(&state).map_err(|_| unavailable())?;
    if active.contains(&session_id)
        || store.get_session(&session_id).map_err(|_| unavailable())? != Some(info.clone())
        || store
            .has_execution_claim(&session_id)
            .map_err(|_| unavailable())?
        || !store
            .inbox(&session_id)
            .map_err(|_| unavailable())?
            .is_empty()
        || !store
            .pending_requests(&session_id)
            .map_err(|_| unavailable())?
            .is_empty()
        || store
            .pending_git_snapshot(&session_id)
            .map_err(|_| unavailable())?
            .is_some()
        || store.messages(&session_id).map_err(|_| unavailable())? != messages
    {
        return Err(unavailable());
    }
    for (message, record) in users[first..=last].iter().zip(&records) {
        let current = store
            .git_snapshot(&session_id, &message.id)
            .map_err(|_| unavailable())?
            .ok_or_else(unavailable)?;
        if current.message_id != record.message_id
            || current.directory != record.directory
            || current.before != record.before
            || current.after != record.after
        {
            return Err(unavailable());
        }
    }
    Ok(Json(body).into_response())
}
