//! Durable API-managed instruction entries for classified core sessions.
//! Writes change the source catalog; the next model step observes the change.

use super::{lock_store, now_ms, parse_body, turn, ApiError, ServerState};
use axum::extract::{rejection::JsonRejection, Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use linden_session_store::{SessionMode, SessionStore, StoreError};
use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PutEntryInput {
    // A JSON null is an active value. This field must be present.
    value: Value,
}

fn require_core_entry_session(
    state: &ServerState,
    store: &SessionStore,
    session_id: &str,
) -> Result<(), ApiError> {
    let session = store
        .get_session(session_id)?
        .ok_or_else(|| ApiError::session_not_found(session_id.to_owned()))?;
    if !matches!(session.mode, SessionMode::Chat | SessionMode::Work) {
        return Err(ApiError::unavailable_reason(
            "Instruction entries require a classified core session",
        ));
    }
    if session.mode == SessionMode::Work && !turn::has_core_work_lease(state, &session) {
        return Err(ApiError::unavailable_reason(
            "Work directory lease is unavailable",
        ));
    }
    Ok(())
}

pub(super) async fn list(
    State(state): State<ServerState>,
    Path(session_id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let store = lock_store(&state)?;
    require_core_entry_session(&state, &store, &session_id)?;
    let entries = store.list_instruction_entries(&session_id)?;
    Ok(Json(json!({ "data": entries })))
}

pub(super) async fn put(
    State(state): State<ServerState>,
    Path((session_id, key)): Path<(String, String)>,
    input: Result<Json<PutEntryInput>, JsonRejection>,
) -> Result<Response, ApiError> {
    let input = parse_body(input)?;
    let mut store = lock_store(&state)?;
    require_core_entry_session(&state, &store, &session_id)?;
    match store.put_instruction_entry(&session_id, &key, &input.value, now_ms()) {
        Ok(_) => Ok(StatusCode::NO_CONTENT.into_response()),
        Err(StoreError::InstructionEntryValueTooLarge {
            actual_bytes,
            max_bytes,
        }) => Ok((
            StatusCode::PAYLOAD_TOO_LARGE,
            Json(json!({
                "_tag": "InstructionEntryValueTooLargeError",
                "actualBytes": actual_bytes,
                "maxBytes": max_bytes,
                "message": format!(
                    "Instruction entry value is {actual_bytes} bytes; the limit is {max_bytes} bytes"
                ),
            })),
        )
            .into_response()),
        Err(error) => Err(error.into()),
    }
}

pub(super) async fn remove(
    State(state): State<ServerState>,
    Path((session_id, key)): Path<(String, String)>,
) -> Result<StatusCode, ApiError> {
    let mut store = lock_store(&state)?;
    require_core_entry_session(&state, &store, &session_id)?;
    store.remove_instruction_entry(&session_id, &key, now_ms())?;
    Ok(StatusCode::NO_CONTENT)
}
