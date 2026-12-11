//! Versioned user-carried transfer for core sessions. Imported JSON is user
//! history, never a trusted source of runtime, account, file, tool, or
//! instruction authority.

use crate::{
    core_session_view, lock_store, new_id, now_ms, ordinary_directory, parse_body, ApiError,
    LocationInput, ServerState,
};
use axum::extract::{rejection::JsonRejection, Path, Query, State};
use axum::Json;
use linden_session_store::{CoreRecordAppend, CoreRecordTranscript, CORE_RECORDS_VERSION};
use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ExportQuery {
    /// Only the current record transcript is supported.
    version: Option<u8>,
}

pub(crate) async fn export(
    State(state): State<ServerState>,
    Path(id): Path<String>,
    Query(query): Query<ExportQuery>,
) -> Result<Json<Value>, ApiError> {
    let active = state.active.lock().map_err(|_| ApiError::unavailable())?;
    if query
        .version
        .is_some_and(|version| version != CORE_RECORDS_VERSION)
    {
        return Err(ApiError::invalid("Unsupported export version"));
    }
    let data = json!(
        lock_store(&state)?.export_core_records(&id, |candidate| active.contains(candidate))?
    );
    drop(active);
    Ok(Json(json!({"data":data})))
}

fn parse_value<T: serde::de::DeserializeOwned>(value: Value) -> Result<T, ApiError> {
    serde_json::from_value(value).map_err(|_| ApiError::invalid("Invalid JSON request body"))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CoreImportInput {
    folders: Option<Vec<String>>,
    approval_mode: Option<String>,
    location: Option<LocationInput>,
    transcript: Value,
}

pub(crate) async fn import(
    State(state): State<ServerState>,
    input: Result<Json<CoreImportInput>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let input = parse_body(input)?;
    let location = input
        .location
        .map(|location| {
            ordinary_directory(&location.directory)?
                .into_os_string()
                .into_string()
                .map_err(|_| ApiError::invalid("Session directory must be valid UTF-8"))
        })
        .transpose()?;
    let target = new_id("ses_");
    let (directory, workspace, rules) = crate::workspace::new_root(
        &state,
        &target,
        input.folders.unwrap_or_default(),
        input.approval_mode.as_deref(),
        location,
    )?;
    let active = state.active.lock().map_err(|_| ApiError::unavailable())?;
    let info = lock_store(&state)?.import_core_records(
        &target,
        &directory,
        &parse_value::<CoreRecordTranscript>(input.transcript)?,
        (&workspace, &rules),
        now_ms(),
    )?;
    drop(active);
    state.publish("session.created", json!({"sessionID":info.id}));
    Ok(Json(json!({
        "data":core_session_view(&state, &*lock_store(&state)?, &info)?
    })))
}

/// Replace only a verified suffix of an idle core session with record transcript v3.
pub(crate) async fn append(
    State(state): State<ServerState>,
    Path(id): Path<String>,
    input: Result<Json<Value>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let input = parse_body(input)?;
    let input = parse_value::<CoreRecordAppend>(input)?;
    let active = state.active.lock().map_err(|_| ApiError::unavailable())?;
    let (info, changed) =
        lock_store(&state)?.append_core_records(&id, &input, now_ms(), |candidate| {
            active.contains(candidate)
        })?;
    let data = core_session_view(&state, &*lock_store(&state)?, &info)?;
    drop(active);
    if changed {
        state.publish("session.updated", json!({"sessionID":id}));
    }
    Ok(Json(json!({"data":data})))
}
