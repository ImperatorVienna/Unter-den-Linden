//! The user's memories for a host's interface and account sync: list, add,
//! change, remove, split pasted text into memories, import them all at once
//! (all or none), and export them as Markdown. The same store the model's
//! memory tools write.

use super::{now_ms, parse_body, ApiError, ServerState};
use axum::extract::{rejection::JsonRejection, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use linden_feature_memory::{
    memory_markdown, parse_memories, MemoryAction, MemoryCandidate, MemoryError, MemoryItem,
    MemoryStore, MemoryView, SplitMode,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;

/// Pasted text to split, at most this many bytes.
const MAX_IMPORT_TEXT: usize = 1 << 20;

fn store(state: &ServerState) -> Result<Arc<MemoryStore>, ApiError> {
    state
        .memory
        .clone()
        .ok_or_else(|| ApiError::unavailable_reason("No memory folder is configured"))
}

fn failure(error: MemoryError) -> ApiError {
    let status = match error {
        MemoryError::Text | MemoryError::Title | MemoryError::Limit | MemoryError::InvalidInput => {
            StatusCode::BAD_REQUEST
        }
        MemoryError::NotFound => StatusCode::NOT_FOUND,
        MemoryError::Config | MemoryError::Io(_) => StatusCode::SERVICE_UNAVAILABLE,
    };
    ApiError {
        status,
        tag: "MemoryError",
        message: error.code(),
        id: None,
    }
}

fn view(view: MemoryView) -> Json<Value> {
    Json(json!({"data": view.data, "limits": view.limits}))
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, MemoryError> + Send + 'static,
) -> Result<T, ApiError> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|_| ApiError::unavailable_reason("Memory store failed"))?
        .map_err(failure)
}

pub(super) async fn list(State(state): State<ServerState>) -> Result<Json<Value>, ApiError> {
    let store = store(&state)?;
    blocking(move || store.list()).await.map(view)
}

/// `{"action": "add" | "update" | "remove" | "import", ...}`.
pub(super) async fn change(
    State(state): State<ServerState>,
    input: Result<Json<MemoryAction>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let action = parse_body(input)?;
    let store = store(&state)?;
    blocking(move || store.action(action, now_ms()))
        .await
        .map(view)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SyncInput {
    id: String,
    /// The memory as it is on the account, or null when it was removed.
    entry: Option<MemoryItem>,
}

/// Account sync: keeps a remote memory's ID and times.
pub(super) async fn sync(
    State(state): State<ServerState>,
    input: Result<Json<SyncInput>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let input = parse_body(input)?;
    if input.id.is_empty()
        || input
            .entry
            .as_ref()
            .is_some_and(|entry| entry.id != input.id)
    {
        return Err(ApiError::invalid("Invalid memory sync"));
    }
    let store = store(&state)?;
    blocking(move || store.synced(&input.id, input.entry))
        .await
        .map(view)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PreviewInput {
    text: String,
    /// `auto` (default), `headings`, `list`, `paragraphs` or `lines`.
    mode: Option<String>,
}

/// Splits pasted text into memories without saving anything.
pub(super) async fn import_preview(
    input: Result<Json<PreviewInput>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let input = parse_body(input)?;
    if input.text.len() > MAX_IMPORT_TEXT {
        return Err(ApiError::invalid("The text is too long to import"));
    }
    let mode = match input.mode.as_deref() {
        None | Some("auto") => SplitMode::Auto,
        Some("headings") => SplitMode::Headings,
        Some("list") => SplitMode::List,
        Some("paragraphs") => SplitMode::Paragraphs,
        Some("lines") => SplitMode::Lines,
        Some(_) => return Err(ApiError::invalid("Unknown split mode")),
    };
    let parsed = parse_memories(&input.text, mode);
    Ok(Json(json!({"mode": parsed.mode, "items": parsed.items})))
}

/// The memories as Markdown, one item per memory.
pub(super) async fn export(State(state): State<ServerState>) -> Result<Response, ApiError> {
    let store = store(&state)?;
    let listed = blocking(move || store.list()).await?;
    let items = listed
        .data
        .into_iter()
        .map(|item| MemoryCandidate {
            title: item.label,
            text: item.item.text,
        })
        .collect::<Vec<_>>();
    let text = memory_markdown(&items, chrono::Local::now().naive_local());
    Ok((
        [(header::CONTENT_TYPE, "text/markdown; charset=utf-8")],
        text,
    )
        .into_response())
}
