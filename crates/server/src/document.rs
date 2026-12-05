//! Native HTTP entry point for the independent document parser.

use super::ServerState;
use axum::extract::{rejection::JsonRejection, Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use linden_feature_document::FILE_LIMIT;
use serde_json::{json, Value};
use tokio::task;

pub(super) const MAX_BODY_BYTES: usize = FILE_LIMIT.div_ceil(3) * 4 + 16_384;

pub(super) async fn call(
    State(state): State<ServerState>,
    Path(method): Path<String>,
    body: Result<Json<Value>, JsonRejection>,
) -> Response {
    let Ok(Json(input)) = body else {
        return error("invalid-request");
    };
    let service = state.document.clone();
    match task::spawn_blocking(move || service.call(&method, input)).await {
        Ok(Ok(output)) => Json(output).into_response(),
        Ok(Err(cause)) => error(cause.code()),
        Err(_) => error("document-failed"),
    }
}

fn error(code: &str) -> Response {
    let status = match code {
        "method-not-found" => StatusCode::NOT_FOUND,
        "duplicate-task" | "cancelled" => StatusCode::CONFLICT,
        _ => StatusCode::BAD_REQUEST,
    };
    (status, Json(json!({"error":{"message":code}}))).into_response()
}
