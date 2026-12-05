//! Authenticated byte interface for the Office library linked into the core.

use axum::extract::{rejection::JsonRejection, Path};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::{json, Value};

pub(super) const MAX_BODY_BYTES: usize = 50_000_000usize.div_ceil(3) * 4 + 16_384;

pub(super) async fn call(
    Path(method): Path<String>,
    body: Result<Json<Value>, JsonRejection>,
) -> Response {
    let Ok(Json(input)) = body else {
        return error("invalid-request");
    };
    match tokio::task::spawn_blocking(move || linden_feature_document::office_call(&method, input))
        .await
    {
        Ok(Ok(result)) => Json(result).into_response(),
        Ok(Err(cause)) => error(cause.code()),
        Err(_) => error("office-failed"),
    }
}

fn error(code: &str) -> Response {
    let status = match code {
        "method-not-found" => StatusCode::NOT_FOUND,
        _ => StatusCode::BAD_REQUEST,
    };
    (status, Json(json!({"error": {"message": code}}))).into_response()
}
