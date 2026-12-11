use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use base64::Engine;
use linden_server::{router, ServerState};
use linden_session_store::SessionStore;
use serde_json::{json, Value};
use tower::ServiceExt;

async fn call(method: &str, input: Value, authorized: bool) -> (StatusCode, Value) {
    let credential = base64::engine::general_purpose::STANDARD.encode("linden:test-only-password");
    let mut request = Request::builder()
        .method(Method::POST)
        .uri(format!("/api/linden/office/{method}"))
        .header(header::CONTENT_TYPE, "application/json");
    if authorized {
        request = request.header(header::AUTHORIZATION, format!("Basic {credential}"));
    }
    let response = router(
        ServerState::new(
            SessionStore::in_memory().unwrap(),
            "test-only-password".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap(),
    )
    .oneshot(request.body(Body::from(input.to_string())).unwrap())
    .await
    .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 70_000_000).await.unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

#[tokio::test]
async fn authenticated_byte_api_creates_edits_and_converts() {
    let (status, _) = call(
        "create",
        json!({"format":"docx","markdown":"Before"}),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    for format in ["docx", "xlsx", "pptx"] {
        let (status, created) =
            call("create", json!({"format":format,"markdown":"Before"}), true).await;
        assert_eq!(status, StatusCode::OK, "{format}: {created}");
        let original = created["base64"].as_str().unwrap();
        assert!(base64::engine::general_purpose::STANDARD
            .decode(original)
            .unwrap()
            .starts_with(b"PK"));
        let operations = if format == "xlsx" {
            json!([{"kind":"set_cell","sheet":0,"reference":"A1","value":"After"}])
        } else {
            json!([{"kind":"replace_text","find":"Before","replace":"After"}])
        };
        let (status, edited) = call(
            "edit",
            json!({"format":format,"base64":original,"operations":operations}),
            true,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{format}: {edited}");
        assert!(edited["changed"].as_u64().unwrap() >= 1);
        assert!(base64::engine::general_purpose::STANDARD
            .decode(edited["base64"].as_str().unwrap())
            .unwrap()
            .starts_with(b"PK"));
    }

    for (name, format, output) in [
        ("word97.doc", "doc", "docx"),
        ("budget.xls", "xls", "xlsx"),
        ("slides.ppt", "ppt", "pptx"),
    ] {
        let bytes = std::fs::read(format!(
            "{}/../features/document/tests/fixtures/{name}",
            env!("CARGO_MANIFEST_DIR")
        ))
        .unwrap();
        let (status, converted) = call("convert", json!({"format":format,"base64":base64::engine::general_purpose::STANDARD.encode(bytes)}), true).await;
        assert_eq!(status, StatusCode::OK, "{format}: {converted}");
        assert_eq!(converted["format"], output);
        assert!(base64::engine::general_purpose::STANDARD
            .decode(converted["base64"].as_str().unwrap())
            .unwrap()
            .starts_with(b"PK"));
    }

    let (status, missing) = call("missing", json!({}), true).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(missing["error"]["message"], "method-not-found");
}
