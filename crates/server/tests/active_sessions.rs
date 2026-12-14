use axum::body::{to_bytes, Body};
use axum::http::{header, Request, StatusCode};
use base64::Engine;
use linden_server::{router, ServerState};
use linden_session_store::{CreateSession, NewRequest, SessionStore};
use linden_tool_api::RequestKind;
use serde_json::{json, Value};
use tower::ServiceExt;

#[tokio::test]
async fn parked_native_question_is_active_but_standalone_request_is_not() {
    let mut store = SessionStore::in_memory().unwrap();
    for id in ["ses_native", "ses_standalone"] {
        store
            .create_session(CreateSession {
                id: id.into(),
                parent_id: None,
                directory: Some("/tmp/fake-project".into()),
                title: None,
                permissions: None,
                metadata: None,
                now_ms: 1,
            })
            .unwrap();
    }
    store
        .record_request(NewRequest {
            id: "req:native".into(),
            session_id: "ses_native".into(),
            kind: RequestKind::Question,
            payload: json!({"tool_call":{"id":"call_1","name":"question"}}),
            now_ms: 2,
        })
        .unwrap();
    store
        .record_request(NewRequest {
            id: "frm_standalone".into(),
            session_id: "ses_standalone".into(),
            kind: RequestKind::Question,
            payload: json!({"title":"Independent form"}),
            now_ms: 2,
        })
        .unwrap();
    let app = router(
        ServerState::new(store, "test-password".into(), "http://127.0.0.1:0".into()).unwrap(),
    );
    let credential = base64::engine::general_purpose::STANDARD.encode("linden:test-password");
    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/linden/session?active=1")
                .header(header::AUTHORIZATION, format!("Basic {credential}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    let sessions = body["data"].as_array().unwrap();
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0]["id"], "ses_native");
}
