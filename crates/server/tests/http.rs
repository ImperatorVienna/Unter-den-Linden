use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use base64::Engine;
use futures_util::StreamExt;
use linden_server::{router, ServerState};
use linden_session_store::SessionStore;
use serde_json::{json, Value};
use tower::ServiceExt;

fn app() -> axum::Router {
    router(
        ServerState::new(
            SessionStore::in_memory().unwrap(),
            "test-only-password".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap(),
    )
}

fn request(method: Method, path: &str, body: Option<Value>, authorized: bool) -> Request<Body> {
    let payload = body.map(|value| value.to_string()).unwrap_or_default();
    let mut builder = Request::builder().method(method).uri(path);
    if authorized {
        let credential =
            base64::engine::general_purpose::STANDARD.encode("linden:test-only-password");
        builder = builder.header(header::AUTHORIZATION, format!("Basic {credential}"));
    }
    if !payload.is_empty() {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
    }
    builder.body(Body::from(payload)).unwrap()
}

async fn json_response(app: axum::Router, request: Request<Body>) -> (StatusCode, Value) {
    let response = app.oneshot(request).await.unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 128 * 1024).await.unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

#[tokio::test]
async fn auth_and_native_capability_boundary() {
    let app = app();
    let response = app
        .clone()
        .oneshot(request(Method::GET, "/api/linden/info", None, false))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(
        response.headers()[header::WWW_AUTHENTICATE],
        "Basic realm=\"Secure Area\""
    );

    let (status, info) = json_response(
        app.clone(),
        request(Method::GET, "/api/linden/info", None, true),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(info["paths"]["tmp"].is_string());
    assert_eq!(info["urls"][0], "http://127.0.0.1:0");

    let (status, unauthorized_active) = json_response(
        app.clone(),
        request(Method::GET, "/api/linden/session?active=1", None, false),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(unauthorized_active["_tag"], "UnauthorizedError");
    let (status, active) = json_response(
        app.clone(),
        request(Method::GET, "/api/linden/session?active=1", None, true),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(active, json!({"data":[]}));

    let (status, listed) = json_response(
        app.clone(),
        request(Method::GET, "/api/linden/session", None, true),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(listed, json!({"data":[]}));
    let (status, missing_session) = json_response(
        app.clone(),
        request(
            Method::GET,
            "/api/linden/session/ses_unavailable",
            None,
            true,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(missing_session["_tag"], "SessionNotFoundError");
    for (method, body) in [(Method::PATCH, Some(json!({}))), (Method::DELETE, None)] {
        let path = "/api/linden/session/ses_unavailable";
        let (status, missing) = json_response(app.clone(), request(method, path, body, true)).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{path}");
        assert_eq!(missing["_tag"], "SessionNotFoundError", "{path}");
    }

    let (status, missing) =
        json_response(app, request(Method::GET, "/api/unknown", None, true)).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(missing["_tag"], "NotFoundError");
}

#[tokio::test]
async fn session_and_inbox_are_durable_store_operations_not_fake_model_runs() {
    let app = app();
    let input = json!({
        "id": "ses_test",

        "location": { "directory": "/tmp/linden-server-test" },
        "title": "test"
    });
    let (status, created) = json_response(
        app.clone(),
        request(Method::POST, "/api/linden/session", Some(input), true),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(created["data"]["id"], "ses_test");
    assert_eq!(created["data"]["directory"], "/tmp/linden-server-test");

    let (status, found) = json_response(
        app.clone(),
        request(Method::GET, "/api/linden/session/ses_test", None, true),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(found["data"]["title"], "test");

    let (status, list) = json_response(
        app.clone(),
        request(Method::GET, "/api/linden/session", None, true),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(list["data"].as_array().unwrap().len(), 1);

    let inbox = json!({
        "id": "msg_test",
        "kind": "user",
        "payload": { "text": "hello" },
        "delivery": "queue"
    });
    let (status, admitted) = json_response(
        app.clone(),
        request(
            Method::POST,
            "/api/linden/session/ses_test/inbox",
            Some(inbox.clone()),
            true,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(admitted["status"], "enqueued");
    let (_, retried) = json_response(
        app.clone(),
        request(
            Method::POST,
            "/api/linden/session/ses_test/inbox",
            Some(inbox),
            true,
        ),
    )
    .await;
    assert_eq!(retried["status"], "already_pending");

    let (status, pending) = json_response(
        app.clone(),
        request(
            Method::GET,
            "/api/linden/session/ses_test/inbox",
            None,
            true,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(pending["data"].as_array().unwrap().len(), 1);

    let (status, updated) = json_response(
        app.clone(),
        request(
            Method::PATCH,
            "/api/linden/session/ses_test/inbox/msg_test",
            Some(json!({"delivery":"steer"})),
            true,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(updated["data"]["delivery"], "steer");

    let (status, cancelled) = json_response(
        app.clone(),
        request(
            Method::DELETE,
            "/api/linden/session/ses_test/inbox/msg_test",
            None,
            true,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cancelled["cancelled"], true);
    let (_, pending) = json_response(
        app,
        request(
            Method::GET,
            "/api/linden/session/ses_test/inbox",
            None,
            true,
        ),
    )
    .await;
    assert!(pending["data"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn permission_reply_validates_decision_and_form_reply_refuses_unvalidated_answer() {
    let app = app();
    let _ = json_response(
        app.clone(),
        request(
            Method::POST,
            "/api/linden/session",
            Some(json!({"id":"ses_requests","location":{"directory":"/tmp/linden-server-test"}})),
            true,
        ),
    )
    .await;

    let (status, _) = json_response(
        app.clone(),
        request(
            Method::POST,
            "/api/linden/session/ses_requests/request",
            Some(json!({"id":"per_one","kind":"permission","payload":{"action":"read","resources":["notes.md"]}})),
            true,
        ),
    ).await;
    assert_eq!(status, StatusCode::OK);
    let (status, invalid) = json_response(
        app.clone(),
        request(
            Method::POST,
            "/api/linden/session/ses_requests/request/per_one/reply",
            Some(json!({"response":{"decision":"yes"}})),
            true,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(invalid["_tag"], "InvalidRequestError");
    let (status, replied) = json_response(
        app.clone(),
        request(
            Method::POST,
            "/api/linden/session/ses_requests/request/per_one/reply",
            Some(json!({"response":{"decision":"once"}})),
            true,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(replied["data"]["status"], "resolved");

    let (status, _) = json_response(
        app.clone(),
        request(
            Method::POST,
            "/api/linden/session/ses_requests/request",
            Some(json!({"id":"frm_one","kind":"question","payload":{"title":"Choose","fields":[{"key":"option","type":"string"}]}})),
            true,
        ),
    ).await;
    assert_eq!(status, StatusCode::OK);
    let (status, unsupported) = json_response(
        app.clone(),
        request(
            Method::POST,
            "/api/linden/session/ses_requests/request/frm_one/reply",
            Some(json!({"response":{"answer":{"option":"anything"}}})),
            true,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(unsupported["_tag"], "ServiceUnavailableError");
    let (_, pending) = json_response(
        app,
        request(
            Method::GET,
            "/api/linden/session/ses_requests/request",
            None,
            true,
        ),
    )
    .await;
    assert_eq!(pending["data"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn event_stream_starts_with_real_connected_barrier() {
    let response = app()
        .oneshot(request(Method::GET, "/api/linden/event", None, true))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(response.headers()[header::CONTENT_TYPE]
        .to_str()
        .unwrap()
        .starts_with("text/event-stream"));
    let mut chunks = response.into_body().into_data_stream();
    let first = tokio::time::timeout(std::time::Duration::from_secs(1), chunks.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let text = std::str::from_utf8(&first).unwrap();
    assert!(text.contains("data: "));
    assert!(text.contains("\"type\":\"server.connected\""));
}

#[tokio::test]
async fn malformed_body_and_wildcard_saved_permission_do_not_mutate_state() {
    let app = app();
    let _ = json_response(
        app.clone(),
        request(
            Method::POST,
            "/api/linden/session",
            Some(json!({"id":"ses_validation","location":{"directory":"/tmp/linden-server-test"}})),
            true,
        ),
    )
    .await;
    let (status, bad) = json_response(
        app.clone(),
        request(
            Method::POST,
            "/api/linden/session/ses_validation/inbox",
            Some(json!({"kind":"user","payload":{"body":"not text"}})),
            true,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(bad["_tag"], "InvalidRequestError");
    let (_, inbox) = json_response(
        app.clone(),
        request(
            Method::GET,
            "/api/linden/session/ses_validation/inbox",
            None,
            true,
        ),
    )
    .await;
    assert!(inbox["data"].as_array().unwrap().is_empty());

    let _ = json_response(
        app.clone(),
        request(
            Method::POST,
            "/api/linden/session/ses_validation/request",
            Some(json!({"id":"per_save","kind":"permission","payload":{"action":"read","resources":["notes.*"]}})),
            true,
        ),
    )
    .await;
    let (status, unsupported) = json_response(
        app.clone(),
        request(
            Method::POST,
            "/api/linden/session/ses_validation/request/per_save/reply",
            Some(json!({"response":{"decision":"always"}})),
            true,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(unsupported["_tag"], "InvalidRequestError");
    let (_, pending) = json_response(
        app,
        request(
            Method::GET,
            "/api/linden/session/ses_validation/request",
            None,
            true,
        ),
    )
    .await;
    assert_eq!(pending["data"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn event_stream_delivers_published_events_after_connected_barrier() {
    let state = ServerState::new(
        SessionStore::in_memory().unwrap(),
        "test-only-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap();
    state.publish("before.subscribe", json!({"ignored":true}));
    let response = router(state.clone())
        .oneshot(request(Method::GET, "/api/linden/event", None, true))
        .await
        .unwrap();
    let mut chunks = response.into_body().into_data_stream();
    let first = tokio::time::timeout(std::time::Duration::from_secs(1), chunks.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(std::str::from_utf8(&first)
        .unwrap()
        .contains("server.connected"));
    state.publish("session.step.started", json!({"sessionID":"ses_test"}));
    let second = tokio::time::timeout(std::time::Duration::from_secs(1), chunks.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let event = std::str::from_utf8(&second).unwrap();
    assert!(event.contains("session.step.started"));
    assert!(event.contains("ses_test"));
    assert!(!event.contains("before.subscribe"));
}

#[tokio::test]
async fn shell_always_is_rejected_by_native_permission_reply() {
    let app = app();
    let fixture = tempfile::tempdir().unwrap();
    let work = fixture.path().join("work");
    std::fs::create_dir(&work).unwrap();
    let (created, _) = json_response(
        app.clone(),
        request(
            Method::POST,
            "/api/linden/session",
            Some(json!({
                "id":"ses_shell_card",
                "location":{"directory":work}
            })),
            true,
        ),
    )
    .await;
    assert_eq!(created, StatusCode::OK);
    let (requested, _) = json_response(
        app.clone(),
        request(
            Method::POST,
            "/api/linden/session/ses_shell_card/request",
            Some(json!({
                "id":"shell_card",
                "kind":"permission",
                "payload":{
                    "action":"shell",
                    "tool":"shell",
                    "resources":[format!("shell:{}",work.display())],
                    "shellCommand":"printf fixture",
                    "shellTimeoutMs":2000,
                    "shellRoot":work,
                    "shellLeaseID":"synthetic-shell-generation",
                    "workspaceLeaseID":"synthetic-host-generation"
                }
            })),
            true,
        ),
    )
    .await;
    assert_eq!(requested, StatusCode::OK);
    let (core_status, _) = json_response(
        app.clone(),
        request(
            Method::POST,
            "/api/linden/session/ses_shell_card/request/shell_card/reply",
            Some(json!({"response":{"decision":"always"}})),
            true,
        ),
    )
    .await;
    assert_eq!(core_status, StatusCode::BAD_REQUEST);
    assert_eq!(
        json_response(
            app.clone(),
            request(
                Method::GET,
                "/api/session/ses_shell_card/permission",
                None,
                true,
            ),
        )
        .await
        .0,
        StatusCode::NOT_FOUND,
    );
    let (_, still_pending) = json_response(
        app,
        request(
            Method::GET,
            "/api/linden/session/ses_shell_card/request",
            None,
            true,
        ),
    )
    .await;
    assert_eq!(still_pending["data"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn event_stream_reports_dropped_live_frames() {
    let state = ServerState::new(
        SessionStore::in_memory().unwrap(),
        "test-only-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap();
    let response = router(state.clone())
        .oneshot(request(Method::GET, "/api/linden/event", None, true))
        .await
        .unwrap();
    let mut chunks = response.into_body().into_data_stream();
    let first = tokio::time::timeout(std::time::Duration::from_secs(1), chunks.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(std::str::from_utf8(&first)
        .unwrap()
        .contains("server.connected"));

    // No stream poll can occur during this synchronous burst. The channel
    // holds 1024 frames, so the first frame has been dropped on the next poll.
    for _ in 0..1025 {
        state.publish("fixture.burst", json!({"secret":"not-for-resync-event"}));
    }
    let frame = tokio::time::timeout(std::time::Duration::from_secs(1), chunks.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let text = std::str::from_utf8(&frame).unwrap();
    let event: Value = serde_json::from_str(
        text.lines()
            .find_map(|line| line.strip_prefix("data: "))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(event["type"], "server.live_dropped");
    assert_eq!(event["data"], json!({"dropped":1}));
    assert!(!text.contains("not-for-resync-event"));
}
