use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::Router;
use base64::Engine;
use linden_server::{router, ServerState};
use linden_session_store::{CreateSession, NewMessage, SessionStore};
use serde_json::{json, Value};
use std::path::Path;
use tower::ServiceExt;

fn make_app(path: &Path) -> Router {
    router(
        ServerState::new(
            SessionStore::open(path).unwrap(),
            "fork-password".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap(),
    )
}

async fn send(
    app: &Router,
    method: Method,
    path: &str,
    body: Option<Value>,
    auth: bool,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(path);
    if auth {
        let credential = base64::engine::general_purpose::STANDARD.encode("linden:fork-password");
        builder = builder.header(header::AUTHORIZATION, format!("Basic {credential}"));
    }
    let payload = if let Some(body) = body {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
        Body::from(body.to_string())
    } else {
        Body::empty()
    };
    let response = app
        .clone()
        .oneshot(builder.body(payload).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[tokio::test]
async fn core_fork_http_is_authenticated_durable_and_keeps_source_label_after_delete() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&path).unwrap();
    store
        .create_core_session(
            CreateSession {
                id: "ses_source".into(),
                parent_id: None,
                directory: Some(temp.path().to_string_lossy().into_owned()),
                title: Some("Draft".into()),
                permissions: None,
                metadata: Some(json!({"label":"test"})),
                now_ms: 1,
            },
            Some((
                &linden_session_store::SessionWorkspace::default(),
                &json!([{"action":"read","effect":"ask"}]),
            )),
        )
        .unwrap();
    store
        .switch_core_model_when_idle(
            "ses_source",
            r#"{"id":"fixture-model","providerID":"linden"}"#,
            2,
        )
        .unwrap();
    store
        .record_message(
            NewMessage {
                id: "msg_prompt".into(),
                session_id: "ses_source".into(),
                kind: "user".into(),
                body: json!({"text":"hello"}),
                created_at_ms: 3,
            },
            3,
        )
        .unwrap();
    drop(store);
    let app = make_app(&path);
    let endpoint = "/api/linden/session/ses_source/fork";
    let (status, _) = send(&app, Method::POST, endpoint, Some(json!({})), false).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _) = send(
        &app,
        Method::POST,
        endpoint,
        Some(json!({"location":{"directory":"/outside"}})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, created) = send(&app, Method::POST, endpoint, Some(json!({})), true).await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let fork_id = created["data"]["id"].as_str().unwrap().to_owned();
    assert_eq!(created["data"]["parent_id"], Value::Null);
    assert_eq!(
        created["data"]["directory"],
        temp.path().to_string_lossy().as_ref()
    );
    assert_eq!(
        created["data"]["permissions"],
        json!([{"action":"read","effect":"ask"}])
    );
    assert_eq!(
        created["data"]["fork"],
        json!({
            "session_id":"ses_source", "boundary_type":"through", "message_id":"msg_prompt"
        })
    );
    let session_path = format!("/api/linden/session/{fork_id}");
    let (status, reread) = send(&app, Method::GET, &session_path, None, true).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(reread["data"]["fork"], created["data"]["fork"]);
    let (_, listing) = send(&app, Method::GET, "/api/linden/session", None, true).await;
    assert!(listing["data"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row["id"] == fork_id && row["fork"] == created["data"]["fork"]));
    let (_, messages) = send(
        &app,
        Method::GET,
        &format!("{session_path}/message"),
        None,
        true,
    )
    .await;
    assert_eq!(messages["data"].as_array().unwrap().len(), 1);
    assert_eq!(messages["data"][0]["body"], json!({"text":"hello"}));
    assert_ne!(messages["data"][0]["id"], "msg_prompt");
    let (_, model) = send(
        &app,
        Method::GET,
        &format!("{session_path}/model"),
        None,
        true,
    )
    .await;
    assert_eq!(model["data"]["modelID"], "fixture-model");
    assert_eq!(model["data"]["persisted"], true);
    // A turn-only fork takes the same boundary and keeps the last question.
    let (status, _) = send(
        &app,
        Method::POST,
        endpoint,
        Some(json!({"turn":"yes"})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, turn) = send(
        &app,
        Method::POST,
        endpoint,
        Some(json!({"turn":true})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{turn}");
    let turn_id = turn["data"]["id"].as_str().unwrap();
    let (_, turn_messages) = send(
        &app,
        Method::GET,
        &format!("/api/linden/session/{turn_id}/message"),
        None,
        true,
    )
    .await;
    assert_eq!(turn_messages["data"][0]["body"], json!({"text":"hello"}));
    drop(app);

    let app = make_app(&path);
    let (status, reread) = send(&app, Method::GET, &session_path, None, true).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(reread["data"]["fork"], created["data"]["fork"]);
    let (status, _) = send(
        &app,
        Method::DELETE,
        "/api/linden/session/ses_source",
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, still_forked) = send(&app, Method::GET, &session_path, None, true).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(still_forked["data"]["fork"]["session_id"], "ses_source");
}

#[tokio::test]
async fn core_fork_http_rejects_busy_and_unsupported_history() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&path).unwrap();
    for id in ["ses_busy", "ses_unsupported"] {
        store
            .create_core_session(
                CreateSession {
                    id: id.into(),
                    parent_id: None,
                    directory: Some(temp.path().to_string_lossy().into_owned()),
                    title: None,
                    permissions: None,
                    metadata: None,
                    now_ms: 1,
                },
                Some((
                    &linden_session_store::SessionWorkspace::default(),
                    &serde_json::json!([]),
                )),
            )
            .unwrap();
        store.record_message(NewMessage {
            id: format!("msg_{id}"), session_id: id.into(),
            kind: "user".into(), body: if id == "ses_busy" {
                json!({"text":"hello"})
            } else {
                json!({"text":"outside","files":[{"source":{"type":"uri","uri":"file:///outside"}}]})
            }, created_at_ms: 2,
        }, 2).unwrap();
    }
    drop(store);
    let app = make_app(&path);
    let (status, _) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_unsupported/fork",
        Some(json!({})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let (status, _) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_busy/inbox",
        Some(json!({
            "id":"msg_pending","kind":"user","payload":{"text":"later"}
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_busy/fork",
        Some(json!({})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let store = SessionStore::open(&path).unwrap();
    assert_eq!(store.list_sessions().unwrap().len(), 2);
}

#[tokio::test]
async fn core_fork_http_exposes_completed_tool_results_without_restarting_the_call() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&path).unwrap();
    store
        .create_core_session(
            CreateSession {
                id: "ses_tool_source".into(),
                parent_id: None,
                directory: Some(temp.path().to_string_lossy().into_owned()),
                title: Some("Tool history".into()),
                permissions: None,
                metadata: None,
                now_ms: 1,
            },
            Some((
                &linden_session_store::SessionWorkspace::default(),
                &serde_json::json!([]),
            )),
        )
        .unwrap();
    for (id, kind, body, at_ms) in [
        ("msg_prompt", "user", json!({"text":"inspect"}), 3),
        (
            "msg_call",
            "assistant",
            json!({
                "executor":{"version":1,"model_id":"fixture-model"},
                "parts":[{"type":"tool_call","id":"call_1","name":"inspect","input":{"path":"file"}}],
                "finish_reason":"tool_calls","usage":null,"cost":0.0,
                "time":{"completed":4}
            }),
            4,
        ),
        (
            "msg_result",
            "tool",
            json!({
                "executor":{"version":1},"tool_call_id":"call_1",
                "name":"inspect","result":{"text":"done"},
                "is_error":false,"time":{"completed":5}
            }),
            5,
        ),
    ] {
        store
            .record_message(
                NewMessage {
                    id: id.into(),
                    session_id: "ses_tool_source".into(),
                    kind: kind.into(),
                    body,
                    created_at_ms: at_ms,
                },
                at_ms,
            )
            .unwrap();
    }
    store
        .begin_tool_attempt("ses_tool_source", "req:msg_call:call_1", None)
        .unwrap();
    drop(store);

    let app = make_app(&path);
    let source = "/api/linden/session/ses_tool_source/fork";
    let (status, split) = send(
        &app,
        Method::POST,
        source,
        Some(json!({"before":"msg_result"})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{split}");
    let (status, created) = send(&app, Method::POST, source, Some(json!({})), true).await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let fork_id = created["data"]["id"].as_str().unwrap();
    let (status, history) = send(
        &app,
        Method::GET,
        &format!("/api/linden/session/{fork_id}/message"),
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{history}");
    let messages = history["data"].as_array().unwrap();
    assert_eq!(messages.len(), 3);
    assert_eq!(messages[1]["body"]["parts"][0]["id"], "call_1");
    assert_eq!(messages[2]["body"]["tool_call_id"], "call_1");
    assert_eq!(messages[2]["body"]["result"], json!({"text":"done"}));
    assert_ne!(messages[1]["id"], "msg_call");
    let (status, export) = send(
        &app,
        Method::GET,
        &format!("/api/linden/session/{fork_id}/export"),
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{export}");
    assert_eq!(export["data"]["version"], 3);
    assert_eq!(export["data"]["messages"].as_array().unwrap().len(), 3);
    drop(app);

    let connection = rusqlite::Connection::open(&path).unwrap();
    let attempts: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM linden_tool_attempt WHERE session_id=?1",
            [fork_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(attempts, 0);
}

#[tokio::test]
async fn core_fork_http_round_trips_completed_inline_media_and_native_compaction() {
    const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGP4z8DwHwAFAAH/iZk9HQAAAABJRU5ErkJggg==";
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&path).unwrap();
    store
        .create_core_session(
            CreateSession {
                id: "ses_rich".into(),
                parent_id: None,
                directory: Some(temp.path().to_string_lossy().into_owned()),
                title: None,
                permissions: None,
                metadata: None,
                now_ms: 1,
            },
            Some((
                &linden_session_store::SessionWorkspace::default(),
                &serde_json::json!([]),
            )),
        )
        .unwrap();
    for (id, kind, body, at) in [
        (
            "msg_rich_media",
            "user",
            json!({
                "id":"msg_rich_media","type":"user","text":"look","agents":[],"skills":[],
                "time":{"created":4},
                "files":[{"data":PNG,"mime":"image/png","source":{"type":"inline"},"name":"pixel.png"}],
                "executor":{"version":1},
                "parts":[{"type":"text","text":"look"},
                         {"type":"media","kind":"image","mime_type":"image/png",
                          "location":format!("data:image/png;base64,{PNG}"),"filename":"pixel.png"}]
            }),
            4,
        ),
        (
            "msg_rich_compaction",
            "compaction",
            json!({
                "text":"picture summary","reason":"manual",
                "checkpoint":{"version":1,"through_seq":1,"source_last_seq":1},
                "usage":{"source":"host"},
                "resume_pending":true,"time":{"completed":5}
            }),
            5,
        ),
    ] {
        store
            .record_message(
                NewMessage {
                    id: id.into(),
                    session_id: "ses_rich".into(),
                    kind: kind.into(),
                    body,
                    created_at_ms: at,
                },
                at,
            )
            .unwrap();
    }
    drop(store);
    let app = make_app(&path);
    let (status, created) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_rich/fork",
        Some(json!({})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let copied_id = created["data"]["id"].as_str().unwrap();
    let (status, copied) = send(
        &app,
        Method::GET,
        &format!("/api/linden/session/{copied_id}/message"),
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        copied["data"][0]["body"]["parts"][1]["location"],
        format!("data:image/png;base64,{PNG}")
    );
    assert_eq!(copied["data"][1]["body"]["checkpoint"]["through_seq"], 1);
    assert_eq!(
        copied["data"][1]["body"]["checkpoint"]["source_last_seq"],
        1
    );
}
