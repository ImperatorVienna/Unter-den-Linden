use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::Router;
use base64::Engine;
use linden_server::{router, ServerState};
use linden_session_store::{CreateSession, NewMessage, SessionStore, SessionWorkspace};
use serde_json::{json, Value};
use std::path::Path;
use tower::ServiceExt;

fn app(database: &Path) -> Router {
    router(
        ServerState::new(
            SessionStore::open(database).unwrap(),
            "record-password".into(),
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
) -> (StatusCode, Value) {
    let credential = base64::engine::general_purpose::STANDARD.encode("linden:record-password");
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Basic {credential}"));
    let body = if let Some(body) = body {
        request = request.header(header::CONTENT_TYPE, "application/json");
        Body::from(body.to_string())
    } else {
        Body::empty()
    };
    let response = app
        .clone()
        .oneshot(request.body(body).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 4 * 1024 * 1024)
        .await
        .unwrap();
    (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
}

fn record(store: &mut SessionStore, id: &str, kind: &str, body: Value, at: i64) {
    store
        .record_message(
            NewMessage {
                id: id.into(),
                session_id: "ses_source".into(),
                kind: kind.into(),
                body,
                created_at_ms: at,
            },
            at,
        )
        .unwrap();
}

#[tokio::test]
async fn public_transfer_accepts_only_record_transcripts() {
    let temp = tempfile::tempdir().unwrap();
    let source_dir = temp.path().join("source");
    let target_dir = temp.path().join("target");
    std::fs::create_dir(&source_dir).unwrap();
    std::fs::create_dir(&target_dir).unwrap();
    let mut store = SessionStore::open(temp.path().join("source.sqlite")).unwrap();
    store
        .create_core_session(
            CreateSession {
                id: "ses_source".into(),
                parent_id: None,
                directory: Some(source_dir.to_str().unwrap().into()),
                title: Some("Carried".into()),
                permissions: None,
                metadata: Some(json!({"private":"not carried"})),
                now_ms: 1,
            },
            Some((&SessionWorkspace::default(), &json!([]))),
        )
        .unwrap();
    record(
        &mut store,
        "msg_u1",
        "user",
        json!({"id":"msg_u1","type":"user","text":"hello","files":[],"agents":[],"skills":[],"time":{"created":2}}),
        2,
    );
    record(
        &mut store,
        "msg_a1",
        "assistant",
        json!({"executor":{"version":1,"model_id":"fixture","provider_id":"linden"},"parts":[{"type":"text","id":"text-0","text":"answer"}],"finish_reason":"stop","usage":null,"cost":0.0,"time":{"completed":3}}),
        3,
    );
    drop(store);

    let source = app(&temp.path().join("source.sqlite"));
    assert_eq!(
        send(
            &source,
            Method::GET,
            "/api/experimental/session/ses_source/export",
            None,
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );
    let (status, exported) = send(
        &source,
        Method::GET,
        "/api/linden/session/ses_source/export",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{exported}");
    assert_eq!(exported["data"]["version"], 3);
    assert_eq!(exported["data"]["messages"][0]["id"], "msg_u1");
    assert!(!exported.to_string().contains("not carried"));
    for version in [1, 2, 4] {
        let (status, _) = send(
            &source,
            Method::GET,
            &format!("/api/linden/session/ses_source/export?version={version}"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    let target = app(&temp.path().join("target.sqlite"));
    for version in [1, 2] {
        let (status, _) = send(&target, Method::POST, "/api/linden/session/import", Some(json!({"location":{"directory":target_dir},"transcript":{"version":version,"title":"old","messages":[]}}))).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }
    let (status, imported) = send(
        &target,
        Method::POST,
        "/api/linden/session/import",
        Some(json!({"location":{"directory":target_dir},"transcript":exported["data"]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{imported}");
    assert_eq!(imported["data"]["mode"], "chat");
    assert_eq!(imported["data"]["metadata"], Value::Null);
    let id = imported["data"]["id"].as_str().unwrap();
    let path = format!("/api/linden/session/{id}/export");
    let (status, reexported) = send(&target, Method::GET, &path, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(reexported["data"], exported["data"]);

    let append = format!("/api/linden/session/{id}/append");
    let records = json!([
        {"id":"msg_u2","kind":"user","created_at_ms":4,"body":{"id":"msg_u2","type":"user","text":"again","files":[],"agents":[],"skills":[],"time":{"created":4}}},
        {"id":"msg_a2","kind":"assistant","created_at_ms":5,"body":{"executor":{"version":1,"model_id":"fixture","provider_id":"linden"},"parts":[{"type":"text","id":"text-0","text":"second"}],"finish_reason":"stop","usage":null,"cost":0.0,"time":{"completed":5}}}
    ]);
    for version in [1, 2] {
        let (status, _) = send(&target, Method::POST, &append, Some(json!({"version":version,"after":"msg_a1","expectedTail":"msg_a1","messages":records}))).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }
    let (status, appended) = send(
        &target,
        Method::POST,
        &append,
        Some(json!({"version":3,"after":"msg_a1","expectedTail":"msg_a1","messages":records})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{appended}");
    let (status, updated) = send(&target, Method::GET, &path, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(updated["data"]["messages"].as_array().unwrap().len(), 4);
    assert_eq!(
        updated["data"]["messages"][3]["body"]["parts"][0]["text"],
        "second"
    );
}
