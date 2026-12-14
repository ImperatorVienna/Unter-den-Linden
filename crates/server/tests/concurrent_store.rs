use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use base64::Engine;
use linden_model_adapter::ModelSettings;
use linden_protocol::TextProtocol;
use linden_server::{router, ModelRuntimeConfig, ServerState};
use linden_session_store::{AdmitInbox, CreateSession, Delivery, InboxKind, SessionStore};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tower::ServiceExt;

fn request(method: Method, path: &str, body: Option<Value>) -> Request<Body> {
    let credential = base64::engine::general_purpose::STANDARD.encode("linden:fixture-only");
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Basic {credential}"));
    let body = if let Some(body) = body {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
        Body::from(body.to_string())
    } else {
        Body::empty()
    };
    builder.body(body).unwrap()
}

async fn send(app: &Router, request: Request<Body>) -> (StatusCode, Value) {
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 128 * 1024).await.unwrap();
    let value = if body.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&body).unwrap()
    };
    (status, value)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn model_wait_does_not_block_http_store_reads_writes_or_request_replies() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&database).unwrap();
    for id in ["ses_running", "ses_other"] {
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
    }
    store
        .admit_inbox(AdmitInbox {
            id: "msg_running_input".into(),
            session_id: "ses_running".into(),
            kind: InboxKind::User,
            payload: json!({"text":"hello"}),
            delivery: Delivery::Queue,
            now_ms: 2,
        })
        .unwrap();

    let calls = Arc::new(AtomicUsize::new(0));
    let release = Arc::new(Semaphore::new(0));
    let gateway = Router::new().route(
        "/v1/chat/completions",
        post({
            let calls = calls.clone();
            let release = release.clone();
            move |Json(body): Json<Value>| {
                let calls = calls.clone();
                let release = release.clone();
                async move {
                    assert_eq!(body["model"], "fixture-model");
                    if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                        release.acquire().await.unwrap().forget();
                    }
                    (
                        [(header::CONTENT_TYPE, "text/event-stream")],
                        Body::from(concat!(
                            "data: {\"choices\":[{\"delta\":{\"content\":\"done\"},\"finish_reason\":\"stop\"}]}\n\n",
                            "data: [DONE]\n\n"
                        )),
                    )
                }
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, gateway).await.unwrap() });

    let settings = ModelSettings {
        protocol: TextProtocol::ChatCompletions,
        model_id: "fixture-model".into(),
        system: Vec::new(),
        tools: Vec::new(),
        max_output_tokens: Some(64),
    };
    let state = ServerState::new(store, "fixture-only".into(), "http://127.0.0.1:0".into())
        .unwrap()
        .with_model(
            ModelRuntimeConfig::new(origin, "fake-only-token", settings)
                .unwrap()
                .with_timeout(Duration::from_secs(10))
                .unwrap(),
        );
    let app = router(state);
    let (status, _) = send(
        &app,
        request(Method::POST, "/api/linden/session/ses_running/turn", None),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    for _ in 0..100 {
        if calls.load(Ordering::SeqCst) == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let during_model_wait = async {
        let (status, running) = send(
            &app,
            request(Method::GET, "/api/linden/session/ses_running", None),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{running}");
        let (status, other) = send(
            &app,
            request(
                Method::POST,
                "/api/linden/session/ses_other/inbox",
                Some(json!({"id":"msg_other_input","kind":"user","payload":{"text":"queued"}})),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{other}");
        let (status, pending) = send(
            &app,
            request(
                Method::POST,
                "/api/linden/session/ses_other/request",
                Some(json!({"id":"per_other","kind":"permission","payload":{"action":"read","resources":["/tmp"]}})),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{pending}");
        let (status, resolved) = send(
            &app,
            request(
                Method::POST,
                "/api/linden/session/ses_other/request/per_other/reply",
                Some(json!({"response":{"decision":"once"}})),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{resolved}");
        assert_eq!(resolved["data"]["status"], "resolved");
    };
    let progress = tokio::time::timeout(Duration::from_secs(1), during_model_wait).await;
    release.add_permits(1);
    progress.expect("HTTP store operations must complete while model response is blocked");

    let durable = SessionStore::open(&database).unwrap();
    let other_inbox = durable.inbox("ses_other").unwrap();
    assert_eq!(other_inbox.len(), 1);
    assert_eq!(other_inbox[0].id, "msg_other_input");
    assert!(durable.pending_requests("ses_other").unwrap().is_empty());
}
