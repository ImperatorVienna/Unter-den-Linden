use axum::body::{to_bytes, Body};
use axum::http::{header, HeaderMap, Method, Request, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use base64::Engine;
use linden_model_adapter::ModelSettings;
use linden_protocol::TextProtocol;
use linden_server::{router, ModelRuntimeConfig, ServerState};
use linden_session_store::SessionStore;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tower::ServiceExt;

fn request(method: Method, path: &str, body: Option<Value>) -> Request<Body> {
    let payload = body.map(|value| value.to_string()).unwrap_or_default();
    let credential = base64::engine::general_purpose::STANDARD.encode("linden:fixture-only");
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Basic {credential}"));
    if !payload.is_empty() {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
    }
    builder.body(Body::from(payload)).unwrap()
}

async fn send(app: &Router, req: Request<Body>) -> (StatusCode, Value) {
    let response = app.clone().oneshot(req).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 128 * 1024).await.unwrap();
    let value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, value)
}

async fn fake_gateway() -> (String, Arc<AtomicUsize>, Arc<Semaphore>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let first_release = Arc::new(Semaphore::new(0));
    let app = Router::new().route(
        "/v1/chat/completions",
        post({
            let calls = calls.clone();
            let first_release = first_release.clone();
            move |headers: HeaderMap, Json(body): Json<Value>| {
                let calls = calls.clone();
                let first_release = first_release.clone();
                async move {
                    assert_eq!(headers[header::AUTHORIZATION], "Bearer fake-only-token");
                    assert_eq!(body["model"], "fixture-model");
                    let number = calls.fetch_add(1, Ordering::SeqCst);
                    if number == 0 {
                        first_release.acquire().await.unwrap().forget();
                    }
                    (
                        [(header::CONTENT_TYPE, "text/event-stream")],
                        Body::from(concat!(
                            "data: {\"choices\":[{\"delta\":{\"content\":\"fixture answer\"},\"finish_reason\":\"stop\"}]}\n\n",
                            "data: [DONE]\n\n"
                        )),
                    )
                }
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (origin, calls, first_release)
}

async fn fixture(origin: String) -> (tempfile::TempDir, Router) {
    let temp = tempfile::tempdir().unwrap();
    let directory = temp.path().join("ordinary");
    std::fs::create_dir(&directory).unwrap();
    let store = SessionStore::open(temp.path().join("sessions.sqlite")).unwrap();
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
                .with_timeout(Duration::from_secs(30))
                .unwrap(),
        );
    let app = router(state);
    let (status, result) = send(
        &app,
        request(
            Method::POST,
            "/api/linden/session",
            Some(json!({
                "id": "ses_interrupt",
                "location": { "directory": directory.to_string_lossy() }
            })),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{result}");
    (temp, app)
}

async fn wait_calls(calls: &AtomicUsize, expected: usize) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while calls.load(Ordering::SeqCst) < expected {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

async fn active(app: &Router) -> bool {
    let (status, result) = send(
        app,
        request(Method::GET, "/api/linden/session?active=1", None),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{result}");
    result["data"]
        .as_array()
        .unwrap()
        .iter()
        .any(|session| session["id"] == "ses_interrupt")
}

async fn wait_idle(app: &Router) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while active(app).await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

async fn enqueue(app: &Router, id: &str, text: &str, delivery: &str, resume: bool) {
    let (status, result) = send(
        app,
        request(
            Method::POST,
            "/api/linden/session/ses_interrupt/prompt",
            Some(json!({"id":id,"text":text,"delivery":delivery,"resume":resume})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{result}");
}

async fn inbox(app: &Router) -> Vec<Value> {
    let (status, result) = send(
        app,
        request(Method::GET, "/api/linden/session/ses_interrupt/inbox", None),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{result}");
    result["data"].as_array().unwrap().clone()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn active_interrupt_cancels_model_and_releases_claim() {
    let (origin, calls, release) = fake_gateway().await;
    let (_temp, app) = fixture(origin).await;
    enqueue(&app, "msg_first", "first", "steer", true).await;
    wait_calls(&calls, 1).await;
    assert!(active(&app).await);

    let (status, result) = send(
        &app,
        request(
            Method::POST,
            "/api/linden/session/ses_interrupt/interrupt",
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(result, json!({"interrupted":true}));
    let (status, repeated) = send(
        &app,
        request(
            Method::POST,
            "/api/linden/session/ses_interrupt/interrupt",
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{repeated}");
    assert_eq!(repeated, json!({"interrupted":false}));
    wait_idle(&app).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let (status, result) = send(
        &app,
        request(
            Method::POST,
            "/api/linden/session/ses_interrupt/interrupt",
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(result, json!({"interrupted":false}));
    release.add_permits(1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resume_steers_pending_input_without_delivering_queued_prompt() {
    let (origin, calls, release) = fake_gateway().await;
    let (_temp, app) = fixture(origin).await;
    enqueue(&app, "msg_first", "first", "steer", true).await;
    wait_calls(&calls, 1).await;
    enqueue(&app, "msg_queued", "keep queued", "queue", false).await;
    enqueue(&app, "msg_steered", "send now", "steer", false).await;

    let (status, result) = send(
        &app,
        request(
            Method::POST,
            "/api/linden/session/ses_interrupt/interrupt",
            Some(json!({"resume":true})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(result, json!({"interrupted":true}));
    wait_calls(&calls, 2).await;
    wait_idle(&app).await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        inbox(&app)
            .await
            .iter()
            .map(|v| v["id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["msg_queued"]
    );
    let (status, messages) = send(
        &app,
        request(
            Method::GET,
            "/api/linden/session/ses_interrupt/message",
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{messages}");
    let messages = messages["data"].as_array().unwrap();
    assert!(messages.iter().any(|v| v["id"] == "msg_steered"));
    assert!(!messages.iter().any(|v| v["id"] == "msg_queued"));
    release.add_permits(1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interrupted_run_with_only_queued_prompt_does_not_restart_it() {
    let (origin, calls, release) = fake_gateway().await;
    let (_temp, app) = fixture(origin).await;
    enqueue(&app, "msg_first", "first", "steer", true).await;
    wait_calls(&calls, 1).await;
    enqueue(&app, "msg_queued", "keep queued", "queue", false).await;
    let (status, result) = send(
        &app,
        request(
            Method::POST,
            "/api/linden/session/ses_interrupt/interrupt",
            Some(json!({"resume":true})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(result, json!({"interrupted":true}));
    wait_idle(&app).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(inbox(&app).await[0]["id"], "msg_queued");
    release.add_permits(1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_resume_steers_and_unknown_session_is_not_found() {
    let (origin, calls, release) = fake_gateway().await;
    let (_temp, app) = fixture(origin).await;
    enqueue(&app, "msg_queued", "keep queued", "queue", false).await;
    enqueue(&app, "msg_steered", "send now", "steer", false).await;
    let (status, result) = send(
        &app,
        request(
            Method::POST,
            "/api/linden/session/ses_interrupt/interrupt",
            Some(json!({"resume":true})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(result, json!({"interrupted":false}));
    wait_calls(&calls, 1).await;
    release.add_permits(1);
    wait_idle(&app).await;
    assert_eq!(inbox(&app).await[0]["id"], "msg_queued");

    let (status, result) = send(
        &app,
        request(
            Method::POST,
            "/api/linden/session/ses_missing/interrupt",
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(result["_tag"], "SessionNotFoundError");
}
