use axum::body::{to_bytes, Body};
use axum::http::{header, HeaderMap, Method, Request, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use base64::Engine;
use futures_util::StreamExt;
use linden_model_adapter::ModelSettings;
use linden_model_http::RetryPolicy;
use linden_protocol::TextProtocol;
use linden_server::{router, ModelRuntimeConfig, ServerState};
use linden_session_store::{NewMessage, SessionStore};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tower::ServiceExt;

fn request(method: Method, path: &str, body: Option<Value>) -> Request<Body> {
    let credential = base64::engine::general_purpose::STANDARD.encode("linden:fixture-only");
    let payload = body.map(|value| value.to_string()).unwrap_or_default();
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Basic {credential}"));
    if !payload.is_empty() {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
    }
    builder.body(Body::from(payload)).unwrap()
}

async fn send(app: &Router, request: Request<Body>) -> (StatusCode, Value) {
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 128 * 1024).await.unwrap();
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, body)
}

async fn fake_model(fail: bool, gate: Option<Arc<Semaphore>>) -> (String, Arc<Mutex<Vec<Value>>>) {
    let observed = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new().route(
        "/v1/chat/completions",
        post({
            let observed = observed.clone();
            move |headers: HeaderMap, Json(body): Json<Value>| {
                let observed = observed.clone();
                let gate = gate.clone();
                async move {
                    assert_eq!(headers[header::AUTHORIZATION], "Bearer fixture-token");
                    observed.lock().unwrap().push(body);
                    if let Some(gate) = gate {
                        gate.acquire().await.unwrap().forget();
                    }
                    if fail {
                        (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            [(header::CONTENT_TYPE, "application/json")],
                            Body::from(r#"{"error":{"type":"server_error","message":"fixture unavailable"}}"#),
                        )
                    } else {
                        (
                            StatusCode::OK,
                            [(header::CONTENT_TYPE, "text/event-stream")],
                            Body::from(concat!(
                                "data: {\"choices\":[{\"delta\":{\"content\":\"Release plan\"},\"finish_reason\":\"stop\"}]}\n\n",
                                "data: [DONE]\n\n"
                            )),
                        )
                    }
                }
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (origin, observed)
}

async fn fixture(
    fail: bool,
    gate: Option<Arc<Semaphore>>,
) -> (tempfile::TempDir, Router, Arc<Mutex<Vec<Value>>>) {
    let temp = tempfile::tempdir().unwrap();
    let directory = temp.path().join("project");
    std::fs::create_dir(&directory).unwrap();
    let directory = directory.canonicalize().unwrap();
    let directory = directory.to_str().unwrap();
    let (origin, observed) = fake_model(fail, gate).await;
    let model = ModelRuntimeConfig::new(
        origin,
        "fixture-token",
        ModelSettings {
            protocol: TextProtocol::ChatCompletions,
            model_id: "fixture-model".into(),
            system: vec!["SYSTEM_SENTINEL".into()],
            tools: Vec::new(),
            max_output_tokens: Some(64),
        },
    )
    .unwrap()
    .with_retry_policy(RetryPolicy::disabled())
    .with_timeout(Duration::from_secs(2))
    .unwrap();
    let state = ServerState::new(
        SessionStore::open(temp.path().join("sessions.sqlite")).unwrap(),
        "fixture-only".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_model(model);
    let app = router(state);
    let (status, body) = send(&app, request(Method::POST, "/api/linden/session", Some(json!({"id":"ses_title","location":{"directory":directory},"title":"Original title","metadata":{"private":"METADATA_SENTINEL"}})))).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = send(
        &app,
        request(
            Method::POST,
            "/api/linden/session/ses_title/model",
            Some(json!({"id":"fixture-model","providerID":"linden"})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let mut store = SessionStore::open(temp.path().join("sessions.sqlite")).unwrap();
    store
        .record_message(
            NewMessage {
                id: "msg_title_prompt".into(),
                session_id: "ses_title".into(),
                kind: "user".into(),
                body: json!({
                    "text":"Draft a release plan about JSON data: fields",
                    "files":[{"mime":"image/png","data":"MEDIA_SENTINEL"}],
                    "metadata":{"private":"MESSAGE_METADATA_SENTINEL"}
                }),
                created_at_ms: 2,
            },
            2,
        )
        .unwrap();
    (temp, app, observed)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn empty_title_uses_only_user_text_and_emits_one_rename() {
    let (temp, app, observed) = fixture(false, None).await;
    let events = app
        .clone()
        .oneshot(request(Method::GET, "/api/linden/event", None))
        .await
        .unwrap();
    assert_eq!(events.status(), StatusCode::OK);
    let mut stream = events.into_body().into_data_stream();
    let first = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(std::str::from_utf8(&first)
        .unwrap()
        .contains("server.connected"));

    let (status, body) = send(
        &app,
        request(
            Method::PATCH,
            "/api/linden/session/ses_title",
            Some(json!({"title":"","metadata":{"updated":true}})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let requests = observed.lock().unwrap().clone();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0]["model"], "fixture-model");
    assert!(requests[0]["tools"].is_null());
    let wire = requests[0].to_string();
    assert!(wire.contains("Draft a release plan about JSON data: fields"));
    for sentinel in ["MEDIA_SENTINEL", "METADATA_SENTINEL", "SYSTEM_SENTINEL"] {
        assert!(!wire.contains(sentinel), "title request leaked {sentinel}");
    }
    let (status, body) = send(
        &app,
        request(Method::GET, "/api/linden/session/ses_title", None),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["title"], "Release plan");
    assert_eq!(body["data"]["metadata"], json!({"updated":true}));
    let saved = SessionStore::open(temp.path().join("sessions.sqlite")).unwrap();
    assert_eq!(
        saved
            .get_session("ses_title")
            .unwrap()
            .unwrap()
            .title
            .as_deref(),
        Some("Release plan")
    );

    let mut frames = Vec::new();
    while let Ok(Some(Ok(event))) =
        tokio::time::timeout(Duration::from_millis(100), stream.next()).await
    {
        frames.push(String::from_utf8(event.to_vec()).unwrap());
    }
    assert_eq!(
        frames
            .iter()
            .filter(|frame| frame.contains("session.renamed"))
            .count(),
        1,
        "{frames:?}"
    );
    assert!(frames.iter().any(|frame| frame.contains("Release plan")));
    assert!(frames
        .iter()
        .any(|frame| frame.contains("session.metadata.updated")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn title_model_failure_does_not_mutate_session() {
    let (_temp, app, observed) = fixture(true, None).await;
    let (status, _) = send(
        &app,
        request(
            Method::PATCH,
            "/api/linden/session/ses_title",
            Some(json!({"title":"","metadata":{"updated":true}})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(observed.lock().unwrap().len(), 1);
    let (status, body) = send(
        &app,
        request(Method::GET, "/api/linden/session/ses_title", None),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["title"], "Original title");
    assert_eq!(
        body["data"]["metadata"],
        json!({"private":"METADATA_SENTINEL"})
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manual_rename_during_title_generation_wins_without_auto_event() {
    let gate = Arc::new(Semaphore::new(0));
    let (_temp, app, observed) = fixture(false, Some(gate.clone())).await;
    let events = app
        .clone()
        .oneshot(request(Method::GET, "/api/linden/event", None))
        .await
        .unwrap();
    assert_eq!(events.status(), StatusCode::OK);
    let mut stream = events.into_body().into_data_stream();
    let _ = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .unwrap();

    let auto = {
        let app = app.clone();
        tokio::spawn(async move {
            send(
                &app,
                request(
                    Method::PATCH,
                    "/api/linden/session/ses_title",
                    Some(json!({"title":"","metadata":{"auto":true}})),
                ),
            )
            .await
        })
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if observed.lock().unwrap().len() == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let (status, body) = send(
        &app,
        request(
            Method::PATCH,
            "/api/linden/session/ses_title",
            Some(json!({"title":"Manual title","metadata":{"manual":true}})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    gate.add_permits(1);
    let (status, _) = auto.await.unwrap();
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, body) = send(
        &app,
        request(Method::GET, "/api/linden/session/ses_title", None),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["title"], "Manual title");
    assert_eq!(body["data"]["metadata"], json!({"manual":true}));

    let mut frames = Vec::new();
    while let Ok(Some(Ok(event))) =
        tokio::time::timeout(Duration::from_millis(100), stream.next()).await
    {
        frames.push(String::from_utf8(event.to_vec()).unwrap());
    }
    assert_eq!(
        frames
            .iter()
            .filter(|frame| frame.contains("session.renamed"))
            .count(),
        1,
        "{frames:?}"
    );
    assert!(frames.iter().any(|frame| frame.contains("Manual title")));
    assert!(!frames.iter().any(|frame| frame.contains("Release plan")));
}
