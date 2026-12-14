use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use base64::Engine;
use linden_model_adapter::ModelSettings;
use linden_model_http::RetryPolicy;
use linden_protocol::TextProtocol;
use linden_server::{router, ModelRuntimeConfig, ServerState};
use linden_session_store::SessionStore;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tower::ServiceExt;

const VISION: &str = "fixture-vision";
const TEXT_ONLY: &str = "fixture-text-only";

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

async fn send(app: &Router, req: Request<Body>) -> (StatusCode, Value) {
    let response = app.clone().oneshot(req).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, body)
}

async fn gateway() -> (String, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let vision_calls = Arc::new(AtomicUsize::new(0));
    let text_calls = Arc::new(AtomicUsize::new(0));
    let app = Router::new()
        .route(
            "/v1/chat/completions",
            post({
                let vision_calls = vision_calls.clone();
                move |Json(input): Json<Value>| {
                    let vision_calls = vision_calls.clone();
                    async move {
                        assert_eq!(input["model"], VISION);
                        vision_calls.fetch_add(1, Ordering::SeqCst);
                        (
                            [(header::CONTENT_TYPE, "text/event-stream")],
                            Body::from(concat!(
                                "data: {\"choices\":[{\"delta\":{\"content\":\"image seen\"},\"finish_reason\":\"stop\"}]}\n\n",
                                "data: [DONE]\n\n"
                            )),
                        )
                    }
                }
            }),
        )
        .route(
            "/v1/responses",
            post({
                let text_calls = text_calls.clone();
                move |Json(input): Json<Value>| {
                    let text_calls = text_calls.clone();
                    async move {
                        assert_eq!(input["model"], TEXT_ONLY);
                        assert!(input.get("tools").is_none() || input["tools"] == json!([]));
                        text_calls.fetch_add(1, Ordering::SeqCst);
                        (
                            [(header::CONTENT_TYPE, "text/event-stream")],
                            Body::from(concat!(
                                "data: {\"type\":\"response.output_text.delta\",\"item_id\":\"m1\",\"delta\":\"plain text reply\"}\n\n",
                                "data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n"
                            )),
                        )
                    }
                }
            }),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (origin, vision_calls, text_calls)
}

fn model(
    origin: &str,
    id: &str,
    protocol: TextProtocol,
    modalities: &[&str],
    tools: bool,
) -> ModelRuntimeConfig {
    ModelRuntimeConfig::new(
        origin,
        "fixture-only-token",
        ModelSettings {
            protocol,
            model_id: id.into(),
            system: Vec::new(),
            tools: Vec::new(),
            max_output_tokens: Some(64),
        },
    )
    .unwrap()
    .with_retry_policy(RetryPolicy::disabled())
    .with_tool_support(tools)
    .with_input_modalities(modalities.iter().map(|item| (*item).to_owned()).collect())
    .unwrap()
    .with_timeout(Duration::from_secs(10))
    .unwrap()
}

async fn fixture(
    install_factory: bool,
) -> (
    tempfile::TempDir,
    Router,
    Arc<AtomicUsize>,
    Arc<AtomicUsize>,
    Arc<AtomicUsize>,
) {
    let temp = tempfile::tempdir().unwrap();
    std::fs::create_dir(temp.path().join("project")).unwrap();
    let (origin, vision_calls, text_calls) = gateway().await;
    let mut catalog = BTreeMap::new();
    catalog.insert(
        VISION.into(),
        model(
            &origin,
            VISION,
            TextProtocol::ChatCompletions,
            &["text", "image"],
            true,
        ),
    );
    catalog.insert(
        TEXT_ONLY.into(),
        model(
            &origin,
            TEXT_ONLY,
            TextProtocol::Responses,
            &["text"],
            false,
        ),
    );
    let state = ServerState::new(
        SessionStore::open(temp.path().join("sessions.sqlite")).unwrap(),
        "fixture-only".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_cloud_model_catalog(VISION, catalog)
    .unwrap();
    let factory_calls = Arc::new(AtomicUsize::new(0));
    let state = if install_factory {
        state.with_tool_factory({
            let factory_calls = factory_calls.clone();
            move |_, _| {
                factory_calls.fetch_add(1, Ordering::SeqCst);
                Err("text-only model must not instantiate local tools".into())
            }
        })
    } else {
        state
    };
    (temp, router(state), vision_calls, text_calls, factory_calls)
}

async fn create_session(app: &Router, temp: &tempfile::TempDir, id: &str, model_id: &str) {
    let (status, body) = send(
        app,
        request(
            Method::POST,
            "/api/linden/session",
            Some(json!({
                "id": id,
                "location": { "directory": temp.path().join("project").to_string_lossy() }
            })),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = send(
        app,
        request(
            Method::POST,
            &format!("/api/linden/session/{id}/model"),
            Some(json!({"id": model_id, "providerID": "linden"})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

async fn assistants(app: &Router, id: &str) -> Vec<Value> {
    let (status, body) = send(
        app,
        request(
            Method::GET,
            &format!("/api/linden/session/{id}/message"),
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|record| record["kind"] == "assistant")
        .cloned()
        .collect()
}

async fn wait_for_assistants(app: &Router, id: &str, count: usize) -> Vec<Value> {
    for _ in 0..200 {
        let found = assistants(app, id).await;
        if found.len() >= count {
            return found;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("expected {count} completed assistant messages");
}

/// A recorded reply does not end the run: the session stays busy until the run
/// has settled and published its end, so wait for that before reconfiguring it.
async fn wait_until_idle(app: &Router, id: &str) {
    for _ in 0..200 {
        let (status, body) = send(
            app,
            request(Method::GET, "/api/linden/session?active=1", None),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        if !body["data"]
            .as_array()
            .unwrap()
            .iter()
            .any(|session| session["id"] == id)
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("session {id} stayed busy");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn image_history_blocks_text_only_model_before_http_and_does_not_record_success() {
    let (temp, app, vision_calls, text_calls, _) = fixture(false).await;
    let session = "ses_media_switch";
    create_session(&app, &temp, session, VISION).await;
    let image = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+/GZkAAAAASUVORK5CYII=";
    let (status, body) = send(
        &app,
        request(
            Method::POST,
            &format!("/api/linden/session/{session}/prompt"),
            Some(json!({"id":"msg_image_input","text":"describe","files":[{"uri":image,"name":"one.png"}]})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let initial = wait_for_assistants(&app, session, 1).await;
    wait_until_idle(&app, session).await;
    assert_eq!(initial[0]["body"]["parts"][0]["text"], "image seen");
    assert_eq!(vision_calls.load(Ordering::SeqCst), 1);
    assert_eq!(text_calls.load(Ordering::SeqCst), 0);

    let (status, body) = send(
        &app,
        request(
            Method::POST,
            &format!("/api/linden/session/{session}/model"),
            Some(json!({"id":TEXT_ONLY,"providerID":"linden"})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = send(
        &app,
        request(
            Method::POST,
            &format!("/api/linden/session/{session}/prompt"),
            Some(json!({"id":"msg_followup","text":"continue"})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let mut failed = false;
    for _ in 0..200 {
        let (status, run) = send(
            &app,
            request(
                Method::GET,
                &format!("/api/linden/session/{session}/run/latest"),
                None,
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{run}");
        if run["data"]["status"] == "failed" {
            failed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(failed, "unsupported historical image must fail the turn");
    assert_eq!(
        text_calls.load(Ordering::SeqCst),
        0,
        "no text-only HTTP request"
    );
    assert_eq!(vision_calls.load(Ordering::SeqCst), 1);
    assert_eq!(assistants(&app, session).await.len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn model_without_tools_ignores_installed_local_factory_and_replies_with_text() {
    let (temp, app, vision_calls, text_calls, factory_calls) = fixture(true).await;
    let session = "ses_text_only";
    create_session(&app, &temp, session, TEXT_ONLY).await;
    let (status, body) = send(
        &app,
        request(
            Method::POST,
            &format!("/api/linden/session/{session}/prompt"),
            Some(json!({"id":"msg_plain_input","text":"hello"})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let found = wait_for_assistants(&app, session, 1).await;
    assert_eq!(found[0]["body"]["parts"][0]["text"], "plain text reply");
    assert_eq!(found[0]["body"]["executor"]["model_id"], TEXT_ONLY);
    assert_eq!(text_calls.load(Ordering::SeqCst), 1);
    assert_eq!(vision_calls.load(Ordering::SeqCst), 0);
    assert_eq!(factory_calls.load(Ordering::SeqCst), 0);
}
