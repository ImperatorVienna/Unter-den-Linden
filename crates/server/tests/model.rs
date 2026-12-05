use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use base64::Engine;
use linden_model_adapter::ModelSettings;
use linden_protocol::TextProtocol;
use linden_server::{router, ModelRuntimeConfig, ServerState};
use linden_session_store::SessionStore;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tower::ServiceExt;

const FIRST: &str = "fixture-first";
const SECOND: &str = "fixture-second";
const SESSION: &str = "ses_modern_model";

fn request(method: Method, path: &str, body: Option<Value>) -> Request<Body> {
    let credential = base64::engine::general_purpose::STANDARD.encode("linden:test-password");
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

async fn send(
    app: &Router,
    method: Method,
    path: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(request(method, path, body))
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 128 * 1024).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

async fn gateway() -> (String, Arc<Notify>, Arc<Notify>, Arc<Mutex<Vec<String>>>) {
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let calls = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new().route(
        "/v1/chat/completions",
        post({
            let entered = entered.clone();
            let release = release.clone();
            let calls = calls.clone();
            move |Json(input): Json<Value>| {
                let entered = entered.clone();
                let release = release.clone();
                let calls = calls.clone();
                async move {
                    calls
                        .lock()
                        .unwrap()
                        .push(input["model"].as_str().unwrap().to_owned());
                    entered.notify_one();
                    release.notified().await;
                    (
                        [(header::CONTENT_TYPE, "text/event-stream")],
                        Body::from(concat!(
                            "data: {\"choices\":[{\"delta\":{\"content\":\"selected answer\"},\"finish_reason\":\"stop\"}]}\n\n",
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
    (origin, entered, release, calls)
}

fn make_app(database: &std::path::Path, origin: &str, include_second: bool) -> Router {
    let mut catalog = BTreeMap::new();
    for id in if include_second {
        vec![FIRST, SECOND]
    } else {
        vec![FIRST]
    } {
        let config = ModelRuntimeConfig::new(
            origin,
            "fake-only-token",
            ModelSettings {
                protocol: TextProtocol::ChatCompletions,
                model_id: id.into(),
                system: Vec::new(),
                tools: Vec::new(),
                max_output_tokens: Some(64),
            },
        )
        .unwrap()
        .with_tool_support(false);
        catalog.insert(id.into(), config);
    }
    router(
        ServerState::new(
            SessionStore::open(database).unwrap(),
            "test-password".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap()
        .with_model_catalog(FIRST, catalog)
        .unwrap(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn modern_session_model_selection_is_durable_idle_only_and_controls_real_turn() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let (origin, entered, release, calls) = gateway().await;
    let app = make_app(&database, &origin, true);
    let model_path = format!("/api/linden/session/{SESSION}/model");
    let (status, created) = send(
        &app,
        Method::POST,
        "/api/linden/session",
        Some(json!({

            "id": SESSION,
            "location": {"directory": temp.path().to_string_lossy()}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");

    let (status, initial) = send(&app, Method::GET, &model_path, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        initial["data"],
        json!({"model": {"id": FIRST, "providerID": "linden"}, "modelID": FIRST, "persisted": false, "available": true})
    );

    let (status, invalid) = send(
        &app,
        Method::POST,
        &model_path,
        Some(json!({"id": "not-in-catalog", "providerID": "linden"})),
    )
    .await;
    // As for an old session: a model that left the catalog.
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{invalid}");
    assert_eq!(invalid["_tag"], "ModelUnavailableError", "{invalid}");
    // An effort level the catalog does not publish for the model.
    let (status, invalid) = send(
        &app,
        Method::POST,
        &model_path,
        Some(json!({"id": SECOND, "providerID": "linden", "variant": "unpublished"})),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{invalid}");
    assert_eq!(invalid["_tag"], "EffortUnavailableError", "{invalid}");
    let (status, invalid) = send(
        &app,
        Method::POST,
        &model_path,
        Some(json!({"id": SECOND, "providerID": "linden", "origin": "http://untrusted.invalid"})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid}");

    let (status, selected) = send(
        &app,
        Method::POST,
        &model_path,
        Some(json!({"id": SECOND, "providerID": "linden"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{selected}");
    assert_eq!(
        selected["data"],
        json!({"model": {"id": SECOND, "providerID": "linden"}, "modelID": SECOND, "persisted": true, "available": true})
    );
    drop(app);

    let app = make_app(&database, &origin, true);
    let (status, restored) = send(&app, Method::GET, &model_path, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(restored["data"], selected["data"]);

    let inbox_path = format!("/api/linden/session/{SESSION}/inbox");
    let (status, enqueued) = send(
        &app,
        Method::POST,
        &inbox_path,
        Some(json!({
            "id": "msg_modern_input",
            "kind": "user",
            "payload": {"text": "hello"},
            "delivery": "queue"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{enqueued}");
    let (status, busy) = send(
        &app,
        Method::POST,
        &model_path,
        Some(json!({"id": FIRST, "providerID": "linden"})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{busy}");

    let (status, accepted) = send(
        &app,
        Method::POST,
        &format!("/api/linden/session/{SESSION}/turn"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{accepted}");
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("selected model receives the turn");
    let (status, busy) = send(
        &app,
        Method::POST,
        &model_path,
        Some(json!({"id": FIRST, "providerID": "linden"})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{busy}");
    release.notify_one();

    let latest_path = format!("/api/linden/session/{SESSION}/run/latest");
    let mut completed = false;
    for _ in 0..100 {
        let (status, run) = send(&app, Method::GET, &latest_path, None).await;
        assert_eq!(status, StatusCode::OK);
        if run["data"]["status"] == "completed" {
            completed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(completed, "run did not complete");
    let (status, messages) = send(
        &app,
        Method::GET,
        &format!("/api/linden/session/{SESSION}/message"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(messages["data"][1]["body"]["executor"]["model_id"], SECOND);
    assert_eq!(
        messages["data"][1]["body"]["parts"][0]["text"],
        "selected answer"
    );
    assert_eq!(*calls.lock().unwrap(), vec![SECOND.to_owned()]);

    // Fork the actual completed core turn, including its executor-produced
    // assistant body. A copied transcript must remain replayable without a
    // legacy public projection or a second model request.
    let (status, forked) = send(
        &app,
        Method::POST,
        &format!("/api/linden/session/{SESSION}/fork"),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{forked}");
    let fork_id = forked["data"]["id"].as_str().unwrap();
    assert_eq!(forked["data"]["parent_id"], Value::Null);
    assert_eq!(forked["data"]["fork"]["session_id"], SESSION);
    let (_, fork_messages) = send(
        &app,
        Method::GET,
        &format!("/api/linden/session/{fork_id}/message"),
        None,
    )
    .await;
    assert_eq!(fork_messages["data"].as_array().unwrap().len(), 2);
    assert_eq!(
        fork_messages["data"][1]["body"],
        messages["data"][1]["body"]
    );
    assert_ne!(fork_messages["data"][1]["id"], messages["data"][1]["id"]);
    let (_, fork_model) = send(
        &app,
        Method::GET,
        &format!("/api/linden/session/{fork_id}/model"),
        None,
    )
    .await;
    assert_eq!(fork_model["data"]["modelID"], SECOND);
    assert_eq!(*calls.lock().unwrap(), vec![SECOND.to_owned()]);

    // A later host start with a catalog that omits the saved ID reports the
    // missing runtime and refuses a turn instead of using the new default.
    let limited = make_app(&database, &origin, false);
    let (status, unavailable) = send(&limited, Method::GET, &model_path, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        unavailable["data"],
        json!({"model": {"id": SECOND, "providerID": "linden"}, "modelID": SECOND, "persisted": true, "available": false})
    );
    let (status, enqueued) = send(
        &limited,
        Method::POST,
        &inbox_path,
        Some(json!({
            "id": "msg_after_catalog_change",
            "kind": "user",
            "payload": {"text": "again"},
            "delivery": "queue"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{enqueued}");
    let (status, refused) = send(
        &limited,
        Method::POST,
        &format!("/api/linden/session/{SESSION}/turn"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{refused}");
    assert_eq!(*calls.lock().unwrap(), vec![SECOND.to_owned()]);
}
