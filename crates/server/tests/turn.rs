use axum::body::{to_bytes, Body};
use axum::http::{header, HeaderMap, Method, Request, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use base64::Engine;
use futures_util::StreamExt;
use linden_model_adapter::ModelSettings;
use linden_protocol::TextProtocol;
use linden_server::{router, ModelRuntimeConfig, ServerState};
use linden_session_store::{ExclusiveDatabaseOwner, SessionStore};
use serde_json::{json, Value};
use std::time::Duration;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tower::ServiceExt;

fn request(method: Method, path: &str, body: Option<Value>) -> Request<Body> {
    let payload = body.map(|value| value.to_string()).unwrap_or_default();
    let credential = base64::engine::general_purpose::STANDARD.encode("linden:test-password");
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Basic {credential}"));
    if !payload.is_empty() {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
    }
    builder.body(Body::from(payload)).unwrap()
}

async fn json_response(app: Router, request: Request<Body>) -> (StatusCode, Value) {
    let response = app.oneshot(request).await.unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 128 * 1024).await.unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

async fn fake_gateway(body: &'static str) -> String {
    let app = Router::new().route(
        "/v1/chat/completions",
        post(
            move |headers: HeaderMap, Json(request): Json<Value>| async move {
                assert_eq!(headers[header::AUTHORIZATION], "Bearer fake-only-token");
                assert_eq!(request["model"], "test-model");
                let user = request["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|message| message["role"] == "user")
                    .expect("user message reaches the model");
                assert_eq!(user["content"], "hello");
                (
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    Body::from(body),
                )
            },
        ),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    origin
}

fn settings() -> ModelSettings {
    ModelSettings {
        protocol: TextProtocol::ChatCompletions,
        model_id: "test-model".into(),
        system: Vec::new(),
        tools: Vec::new(),
        max_output_tokens: Some(64),
    }
}

fn app(database: &std::path::Path, origin: Option<String>) -> Router {
    let state = ServerState::new(
        SessionStore::open(database).unwrap(),
        "test-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap();
    let state = if let Some(origin) = origin {
        state.with_model(ModelRuntimeConfig::new(origin, "fake-only-token", settings()).unwrap())
    } else {
        state
    };
    router(state)
}

/// A model that cannot use tools, so the turn offers none at all.
fn app_without_tools(database: &std::path::Path, origin: String) -> Router {
    let state = ServerState::new(
        SessionStore::open(database).unwrap(),
        "test-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_model(
        ModelRuntimeConfig::new(origin, "fake-only-token", settings())
            .unwrap()
            .with_tool_support(false),
    );
    router(state)
}

async fn make_input(app: &Router) {
    let (status, _) = json_response(
        app.clone(),
        request(
            Method::POST,
            "/api/linden/session",
            Some(json!({"id":"ses_turn","location":{"directory":"/tmp/linden-server-fixture"}})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, accepted) = json_response(
        app.clone(),
        request(
            Method::POST,
            "/api/linden/session/ses_turn/inbox",
            Some(json!({"id":"msg_input","kind":"user","payload":{"text":"hello"},"delivery":"queue"})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(accepted["status"], "enqueued");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mock_gateway_round_streams_then_reconnect_refetches_persisted_state() {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let origin = fake_gateway(concat!(
        "data: {\"choices\":[{\"delta\":{\"content\":\"answer\"},\"finish_reason\":\"stop\"}]}\n\n",
        "data: [DONE]\n\n"
    ))
    .await;
    let app = app(&database, Some(origin));
    make_input(&app).await;

    let response = app
        .clone()
        .oneshot(request(Method::GET, "/api/linden/event", None))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut chunks = response.into_body().into_data_stream();
    let first = tokio::time::timeout(Duration::from_secs(2), chunks.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(String::from_utf8_lossy(&first).contains("server.connected"));

    let (status, accepted) = json_response(
        app.clone(),
        request(Method::POST, "/api/linden/session/ses_turn/turn", None),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let run_id = accepted["runID"].as_str().unwrap().to_owned();
    assert_eq!(accepted["status"], "accepted");
    // HTTP 202 must never precede the durable acceptance record.
    assert!(SessionStore::open(&database)
        .unwrap()
        .run("ses_turn", &run_id)
        .unwrap()
        .is_some());

    let mut types = Vec::new();
    let mut output_delta = false;
    let mut finished = None;
    for _ in 0..128 {
        let chunk = tokio::time::timeout(Duration::from_secs(5), chunks.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let frame = String::from_utf8_lossy(&chunk);
        let event: Value = serde_json::from_str(
            frame
                .lines()
                .find_map(|line| line.strip_prefix("data: "))
                .unwrap(),
        )
        .unwrap();
        if event["type"] == "session.state_invalidated" {
            continue;
        }
        assert_eq!(event["data"]["runID"], run_id);
        let kind = event["type"].as_str().unwrap().to_owned();
        if kind == "session.turn.output" && event["data"]["event"]["type"] == "text_delta" {
            assert_eq!(event["data"]["event"]["text"], "answer");
            output_delta = true;
        }
        if kind == "session.turn.finished" {
            finished = Some(event);
            types.push(kind);
            break;
        }
        types.push(kind);
    }
    assert_eq!(types.first().unwrap(), "session.turn.started");
    assert!(output_delta);
    let finished = finished.expect("finished event");
    assert_eq!(finished["data"]["status"], "completed");
    assert_eq!(finished["data"]["steps"], 1);
    let run_path = format!("/api/linden/session/ses_turn/run/{run_id}");
    let (status, run) = json_response(app.clone(), request(Method::GET, &run_path, None)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(run["data"]["status"], "completed");
    assert!(run["data"]["finishedAtMs"].as_i64().is_some());
    assert!(run["data"].get("failureCode").is_none());
    let restarted = self::app(&database, None);
    let response = restarted
        .clone()
        .oneshot(request(Method::GET, "/api/linden/event", None))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut chunks = response.into_body().into_data_stream();
    let connected = tokio::time::timeout(Duration::from_secs(2), chunks.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(String::from_utf8_lossy(&connected).contains("server.connected"));

    let (status, after_restart) =
        json_response(restarted.clone(), request(Method::GET, &run_path, None)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(after_restart["data"], run["data"]);
    let (status, latest) = json_response(
        restarted.clone(),
        request(Method::GET, "/api/linden/session/ses_turn/run/latest", None),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(latest["data"], after_restart["data"]);

    let (status, messages) = json_response(
        restarted.clone(),
        request(Method::GET, "/api/linden/session/ses_turn/message", None),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(messages["data"].as_array().unwrap().len(), 2);
    assert_eq!(messages["data"][0]["kind"], "user");
    assert_eq!(messages["data"][1]["kind"], "assistant");
    assert_eq!(messages["data"][1]["body"]["parts"][0]["text"], "answer");
    assert_eq!(
        messages["data"][1]["body"]["executor"]["model_id"],
        "test-model"
    );
    assert_eq!(
        SessionStore::open(&database)
            .unwrap()
            .messages("ses_turn")
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_model_or_session_fails_before_acceptance() {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let unconfigured = app(&database, None);
    make_input(&unconfigured).await;
    let (status, error) = json_response(
        unconfigured.clone(),
        request(Method::POST, "/api/linden/session/ses_turn/turn", None),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(error["_tag"], "ServiceUnavailableError");
    let (status, _) = json_response(
        unconfigured,
        request(Method::GET, "/api/linden/session/ses_missing/message", None),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let origin = fake_gateway("data: [DONE]\n\n").await;
    let configured = app(&database, Some(origin));
    let (status, error) = json_response(
        configured,
        request(Method::POST, "/api/linden/session/ses_missing/turn", None),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(error["_tag"], "SessionNotFoundError");
}

#[test]
fn injected_model_config_rejects_invalid_or_tool_enabled_settings() {
    assert!(ModelRuntimeConfig::new("http://example.com/", "fake", settings()).is_err());
    assert!(ModelRuntimeConfig::new("http://127.0.0.1:1/", "", settings()).is_err());
    let mut tool_settings = settings();
    tool_settings.tools.push(linden_protocol::ToolDefinition {
        name: "read".into(),
        description: "Read file".into(),
        input_schema: json!({"type":"object"}),
    });
    assert!(ModelRuntimeConfig::new("http://127.0.0.1:1/", "fake", tool_settings).is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unexpected_tool_call_fails_without_claiming_tool_execution() {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let origin = fake_gateway(concat!(
        "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"function\":{\"name\":\"read\",\"arguments\":\"{}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n",
        "data: [DONE]\n\n"
    ))
    .await;
    let app = app_without_tools(&database, origin);
    make_input(&app).await;
    let response = app
        .clone()
        .oneshot(request(Method::GET, "/api/linden/event", None))
        .await
        .unwrap();
    let mut chunks = response.into_body().into_data_stream();
    let _connected = chunks.next().await.unwrap().unwrap();
    let (status, _) = json_response(
        app.clone(),
        request(Method::POST, "/api/linden/session/ses_turn/turn", None),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let mut failed = false;
    for _ in 0..128 {
        let chunk = tokio::time::timeout(Duration::from_secs(5), chunks.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let frame = String::from_utf8_lossy(&chunk);
        let event: Value = serde_json::from_str(
            frame
                .lines()
                .find_map(|line| line.strip_prefix("data: "))
                .unwrap(),
        )
        .unwrap();
        if event["type"] == "session.state_invalidated" {
            continue;
        }
        if event["type"] == "session.turn.failed" {
            failed = true;
            break;
        }
        assert_ne!(event["type"], "session.turn.finished");
    }
    assert!(failed);
    let (_, history) = json_response(
        app.clone(),
        request(Method::GET, "/api/linden/session/ses_turn/message", None),
    )
    .await;
    assert_eq!(history["data"].as_array().unwrap().len(), 1);
    assert_eq!(history["data"][0]["kind"], "user");
    let (status, _) = json_response(
        app,
        request(Method::POST, "/api/linden/session/ses_turn/turn", None),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_trigger_for_same_session_is_rejected_while_gateway_waits() {
    use std::sync::Arc;
    use tokio::sync::Notify;

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let gateway = Router::new().route(
        "/v1/chat/completions",
        post({
            let entered = entered.clone();
            let release = release.clone();
            move || {
                let entered = entered.clone();
                let release = release.clone();
                async move {
                    entered.notify_one();
                    release.notified().await;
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
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let app = app(&database, Some(origin));
    make_input(&app).await;
    let (status, idle) = json_response(
        app.clone(),
        request(Method::GET, "/api/linden/session?active=1", None),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(idle, json!({"data":[]}));
    let (status, _) = json_response(
        app.clone(),
        request(Method::POST, "/api/linden/session/ses_turn/turn", None),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    let (status, running) = tokio::time::timeout(
        Duration::from_secs(2),
        json_response(
            app.clone(),
            request(Method::GET, "/api/linden/session?active=1", None),
        ),
    )
    .await
    .expect("active endpoint does not wait for the model's global store lock");
    assert_eq!(status, StatusCode::OK);
    assert_eq!(running["data"].as_array().unwrap().len(), 1);
    assert_eq!(running["data"][0]["id"], "ses_turn");
    let (status, error) = json_response(
        app.clone(),
        request(Method::POST, "/api/linden/session/ses_turn/turn", None),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(error["_tag"], "SessionBusyError");
    release.notify_one();
    let mut idle_after_finish = false;
    for _ in 0..25 {
        let (status, active) = json_response(
            app.clone(),
            request(Method::GET, "/api/linden/session?active=1", None),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        if active == json!({"data":[]}) {
            idle_after_finish = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let (status, history) = json_response(
        app.clone(),
        request(Method::GET, "/api/linden/session/ses_turn/message", None),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(history["data"].as_array().unwrap().len(), 2);
    assert!(
        idle_after_finish,
        "finished session must leave active projection"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stalled_gateway_times_out_and_keeps_user_input_retryable() {
    let gateway = Router::new().route(
        "/v1/chat/completions",
        post(|| async {
            tokio::time::sleep(Duration::from_secs(3)).await;
            (
                [(header::CONTENT_TYPE, "text/event-stream")],
                "data: [DONE]\n\n",
            )
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, gateway).await.unwrap() });
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let config = ModelRuntimeConfig::new(origin, "fake-only-token", settings())
        .unwrap()
        .with_timeout(Duration::from_millis(80))
        .unwrap();
    let state = ServerState::new(
        SessionStore::open(&database).unwrap(),
        "test-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_model(config);
    let app = router(state);
    make_input(&app).await;
    let response = app
        .clone()
        .oneshot(request(Method::GET, "/api/linden/event", None))
        .await
        .unwrap();
    let mut chunks = response.into_body().into_data_stream();
    let _connected = chunks.next().await.unwrap().unwrap();
    let (status, accepted) = json_response(
        app.clone(),
        request(Method::POST, "/api/linden/session/ses_turn/turn", None),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let run_id = accepted["runID"].as_str().unwrap();
    let mut timed_out = false;
    for _ in 0..128 {
        let chunk = tokio::time::timeout(Duration::from_secs(2), chunks.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let frame = String::from_utf8_lossy(&chunk);
        let event: Value = serde_json::from_str(
            frame
                .lines()
                .find_map(|line| line.strip_prefix("data: "))
                .unwrap(),
        )
        .unwrap();
        if event["type"] == "session.state_invalidated" {
            continue;
        }
        if event["type"] == "session.turn.failed" {
            assert_eq!(event["data"]["message"], "model turn timed out");
            timed_out = true;
            break;
        }
    }
    assert!(timed_out);
    let (status, run) = json_response(
        app.clone(),
        request(
            Method::GET,
            &format!("/api/linden/session/ses_turn/run/{run_id}"),
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(run["data"]["status"], "failed");
    assert_eq!(run["data"]["failureCode"], "provider.timeout");
    assert!(run["data"].get("message").is_none());
    let (_, history) = json_response(
        app.clone(),
        request(Method::GET, "/api/linden/session/ses_turn/message", None),
    )
    .await;
    assert_eq!(history["data"].as_array().unwrap().len(), 1);
    assert_eq!(history["data"][0]["kind"], "user");
    let (status, _) = json_response(
        app,
        request(Method::POST, "/api/linden/session/ses_turn/turn", None),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_loopback_http_host_reaches_fake_gateway_and_commits_sqlite() {
    let origin = fake_gateway(concat!(
        "data: {\"choices\":[{\"delta\":{\"content\":\"tcp answer\"},\"finish_reason\":\"stop\"}]}\n\n",
        "data: [DONE]\n\n"
    ))
    .await;
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let host = app(&database, Some(origin));
    let server = tokio::spawn(async move { axum::serve(listener, host).await.unwrap() });
    let client = reqwest::Client::new();
    let response = client
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some("test-password"))
        .json(&json!({"id":"ses_tcp","location":{"directory":"/tmp/linden-server-fixture"}}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let response = client
        .post(format!("{base}/api/linden/session/ses_tcp/inbox"))
        .basic_auth("linden", Some("test-password"))
        .json(&json!({"id":"msg_tcp","kind":"user","payload":{"text":"hello"},"delivery":"queue"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = client
        .get(format!("{base}/api/linden/event"))
        .basic_auth("linden", Some("test-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(stream.status(), StatusCode::OK);
    let response = client
        .post(format!("{base}/api/linden/session/ses_tcp/turn"))
        .basic_auth("linden", Some("test-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let accepted: Value = response.json().await.unwrap();
    let run_id = accepted["runID"].as_str().unwrap();
    let mut buffer = String::new();
    let mut saw_delta = false;
    let mut finished = false;
    for _ in 0..128 {
        let chunk = tokio::time::timeout(Duration::from_secs(5), stream.chunk())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        buffer.push_str(std::str::from_utf8(&chunk).unwrap());
        while let Some(end) = buffer.find("\n\n") {
            let frame = buffer.drain(..end + 2).collect::<String>();
            let Some(data) = frame.lines().find_map(|line| line.strip_prefix("data: ")) else {
                continue;
            };
            let event: Value = serde_json::from_str(data.trim()).unwrap();
            if event["type"] == "session.turn.output"
                && event["data"]["event"]["type"] == "text_delta"
            {
                assert_eq!(event["data"]["runID"], run_id);
                assert_eq!(event["data"]["event"]["text"], "tcp answer");
                saw_delta = true;
            }
            if event["type"] == "session.turn.finished" {
                assert_eq!(event["data"]["runID"], run_id);
                assert_eq!(event["data"]["status"], "completed");
                finished = true;
            }
        }
        if finished {
            break;
        }
    }
    assert!(saw_delta && finished);
    let response = client
        .get(format!("{base}/api/linden/session/ses_tcp/message"))
        .basic_auth("linden", Some("test-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let messages: Value = response.json().await.unwrap();
    assert_eq!(
        messages["data"][1]["body"]["parts"][0]["text"],
        "tcp answer"
    );
    assert_eq!(
        SessionStore::open(&database)
            .unwrap()
            .messages("ses_tcp")
            .unwrap()
            .len(),
        2
    );
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_status_is_basic_protected_session_scoped_and_restart_indeterminate() {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let app = app(&database, None);
    let (status, _) = json_response(
        app.clone(),
        request(
            Method::POST,
            "/api/linden/session",
            Some(json!({"id":"ses_one","location":{"directory":"/tmp/linden-server-fixture"}})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = json_response(
        app.clone(),
        request(
            Method::POST,
            "/api/linden/session",
            Some(json!({"id":"ses_two","location":{"directory":"/tmp/linden-server-fixture"}})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    {
        let mut old_owner = ExclusiveDatabaseOwner::open(&database).unwrap();
        let old_id = old_owner.register_new_run_owner().unwrap();
        let store = old_owner.store_mut();
        store.accept_run("ses_one", "run_old", &old_id, 20).unwrap();
        store.claim_execution("ses_one", 21).unwrap();
    }
    let restarted = self::app(&database, None);
    let (status, latest) = json_response(
        restarted.clone(),
        request(Method::GET, "/api/linden/session/ses_one/run/latest", None),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(latest["data"]["runID"], "run_old");
    assert_eq!(latest["data"]["status"], "indeterminate");
    assert!(latest["data"].get("ownerID").is_none());
    let (status, empty) = json_response(
        restarted.clone(),
        request(Method::GET, "/api/linden/session/ses_two/run/latest", None),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(empty["data"], Value::Null);
    let (status, _) = json_response(
        restarted.clone(),
        request(
            Method::GET,
            "/api/linden/session/ses_missing/run/latest",
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let path = "/api/linden/session/ses_one/run/run_old";
    let (status, value) = json_response(restarted.clone(), request(Method::GET, path, None)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["data"]["status"], "indeterminate");
    assert_eq!(value["data"]["finishedAtMs"], Value::Null);
    assert!(value["data"].get("ownerID").is_none());
    assert!(SessionStore::open(&database)
        .unwrap()
        .has_execution_claim("ses_one")
        .unwrap());
    let (status, _) = json_response(
        restarted.clone(),
        request(Method::GET, "/api/linden/session/ses_two/run/run_old", None),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = json_response(
        restarted.clone(),
        request(
            Method::GET,
            "/api/linden/session/ses_one/run/run_missing",
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    {
        let mut current_owner = ExclusiveDatabaseOwner::open(&database).unwrap();
        let current_id = current_owner.register_new_run_owner().unwrap();
        let store = current_owner.store_mut();
        assert!(store
            .accept_recovery_run_with_core_model_selection(
                "ses_one",
                "run_recovered",
                &current_id,
                22,
                None,
                Some("fixture-model"),
            )
            .unwrap());
    }
    let (status, latest) = json_response(
        restarted.clone(),
        request(Method::GET, "/api/linden/session/ses_one/run/latest", None),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(latest["data"]["runID"], "run_recovered");
    assert_eq!(latest["data"]["status"], "indeterminate");
    let (status, old) = json_response(restarted.clone(), request(Method::GET, path, None)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(old["data"]["status"], "failed");
    assert_eq!(old["data"]["failureCode"], "internal");
    let response = restarted
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(path)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let response = restarted
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/api/linden/session/ses_one/run/latest")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn separate_server_states_share_one_sqlite_run_gate_and_released_claim_allows_successor() {
    let gateway = Router::new().route(
        "/v1/chat/completions",
        post(|| async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            (
                [(header::CONTENT_TYPE, "text/event-stream")],
                "data: {\"choices\":[{\"delta\":{\"content\":\"done\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n",
            )
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, gateway).await.unwrap() });

    let temp = TempDir::new().unwrap();
    let database = temp.path().join("shared.sqlite");
    let first = app(&database, Some(origin.clone()));
    let second = app(&database, Some(origin));
    make_input(&first).await;
    let path = "/api/linden/session/ses_turn/turn";
    let (a, b) = tokio::join!(
        json_response(first.clone(), request(Method::POST, path, None)),
        json_response(second.clone(), request(Method::POST, path, None)),
    );
    let statuses = [a.0, b.0];
    assert_eq!(
        statuses
            .iter()
            .filter(|status| **status == StatusCode::ACCEPTED)
            .count(),
        1
    );
    assert_eq!(
        statuses
            .iter()
            .filter(|status| **status == StatusCode::CONFLICT)
            .count(),
        1
    );
    let run_id = if a.0 == StatusCode::ACCEPTED {
        a.1["runID"].as_str().unwrap()
    } else {
        b.1["runID"].as_str().unwrap()
    };
    let lookup = format!("/api/linden/session/ses_turn/run/{run_id}");
    let record = SessionStore::open(&database)
        .unwrap()
        .run("ses_turn", run_id)
        .unwrap()
        .unwrap();
    assert_eq!(record.status, "accepted");
    let losing = if a.0 == StatusCode::ACCEPTED {
        &second
    } else {
        &first
    };
    let (_, observed) = json_response(losing.clone(), request(Method::GET, &lookup, None)).await;
    assert_eq!(observed["data"]["status"], "indeterminate");

    let mut complete = false;
    for _ in 0..100 {
        let (_, current) = json_response(losing.clone(), request(Method::GET, &lookup, None)).await;
        if current["data"]["status"] == "completed" {
            complete = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(complete, "first instance did not finish");
    assert!(!SessionStore::open(&database)
        .unwrap()
        .has_execution_claim("ses_turn")
        .unwrap());
    let (status, successor) =
        json_response(losing.clone(), request(Method::POST, path, None)).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let successor_id = successor["runID"].as_str().unwrap();
    assert_ne!(successor_id, run_id);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prior_durable_claim_without_a_run_rejects_new_server_state() {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("orphan.sqlite");
    let origin = fake_gateway("data: [DONE]\n\n").await;
    let first = app(&database, Some(origin.clone()));
    make_input(&first).await;
    SessionStore::open(&database)
        .unwrap()
        .claim_execution("ses_turn", 20)
        .unwrap();
    let second = app(&database, Some(origin));
    let (status, _) = json_response(
        second,
        request(Method::POST, "/api/linden/session/ses_turn/turn", None),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let store = SessionStore::open(&database).unwrap();
    assert!(store.has_execution_claim("ses_turn").unwrap());
    assert!(store.run("ses_turn", "run_missing").unwrap().is_none());
}
