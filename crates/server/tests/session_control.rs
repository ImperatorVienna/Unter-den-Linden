//! Controls on a core conversation over the new API: interrupt, wait, the
//! active filter, one message, compaction, live event frames, and the agent.
#![cfg_attr(not(feature = "coding"), allow(dead_code, unused_imports))]

use axum::body::{to_bytes, Body, Bytes};
use axum::http::{header, HeaderMap, Method, Request, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use base64::Engine;
use futures_util::{Stream, StreamExt};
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
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    let value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, value)
}

/// Answers every request with one short reply; the first waits for a permit.
async fn fake_gateway() -> (String, Arc<AtomicUsize>, Arc<Semaphore>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let first_release = Arc::new(Semaphore::new(0));
    let app = Router::new().route(
        "/v1/chat/completions",
        post({
            let calls = calls.clone();
            let first_release = first_release.clone();
            move |headers: HeaderMap, Json(_body): Json<Value>| {
                let calls = calls.clone();
                let first_release = first_release.clone();
                async move {
                    assert_eq!(headers[header::AUTHORIZATION], "Bearer fake-only-token");
                    if calls.fetch_add(1, Ordering::SeqCst) == 0 {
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

fn state(temp: &tempfile::TempDir, origin: &str) -> ServerState {
    state_for(temp, origin, TextProtocol::ChatCompletions)
}

fn state_for(temp: &tempfile::TempDir, origin: &str, protocol: TextProtocol) -> ServerState {
    let settings = ModelSettings {
        protocol,
        model_id: "fixture-model".into(),
        system: Vec::new(),
        tools: Vec::new(),
        max_output_tokens: Some(64),
    };
    ServerState::new(
        SessionStore::open(temp.path().join("sessions.sqlite")).unwrap(),
        "fixture-only".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_model(
        ModelRuntimeConfig::new(origin, "fake-only-token", settings)
            .unwrap()
            .with_timeout(Duration::from_secs(30))
            .unwrap()
            .with_context_limit(8_192)
            .unwrap()
            .with_output_limit(1_024)
            .unwrap(),
    )
}

async fn wait_calls(calls: &AtomicUsize, expected: usize) {
    let reached = tokio::time::timeout(Duration::from_secs(5), async {
        while calls.load(Ordering::SeqCst) < expected {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        reached.is_ok(),
        "gateway calls {} never reached {expected}",
        calls.load(Ordering::SeqCst)
    );
}

async fn active_ids(app: &Router) -> Vec<String> {
    let (status, listed) = send(app, Method::GET, "/api/linden/session?active=1", None).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    listed["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|session| session["id"].as_str().unwrap().to_owned())
        .collect()
}

async fn wait_idle(app: &Router) {
    let (status, body) = tokio::time::timeout(
        Duration::from_secs(10),
        send(app, Method::POST, "/api/linden/session/ses_ctl/wait", None),
    )
    .await
    .expect("conversation went idle");
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
}

/// The SSE frames received so far, until `until` matches one or time runs out.
async fn frames_until<S>(stream: &mut S, until: impl Fn(&str) -> bool) -> Vec<String>
where
    S: Stream<Item = Result<Bytes, axum::Error>> + Unpin,
{
    let mut frames = Vec::new();
    let mut buffer = String::new();
    let _ = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(chunk) = stream.next().await {
            buffer.push_str(std::str::from_utf8(&chunk.unwrap()).unwrap());
            while let Some(end) = buffer.find("\n\n") {
                let frame = buffer[..end].to_owned();
                buffer.drain(..end + 2);
                let done = until(&frame);
                frames.push(frame);
                if done {
                    return;
                }
            }
        }
    })
    .await;
    frames
}

fn frame_data(frame: &str) -> Value {
    frame
        .lines()
        .find_map(|line| line.strip_prefix("data: "))
        .map(|data| serde_json::from_str(data).unwrap())
        .unwrap_or(Value::Null)
}

#[tokio::test]
async fn interrupt_wait_active_message_compact_and_live_frames() {
    let (origin, calls, first_release) = fake_gateway().await;
    let temp = tempfile::tempdir().unwrap();
    let app = router(state(&temp, &origin));
    let (status, created) = send(
        &app,
        Method::POST,
        "/api/linden/session",
        Some(json!({"id":"ses_ctl","location":{"directory":temp.path().to_string_lossy()}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let events = app
        .clone()
        .oneshot(request(Method::GET, "/api/linden/event", None))
        .await
        .unwrap();
    let mut events = events.into_body().into_data_stream();
    let connected = frames_until(&mut events, |_| true).await;
    assert_eq!(frame_data(&connected[0])["type"], "server.connected");

    // A running step shows in the active list until it is interrupted.
    let (status, body) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_ctl/prompt",
        Some(json!({"text":"first"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    wait_calls(&calls, 1).await;
    assert_eq!(active_ids(&app).await, ["ses_ctl"]);
    let (status, _) = send(&app, Method::GET, "/api/linden/session?active=yes", None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let waiting = tokio::spawn({
        let app = app.clone();
        async move { send(&app, Method::POST, "/api/linden/session/ses_ctl/wait", None).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!waiting.is_finished(), "wait returns only when idle");
    let (status, _) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_ctl/interrupt",
        Some(json!({"resume":"yes"})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, body) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_ctl/interrupt",
        None,
    )
    .await;
    assert_eq!(
        (status, body),
        (StatusCode::OK, json!({"interrupted":true}))
    );
    let (status, _) = tokio::time::timeout(Duration::from_secs(5), waiting)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(active_ids(&app).await.is_empty());
    let (status, body) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_ctl/interrupt",
        Some(json!({"resume":true})),
    )
    .await;
    assert_eq!(
        (status, body),
        (StatusCode::OK, json!({"interrupted":false}))
    );
    first_release.add_permits(1);

    // Live frames arrive on the same stream, without an id.
    let frames = frames_until(&mut events, |frame| {
        frame_data(frame)["type"] == "session.execution.interrupted"
            || frame_data(frame)["type"] == "session.turn.finished"
    })
    .await;
    let live = frames
        .iter()
        .filter(|frame| !frame.lines().any(|line| line.starts_with("id:")))
        .map(|frame| frame_data(frame))
        .filter(|data| data["type"] != "server.connected")
        .collect::<Vec<_>>();
    assert!(
        live.iter()
            .any(|data| data["data"]["sessionID"] == "ses_ctl"),
        "{frames:?}"
    );
    assert!(live.iter().all(|data| data.get("id").is_none()), "{live:?}");

    // A finished reply can be read on its own.
    let (status, body) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_ctl/prompt",
        Some(json!({"text":"second"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    wait_calls(&calls, 2).await;
    wait_idle(&app).await;
    let (_, history) = send(
        &app,
        Method::GET,
        "/api/linden/session/ses_ctl/message",
        None,
    )
    .await;
    let last = history["data"].as_array().unwrap().last().unwrap().clone();
    let (status, one) = send(
        &app,
        Method::GET,
        &format!(
            "/api/linden/session/ses_ctl/message/{}",
            last["id"].as_str().unwrap()
        ),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{one}");
    assert_eq!(one["data"], last);
    let (status, _) = send(
        &app,
        Method::GET,
        "/api/linden/session/ses_ctl/message/msg_missing",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Compaction is queued as a control and runs a summary step.
    let before = calls.load(Ordering::SeqCst);
    let (status, compact) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_ctl/compact",
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{compact}");
    assert_eq!(compact["data"]["type"], "compaction");
    assert_eq!(compact["data"]["delivery"], "steer");
    wait_calls(&calls, before + 1).await;
    wait_idle(&app).await;
    let (_, inbox) = send(&app, Method::GET, "/api/linden/session/ses_ctl/inbox", None).await;
    assert_eq!(inbox["data"], json!([]), "{inbox}");
    let (status, _) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_none/wait",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn queued_compaction_retry_keeps_one_control_and_rejects_invalid_input() {
    let (origin, calls, first_release) = fake_gateway().await;
    let temp = tempfile::tempdir().unwrap();
    let app = router(state(&temp, &origin));
    let (status, created) = send(
        &app,
        Method::POST,
        "/api/linden/session",
        Some(json!({"id":"ses_compact_retry","location":{"directory":temp.path().to_string_lossy()}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let (status, prompted) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_compact_retry/prompt",
        Some(json!({"text":"first"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{prompted}");
    wait_calls(&calls, 1).await;

    let endpoint = "/api/linden/session/ses_compact_retry/compact";
    let payload = json!({"id":"msg_queue_compact","delivery":"queue"});
    let (status, first) = send(&app, Method::POST, endpoint, Some(payload.clone())).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["data"]["id"], "msg_queue_compact");
    assert_eq!(first["data"]["delivery"], "queue");
    let (status, retry) = send(&app, Method::POST, endpoint, Some(payload)).await;
    assert_eq!(status, StatusCode::OK, "{retry}");
    assert_eq!(retry, first);
    let (status, listed) = send(
        &app,
        Method::GET,
        "/api/linden/session/ses_compact_retry/inbox",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["data"].as_array().unwrap().len(), 1);
    assert_eq!(listed["data"][0]["id"], "msg_queue_compact");
    assert_eq!(listed["data"][0]["kind"], "compaction");

    for invalid in [json!({"delivery":"invalid"}), json!({"extra":true})] {
        let (status, _) = send(&app, Method::POST, endpoint, Some(invalid)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }
    let (status, _) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_absent/compact",
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, stopped) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_compact_retry/interrupt",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{stopped}");
    first_release.add_permits(1);
}

fn agent_snapshot() -> Value {
    json!({"agents":{"chat":{
        "system":"Chat system prompt",
        "mode":"primary",
        "permissions":[
            {"action":"question","resource":"*","effect":"allow"},
            {"action":"read","resource":"*","effect":"deny"},
            {"action":"glob","resource":"*","effect":"deny"},
            {"action":"grep","resource":"*","effect":"deny"},
            {"action":"edit","resource":"*","effect":"deny"},
            {"action":"shell","resource":"*","effect":"deny"},
            {"action":"external_directory","resource":"*","effect":"deny"}
        ]
    }}})
}

// Working folders are a coding feature.
#[cfg(feature = "coding")]
#[tokio::test]
async fn agent_selection_is_independent_of_working_folders() {
    let temp = tempfile::tempdir().unwrap();
    let work = temp.path().join("work");
    std::fs::create_dir(&work).unwrap();
    let work = work.canonicalize().unwrap();
    let app = router(
        state(&temp, "http://127.0.0.1:0/")
            .with_agent_snapshot(&agent_snapshot().to_string())
            .unwrap(),
    );
    for body in [
        json!({"id":"ses_work","folders":[work.to_string_lossy()]}),
        json!({"id":"ses_chat","location":{"directory":temp.path().to_string_lossy()}}),
    ] {
        let (status, created) = send(&app, Method::POST, "/api/linden/session", Some(body)).await;
        assert_eq!(status, StatusCode::OK, "{created}");
    }
    let path = "/api/linden/session/ses_work/agent";
    let (status, body) = send(&app, Method::POST, path, Some(json!({"agent":"office"}))).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    let (_, session) = send(&app, Method::GET, "/api/linden/session/ses_work", None).await;
    assert_eq!(session["data"]["agent"], "office");
    // A conversation with folders may also chat without its tools.
    let (status, body) = send(&app, Method::POST, path, Some(json!({"agent":"chat"}))).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    let (_, session) = send(&app, Method::GET, "/api/linden/session/ses_work", None).await;
    assert_eq!(session["data"]["agent"], "chat");
    let (status, body) = send(&app, Method::POST, path, Some(json!({"agent":"office"}))).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    let (status, _) = send(
        &app,
        Method::POST,
        path,
        Some(json!({"agent":"no-such-agent"})),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = send(&app, Method::POST, path, Some(json!({"agent":" "}))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_chat/agent",
        Some(json!({"agent":"office"})),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (_, session) = send(&app, Method::GET, "/api/linden/session/ses_chat", None).await;
    assert_eq!(session["data"]["agent"], "office");
    let (_, session) = send(&app, Method::GET, "/api/linden/session/ses_work", None).await;
    assert_eq!(session["data"]["agent"], "office");
}

/// Streams one piece of text, then holds the reply open until it is stopped.
async fn partial_gateway() -> String {
    let app = Router::new().route(
        "/v1/chat/completions",
        post(|| async {
            let first = futures_util::stream::iter([Ok::<_, std::convert::Infallible>(
                Bytes::from_static(
                    b"data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n",
                ),
            )]);
            (
                [(header::CONTENT_TYPE, "text/event-stream")],
                Body::from_stream(first.chain(futures_util::stream::pending())),
            )
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    origin
}

#[tokio::test]
async fn a_stopped_reply_keeps_what_it_had_written() {
    let origin = partial_gateway().await;
    let temp = tempfile::tempdir().unwrap();
    let app = router(state(&temp, &origin));
    let (status, created) = send(
        &app,
        Method::POST,
        "/api/linden/session",
        Some(json!({"id":"ses_ctl","location":{"directory":temp.path().to_string_lossy()}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let events = app
        .clone()
        .oneshot(request(Method::GET, "/api/linden/event", None))
        .await
        .unwrap();
    let mut events = events.into_body().into_data_stream();
    let (status, body) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_ctl/prompt",
        Some(json!({"text":"write"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let streamed = frames_until(&mut events, |frame| {
        frame_data(frame)["data"]["event"]["type"] == "text_delta"
    })
    .await;
    assert!(
        streamed
            .iter()
            .any(|frame| frame_data(frame)["data"]["event"]["type"] == "text_delta"),
        "{streamed:?}"
    );
    let (status, body) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_ctl/interrupt",
        None,
    )
    .await;
    assert_eq!(
        (status, body),
        (StatusCode::OK, json!({"interrupted":true}))
    );
    wait_idle(&app).await;
    // The partial step is recorded, announced like any other, and finished as interrupted.
    let recorded = frames_until(&mut events, |frame| {
        frame_data(frame)["type"] == "session.turn.recorded"
            && frame_data(frame)["data"]["kind"] == "assistant"
    })
    .await;
    let announced = recorded
        .iter()
        .map(|frame| frame_data(frame))
        .find(|data| data["type"] == "session.turn.recorded" && data["data"]["kind"] == "assistant")
        .unwrap_or_else(|| panic!("{recorded:?}"));
    let (_, history) = send(
        &app,
        Method::GET,
        "/api/linden/session/ses_ctl/message",
        None,
    )
    .await;
    let step = history["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["kind"] == "assistant")
        .unwrap_or_else(|| panic!("{history}"));
    assert_eq!(announced["data"]["messageID"], step["id"]);
    assert_eq!(step["body"]["finish_reason"], "interrupted");
    assert_eq!(step["body"]["usage"], Value::Null);
    assert_eq!(step["body"]["executor"]["model_id"], "fixture-model");
    assert_eq!(
        step["body"]["parts"],
        json!([{"type":"text","id":null,"text":"partial"}])
    );
}

/// A Messages model that streams thinking and stalls before the signature
/// arrives, then answers every later request; the later bodies are kept.
async fn unsigned_thinking_gateway() -> (String, Arc<std::sync::Mutex<Vec<Value>>>) {
    let later = Arc::new(std::sync::Mutex::new(Vec::new()));
    let calls = Arc::new(AtomicUsize::new(0));
    let app = Router::new().route(
        TextProtocol::Messages.gateway_path(),
        post({
            let later = later.clone();
            move |Json(body): Json<Value>| {
                let later = later.clone();
                let calls = calls.clone();
                async move {
                    if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                        let first = [
                            json!({"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}),
                            json!({"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"pondering"}}),
                        ]
                        .map(|event| Ok::<_, std::convert::Infallible>(Bytes::from(format!("data: {event}\n\n"))));
                        return (
                            [(header::CONTENT_TYPE, "text/event-stream")],
                            Body::from_stream(
                                futures_util::stream::iter(first).chain(futures_util::stream::pending()),
                            ),
                        );
                    }
                    later.lock().unwrap().push(body);
                    let events = [
                        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":"done"}}),
                        json!({"type":"content_block_stop","index":0}),
                        json!({"type":"message_delta","delta":{"stop_reason":"end_turn"}}),
                        json!({"type":"message_stop"}),
                    ]
                    .map(|event| format!("data: {event}\n\n"))
                    .concat();
                    ([(header::CONTENT_TYPE, "text/event-stream")], Body::from(events))
                }
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (origin, later)
}

/// Stopping a Claude reply mid-thinking leaves reasoning without a signature.
/// It stays in the record for display but is never replayed, so the
/// conversation keeps working (docs/spec/model-protocol.zh-CN.md, "思考回传").
#[tokio::test]
async fn a_reply_stopped_while_thinking_does_not_block_the_next_turn() {
    let (origin, later) = unsigned_thinking_gateway().await;
    let temp = tempfile::tempdir().unwrap();
    let app = router(state_for(&temp, &origin, TextProtocol::Messages));
    let (status, created) = send(
        &app,
        Method::POST,
        "/api/linden/session",
        Some(json!({"id":"ses_ctl","location":{"directory":temp.path().to_string_lossy()}})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let events = app
        .clone()
        .oneshot(request(Method::GET, "/api/linden/event", None))
        .await
        .unwrap();
    let mut events = events.into_body().into_data_stream();
    let (status, body) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_ctl/prompt",
        Some(json!({"text":"think"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let streamed = frames_until(&mut events, |frame| {
        frame_data(frame)["data"]["event"]["type"] == "reasoning_delta"
    })
    .await;
    assert!(
        streamed
            .iter()
            .any(|frame| frame_data(frame)["data"]["event"]["type"] == "reasoning_delta"),
        "{streamed:?}"
    );
    let (status, _) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_ctl/interrupt",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    wait_idle(&app).await;
    let (_, history) = send(
        &app,
        Method::GET,
        "/api/linden/session/ses_ctl/message",
        None,
    )
    .await;
    let step = history["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["kind"] == "assistant")
        .unwrap_or_else(|| panic!("{history}"));
    assert_eq!(step["body"]["finish_reason"], "interrupted");
    assert_eq!(
        step["body"]["parts"],
        json!([{"type":"reasoning","id":null,"text":"pondering","continuation":null}])
    );

    let (status, body) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_ctl/prompt",
        Some(json!({"text":"again"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    wait_idle(&app).await;
    let (_, history) = send(
        &app,
        Method::GET,
        "/api/linden/session/ses_ctl/message",
        None,
    )
    .await;
    let last = history["data"].as_array().unwrap().last().unwrap().clone();
    assert_eq!(last["kind"], "assistant", "{history}");
    assert_eq!(last["body"]["finish_reason"], "stop", "{history}");
    let sent = later.lock().unwrap().clone();
    assert_eq!(sent.len(), 1);
    let messages = sent[0]["messages"].as_array().unwrap();
    assert!(
        messages.iter().all(|message| message["role"] == "user"),
        "the emptied assistant step is left out: {messages:?}"
    );
    assert!(!sent[0].to_string().contains("pondering"), "{}", sent[0]);
}

#[tokio::test]
async fn a_provider_failure_is_typed_and_never_repeats_the_provider_body() {
    for (code, expected) in [
        (StatusCode::BAD_REQUEST, "provider.invalid-request"),
        (StatusCode::UNAUTHORIZED, "provider.auth"),
        (StatusCode::NOT_FOUND, "provider.no-route"),
        (StatusCode::REQUEST_TIMEOUT, "provider.timeout"),
        (StatusCode::TOO_MANY_REQUESTS, "provider.quota"),
        (
            StatusCode::METHOD_NOT_ALLOWED,
            "provider.unsupported-operation",
        ),
    ] {
        let gateway = Router::new().route(
            "/v1/chat/completions",
            post(move || async move {
                (
                    code,
                    [(header::CONTENT_TYPE, "application/json")],
                    Body::from(if code == StatusCode::TOO_MANY_REQUESTS {
                        r#"{"error":{"message":"private-response-marker","type":"insufficient_quota"}}"#
                    } else {
                        r#"{"error":{"message":"private-response-marker"}}"#
                    }),
                )
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}/", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, gateway).await.unwrap() });
        let temp = tempfile::tempdir().unwrap();
        let app = router(state(&temp, &origin));
        let (status, created) = send(
            &app,
            Method::POST,
            "/api/linden/session",
            Some(json!({"id":"ses_ctl","location":{"directory":temp.path().to_string_lossy()}})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{created}");
        let events = app
            .clone()
            .oneshot(request(Method::GET, "/api/linden/event", None))
            .await
            .unwrap();
        let mut events = events.into_body().into_data_stream();
        let (status, body) = send(
            &app,
            Method::POST,
            "/api/linden/session/ses_ctl/prompt",
            Some(json!({"text":"fail"})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let frames = frames_until(&mut events, |frame| frame.contains(expected)).await;
        assert!(
            frames.iter().any(|frame| frame.contains(expected)),
            "{code}: {frames:?}"
        );
        wait_idle(&app).await;
        let mut seen = frames.join("\n");
        for path in [
            "/api/linden/session/ses_ctl",
            "/api/linden/session/ses_ctl/message",
            "/api/linden/session/ses_ctl/run/latest",
        ] {
            let (_, body) = send(&app, Method::GET, path, None).await;
            seen.push_str(&body.to_string());
        }
        assert!(!seen.contains("private-response-marker"), "{code}: {seen}");
        assert!(!seen.contains("fake-only-token"), "{code}");
    }
}

#[tokio::test]
async fn streamed_quota_and_content_filter_fail_without_success_or_private_body() {
    for (stream, expected) in [
        (
            "data: {\"error\":{\"type\":\"insufficient_quota\",\"message\":\"private-response-marker\"}}\n\n",
            "provider.quota",
        ),
        (
            "data: {\"choices\":[{\"delta\":{\"content\":\"partial private text\"},\"finish_reason\":\"content_filter\"}]}\n\ndata: [DONE]\n\n",
            "provider.content-filter",
        ),
    ] {
        let hits = Arc::new(AtomicUsize::new(0));
        let counted = hits.clone();
        let gateway = Router::new().route(
            "/v1/chat/completions",
            post(move || {
                let counted = counted.clone();
                async move {
                    counted.fetch_add(1, Ordering::SeqCst);
                    ([(header::CONTENT_TYPE, "text/event-stream")], Body::from(stream))
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}/", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, gateway).await.unwrap() });
        let temp = tempfile::tempdir().unwrap();
        let app = router(state(&temp, &origin));
        let (status, created) = send(
            &app,
            Method::POST,
            "/api/linden/session",
            Some(json!({"id":"ses_ctl","location":{"directory":temp.path().to_string_lossy()}})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{created}");
        let events = app
            .clone()
            .oneshot(request(Method::GET, "/api/linden/event", None))
            .await
            .unwrap();
        let mut events = events.into_body().into_data_stream();
        let (status, prompted) = send(
            &app,
            Method::POST,
            "/api/linden/session/ses_ctl/prompt",
            Some(json!({"text":"classify failure"})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{prompted}");
        let frames = frames_until(&mut events, |frame| frame.contains(expected)).await;
        assert!(frames.iter().any(|frame| frame.contains(expected)), "{frames:?}");
        assert!(!frames.join("\n").contains("private-response-marker"));
        wait_idle(&app).await;
        let (_, messages) = send(
            &app,
            Method::GET,
            "/api/linden/session/ses_ctl/message",
            None,
        )
        .await;
        assert!(messages["data"]
            .as_array()
            .unwrap()
            .iter()
            .all(|message| message["kind"] != "assistant"));
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }
}
