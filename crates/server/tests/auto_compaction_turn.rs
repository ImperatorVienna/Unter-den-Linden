use axum::body::{to_bytes, Body};
use axum::http::{header, HeaderMap, Method, Request, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use base64::Engine;
use futures_util::StreamExt;
use linden_model_adapter::ModelSettings;
use linden_protocol::TextProtocol;
use linden_server::{router, ModelRuntimeConfig, ServerState};
use linden_session_store::{CreateSession, NewMessage, SessionStore};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tower::ServiceExt;

const SESSION: &str = "ses_auto_compaction";
const OLD_QUESTION: &str = "old question to summarize";
const LATEST_QUESTION: &str = "latest question to answer";
const SUMMARY: &str = "The earlier exchange established the old decision.";
const ANSWER: &str = "Answer to the latest question.";

fn request(method: Method, path: &str) -> Request<Body> {
    let credential = base64::engine::general_purpose::STANDARD.encode("linden:test-password");
    Request::builder()
        .method(method)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Basic {credential}"))
        .body(Body::empty())
        .unwrap()
}

async fn json_response(app: Router, request: Request<Body>) -> (StatusCode, Value) {
    let response = app.oneshot(request).await.unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 128 * 1024).await.unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

fn chat_stream(text: &str) -> String {
    format!(
        "data: {}\n\ndata: [DONE]\n\n",
        json!({"choices":[{"delta":{"content":text},"finish_reason":"stop"}]})
    )
}

fn role_messages<'a>(request: &'a Value, role: &str) -> Vec<&'a Value> {
    request["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] == role)
        .collect()
}

async fn fake_gateway(observed: Arc<Mutex<Vec<Value>>>) -> String {
    let gateway = Router::new().route(
        "/v1/chat/completions",
        post(move |headers: HeaderMap, Json(body): Json<Value>| {
            let observed = observed.clone();
            async move {
                assert_eq!(headers[header::AUTHORIZATION], "Bearer local-fixture-token");
                assert_eq!(body["model"], "selected-fixture-model");
                let is_summary = role_messages(&body, "user").iter().any(|message| {
                    message["content"].as_str().is_some_and(|content| {
                        content.contains("You are compacting a conversation")
                    })
                });
                observed.lock().unwrap().push(body);
                let text = if is_summary { SUMMARY } else { ANSWER };
                (
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    chat_stream(text),
                )
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, gateway).await.unwrap() });
    origin
}

fn history_store(database: &std::path::Path) -> SessionStore {
    history_store_with_repeat_count(database, 43_000)
}

fn history_store_with_repeat_count(
    database: &std::path::Path,
    repeat_count: usize,
) -> SessionStore {
    let mut store = SessionStore::open(database).unwrap();
    store
        .create_core_session(
            CreateSession {
                id: SESSION.into(),
                parent_id: None,
                directory: Some("/tmp/linden-auto-compaction-fixture".into()),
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
    // Cross the 16,384-token window's 85% ceiling while leaving enough
    // actual context for the summary prompt and its output reserve.
    let old_answer = format!(
        "The old decision is established. {}",
        "A".repeat(repeat_count)
    );
    for (id, kind, body) in [
        ("msg_old_user", "user", json!({"text":OLD_QUESTION})),
        (
            "msg_old_answer",
            "assistant",
            json!({
                "executor":{"version":1},
                "parts":[{"type":"text","id":"part_old","text":old_answer}],
                "finish_reason":"stop"
            }),
        ),
        ("msg_latest_user", "user", json!({"text":LATEST_QUESTION})),
    ] {
        store
            .record_message(
                NewMessage {
                    id: id.into(),
                    session_id: SESSION.into(),
                    kind: kind.into(),
                    body,
                    created_at_ms: 2,
                },
                2,
            )
            .unwrap();
    }
    store
}

fn app(store: SessionStore, origin: String, auto_compaction: bool) -> Router {
    app_with_window_and_buffer(store, origin, auto_compaction, 16_384, None)
}

fn app_with_window_and_buffer(
    store: SessionStore,
    origin: String,
    auto_compaction: bool,
    context_limit: u32,
    buffer: Option<u64>,
) -> Router {
    let model = ModelRuntimeConfig::new(
        origin,
        "local-fixture-token",
        ModelSettings {
            protocol: TextProtocol::ChatCompletions,
            model_id: "selected-fixture-model".into(),
            system: Vec::new(),
            tools: Vec::new(),
            max_output_tokens: Some(128),
        },
    )
    .unwrap()
    .with_context_limit(context_limit)
    .unwrap()
    .with_output_limit(128)
    .unwrap()
    // No tools: the budget endpoint cannot count the native tools a turn
    // attaches, so a tool-free model makes it measure exactly what a turn sends.
    .with_tool_support(false)
    .with_auto_compaction(auto_compaction);
    let model = if let Some(buffer) = buffer {
        model.with_compaction_buffer(buffer)
    } else {
        model
    };
    router(
        ServerState::new(store, "test-password".into(), "http://127.0.0.1:0".into())
            .unwrap()
            .with_model(model),
    )
}

async fn next_event(stream: &mut axum::body::BodyDataStream, buffer: &mut String) -> Value {
    loop {
        if let Some(end) = buffer.find("\n\n") {
            let frame = buffer.drain(..end + 2).collect::<String>();
            if let Some(data) = frame.lines().find_map(|line| line.strip_prefix("data: ")) {
                return serde_json::from_str(data.trim()).unwrap();
            }
        }
        let chunk = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("timely SSE event")
            .expect("open SSE stream")
            .expect("valid SSE chunk");
        buffer.push_str(std::str::from_utf8(&chunk).unwrap());
    }
}

async fn run_turn(app: &Router) -> Vec<Value> {
    let response = app
        .clone()
        .oneshot(request(Method::GET, "/api/linden/event"))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.into_body().into_data_stream();
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );

    let (status, accepted) = json_response(
        app.clone(),
        request(Method::POST, &format!("/api/linden/session/{SESSION}/turn")),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{accepted}");
    let run_id = accepted["runID"].as_str().unwrap();
    let mut events = Vec::new();
    for _ in 0..128 {
        let event = next_event(&mut stream, &mut buffer).await;
        if event["type"] == "session.state_invalidated" {
            continue;
        }
        assert_ne!(event["type"], "session.turn.failed", "{event}");
        assert_eq!(event["data"]["runID"], run_id);
        let finished = event["type"] == "session.turn.finished";
        events.push(event);
        if finished {
            assert_eq!(events.last().unwrap()["data"]["status"], "completed");
            return events;
        }
    }
    panic!("turn never finished: {events:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn threshold_summarizes_then_resumes_latest_user_without_manual_control() {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let observed = Arc::new(Mutex::new(Vec::new()));
    let origin = fake_gateway(observed.clone()).await;
    let app = app(history_store(&database), origin, true);

    let events = run_turn(&app).await;
    let completed = events
        .iter()
        .filter(|event| event["type"] == "session.compaction.completed")
        .collect::<Vec<_>>();
    assert_eq!(completed.len(), 1, "exactly one automatic summary");
    assert_eq!(completed[0]["data"]["throughSeq"], 2);
    assert_eq!(events.last().unwrap()["data"]["steps"], 1);

    let requests = observed.lock().unwrap().clone();
    assert!(requests.len() >= 2, "summary precedes normal answer");
    let summary_requests = &requests[..requests.len() - 1];
    let first_summary_messages = role_messages(&summary_requests[0], "user");
    assert_eq!(first_summary_messages.len(), 1);
    let first_prompt = first_summary_messages[0]["content"].as_str().unwrap();
    assert!(first_prompt.contains(OLD_QUESTION));
    for request in summary_requests {
        let summary_messages = role_messages(request, "user");
        assert_eq!(summary_messages.len(), 1);
        let prompt = summary_messages[0]["content"].as_str().unwrap();
        assert!(!prompt.contains(LATEST_QUESTION));
        assert!(request.get("tools").is_none());
        assert!(request.get("tool_choice").is_none());
    }
    assert!(summary_requests.iter().any(|request| {
        role_messages(request, "user").iter().any(|message| {
            message["content"]
                .as_str()
                .is_some_and(|prompt| prompt.contains("The old decision is established."))
        })
    }));
    let answer = requests.last().unwrap();
    let answer_messages = role_messages(answer, "user");
    assert_eq!(answer_messages.len(), 2);
    assert_eq!(answer_messages[0]["content"], SUMMARY);
    assert_eq!(answer_messages[1]["content"], LATEST_QUESTION);
    assert!(!answer
        .to_string()
        .contains("The old decision is established."));

    let history = SessionStore::open(&database)
        .unwrap()
        .messages(SESSION)
        .unwrap();
    assert_eq!(
        history.len(),
        5,
        "raw history is retained with a checkpoint"
    );
    assert_eq!(history[3].kind, "compaction");
    assert_eq!(history[3].body["checkpoint"]["through_seq"], 2);
    assert_eq!(history[3].body["resume_pending"], true);
    assert_eq!(history[4].kind, "assistant");
    assert_eq!(history[4].body["parts"][0]["text"], ANSWER);
    assert!(SessionStore::open(&database)
        .unwrap()
        .inbox(SESSION)
        .unwrap()
        .is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disabled_auto_compaction_sends_original_context_without_summary() {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let observed = Arc::new(Mutex::new(Vec::new()));
    let origin = fake_gateway(observed.clone()).await;
    let app = app(history_store(&database), origin, false);

    let events = run_turn(&app).await;
    assert!(events
        .iter()
        .all(|event| event["type"] != "session.compaction.completed"));
    assert_eq!(events.last().unwrap()["data"]["steps"], 1);

    let requests = observed.lock().unwrap().clone();
    assert_eq!(requests.len(), 1);
    let user_messages = role_messages(&requests[0], "user");
    let assistant_messages = role_messages(&requests[0], "assistant");
    assert_eq!(user_messages.len(), 2);
    assert_eq!(assistant_messages.len(), 1);
    assert_eq!(user_messages[0]["content"], OLD_QUESTION);
    assert!(assistant_messages[0]["content"]
        .as_str()
        .unwrap()
        .contains("The old decision is established."));
    assert_eq!(user_messages[1]["content"], LATEST_QUESTION);

    let history = SessionStore::open(&database)
        .unwrap()
        .messages(SESSION)
        .unwrap();
    assert_eq!(history.len(), 4);
    assert!(history.iter().all(|message| message.kind != "compaction"));
    assert_eq!(history[3].body["parts"][0]["text"], ANSWER);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn configured_buffer_matches_read_only_budget_and_auto_threshold() {
    for (buffer, expected_ceiling, expected_summary) in [
        (Some(2_048), 6_144, true),
        (None, 6_964, false),
        (Some(8_192), 6_964, false),
    ] {
        let temp = TempDir::new().unwrap();
        let database = temp.path().join("sessions.sqlite");
        let observed = Arc::new(Mutex::new(Vec::new()));
        let origin = fake_gateway(observed.clone()).await;
        let app = app_with_window_and_buffer(
            history_store_with_repeat_count(&database, 19_000),
            origin,
            true,
            8_192,
            buffer,
        );
        let (status, budget) = json_response(
            app.clone(),
            request(
                Method::GET,
                &format!("/api/linden/session/{SESSION}/budget"),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{budget}");
        assert_eq!(budget["data"]["ceiling"], expected_ceiling);
        let used = budget["data"]["used"].as_u64().unwrap();
        assert!((6_144..6_964).contains(&used), "unexpected used={used}");

        let events = run_turn(&app).await;
        let summary_count = events
            .iter()
            .filter(|event| event["type"] == "session.compaction.completed")
            .count();
        assert_eq!(
            summary_count,
            usize::from(expected_summary),
            "buffer={buffer:?}"
        );
        let requests = observed.lock().unwrap();
        assert_eq!(
            requests.len() > 1,
            expected_summary,
            "buffer={buffer:?}; requests={}",
            requests.len()
        );
    }
}

/// A long tool output after the latest question: trimming it leaves the next
/// request far below the threshold, so no summary is written even though an
/// older exchange could be summarized.
fn tool_output_store(
    database: &std::path::Path,
    old_answer_len: usize,
    tool_output_len: usize,
) -> SessionStore {
    let mut store = history_store_with_repeat_count(database, old_answer_len);
    let output = format!(
        "LONG_OUTPUT_START {} LONG_OUTPUT_END",
        "x".repeat(tool_output_len)
    );
    for (id, kind, body) in [
        (
            "msg_tool_call",
            "assistant",
            json!({
                "executor":{"version":1},
                "parts":[{"type":"tool_call","id":"call_long","name":"run","input":{}}],
                "finish_reason":"tool_calls"
            }),
        ),
        (
            "msg_tool_result",
            "tool",
            json!({
                "executor":{"version":1},
                "tool_call_id":"call_long",
                "name":"run",
                "result":{"output":output},
                "is_error":false
            }),
        ),
    ] {
        store
            .record_message(
                NewMessage {
                    id: id.into(),
                    session_id: SESSION.into(),
                    kind: kind.into(),
                    body,
                    created_at_ms: 3,
                },
                3,
            )
            .unwrap();
    }
    store
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trimming_long_tool_outputs_replaces_a_summary_when_it_is_enough() {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let observed = Arc::new(Mutex::new(Vec::new()));
    let origin = fake_gateway(observed.clone()).await;
    let app = app(tool_output_store(&database, 10, 60_000), origin, true);

    let events = run_turn(&app).await;
    let completed = events
        .iter()
        .filter(|event| event["type"] == "session.compaction.completed")
        .collect::<Vec<_>>();
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0]["data"]["trimmed"], true);
    let requests = observed.lock().unwrap().clone();
    assert_eq!(requests.len(), 1, "no summary request");
    let sent = requests[0].to_string();
    assert!(sent.contains("characters omitted"));
    assert!(sent.contains("LONG_OUTPUT_START"));
    assert!(sent.contains("LONG_OUTPUT_END"));
    assert!(sent.contains(OLD_QUESTION), "the conversation is kept");
    assert!(sent.len() < 20_000);

    let store = SessionStore::open(&database).unwrap();
    let history = store.messages(SESSION).unwrap();
    let marker = history
        .iter()
        .find(|message| message.kind == "compaction")
        .unwrap();
    assert_eq!(marker.body["trim"]["through_seq"], 5);
    assert!(marker.body.get("checkpoint").is_none());
    // The stored output is untouched; only what a model reads is shortened.
    assert!(history.iter().any(|message| message.kind == "tool"
        && message.body["result"]["output"].as_str().unwrap().len() > 60_000));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_window_still_trims_a_huge_old_tool_result_at_an_epoch_boundary() {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let observed = Arc::new(Mutex::new(Vec::new()));
    let origin = fake_gateway(observed.clone()).await;
    let app = app_with_window_and_buffer(
        tool_output_store(&database, 10, 560_000),
        origin,
        true,
        1_048_576,
        None,
    );

    let events = run_turn(&app).await;
    assert!(events.iter().any(|event| {
        event["type"] == "session.compaction.completed" && event["data"]["trimmed"] == true
    }));
    let requests = observed.lock().unwrap().clone();
    assert_eq!(requests.len(), 1, "trimming needs no model summary request");
    let sent = requests[0].to_string();
    assert!(sent.contains("characters omitted"));
    assert!(sent.contains("LONG_OUTPUT_START"));
    assert!(sent.contains("LONG_OUTPUT_END"));
    assert!(sent.len() < 20_000);
    let history = SessionStore::open(&database)
        .unwrap()
        .messages(SESSION)
        .unwrap();
    let marker = history
        .iter()
        .find(|message| message.kind == "compaction")
        .unwrap();
    assert_eq!(marker.body["trim"]["through_seq"], 5);
    assert!(history.iter().any(|message| message.kind == "tool"
        && message.body["result"]["output"].as_str().unwrap().len() > 560_000));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_summary_follows_when_trimming_is_not_enough() {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let observed = Arc::new(Mutex::new(Vec::new()));
    let origin = fake_gateway(observed.clone()).await;
    let app = app(tool_output_store(&database, 30_000, 60_000), origin, true);

    let events = run_turn(&app).await;
    let completed = events
        .iter()
        .filter(|event| event["type"] == "session.compaction.completed")
        .collect::<Vec<_>>();
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0]["data"]["throughSeq"], 2);
    let requests = observed.lock().unwrap().clone();
    let summary = requests
        .iter()
        .find(|request| request.to_string().contains("You are compacting"))
        .expect("a summary request");
    // The summary input carries the old exchange; long outputs keep start and end.
    assert!(summary
        .to_string()
        .contains("The old decision is established."));
    // What the summary kept after its prefix is trimmed as well.
    let answer = requests.last().unwrap().to_string();
    assert!(answer.contains("characters omitted"));
    assert!(answer.len() < 20_000);
}
