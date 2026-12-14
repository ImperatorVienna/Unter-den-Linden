use axum::body::{to_bytes, Body};
use axum::http::{header, HeaderMap, Method, Request, StatusCode};
use axum::response::IntoResponse;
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

const SESSION: &str = "ses_manual_compaction";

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
                let call = {
                    let mut requests = observed.lock().unwrap();
                    requests.push(body);
                    requests.len()
                };
                let stream = match call {
                    1 => chat_stream("The earlier question was answered."),
                    2 => chat_stream("Answer to the latest question."),
                    _ => panic!("unexpected third model request"),
                };
                ([(header::CONTENT_TYPE, "text/event-stream")], stream)
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, gateway).await.unwrap() });
    origin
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

fn history_store(database: &std::path::Path) -> SessionStore {
    let mut store = SessionStore::open(database).unwrap();
    let input = CreateSession {
        id: SESSION.into(),
        parent_id: None,
        directory: Some("/tmp/linden-compaction-fixture".into()),
        title: None,
        permissions: None,
        metadata: None,
        now_ms: 1,
    };
    store
        .create_core_session(
            input,
            Some((
                &linden_session_store::SessionWorkspace::default(),
                &serde_json::json!([]),
            )),
        )
        .unwrap();
    for (id, kind, body) in [
        ("msg_old_user", "user", json!({"text":"old question"})),
        (
            "msg_old_answer",
            "assistant",
            json!({
                "executor":{"version":1},
                "parts":[{"type":"text","id":"part_old","text":"old answer"}],
                "finish_reason":"stop"
            }),
        ),
        ("msg_latest_user", "user", json!({"text":"latest question"})),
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manual_compaction_route_summarizes_then_resumes_pending_reply() {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let observed = Arc::new(Mutex::new(Vec::new()));
    let origin = fake_gateway(observed.clone()).await;
    let settings = ModelSettings {
        protocol: TextProtocol::ChatCompletions,
        model_id: "selected-fixture-model".into(),
        system: Vec::new(),
        tools: Vec::new(),
        max_output_tokens: Some(512),
    };
    let config = ModelRuntimeConfig::new(origin, "local-fixture-token", settings)
        .unwrap()
        .with_context_limit(8_192)
        .unwrap()
        .with_output_limit(1_024)
        .unwrap();
    let state = ServerState::new(
        history_store(&database),
        "test-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_model(config);
    let app = router(state);

    let (status, accepted) = json_response(
        app.clone(),
        request(
            Method::POST,
            &format!("/api/linden/session/{SESSION}/inbox"),
            Some(json!({
                "id":"msg_manual_compact",
                "kind":"compaction",
                "payload":{},
                "delivery":"steer"
            })),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(accepted["status"], "enqueued");

    let response = app
        .clone()
        .oneshot(request(Method::GET, "/api/linden/event", None))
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
        request(
            Method::POST,
            &format!("/api/linden/session/{SESSION}/turn"),
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let run_id = accepted["runID"].as_str().unwrap();
    let mut saw_summary = false;
    let mut saw_finished = false;
    for _ in 0..16 {
        let event = next_event(&mut stream, &mut buffer).await;
        assert_ne!(event["type"], "session.turn.failed", "{event}");
        if event["type"] == "session.compaction.completed" {
            assert_eq!(event["data"]["runID"], run_id);
            assert_eq!(event["data"]["sessionID"], SESSION);
            assert_eq!(event["data"]["throughSeq"], 2);
            saw_summary = true;
        }
        if event["type"] == "session.turn.finished" {
            assert_eq!(event["data"]["status"], "completed");
            saw_finished = true;
            break;
        }
    }
    assert!(saw_summary, "summary completion was not published");
    assert!(saw_finished, "turn did not finish");

    let requests = observed.lock().unwrap().clone();
    assert_eq!(requests.len(), 2, "one summary step, then one reply step");
    assert!(requests
        .iter()
        .all(|item| item["model"] == "selected-fixture-model"));
    let summary_messages = role_messages(&requests[0], "user");
    assert_eq!(summary_messages.len(), 1);
    let summary_prompt = summary_messages[0]["content"].as_str().unwrap();
    assert!(summary_prompt.contains("old question"));
    assert!(summary_prompt.contains("old answer"));
    assert!(!summary_prompt.contains("latest question"));
    assert!(requests[0].get("tools").is_none());
    assert!(requests[0].get("tool_choice").is_none());
    let reply_messages = role_messages(&requests[1], "user");
    assert_eq!(reply_messages.len(), 2);
    assert_eq!(
        reply_messages[0]["content"],
        "The earlier question was answered."
    );
    assert_eq!(reply_messages[1]["content"], "latest question");

    let (status, history) = json_response(
        app,
        request(
            Method::GET,
            &format!("/api/linden/session/{SESSION}/message"),
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let messages = history["data"].as_array().unwrap();
    assert_eq!(messages.len(), 5);
    assert_eq!(messages[0]["body"]["text"], "old question");
    assert_eq!(messages[1]["body"]["parts"][0]["text"], "old answer");
    assert_eq!(messages[2]["body"]["text"], "latest question");
    assert_eq!(messages[3]["kind"], "compaction");
    assert_eq!(messages[3]["body"]["checkpoint"]["through_seq"], 2);
    assert_eq!(messages[3]["body"]["resume_pending"], true);
    assert_eq!(messages[4]["kind"], "assistant");
    assert_eq!(
        messages[4]["body"]["parts"][0]["text"],
        "Answer to the latest question."
    );
    assert!(SessionStore::open(&database)
        .unwrap()
        .inbox(SESSION)
        .unwrap()
        .is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manual_media_compaction_preserves_latest_attachments_in_next_model_request() {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&database).unwrap();
    store
        .create_core_session(
            CreateSession {
                id: SESSION.into(),
                parent_id: None,
                directory: Some("/tmp/linden-compaction-media-fixture".into()),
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
    let latest = json!({
        "executor":{"version":1},
        "text":"latest question",
        "parts":[
            {"type":"text","text":"latest question"},
            {"type":"media","kind":"image","mime_type":"image/png","location":"data:image/png;base64,TkVXX0lNQUdF","filename":"new.png"},
            {"type":"media","kind":"video","mime_type":"video/mp4","location":"https://media.example/new.mp4","filename":"new.mp4"},
            {"type":"media","kind":"document","mime_type":"application/pdf","location":"data:application/pdf;base64,TkVXX1BERg==","filename":"new.pdf"}
        ]
    });
    for (id, kind, body) in [
        (
            "msg_old_user_media",
            "user",
            json!({"executor":{"version":1},"text":"old question","parts":[
                {"type":"text","text":"old question"},
                {"type":"media","kind":"image","mime_type":"image/png","location":"data:image/png;base64,T0xEX0lNQUdF"}
            ]}),
        ),
        (
            "msg_old_answer_media",
            "assistant",
            json!({"executor":{"version":1},"parts":[{"type":"text","text":"old answer"}],"finish_reason":"stop"}),
        ),
        ("msg_latest_user_media", "user", latest.clone()),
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
    let observed = Arc::new(Mutex::new(Vec::new()));
    let origin = fake_gateway(observed.clone()).await;
    let config = ModelRuntimeConfig::new(
        origin,
        "local-fixture-token",
        ModelSettings {
            protocol: TextProtocol::ChatCompletions,
            model_id: "selected-fixture-model".into(),
            system: Vec::new(),
            tools: Vec::new(),
            max_output_tokens: Some(512),
        },
    )
    .unwrap()
    .with_context_limit(8_192)
    .unwrap()
    .with_output_limit(1_024)
    .unwrap();
    let app = router(
        ServerState::new(store, "test-password".into(), "http://127.0.0.1:0".into())
            .unwrap()
            .with_model(config),
    );
    let (status, _) = json_response(
        app.clone(),
        request(
            Method::POST,
            &format!("/api/linden/session/{SESSION}/inbox"),
            Some(json!({"id":"msg_media_compact","kind":"compaction","payload":{},"delivery":"steer"})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let response = app
        .clone()
        .oneshot(request(Method::GET, "/api/linden/event", None))
        .await
        .unwrap();
    let mut stream = response.into_body().into_data_stream();
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );
    let (status, _) = json_response(
        app,
        request(
            Method::POST,
            &format!("/api/linden/session/{SESSION}/turn"),
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    for _ in 0..16 {
        let event = next_event(&mut stream, &mut buffer).await;
        assert_ne!(event["type"], "session.turn.failed", "{event}");
        if event["type"] == "session.turn.finished" {
            break;
        }
    }
    let requests = observed.lock().unwrap().clone();
    assert_eq!(requests.len(), 2);
    let summary_messages = role_messages(&requests[0], "user");
    assert_eq!(summary_messages.len(), 1);
    let prompt = summary_messages[0]["content"].as_str().unwrap();
    assert!(prompt.contains("[older image attachment omitted; content unavailable]"));
    assert!(!prompt.contains("T0xEX0lNQUdF"));
    assert!(!prompt.contains("latest question"));
    let reply_messages = role_messages(&requests[1], "user");
    assert_eq!(reply_messages.len(), 2);
    assert!(reply_messages[0]["content"]
        .as_str()
        .unwrap()
        .contains("images=1"));
    let content = &reply_messages[1]["content"];
    assert_eq!(content[0]["text"], "latest question");
    assert_eq!(
        content[1]["image_url"]["url"],
        "data:image/png;base64,TkVXX0lNQUdF"
    );
    assert_eq!(
        content[2]["video_url"]["url"],
        "https://media.example/new.mp4"
    );
    assert_eq!(
        content[3]["file"]["file_data"],
        "data:application/pdf;base64,TkVXX1BERg=="
    );
    assert_eq!(content[3]["file"]["filename"], "new.pdf");
    let history = SessionStore::open(&database)
        .unwrap()
        .messages(SESSION)
        .unwrap();
    assert_eq!(history[2].body, latest);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_summary_keeps_control_pending_and_does_not_publish_partial_reply() {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let gateway = Router::new().route(
        "/v1/chat/completions",
        post(|Json(body): Json<Value>| async move {
            assert_eq!(body["model"], "selected-fixture-model");
            assert!(body.get("tools").is_none());
            (
                [(header::CONTENT_TYPE, "text/event-stream")],
                format!(
                    "data: {}\n\ndata: [DONE]\n\n",
                    json!({"choices":[{"delta":{"content":"partial"},"finish_reason":"length"}]})
                ),
            )
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, gateway).await.unwrap() });
    let config = ModelRuntimeConfig::new(
        origin,
        "local-fixture-token",
        ModelSettings {
            protocol: TextProtocol::ChatCompletions,
            model_id: "selected-fixture-model".into(),
            system: Vec::new(),
            tools: Vec::new(),
            max_output_tokens: Some(512),
        },
    )
    .unwrap()
    .with_context_limit(8_192)
    .unwrap()
    .with_output_limit(1_024)
    .unwrap();
    let app = router(
        ServerState::new(
            history_store(&database),
            "test-password".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap()
        .with_model(config),
    );
    let (status, _) = json_response(
        app.clone(),
        request(
            Method::POST,
            &format!("/api/linden/session/{SESSION}/inbox"),
            Some(json!({"id":"msg_manual_compact","kind":"compaction","payload":{}})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let response = app
        .clone()
        .oneshot(request(Method::GET, "/api/linden/event", None))
        .await
        .unwrap();
    let mut stream = response.into_body().into_data_stream();
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );
    let (status, _) = json_response(
        app.clone(),
        request(
            Method::POST,
            &format!("/api/linden/session/{SESSION}/turn"),
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let mut awaiting = false;
    for _ in 0..16 {
        let event = next_event(&mut stream, &mut buffer).await;
        assert_ne!(event["type"], "session.compaction.completed", "{event}");
        assert_ne!(event["type"], "session.turn.failed", "{event}");
        if event["type"] == "session.turn.finished" {
            assert_eq!(event["data"]["status"], "awaiting_request");
            awaiting = true;
            break;
        }
    }
    assert!(awaiting, "partial summary must leave a user choice");
    let store = SessionStore::open(&database).unwrap();
    let history = store.messages(SESSION).unwrap();
    assert_eq!(history.len(), 3);
    assert!(history.iter().all(|message| message.kind != "compaction"));
    let controls = store.inbox(SESSION).unwrap();
    assert_eq!(controls.len(), 1);
    assert_eq!(controls[0].id, "msg_manual_compact");
    assert_eq!(store.pending_requests(SESSION).unwrap().len(), 1);
}

struct ExternalFixtureSummary {
    prompts: Arc<Mutex<Vec<String>>>,
    fail: bool,
}

impl linden_executor::compaction::SummaryGenerator for ExternalFixtureSummary {
    fn summarize(
        &mut self,
        prompt: &str,
        _cancel: &dyn linden_tool_api::Cancellation,
    ) -> Result<linden_executor::compaction::GeneratedSummary, linden_executor::ModelFailure> {
        self.prompts.lock().unwrap().push(prompt.to_owned());
        if self.fail {
            Err(linden_executor::ModelFailure::Failed(
                "external summary unavailable".into(),
            ))
        } else {
            Ok(linden_executor::compaction::GeneratedSummary::from_host(
                "External summary of the earlier exchange.",
            ))
        }
    }
}

async fn fake_reply_gateway(observed: Arc<Mutex<Vec<Value>>>) -> String {
    let gateway = Router::new().route(
        "/v1/chat/completions",
        post(move |Json(body): Json<Value>| {
            let observed = observed.clone();
            async move {
                observed.lock().unwrap().push(body);
                (
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    chat_stream("Current model reply."),
                )
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, gateway).await.unwrap() });
    origin
}

fn model_without_compaction_limits(origin: String) -> ModelRuntimeConfig {
    ModelRuntimeConfig::new(
        origin,
        "local-fixture-token",
        ModelSettings {
            protocol: TextProtocol::ChatCompletions,
            model_id: "selected-fixture-model".into(),
            system: Vec::new(),
            tools: Vec::new(),
            max_output_tokens: Some(512),
        },
    )
    .unwrap()
}

async fn enqueue_manual_compaction(app: &Router) {
    let (status, accepted) = json_response(
        app.clone(),
        request(
            Method::POST,
            &format!("/api/linden/session/{SESSION}/inbox"),
            Some(json!({
                "id":"msg_manual_compact",
                "kind":"compaction",
                "payload":{},
                "delivery":"steer"
            })),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(accepted["status"], "enqueued");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn selected_external_summary_commits_and_only_reply_uses_current_model() {
    use linden_server::{CompactionBackendSelection, ExternalSummaryBackend};
    use std::sync::atomic::{AtomicUsize, Ordering};

    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let observed = Arc::new(Mutex::new(Vec::new()));
    let origin = fake_reply_gateway(observed.clone()).await;
    let prompts = Arc::new(Mutex::new(Vec::new()));
    let selections = Arc::new(AtomicUsize::new(0));
    let selected_prompts = prompts.clone();
    let selected_count = selections.clone();
    let state = ServerState::new(
        history_store(&database),
        "test-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_model(model_without_compaction_limits(origin))
    .with_compaction_selector(move |session, _| {
        assert_eq!(session.id, SESSION);
        selected_count.fetch_add(1, Ordering::SeqCst);
        Ok(CompactionBackendSelection::External(
            ExternalSummaryBackend {
                backend_id: "fixture-external".into(),
                input_budget_tokens: 2_000,
                generator: Box::new(ExternalFixtureSummary {
                    prompts: selected_prompts.clone(),
                    fail: false,
                }),
            },
        ))
    });
    let app = router(state);
    enqueue_manual_compaction(&app).await;
    let response = app
        .clone()
        .oneshot(request(Method::GET, "/api/linden/event", None))
        .await
        .unwrap();
    let mut stream = response.into_body().into_data_stream();
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );
    let (status, _) = json_response(
        app.clone(),
        request(
            Method::POST,
            &format!("/api/linden/session/{SESSION}/turn"),
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let mut completed = false;
    let mut finished = false;
    for _ in 0..16 {
        let event = next_event(&mut stream, &mut buffer).await;
        assert_ne!(event["type"], "session.turn.failed", "{event}");
        match event["type"].as_str() {
            Some("session.compaction.completed") => completed = true,
            Some("session.turn.finished") => {
                finished = true;
                break;
            }
            _ => {}
        }
    }
    assert!(completed && finished);
    assert_eq!(selections.load(Ordering::SeqCst), 1);
    let captured_prompts = prompts.lock().unwrap();
    assert_eq!(captured_prompts.len(), 1);
    assert!(captured_prompts[0].contains("old question"));
    assert!(!captured_prompts[0].contains("latest question"));
    let requests = observed.lock().unwrap();
    assert_eq!(
        requests.len(),
        1,
        "external summary never calls current model"
    );
    assert_eq!(requests[0]["model"], "selected-fixture-model");
    let reply_messages = role_messages(&requests[0], "user");
    assert_eq!(reply_messages.len(), 2);
    assert_eq!(
        reply_messages[0]["content"],
        "External summary of the earlier exchange."
    );
    assert_eq!(reply_messages[1]["content"], "latest question");
    let store = SessionStore::open(&database).unwrap();
    assert!(store.inbox(SESSION).unwrap().is_empty());
    assert_eq!(store.messages(SESSION).unwrap()[3].kind, "compaction");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_external_summary_keeps_control_and_never_falls_back_to_current_model() {
    use linden_server::{CompactionBackendSelection, ExternalSummaryBackend};

    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let observed = Arc::new(Mutex::new(Vec::new()));
    let origin = fake_reply_gateway(observed.clone()).await;
    let prompts = Arc::new(Mutex::new(Vec::new()));
    let selected_prompts = prompts.clone();
    let app = router(
        ServerState::new(
            history_store(&database),
            "test-password".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap()
        .with_model(model_without_compaction_limits(origin))
        .with_compaction_selector(move |_, _| {
            Ok(CompactionBackendSelection::External(
                ExternalSummaryBackend {
                    backend_id: "fixture-external".into(),
                    input_budget_tokens: 2_000,
                    generator: Box::new(ExternalFixtureSummary {
                        prompts: selected_prompts.clone(),
                        fail: true,
                    }),
                },
            ))
        }),
    );
    enqueue_manual_compaction(&app).await;
    let response = app
        .clone()
        .oneshot(request(Method::GET, "/api/linden/event", None))
        .await
        .unwrap();
    let mut stream = response.into_body().into_data_stream();
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );
    let (status, _) = json_response(
        app,
        request(
            Method::POST,
            &format!("/api/linden/session/{SESSION}/turn"),
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let mut awaiting = false;
    for _ in 0..16 {
        let event = next_event(&mut stream, &mut buffer).await;
        assert_ne!(event["type"], "session.compaction.completed", "{event}");
        assert_ne!(event["type"], "session.turn.failed", "{event}");
        if event["type"] == "session.turn.finished" {
            assert_eq!(event["data"]["status"], "awaiting_request");
            awaiting = true;
            break;
        }
    }
    assert!(awaiting);
    assert_eq!(prompts.lock().unwrap().len(), 1);
    assert!(observed.lock().unwrap().is_empty());
    let store = SessionStore::open(&database).unwrap();
    assert_eq!(store.messages(SESSION).unwrap().len(), 3);
    assert_eq!(store.inbox(SESSION).unwrap()[0].id, "msg_manual_compact");
    assert_eq!(store.pending_requests(SESSION).unwrap().len(), 1);
}

struct CancelledFixtureSummary;

impl linden_executor::compaction::SummaryGenerator for CancelledFixtureSummary {
    fn summarize(
        &mut self,
        _prompt: &str,
        _cancel: &dyn linden_tool_api::Cancellation,
    ) -> Result<linden_executor::compaction::GeneratedSummary, linden_executor::ModelFailure> {
        Err(linden_executor::ModelFailure::Cancelled)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_summary_interrupts_turn_and_preserves_pending_control() {
    use linden_server::{CompactionBackendSelection, ExternalSummaryBackend};

    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let observed = Arc::new(Mutex::new(Vec::new()));
    let origin = fake_reply_gateway(observed.clone()).await;
    let app = router(
        ServerState::new(
            history_store(&database),
            "test-password".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap()
        .with_model(model_without_compaction_limits(origin))
        .with_compaction_selector(|_, _| {
            Ok(CompactionBackendSelection::External(
                ExternalSummaryBackend {
                    backend_id: "fixture-external".into(),
                    input_budget_tokens: 2_000,
                    generator: Box::new(CancelledFixtureSummary),
                },
            ))
        }),
    );
    enqueue_manual_compaction(&app).await;
    let response = app
        .clone()
        .oneshot(request(Method::GET, "/api/linden/event", None))
        .await
        .unwrap();
    let mut stream = response.into_body().into_data_stream();
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );
    let (status, _) = json_response(
        app,
        request(
            Method::POST,
            &format!("/api/linden/session/{SESSION}/turn"),
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let mut outcome = None;
    for _ in 0..16 {
        let event = next_event(&mut stream, &mut buffer).await;
        assert_ne!(event["type"], "session.turn.failed", "{event}");
        assert_ne!(event["type"], "session.compaction.completed", "{event}");
        if event["type"] == "session.turn.finished" {
            outcome = Some(event);
            break;
        }
    }
    assert_eq!(outcome.unwrap()["data"]["status"], "interrupted");
    assert!(observed.lock().unwrap().is_empty());
    let store = SessionStore::open(&database).unwrap();
    assert_eq!(store.messages(SESSION).unwrap().len(), 3);
    assert_eq!(store.inbox(SESSION).unwrap()[0].id, "msg_manual_compact");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unavailable_external_selection_fails_without_model_fallback() {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let observed = Arc::new(Mutex::new(Vec::new()));
    let origin = fake_reply_gateway(observed.clone()).await;
    let app = router(
        ServerState::new(
            history_store(&database),
            "test-password".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap()
        .with_model(model_without_compaction_limits(origin))
        .with_compaction_selector(|_, _| Err("external summary service unavailable".into())),
    );
    enqueue_manual_compaction(&app).await;
    let response = app
        .clone()
        .oneshot(request(Method::GET, "/api/linden/event", None))
        .await
        .unwrap();
    let mut stream = response.into_body().into_data_stream();
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );
    let (status, _) = json_response(
        app,
        request(
            Method::POST,
            &format!("/api/linden/session/{SESSION}/turn"),
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let mut awaiting = false;
    for _ in 0..16 {
        let event = next_event(&mut stream, &mut buffer).await;
        assert_ne!(event["type"], "session.compaction.completed", "{event}");
        assert_ne!(event["type"], "session.turn.failed", "{event}");
        if event["type"] == "session.turn.finished" {
            assert_eq!(event["data"]["status"], "awaiting_request");
            awaiting = true;
            break;
        }
    }
    assert!(awaiting);
    assert!(observed.lock().unwrap().is_empty());
    let store = SessionStore::open(&database).unwrap();
    assert_eq!(store.messages(SESSION).unwrap().len(), 3);
    assert_eq!(store.inbox(SESSION).unwrap()[0].id, "msg_manual_compact");
    assert_eq!(store.pending_requests(SESSION).unwrap().len(), 1);
}

async fn overflow_gateway(
    observed: Arc<Mutex<Vec<Value>>>,
    overflow_after_summary: bool,
) -> String {
    let gateway = Router::new().route(
        "/v1/chat/completions",
        post(move |headers: HeaderMap, Json(body): Json<Value>| {
            let observed = observed.clone();
            async move {
                assert_eq!(headers[header::AUTHORIZATION], "Bearer local-fixture-token");
                let call = {
                    let mut requests = observed.lock().unwrap();
                    requests.push(body);
                    requests.len()
                };
                if call == 1 || (call == 3 && overflow_after_summary) {
                    return (
                        StatusCode::BAD_REQUEST,
                        Json(json!({"error":{
                            "code":"context_length_exceeded",
                            "message":"The prompt exceeds the model context length."
                        }})),
                    )
                        .into_response();
                }
                let text = match call {
                    2 => "Summary of the earlier exchange.",
                    3 => "Reply after provider overflow recovery.",
                    _ => panic!("unexpected additional model request"),
                };
                (
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    chat_stream(text),
                )
                    .into_response()
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, gateway).await.unwrap() });
    origin
}

async fn overflow_fixture(
    overflow_after_summary: bool,
) -> (TempDir, Router, Arc<Mutex<Vec<Value>>>) {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let observed = Arc::new(Mutex::new(Vec::new()));
    let origin = overflow_gateway(observed.clone(), overflow_after_summary).await;
    let settings = ModelSettings {
        protocol: TextProtocol::ChatCompletions,
        model_id: "selected-fixture-model".into(),
        system: Vec::new(),
        tools: Vec::new(),
        max_output_tokens: Some(512),
    };
    let config = ModelRuntimeConfig::new(origin, "local-fixture-token", settings)
        .unwrap()
        .with_context_limit(8_192)
        .unwrap()
        .with_output_limit(1_024)
        .unwrap();
    let state = ServerState::new(
        history_store(&database),
        "test-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_model(config);
    (temp, router(state), observed)
}

async fn run_overflow_turn(app: &Router) -> Vec<Value> {
    let response = app
        .clone()
        .oneshot(request(Method::GET, "/api/linden/event", None))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.into_body().into_data_stream();
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );
    let (status, _) = json_response(
        app.clone(),
        request(
            Method::POST,
            &format!("/api/linden/session/{SESSION}/turn"),
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let mut events = Vec::new();
    for _ in 0..24 {
        let event = next_event(&mut stream, &mut buffer).await;
        let done = matches!(
            event["type"].as_str(),
            Some("session.turn.finished" | "session.turn.failed")
        );
        events.push(event);
        if done {
            return events;
        }
    }
    panic!("turn did not reach a terminal event: {events:?}")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_context_overflow_compacts_once_then_retries_without_partial_reply() {
    let (temp, app, observed) = overflow_fixture(false).await;
    let events = run_overflow_turn(&app).await;
    assert_eq!(
        events.last().unwrap()["type"],
        "session.turn.finished",
        "{events:?}"
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event["type"] == "session.compaction.completed")
            .count(),
        1
    );
    let calls = observed.lock().unwrap().clone();
    assert_eq!(calls.len(), 3, "failed prompt, summary, resumed prompt");
    let summary_prompt = calls[1]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["role"] == "user")
        .unwrap();
    assert!(summary_prompt["content"]
        .as_str()
        .unwrap()
        .contains("old question"));
    let resumed_summary = calls[2]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["role"] == "user")
        .unwrap();
    assert_eq!(
        resumed_summary["content"],
        "Summary of the earlier exchange."
    );
    let history = SessionStore::open(temp.path().join("sessions.sqlite"))
        .unwrap()
        .messages(SESSION)
        .unwrap();
    assert_eq!(
        history
            .iter()
            .filter(|item| item.kind == "compaction")
            .count(),
        1
    );
    assert_eq!(
        history
            .iter()
            .filter(|item| item.kind == "assistant")
            .count(),
        2
    );
    assert_eq!(
        history.last().unwrap().body["parts"][0]["text"],
        "Reply after provider overflow recovery."
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_overflow_after_recovery_stops_without_second_compaction() {
    let (temp, app, observed) = overflow_fixture(true).await;
    let events = run_overflow_turn(&app).await;
    assert_eq!(
        events.last().unwrap()["type"],
        "session.turn.failed",
        "{events:?}"
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event["type"] == "session.compaction.completed")
            .count(),
        1
    );
    assert_eq!(observed.lock().unwrap().len(), 3);
    assert!(
        events
            .iter()
            .all(|event| event["type"] != "session.step.started"),
        "neither rejected request may create a live assistant"
    );
    let history = SessionStore::open(temp.path().join("sessions.sqlite"))
        .unwrap()
        .messages(SESSION)
        .unwrap();
    assert_eq!(
        history
            .iter()
            .filter(|item| item.kind == "compaction")
            .count(),
        1
    );
    assert_eq!(
        history
            .iter()
            .filter(|item| item.kind == "assistant")
            .count(),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_overflow_without_old_text_does_not_enqueue_compaction() {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&database).unwrap();
    store
        .create_core_session(
            CreateSession {
                id: SESSION.into(),
                parent_id: None,
                directory: Some("/tmp/linden-compaction-fixture".into()),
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
    store
        .record_message(
            NewMessage {
                id: "msg_only_user".into(),
                session_id: SESSION.into(),
                kind: "user".into(),
                body: json!({"text":"a long first question"}),
                created_at_ms: 2,
            },
            2,
        )
        .unwrap();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let origin = overflow_gateway(observed.clone(), false).await;
    let config = ModelRuntimeConfig::new(
        origin,
        "local-fixture-token",
        ModelSettings {
            protocol: TextProtocol::ChatCompletions,
            model_id: "selected-fixture-model".into(),
            system: Vec::new(),
            tools: Vec::new(),
            max_output_tokens: Some(512),
        },
    )
    .unwrap()
    .with_context_limit(8_192)
    .unwrap()
    .with_output_limit(1_024)
    .unwrap();
    let app = router(
        ServerState::new(store, "test-password".into(), "http://127.0.0.1:0".into())
            .unwrap()
            .with_model(config),
    );
    let events = run_overflow_turn(&app).await;
    assert_eq!(events.last().unwrap()["type"], "session.turn.failed");
    assert!(!events
        .iter()
        .any(|event| event["type"] == "session.compaction.completed"));
    assert_eq!(observed.lock().unwrap().len(), 1);
    assert!(events
        .iter()
        .all(|event| event["type"] != "session.step.started"));
    let reopened = SessionStore::open(&database).unwrap();
    assert_eq!(reopened.messages(SESSION).unwrap().len(), 1);
    assert!(reopened.inbox(SESSION).unwrap().is_empty());
}

struct FailFirstExternalSummary {
    calls: Arc<std::sync::atomic::AtomicUsize>,
}

impl linden_executor::compaction::SummaryGenerator for FailFirstExternalSummary {
    fn summarize(
        &mut self,
        _prompt: &str,
        _cancel: &dyn linden_tool_api::Cancellation,
    ) -> Result<linden_executor::compaction::GeneratedSummary, linden_executor::ModelFailure> {
        use std::sync::atomic::Ordering;
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            Err(linden_executor::ModelFailure::Failed(
                "synthetic summary failure".into(),
            ))
        } else {
            Ok(linden_executor::compaction::GeneratedSummary::from_host(
                "Retried summary of the earlier exchange.",
            ))
        }
    }
}

async fn await_turn_status(
    stream: &mut axum::body::BodyDataStream,
    buffer: &mut String,
    expected: &str,
) {
    for _ in 0..24 {
        let event = next_event(stream, buffer).await;
        assert_ne!(event["type"], "session.turn.failed", "{event}");
        if event["type"] == "session.turn.finished" {
            assert_eq!(event["data"]["status"], expected, "{event}");
            return;
        }
    }
    panic!("turn did not reach {expected}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_compaction_form_retry_resumes_same_control_and_model_reply() {
    use linden_server::{CompactionBackendSelection, ExternalSummaryBackend};
    use std::sync::atomic::{AtomicUsize, Ordering};

    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let observed = Arc::new(Mutex::new(Vec::new()));
    let origin = fake_reply_gateway(observed.clone()).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let selected_calls = calls.clone();
    let app = router(
        ServerState::new(
            history_store(&database),
            "test-password".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap()
        .with_model(model_without_compaction_limits(origin))
        .with_compaction_selector(move |_, _| {
            Ok(CompactionBackendSelection::External(
                ExternalSummaryBackend {
                    backend_id: "fixture-external".into(),
                    input_budget_tokens: 2_000,
                    generator: Box::new(FailFirstExternalSummary {
                        calls: selected_calls.clone(),
                    }),
                },
            ))
        }),
    );
    enqueue_manual_compaction(&app).await;
    let response = app
        .clone()
        .oneshot(request(Method::GET, "/api/linden/event", None))
        .await
        .unwrap();
    let mut stream = response.into_body().into_data_stream();
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );
    let (status, _) = json_response(
        app.clone(),
        request(
            Method::POST,
            &format!("/api/linden/session/{SESSION}/turn"),
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    await_turn_status(&mut stream, &mut buffer, "awaiting_request").await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(observed.lock().unwrap().is_empty());

    let (status, pending) = json_response(
        app.clone(),
        request(
            Method::GET,
            &format!("/api/linden/session/{SESSION}/request"),
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let request_id = pending["data"][0]["id"].as_str().unwrap();
    assert_eq!(
        pending["data"][0]["payload"]["backend"]["backendID"],
        "fixture-external"
    );
    let (status, _) = json_response(
        app.clone(),
        request(
            Method::POST,
            &format!("/api/linden/session/{SESSION}/request/{request_id}/reply"),
            Some(json!({"response":{"answers":[["Other"]]}})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, forms) = json_response(
        app.clone(),
        request(
            Method::GET,
            &format!("/api/linden/session/{SESSION}/form"),
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let form_id = forms["data"][0]["id"].as_str().unwrap();
    assert_eq!(forms["data"][0]["metadata"]["kind"], "compaction");
    assert_eq!(
        forms["data"][0]["metadata"]["failure"],
        json!({"reason":"service","code":"synthetic summary failure"})
    );
    assert_eq!(forms["data"][0]["fields"][0]["custom"], false);
    let reply = app
        .clone()
        .oneshot(request(
            Method::POST,
            &format!("/api/linden/session/{SESSION}/form/{form_id}/reply"),
            Some(json!({"answer":{"q0":"Retry"}})),
        ))
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::NO_CONTENT);
    await_turn_status(&mut stream, &mut buffer, "completed").await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(observed.lock().unwrap().len(), 1);
    let store = SessionStore::open(&database).unwrap();
    assert!(store.inbox(SESSION).unwrap().is_empty());
    assert!(store.pending_requests(SESSION).unwrap().is_empty());
    assert!(store
        .messages(SESSION)
        .unwrap()
        .iter()
        .any(|message| message.kind == "compaction"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_compaction_modern_cancel_preserves_queued_user_input() {
    use linden_server::{CompactionBackendSelection, ExternalSummaryBackend};

    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let observed = Arc::new(Mutex::new(Vec::new()));
    let origin = fake_reply_gateway(observed.clone()).await;
    let app = router(
        ServerState::new(
            history_store(&database),
            "test-password".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap()
        .with_model(model_without_compaction_limits(origin))
        .with_compaction_selector(|_, _| {
            Ok(CompactionBackendSelection::External(
                ExternalSummaryBackend {
                    backend_id: "fixture-external".into(),
                    input_budget_tokens: 2_000,
                    generator: Box::new(ExternalFixtureSummary {
                        prompts: Arc::new(Mutex::new(Vec::new())),
                        fail: true,
                    }),
                },
            ))
        }),
    );
    enqueue_manual_compaction(&app).await;
    let response = app
        .clone()
        .oneshot(request(Method::GET, "/api/linden/event", None))
        .await
        .unwrap();
    let mut stream = response.into_body().into_data_stream();
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );
    let (status, _) = json_response(
        app.clone(),
        request(
            Method::POST,
            &format!("/api/linden/session/{SESSION}/turn"),
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    await_turn_status(&mut stream, &mut buffer, "awaiting_request").await;
    let (status, pending) = json_response(
        app.clone(),
        request(
            Method::GET,
            &format!("/api/linden/session/{SESSION}/request"),
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let request_id = pending["data"][0]["id"].as_str().unwrap();
    let (status, _) = json_response(
        app.clone(),
        request(
            Method::POST,
            &format!("/api/linden/session/{SESSION}/inbox"),
            Some(json!({"id":"msg_queued_after_failure","kind":"user","payload":{"text":"queued"},"delivery":"queue"})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, settled) = json_response(
        app,
        request(
            Method::POST,
            &format!("/api/linden/session/{SESSION}/request/{request_id}/reply"),
            Some(json!({"response":{"answers":[["Cancel"]]}})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(settled["resumeQueued"], false);
    assert!(observed.lock().unwrap().is_empty());
    let store = SessionStore::open(&database).unwrap();
    let remaining = store.inbox(SESSION).unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].id, "msg_queued_after_failure");
    assert!(!store.has_execution_claim(SESSION).unwrap());
    assert!(store.pending_requests(SESSION).unwrap().is_empty());
    assert!(store
        .messages(SESSION)
        .unwrap()
        .iter()
        .all(|message| message.kind != "compaction"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compaction_retry_refuses_changed_external_backend_without_calling_it() {
    use linden_server::{CompactionBackendSelection, ExternalSummaryBackend};
    use std::sync::atomic::{AtomicUsize, Ordering};

    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let observed = Arc::new(Mutex::new(Vec::new()));
    let origin = fake_reply_gateway(observed.clone()).await;
    let selections = Arc::new(AtomicUsize::new(0));
    let prompts = Arc::new(Mutex::new(Vec::new()));
    let selected = selections.clone();
    let selected_prompts = prompts.clone();
    let app = router(
        ServerState::new(
            history_store(&database),
            "test-password".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap()
        .with_model(model_without_compaction_limits(origin))
        .with_compaction_selector(move |_, _| {
            let attempt = selected.fetch_add(1, Ordering::SeqCst);
            Ok(CompactionBackendSelection::External(
                ExternalSummaryBackend {
                    backend_id: if attempt == 0 {
                        "backend-a"
                    } else {
                        "backend-b"
                    }
                    .into(),
                    input_budget_tokens: 2_000,
                    generator: Box::new(ExternalFixtureSummary {
                        prompts: selected_prompts.clone(),
                        fail: attempt == 0,
                    }),
                },
            ))
        }),
    );
    enqueue_manual_compaction(&app).await;
    let response = app
        .clone()
        .oneshot(request(Method::GET, "/api/linden/event", None))
        .await
        .unwrap();
    let mut stream = response.into_body().into_data_stream();
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );
    let (status, _) = json_response(
        app.clone(),
        request(
            Method::POST,
            &format!("/api/linden/session/{SESSION}/turn"),
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    await_turn_status(&mut stream, &mut buffer, "awaiting_request").await;
    let (status, pending) = json_response(
        app.clone(),
        request(
            Method::GET,
            &format!("/api/linden/session/{SESSION}/request"),
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let first_id = pending["data"][0]["id"].as_str().unwrap();
    let (status, answer) = json_response(
        app.clone(),
        request(
            Method::POST,
            &format!("/api/linden/session/{SESSION}/request/{first_id}/reply"),
            Some(json!({"response":{"answers":[["Retry"]]}})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(answer["resumeQueued"], true);
    await_turn_status(&mut stream, &mut buffer, "awaiting_request").await;
    assert_eq!(selections.load(Ordering::SeqCst), 2);
    assert_eq!(
        prompts.lock().unwrap().len(),
        1,
        "changed backend was not called"
    );
    assert!(observed.lock().unwrap().is_empty());
    let (status, pending) = json_response(
        app,
        request(
            Method::GET,
            &format!("/api/linden/session/{SESSION}/request"),
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_ne!(pending["data"][0]["id"], first_id);
    assert_eq!(
        pending["data"][0]["payload"]["backend"]["backendID"],
        "backend-a"
    );
    let store = SessionStore::open(&database).unwrap();
    assert_eq!(store.inbox(SESSION).unwrap().len(), 1);
    assert!(store.has_execution_claim(SESSION).unwrap());
}
