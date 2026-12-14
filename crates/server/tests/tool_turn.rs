use axum::body::Body;
use axum::http::{header, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use linden_model_adapter::ModelSettings;
use linden_protocol::{TextProtocol, ToolDefinition};
#[cfg(feature = "coding")]
use linden_server::PreSessionWorkGrants;
use linden_server::{router, ModelRuntimeConfig, ServerState, ToolRuntime};
use linden_session_store::{RequestStatus, SessionStore};
use linden_tool_api::Cancellation;
use linden_tool_router::{
    ApprovalContext, ApprovalPolicy, BackendFailure, InvocationTicket, LocalBackend, McpBackend,
    PolicyDecision, ToolRouter, WorkspaceAccess,
};
use serde_json::{json, Map, Value};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tokio::net::TcpListener;

const SESSION: &str = "ses_tool_turn";

struct CountingLocal(Arc<AtomicUsize>);

impl LocalBackend for CountingLocal {
    fn invoke(
        &mut self,
        tool_id: &str,
        input: &Map<String, Value>,
        authorized_path: Option<&Path>,
        _cancel: &dyn Cancellation,
    ) -> Result<Value, BackendFailure> {
        assert_eq!(tool_id, "fixture_tool");
        assert_eq!(input.get("value"), Some(&json!("sample")));
        assert!(authorized_path.is_none());
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(json!({"result":"fixture result"}))
    }
}

struct AllowQuestion;

impl ApprovalPolicy for AllowQuestion {
    fn decide(&self, _context: ApprovalContext<'_>) -> PolicyDecision {
        PolicyDecision::Allow
    }
}

struct NoMcp;

impl McpBackend for NoMcp {
    fn invoke(
        &mut self,
        _server_id: &str,
        _tool_name: &str,
        _input: &Map<String, Value>,
        _ticket: &InvocationTicket,
        _cancel: &dyn Cancellation,
    ) -> Result<Value, BackendFailure> {
        panic!("MCP backend must not run")
    }
}

fn tool_settings() -> ModelSettings {
    ModelSettings {
        protocol: TextProtocol::ChatCompletions,
        model_id: "test-model".into(),
        system: Vec::new(),
        tools: Vec::new(),
        max_output_tokens: Some(64),
    }
}

async fn fake_gateway(requests: Arc<Mutex<Vec<Value>>>) -> String {
    let gateway = Router::new().route(
        "/v1/chat/completions",
        post(move |Json(request): Json<Value>| {
            let requests = requests.clone();
            async move {
                let call = {
                    let mut requests = requests.lock().unwrap();
                    requests.push(request);
                    requests.len()
                };
                let frames = match call {
                    1 => vec![
                        json!({"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_fixture_1","function":{"name":"fixture_tool","arguments":"{\"value\":"}}]}}]}),
                        json!({"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"sample\"}"}}]}}]}),
                        json!({"choices":[{"delta":{},"finish_reason":"tool_calls"}]}),
                    ],
                    2 => vec![json!({"choices":[{"delta":{"content":"after tool"},"finish_reason":"stop"}]})],
                    _ => panic!("unexpected model call"),
                };
                let frames = frames
                    .into_iter()
                    .map(|frame| format!("data: {frame}\n\n"))
                    .collect::<String>();
                (
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    Body::from(format!("{frames}data: [DONE]\n\n")),
                )
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, gateway).await.unwrap() });
    origin
}

async fn next_event(stream: &mut reqwest::Response, buffer: &mut String) -> Value {
    loop {
        if let Some(end) = buffer.find("\n\n") {
            let frame = buffer.drain(..end + 2).collect::<String>();
            if let Some(data) = frame.lines().find_map(|line| line.strip_prefix("data: ")) {
                return serde_json::from_str(data.trim()).unwrap();
            }
        }
        let chunk = tokio::time::timeout(Duration::from_secs(5), stream.chunk())
            .await
            .expect("timely SSE event")
            .unwrap()
            .expect("open SSE stream");
        buffer.push_str(std::str::from_utf8(&chunk).unwrap());
    }
}

async fn expect_event(stream: &mut reqwest::Response, buffer: &mut String, kind: &str) -> Value {
    for _ in 0..128 {
        let event = next_event(stream, buffer).await;
        if event["type"] == kind {
            return event;
        }
        assert_ne!(event["type"], "session.turn.failed", "{event}");
    }
    panic!("missing {kind} SSE event")
}

#[cfg(feature = "coding")]
async fn approval_flow(decision: &str) {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let gateway_requests = Arc::new(Mutex::new(Vec::new()));
    let origin = fake_gateway(gateway_requests.clone()).await;
    let invoked = Arc::new(AtomicUsize::new(0));
    let work = temp.path().to_path_buf();
    let grants = PreSessionWorkGrants::default();
    let _grant = grants.grant(&work).unwrap();
    let state = ServerState::new(
        SessionStore::open(&database).unwrap(),
        "fixture-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_model(ModelRuntimeConfig::new(origin, "fixture-bearer", tool_settings()).unwrap())
    .with_tool_factory({
        let invoked = invoked.clone();
        move |_session, _| {
            let mut router = ToolRouter::new(CountingLocal(invoked.clone()), NoMcp);
            router
                .register_local(
                    "fixture_tool",
                    "fixture_tool",
                    "fixture.invoke",
                    WorkspaceAccess::None,
                )
                .map_err(|error| format!("{error:?}"))?;
            ToolRuntime::from_router(
                router,
                vec![ToolDefinition {
                    name: "fixture_tool".into(),
                    description: "A local test tool".into(),
                    input_schema: json!({"type":"object","properties":{"value":{"type":"string"}}}),
                }],
            )
            .map_err(str::to_owned)
        }
    })
    .with_pre_session_work_grants(grants)
    .with_prompt_attachment_roots(move |_| vec![work.clone()]);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router(state)).await.unwrap() });
    let client = reqwest::Client::new();
    let response = client
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({
            "id":SESSION,
            "folders":[temp.path().to_string_lossy()],
            "approvalMode":"ask"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    SessionStore::open(&database)
        .unwrap()
        .switch_agent(SESSION, "engineering", 1)
        .unwrap();
    let response = client
        .post(format!("{base}/api/linden/session/{SESSION}/model"))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"id":"test-model","providerID":"linden"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let response = client
        .post(format!("{base}/api/linden/session/{SESSION}/inbox"))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"id":"msg_fixture_user","kind":"user","payload":{"text":"call the tool"},"delivery":"queue"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let forged = client
        .post(format!("{base}/api/linden/session/{SESSION}/request"))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"id":"req:forged","kind":"permission","payload":{"action":"fixture.invoke","resources":["local:fixture_tool"]}}))
        .send()
        .await
        .unwrap();
    assert_eq!(forged.status(), StatusCode::BAD_REQUEST);
    let mut stream = client
        .get(format!("{base}/api/linden/event"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );
    let response = client
        .post(format!("{base}/api/linden/session/{SESSION}/turn"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let first_run: Value = response.json().await.unwrap();
    let mut tool_input_events = Vec::new();
    let mut pending = None;
    for _ in 0..32 {
        let event = next_event(&mut stream, &mut buffer).await;
        if event["type"] == "session.turn.output"
            && event["data"]["event"]["type"]
                .as_str()
                .is_some_and(|kind| kind.starts_with("tool_input_"))
        {
            tool_input_events.push(event["data"]["event"].clone());
        }
        if event["type"] == "session.request.pending" {
            pending = Some(event);
            break;
        }
        assert_ne!(event["type"], "session.turn.failed", "{event}");
    }
    let pending = pending.expect("tool permission request");
    assert_eq!(
        tool_input_events
            .iter()
            .map(|event| event["type"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "tool_input_start",
            "tool_input_delta",
            "tool_input_delta",
            "tool_input_end"
        ]
    );
    assert_eq!(tool_input_events[0]["id"], "call_fixture_1");
    assert_eq!(tool_input_events[0]["name"], "fixture_tool");
    assert_eq!(tool_input_events[1]["text"], "{\"value\":");
    assert_eq!(tool_input_events[2]["text"], "\"sample\"}");
    assert_eq!(tool_input_events[3]["text"], "{\"value\":\"sample\"}");
    assert_eq!(pending["data"]["runID"], first_run["runID"]);
    assert_eq!(pending["data"]["request"]["kind"], "permission");
    assert_eq!(
        pending["data"]["request"]["payload"]["request"]["action"],
        "fixture.invoke"
    );
    let request_id = pending["data"]["request"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(request_id.starts_with("req:"));
    let first_finished = expect_event(&mut stream, &mut buffer, "session.turn.finished").await;
    assert_eq!(first_finished["data"]["status"], "awaiting_request");
    assert_eq!(invoked.load(Ordering::SeqCst), 0);
    let durable = SessionStore::open(&database).unwrap();
    let recorded = durable.request(SESSION, &request_id).unwrap().unwrap();
    assert_eq!(recorded.status, RequestStatus::Pending);
    assert_eq!(durable.messages(SESSION).unwrap().len(), 2);
    let response = client
        .get(format!("{base}/api/linden/session/{SESSION}/request"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let listed: Value = response.json().await.unwrap();
    assert_eq!(listed["data"].as_array().unwrap().len(), 1);
    let response = client
        .post(format!(
            "{base}/api/linden/session/{SESSION}/request/{request_id}/reply"
        ))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"response":{"decision":decision}}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let replied: Value = response.json().await.unwrap();
    assert_eq!(replied["resumeQueued"], true);
    assert_eq!(replied["data"]["status"], "resolved");
    let resolved = expect_event(&mut stream, &mut buffer, "session.request.resolved").await;
    assert_eq!(resolved["data"]["request"]["id"], request_id);
    let second_started = expect_event(&mut stream, &mut buffer, "session.turn.started").await;
    let final_delta = expect_event(&mut stream, &mut buffer, "session.turn.output").await;
    assert_eq!(
        final_delta["data"]["runID"],
        second_started["data"]["runID"]
    );
    assert_eq!(final_delta["data"]["event"]["type"], "text_start");
    let second_finished = expect_event(&mut stream, &mut buffer, "session.turn.finished").await;
    assert_eq!(
        second_finished["data"]["runID"],
        second_started["data"]["runID"]
    );
    assert_eq!(second_finished["data"]["status"], "completed");
    assert_ne!(second_finished["data"]["runID"], first_run["runID"]);
    assert_eq!(
        invoked.load(Ordering::SeqCst),
        usize::from(decision == "once")
    );
    let response = client
        .get(format!("{base}/api/linden/session/{SESSION}/message"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let history: Value = response.json().await.unwrap();
    let messages = history["data"].as_array().unwrap();
    assert_eq!(
        messages
            .iter()
            .map(|message| message["kind"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["user", "assistant", "tool", "assistant"]
    );
    assert_eq!(messages[2]["body"]["is_error"], decision == "reject");
    assert_eq!(messages[3]["body"]["parts"][0]["text"], "after tool");
    let tool_row = client
        .get(format!(
            "{base}/api/linden/session/{SESSION}/message/{}",
            messages[2]["id"].as_str().unwrap()
        ))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(tool_row.status(), StatusCode::OK);
    let tool_row: Value = tool_row.json().await.unwrap();
    assert_eq!(tool_row["data"]["kind"], "tool");
    assert_eq!(tool_row["data"]["body"]["is_error"], decision == "reject");
    let requests = gateway_requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert!(offers(&requests[0], "fixture_tool"));
    let replay = requests[1]["messages"].as_array().unwrap();
    let assistant_call = replay
        .iter()
        .position(|message| {
            message["role"] == "assistant" && message["tool_calls"][0]["id"] == "call_fixture_1"
        })
        .expect("the model receives its original tool call");
    let tool_result = replay
        .iter()
        .position(|message| {
            message["role"] == "tool" && message["tool_call_id"] == "call_fixture_1"
        })
        .expect("the model receives the matching tool result");
    assert!(assistant_call < tool_result);
    assert_eq!(
        replay[assistant_call]["tool_calls"][0]["function"]["name"],
        "fixture_tool"
    );
    assert_eq!(
        SessionStore::open(&database)
            .unwrap()
            .request(SESSION, &request_id)
            .unwrap()
            .unwrap()
            .status,
        RequestStatus::Resolved
    );
    server.abort();
}

/// Whether a model request offered the named tool. The core's own tools
/// (such as `draw_sketch`) come with every request, so tests look a tool up by
/// name rather than by position.
fn offers(request: &Value, name: &str) -> bool {
    request["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|tool| tool["function"]["name"] == name)
}

#[cfg(feature = "coding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn approved_tool_request_invokes_backend_and_resumes_model() {
    approval_flow("once").await;
}

#[cfg(feature = "coding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejected_tool_request_skips_backend_but_resumes_model() {
    approval_flow("reject").await;
}

#[test]
fn injected_tool_definitions_must_match_router_names() {
    let mut router = ToolRouter::new(CountingLocal(Arc::new(AtomicUsize::new(0))), NoMcp);
    router
        .register_local(
            "registered",
            "fixture_tool",
            "fixture.invoke",
            WorkspaceAccess::None,
        )
        .unwrap();
    let mismatched = ToolRuntime::from_router(
        router,
        vec![ToolDefinition {
            name: "unregistered".into(),
            description: "Wrong declaration".into(),
            input_schema: json!({"type":"object"}),
        }],
    );
    assert!(mismatched.is_err());
}

async fn fake_question_gateway(requests: Arc<Mutex<Vec<Value>>>) -> String {
    let gateway = Router::new().route(
        "/v1/chat/completions",
        post(move |Json(request): Json<Value>| {
            let requests = requests.clone();
            async move {
                let call = {
                    let mut requests = requests.lock().unwrap();
                    requests.push(request);
                    requests.len()
                };
                let frame = match call {
                    1 => json!({"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_question_1","function":{"name":"question","arguments":"{\"questions\":[{\"header\":\"Format\",\"question\":\"Which format?\",\"options\":[{\"label\":\"Brief\",\"description\":\"Short answer\"}]},{\"header\":\"Sections\",\"question\":\"Which sections?\",\"options\":[],\"multiple\":true}]}"}}]},"finish_reason":"tool_calls"}]}),
                    2 => json!({"choices":[{"delta":{"content":"I will use a brief answer."},"finish_reason":"stop"}]}),
                    3 => json!({"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_question_2","function":{"name":"question","arguments":"{\"questions\":[{\"header\":\"Again\",\"question\":\"Which format?\",\"options\":[{\"label\":\"Brief\",\"description\":\"Short answer\"}]}]}"}}]},"finish_reason":"tool_calls"}]}),
                    _ => panic!("unexpected model call"),
                };
                (
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    Body::from(format!("data: {frame}\n\ndata: [DONE]\n\n")),
                )
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, gateway).await.unwrap() });
    origin
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_question_rejects_invalid_answer_then_resumes_same_tool_call() {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let gateway_requests = Arc::new(Mutex::new(Vec::new()));
    let origin = fake_question_gateway(gateway_requests.clone()).await;
    let state = ServerState::new(
        SessionStore::open(&database).unwrap(),
        "fixture-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_model(ModelRuntimeConfig::new(origin, "fixture-bearer", tool_settings()).unwrap())
    .with_tool_factory(|_, _| {
        let mut router = ToolRouter::with_policy(
            CountingLocal(Arc::new(AtomicUsize::new(0))),
            NoMcp,
            AllowQuestion,
        );
        router
            .register_question("question")
            .map_err(|error| format!("{error:?}"))?;
        ToolRuntime::from_router(
            router,
            vec![ToolDefinition {
                name: "question".into(),
                description: "Ask the user".into(),
                input_schema: json!({"type":"object","required":["questions"]}),
            }],
        )
        .map_err(str::to_owned)
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router(state)).await.unwrap() });
    let client = reqwest::Client::new();
    let response = client
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"id":SESSION,"location":{"directory":temp.path().to_string_lossy()}}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let response = client
        .post(format!("{base}/api/linden/session/{SESSION}/inbox"))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"id":"msg_fixture_user","kind":"user","payload":{"text":"ask me"},"delivery":"queue"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = client
        .get(format!("{base}/api/linden/event"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );
    let response = client
        .post(format!("{base}/api/linden/session/{SESSION}/turn"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let pending = expect_event(&mut stream, &mut buffer, "session.request.pending").await;
    assert_eq!(pending["data"]["request"]["kind"], "question");
    assert_eq!(
        pending["data"]["request"]["payload"]["request"]["questions"][0]["header"],
        "Format"
    );
    let request_id = pending["data"]["request"]["id"].as_str().unwrap();
    let created = expect_event(&mut stream, &mut buffer, "form.created").await;
    let form_id = created["data"]["form"]["id"].as_str().unwrap();
    assert!(form_id.starts_with("frm_"));
    assert_eq!(created["data"]["form"]["metadata"]["kind"], "question");
    assert_eq!(
        created["data"]["form"]["fields"][0]["description"],
        "Which format?"
    );
    let finished = expect_event(&mut stream, &mut buffer, "session.turn.finished").await;
    assert_eq!(finished["data"]["status"], "awaiting_request");
    let form_endpoint = format!("{base}/api/linden/session/{SESSION}/form/{form_id}");
    let forms = client
        .get(format!("{base}/api/linden/session/{SESSION}/form"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(forms.status(), StatusCode::OK);
    assert_eq!(
        forms.json::<Value>().await.unwrap()["data"][0]["id"],
        form_id
    );
    let detail = client
        .get(&form_endpoint)
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(detail.status(), StatusCode::OK);
    assert_eq!(
        detail.json::<Value>().await.unwrap()["data"]["state"]["status"],
        "pending"
    );
    let other = client
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"id":"ses_other","location":{"directory":temp.path().to_string_lossy()}}))
        .send()
        .await
        .unwrap();
    assert_eq!(other.status(), StatusCode::OK);
    let foreign = client
        .get(format!(
            "{base}/api/linden/session/ses_other/form/{form_id}"
        ))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(foreign.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        foreign.json::<Value>().await.unwrap()["_tag"],
        "FormNotFoundError"
    );
    let invalid_create = client
        .post(format!("{base}/api/linden/session/{SESSION}/form"))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"title":"External","fields":[]}))
        .send()
        .await
        .unwrap();
    assert_eq!(invalid_create.status(), StatusCode::BAD_REQUEST);
    let endpoint = format!("{base}/api/linden/session/{SESSION}/request/{request_id}/reply");
    let invalid = client
        .post(&endpoint)
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"response":{"answers":[["Brief","Long"],[]]}}))
        .send()
        .await
        .unwrap();
    assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
    let still_pending = SessionStore::open(&database)
        .unwrap()
        .request(SESSION, request_id)
        .unwrap()
        .unwrap();
    assert_eq!(still_pending.status, RequestStatus::Pending);
    let invalid_form = client
        .post(format!("{form_endpoint}/reply"))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"answer":{"q0":["Brief"]}}))
        .send()
        .await
        .unwrap();
    assert_eq!(invalid_form.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        invalid_form.json::<Value>().await.unwrap()["_tag"],
        "FormInvalidAnswerError"
    );
    let valid = client
        .post(format!("{form_endpoint}/reply"))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"answer":{"q0":"Brief","q1":["A","B"]}}))
        .send()
        .await
        .unwrap();
    assert_eq!(valid.status(), StatusCode::NO_CONTENT);
    let replied = expect_event(&mut stream, &mut buffer, "form.replied").await;
    assert_eq!(replied["data"]["id"], form_id);
    let _ = expect_event(&mut stream, &mut buffer, "session.request.resolved").await;
    let _ = expect_event(&mut stream, &mut buffer, "session.turn.started").await;
    let complete = expect_event(&mut stream, &mut buffer, "session.turn.finished").await;
    assert_eq!(complete["data"]["status"], "completed");
    let duplicate = client
        .post(format!("{form_endpoint}/reply"))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"answer":{"q0":"Brief"}}))
        .send()
        .await
        .unwrap();
    assert_eq!(duplicate.status(), StatusCode::CONFLICT);
    assert_eq!(
        duplicate.json::<Value>().await.unwrap()["_tag"],
        "FormAlreadySettledError"
    );
    let settled = client
        .get(&form_endpoint)
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(settled.status(), StatusCode::OK);
    let settled = settled.json::<Value>().await.unwrap();
    assert_eq!(settled["data"]["state"]["status"], "answered");
    assert_eq!(settled["data"]["state"]["answer"]["q0"], "Brief");
    let forms = client
        .get(format!("{base}/api/linden/session/{SESSION}/form"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert!(forms.json::<Value>().await.unwrap()["data"]
        .as_array()
        .unwrap()
        .is_empty());
    let history = SessionStore::open(&database)
        .unwrap()
        .messages(SESSION)
        .unwrap();
    assert_eq!(history[2].kind, "tool");
    assert_eq!(history[2].body["result"]["answers"][0][0], "Brief");
    assert_eq!(
        history[3].body["parts"][0]["text"],
        "I will use a brief answer."
    );
    let response = client
        .post(format!("{base}/api/linden/session/{SESSION}/inbox"))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"id":"msg_fixture_user_again","kind":"user","payload":{"text":"QUESTION_TEST"},"delivery":"queue"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let response = client
        .post(format!("{base}/api/linden/session/{SESSION}/turn"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let pending = expect_event(&mut stream, &mut buffer, "session.request.pending").await;
    assert_eq!(pending["data"]["request"]["kind"], "question");
    let requests = gateway_requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    assert!(offers(&requests[0], "question"));
    let tool_messages = requests[1]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] == "tool")
        .collect::<Vec<_>>();
    assert_eq!(tool_messages.len(), 1);
    assert_eq!(tool_messages[0]["tool_call_id"], "call_question_1");
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_question_form_cancel_with_message_resumes_as_tool_failure() {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let gateway_requests = Arc::new(Mutex::new(Vec::new()));
    let origin = fake_question_gateway(gateway_requests.clone()).await;
    let state = ServerState::new(
        SessionStore::open(&database).unwrap(),
        "fixture-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_model(ModelRuntimeConfig::new(origin, "fixture-bearer", tool_settings()).unwrap())
    .with_tool_factory(|_, _| {
        let mut router = ToolRouter::with_policy(
            CountingLocal(Arc::new(AtomicUsize::new(0))),
            NoMcp,
            AllowQuestion,
        );
        router
            .register_question("question")
            .map_err(|error| format!("{error:?}"))?;
        ToolRuntime::from_router(
            router,
            vec![ToolDefinition {
                name: "question".into(),
                description: "Ask the user".into(),
                input_schema: json!({"type":"object","required":["questions"]}),
            }],
        )
        .map_err(str::to_owned)
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router(state)).await.unwrap() });
    let client = reqwest::Client::new();
    let response = client
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"id":SESSION,"location":{"directory":temp.path().to_string_lossy()}}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let response = client
        .post(format!("{base}/api/linden/session/{SESSION}/inbox"))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"id":"msg_fixture_user","kind":"user","payload":{"text":"ask me"},"delivery":"queue"}))
        .send().await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = client
        .get(format!("{base}/api/linden/event"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );
    let response = client
        .post(format!("{base}/api/linden/session/{SESSION}/turn"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let _ = expect_event(&mut stream, &mut buffer, "session.request.pending").await;
    let created = expect_event(&mut stream, &mut buffer, "form.created").await;
    let form_id = created["data"]["form"]["id"].as_str().unwrap();
    let _ = expect_event(&mut stream, &mut buffer, "session.turn.finished").await;
    let endpoint = format!("{base}/api/linden/session/{SESSION}/form/{form_id}");
    let other = client
        .get(format!("{base}/api/linden/form/{form_id}"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(other.status(), StatusCode::NOT_FOUND);
    let cancelled = client
        .delete(format!("{endpoint}?message=User%20declined"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(cancelled.status(), StatusCode::NO_CONTENT);
    let event = expect_event(&mut stream, &mut buffer, "form.cancelled").await;
    assert_eq!(event["data"]["id"], form_id);
    let _ = expect_event(&mut stream, &mut buffer, "session.request.resolved").await;
    let _ = expect_event(&mut stream, &mut buffer, "session.turn.started").await;
    let finished = expect_event(&mut stream, &mut buffer, "session.turn.finished").await;
    assert_eq!(finished["data"]["status"], "completed");
    let settled = client
        .get(&endpoint)
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    let settled = settled.json::<Value>().await.unwrap();
    assert_eq!(settled["data"]["state"]["status"], "cancelled");
    assert_eq!(settled["data"]["state"]["message"], "User declined");
    let history = SessionStore::open(&database)
        .unwrap()
        .messages(SESSION)
        .unwrap();
    assert_eq!(history[2].body["result"]["error"], "User declined");
    assert_eq!(gateway_requests.lock().unwrap().len(), 2);
    server.abort();
}

fn safe_chat_snapshot() -> String {
    json!({"agents":{"chat":{
        "description":"Conversation without local files",
        "system":"CHAT ONLY: answer conversational questions.",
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
    .to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn chat_agent_exposes_only_safe_native_tools_and_rejects_hallucinated_local_tool() {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = fake_gateway(requests.clone()).await;
    let invoked = Arc::new(AtomicUsize::new(0));
    let state = ServerState::new(
        SessionStore::open(&database).unwrap(),
        "fixture-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_agent_snapshot(&safe_chat_snapshot())
    .unwrap()
    .with_model(ModelRuntimeConfig::new(origin, "fixture-bearer", tool_settings()).unwrap())
    .with_tool_factory({
        let invoked = invoked.clone();
        move |_, _| {
            let mut router = ToolRouter::new(CountingLocal(invoked.clone()), NoMcp);
            router
                .register_local(
                    "fixture_tool",
                    "fixture_tool",
                    "fixture.invoke",
                    WorkspaceAccess::None,
                )
                .map_err(|error| format!("{error:?}"))?;
            router
                .register_question("question")
                .map_err(|error| format!("{error:?}"))?;
            ToolRuntime::from_router(
                router,
                vec![
                    ToolDefinition {
                        name: "fixture_tool".into(),
                        description: "Unsafe local test tool".into(),
                        input_schema: json!({"type":"object"}),
                    },
                    ToolDefinition {
                        name: "question".into(),
                        description: "Native question".into(),
                        input_schema: json!({"type":"object"}),
                    },
                ],
            )
            .map_err(str::to_owned)
        }
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router(state)).await.unwrap() });
    let client = reqwest::Client::new();
    let created = client
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({
            "id":"ses_chat_restricted",
            "location":{"directory":temp.path().to_string_lossy()}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::OK);
    let selected = client
        .post(format!(
            "{base}/api/linden/session/ses_chat_restricted/model"
        ))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"id":"test-model","providerID":"linden"}))
        .send()
        .await
        .unwrap();
    assert_eq!(selected.status(), StatusCode::OK);
    let admitted = client
        .post(format!("{base}/api/linden/session/ses_chat_restricted/inbox"))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"id":"msg_chat_user","kind":"user","payload":{"text":"hello"},"delivery":"queue"}))
        .send()
        .await
        .unwrap();
    assert_eq!(admitted.status(), StatusCode::OK);
    let started = client
        .post(format!(
            "{base}/api/linden/session/ses_chat_restricted/turn"
        ))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(started.status(), StatusCode::ACCEPTED);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let records = SessionStore::open(&database)
            .unwrap()
            .messages("ses_chat_restricted")
            .unwrap();
        if records.iter().any(|record| {
            record.kind == "assistant" && record.body["parts"][0]["text"] == "after tool"
        }) {
            assert_eq!(records[2].kind, "tool");
            assert_eq!(records[2].body["is_error"], true);
            assert_eq!(records[2].body["result"]["error"], "tool_not_registered");
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "chat turn did not finish"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(invoked.load(Ordering::SeqCst), 0);
    let sent = requests.lock().unwrap();
    assert_eq!(sent.len(), 2);
    let tools = sent[0]["tools"].as_array().unwrap();
    let mut names = tools
        .iter()
        .map(|tool| tool["function"]["name"].as_str().unwrap())
        .collect::<Vec<_>>();
    names.sort_unstable();
    assert_eq!(names, ["draw_sketch", "question", "show_widget"]);
    assert!(sent[0]["messages"].to_string().contains("CHAT ONLY"));
    assert!(!sent[0]["messages"]
        .to_string()
        .contains("coding agent harness"));
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_question_dismissal_without_message_stops_without_model_retry() {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let gateway_requests = Arc::new(Mutex::new(Vec::new()));
    let origin = fake_question_gateway(gateway_requests.clone()).await;
    let state = ServerState::new(
        SessionStore::open(&database).unwrap(),
        "fixture-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_model(ModelRuntimeConfig::new(origin, "fixture-bearer", tool_settings()).unwrap())
    .with_tool_factory(|_, _| {
        let mut router = ToolRouter::with_policy(
            CountingLocal(Arc::new(AtomicUsize::new(0))),
            NoMcp,
            AllowQuestion,
        );
        router
            .register_question("question")
            .map_err(|error| format!("{error:?}"))?;
        ToolRuntime::from_router(
            router,
            vec![ToolDefinition {
                name: "question".into(),
                description: "Ask the user".into(),
                input_schema: json!({"type":"object","required":["questions"]}),
            }],
        )
        .map_err(str::to_owned)
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router(state)).await.unwrap() });
    let client = reqwest::Client::new();
    let response = client
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"id":SESSION,"location":{"directory":temp.path().to_string_lossy()}}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let response = client.post(format!("{base}/api/linden/session/{SESSION}/inbox"))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"id":"msg_fixture_user","kind":"user","payload":{"text":"ask me"},"delivery":"queue"}))
        .send().await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = client
        .get(format!("{base}/api/linden/event"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );
    let response = client
        .post(format!("{base}/api/linden/session/{SESSION}/turn"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let _ = expect_event(&mut stream, &mut buffer, "session.request.pending").await;
    let created = expect_event(&mut stream, &mut buffer, "form.created").await;
    let form_id = created["data"]["form"]["id"].as_str().unwrap();
    let _ = expect_event(&mut stream, &mut buffer, "session.turn.finished").await;
    let endpoint = format!("{base}/api/linden/session/{SESSION}/form/{form_id}");
    let response = client
        .delete(&endpoint)
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let _ = expect_event(&mut stream, &mut buffer, "form.cancelled").await;
    let _ = expect_event(&mut stream, &mut buffer, "session.request.resolved").await;
    let interrupted = expect_event(&mut stream, &mut buffer, "session.execution.interrupted").await;
    assert_eq!(interrupted["data"]["reason"], "user");
    let response = client
        .get(&endpoint)
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.json::<Value>().await.unwrap()["data"]["state"],
        json!({"status":"cancelled"})
    );
    let response = client
        .delete(&endpoint)
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CONFLICT);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(gateway_requests.lock().unwrap().len(), 1);
    let history = SessionStore::open(&database)
        .unwrap()
        .messages(SESSION)
        .unwrap();
    assert_eq!(history[2].kind, "tool");
    assert_eq!(history[2].body["result"]["error"], "question cancelled");
    assert!(SessionStore::open(&database)
        .unwrap()
        .recoverable_claims()
        .unwrap()
        .is_empty());

    let response = client.post(format!("{base}/api/linden/session/{SESSION}/inbox"))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"id":"msg_fixture_continued","kind":"user","payload":{"text":"continue"},"delivery":"steer"}))
        .send().await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let response = client
        .post(format!("{base}/api/linden/session/{SESSION}/turn"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let complete = expect_event(&mut stream, &mut buffer, "session.turn.finished").await;
    assert_eq!(complete["data"]["status"], "completed");
    assert_eq!(gateway_requests.lock().unwrap().len(), 2);
    let requests = gateway_requests.lock().unwrap();
    assert!(requests[1]["messages"].to_string().contains("continue"));
    assert!(requests[1]["messages"]
        .to_string()
        .contains("question cancelled"));
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interrupt_settles_parked_native_question_and_allows_next_prompt() {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let gateway_requests = Arc::new(Mutex::new(Vec::new()));
    let origin = fake_question_gateway(gateway_requests.clone()).await;
    let state = ServerState::new(
        SessionStore::open(&database).unwrap(),
        "fixture-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_model(ModelRuntimeConfig::new(origin, "fixture-bearer", tool_settings()).unwrap())
    .with_tool_factory(|_, _| {
        let mut router = ToolRouter::with_policy(
            CountingLocal(Arc::new(AtomicUsize::new(0))),
            NoMcp,
            AllowQuestion,
        );
        router
            .register_question("question")
            .map_err(|error| format!("{error:?}"))?;
        ToolRuntime::from_router(
            router,
            vec![ToolDefinition {
                name: "question".into(),
                description: "Ask the user".into(),
                input_schema: json!({"type":"object","required":["questions"]}),
            }],
        )
        .map_err(str::to_owned)
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router(state)).await.unwrap() });
    let client = reqwest::Client::new();
    let response = client
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"id":SESSION,"location":{"directory":temp.path().to_string_lossy()}}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let response = client
        .post(format!("{base}/api/linden/session/{SESSION}/inbox"))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"id":"msg_initial","kind":"user","payload":{"text":"ask me"},"delivery":"steer"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = client
        .get(format!("{base}/api/linden/event"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );
    let response = client
        .post(format!("{base}/api/linden/session/{SESSION}/turn"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let _ = expect_event(&mut stream, &mut buffer, "session.request.pending").await;
    let created = expect_event(&mut stream, &mut buffer, "form.created").await;
    let form_id = created["data"]["form"]["id"].as_str().unwrap().to_owned();
    let _ = expect_event(&mut stream, &mut buffer, "session.turn.finished").await;
    assert_eq!(
        SessionStore::open(&database)
            .unwrap()
            .recoverable_claims()
            .unwrap()
            .len(),
        1
    );
    let response = client
        .post(format!("{base}/api/linden/session/{SESSION}/interrupt"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.json::<Value>().await.unwrap()["interrupted"], true);
    let cancelled = expect_event(&mut stream, &mut buffer, "form.cancelled").await;
    assert_eq!(cancelled["data"]["id"], form_id);
    let _ = expect_event(&mut stream, &mut buffer, "session.request.resolved").await;
    let interrupted = expect_event(&mut stream, &mut buffer, "session.execution.interrupted").await;
    assert_eq!(interrupted["data"]["reason"], "user");
    assert!(SessionStore::open(&database)
        .unwrap()
        .recoverable_claims()
        .unwrap()
        .is_empty());
    let response = client
        .get(format!("{base}/api/linden/session/{SESSION}/form"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(response.json::<Value>().await.unwrap()["data"]
        .as_array()
        .unwrap()
        .is_empty());
    let response = client
        .post(format!("{base}/api/linden/session/{SESSION}/inbox"))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"id":"msg_after_interrupt","kind":"user","payload":{"text":"continue"},"delivery":"steer"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let response = client
        .post(format!("{base}/api/linden/session/{SESSION}/turn"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let complete = expect_event(&mut stream, &mut buffer, "session.turn.finished").await;
    assert_eq!(complete["data"]["status"], "completed");
    assert_eq!(gateway_requests.lock().unwrap().len(), 2);
    server.abort();
}

/// Answers every request with "answer N".
async fn fake_text_gateway(requests: Arc<Mutex<Vec<Value>>>) -> String {
    let gateway = Router::new().route(
        "/v1/chat/completions",
        post(move |Json(request): Json<Value>| {
            let requests = requests.clone();
            async move {
                let call = {
                    let mut requests = requests.lock().unwrap();
                    requests.push(request);
                    requests.len()
                };
                let frame = json!({"choices":[{"delta":{"content":format!("answer {call}")},"finish_reason":"stop"}]});
                (
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    Body::from(format!("data: {frame}\n\ndata: [DONE]\n\n")),
                )
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, gateway).await.unwrap() });
    origin
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ask_agent_sends_only_the_latest_question_with_webfetch() {
    const ID: &str = "ses_ask";
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = fake_text_gateway(requests.clone()).await;
    let state = ServerState::new(
        SessionStore::open(&database).unwrap(),
        "fixture-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_agent_snapshot(&safe_chat_snapshot())
    .unwrap()
    .with_model(ModelRuntimeConfig::new(origin, "fixture-bearer", tool_settings()).unwrap())
    .with_tool_factory(move |_, _| {
        let mut router = ToolRouter::new(CountingLocal(Arc::new(AtomicUsize::new(0))), NoMcp);
        for name in ["webfetch", "fixture_tool"] {
            router
                .register_local(name, name, name, WorkspaceAccess::None)
                .map_err(|error| format!("{error:?}"))?;
        }
        router
            .register_question("question")
            .map_err(|error| format!("{error:?}"))?;
        ToolRuntime::from_router(
            router,
            ["webfetch", "fixture_tool", "question"]
                .into_iter()
                .map(|name| ToolDefinition {
                    name: name.into(),
                    description: format!("{name} fixture"),
                    input_schema: json!({"type":"object"}),
                })
                .collect(),
        )
        .map_err(str::to_owned)
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router(state)).await.unwrap() });
    let client = reqwest::Client::new();
    let post = |path: String, body: Option<Value>| {
        let request = client
            .post(format!("{base}/api/linden/session{path}"))
            .basic_auth("linden", Some("fixture-password"));
        async move {
            match body {
                Some(body) => request.json(&body),
                None => request,
            }
            .send()
            .await
            .unwrap()
            .status()
        }
    };
    let created = post(
        String::new(),
        Some(json!({"id":ID,"location":{"directory":temp.path().to_string_lossy()}})),
    )
    .await;
    assert_eq!(created, StatusCode::OK);
    let selected = post(
        format!("/{ID}/model"),
        Some(json!({"id":"test-model","providerID":"linden"})),
    )
    .await;
    assert_eq!(selected, StatusCode::OK);
    let agent = post(format!("/{ID}/agent"), Some(json!({"agent":"ask"}))).await;
    assert_eq!(agent, StatusCode::NO_CONTENT);
    for (round, question) in ["first question", "second question"]
        .into_iter()
        .enumerate()
    {
        let admitted = post(
            format!("/{ID}/inbox"),
            Some(json!({"id":format!("msg_ask_{round}"),"kind":"user","payload":{"text":question},"delivery":"queue"})),
        )
        .await;
        assert_eq!(admitted, StatusCode::OK);
        assert_eq!(
            post(format!("/{ID}/turn"), None).await,
            StatusCode::ACCEPTED
        );
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let answers = SessionStore::open(&database)
                .unwrap()
                .messages(ID)
                .unwrap()
                .iter()
                .filter(|record| record.kind == "assistant")
                .count();
            if answers == round + 1 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "ask turn did not finish"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // Let the run release the session before the next question.
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let sent = requests.lock().unwrap();
    assert_eq!(sent.len(), 2);
    for request in sent.iter() {
        let names = request["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["function"]["name"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(names, ["webfetch"]);
        let messages = request["messages"].to_string();
        assert!(messages.contains("You are in Ask mode"));
        assert!(!messages.contains("CHAT ONLY"));
        assert!(!messages.contains("coding agent harness"));
    }
    let second = sent[1]["messages"].as_array().unwrap();
    let text = sent[1]["messages"].to_string();
    assert!(text.contains("second question"));
    assert!(!text.contains("first question"));
    assert!(!text.contains("answer 1"));
    assert_eq!(
        second
            .iter()
            .filter(|message| message["role"] == "user")
            .count(),
        1
    );
    assert_eq!(
        second
            .iter()
            .filter(|message| message["role"] == "assistant")
            .count(),
        0
    );
    server.abort();
}
