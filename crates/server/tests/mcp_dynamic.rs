// Work-session tests need the coding build; their helpers sit idle without it.
#![cfg_attr(not(feature = "coding"), allow(dead_code, unused_imports))]
use axum::body::Body;
use axum::http::{header, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use linden_mcp_runtime::{ServerSpec, TransportSpec};
use linden_mcp_tool_bridge::{McpToolBridge, ServiceAllowlist};
use linden_model_adapter::ModelSettings;
use linden_protocol::{TextProtocol, ToolDefinition};
use linden_server::{
    mcp_model_name, router, ModelRuntimeConfig, PreSessionWorkGrant, PreSessionWorkGrants,
    ServerState, ToolRuntime,
};
use linden_session_store::{RequestStatus, SessionStore, ToolAttemptState};
use linden_tool_api::Cancellation;
use linden_tool_router::{
    BackendFailure, InvocationTicket, LocalBackend, McpBackend, ToolRouter, WorkspaceAccess,
};
use rmcp::{
    model::{
        CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, ElicitRequest,
        ElicitRequestParams, InputRequest, InputRequiredResult, ListToolsResult, ProtocolVersion,
        ServerCapabilities, ServerConfig, Tool,
    },
    service::{RequestContext, RoleServer},
    transport::streamable_http_server::{
        session::local::LocalSessionManager, StreamableHttpServerConfig, StreamableHttpService,
    },
    ServerHandler,
};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

const SESSION: &str = "ses_mcp_dynamic";

#[derive(Clone)]
struct DynamicMcp {
    instructions: Option<String>,
    phase: Arc<AtomicUsize>,
    listed: Arc<AtomicUsize>,
    pause_list: Arc<AtomicBool>,
    list_gate: Arc<Semaphore>,
    invoked: Arc<AtomicUsize>,
    calls: Arc<Mutex<Vec<Value>>>,
    require_input: Arc<AtomicBool>,
    answer: Arc<Mutex<Option<Value>>>,
}

impl ServerHandler for DynamicMcp {
    fn get_info(&self) -> ServerConfig {
        let mut config = ServerConfig::new(ServerCapabilities::builder().enable_tools().build());
        config.protocol_version = ProtocolVersion::V_2026_07_28;
        config.instructions = self.instructions.clone();
        config
    }

    async fn list_tools(
        &self,
        _request: Option<rmcp::model::PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        self.listed.fetch_add(1, Ordering::SeqCst);
        if self.pause_list.load(Ordering::SeqCst) {
            self.list_gate.acquire().await.unwrap().forget();
        }
        let names: &[&str] = match self.phase.load(Ordering::SeqCst) {
            0 => &["alpha"],
            1 => &["alpha", "beta"],
            2 => &["beta"],
            4 => &[],
            5 => &["web_search"],
            _ => {
                return Err(rmcp::ErrorData::internal_error(
                    "fixture discovery failed",
                    None,
                ))
            }
        };
        Ok(ListToolsResult::with_all_items(
            names
                .iter()
                .map(|name| {
                    let schema = if *name == "web_search" {
                        json!({
                            "type":"object",
                            "properties":{"query":{"type":"string"}},
                            "required":["query"]
                        })
                        .as_object()
                        .unwrap()
                        .clone()
                    } else {
                        Map::default()
                    };
                    Tool::new(*name, "Fixture MCP tool", Arc::new(schema))
                })
                .collect(),
        ))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, rmcp::ErrorData> {
        self.invoked.fetch_add(1, Ordering::SeqCst);
        self.calls.lock().unwrap().push(json!({
            "name": request.name.as_ref(),
            "arguments": request.arguments.as_ref()
        }));
        if self.require_input.load(Ordering::SeqCst) {
            if let Some(responses) = request.input_responses {
                if request.request_state.as_deref() != Some("opaque-state") {
                    return Err(rmcp::ErrorData::invalid_params("state missing", None));
                }
                *self.answer.lock().unwrap() = Some(serde_json::to_value(responses).unwrap());
                return Ok(
                    CallToolResult::success(vec![ContentBlock::text("answer accepted")]).into(),
                );
            }
            let mut requests = BTreeMap::new();
            requests.insert(
                "title".into(),
                InputRequest::Elicitation(ElicitRequest::new(
                    ElicitRequestParams::FormElicitationParams {
                        meta: None,
                        message: "Choose a title".into(),
                        requested_schema: serde_json::from_value(json!({
                            "type":"object",
                            "properties":{"title":{"type":"string"}},
                            "required":["title"]
                        }))
                        .unwrap(),
                    },
                )),
            );
            return Ok(
                InputRequiredResult::new(Some(requests), Some("opaque-state".into())).into(),
            );
        }
        let name = request.name.into_owned();
        Ok(CallToolResult::success(vec![ContentBlock::text(format!("called {name}"))]).into())
    }
}

struct Fixture {
    temp: TempDir,
    bridge: McpToolBridge,
    phase: Arc<AtomicUsize>,
    listed: Arc<AtomicUsize>,
    pause_list: Arc<AtomicBool>,
    list_gate: Arc<Semaphore>,
    invoked: Arc<AtomicUsize>,
    calls: Arc<Mutex<Vec<Value>>>,
    require_input: Arc<AtomicBool>,
    answer: Arc<Mutex<Option<Value>>>,
    shutdown: CancellationToken,
    mcp_server: tokio::task::JoinHandle<()>,
}

async fn mcp_fixture() -> Fixture {
    mcp_fixture_with_recheck_interval(Duration::from_millis(50)).await
}

async fn mcp_fixture_with_recheck_interval(interval: Duration) -> Fixture {
    mcp_fixture_with_guidance(interval, None).await
}

async fn mcp_fixture_with_guidance(interval: Duration, instructions: Option<&str>) -> Fixture {
    let phase = Arc::new(AtomicUsize::new(0));
    let listed = Arc::new(AtomicUsize::new(0));
    let pause_list = Arc::new(AtomicBool::new(false));
    let list_gate = Arc::new(Semaphore::new(0));
    let invoked = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(Mutex::new(Vec::new()));
    let require_input = Arc::new(AtomicBool::new(false));
    let answer = Arc::new(Mutex::new(None));
    let handler = DynamicMcp {
        instructions: instructions.map(str::to_owned),
        phase: phase.clone(),
        listed: listed.clone(),
        pause_list: pause_list.clone(),
        list_gate: list_gate.clone(),
        invoked: invoked.clone(),
        calls: calls.clone(),
        require_input: require_input.clone(),
        answer: answer.clone(),
    };
    let shutdown = CancellationToken::new();
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(true)
        .with_json_response(true)
        .with_sse_keep_alive(None)
        .with_cancellation_token(shutdown.clone());
    let service: StreamableHttpService<DynamicMcp, LocalSessionManager> =
        StreamableHttpService::new(
            move || Ok::<_, std::io::Error>(handler.clone()),
            Default::default(),
            config,
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let mcp_server = tokio::spawn(async move {
        axum::serve(listener, Router::new().nest_service("/mcp", service))
            .await
            .unwrap();
    });
    let bridge =
        McpToolBridge::with_tool_recheck_interval(tokio::runtime::Handle::current(), interval);
    let runtime = bridge.runtime();
    let mut spec = ServerSpec::new(
        "dynamic",
        TransportSpec::StreamableHttp {
            url: format!("http://{address}/mcp"),
            headers: BTreeMap::new(),
        },
    );
    spec.connect_timeout = Duration::from_secs(5);
    spec.call_timeout = Duration::from_secs(5);
    runtime.register(spec).await.unwrap();
    runtime.connect("dynamic").await.unwrap();
    // The fixture exercises MCP behavior without requiring Git project identity.
    let temp = TempDir::new().unwrap();
    Fixture {
        temp,
        bridge,
        phase,
        listed,
        pause_list,
        list_gate,
        invoked,
        calls,
        require_input,
        answer,
        shutdown,
        mcp_server,
    }
}

async fn gateway(requests: Arc<Mutex<Vec<Value>>>, tool_call: bool) -> String {
    let tool_name = mcp_model_name("dynamic", "alpha").unwrap();
    let model = Router::new().route(
        "/v1/chat/completions",
        post(move |Json(request): Json<Value>| {
            let requests = requests.clone();
            let tool_name = tool_name.clone();
            async move {
                let number = {
                    let mut seen = requests.lock().unwrap();
                    seen.push(request);
                    seen.len()
                };
                let frame = if tool_call && number == 1 {
                    json!({"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_mcp_1","function":{"name":tool_name,"arguments":"{}"}}]},"finish_reason":"tool_calls"}]})
                } else {
                    json!({"choices":[{"delta":{"content":format!("step {number}")},"finish_reason":"stop"}],"usage":{"prompt_tokens":3000,"completion_tokens":20,"total_tokens":3020}})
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
    tokio::spawn(async move { axum::serve(listener, model).await.unwrap() });
    origin
}

async fn search_gateway(requests: Arc<Mutex<Vec<Value>>>, call_on_request: usize) -> String {
    let tool_name = mcp_model_name("dynamic", "web_search").unwrap();
    let model = Router::new().route(
        "/v1/chat/completions",
        post(move |Json(request): Json<Value>| {
            let requests = requests.clone();
            let tool_name = tool_name.clone();
            async move {
                let number = {
                    let mut seen = requests.lock().unwrap();
                    seen.push(request);
                    seen.len()
                };
                let frame = if number == call_on_request {
                    json!({"choices":[{"delta":{"tool_calls":[{
                        "index":0,
                        "id":"call_search_1",
                        "function":{
                            "name":tool_name,
                            "arguments":json!({"query":"linden release"}).to_string()
                        }
                    }]},"finish_reason":"tool_calls"}]})
                } else {
                    json!({"choices":[{"delta":{"content":format!("step {number}")},"finish_reason":"stop"}]})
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
    tokio::spawn(async move { axum::serve(listener, model).await.unwrap() });
    origin
}

async fn protocol_gateway(requests: Arc<Mutex<Vec<Value>>>, protocol: TextProtocol) -> String {
    let tool_name = mcp_model_name("dynamic", "alpha").unwrap();
    let model = Router::new().route(
        protocol.gateway_path(),
        post(move |Json(request): Json<Value>| {
            let requests = requests.clone();
            let tool_name = tool_name.clone();
            async move {
                let number = {
                    let mut seen = requests.lock().unwrap();
                    seen.push(request);
                    seen.len()
                };
                let events = match (protocol, number) {
                    (TextProtocol::Responses, 1) => vec![
                        json!({"type":"response.output_item.done","item":{
                            "type":"function_call","id":"fc_mcp_1","call_id":"call_mcp_1",
                            "name":tool_name,"arguments":"{}"
                        }}),
                        json!({"type":"response.completed","response":{}}),
                    ],
                    (TextProtocol::Responses, _) => vec![
                        json!({"type":"response.output_text.delta","item_id":"msg_2","delta":"done"}),
                        json!({"type":"response.output_text.done","item_id":"msg_2","text":"done"}),
                        json!({"type":"response.completed","response":{}}),
                    ],
                    (TextProtocol::Messages, 1) => vec![
                        json!({"type":"content_block_start","index":0,"content_block":{
                            "type":"tool_use","id":"call_mcp_1","name":tool_name,"input":{}
                        }}),
                        json!({"type":"content_block_stop","index":0}),
                        json!({"type":"message_delta","delta":{"stop_reason":"tool_use"}}),
                        json!({"type":"message_stop"}),
                    ],
                    (TextProtocol::Messages, _) => vec![
                        json!({"type":"content_block_start","index":0,"content_block":{
                            "type":"text","text":"done"
                        }}),
                        json!({"type":"content_block_stop","index":0}),
                        json!({"type":"message_delta","delta":{"stop_reason":"end_turn"}}),
                        json!({"type":"message_stop"}),
                    ],
                    (TextProtocol::ChatCompletions, _) => unreachable!("protocol-specific fixture"),
                };
                let stream = events
                    .into_iter()
                    .map(|event| format!("data: {event}\n\n"))
                    .collect::<String>();
                ([(header::CONTENT_TYPE, "text/event-stream")], Body::from(stream))
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, model).await.unwrap() });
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
    panic!("missing {kind}")
}

struct Host {
    base: String,
    client: reqwest::Client,
    server: tokio::task::JoinHandle<()>,
    grants: ServiceAllowlist,
    _work_grant: Option<PreSessionWorkGrant>,
}

async fn host(fixture: &Fixture, origin: String) -> Host {
    host_with_context_limit(fixture, origin, None, None, true).await
}

async fn host_with_context_limit(
    fixture: &Fixture,
    origin: String,
    context_limit: Option<u32>,
    supports_tools: Option<bool>,
    granted: bool,
) -> Host {
    host_with_protocol_and_options(
        fixture,
        origin,
        context_limit,
        supports_tools,
        granted,
        TextProtocol::ChatCompletions,
    )
    .await
}

async fn host_with_protocol_and_options(
    fixture: &Fixture,
    origin: String,
    context_limit: Option<u32>,
    supports_tools: Option<bool>,
    granted: bool,
    protocol: TextProtocol,
) -> Host {
    let database = fixture.temp.path().join("sessions.sqlite");
    let config = ModelRuntimeConfig::new(
        origin,
        "fixture-bearer",
        ModelSettings {
            protocol,
            model_id: "test-model".into(),
            system: Vec::new(),
            tools: Vec::new(),
            max_output_tokens: Some(64),
        },
    )
    .unwrap();
    let config = match context_limit {
        Some(limit) => config.with_context_limit(limit).unwrap(),
        None => config,
    };
    let config = match supports_tools {
        Some(value) => config.with_tool_support(value),
        None => config,
    };
    let grants = ServiceAllowlist::new(["dynamic".to_owned()]);
    let session_grants = grants.clone();
    let host_roots = PreSessionWorkGrants::default();
    let work_grant = host_roots.grant(fixture.temp.path()).unwrap();
    let trusted_root = fixture.temp.path().to_path_buf();
    let state = ServerState::new(
        SessionStore::open(&database).unwrap(),
        "fixture-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_model(config)
    .with_mcp_bridge(fixture.bridge.clone(), tokio::runtime::Handle::current())
    .with_pre_session_work_grants(host_roots)
    .with_prompt_attachment_roots(move |session| {
        (Path::new(&session.directory) == trusted_root)
            .then(|| trusted_root.clone())
            .into_iter()
            .collect()
    });
    let state = if granted {
        state.with_mcp_service_grants(move |session| {
            if session.id == SESSION {
                session_grants.clone()
            } else {
                ServiceAllowlist::default()
            }
        })
    } else {
        state
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router(state)).await.unwrap() });
    let client = reqwest::Client::new();
    let response = client
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"id":SESSION,"folders":[fixture.temp.path().to_string_lossy()]}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    SessionStore::open(&database)
        .unwrap()
        .switch_agent(SESSION, "engineering", 1)
        .unwrap();
    Host {
        base,
        client,
        server,
        grants,
        _work_grant: Some(work_grant),
    }
}

impl Host {
    async fn inbox_and_turn(&self, id: usize) {
        let response = self
            .client
            .post(format!("{}/api/linden/session/{SESSION}/inbox", self.base))
            .basic_auth("linden", Some("fixture-password"))
            .json(&json!({"id":format!("msg_user_{id}"),"kind":"user","payload":{"text":format!("prompt {id}")},"delivery":"queue"}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let response = self
            .client
            .post(format!("{}/api/linden/session/{SESSION}/turn", self.base))
            .basic_auth("linden", Some("fixture-password"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::ACCEPTED);
    }

    async fn events(&self) -> reqwest::Response {
        self.client
            .get(format!("{}/api/linden/event", self.base))
            .basic_auth("linden", Some("fixture-password"))
            .send()
            .await
            .unwrap()
    }
}

/// Names of the tools a model request offered, in either text protocol. The
/// core's own tools (`draw_sketch`, `subagent`, …) come with every request, so
/// a test looks its tool up by name rather than by position.
fn offered(request: &Value) -> Vec<String> {
    request["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|tool| tool["function"]["name"].as_str().or(tool["name"].as_str()))
        .map(str::to_owned)
        .collect()
}

fn offers(request: &Value, name: &str) -> bool {
    offered(request).iter().any(|offered| offered == name)
}

// Work sessions need working folders, a coding feature.
#[cfg(feature = "coding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interrupt_during_mcp_tool_discovery_releases_run_before_list_timeout() {
    let fixture = mcp_fixture_with_recheck_interval(Duration::ZERO).await;
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = gateway(requests.clone(), false).await;
    let host = host(&fixture, origin).await;
    let mut stream = host.events().await;
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );

    // Initial connection completed discovery. Stall only the next model step.
    assert_eq!(fixture.listed.load(Ordering::SeqCst), 1);
    fixture.pause_list.store(true, Ordering::SeqCst);
    host.inbox_and_turn(0).await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while fixture.listed.load(Ordering::SeqCst) < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("model step reached MCP tools/list");

    let response = host
        .client
        .post(format!(
            "{}/api/linden/session/{SESSION}/interrupt",
            host.base
        ))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["interrupted"], true);
    let finished = tokio::time::timeout(
        Duration::from_secs(1),
        expect_event(&mut stream, &mut buffer, "session.turn.finished"),
    )
    .await
    .expect("interrupted run must not wait for MCP discovery timeout");
    assert_eq!(finished["data"]["status"], "interrupted");
    assert!(requests.lock().unwrap().is_empty());
    assert_eq!(fixture.invoked.load(Ordering::SeqCst), 0);
    let store = SessionStore::open(fixture.temp.path().join("sessions.sqlite")).unwrap();
    assert!(!store.has_execution_claim(SESSION).unwrap());
    drop(store);

    fixture.list_gate.add_permits(1);
    fixture
        .bridge
        .runtime()
        .unregister("dynamic")
        .await
        .unwrap();
    fixture.shutdown.cancel();
    fixture.mcp_server.abort();
    host.server.abort();
}

// Work sessions need working folders, a coding feature.
#[cfg(feature = "coding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connected_service_is_denied_without_a_trusted_host_grant() {
    let fixture = mcp_fixture().await;
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = gateway(requests.clone(), false).await;
    let host = host_with_context_limit(&fixture, origin, None, None, false).await;
    let mut stream = host.events().await;
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );
    host.inbox_and_turn(0).await;
    assert_eq!(
        expect_event(&mut stream, &mut buffer, "session.turn.finished").await["data"]["status"],
        "completed"
    );
    let sent = requests.lock().unwrap();
    assert_eq!(sent.len(), 1);
    // Only the core's own tools; the ungranted service adds nothing.
    assert_eq!(
        offered(&sent[0]),
        ["draw_sketch", "show_widget", "subagent"]
    );
    assert_eq!(fixture.invoked.load(Ordering::SeqCst), 0);
    drop(sent);
    fixture.shutdown.cancel();
    fixture.mcp_server.abort();
    host.server.abort();
}

// Work sessions need working folders, a coding feature.
#[cfg(feature = "coding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_grants_do_not_leak_into_another_session_with_the_same_directory() {
    let fixture = mcp_fixture().await;
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = gateway(requests.clone(), false).await;
    let host = host(&fixture, origin).await;
    let mut stream = host.events().await;
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );
    host.inbox_and_turn(0).await;
    assert_eq!(
        expect_event(&mut stream, &mut buffer, "session.turn.finished").await["data"]["status"],
        "completed"
    );
    let chat_id = "ses_folderless_chat";
    let created = host
        .client
        .post(format!("{}/api/linden/session", host.base))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"id":chat_id,"location":{"directory":fixture.temp.path().to_string_lossy()}}))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::OK);
    let inbox = host.client
        .post(format!("{}/api/linden/session/{chat_id}/inbox", host.base))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"id":"msg_chat_input","kind":"user","payload":{"text":"hello"},"delivery":"queue"}))
        .send().await.unwrap();
    assert_eq!(inbox.status(), StatusCode::OK);
    let turn = host
        .client
        .post(format!("{}/api/linden/session/{chat_id}/turn", host.base))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(turn.status(), StatusCode::ACCEPTED);
    let finished = expect_event(&mut stream, &mut buffer, "session.turn.finished").await;
    assert_eq!(finished["data"]["sessionID"], chat_id);
    assert_eq!(finished["data"]["status"], "completed");
    let sent = requests.lock().unwrap();
    assert_eq!(sent.len(), 2);
    assert!(offers(&sent[0], "dynamic_alpha"));
    assert!(!offers(&sent[1], "dynamic_alpha"));
    drop(sent);
    fixture.shutdown.cancel();
    fixture.mcp_server.abort();
    host.server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn folderless_chat_needs_normal_and_extra_host_mcp_grants() {
    let fixture = mcp_fixture().await;
    fixture.phase.store(5, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(65)).await;
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = search_gateway(requests.clone(), 2).await;
    let database = fixture.temp.path().join("chat-grants.sqlite");
    let model = ModelRuntimeConfig::new(
        origin,
        "fixture-bearer",
        ModelSettings {
            protocol: TextProtocol::ChatCompletions,
            model_id: "test-model".into(),
            system: Vec::new(),
            tools: Vec::new(),
            max_output_tokens: Some(64),
        },
    )
    .unwrap();
    let chat_agent = json!({"agents":{"chat":{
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
    .to_string();
    let chat_allowed = Arc::new(AtomicBool::new(false));
    let host_chat_allowed = chat_allowed.clone();
    let state = ServerState::new(
        SessionStore::open(&database).unwrap(),
        "fixture-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_agent_snapshot(&chat_agent)
    .unwrap()
    .with_model(model)
    .with_mcp_bridge(fixture.bridge.clone(), tokio::runtime::Handle::current())
    .with_mcp_service_grants(|session| {
        if session.id == SESSION {
            ServiceAllowlist::new(["dynamic".to_owned()])
        } else {
            ServiceAllowlist::default()
        }
    })
    .with_chat_mcp_service_grants(move |session| {
        if session.id == SESSION && host_chat_allowed.load(Ordering::SeqCst) {
            ServiceAllowlist::new(["dynamic".to_owned()])
        } else {
            ServiceAllowlist::default()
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
            "id":SESSION,
            "location":{"directory":fixture.temp.path().to_string_lossy()}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::OK);
    let selected = client
        .post(format!("{base}/api/linden/session/{SESSION}/model"))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"id":"test-model","providerID":"linden"}))
        .send()
        .await
        .unwrap();
    assert_eq!(selected.status(), StatusCode::OK);
    let host = Host {
        base,
        client,
        server,
        grants: ServiceAllowlist::default(),
        _work_grant: None,
    };
    let mut stream = host.events().await;
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );
    host.inbox_and_turn(0).await;
    assert_eq!(
        expect_event(&mut stream, &mut buffer, "session.turn.finished").await["data"]["status"],
        "completed"
    );
    chat_allowed.store(true, Ordering::SeqCst);
    host.inbox_and_turn(1).await;
    let pending = expect_event(&mut stream, &mut buffer, "session.request.pending").await;
    assert_eq!(
        pending["data"]["request"]["payload"]["request"]["resources"][0],
        "mcp:dynamic/web_search"
    );
    assert_eq!(
        pending["data"]["request"]["payload"]["request"]["action"],
        "dynamic_web_search"
    );
    assert_eq!(
        expect_event(&mut stream, &mut buffer, "session.turn.finished").await["data"]["status"],
        "awaiting_request"
    );
    assert_eq!(fixture.invoked.load(Ordering::SeqCst), 0);
    let request_id = pending["data"]["request"]["id"].as_str().unwrap();
    approve(&host, request_id).await;
    assert_eq!(
        expect_event(&mut stream, &mut buffer, "session.turn.finished").await["data"]["status"],
        "completed"
    );
    let search_tool = |request: &Value| {
        request["tools"]
            .as_array()
            .and_then(|tools| {
                tools
                    .iter()
                    .find(|tool| tool["function"]["name"] == "dynamic_web_search")
            })
            .cloned()
    };
    {
        let sent = requests.lock().unwrap();
        assert_eq!(sent.len(), 3);
        assert!(search_tool(&sent[0]).is_none());
        let definition = search_tool(&sent[1]).expect("search tool available to chat model");
        assert_eq!(
            definition["function"]["parameters"]["properties"]["query"]["type"],
            "string"
        );
        assert!(search_tool(&sent[2]).is_some());
        assert!(sent[2]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| {
                message["role"] == "tool"
                    && message["tool_call_id"] == "call_search_1"
                    && message["content"]
                        .as_str()
                        .unwrap_or("")
                        .contains("called web_search")
            }));
    }
    assert_eq!(
        fixture.calls.lock().unwrap().as_slice(),
        &[json!({
            "name":"web_search",
            "arguments":{"query":"linden release"}
        })]
    );
    chat_allowed.store(false, Ordering::SeqCst);
    for (agent, prompt_id, exposes_user_mcp) in [("office", 2, false), ("engineering", 3, true)] {
        let switched = host
            .client
            .post(format!("{}/api/linden/session/{SESSION}/agent", host.base))
            .basic_auth("linden", Some("fixture-password"))
            .json(&json!({"agent":agent}))
            .send()
            .await
            .unwrap();
        assert_eq!(switched.status(), StatusCode::NO_CONTENT);
        host.inbox_and_turn(prompt_id).await;
        assert_eq!(
            expect_event(&mut stream, &mut buffer, "session.turn.finished").await["data"]["status"],
            "completed"
        );
        let sent = requests.lock().unwrap();
        assert_eq!(
            search_tool(sent.last().unwrap()).is_some(),
            exposes_user_mcp,
            "agent {agent} received the wrong MCP tool set"
        );
    }
    fixture.shutdown.cancel();
    fixture.mcp_server.abort();
    host.server.abort();
}

// Work sessions need working folders, a coding feature.
#[cfg(feature = "coding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn desktop_model_step_exposes_and_invokes_approved_mcp_web_search() {
    let fixture = mcp_fixture().await;
    fixture.phase.store(5, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(65)).await;
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = search_gateway(requests.clone(), 1).await;
    let local_invoked = Arc::new(AtomicUsize::new(0));
    let host = combined_host(&fixture, origin, local_invoked.clone(), false).await;
    let mut stream = host.events().await;
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );
    host.inbox_and_turn(0).await;
    let pending = expect_event(&mut stream, &mut buffer, "session.request.pending").await;
    assert_eq!(
        pending["data"]["request"]["payload"]["request"]["resources"][0],
        "mcp:dynamic/web_search"
    );
    assert_eq!(
        expect_event(&mut stream, &mut buffer, "session.turn.finished").await["data"]["status"],
        "awaiting_request"
    );
    assert_eq!(fixture.invoked.load(Ordering::SeqCst), 0);
    approve(&host, pending["data"]["request"]["id"].as_str().unwrap()).await;
    assert_eq!(
        expect_event(&mut stream, &mut buffer, "session.turn.finished").await["data"]["status"],
        "completed"
    );
    let sent = requests.lock().unwrap();
    assert_eq!(sent.len(), 2);
    let tools = sent[0]["tools"].as_array().unwrap();
    assert!(tools
        .iter()
        .any(|tool| tool["function"]["name"] == "fixture_local"));
    let search = tools
        .iter()
        .find(|tool| tool["function"]["name"] == "dynamic_web_search")
        .expect("search tool available beside desktop local tools");
    assert_eq!(
        search["function"]["parameters"]["properties"]["query"]["type"],
        "string"
    );
    assert!(sent[1]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|message| {
            message["role"] == "tool"
                && message["tool_call_id"] == "call_search_1"
                && message["content"]
                    .as_str()
                    .unwrap_or("")
                    .contains("called web_search")
        }));
    drop(sent);
    assert_eq!(
        fixture.calls.lock().unwrap().as_slice(),
        &[json!({
            "name":"web_search",
            "arguments":{"query":"linden release"}
        })]
    );
    assert_eq!(local_invoked.load(Ordering::SeqCst), 0);
    fixture.shutdown.cancel();
    fixture.mcp_server.abort();
    host.server.abort();
}

// Work sessions need working folders, a coding feature.
#[cfg(feature = "coding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn each_model_step_reconciles_expired_mcp_catalog_without_stale_tools() {
    let fixture = mcp_fixture().await;
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = gateway(requests.clone(), false).await;
    let host = host(&fixture, origin).await;
    let mut stream = host.events().await;
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );
    for phase in 0..=3 {
        fixture.phase.store(phase, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(65)).await;
        host.inbox_and_turn(phase).await;
        if phase == 3 {
            let failure =
                expect_event(&mut stream, &mut buffer, "session.mcp.discovery_failed").await;
            assert_eq!(failure["data"]["serverID"], "dynamic");
            assert_eq!(failure["data"]["code"], "discovery_failed");
        }
        let finished = expect_event(&mut stream, &mut buffer, "session.turn.finished").await;
        assert_eq!(finished["data"]["status"], "completed");
    }
    let requests = requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 4);
    let names = |request: &Value| -> Vec<String> {
        request["tools"]
            .as_array()
            .map(|tools| {
                tools
                    .iter()
                    .map(|tool| tool["function"]["name"].as_str().unwrap().to_owned())
                    .collect()
            })
            .unwrap_or_default()
    };
    let alpha = mcp_model_name("dynamic", "alpha").unwrap();
    let beta = mcp_model_name("dynamic", "beta").unwrap();
    assert_eq!(alpha, "dynamic_alpha");
    assert_eq!(beta, "dynamic_beta");
    // Tools keep the order they were first declared in; a later one is appended.
    let sketch = "draw_sketch".to_owned();
    let widget = "show_widget".to_owned();
    let subagent = "subagent".to_owned();
    assert_eq!(
        names(&requests[0]),
        [
            sketch.clone(),
            alpha.clone(),
            widget.clone(),
            subagent.clone()
        ]
    );
    assert_eq!(
        names(&requests[1]),
        [
            sketch.clone(),
            alpha.clone(),
            widget.clone(),
            subagent.clone(),
            beta.clone()
        ]
    );
    // Declared tools are never withdrawn within an epoch: a tool that went
    // away stays defined and is listed as unavailable instead.
    assert_eq!(
        names(&requests[2]),
        [
            sketch.clone(),
            alpha.clone(),
            widget.clone(),
            subagent.clone(),
            beta.clone()
        ]
    );
    assert_eq!(
        names(&requests[3]),
        [sketch, alpha.clone(), widget, subagent, beta.clone()]
    );
    let messages = |request: &Value| request["messages"].to_string();
    assert!(messages(&requests[2]).contains("Do not call them: dynamic_alpha."));
    assert!(messages(&requests[3]).contains("Do not call them: dynamic_alpha, dynamic_beta."));
    assert!(requests
        .iter()
        .flat_map(&names)
        .all(|name| name != "execute" && name != "search"));
    assert!(fixture.listed.load(Ordering::SeqCst) >= 5);
    assert_eq!(fixture.invoked.load(Ordering::SeqCst), 0);
    drop(requests);
    fixture
        .bridge
        .runtime()
        .unregister("dynamic")
        .await
        .unwrap();
    fixture.shutdown.cancel();
    fixture.mcp_server.abort();
    host.server.abort();
}

// Work sessions need working folders, a coding feature.
#[cfg(feature = "coding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mcp_initialize_instructions_follow_the_same_live_step_tool_snapshot() {
    let fixture = mcp_fixture_with_guidance(
        Duration::from_millis(50),
        Some("Use alpha when a task needs the local fixture."),
    )
    .await;
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = gateway(requests.clone(), false).await;
    let host = host(&fixture, origin).await;
    let mut stream = host.events().await;
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );

    for (step, phase) in [0, 4, 0].into_iter().enumerate() {
        fixture.phase.store(phase, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(65)).await;
        host.inbox_and_turn(step).await;
        let finished = expect_event(&mut stream, &mut buffer, "session.turn.finished").await;
        assert_eq!(finished["data"]["status"], "completed");
    }
    let sent = requests.lock().unwrap().clone();
    assert_eq!(sent.len(), 3);
    let contains = |request: &Value, needle: &str| request["messages"].to_string().contains(needle);
    assert!(contains(&sent[0], "<mcp_instructions>"));
    assert!(contains(
        &sent[0],
        "Use alpha when a task needs the local fixture."
    ));
    assert!(!contains(&sent[0], "through `execute`"));
    assert!(offers(&sent[0], "dynamic_alpha"));

    assert!(offers(&sent[1], "dynamic_alpha"));
    assert!(contains(&sent[1], "Do not call them: dynamic_alpha."));
    assert!(!contains(&sent[1], "<mcp_instructions>"));
    assert!(contains(
        &sent[1],
        "MCP server instructions are no longer available."
    ));

    assert!(offers(&sent[2], "dynamic_alpha"));
    assert!(contains(
        &sent[2],
        "Use alpha when a task needs the local fixture."
    ));
    assert!(!contains(&sent[2], "through `execute`"));
    fixture.shutdown.cancel();
    fixture.mcp_server.abort();
    host.server.abort();
}

// Work sessions need working folders, a coding feature.
#[cfg(feature = "coding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tool_disabled_model_keeps_pure_text_turns_when_mcp_tools_appear() {
    let fixture = mcp_fixture().await;
    fixture.phase.store(4, Ordering::SeqCst); // No tools when model is selected.
    tokio::time::sleep(Duration::from_millis(65)).await;
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = gateway(requests.clone(), false).await;
    let host = host_with_context_limit(&fixture, origin, None, Some(false), true).await;
    let mut stream = host.events().await;
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );
    host.inbox_and_turn(0).await;
    let first = expect_event(&mut stream, &mut buffer, "session.turn.finished").await;
    assert_eq!(first["data"]["status"], "completed");
    assert_eq!(requests.lock().unwrap().len(), 1);

    fixture.phase.store(1, Ordering::SeqCst); // Tools appear by next TTL check.
    tokio::time::sleep(Duration::from_millis(65)).await;
    host.inbox_and_turn(1).await;
    let second = expect_event(&mut stream, &mut buffer, "session.turn.finished").await;
    assert_eq!(second["data"]["status"], "completed");
    let sent = requests.lock().unwrap().clone();
    assert_eq!(sent.len(), 2);
    assert!(sent.iter().all(|request| {
        request["tools"].is_null() || request["tools"].as_array().is_some_and(Vec::is_empty)
    }));
    fixture
        .bridge
        .runtime()
        .unregister("dynamic")
        .await
        .unwrap();
    fixture.shutdown.cancel();
    fixture.mcp_server.abort();
    host.server.abort();
}

// Work sessions need working folders, a coding feature.
#[cfg(feature = "coding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn budget_status_warns_without_truncating_model_tools() {
    let fixture = mcp_fixture().await;
    fixture.phase.store(1, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(65)).await;
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = gateway(requests.clone(), false).await;
    let host = host_with_context_limit(&fixture, origin, Some(100), None, true).await;
    let before = host
        .client
        .get(format!(
            "{}/api/linden/session/{SESSION}/mcp/budget",
            host.base
        ))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(before.status(), StatusCode::OK);
    assert!(before.json::<Value>().await.unwrap()["data"].is_null());
    let mut stream = host.events().await;
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );
    host.inbox_and_turn(0).await;
    let event = expect_event(&mut stream, &mut buffer, "session.mcp.definition_budget").await;
    let budget = &event["data"]["budget"];
    assert_eq!(budget["contextLimit"], 100);
    assert_eq!(budget["budgetTokens"], 10);
    assert_eq!(budget["exceeded"], true);
    assert_eq!(budget["services"][0]["serverID"], "dynamic");
    assert_eq!(budget["services"][0]["toolCount"], 2);
    assert!(budget["estimatedTokens"].as_u64().unwrap() > 10);
    assert_eq!(budget["protocol"], "chat_completions");
    let status = host
        .client
        .get(format!(
            "{}/api/linden/session/{SESSION}/mcp/budget",
            host.base
        ))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(status.status(), StatusCode::OK);
    assert_eq!(status.json::<Value>().await.unwrap()["data"], *budget);
    let missing = host
        .client
        .get(format!(
            "{}/api/linden/session/ses_missing/mcp/budget",
            host.base
        ))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    let finished = expect_event(&mut stream, &mut buffer, "session.turn.finished").await;
    assert_eq!(finished["data"]["status"], "completed");
    // The context budget shows what the request carried: system prompt,
    // instructions, built-in and MCP tools, and the conversation as the rest
    // of the provider's count.
    let context = host
        .client
        .get(format!("{}/api/linden/session/{SESSION}/budget", host.base))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    let parts = &context["data"]["parts"];
    assert_eq!(context["data"]["used"], 3020, "{context}");
    assert!(parts["system"].as_u64().unwrap() > 0, "{context}");
    assert!(parts["tools"].as_u64().unwrap() > 0, "{context}");
    assert!(parts["mcp_tools"].as_u64().unwrap() > 0, "{context}");
    let sum = [
        "system",
        "instructions",
        "memory",
        "tools",
        "mcp_tools",
        "messages",
    ]
    .iter()
    .map(|key| parts[key].as_u64().unwrap())
    .sum::<u64>();
    assert_eq!(sum, 3020, "{context}");
    {
        let requests = requests.lock().unwrap();
        let names = requests[0]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["function"]["name"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            names,
            [
                "draw_sketch",
                "dynamic_alpha",
                "dynamic_beta",
                "show_widget",
                "subagent"
            ]
        );
    }
    fixture
        .bridge
        .runtime()
        .unregister("dynamic")
        .await
        .unwrap();
    fixture.shutdown.cancel();
    fixture.mcp_server.abort();
    host.server.abort();
}

async fn approval_flow(fail_after_pending: bool, revoke_after_pending: bool, decision: &str) {
    let fixture = mcp_fixture().await;
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = gateway(requests.clone(), true).await;
    let host = host(&fixture, origin).await;
    let mut stream = host.events().await;
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );
    host.inbox_and_turn(0).await;
    let pending = expect_event(&mut stream, &mut buffer, "session.request.pending").await;
    assert_eq!(
        pending["data"]["request"]["payload"]["request"]["resources"][0],
        "mcp:dynamic/alpha"
    );
    assert_eq!(
        pending["data"]["request"]["payload"]["request"]["action"],
        "dynamic_alpha"
    );
    let request_id = pending["data"]["request"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let first_finished = expect_event(&mut stream, &mut buffer, "session.turn.finished").await;
    assert_eq!(first_finished["data"]["status"], "awaiting_request");
    assert_eq!(fixture.invoked.load(Ordering::SeqCst), 0);
    if fail_after_pending {
        fixture.phase.store(3, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(65)).await;
    }
    if revoke_after_pending {
        host.grants.replace(Vec::<String>::new());
    }
    let response = host
        .client
        .post(format!(
            "{}/api/linden/session/{SESSION}/request/{request_id}/reply",
            host.base
        ))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"response":{"decision":decision}}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let reply: Value = response.json().await.unwrap();
    assert_eq!(reply["resumeQueued"], true);
    let finished = expect_event(&mut stream, &mut buffer, "session.turn.finished").await;
    assert_eq!(finished["data"]["status"], "completed");
    assert_eq!(
        fixture.invoked.load(Ordering::SeqCst),
        usize::from(!fail_after_pending && !revoke_after_pending && decision == "once")
    );
    let database = fixture.temp.path().join("sessions.sqlite");
    let store = SessionStore::open(database).unwrap();
    assert_eq!(
        store.request(SESSION, &request_id).unwrap().unwrap().status,
        RequestStatus::Resolved
    );
    let history = store.messages(SESSION).unwrap();
    assert_eq!(
        history
            .iter()
            .map(|message| message.kind.as_str())
            .collect::<Vec<_>>(),
        if fail_after_pending || revoke_after_pending {
            // The withdrawn service's tool stays declared; a notice marks it
            // unavailable before the next model step.
            &["user", "assistant", "tool", "system", "assistant"][..]
        } else {
            &["user", "assistant", "tool", "assistant"][..]
        }
    );
    assert_eq!(
        history[2].body["is_error"],
        fail_after_pending || revoke_after_pending || decision == "reject"
    );
    let requests = requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 2);
    if fail_after_pending || revoke_after_pending {
        assert!(offers(
            &requests[1],
            &mcp_model_name("dynamic", "alpha").unwrap()
        ));
        assert!(requests[1]["messages"]
            .to_string()
            .contains("Do not call them: dynamic_alpha."));
    } else {
        assert!(offers(
            &requests[1],
            &mcp_model_name("dynamic", "alpha").unwrap()
        ));
        let tool_call_ids = requests[1]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|message| message["role"] == "tool")
            .map(|message| message["tool_call_id"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(tool_call_ids, ["call_mcp_1"]);
    }
    drop(requests);
    fixture
        .bridge
        .runtime()
        .unregister("dynamic")
        .await
        .unwrap();
    fixture.shutdown.cancel();
    fixture.mcp_server.abort();
    host.server.abort();
}

async fn protocol_mcp_approval_flow(protocol: TextProtocol, decision: &str) {
    let fixture = mcp_fixture().await;
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = protocol_gateway(requests.clone(), protocol).await;
    let host = host_with_protocol_and_options(&fixture, origin, None, None, true, protocol).await;
    let mut stream = host.events().await;
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );
    host.inbox_and_turn(0).await;
    let pending = expect_event(&mut stream, &mut buffer, "session.request.pending").await;
    assert_eq!(
        pending["data"]["request"]["payload"]["request"]["resources"][0],
        "mcp:dynamic/alpha"
    );
    assert_eq!(
        pending["data"]["request"]["payload"]["request"]["action"],
        "dynamic_alpha"
    );
    let request_id = pending["data"]["request"]["id"].as_str().unwrap();
    let first_finished = expect_event(&mut stream, &mut buffer, "session.turn.finished").await;
    assert_eq!(first_finished["data"]["status"], "awaiting_request");
    assert_eq!(fixture.invoked.load(Ordering::SeqCst), 0);

    let response = host
        .client
        .post(format!(
            "{}/api/linden/session/{SESSION}/request/{request_id}/reply",
            host.base
        ))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"response":{"decision":decision}}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let reply: Value = response.json().await.unwrap();
    assert_eq!(reply["resumeQueued"], true);
    let finished = expect_event(&mut stream, &mut buffer, "session.turn.finished").await;
    assert_eq!(finished["data"]["status"], "completed");
    assert_eq!(
        fixture.invoked.load(Ordering::SeqCst),
        usize::from(decision == "once")
    );

    let store = SessionStore::open(fixture.temp.path().join("sessions.sqlite")).unwrap();
    assert_eq!(
        store.request(SESSION, request_id).unwrap().unwrap().status,
        RequestStatus::Resolved
    );
    let history = store.messages(SESSION).unwrap();
    assert_eq!(
        history
            .iter()
            .map(|message| message.kind.as_str())
            .collect::<Vec<_>>(),
        ["user", "assistant", "tool", "assistant"]
    );
    assert_eq!(history[2].body["is_error"], decision == "reject");
    let expected_result = if decision == "once" {
        "called alpha"
    } else {
        "permission denied"
    };
    assert!(
        history[2].body["result"]
            .to_string()
            .contains(expected_result),
        "persisted result: {}",
        history[2].body
    );

    let sent = requests.lock().unwrap().clone();
    assert_eq!(sent.len(), 2);
    let tool_name = mcp_model_name("dynamic", "alpha").unwrap();
    assert!(offers(&sent[0], &tool_name));
    assert!(offers(&sent[1], &tool_name));
    match protocol {
        TextProtocol::Responses => {
            let input = sent[1]["input"].as_array().unwrap();
            let call = input
                .iter()
                .find(|item| item["type"] == "function_call")
                .expect("persisted function call in second Responses request");
            let result = input
                .iter()
                .find(|item| item["type"] == "function_call_output")
                .expect("persisted tool result in second Responses request");
            assert_eq!(call["name"], tool_name);
            assert_eq!(call["call_id"], "call_mcp_1");
            assert_eq!(result["call_id"], call["call_id"]);
            assert!(result["output"].to_string().contains(expected_result));
        }
        TextProtocol::Messages => {
            let messages = sent[1]["messages"].as_array().unwrap();
            let call = messages
                .iter()
                .filter_map(|message| message["content"].as_array())
                .flat_map(|content| content.iter())
                .find(|item| item["type"] == "tool_use")
                .expect("persisted tool use in second Messages request");
            let result = messages
                .iter()
                .filter_map(|message| message["content"].as_array())
                .flat_map(|content| content.iter())
                .find(|item| item["type"] == "tool_result")
                .expect("persisted tool result in second Messages request");
            assert_eq!(call["name"], tool_name);
            assert_eq!(call["id"], "call_mcp_1");
            assert_eq!(result["tool_use_id"], call["id"]);
            assert_eq!(result["is_error"], decision == "reject");
            assert!(result["content"].to_string().contains(expected_result));
        }
        TextProtocol::ChatCompletions => unreachable!("protocol-specific regression"),
    }
    fixture
        .bridge
        .runtime()
        .unregister("dynamic")
        .await
        .unwrap();
    fixture.shutdown.cancel();
    fixture.mcp_server.abort();
    host.server.abort();
}

// Work sessions need working folders, a coding feature.
#[cfg(feature = "coding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn responses_mcp_approval_and_rejection_persist_for_next_model_step() {
    for decision in ["once", "reject"] {
        protocol_mcp_approval_flow(TextProtocol::Responses, decision).await;
    }
}

// Work sessions need working folders, a coding feature.
#[cfg(feature = "coding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn messages_mcp_approval_and_rejection_persist_for_next_model_step() {
    for decision in ["once", "reject"] {
        protocol_mcp_approval_flow(TextProtocol::Messages, decision).await;
    }
}

// Work sessions need working folders, a coding feature.
#[cfg(feature = "coding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn approved_mcp_call_retains_service_and_raw_tool_identity() {
    approval_flow(false, false, "once").await;
}

// Work sessions need working folders, a coding feature.
#[cfg(feature = "coding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_discovery_before_approval_resume_drops_old_route() {
    approval_flow(true, false, "once").await;
}

// Work sessions need working folders, a coding feature.
#[cfg(feature = "coding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejected_mcp_call_never_invokes_remote_server() {
    approval_flow(false, false, "reject").await;
}

// Work sessions need working folders, a coding feature.
#[cfg(feature = "coding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn revoking_service_after_approval_request_blocks_the_remote_call() {
    approval_flow(false, true, "once").await;
}

struct CountingLocal(Arc<AtomicUsize>);

impl LocalBackend for CountingLocal {
    fn invoke(
        &mut self,
        tool_id: &str,
        input: &Map<String, Value>,
        authorized_path: Option<&Path>,
        _cancel: &dyn Cancellation,
    ) -> Result<Value, BackendFailure> {
        assert_eq!(tool_id, "fixture_local");
        assert_eq!(input.get("value"), Some(&json!("sample")));
        assert!(authorized_path.is_none());
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(json!({"result":"local result"}))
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
        panic!("local router must not invoke its empty MCP backend")
    }
}

async fn combined_gateway(requests: Arc<Mutex<Vec<Value>>>) -> String {
    let mcp_name = mcp_model_name("dynamic", "alpha").unwrap();
    let model = Router::new().route(
        "/v1/chat/completions",
        post(move |Json(request): Json<Value>| {
            let requests = requests.clone();
            let mcp_name = mcp_name.clone();
            async move {
                let number = {
                    let mut seen = requests.lock().unwrap();
                    seen.push(request);
                    seen.len()
                };
                let frame = if number == 1 {
                    json!({"choices":[{"delta":{"tool_calls":[
                        {"index":0,"id":"call_local_1","function":{"name":"fixture_local","arguments":"{\"value\":\"sample\"}"}},
                        {"index":1,"id":"call_mcp_1","function":{"name":mcp_name,"arguments":"{}"}}
                    ]},"finish_reason":"tool_calls"}]})
                } else {
                    json!({"choices":[{"delta":{"content":"both tools completed"},"finish_reason":"stop"}]})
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
    tokio::spawn(async move { axum::serve(listener, model).await.unwrap() });
    origin
}

async fn combined_host(
    fixture: &Fixture,
    origin: String,
    local_invoked: Arc<AtomicUsize>,
    mcp_first: bool,
) -> Host {
    let database = fixture.temp.path().join("sessions.sqlite");
    let state = ServerState::new(
        SessionStore::open(&database).unwrap(),
        "fixture-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_model(
        ModelRuntimeConfig::new(
            origin,
            "fixture-bearer",
            ModelSettings {
                protocol: TextProtocol::ChatCompletions,
                model_id: "test-model".into(),
                system: Vec::new(),
                tools: Vec::new(),
                max_output_tokens: Some(64),
            },
        )
        .unwrap(),
    );
    let local_factory = move |_session: &linden_session_store::SessionInfo,
                              _: linden_server::ToolPlaces<'_>| {
        let mut router = ToolRouter::new(CountingLocal(local_invoked.clone()), NoMcp);
        router
            .register_local(
                "fixture_local",
                "fixture_local",
                "fixture.invoke",
                WorkspaceAccess::None,
            )
            .map_err(|error| format!("{error:?}"))?;
        ToolRuntime::from_router(
            router,
            vec![ToolDefinition {
                name: "fixture_local".into(),
                description: "A local fixture tool".into(),
                input_schema: json!({"type":"object","properties":{"value":{"type":"string"}}}),
            }],
        )
        .map_err(str::to_owned)
    };
    let grants = ServiceAllowlist::new(["dynamic".to_owned()]);
    let session_grants = grants.clone();
    let host_roots = PreSessionWorkGrants::default();
    let work_grant = host_roots.grant(fixture.temp.path()).unwrap();
    let trusted_root = fixture.temp.path().to_path_buf();
    let state = if mcp_first {
        state
            .with_mcp_bridge(fixture.bridge.clone(), tokio::runtime::Handle::current())
            .with_tool_factory(local_factory)
    } else {
        state
            .with_tool_factory(local_factory)
            .with_mcp_bridge(fixture.bridge.clone(), tokio::runtime::Handle::current())
    }
    .with_mcp_service_grants(move |session| {
        if session.id == SESSION {
            session_grants.clone()
        } else {
            ServiceAllowlist::default()
        }
    })
    .with_pre_session_work_grants(host_roots)
    .with_prompt_attachment_roots(move |session| {
        (Path::new(&session.directory) == trusted_root)
            .then(|| trusted_root.clone())
            .into_iter()
            .collect()
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router(state)).await.unwrap() });
    let client = reqwest::Client::new();
    let response = client
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"id":SESSION,"folders":[fixture.temp.path().to_string_lossy()]}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    SessionStore::open(&database)
        .unwrap()
        .switch_agent(SESSION, "engineering", 1)
        .unwrap();
    Host {
        base,
        client,
        server,
        grants,
        _work_grant: Some(work_grant),
    }
}

async fn approve(host: &Host, request_id: &str) {
    let response = host
        .client
        .post(format!(
            "{}/api/linden/session/{SESSION}/request/{request_id}/reply",
            host.base
        ))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"response":{"decision":"once"}}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let reply: Value = response.json().await.unwrap();
    assert_eq!(reply["resumeQueued"], true);
}

async fn combined_flow(mcp_first: bool) {
    let fixture = mcp_fixture().await;
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = combined_gateway(requests.clone()).await;
    let local_invoked = Arc::new(AtomicUsize::new(0));
    let host = combined_host(&fixture, origin, local_invoked.clone(), mcp_first).await;
    let mut stream = host.events().await;
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );
    host.inbox_and_turn(0).await;
    let first_pending = expect_event(&mut stream, &mut buffer, "session.request.pending").await;
    assert_eq!(
        first_pending["data"]["request"]["payload"]["request"]["resources"][0],
        "local:fixture_local"
    );
    let local_request_id = first_pending["data"]["request"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let first_finished = expect_event(&mut stream, &mut buffer, "session.turn.finished").await;
    assert_eq!(first_finished["data"]["status"], "awaiting_request");
    approve(&host, &local_request_id).await;

    let second_pending = expect_event(&mut stream, &mut buffer, "session.request.pending").await;
    assert_eq!(
        second_pending["data"]["request"]["payload"]["request"]["resources"][0],
        "mcp:dynamic/alpha"
    );
    let mcp_request_id = second_pending["data"]["request"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let second_finished = expect_event(&mut stream, &mut buffer, "session.turn.finished").await;
    assert_eq!(second_finished["data"]["status"], "awaiting_request");
    approve(&host, &mcp_request_id).await;

    let final_finished = expect_event(&mut stream, &mut buffer, "session.turn.finished").await;
    assert_eq!(final_finished["data"]["status"], "completed");
    assert_eq!(local_invoked.load(Ordering::SeqCst), 1);
    assert_eq!(fixture.invoked.load(Ordering::SeqCst), 1);
    let store = SessionStore::open(fixture.temp.path().join("sessions.sqlite")).unwrap();
    assert_eq!(
        store
            .request(SESSION, &local_request_id)
            .unwrap()
            .unwrap()
            .status,
        RequestStatus::Resolved
    );
    assert_eq!(
        store
            .request(SESSION, &mcp_request_id)
            .unwrap()
            .unwrap()
            .status,
        RequestStatus::Resolved
    );
    assert_eq!(
        store
            .tool_attempt(SESSION, &mcp_request_id)
            .unwrap()
            .unwrap()
            .state,
        ToolAttemptState::Started
    );
    let history = store.messages(SESSION).unwrap();
    assert_eq!(
        history
            .iter()
            .map(|message| message.kind.as_str())
            .collect::<Vec<_>>(),
        ["user", "assistant", "tool", "tool", "assistant"]
    );
    assert_eq!(history[2].body["is_error"], false);
    assert_eq!(history[3].body["is_error"], false);
    let requests = requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 2);
    for request in &requests {
        let names = request["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["function"]["name"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>();
        assert_eq!(
            names,
            // Declared tools are sorted by name.
            [
                "draw_sketch".to_owned(),
                mcp_model_name("dynamic", "alpha").unwrap(),
                "fixture_local".to_owned(),
                "show_widget".to_owned(),
                "subagent".to_owned(),
            ]
        );
    }
    let tool_call_ids = requests[1]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] == "tool")
        .map(|message| message["tool_call_id"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(tool_call_ids, ["call_local_1", "call_mcp_1"]);
    drop(requests);
    fixture
        .bridge
        .runtime()
        .unregister("dynamic")
        .await
        .unwrap();
    fixture.shutdown.cancel();
    fixture.mcp_server.abort();
    host.server.abort();
}

// Work sessions need working folders, a coding feature.
#[cfg(feature = "coding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_and_mcp_tools_share_one_turn_in_either_builder_order() {
    combined_flow(false).await;
    combined_flow(true).await;
}

// Work sessions need working folders, a coding feature.
#[cfg(feature = "coding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mcp_input_required_answer_is_validated_and_request_state_stays_private() {
    let fixture = mcp_fixture().await;
    fixture.require_input.store(true, Ordering::SeqCst);
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = gateway(requests.clone(), true).await;
    let host = host(&fixture, origin).await;
    let mut stream = host.events().await;
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );
    host.inbox_and_turn(0).await;
    let approval = expect_event(&mut stream, &mut buffer, "session.request.pending").await;
    let approval_id = approval["data"]["request"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(approval["data"]["request"]["kind"], "permission");
    assert_eq!(
        expect_event(&mut stream, &mut buffer, "session.turn.finished").await["data"]["status"],
        "awaiting_request"
    );
    approve(&host, &approval_id).await;

    let question = expect_event(&mut stream, &mut buffer, "session.request.pending").await;
    let question_id = question["data"]["request"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(question["data"]["request"]["kind"], "question");
    assert_eq!(
        question["data"]["request"]["payload"]["request"]["type"],
        "mcp_input_required"
    );
    assert_eq!(
        question["data"]["request"]["payload"]["request"]["inputRequests"]["title"]["method"],
        "elicitation/create"
    );
    assert!(!question.to_string().contains("requestState"));
    assert!(!question.to_string().contains("opaque-state"));
    assert_eq!(
        expect_event(&mut stream, &mut buffer, "session.turn.finished").await["data"]["status"],
        "awaiting_request"
    );
    let pending: Value = host
        .client
        .get(format!(
            "{}/api/linden/session/{SESSION}/request",
            host.base
        ))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!pending.to_string().contains("requestState"));
    assert!(!pending.to_string().contains("opaque-state"));
    let store = SessionStore::open(fixture.temp.path().join("sessions.sqlite")).unwrap();
    let raw = store.request(SESSION, &question_id).unwrap().unwrap();
    assert_eq!(raw.payload["request"]["requestState"], "opaque-state");
    drop(store);

    let wrong = host
        .client
        .post(format!(
            "{}/api/linden/session/{SESSION}/request/{question_id}/reply",
            host.base
        ))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"response":{"inputResponses":{"wrong":{"action":"accept"}}}}))
        .send()
        .await
        .unwrap();
    assert_eq!(wrong.status(), StatusCode::BAD_REQUEST);
    assert_eq!(fixture.invoked.load(Ordering::SeqCst), 1);

    let response = host
        .client
        .post(format!(
            "{}/api/linden/session/{SESSION}/request/{question_id}/reply",
            host.base
        ))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"response":{"inputResponses":{"title":{"action":"accept","content":{"title":"Test note"}}}}}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let reply: Value = response.json().await.unwrap();
    assert_eq!(reply["resumeQueued"], true);
    assert!(!reply.to_string().contains("requestState"));
    assert!(!reply.to_string().contains("opaque-state"));
    let resolved = expect_event(&mut stream, &mut buffer, "session.request.resolved").await;
    assert!(!resolved.to_string().contains("requestState"));
    assert!(!resolved.to_string().contains("opaque-state"));
    let finished = expect_event(&mut stream, &mut buffer, "session.turn.finished").await;
    assert_eq!(finished["data"]["status"], "completed");
    assert_eq!(fixture.invoked.load(Ordering::SeqCst), 2);
    assert_eq!(
        fixture.answer.lock().unwrap().as_ref().unwrap()["title"]["content"]["title"],
        "Test note"
    );
    assert_eq!(requests.lock().unwrap().len(), 2);
    let store = SessionStore::open(fixture.temp.path().join("sessions.sqlite")).unwrap();
    assert_eq!(
        store
            .request(SESSION, &question_id)
            .unwrap()
            .unwrap()
            .status,
        RequestStatus::Resolved
    );
    let history = store.messages(SESSION).unwrap();
    assert_eq!(
        history
            .iter()
            .map(|message| message.kind.as_str())
            .collect::<Vec<_>>(),
        ["user", "assistant", "tool", "assistant"]
    );
    assert_eq!(history[2].body["is_error"], false);
    fixture
        .bridge
        .runtime()
        .unregister("dynamic")
        .await
        .unwrap();
    fixture.shutdown.cancel();
    fixture.mcp_server.abort();
    host.server.abort();
}
