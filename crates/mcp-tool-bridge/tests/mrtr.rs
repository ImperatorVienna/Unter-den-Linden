use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use linden_executor::{
    Executor, MessageIds, ModelClient, ModelContext, ModelFailure, RunOptions, RunOutcome,
};
use linden_mcp_runtime::{McpProtocolMode, ServerSpec, TransportSpec};
use linden_mcp_tool_bridge::McpToolBridge;
use linden_protocol::{OutputPart, TurnOutput};
use linden_session_store::{AdmitInbox, CreateSession, Delivery, InboxKind, SessionStore};
use linden_tool_api::NeverCancel;
use linden_tool_api::RequestKind;
use linden_tool_router::{BackendFailure, LocalBackend, ToolRouter};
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
use tokio_util::sync::CancellationToken;

const SESSION: &str = "ses_mrtr_test";
const STATE: &str = "opaque-state + spaces \"quoted\"\n\ttab";

struct NoLocal;
impl LocalBackend for NoLocal {
    fn invoke(
        &mut self,
        _tool_id: &str,
        _input: &Map<String, Value>,
        _authorized_path: Option<&std::path::Path>,
        _cancel: &dyn linden_tool_api::Cancellation,
    ) -> Result<Value, BackendFailure> {
        Err(BackendFailure::Denied)
    }
}

#[derive(Clone)]
struct InputServer {
    calls: Arc<AtomicUsize>,
    omit_state: bool,
    url_mode: bool,
}
impl ServerHandler for InputServer {
    fn get_info(&self) -> ServerConfig {
        let mut config = ServerConfig::new(ServerCapabilities::builder().enable_tools().build());
        config.protocol_version = ProtocolVersion::V_2026_07_28;
        config
    }
    async fn list_tools(
        &self,
        _request: Option<rmcp::model::PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        Ok(ListToolsResult::with_all_items(vec![Tool::new(
            "create_note",
            "Create a note after asking for a title",
            Arc::new(Default::default()),
        )]))
    }
    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, rmcp::ErrorData> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if request.input_responses.is_none() {
            let mut requests = BTreeMap::new();
            let params = if self.url_mode {
                ElicitRequestParams::UrlElicitationParams {
                    meta: None,
                    message: "Complete external authorization".into(),
                    url: "https://example.invalid/authorize".into(),
                    elicitation_id: String::new(),
                }
            } else {
                ElicitRequestParams::FormElicitationParams {
                    meta: None,
                    message: "Choose a title".into(),
                    requested_schema: serde_json::from_value(json!({
                        "type":"object",
                        "properties":{"title":{"type":"string"}},
                        "required":["title"]
                    }))
                    .unwrap(),
                }
            };
            requests.insert(
                "title".into(),
                InputRequest::Elicitation(ElicitRequest::new(params)),
            );
            let state = (!self.omit_state).then(|| STATE.to_owned());
            return Ok(InputRequiredResult::new(Some(requests), state).into());
        }
        // A stateful server gets its state echoed; a stateless one gets none.
        if request.request_state.as_deref() != (!self.omit_state).then_some(STATE) {
            return Err(rmcp::ErrorData::invalid_params("state mismatch", None));
        }
        let title = request
            .input_responses
            .as_ref()
            .and_then(|items| items.get("title"))
            .and_then(|value| value.pointer("/content/title"))
            .and_then(Value::as_str)
            .ok_or_else(|| rmcp::ErrorData::invalid_params("title missing", None))?;
        Ok(CallToolResult::success(vec![ContentBlock::text(title)]).into())
    }
}

struct SequenceModel(VecDeque<TurnOutput>);
impl ModelClient for SequenceModel {
    fn step(
        &mut self,
        _context: ModelContext<'_>,
        _cancel: &dyn linden_tool_api::Cancellation,
    ) -> Result<TurnOutput, ModelFailure> {
        Ok(self.0.pop_front().expect("unexpected model step"))
    }
}
struct Ids(u32);
impl MessageIds for Ids {
    fn next_message_id(&mut self) -> String {
        self.0 += 1;
        format!("msg_mrtr_{}", self.0)
    }
}
fn output_tool() -> TurnOutput {
    TurnOutput {
        parts: vec![OutputPart::ToolCall {
            id: "call_1".into(),
            name: "mcp_create_note".into(),
            input: json!({"path":"fixture"}),
        }],
        finish_reason: Some("tool_calls".into()),
        ..Default::default()
    }
}
fn output_text() -> TurnOutput {
    TurnOutput {
        parts: vec![OutputPart::Text {
            id: "text_1".into(),
            text: "done".into(),
        }],
        finish_reason: Some("stop".into()),
        ..Default::default()
    }
}
fn run(
    store: &mut SessionStore,
    model: &mut SequenceModel,
    router: &mut ToolRouter<NoLocal, McpToolBridge>,
    ids: &mut Ids,
) -> RunOutcome {
    tokio::task::block_in_place(|| {
        Executor {
            store,
            model,
            tools: router,
            ids,
        }
        .run(SESSION, RunOptions::new(200), &NeverCancel)
        .unwrap()
    })
}

async fn fixture(
    omit_state: bool,
    url_mode: bool,
) -> (
    String,
    Arc<AtomicUsize>,
    CancellationToken,
    tokio::task::JoinHandle<()>,
) {
    let calls = Arc::new(AtomicUsize::new(0));
    let shutdown = CancellationToken::new();
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(true)
        .with_json_response(true)
        .with_sse_keep_alive(None)
        .with_cancellation_token(shutdown.clone());
    let server_calls = calls.clone();
    let service: StreamableHttpService<InputServer, LocalSessionManager> =
        StreamableHttpService::new(
            move || {
                Ok::<_, std::io::Error>(InputServer {
                    calls: server_calls.clone(),
                    omit_state,
                    url_mode,
                })
            },
            Default::default(),
            config,
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, axum::Router::new().nest_service("/mcp", service))
            .await
            .unwrap();
    });
    (format!("http://{address}/mcp"), calls, shutdown, server)
}
async fn connect_bridge(url: &str) -> McpToolBridge {
    let bridge = McpToolBridge::new(tokio::runtime::Handle::current());
    let runtime = bridge.runtime();
    let mut spec = ServerSpec::new(
        "local-test",
        TransportSpec::StreamableHttp {
            url: url.to_owned(),
            headers: BTreeMap::new(),
        },
    );
    spec.protocol_mode = McpProtocolMode::Require2026July28;
    spec.connect_timeout = Duration::from_secs(5);
    spec.call_timeout = Duration::from_secs(5);
    runtime.register(spec).await.unwrap();
    runtime.connect("local-test").await.unwrap();
    bridge
}
fn populate_store(store: &mut SessionStore) {
    store
        .create_session(CreateSession {
            id: SESSION.into(),
            parent_id: None,
            directory: Some("/tmp".into()),
            title: None,
            permissions: None,
            metadata: None,
            now_ms: 100,
        })
        .unwrap();
    store
        .admit_inbox(AdmitInbox {
            id: "msg_user_1".into(),
            session_id: SESSION.into(),
            kind: InboxKind::User,
            payload: json!({"text":"create a note"}),
            delivery: Delivery::Queue,
            now_ms: 101,
        })
        .unwrap();
}
fn setup_store() -> SessionStore {
    let mut store = SessionStore::in_memory().unwrap();
    populate_store(&mut store);
    store
}
fn make_router(bridge: McpToolBridge) -> ToolRouter<NoLocal, McpToolBridge> {
    let mut router = ToolRouter::new(NoLocal, bridge);
    router
        .register_mcp("mcp_create_note", "local-test", "create_note", "create")
        .unwrap();
    router
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn approval_then_input_required_then_answer_completes_without_replaying_initial_round() {
    let (url, calls, shutdown, server) = fixture(false, false).await;
    let bridge = connect_bridge(&url).await;
    let mut router = make_router(bridge.clone());
    let path = std::env::temp_dir().join(format!(
        "linden-mrtr-{}-{}.sqlite",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let mut store = SessionStore::open(&path).unwrap();
    populate_store(&mut store);
    let mut model = SequenceModel(VecDeque::from(vec![output_tool(), output_text()]));
    let mut ids = Ids(0);
    let permission = match run(&mut store, &mut model, &mut router, &mut ids) {
        RunOutcome::AwaitingRequest { request, .. } => request,
        other => panic!("unexpected: {other:?}"),
    };
    assert_eq!(permission.kind, RequestKind::Permission);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    store
        .resolve_request(SESSION, &permission.id, json!({"decision":"once"}), 210)
        .unwrap();
    let question = match run(&mut store, &mut model, &mut router, &mut ids) {
        RunOutcome::AwaitingRequest { request, .. } => request,
        other => panic!("unexpected: {other:?}"),
    };
    assert_eq!(question.kind, RequestKind::Question);
    assert_eq!(question.payload["request"]["type"], "mcp_input_required");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    drop(store);
    bridge.runtime().unregister("local-test").await.unwrap();
    drop(router);
    drop(bridge);
    let bridge = connect_bridge(&url).await;
    let mut router = make_router(bridge.clone());
    let mut store = SessionStore::open(&path).unwrap();
    store
        .resolve_request(
            SESSION,
            &question.id,
            json!({"inputResponses":{"title":{"action":"accept","content":{"title":"Test note"}}}}),
            220,
        )
        .unwrap();
    assert!(matches!(
        run(&mut store, &mut model, &mut router, &mut ids),
        RunOutcome::Completed { .. }
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let messages = store.messages(SESSION).unwrap();
    assert_eq!(
        messages[2].body["result"]["content"][0]["text"],
        "Test note"
    );
    bridge.runtime().unregister("local-test").await.unwrap();
    shutdown.cancel();
    server.abort();
    drop(store);
    std::fs::remove_file(path).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stateless_server_gets_its_arguments_again_with_the_answer() {
    // MCP lets a server ask without requestState: it decides from the answers
    // when the client repeats the call with them, so nothing ran before.
    let (url, calls, shutdown, server) = fixture(true, false).await;
    let bridge = connect_bridge(&url).await;
    let mut router = make_router(bridge.clone());
    let mut store = setup_store();
    let mut model = SequenceModel(VecDeque::from(vec![output_tool(), output_text()]));
    let mut ids = Ids(0);
    let permission = match run(&mut store, &mut model, &mut router, &mut ids) {
        RunOutcome::AwaitingRequest { request, .. } => request,
        other => panic!("unexpected: {other:?}"),
    };
    store
        .resolve_request(SESSION, &permission.id, json!({"decision":"once"}), 210)
        .unwrap();
    let question = match run(&mut store, &mut model, &mut router, &mut ids) {
        RunOutcome::AwaitingRequest { request, .. } => request,
        other => panic!("unexpected: {other:?}"),
    };
    assert_eq!(question.payload["request"]["type"], "mcp_input_required");
    assert!(question.payload["request"].get("requestState").is_none());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    store
        .resolve_request(
            SESSION,
            &question.id,
            json!({"inputResponses":{"title":{"action":"accept","content":{"title":"Stateless note"}}}}),
            220,
        )
        .unwrap();
    assert!(matches!(
        run(&mut store, &mut model, &mut router, &mut ids),
        RunOutcome::Completed { .. }
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        store.messages(SESSION).unwrap()[2].body["result"]["content"][0]["text"],
        "Stateless note"
    );
    bridge.runtime().unregister("local-test").await.unwrap();
    shutdown.cancel();
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn url_elicitation_is_blocked_without_replaying_the_call() {
    let (url, calls, shutdown, server) = fixture(false, true).await;
    let bridge = connect_bridge(&url).await;
    let mut router = make_router(bridge.clone());
    let mut store = setup_store();
    let mut model = SequenceModel(VecDeque::from(vec![output_tool(), output_text()]));
    let mut ids = Ids(0);
    let permission = match run(&mut store, &mut model, &mut router, &mut ids) {
        RunOutcome::AwaitingRequest { request, .. } => request,
        other => panic!("unexpected: {other:?}"),
    };
    store
        .resolve_request(SESSION, &permission.id, json!({"decision":"once"}), 210)
        .unwrap();
    assert!(matches!(
        run(&mut store, &mut model, &mut router, &mut ids),
        RunOutcome::Completed { .. }
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        store.messages(SESSION).unwrap()[2].body["result"]["error"],
        "mcp_input_required_unsupported_request"
    );
    assert!(store.pending_requests(SESSION).unwrap().is_empty());
    bridge.runtime().unregister("local-test").await.unwrap();
    shutdown.cancel();
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn malformed_input_response_does_not_call_remote_tool_again() {
    let (url, calls, shutdown, server) = fixture(false, false).await;
    let bridge = connect_bridge(&url).await;
    let mut router = make_router(bridge.clone());
    let mut store = setup_store();
    let mut model = SequenceModel(VecDeque::from(vec![output_tool(), output_text()]));
    let mut ids = Ids(0);
    let permission = match run(&mut store, &mut model, &mut router, &mut ids) {
        RunOutcome::AwaitingRequest { request, .. } => request,
        other => panic!("unexpected: {other:?}"),
    };
    store
        .resolve_request(SESSION, &permission.id, json!({"decision":"once"}), 210)
        .unwrap();
    let question = match run(&mut store, &mut model, &mut router, &mut ids) {
        RunOutcome::AwaitingRequest { request, .. } => request,
        other => panic!("unexpected: {other:?}"),
    };
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    store
        .resolve_request(
            SESSION,
            &question.id,
            json!({"inputResponses":{"wrong-key":{"action":"accept","content":{"title":"X"}}}}),
            220,
        )
        .unwrap();
    assert!(matches!(
        run(&mut store, &mut model, &mut router, &mut ids),
        RunOutcome::Completed { .. }
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        store.messages(SESSION).unwrap()[2].body["result"]["error"],
        "invalid_mcp_response"
    );
    bridge.runtime().unregister("local-test").await.unwrap();
    shutdown.cancel();
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn malformed_input_response_shape_does_not_call_remote_tool_again() {
    let (url, calls, shutdown, server) = fixture(false, false).await;
    let bridge = connect_bridge(&url).await;
    let mut router = make_router(bridge.clone());
    let mut store = setup_store();
    let mut model = SequenceModel(VecDeque::from(vec![output_tool(), output_text()]));
    let mut ids = Ids(0);
    let permission = match run(&mut store, &mut model, &mut router, &mut ids) {
        RunOutcome::AwaitingRequest { request, .. } => request,
        other => panic!("unexpected: {other:?}"),
    };
    store
        .resolve_request(SESSION, &permission.id, json!({"decision":"once"}), 210)
        .unwrap();
    let question = match run(&mut store, &mut model, &mut router, &mut ids) {
        RunOutcome::AwaitingRequest { request, .. } => request,
        other => panic!("unexpected: {other:?}"),
    };
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    store
        .resolve_request(
            SESSION,
            &question.id,
            json!({"inputResponses":{"title":{"action":"accept"}}}),
            220,
        )
        .unwrap();
    assert!(matches!(
        run(&mut store, &mut model, &mut router, &mut ids),
        RunOutcome::Completed { .. }
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        store.messages(SESSION).unwrap()[2].body["result"]["error"],
        "invalid_mcp_response"
    );
    bridge.runtime().unregister("local-test").await.unwrap();
    shutdown.cancel();
    server.abort();
}
