use axum::{
    http::{header::LOCATION, StatusCode},
    routing::any,
    Router,
};
use linden_mcp_runtime::{RuntimeError, ServerSpec, TransportSpec};
use linden_mcp_tool_bridge::{McpToolBridge, ServiceAllowlist};
use linden_tool_api::{NeverCancel, ToolCall, ToolExecutor, ToolOutcome};
use linden_tool_router::{
    ApprovalContext, ApprovalPolicy, BackendFailure, LocalBackend, PolicyDecision, ToolRouter,
};
use rmcp::{
    model::{
        CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, ListToolsResult,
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
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};
use tokio_util::sync::CancellationToken;

struct NoLocal;
impl LocalBackend for NoLocal {
    fn invoke(
        &mut self,
        _: &str,
        _: &Map<String, Value>,
        _: Option<&Path>,
        _: &dyn linden_tool_api::Cancellation,
    ) -> Result<Value, BackendFailure> {
        Err(BackendFailure::Denied)
    }
}

struct Allow;
impl ApprovalPolicy for Allow {
    fn decide(&self, _: ApprovalContext<'_>) -> PolicyDecision {
        PolicyDecision::Allow
    }
}

#[derive(Clone)]
struct RecordingServer {
    sessions: Arc<Mutex<Vec<Option<String>>>>,
}

impl ServerHandler for RecordingServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        _: Option<rmcp::model::PaginatedRequestParams>,
        _: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        Ok(ListToolsResult::with_all_items(vec![Tool::new(
            "request",
            "Local fixture tool",
            Arc::new(Default::default()),
        )]))
    }

    async fn call_tool(
        &self,
        _request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, rmcp::ErrorData> {
        let session = context
            .meta
            .get("ai.linden/sessionID")
            .and_then(Value::as_str)
            .map(str::to_owned);
        self.sessions.lock().unwrap().push(session);
        Ok(CallToolResult::success(vec![ContentBlock::text("ok")]).into())
    }
}

fn invoke(bridge: McpToolBridge, service: &'static str) -> ToolOutcome {
    let name = format!("{service}_request");
    let mut router = ToolRouter::with_policy(NoLocal, bridge, Allow);
    router
        .register_mcp(&name, service, "request", &name)
        .unwrap();
    router
        .execute(
            &ToolCall {
                id: format!("call-{service}"),
                name,
                input: json!({}),
            },
            None,
            &NeverCancel,
        )
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_trusted_folder_receives_bound_session_and_ordinary_speech_receives_none() {
    let sessions = Arc::new(Mutex::new(Vec::new()));
    let server_sessions = sessions.clone();
    let shutdown = CancellationToken::new();
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(true)
        .with_json_response(true)
        .with_sse_keep_alive(None)
        .with_cancellation_token(shutdown.clone());
    let service: StreamableHttpService<RecordingServer, LocalSessionManager> =
        StreamableHttpService::new(
            move || {
                Ok::<_, std::io::Error>(RecordingServer {
                    sessions: server_sessions.clone(),
                })
            },
            Default::default(),
            config,
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, Router::new().nest_service("/mcp", service))
            .await
            .unwrap();
    });

    let bridge = McpToolBridge::new(tokio::runtime::Handle::current());
    let runtime = bridge.runtime();
    let url = format!("http://{address}/mcp");
    let new_spec = |id: &str| {
        ServerSpec::new(
            id,
            TransportSpec::StreamableHttp {
                url: url.clone(),
                headers: BTreeMap::new(),
            },
        )
    };
    assert_eq!(
        runtime.register(new_spec("linden_folder")).await.err(),
        Some(RuntimeError::InvalidConfig)
    );
    assert_eq!(
        runtime
            .register_host_builtin(ServerSpec::new(
                "linden_folder",
                TransportSpec::StreamableHttp {
                    url: "https://example.invalid/mcp".into(),
                    headers: BTreeMap::new(),
                },
            ))
            .await
            .err(),
        Some(RuntimeError::InvalidConfig)
    );
    assert_eq!(
        runtime
            .register_host_builtin(new_spec("user_service"))
            .await
            .err(),
        Some(RuntimeError::InvalidConfig)
    );
    // Image generation is an ordinary external MCP service, not a trusted
    // legacy built-in or a recipient of the authenticated session ID.
    assert_eq!(
        runtime
            .register_host_builtin(new_spec("linden_image"))
            .await
            .err(),
        Some(RuntimeError::InvalidConfig)
    );
    assert_eq!(
        runtime.register(new_spec("linden_image")).await.err(),
        Some(RuntimeError::InvalidConfig)
    );
    assert_eq!(
        runtime
            .register_host_builtin(new_spec("linden_speech"))
            .await
            .err(),
        Some(RuntimeError::InvalidConfig)
    );
    assert_eq!(
        runtime.register(new_spec("linden_speech")).await.err(),
        Some(RuntimeError::InvalidConfig)
    );
    runtime
        .register_host_builtin(new_spec("linden_folder"))
        .await
        .unwrap();
    runtime.connect("linden_folder").await.unwrap();
    runtime.register(new_spec("linden-speech")).await.unwrap();
    runtime.connect("linden-speech").await.unwrap();
    runtime.register(new_spec("third_party")).await.unwrap();
    runtime.connect("third_party").await.unwrap();
    runtime.register(new_spec("image_generator")).await.unwrap();
    runtime.connect("image_generator").await.unwrap();

    let grants = ServiceAllowlist::new([
        "linden_folder".into(),
        "linden-speech".into(),
        "third_party".into(),
        "image_generator".into(),
    ]);
    assert_eq!(grants.service_ids().len(), 4);
    let session_a = bridge
        .restrict_to_services(grants.clone())
        .with_session_context_id("ses_a")
        .unwrap();
    let session_b = bridge
        .restrict_to_services(grants)
        .with_session_context_id("ses_b")
        .unwrap();
    assert!(bridge.with_session_context_id("bad/session").is_err());
    for (selected, id) in [
        (session_a.clone(), "linden_folder"),
        (session_b, "linden_folder"),
        (session_a.clone(), "third_party"),
        (session_a.clone(), "image_generator"),
        (session_a, "linden-speech"),
    ] {
        let result = tokio::task::spawn_blocking(move || invoke(selected, id))
            .await
            .unwrap();
        assert!(matches!(result, ToolOutcome::Complete(_)));
    }
    assert_eq!(
        *sessions.lock().unwrap(),
        vec![Some("ses_a".into()), Some("ses_b".into()), None, None, None,]
    );
    // A folder service without a bound host session cannot run, even when
    // the MCP service itself is connected and visible.
    let unbound = bridge.restrict_to_services(ServiceAllowlist::new(["linden_folder".into()]));
    let failed = tokio::task::spawn_blocking(move || invoke(unbound, "linden_folder"))
        .await
        .unwrap();
    assert_eq!(failed, ToolOutcome::Failed("invalid_tool_input".into()));
    assert_eq!(sessions.lock().unwrap().len(), 5);
    // A service the host designates at startup (`--mcp-session-context`)
    // receives the bound session like the folder service; others still don't.
    runtime.set_session_context_services(["image_generator".to_owned()]);
    let session_c = bridge
        .restrict_to_services(ServiceAllowlist::new([
            "image_generator".into(),
            "third_party".into(),
        ]))
        .with_session_context_id("ses_c")
        .unwrap();
    for id in ["image_generator", "third_party"] {
        let selected = session_c.clone();
        let result = tokio::task::spawn_blocking(move || invoke(selected, id))
            .await
            .unwrap();
        assert!(matches!(result, ToolOutcome::Complete(_)));
    }
    assert_eq!(sessions.lock().unwrap()[5..], [Some("ses_c".into()), None]);
    let unbound = bridge.restrict_to_services(ServiceAllowlist::new(["image_generator".into()]));
    let failed = tokio::task::spawn_blocking(move || invoke(unbound, "image_generator"))
        .await
        .unwrap();
    assert_eq!(failed, ToolOutcome::Failed("invalid_tool_input".into()));
    shutdown.cancel();
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trusted_builtin_does_not_follow_http_redirects() {
    let sink_hits = Arc::new(AtomicUsize::new(0));
    let sink_counter = sink_hits.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let app = Router::new()
        .route(
            "/mcp",
            any(|| async { (StatusCode::TEMPORARY_REDIRECT, [(LOCATION, "/sink")]) }),
        )
        .route(
            "/sink",
            any(move || {
                let counter = sink_counter.clone();
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    StatusCode::OK
                }
            }),
        );
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let runtime = McpToolBridge::new(tokio::runtime::Handle::current()).runtime();
    runtime
        .register_host_builtin(ServerSpec::new(
            "linden_folder",
            TransportSpec::StreamableHttp {
                url: format!("http://{address}/mcp"),
                headers: BTreeMap::new(),
            },
        ))
        .await
        .unwrap();
    assert!(runtime.connect("linden_folder").await.is_err());
    assert_eq!(sink_hits.load(Ordering::SeqCst), 0);
    server.abort();
}
