use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use linden_mcp_runtime::{McpRuntime, RuntimeError, ServerSpec, TransportSpec};
use linden_tool_api::{NeverCancel, ResolvedRequest, ToolCall, ToolExecutor, ToolOutcome};
use linden_tool_router::{
    AskEveryTime, BackendFailure, LocalBackend, McpToolRegistration, ToolRouter,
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
use tokio_util::sync::CancellationToken;

use linden_mcp_tool_bridge::{McpToolBridge, ServiceAllowlist};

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
struct EchoServer {
    calls: Arc<AtomicUsize>,
    list_calls: Arc<AtomicUsize>,
}
impl ServerHandler for EchoServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }
    async fn list_tools(
        &self,
        _request: Option<rmcp::model::PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        self.list_calls.fetch_add(1, Ordering::SeqCst);
        Ok(ListToolsResult::with_all_items(vec![Tool::new(
            "echo",
            "Echo input",
            Arc::new(Default::default()),
        )]))
    }
    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, rmcp::ErrorData> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let input = request
            .arguments
            .as_ref()
            .and_then(|args| args.get("text"))
            .and_then(Value::as_str)
            .unwrap_or("");
        Ok(CallToolResult::success(vec![ContentBlock::text(input)]).into())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn router_approval_reaches_real_mcp_once_and_direct_call_remains_denied() {
    let calls = Arc::new(AtomicUsize::new(0));
    let server_calls = calls.clone();
    let list_calls = Arc::new(AtomicUsize::new(0));
    let server_list_calls = list_calls.clone();
    let shutdown = CancellationToken::new();
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(true)
        .with_json_response(true)
        .with_sse_keep_alive(None)
        .with_cancellation_token(shutdown.clone());
    let service: StreamableHttpService<EchoServer, LocalSessionManager> =
        StreamableHttpService::new(
            move || {
                Ok::<_, std::io::Error>(EchoServer {
                    calls: server_calls.clone(),
                    list_calls: server_list_calls.clone(),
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

    let bridge = McpToolBridge::new(tokio::runtime::Handle::current());
    let runtime: Arc<McpRuntime> = bridge.runtime();
    let mut spec = ServerSpec::new(
        "test-server",
        TransportSpec::StreamableHttp {
            url: format!("http://{address}/mcp"),
            headers: BTreeMap::new(),
        },
    );
    spec.connect_timeout = Duration::from_secs(5);
    spec.call_timeout = Duration::from_secs(5);
    runtime.register(spec).await.unwrap();
    runtime.connect("test-server").await.unwrap();
    assert_eq!(list_calls.load(Ordering::SeqCst), 1);
    let catalog = bridge.tools_for_model_step().await;
    assert!(catalog.failures.is_empty());
    assert_eq!(catalog.services.len(), 1);
    assert_eq!(catalog.services[0].server_id, "test-server");
    assert_eq!(catalog.services[0].tools[0].name, "echo");
    let tool = ToolCall {
        id: "call-1".into(),
        name: "mcp_echo".into(),
        input: json!({"text":"pong"}),
    };
    let bridge_for_rebind = bridge.clone();
    let mut router: ToolRouter<NoLocal, McpToolBridge, AskEveryTime> =
        ToolRouter::new(NoLocal, bridge);
    router
        .register_mcp("mcp_echo", "test-server", "echo", "mcp.echo")
        .unwrap();
    assert!(matches!(
        router.execute(&tool, None, &NeverCancel),
        Ok(ToolOutcome::Pause { .. })
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let approved = ResolvedRequest {
        kind: linden_tool_api::RequestKind::Permission,
        response: json!({"decision":"once"}),
        request_payload: Value::Null,
    };
    let result =
        tokio::task::spawn_blocking(move || router.execute(&tool, Some(&approved), &NeverCancel))
            .await
            .unwrap()
            .unwrap();
    let ToolOutcome::Complete(value) = result else {
        panic!("approved call did not complete")
    };
    assert_eq!(value["content"][0]["text"], "pong");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        runtime
            .call_tool("test-server", "echo", Default::default())
            .await
            .err(),
        Some(RuntimeError::ApprovalDenied)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // Keep the old router snapshot while the same service ID and tool name
    // are replaced. The router still sees its original identity, so the
    // bridge/runtime must reject the old approval at the actual invocation.
    let mut stale_router: ToolRouter<NoLocal, McpToolBridge, AskEveryTime> =
        ToolRouter::new(NoLocal, bridge_for_rebind);
    stale_router
        .replace_mcp_tools(
            "test-server",
            [McpToolRegistration {
                model_name: "mcp_echo".into(),
                tool_name: "echo".into(),
                action: "mcp.echo".into(),
                approval_identity: catalog.services[0].approval_identity.clone(),
            }],
        )
        .unwrap();
    let stale_call = ToolCall {
        id: "stale-call".into(),
        name: "mcp_echo".into(),
        input: json!({"text":"must not run"}),
    };
    let ToolOutcome::Pause { kind, payload } = stale_router
        .execute(&stale_call, None, &NeverCancel)
        .unwrap()
    else {
        panic!("approval prompt expected");
    };
    runtime.unregister("test-server").await.unwrap();
    let mut replacement = ServerSpec::new(
        "test-server",
        TransportSpec::StreamableHttp {
            url: format!("http://{address}/mcp"),
            headers: BTreeMap::new(),
        },
    );
    replacement.connect_timeout = Duration::from_secs(5);
    replacement.call_timeout = Duration::from_secs(5);
    runtime.register(replacement).await.unwrap();
    runtime.connect("test-server").await.unwrap();
    let approved_stale = ResolvedRequest {
        kind,
        response: json!({"decision":"once"}),
        request_payload: payload,
    };
    let stale_result = tokio::task::spawn_blocking(move || {
        stale_router.execute(&stale_call, Some(&approved_stale), &NeverCancel)
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        stale_result,
        ToolOutcome::Failed("tool_access_denied".into())
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    runtime.unregister("test-server").await.unwrap();
    shutdown.cancel();
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_allowlist_filters_catalog_and_rechecks_after_approval() {
    let calls = Arc::new(AtomicUsize::new(0));
    let server_calls = calls.clone();
    let list_calls = Arc::new(AtomicUsize::new(0));
    let server_list_calls = list_calls.clone();
    let shutdown = CancellationToken::new();
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(true)
        .with_json_response(true)
        .with_sse_keep_alive(None)
        .with_cancellation_token(shutdown.clone());
    let service: StreamableHttpService<EchoServer, LocalSessionManager> =
        StreamableHttpService::new(
            move || {
                Ok::<_, std::io::Error>(EchoServer {
                    calls: server_calls.clone(),
                    list_calls: server_list_calls.clone(),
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

    // A zero TTL forces a real tools/list on each eligible model step.
    let bridge = McpToolBridge::with_tool_recheck_interval(
        tokio::runtime::Handle::current(),
        Duration::ZERO,
    );
    let runtime = bridge.runtime();
    for id in ["allowed", "blocked", "unready"] {
        let mut spec = ServerSpec::new(
            id,
            TransportSpec::StreamableHttp {
                url: format!("http://{address}/mcp"),
                headers: BTreeMap::new(),
            },
        );
        spec.connect_timeout = Duration::from_secs(5);
        spec.call_timeout = Duration::from_secs(5);
        runtime.register(spec).await.unwrap();
        if id != "unready" {
            runtime.connect(id).await.unwrap();
        }
    }

    assert_eq!(list_calls.load(Ordering::SeqCst), 2);
    let all = bridge.tools_for_model_step().await;
    assert_eq!(all.services.len(), 2);
    assert!(all.failures.iter().any(|item| item.server_id == "unready"));
    assert_eq!(list_calls.load(Ordering::SeqCst), 4);

    let allowed = ServiceAllowlist::new(["allowed".to_owned()]);
    let scoped = bridge.restrict_to_services(allowed.clone());
    let visible = scoped.tools_for_model_step().await;
    // The blocked service is not queried and the unready service is not even
    // inspected, rather than discovering all services and hiding results.
    assert_eq!(list_calls.load(Ordering::SeqCst), 5);
    assert!(visible.failures.is_empty());
    assert_eq!(visible.services.len(), 1);
    assert_eq!(visible.services[0].server_id, "allowed");
    assert_eq!(visible.services[0].tools[0].name, "echo");

    // A derived bridge cannot broaden the session restriction.
    let nested = scoped.restrict_to_services(ServiceAllowlist::new(["blocked".to_owned()]));
    let nested_catalog = nested.tools_for_model_step().await;
    assert!(nested_catalog.services.is_empty());
    assert!(nested_catalog.failures.is_empty());
    assert_eq!(list_calls.load(Ordering::SeqCst), 5);

    let approved = ResolvedRequest {
        kind: linden_tool_api::RequestKind::Permission,
        response: json!({"decision":"once"}),
        request_payload: Value::Null,
    };
    let blocked_call = ToolCall {
        id: "blocked-call".into(),
        name: "blocked_echo".into(),
        input: json!({"text":"must not run"}),
    };
    // A stale or mistakenly registered route cannot bypass the bridge filter,
    // even after the user grants the router's ordinary tool approval.
    let mut blocked_router: ToolRouter<NoLocal, McpToolBridge, AskEveryTime> =
        ToolRouter::new(NoLocal, scoped.clone());
    blocked_router
        .register_mcp("blocked_echo", "blocked", "echo", "blocked.echo")
        .unwrap();
    assert!(matches!(
        blocked_router.execute(&blocked_call, None, &NeverCancel),
        Ok(ToolOutcome::Pause { .. })
    ));
    let blocked_result = tokio::task::spawn_blocking(move || {
        blocked_router.execute(&blocked_call, Some(&approved), &NeverCancel)
    })
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(
        blocked_result,
        ToolOutcome::Failed(ref reason) if reason == "tool_access_denied"
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    let allowed_call = ToolCall {
        id: "allowed-call".into(),
        name: "allowed_echo".into(),
        input: json!({"text":"pong"}),
    };
    let mut allowed_router: ToolRouter<NoLocal, McpToolBridge, AskEveryTime> =
        ToolRouter::new(NoLocal, scoped.clone());
    allowed_router
        .register_mcp("allowed_echo", "allowed", "echo", "allowed.echo")
        .unwrap();
    assert!(matches!(
        allowed_router.execute(&allowed_call, None, &NeverCancel),
        Ok(ToolOutcome::Pause { .. })
    ));
    // Revocation after the prompt but before its reply must deny the call.
    allowed.replace([]);
    let approved = ResolvedRequest {
        kind: linden_tool_api::RequestKind::Permission,
        response: json!({"decision":"once"}),
        request_payload: Value::Null,
    };
    let revoked_result = tokio::task::spawn_blocking(move || {
        allowed_router.execute(&allowed_call, Some(&approved), &NeverCancel)
    })
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(
        revoked_result,
        ToolOutcome::Failed(ref reason) if reason == "tool_access_denied"
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(scoped.tools_for_model_step().await.services.is_empty());
    assert_eq!(list_calls.load(Ordering::SeqCst), 5);

    allowed.replace(["allowed".to_owned()]);
    let restored_catalog = scoped.tools_for_model_step().await;
    assert_eq!(restored_catalog.services.len(), 1);
    assert_eq!(restored_catalog.services[0].server_id, "allowed");
    assert_eq!(list_calls.load(Ordering::SeqCst), 6);

    // The private-store live gate is rechecked after a permission prompt has
    // been displayed. A stale once-approval cannot call the formerly ready
    // service even if the in-memory service IDs were never refreshed.
    let revision_current = Arc::new(AtomicBool::new(true));
    let gate_state = revision_current.clone();
    let gated = bridge.restrict_to_services(
        ServiceAllowlist::new(["allowed".to_owned()])
            .with_live_gate(move || gate_state.load(Ordering::SeqCst)),
    );
    let gated_call = ToolCall {
        id: "stale-private-approval".into(),
        name: "allowed_echo".into(),
        input: json!({"text":"must not run"}),
    };
    let mut gated_router: ToolRouter<NoLocal, McpToolBridge, AskEveryTime> =
        ToolRouter::new(NoLocal, gated.clone());
    gated_router
        .register_mcp("allowed_echo", "allowed", "echo", "allowed.echo")
        .unwrap();
    assert!(matches!(
        gated_router.execute(&gated_call, None, &NeverCancel),
        Ok(ToolOutcome::Pause { .. })
    ));
    revision_current.store(false, Ordering::SeqCst);
    let approved = ResolvedRequest {
        kind: linden_tool_api::RequestKind::Permission,
        response: json!({"decision":"once"}),
        request_payload: Value::Null,
    };
    let gated_result = tokio::task::spawn_blocking(move || {
        gated_router.execute(&gated_call, Some(&approved), &NeverCancel)
    })
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(
        gated_result,
        ToolOutcome::Failed(ref reason) if reason == "tool_access_denied"
    ));
    assert!(gated.tools_for_model_step().await.services.is_empty());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(list_calls.load(Ordering::SeqCst), 6);

    let tool = ToolCall {
        id: "restored-call".into(),
        name: "allowed_echo".into(),
        input: json!({"text":"pong"}),
    };
    let mut router: ToolRouter<NoLocal, McpToolBridge, AskEveryTime> =
        ToolRouter::new(NoLocal, scoped.clone());
    router
        .register_mcp("allowed_echo", "allowed", "echo", "allowed.echo")
        .unwrap();
    let approved = ResolvedRequest {
        kind: linden_tool_api::RequestKind::Permission,
        response: json!({"decision":"once"}),
        request_payload: Value::Null,
    };
    let (mut router, result) = tokio::task::spawn_blocking(move || {
        let result = router.execute(&tool, Some(&approved), &NeverCancel);
        (router, result)
    })
    .await
    .unwrap();
    let ToolOutcome::Complete(value) = result.unwrap() else {
        panic!("restored service was not callable")
    };
    assert_eq!(value["content"][0]["text"], "pong");
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // No-folder chat has no additional MCP grants by default. A trusted host
    // grant must intersect the ordinary session grant and stay live after the
    // model has seen a tool or a permission request has been displayed.
    let chat_extra = ServiceAllowlist::default();
    let chat =
        scoped.restrict_to_services_or_fixed(chat_extra.clone(), ["linden_folder".to_owned()]);
    assert!(chat.tools_for_model_step().await.services.is_empty());
    chat_extra.replace(["allowed".to_owned()]);
    let chat_catalog = chat.tools_for_model_step().await;
    assert_eq!(chat_catalog.services.len(), 1);
    assert_eq!(chat_catalog.services[0].server_id, "allowed");
    let chat_cannot_widen =
        scoped.restrict_to_services_or_fixed(ServiceAllowlist::default(), ["blocked".to_owned()]);
    assert!(chat_cannot_widen
        .tools_for_model_step()
        .await
        .services
        .is_empty());
    let mut chat_router: ToolRouter<NoLocal, McpToolBridge, AskEveryTime> =
        ToolRouter::new(NoLocal, chat);
    chat_router
        .register_mcp("allowed_echo", "allowed", "echo", "allowed.echo")
        .unwrap();
    let chat_call = ToolCall {
        id: "chat-revoked-call".into(),
        name: "allowed_echo".into(),
        input: json!({"text":"must not run"}),
    };
    assert!(matches!(
        chat_router.execute(&chat_call, None, &NeverCancel),
        Ok(ToolOutcome::Pause { .. })
    ));
    chat_extra.replace([]);
    let approved = ResolvedRequest {
        kind: linden_tool_api::RequestKind::Permission,
        response: json!({"decision":"once"}),
        request_payload: Value::Null,
    };
    let rejected = tokio::task::spawn_blocking(move || {
        chat_router.execute(&chat_call, Some(&approved), &NeverCancel)
    })
    .await
    .unwrap()
    .unwrap();
    assert!(matches!(
        rejected,
        ToolOutcome::Failed(ref reason) if reason == "tool_access_denied"
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // Removing a service after catalog generation must not call its old tool.
    runtime.unregister("allowed").await.unwrap();
    let tool = ToolCall {
        id: "removed-call".into(),
        name: "allowed_echo".into(),
        input: json!({"text":"must not run"}),
    };
    let approved = ResolvedRequest {
        kind: linden_tool_api::RequestKind::Permission,
        response: json!({"decision":"once"}),
        request_payload: Value::Null,
    };
    let removed_result =
        tokio::task::spawn_blocking(move || router.execute(&tool, Some(&approved), &NeverCancel))
            .await
            .unwrap()
            .unwrap();
    assert!(!matches!(removed_result, ToolOutcome::Complete(_)));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    runtime.unregister("blocked").await.unwrap();
    runtime.unregister("unready").await.unwrap();
    shutdown.cancel();
    server.abort();
}

#[derive(Clone)]
struct ParkedServer {
    started: Arc<tokio::sync::Semaphore>,
    release: Arc<tokio::sync::Semaphore>,
}

impl ServerHandler for ParkedServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        _request: Option<rmcp::model::PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        Ok(ListToolsResult::with_all_items(vec![Tool::new(
            "echo",
            "Parked local fixture",
            Arc::new(Default::default()),
        )]))
    }

    async fn call_tool(
        &self,
        _request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, rmcp::ErrorData> {
        self.started.add_permits(1);
        self.release.acquire().await.unwrap().forget();
        Ok(CallToolResult::success(vec![ContentBlock::text("old-result")]).into())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn revoked_grant_drains_bridge_call_while_remote_handler_remains_parked() {
    run_parked_grant_case(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sealed_grant_rejects_remote_result_before_cancel_token_delivery() {
    run_parked_grant_case(true).await;
}

async fn run_parked_grant_case(seal_before_release: bool) {
    let started = Arc::new(tokio::sync::Semaphore::new(0));
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let fixture = ParkedServer {
        started: started.clone(),
        release: release.clone(),
    };
    let shutdown = CancellationToken::new();
    let service: StreamableHttpService<ParkedServer, LocalSessionManager> =
        StreamableHttpService::new(
            move || Ok::<_, std::io::Error>(fixture.clone()),
            Default::default(),
            StreamableHttpServerConfig::default()
                .with_legacy_session_mode(true)
                .with_json_response(true)
                .with_sse_keep_alive(None)
                .with_cancellation_token(shutdown.clone()),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, axum::Router::new().nest_service("/mcp", service))
            .await
            .unwrap();
    });
    let bridge = McpToolBridge::new(tokio::runtime::Handle::current());
    let runtime = bridge.runtime();
    let mut spec = ServerSpec::new(
        "alpha",
        TransportSpec::StreamableHttp {
            url: format!("http://{address}/mcp"),
            headers: BTreeMap::new(),
        },
    );
    spec.call_timeout = Duration::from_secs(5);
    runtime.register(spec).await.unwrap();
    runtime.connect("alpha").await.unwrap();
    let grant = ServiceAllowlist::new(["alpha".to_owned()]);
    let restricted = bridge.restrict_to_services(grant.clone());
    let mut router: ToolRouter<NoLocal, McpToolBridge, AskEveryTime> =
        ToolRouter::new(NoLocal, restricted);
    router
        .register_mcp("alpha_echo", "alpha", "echo", "alpha.echo")
        .unwrap();
    let tool = ToolCall {
        id: "old-call".into(),
        name: "alpha_echo".into(),
        input: json!({}),
    };
    let approved = ResolvedRequest {
        kind: linden_tool_api::RequestKind::Permission,
        response: json!({"decision":"once"}),
        request_payload: Value::Null,
    };
    let invocation =
        tokio::task::spawn_blocking(move || router.execute(&tool, Some(&approved), &NeverCancel));
    tokio::time::timeout(Duration::from_secs(2), started.acquire())
        .await
        .expect("local MCP call started")
        .unwrap()
        .forget();
    let result = if seal_before_release {
        // Simulate the narrow interval after the grant is sealed but before
        // the revoker reaches this call's cancellation token.
        grant.replace([]);
        release.add_permits(1);
        tokio::time::timeout(Duration::from_secs(3), invocation)
            .await
            .expect("sealed call returned")
            .unwrap()
            .unwrap()
    } else {
        let revoke = tokio::task::spawn_blocking(move || {
            grant.revoke_all_and_drain(["alpha".to_owned()], Duration::from_secs(2))
        });
        assert!(tokio::time::timeout(Duration::from_secs(3), revoke)
            .await
            .expect("revocation retired the local bridge call")
            .unwrap());
        let result = invocation.await.unwrap().unwrap();
        release.add_permits(1);
        result
    };
    assert!(!matches!(result, ToolOutcome::Complete(_)));
    runtime.unregister("alpha").await.unwrap();
    server.abort();
}
