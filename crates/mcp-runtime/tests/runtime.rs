use std::{
    collections::{BTreeMap, HashSet},
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use linden_mcp_runtime::{
    ConnectionState, McpRuntime, PolicyFuture, RuntimeError, ServerSpec, ToolAuthorizer,
    ToolCallRequest, TransportSpec,
};
use rmcp::{
    model::{
        CallToolRequestParams, CallToolResponse, CallToolResult, ListToolsResult,
        ServerCapabilities, ServerConfig, Tool,
    },
    service::{RequestContext, RoleServer},
    transport::streamable_http_server::{
        session::local::LocalSessionManager, StreamableHttpServerConfig, StreamableHttpService,
    },
    ServerHandler,
};
use tokio_util::sync::CancellationToken;

struct Approve;
impl ToolAuthorizer for Approve {
    fn authorize<'a>(&'a self, _request: ToolCallRequest<'a>) -> PolicyFuture<'a, bool> {
        Box::pin(async { true })
    }
}

#[cfg(feature = "desktop-stdio")]
fn stdio_spec() -> ServerSpec {
    let script = format!(
        "{}/tests/fixtures/mock_stdio.py",
        env!("CARGO_MANIFEST_DIR")
    );
    let mut spec = ServerSpec::new(
        "sample",
        TransportSpec::Stdio {
            program: "python3".to_owned(),
            args: vec!["-u".to_owned(), script],
            cwd: None,
            environment: BTreeMap::new(),
        },
    );
    spec.connect_timeout = Duration::from_secs(5);
    spec.call_timeout = Duration::from_secs(5);
    spec
}

#[cfg(feature = "desktop-stdio")]
#[tokio::test]
async fn stdio_discovers_pages_calls_and_refreshes_after_notification() {
    let runtime = McpRuntime::with_authorizer(Arc::new(Approve), None);
    runtime.register(stdio_spec()).await.unwrap();
    runtime.connect("sample").await.unwrap();
    let status = runtime.status("sample").await.unwrap();
    assert_eq!(status.state, ConnectionState::Ready);
    assert_eq!(status.tool_count, 2);
    let tools = runtime.tools("sample").await.unwrap();
    assert_eq!(
        tools
            .tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<Vec<_>>(),
        vec!["alpha", "beta"]
    );
    let result = runtime
        .call_tool("sample", "beta", Default::default())
        .await
        .unwrap();
    assert!(matches!(result, CallToolResponse::Complete(_)));
    tokio::time::timeout(Duration::from_secs(3), async {
        while !runtime.status("sample").await.unwrap().tools_stale {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let catalog = runtime.tools_for_model_step().await;
    assert!(catalog.failures.is_empty());
    assert_eq!(catalog.services.len(), 1);
    assert_eq!(catalog.services[0].server_id, "sample");
    assert_eq!(catalog.services[0].tools.len(), 1);
    assert_eq!(catalog.services[0].tools[0].name, "alpha");
    assert!(!runtime.status("sample").await.unwrap().tools_stale);
    let refreshed = runtime.refresh("sample").await.unwrap();
    assert!(!refreshed.stale);
    assert_eq!(refreshed.tools.len(), 1);
    assert_eq!(refreshed.tools[0].name, "alpha");
    assert_eq!(
        runtime
            .call_tool("sample", "beta", Default::default())
            .await
            .err(),
        Some(RuntimeError::ToolNotFound)
    );
    runtime.set_enabled("sample", false).await.unwrap();
    assert_eq!(
        runtime.status("sample").await.unwrap().state,
        ConnectionState::Disabled
    );
    assert_eq!(
        runtime.connect("sample").await.err(),
        Some(RuntimeError::Disabled)
    );
    runtime.set_enabled("sample", true).await.unwrap();
    assert_eq!(
        runtime.status("sample").await.unwrap().state,
        ConnectionState::Ready
    );
    runtime.unregister("sample").await.unwrap();
    assert_eq!(
        runtime.status("sample").await.err(),
        Some(RuntimeError::NotFound)
    );
}

#[cfg(feature = "desktop-stdio")]
#[tokio::test]
async fn model_step_retries_when_tool_change_notification_races_with_list_response() {
    let script = format!(
        "{}/tests/fixtures/racing_stdio.py",
        env!("CARGO_MANIFEST_DIR")
    );
    let mut spec = ServerSpec::new(
        "racing",
        TransportSpec::Stdio {
            program: "python3".to_owned(),
            args: vec!["-u".to_owned(), script],
            cwd: None,
            environment: BTreeMap::new(),
        },
    );
    spec.connect_timeout = Duration::from_secs(5);
    let runtime = McpRuntime::new().with_tool_recheck_interval(Duration::from_millis(50));
    runtime.register(spec).await.unwrap();
    runtime.connect("racing").await.unwrap();
    assert_eq!(
        runtime.tools("racing").await.unwrap().tools[0].name,
        "alpha"
    );

    tokio::time::sleep(Duration::from_millis(65)).await;
    let catalog = runtime.tools_for_model_step().await;
    assert!(catalog.failures.is_empty());
    assert_eq!(catalog.services.len(), 1);
    assert_eq!(catalog.services[0].server_id, "racing");
    assert_eq!(catalog.services[0].tools[0].name, "beta");
    assert!(!runtime.status("racing").await.unwrap().tools_stale);
    runtime.unregister("racing").await.unwrap();
}

#[derive(Clone)]
struct HttpMock {
    calls: Arc<AtomicUsize>,
}

impl ServerHandler for HttpMock {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_instructions("Use echo to repeat the supplied text.")
    }

    async fn list_tools(
        &self,
        _request: Option<rmcp::model::PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        Ok(ListToolsResult::with_all_items(vec![Tool::new(
            "echo",
            "Echo input",
            Arc::new(Default::default()),
        )]))
    }

    async fn call_tool(
        &self,
        _request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, rmcp::ErrorData> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(CallToolResult::default().into())
    }
}

#[derive(Clone)]
struct LegacyHttpMock {
    calls: Arc<AtomicUsize>,
}

impl ServerHandler for LegacyHttpMock {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn discover(
        &self,
        _context: RequestContext<RoleServer>,
    ) -> Result<rmcp::model::DiscoverResult, rmcp::ErrorData> {
        Err(rmcp::ErrorData::new(
            rmcp::model::ErrorCode::METHOD_NOT_FOUND,
            "Legacy server has no discover method",
            None,
        ))
    }

    async fn list_tools(
        &self,
        _request: Option<rmcp::model::PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        Ok(ListToolsResult::with_all_items(vec![Tool::new(
            "echo",
            "Echo input",
            Arc::new(Default::default()),
        )]))
    }

    async fn call_tool(
        &self,
        _request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, rmcp::ErrorData> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(CallToolResult::default().into())
    }
}

#[derive(Clone)]
struct DelayedCatalogMock {
    list_calls: Arc<AtomicUsize>,
    slow_after: usize,
    delay: Duration,
}

impl ServerHandler for DelayedCatalogMock {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        _request: Option<rmcp::model::PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        let call = self.list_calls.fetch_add(1, Ordering::SeqCst);
        if call >= self.slow_after {
            tokio::time::sleep(self.delay).await;
        }
        Ok(ListToolsResult::with_all_items(vec![Tool::new(
            "catalog_tool",
            "Fixture tool",
            Arc::new(Default::default()),
        )]))
    }
}

async fn delayed_catalog_server(
    slow_after: usize,
    delay: Duration,
) -> (
    String,
    CancellationToken,
    tokio::task::JoinHandle<()>,
    Arc<AtomicUsize>,
) {
    let list_calls = Arc::new(AtomicUsize::new(0));
    let mock = DelayedCatalogMock {
        list_calls: list_calls.clone(),
        slow_after,
        delay,
    };
    let shutdown = CancellationToken::new();
    let service_shutdown = shutdown.clone();
    let service: StreamableHttpService<DelayedCatalogMock, LocalSessionManager> =
        StreamableHttpService::new(
            move || Ok::<_, std::io::Error>(mock.clone()),
            Default::default(),
            StreamableHttpServerConfig::default()
                .with_legacy_session_mode(true)
                .with_json_response(true)
                .with_sse_keep_alive(None)
                .with_cancellation_token(service_shutdown),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, axum::Router::new().nest_service("/mcp", service))
            .await
            .unwrap();
    });
    (url, shutdown, server, list_calls)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_catalog_timeout_allows_initial_list_beyond_startup_deadline() {
    let (url, shutdown, server, list_calls) =
        delayed_catalog_server(0, Duration::from_millis(1_300)).await;
    let runtime = McpRuntime::new();
    let mut spec = ServerSpec::new(
        "slow_catalog",
        TransportSpec::StreamableHttp {
            url,
            headers: BTreeMap::new(),
        },
    );
    spec.connect_timeout = Duration::from_millis(600);
    spec.catalog_timeout = Some(Duration::from_secs(3));
    runtime.register(spec).await.unwrap();
    runtime.connect("slow_catalog").await.unwrap();
    assert_eq!(list_calls.load(Ordering::SeqCst), 1);
    assert_eq!(runtime.tools("slow_catalog").await.unwrap().tools.len(), 1);
    runtime.unregister("slow_catalog").await.unwrap();
    shutdown.cancel();
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_catalog_timeout_bounds_initial_list_even_with_long_startup() {
    let (url, shutdown, server, list_calls) =
        delayed_catalog_server(0, Duration::from_millis(600)).await;
    let runtime = McpRuntime::new();
    let mut spec = ServerSpec::new(
        "slow_catalog",
        TransportSpec::StreamableHttp {
            url,
            headers: BTreeMap::new(),
        },
    );
    spec.connect_timeout = Duration::from_secs(3);
    spec.catalog_timeout = Some(Duration::from_millis(100));
    runtime.register(spec).await.unwrap();
    assert_eq!(
        runtime.connect("slow_catalog").await,
        Err(RuntimeError::Timeout)
    );
    assert_eq!(list_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        runtime.status("slow_catalog").await.unwrap().state,
        ConnectionState::Failed
    );
    runtime.unregister("slow_catalog").await.unwrap();
    shutdown.cancel();
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_catalog_timeout_bounds_later_refresh_and_clears_stale_tools() {
    let (url, shutdown, server, list_calls) =
        delayed_catalog_server(1, Duration::from_millis(600)).await;
    let runtime = McpRuntime::new();
    let mut spec = ServerSpec::new(
        "slow_refresh",
        TransportSpec::StreamableHttp {
            url,
            headers: BTreeMap::new(),
        },
    );
    spec.connect_timeout = Duration::from_secs(3);
    spec.catalog_timeout = Some(Duration::from_millis(100));
    runtime.register(spec).await.unwrap();
    runtime.connect("slow_refresh").await.unwrap();
    assert_eq!(runtime.tools("slow_refresh").await.unwrap().tools.len(), 1);
    assert_eq!(
        runtime.refresh("slow_refresh").await.err(),
        Some(RuntimeError::Timeout)
    );
    assert_eq!(list_calls.load(Ordering::SeqCst), 2);
    let status = runtime.status("slow_refresh").await.unwrap();
    assert_eq!(status.state, ConnectionState::DiscoveryFailed);
    assert_eq!(status.tool_count, 0);
    runtime.unregister("slow_refresh").await.unwrap();
    shutdown.cancel();
    server.abort();
}

#[tokio::test]
async fn streamable_http_requires_policy_and_uses_local_protocol_server() {
    let calls = Arc::new(AtomicUsize::new(0));
    let factory_calls = calls.clone();
    let shutdown = CancellationToken::new();
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(true)
        .with_json_response(true)
        .with_sse_keep_alive(None)
        .with_cancellation_token(shutdown.clone());
    let service: StreamableHttpService<HttpMock, LocalSessionManager> = StreamableHttpService::new(
        move || {
            Ok::<_, std::io::Error>(HttpMock {
                calls: factory_calls.clone(),
            })
        },
        Default::default(),
        config,
    );
    let router = axum::Router::new().nest_service("/mcp", service);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let stop = shutdown.clone();
    tokio::spawn(async move {
        let _ = axum::serve(listener, router)
            .with_graceful_shutdown(async move { stop.cancelled_owned().await })
            .await;
    });
    let mut spec = ServerSpec::new(
        "remote",
        TransportSpec::StreamableHttp {
            url: format!("http://{address}/mcp"),
            headers: BTreeMap::new(),
        },
    );
    spec.connect_timeout = Duration::from_secs(5);
    spec.call_timeout = Duration::from_secs(5);
    let runtime = McpRuntime::new();
    runtime.register(spec).await.unwrap();
    runtime.connect("remote").await.unwrap();
    let discovered = runtime.tools("remote").await.unwrap();
    assert_eq!(discovered.tools[0].name, "echo");
    assert_eq!(
        discovered.instructions.as_deref(),
        Some("Use echo to repeat the supplied text.")
    );
    let catalog = runtime.tools_for_model_step().await;
    assert_eq!(catalog.services.len(), 1);
    assert_eq!(
        catalog.services[0].instructions.as_deref(),
        Some("Use echo to repeat the supplied text.")
    );
    assert_eq!(
        runtime
            .call_tool("remote", "echo", Default::default())
            .await
            .err(),
        Some(RuntimeError::ApprovalDenied)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    runtime.set_enabled("remote", false).await.unwrap();
    assert!(runtime.tools_for_model_step().await.services.is_empty());
    runtime.set_enabled("remote", true).await.unwrap();
    assert_eq!(
        runtime.tools_for_model_step().await.services[0]
            .instructions
            .as_deref(),
        Some("Use echo to repeat the supplied text.")
    );
    runtime.unregister("remote").await.unwrap();
    shutdown.cancel();
}

#[derive(Clone)]
struct DisconnectHttpMock {
    business_error: Arc<AtomicBool>,
    calls: Arc<AtomicUsize>,
    slow_started: Arc<AtomicBool>,
    slow_release: CancellationToken,
}

impl ServerHandler for DisconnectHttpMock {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        _request: Option<rmcp::model::PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        Ok(ListToolsResult::with_all_items(vec![
            Tool::new("echo", "Echo input", Arc::new(Default::default())),
            Tool::new("slow", "Wait for release", Arc::new(Default::default())),
        ]))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, rmcp::ErrorData> {
        if request.name == "slow" {
            self.slow_started.store(true, Ordering::SeqCst);
            self.slow_release.cancelled().await;
        }
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.business_error.load(Ordering::SeqCst) {
            Err(rmcp::ErrorData::internal_error("fixture tool error", None))
        } else {
            Ok(CallToolResult::default().into())
        }
    }
}

async fn disconnect_http_server() -> (
    String,
    Arc<AtomicBool>,
    Arc<AtomicBool>,
    Arc<AtomicUsize>,
    Arc<AtomicBool>,
    CancellationToken,
    tokio::task::JoinHandle<()>,
) {
    use axum::{
        extract::State,
        http::StatusCode,
        middleware::{from_fn_with_state, Next},
        response::IntoResponse,
    };

    let transport_down = Arc::new(AtomicBool::new(false));
    let business_error = Arc::new(AtomicBool::new(false));
    let calls = Arc::new(AtomicUsize::new(0));
    let slow_started = Arc::new(AtomicBool::new(false));
    let slow_release = CancellationToken::new();
    let fixture = DisconnectHttpMock {
        business_error: business_error.clone(),
        calls: calls.clone(),
        slow_started: slow_started.clone(),
        slow_release: slow_release.clone(),
    };
    let service: StreamableHttpService<DisconnectHttpMock, LocalSessionManager> =
        StreamableHttpService::new(
            move || Ok::<_, std::io::Error>(fixture.clone()),
            Default::default(),
            StreamableHttpServerConfig::default()
                .with_legacy_session_mode(true)
                .with_json_response(true)
                .with_sse_keep_alive(None),
        );
    let router = axum::Router::new()
        .nest_service("/mcp", service)
        .route_layer(from_fn_with_state(
            transport_down.clone(),
            |State(transport_down): State<Arc<AtomicBool>>,
             request: axum::extract::Request,
             next: Next| async move {
                if transport_down.load(Ordering::SeqCst) {
                    StatusCode::SERVICE_UNAVAILABLE.into_response()
                } else {
                    next.run(request).await
                }
            },
        ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (
        url,
        transport_down,
        business_error,
        calls,
        slow_started,
        slow_release,
        server,
    )
}

#[tokio::test]
async fn http_tool_call_timeout_keeps_ready_catalog() {
    let (url, _, _, _, _, slow_release, server) = disconnect_http_server().await;
    let runtime = McpRuntime::with_authorizer(Arc::new(Approve), None);
    let mut spec = ServerSpec::new(
        "slow_call",
        TransportSpec::StreamableHttp {
            url,
            headers: BTreeMap::new(),
        },
    );
    spec.connect_timeout = Duration::from_secs(2);
    spec.call_timeout = Duration::from_millis(150);
    runtime.register(spec).await.unwrap();
    runtime.connect("slow_call").await.unwrap();

    assert_eq!(
        runtime
            .call_tool("slow_call", "slow", Default::default())
            .await
            .err(),
        Some(RuntimeError::Timeout)
    );
    let status = runtime.status("slow_call").await.unwrap();
    assert_eq!(status.state, ConnectionState::Ready);
    assert_eq!(status.tool_count, 2);
    let catalog = runtime.tools_for_model_step().await;
    assert_eq!(catalog.services.len(), 1);
    assert!(catalog.failures.is_empty());

    slow_release.cancel();
    runtime.unregister("slow_call").await.unwrap();
    server.abort();
}

#[tokio::test]
async fn http_transport_failure_during_tool_call_clears_status_and_catalog() {
    let (url, transport_down, business_error, calls, _, slow_release, server) =
        disconnect_http_server().await;
    let runtime = McpRuntime::with_authorizer(Arc::new(Approve), None);
    let mut spec = ServerSpec::new(
        "disconnect_call",
        TransportSpec::StreamableHttp {
            url,
            headers: BTreeMap::new(),
        },
    );
    spec.connect_timeout = Duration::from_secs(2);
    spec.call_timeout = Duration::from_secs(2);
    runtime.register(spec).await.unwrap();
    runtime.connect("disconnect_call").await.unwrap();
    let old_revision = runtime
        .status("disconnect_call")
        .await
        .unwrap()
        .tool_revision;

    business_error.store(true, Ordering::SeqCst);
    assert_eq!(
        runtime
            .call_tool("disconnect_call", "echo", Default::default())
            .await
            .err(),
        Some(RuntimeError::CallFailed)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        runtime.status("disconnect_call").await.unwrap().state,
        ConnectionState::Ready
    );
    let business_catalog = runtime.tools_for_model_step().await;
    assert_eq!(business_catalog.services.len(), 1);
    assert!(business_catalog.failures.is_empty());
    business_error.store(false, Ordering::SeqCst);

    transport_down.store(true, Ordering::SeqCst);
    assert_eq!(
        runtime
            .call_tool("disconnect_call", "echo", Default::default())
            .await
            .err(),
        Some(RuntimeError::ConnectionFailed)
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let status = runtime.status("disconnect_call").await.unwrap();
    assert_eq!(status.state, ConnectionState::Failed);
    assert_eq!(status.tool_count, 0);
    assert!(status.tool_revision > old_revision);
    assert_eq!(
        runtime.tools("disconnect_call").await.err(),
        Some(RuntimeError::NotReady)
    );
    let catalog = runtime.tools_for_model_step().await;
    assert!(catalog.services.is_empty());
    assert_eq!(catalog.failures.len(), 1);
    assert_eq!(catalog.failures[0].server_id, "disconnect_call");
    assert_eq!(catalog.failures[0].error, RuntimeError::ConnectionFailed);

    tokio::time::sleep(Duration::from_millis(300)).await;
    transport_down.store(false, Ordering::SeqCst);
    let excluded = runtime.tools_for_model_step_filtered(&HashSet::new()).await;
    assert!(excluded.services.is_empty());
    assert!(excluded.failures.is_empty());
    assert_eq!(
        runtime.status("disconnect_call").await.unwrap().state,
        ConnectionState::Failed
    );
    let recovered = runtime.tools_for_model_step().await;
    assert!(recovered.failures.is_empty());
    assert_eq!(recovered.services[0].tools[0].name, "echo");
    assert_eq!(
        runtime.status("disconnect_call").await.unwrap().state,
        ConnectionState::Ready
    );
    runtime
        .call_tool("disconnect_call", "echo", Default::default())
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    runtime.unregister("disconnect_call").await.unwrap();
    slow_release.cancel();
    server.abort();
}

#[tokio::test]
async fn http_transport_failure_during_tool_list_clears_status_and_catalog() {
    let (url, transport_down, _, _, _, slow_release, server) = disconnect_http_server().await;
    let runtime = McpRuntime::new();
    let mut spec = ServerSpec::new(
        "disconnect_list",
        TransportSpec::StreamableHttp {
            url,
            headers: BTreeMap::new(),
        },
    );
    spec.connect_timeout = Duration::from_secs(2);
    spec.catalog_timeout = Some(Duration::from_secs(2));
    runtime.register(spec).await.unwrap();
    runtime.connect("disconnect_list").await.unwrap();
    let old_revision = runtime
        .status("disconnect_list")
        .await
        .unwrap()
        .tool_revision;

    transport_down.store(true, Ordering::SeqCst);
    assert_eq!(
        runtime.refresh("disconnect_list").await.err(),
        Some(RuntimeError::ConnectionFailed)
    );
    let status = runtime.status("disconnect_list").await.unwrap();
    assert_eq!(status.state, ConnectionState::Failed);
    assert_eq!(status.tool_count, 0);
    assert!(status.tool_revision > old_revision);
    assert_eq!(
        runtime.tools("disconnect_list").await.err(),
        Some(RuntimeError::NotReady)
    );
    let catalog = runtime.tools_for_model_step().await;
    assert!(catalog.services.is_empty());
    assert_eq!(catalog.failures.len(), 1);
    assert_eq!(catalog.failures[0].server_id, "disconnect_list");
    assert_eq!(catalog.failures[0].error, RuntimeError::ConnectionFailed);
    transport_down.store(false, Ordering::SeqCst);
    runtime.reconnect("disconnect_list").await.unwrap();
    assert_eq!(
        runtime.status("disconnect_list").await.unwrap().state,
        ConnectionState::Ready
    );
    assert_eq!(
        runtime.tools("disconnect_list").await.unwrap().tools[0].name,
        "echo"
    );
    runtime.unregister("disconnect_list").await.unwrap();
    slow_release.cancel();
    server.abort();
}

#[tokio::test]
async fn failed_transport_cancels_another_in_flight_tool_call() {
    let (url, transport_down, _, _, slow_started, slow_release, server) =
        disconnect_http_server().await;
    let runtime = Arc::new(McpRuntime::with_authorizer(Arc::new(Approve), None));
    let mut spec = ServerSpec::new(
        "concurrent_disconnect",
        TransportSpec::StreamableHttp {
            url,
            headers: BTreeMap::new(),
        },
    );
    spec.connect_timeout = Duration::from_secs(2);
    spec.call_timeout = Duration::from_secs(5);
    runtime.register(spec).await.unwrap();
    runtime.connect("concurrent_disconnect").await.unwrap();
    let slow_call = {
        let runtime = runtime.clone();
        tokio::spawn(async move {
            runtime
                .call_tool("concurrent_disconnect", "slow", Default::default())
                .await
        })
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        while !slow_started.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    transport_down.store(true, Ordering::SeqCst);
    assert_eq!(
        runtime
            .call_tool("concurrent_disconnect", "echo", Default::default())
            .await
            .err(),
        Some(RuntimeError::ConnectionFailed)
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), slow_call)
            .await
            .unwrap()
            .unwrap()
            .err(),
        Some(RuntimeError::NotReady)
    );
    assert_eq!(
        runtime.status("concurrent_disconnect").await.unwrap().state,
        ConnectionState::Failed
    );
    assert_eq!(
        runtime
            .status("concurrent_disconnect")
            .await
            .unwrap()
            .tool_count,
        0
    );
    slow_release.cancel();
    runtime.unregister("concurrent_disconnect").await.unwrap();
    server.abort();
}

#[tokio::test]
async fn expired_http_session_does_not_replay_a_tool_call() {
    use axum::{
        body::{to_bytes, Body},
        extract::State,
        middleware::{from_fn_with_state, Next},
    };

    let calls_to_endpoint = Arc::new(AtomicUsize::new(0));
    let executed_calls = Arc::new(AtomicUsize::new(0));
    let manager = Arc::new(LocalSessionManager::default());
    let fixture = LegacyHttpMock {
        calls: executed_calls.clone(),
    };
    let service: StreamableHttpService<LegacyHttpMock, LocalSessionManager> =
        StreamableHttpService::new(
            move || Ok::<_, std::io::Error>(fixture.clone()),
            manager.clone(),
            StreamableHttpServerConfig::default()
                .with_legacy_session_mode(true)
                .with_json_response(true)
                .with_sse_keep_alive(None),
        );
    let router =
        axum::Router::new()
            .nest_service("/mcp", service)
            .route_layer(from_fn_with_state(
                calls_to_endpoint.clone(),
                |State(calls): State<Arc<AtomicUsize>>,
                 request: axum::extract::Request,
                 next: Next| async move {
                    let (parts, body) = request.into_parts();
                    let body = to_bytes(body, 1024 * 1024).await.unwrap();
                    let message: serde_json::Value =
                        serde_json::from_slice(&body).unwrap_or_default();
                    if message["method"] == "tools/call" {
                        calls.fetch_add(1, Ordering::SeqCst);
                    }
                    next.run(axum::http::Request::from_parts(parts, Body::from(body)))
                        .await
                },
            ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let runtime = McpRuntime::with_authorizer(Arc::new(Approve), None);
    let mut spec = ServerSpec::new(
        "expired",
        TransportSpec::StreamableHttp {
            url,
            headers: BTreeMap::new(),
        },
    );
    spec.connect_timeout = Duration::from_secs(2);
    spec.call_timeout = Duration::from_secs(3);
    runtime.register(spec).await.unwrap();
    runtime.connect("expired").await.unwrap();
    // The service has an established session, so a 404 on the next POST is
    // an expired-session error, not an unknown URL or missing tool.
    assert!(!manager.sessions.read().await.is_empty());
    manager.sessions.write().await.clear();

    assert_eq!(
        runtime
            .call_tool("expired", "echo", Default::default())
            .await
            .err(),
        Some(RuntimeError::ConnectionFailed)
    );
    assert_eq!(calls_to_endpoint.load(Ordering::SeqCst), 1);
    assert_eq!(executed_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        runtime.status("expired").await.unwrap().state,
        ConnectionState::Failed
    );
    assert_eq!(runtime.status("expired").await.unwrap().tool_count, 0);
    let failed_catalog = runtime.tools_for_model_step().await;
    assert!(failed_catalog.services.is_empty());
    assert_eq!(
        failed_catalog.failures[0].error,
        RuntimeError::ConnectionFailed
    );
    assert_eq!(calls_to_endpoint.load(Ordering::SeqCst), 1);

    tokio::time::sleep(Duration::from_millis(300)).await;
    let excluded = runtime.tools_for_model_step_filtered(&HashSet::new()).await;
    assert!(excluded.services.is_empty());
    assert!(excluded.failures.is_empty());
    assert_eq!(
        runtime.status("expired").await.unwrap().state,
        ConnectionState::Failed
    );
    assert_eq!(calls_to_endpoint.load(Ordering::SeqCst), 1);

    let recovered = runtime.tools_for_model_step().await;
    assert!(recovered.failures.is_empty());
    assert_eq!(recovered.services[0].tools[0].name, "echo");
    assert_eq!(
        runtime.status("expired").await.unwrap().state,
        ConnectionState::Ready
    );
    // Reconnecting only discovers a fresh catalog. The old call is not replayed.
    assert_eq!(calls_to_endpoint.load(Ordering::SeqCst), 1);
    assert_eq!(executed_calls.load(Ordering::SeqCst), 0);
    runtime
        .call_tool("expired", "echo", Default::default())
        .await
        .unwrap();
    assert_eq!(calls_to_endpoint.load(Ordering::SeqCst), 2);
    assert_eq!(executed_calls.load(Ordering::SeqCst), 1);
    runtime.unregister("expired").await.unwrap();
    server.abort();
}

#[derive(Clone)]
struct DynamicHttpMock {
    phase: Arc<AtomicUsize>,
    list_calls: Arc<AtomicUsize>,
}

impl ServerHandler for DynamicHttpMock {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        _request: Option<rmcp::model::PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        self.list_calls.fetch_add(1, Ordering::SeqCst);
        let names: &[&str] = match self.phase.load(Ordering::SeqCst) {
            0 => &["alpha"],
            1 => &["alpha", "beta"],
            2 => &["beta"],
            _ => {
                return Err(rmcp::ErrorData::internal_error(
                    "mock discovery failure",
                    None,
                ))
            }
        };
        Ok(ListToolsResult::with_all_items(
            names
                .iter()
                .map(|name| Tool::new(*name, "Dynamic tool", Arc::new(Default::default())))
                .collect(),
        ))
    }
}

#[tokio::test]
async fn model_step_catalog_tracks_remote_tool_add_remove_and_excludes_failed_lists() {
    let phase = Arc::new(AtomicUsize::new(0));
    let list_calls = Arc::new(AtomicUsize::new(0));
    let factory = DynamicHttpMock {
        phase: phase.clone(),
        list_calls: list_calls.clone(),
    };
    let shutdown = CancellationToken::new();
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(true)
        .with_json_response(true)
        .with_sse_keep_alive(None)
        .with_cancellation_token(shutdown.clone());
    let service: StreamableHttpService<DynamicHttpMock, LocalSessionManager> =
        StreamableHttpService::new(
            move || Ok::<_, std::io::Error>(factory.clone()),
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
    // This fixture mutates tools without sending list_changed; wait for TTL
    // expiry so each step verifies the periodic reconciliation path.
    let runtime = McpRuntime::new().with_tool_recheck_interval(Duration::from_millis(50));
    let mut ready = ServerSpec::new(
        "dynamic",
        TransportSpec::StreamableHttp {
            url: format!("http://{address}/mcp"),
            headers: BTreeMap::new(),
        },
    );
    ready.connect_timeout = Duration::from_secs(5);
    runtime.register(ready).await.unwrap();
    runtime.connect("dynamic").await.unwrap();
    runtime
        .register(ServerSpec::new(
            "not-connected",
            TransportSpec::StreamableHttp {
                url: "http://127.0.0.1:1/mcp".to_owned(),
                headers: BTreeMap::new(),
            },
        ))
        .await
        .unwrap();

    let initial = runtime.tools_for_model_step().await;
    assert_eq!(initial.services.len(), 1);
    assert_eq!(initial.services[0].server_id, "dynamic");
    assert_eq!(initial.services[0].tools[0].name, "alpha");
    assert_eq!(initial.failures.len(), 1);
    assert_eq!(initial.failures[0].server_id, "not-connected");
    assert_eq!(initial.failures[0].error, RuntimeError::NotReady);
    let initial_revision = initial.services[0].revision;
    // A clean model step reuses discovery performed during connect.
    assert_eq!(list_calls.load(Ordering::SeqCst), 1);

    phase.store(1, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(65)).await;
    let added = runtime.tools_for_model_step().await;
    assert_eq!(added.services[0].server_id, "dynamic");
    assert_eq!(added.services[0].revision, initial_revision + 1);
    assert_eq!(
        added.services[0]
            .tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<Vec<_>>(),
        vec!["alpha", "beta"]
    );

    phase.store(2, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(65)).await;
    let removed = runtime.tools_for_model_step().await;
    assert_eq!(removed.services[0].revision, added.services[0].revision + 1);
    assert_eq!(removed.services[0].tools.len(), 1);
    assert_eq!(removed.services[0].tools[0].name, "beta");

    phase.store(3, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(65)).await;
    let failed = runtime.tools_for_model_step().await;
    assert!(failed.services.is_empty());
    assert_eq!(failed.failures.len(), 2);
    assert_eq!(failed.failures[0].server_id, "dynamic");
    assert_eq!(failed.failures[0].error, RuntimeError::DiscoveryFailed);
    let failed_status = runtime.status("dynamic").await.unwrap();
    assert_eq!(failed_status.state, ConnectionState::DiscoveryFailed);
    assert_eq!(failed_status.tool_count, 0);
    assert!(failed_status.tools_stale);
    assert!(failed_status.tool_revision > removed.services[0].revision);
    assert_eq!(
        runtime.tools("dynamic").await.err(),
        Some(RuntimeError::NotReady)
    );
    assert_eq!(
        runtime
            .statuses()
            .await
            .into_iter()
            .find(|status| status.id == "dynamic")
            .unwrap(),
        failed_status
    );
    assert_eq!(failed.failures[1].server_id, "not-connected");
    assert_eq!(failed.failures[1].error, RuntimeError::NotReady);

    phase.store(2, Ordering::SeqCst);
    let recovered = runtime.tools_for_model_step().await;
    assert_eq!(recovered.services[0].tools[0].name, "beta");
    let recovered_status = runtime.status("dynamic").await.unwrap();
    assert_eq!(recovered_status.state, ConnectionState::Ready);
    assert_eq!(recovered_status.tool_count, 1);
    assert!(!recovered_status.tools_stale);
    assert!(list_calls.load(Ordering::SeqCst) >= 5);
    runtime.set_enabled("dynamic", false).await.unwrap();
    let disabled = runtime.tools_for_model_step().await;
    assert!(disabled.services.is_empty());
    assert_eq!(disabled.failures.len(), 1);
    assert_eq!(disabled.failures[0].server_id, "not-connected");

    runtime.unregister("dynamic").await.unwrap();
    runtime.unregister("not-connected").await.unwrap();
    shutdown.cancel();
    server.abort();
}

#[tokio::test]
async fn zero_recheck_interval_forces_each_model_step_without_marking_fresh_list_stale() {
    let phase = Arc::new(AtomicUsize::new(0));
    let list_calls = Arc::new(AtomicUsize::new(0));
    let factory = DynamicHttpMock {
        phase,
        list_calls: list_calls.clone(),
    };
    let shutdown = CancellationToken::new();
    let service: StreamableHttpService<DynamicHttpMock, LocalSessionManager> =
        StreamableHttpService::new(
            move || Ok::<_, std::io::Error>(factory.clone()),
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
    let runtime = McpRuntime::new().with_tool_recheck_interval(Duration::ZERO);
    runtime
        .register(ServerSpec::new(
            "zero",
            TransportSpec::StreamableHttp {
                url: format!("http://{address}/mcp"),
                headers: BTreeMap::new(),
            },
        ))
        .await
        .unwrap();
    runtime.connect("zero").await.unwrap();
    assert_eq!(list_calls.load(Ordering::SeqCst), 1);
    assert!(!runtime.status("zero").await.unwrap().tools_stale);
    let excluded = runtime.tools_for_model_step_filtered(&HashSet::new()).await;
    assert!(excluded.services.is_empty());
    assert!(excluded.failures.is_empty());
    assert_eq!(list_calls.load(Ordering::SeqCst), 1);
    let allowed = HashSet::from(["zero".to_owned()]);
    assert!(runtime
        .tools_for_model_step_filtered(&allowed)
        .await
        .failures
        .is_empty());
    assert_eq!(list_calls.load(Ordering::SeqCst), 2);
    assert!(runtime.tools_for_model_step().await.failures.is_empty());
    assert_eq!(list_calls.load(Ordering::SeqCst), 3);
    runtime.unregister("zero").await.unwrap();
    server.abort();
}

#[derive(Clone)]
struct BudgetHttpMock {
    tool_count: usize,
    prefix: &'static str,
}

impl ServerHandler for BudgetHttpMock {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        _request: Option<rmcp::model::PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        let schema = serde_json::json!({
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "A search expression used by the local fixture"},
                "limit": {"type": "integer", "minimum": 1, "maximum": 100}
            },
            "required": ["query"],
            "additionalProperties": false
        });
        let schema = Arc::new(schema.as_object().unwrap().clone());
        Ok(ListToolsResult::with_all_items(
            (0..self.tool_count)
                .map(|index| {
                    Tool::new(
                        format!("{}_{index:02}", self.prefix),
                        "An analytical operation in the local MCP fixture; use the query and limit to retrieve a bounded result with metadata and provenance details.",
                        schema.clone(),
                    )
                })
                .collect(),
        ))
    }
}

#[tokio::test]
async fn discovered_multi_service_catalog_reports_budget_without_dropping_tools() {
    let shutdown = CancellationToken::new();
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(true)
        .with_json_response(true)
        .with_sse_keep_alive(None)
        .with_cancellation_token(shutdown.clone());
    let bulk: StreamableHttpService<BudgetHttpMock, LocalSessionManager> =
        StreamableHttpService::new(
            || {
                Ok::<_, std::io::Error>(BudgetHttpMock {
                    tool_count: 24,
                    prefix: "analyze",
                })
            },
            Default::default(),
            config.clone(),
        );
    let small: StreamableHttpService<BudgetHttpMock, LocalSessionManager> =
        StreamableHttpService::new(
            || {
                Ok::<_, std::io::Error>(BudgetHttpMock {
                    tool_count: 4,
                    prefix: "lookup",
                })
            },
            Default::default(),
            config,
        );
    let router = axum::Router::new()
        .nest_service("/bulk", bulk)
        .nest_service("/small", small);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let runtime = McpRuntime::new();
    for (name, path) in [("analytics", "bulk"), ("docs", "small")] {
        let mut spec = ServerSpec::new(
            name,
            TransportSpec::StreamableHttp {
                url: format!("http://{address}/{path}"),
                headers: BTreeMap::new(),
            },
        );
        spec.connect_timeout = Duration::from_secs(5);
        runtime.register(spec).await.unwrap();
        runtime.connect(name).await.unwrap();
    }
    let catalog = runtime.tools_for_model_step().await;
    assert!(catalog.failures.is_empty());
    assert_eq!(
        catalog
            .services
            .iter()
            .map(|service| service.tools.len())
            .sum::<usize>(),
        28
    );
    let small_window = catalog.assess_definition_budget(8192);
    let medium_window = catalog.assess_definition_budget(32768);
    let large_window = catalog.assess_definition_budget(65536);
    println!("local MCP discovery: services={}, tools=28, definition_bytes={}, estimated_tokens={}, 8192_budget={}, 32768_budget={}, 65536_budget={}, 32768_ratio={:.3}%",
        medium_window.services.len(), medium_window.serialized_bytes, medium_window.estimated_tokens,
        small_window.budget_tokens, medium_window.budget_tokens, large_window.budget_tokens,
        100.0 * medium_window.estimated_tokens as f64 / 32768.0);
    assert_eq!(large_window.services[0].server_id, "analytics");
    assert_eq!(large_window.services[0].tool_count, 24);
    assert_eq!(large_window.services[1].server_id, "docs");
    assert_eq!(large_window.services[1].tool_count, 4);
    assert!(large_window.serialized_bytes > 4000);
    assert!(small_window.exceeded);
    assert!(medium_window.exceeded);
    assert!(!large_window.exceeded);
    assert_eq!(
        catalog
            .services
            .iter()
            .map(|service| service.tools.len())
            .sum::<usize>(),
        28
    );
    runtime.unregister("analytics").await.unwrap();
    runtime.unregister("docs").await.unwrap();
    shutdown.cancel();
    server.abort();
}

#[tokio::test]
async fn invalid_specs_fail_closed() {
    let runtime = McpRuntime::new();
    let secret_url = ServerSpec::new(
        "bad",
        TransportSpec::StreamableHttp {
            url: "https://user:pass@example.invalid/mcp".to_owned(),
            headers: BTreeMap::new(),
        },
    );
    assert_eq!(
        runtime.register(secret_url).await.err(),
        Some(RuntimeError::InvalidConfig)
    );
    let mut zero_catalog = ServerSpec::new(
        "zero_catalog",
        TransportSpec::StreamableHttp {
            url: "http://127.0.0.1:9/mcp".to_owned(),
            headers: BTreeMap::new(),
        },
    );
    zero_catalog.catalog_timeout = Some(Duration::ZERO);
    assert_eq!(
        runtime.register(zero_catalog).await.err(),
        Some(RuntimeError::InvalidConfig)
    );
}

#[cfg(all(feature = "desktop-stdio", target_os = "linux"))]
fn process_running(pid: u32) -> bool {
    std::path::Path::new(&format!("/proc/{pid}")).exists()
}

#[cfg(all(feature = "desktop-stdio", target_os = "linux"))]
#[tokio::test]
async fn aborting_connect_reaps_stdio_during_initialize_and_initial_tool_list() {
    let script = format!(
        "{}/tests/fixtures/aborted_stdio.py",
        env!("CARGO_MANIFEST_DIR")
    );
    for phase in ["initialize", "tools"] {
        let pid_path =
            std::env::temp_dir().join(format!("linden-mcp-pid-{}", uuid::Uuid::new_v4()));
        let marker_path =
            std::env::temp_dir().join(format!("linden-mcp-phase-{}", uuid::Uuid::new_v4()));
        let id = format!("aborted-{phase}");
        let runtime = Arc::new(McpRuntime::new());
        let mut spec = ServerSpec::new(
            &id,
            TransportSpec::Stdio {
                program: "python3".to_owned(),
                args: vec![
                    "-u".to_owned(),
                    script.clone(),
                    phase.to_owned(),
                    pid_path.to_string_lossy().into_owned(),
                    marker_path.to_string_lossy().into_owned(),
                ],
                cwd: None,
                environment: BTreeMap::new(),
            },
        );
        spec.connect_timeout = Duration::from_secs(10);
        runtime.register(spec).await.unwrap();
        let connector = {
            let runtime = runtime.clone();
            let id = id.clone();
            tokio::spawn(async move { runtime.connect(&id).await })
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            while !marker_path.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let pid: u32 = std::fs::read_to_string(&pid_path).unwrap().parse().unwrap();
        assert!(process_running(pid));
        assert_eq!(
            runtime.status(&id).await.unwrap().state,
            ConnectionState::Connecting
        );
        connector.abort();
        assert!(connector.await.unwrap_err().is_cancelled());
        assert_eq!(
            runtime.status(&id).await.unwrap().state,
            ConnectionState::Disconnected
        );
        let stopped = tokio::time::timeout(Duration::from_secs(6), async {
            while process_running(pid) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .is_ok();
        if !stopped {
            let _ = std::process::Command::new("kill")
                .args(["-KILL", &pid.to_string()])
                .status();
        }
        assert!(stopped, "abandoned stdio process {pid} survived {phase}");
        runtime.unregister(&id).await.unwrap();
        let _ = std::fs::remove_file(pid_path);
        let _ = std::fs::remove_file(marker_path);
    }
}

#[cfg(all(feature = "desktop-stdio", target_os = "linux"))]
#[tokio::test]
async fn immediate_reconnect_waits_for_aborted_stdio_cleanup() {
    let script = format!(
        "{}/tests/fixtures/aborted_stdio.py",
        env!("CARGO_MANIFEST_DIR")
    );
    for phase in ["initialize_once", "tools_once", "tools_ignores_term_once"] {
        let pid_path =
            std::env::temp_dir().join(format!("linden-mcp-pid-{}", uuid::Uuid::new_v4()));
        let marker_path =
            std::env::temp_dir().join(format!("linden-mcp-phase-{}", uuid::Uuid::new_v4()));
        let overlap_path =
            std::env::temp_dir().join(format!("linden-mcp-overlap-{}", uuid::Uuid::new_v4()));
        let id = format!("retry-{phase}");
        let runtime = Arc::new(McpRuntime::new());
        let mut spec = ServerSpec::new(
            &id,
            TransportSpec::Stdio {
                program: "python3".to_owned(),
                args: vec![
                    "-u".to_owned(),
                    script.clone(),
                    phase.to_owned(),
                    pid_path.to_string_lossy().into_owned(),
                    marker_path.to_string_lossy().into_owned(),
                    overlap_path.to_string_lossy().into_owned(),
                ],
                cwd: None,
                environment: BTreeMap::new(),
            },
        );
        spec.connect_timeout = Duration::from_secs(10);
        runtime.register(spec).await.unwrap();
        let connector = {
            let runtime = runtime.clone();
            let id = id.clone();
            tokio::spawn(async move { runtime.connect(&id).await })
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            while !marker_path.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let old_pid: u32 = std::fs::read_to_string(&pid_path).unwrap().parse().unwrap();
        assert!(process_running(old_pid));
        connector.abort();
        assert!(connector.await.unwrap_err().is_cancelled());
        assert_eq!(
            runtime.status(&id).await.unwrap().state,
            ConnectionState::Disconnected
        );
        if phase == "tools_ignores_term_once" {
            let waiting_retry = {
                let runtime = runtime.clone();
                let id = id.clone();
                tokio::spawn(async move { runtime.connect(&id).await })
            };
            tokio::time::timeout(Duration::from_secs(2), async {
                while runtime.status(&id).await.unwrap().state != ConnectionState::Connecting {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            assert_eq!(
                std::fs::read_to_string(&pid_path).unwrap(),
                old_pid.to_string(),
                "retry started before previous child cleanup"
            );
            waiting_retry.abort();
            assert!(waiting_retry.await.unwrap_err().is_cancelled());
            assert_eq!(
                runtime.status(&id).await.unwrap().state,
                ConnectionState::Disconnected
            );
        }
        // Do not wait for the old process here: the explicit retry itself
        // must enforce shutdown order for this exact registration.
        tokio::time::timeout(Duration::from_secs(12), runtime.connect(&id))
            .await
            .unwrap()
            .unwrap();
        let new_pid: u32 = std::fs::read_to_string(&pid_path).unwrap().parse().unwrap();
        assert_ne!(old_pid, new_pid);
        assert!(
            !process_running(old_pid),
            "new {phase} process started before old PID {old_pid} was reaped"
        );
        assert!(process_running(new_pid));
        assert!(
            !overlap_path.exists(),
            "new {phase} process observed old PID {old_pid} still running at startup"
        );
        runtime.unregister(&id).await.unwrap();
        let _ = std::fs::remove_file(pid_path);
        let _ = std::fs::remove_file(marker_path);
        let _ = std::fs::remove_file(overlap_path);
    }
}

#[cfg(all(feature = "desktop-stdio", target_os = "linux"))]
#[tokio::test]
async fn old_slot_cleanup_does_not_delay_same_name_re_registration() {
    let script = format!(
        "{}/tests/fixtures/aborted_stdio.py",
        env!("CARGO_MANIFEST_DIR")
    );
    let old_pid_path =
        std::env::temp_dir().join(format!("linden-mcp-pid-{}", uuid::Uuid::new_v4()));
    let old_marker_path =
        std::env::temp_dir().join(format!("linden-mcp-phase-{}", uuid::Uuid::new_v4()));
    let new_pid_path =
        std::env::temp_dir().join(format!("linden-mcp-pid-{}", uuid::Uuid::new_v4()));
    let new_marker_path =
        std::env::temp_dir().join(format!("linden-mcp-phase-{}", uuid::Uuid::new_v4()));
    let runtime = Arc::new(McpRuntime::new());
    let mut old_spec = ServerSpec::new(
        "same-name",
        TransportSpec::Stdio {
            program: "python3".to_owned(),
            args: vec![
                "-u".to_owned(),
                script.clone(),
                "tools_ignores_term_once".to_owned(),
                old_pid_path.to_string_lossy().into_owned(),
                old_marker_path.to_string_lossy().into_owned(),
            ],
            cwd: None,
            environment: BTreeMap::new(),
        },
    );
    old_spec.connect_timeout = Duration::from_secs(10);
    runtime.register(old_spec).await.unwrap();
    let connector = {
        let runtime = runtime.clone();
        tokio::spawn(async move { runtime.connect("same-name").await })
    };
    tokio::time::timeout(Duration::from_secs(3), async {
        while !old_marker_path.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let old_pid: u32 = std::fs::read_to_string(&old_pid_path)
        .unwrap()
        .parse()
        .unwrap();
    connector.abort();
    assert!(connector.await.unwrap_err().is_cancelled());
    runtime.unregister("same-name").await.unwrap();
    assert!(process_running(old_pid));

    let new_spec = ServerSpec::new(
        "same-name",
        TransportSpec::Stdio {
            program: "python3".to_owned(),
            args: vec![
                "-u".to_owned(),
                script,
                "ready".to_owned(),
                new_pid_path.to_string_lossy().into_owned(),
                new_marker_path.to_string_lossy().into_owned(),
            ],
            cwd: None,
            environment: BTreeMap::new(),
        },
    );
    runtime.register(new_spec).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), runtime.connect("same-name"))
        .await
        .unwrap()
        .unwrap();
    let new_pid: u32 = std::fs::read_to_string(&new_pid_path)
        .unwrap()
        .parse()
        .unwrap();
    assert_ne!(old_pid, new_pid);
    assert!(process_running(new_pid));
    tokio::time::timeout(Duration::from_secs(7), async {
        while process_running(old_pid) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(process_running(new_pid));
    assert_eq!(
        runtime.status("same-name").await.unwrap().state,
        ConnectionState::Ready
    );
    runtime.unregister("same-name").await.unwrap();
    let _ = std::fs::remove_file(old_pid_path);
    let _ = std::fs::remove_file(old_marker_path);
    let _ = std::fs::remove_file(new_pid_path);
    let _ = std::fs::remove_file(new_marker_path);
}

#[cfg(all(feature = "desktop-stdio", target_os = "linux"))]
#[tokio::test]
async fn reconnect_closes_previous_live_stdio_transport_before_starting_successor() {
    let pid_path = std::env::temp_dir().join(format!("linden-mcp-pid-{}", uuid::Uuid::new_v4()));
    let marker_path =
        std::env::temp_dir().join(format!("linden-mcp-phase-{}", uuid::Uuid::new_v4()));
    let script = format!(
        "{}/tests/fixtures/aborted_stdio.py",
        env!("CARGO_MANIFEST_DIR")
    );
    let runtime = McpRuntime::new();
    let mut spec = ServerSpec::new(
        "replace-live",
        TransportSpec::Stdio {
            program: "python3".to_owned(),
            args: vec![
                "-u".to_owned(),
                script,
                "discovery_failed".to_owned(),
                pid_path.to_string_lossy().into_owned(),
                marker_path.to_string_lossy().into_owned(),
            ],
            cwd: None,
            environment: BTreeMap::new(),
        },
    );
    spec.connect_timeout = Duration::from_secs(10);
    runtime.register(spec).await.unwrap();
    runtime.connect("replace-live").await.unwrap();
    let old_pid: u32 = std::fs::read_to_string(&pid_path).unwrap().parse().unwrap();
    assert!(process_running(old_pid));
    assert_eq!(
        runtime.refresh("replace-live").await.err(),
        Some(RuntimeError::DiscoveryFailed)
    );
    assert_eq!(
        runtime.status("replace-live").await.unwrap().state,
        ConnectionState::DiscoveryFailed
    );
    runtime.connect("replace-live").await.unwrap();
    let new_pid: u32 = std::fs::read_to_string(&pid_path).unwrap().parse().unwrap();
    assert_ne!(old_pid, new_pid);
    assert!(
        !process_running(old_pid),
        "previous stdio MCP process survived reconnect"
    );
    assert!(process_running(new_pid));
    assert_eq!(
        runtime.status("replace-live").await.unwrap().state,
        ConnectionState::Ready
    );
    runtime.unregister("replace-live").await.unwrap();
    let _ = std::fs::remove_file(pid_path);
    let _ = std::fs::remove_file(marker_path);
}

#[cfg(all(feature = "desktop-stdio", target_os = "linux"))]
#[tokio::test]
async fn reconnect_reaps_term_resistant_previous_stdio_before_successor() {
    let pid_path = std::env::temp_dir().join(format!("linden-mcp-pid-{}", uuid::Uuid::new_v4()));
    let marker_path =
        std::env::temp_dir().join(format!("linden-mcp-phase-{}", uuid::Uuid::new_v4()));
    let overlap_path =
        std::env::temp_dir().join(format!("linden-mcp-overlap-{}", uuid::Uuid::new_v4()));
    let script = format!(
        "{}/tests/fixtures/aborted_stdio.py",
        env!("CARGO_MANIFEST_DIR")
    );
    let runtime = McpRuntime::new();
    let mut spec = ServerSpec::new(
        "replace-stubborn",
        TransportSpec::Stdio {
            program: "python3".to_owned(),
            args: vec![
                "-u".to_owned(),
                script,
                "discovery_failed_ignores_term".to_owned(),
                pid_path.to_string_lossy().into_owned(),
                marker_path.to_string_lossy().into_owned(),
                overlap_path.to_string_lossy().into_owned(),
            ],
            cwd: None,
            environment: BTreeMap::new(),
        },
    );
    spec.connect_timeout = Duration::from_secs(10);
    runtime.register(spec).await.unwrap();
    runtime.connect("replace-stubborn").await.unwrap();
    let old_pid: u32 = std::fs::read_to_string(&pid_path).unwrap().parse().unwrap();
    assert!(process_running(old_pid));
    assert_eq!(
        runtime.refresh("replace-stubborn").await.err(),
        Some(RuntimeError::DiscoveryFailed)
    );
    assert_eq!(
        runtime.status("replace-stubborn").await.unwrap().state,
        ConnectionState::DiscoveryFailed
    );
    tokio::time::timeout(Duration::from_secs(9), runtime.connect("replace-stubborn"))
        .await
        .unwrap()
        .unwrap();
    let new_pid: u32 = std::fs::read_to_string(&pid_path).unwrap().parse().unwrap();
    assert_ne!(old_pid, new_pid);
    assert!(
        !process_running(old_pid),
        "previous stdio MCP process survived reconnect"
    );
    assert!(process_running(new_pid));
    assert!(
        !overlap_path.exists(),
        "successor started while TERM-resistant old child still ran"
    );
    assert_eq!(
        runtime.status("replace-stubborn").await.unwrap().state,
        ConnectionState::Ready
    );
    runtime.unregister("replace-stubborn").await.unwrap();
    let _ = std::fs::remove_file(pid_path);
    let _ = std::fs::remove_file(marker_path);
    let _ = std::fs::remove_file(overlap_path);
}

#[cfg(all(feature = "desktop-stdio", target_os = "linux"))]
#[tokio::test]
async fn committed_stdio_close_timeout_does_not_start_successor_while_child_lives() {
    let pid_path = std::env::temp_dir().join(format!("linden-mcp-pid-{}", uuid::Uuid::new_v4()));
    let marker_path =
        std::env::temp_dir().join(format!("linden-mcp-phase-{}", uuid::Uuid::new_v4()));
    let overlap_path =
        std::env::temp_dir().join(format!("linden-mcp-overlap-{}", uuid::Uuid::new_v4()));
    let script = format!(
        "{}/tests/fixtures/aborted_stdio.py",
        env!("CARGO_MANIFEST_DIR")
    );
    let runtime = Arc::new(McpRuntime::with_authorizer(Arc::new(Approve), None));
    let mut spec = ServerSpec::new(
        "blocked-writer",
        TransportSpec::Stdio {
            program: "python3".to_owned(),
            args: vec![
                "-u".to_owned(),
                script,
                "blocked_writer_once".to_owned(),
                pid_path.to_string_lossy().into_owned(),
                marker_path.to_string_lossy().into_owned(),
                overlap_path.to_string_lossy().into_owned(),
            ],
            cwd: None,
            environment: BTreeMap::new(),
        },
    );
    spec.connect_timeout = Duration::from_secs(5);
    spec.call_timeout = Duration::from_secs(20);
    runtime.register(spec).await.unwrap();
    runtime.connect("blocked-writer").await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while !marker_path.exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let old_pid: u32 = std::fs::read_to_string(&pid_path).unwrap().parse().unwrap();
    let mut arguments = serde_json::Map::new();
    arguments.insert(
        "bulk".into(),
        serde_json::Value::String("x".repeat(4 * 1024 * 1024)),
    );
    let caller = {
        let runtime = runtime.clone();
        tokio::spawn(async move {
            runtime
                .call_tool("blocked-writer", "alpha", arguments)
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!caller.is_finished());
    let reconnect =
        tokio::time::timeout(Duration::from_secs(18), runtime.reconnect("blocked-writer"))
            .await
            .expect("reconnect must finish within its cleanup bounds");
    let observed_pid: u32 = std::fs::read_to_string(&pid_path).unwrap().parse().unwrap();
    let overlap = overlap_path.exists();
    let old_still_running = process_running(old_pid);
    caller.abort();
    let _ = caller.await;
    let _ = runtime.unregister("blocked-writer").await;
    if process_running(old_pid) {
        let _ = std::process::Command::new("kill")
            .args(["-KILL", &old_pid.to_string()])
            .status();
    }
    tokio::time::timeout(Duration::from_secs(3), async {
        while process_running(old_pid) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("stubborn fixture child was not reaped after test cleanup");
    let _ = std::fs::remove_file(pid_path);
    let _ = std::fs::remove_file(marker_path);
    let _ = std::fs::remove_file(overlap_path);
    assert_eq!(reconnect.err(), Some(RuntimeError::Timeout));
    assert!(old_still_running, "fixture did not outlive close timeout");
    assert_eq!(observed_pid, old_pid, "new child started before old exit");
    assert!(!overlap, "successor process overlapped old committed child");
}

#[cfg(feature = "desktop-stdio")]
#[tokio::test]
async fn disabling_during_connect_cancels_without_waiting_for_server_timeout() {
    let runtime = Arc::new(McpRuntime::new());
    let script = format!(
        "{}/tests/fixtures/hanging_stdio.py",
        env!("CARGO_MANIFEST_DIR")
    );
    let mut spec = ServerSpec::new(
        "hanging",
        TransportSpec::Stdio {
            program: "python3".to_owned(),
            args: vec!["-u".to_owned(), script],
            cwd: None,
            environment: BTreeMap::new(),
        },
    );
    spec.connect_timeout = Duration::from_secs(10);
    runtime.register(spec).await.unwrap();
    let connector = {
        let runtime = runtime.clone();
        tokio::spawn(async move { runtime.connect("hanging").await })
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        while runtime.status("hanging").await.unwrap().state != ConnectionState::Connecting {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    tokio::time::timeout(
        Duration::from_secs(2),
        runtime.set_enabled("hanging", false),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(connector.await.unwrap().err(), Some(RuntimeError::NotReady));
    assert_eq!(
        runtime.status("hanging").await.unwrap().state,
        ConnectionState::Disabled
    );
}

#[tokio::test]
async fn http_authentication_challenge_is_a_distinct_state() {
    use axum::{
        http::{HeaderMap, StatusCode},
        routing::post,
        Router,
    };
    let router = Router::new().route(
        "/mcp",
        post(|| async {
            let mut headers = HeaderMap::new();
            headers.insert(
                "www-authenticate",
                "Bearer resource_metadata=\"http://127.0.0.1/metadata\""
                    .parse()
                    .unwrap(),
            );
            (StatusCode::UNAUTHORIZED, headers, "authorization required")
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let runtime = McpRuntime::new();
    let mut spec = ServerSpec::new(
        "auth",
        TransportSpec::StreamableHttp {
            url: format!("http://{address}/mcp"),
            headers: BTreeMap::new(),
        },
    );
    spec.connect_timeout = Duration::from_secs(3);
    runtime.register(spec).await.unwrap();
    assert_eq!(
        runtime.connect("auth").await.err(),
        Some(RuntimeError::AuthorizationRequired)
    );
    assert_eq!(
        runtime.status("auth").await.unwrap().state,
        ConnectionState::AuthorizationRequired
    );
    assert_eq!(
        runtime
            .authorization_challenge("auth")
            .await
            .unwrap()
            .as_deref(),
        Some("Bearer resource_metadata=\"http://127.0.0.1/metadata\"")
    );
    server.abort();
}

#[derive(Clone)]
struct SlowHttpMock {
    slow_started: Arc<AtomicUsize>,
    slow_cancelled: Arc<AtomicUsize>,
    fast_finished: Arc<AtomicUsize>,
}

impl ServerHandler for SlowHttpMock {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        _request: Option<rmcp::model::PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        Ok(ListToolsResult::with_all_items(
            ["slow", "fast"]
                .into_iter()
                .map(|name| {
                    Tool::new(
                        name,
                        "Local cancellation test",
                        Arc::new(Default::default()),
                    )
                })
                .collect(),
        ))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, rmcp::ErrorData> {
        if request.name == "slow" {
            self.slow_started.fetch_add(1, Ordering::SeqCst);
            tokio::select! {
                _ = context.ct.cancelled() => {
                    self.slow_cancelled.fetch_add(1, Ordering::SeqCst);
                }
                _ = tokio::time::sleep(Duration::from_secs(10)) => {}
            }
        } else {
            self.fast_finished.fetch_add(1, Ordering::SeqCst);
        }
        Ok(CallToolResult::default().into())
    }
}

#[tokio::test]
async fn cancelling_one_slow_tool_call_keeps_mcp_service_ready() {
    let mock = SlowHttpMock {
        slow_started: Arc::new(AtomicUsize::new(0)),
        slow_cancelled: Arc::new(AtomicUsize::new(0)),
        fast_finished: Arc::new(AtomicUsize::new(0)),
    };
    let factory = mock.clone();
    let shutdown = CancellationToken::new();
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(true)
        .with_json_response(true)
        .with_sse_keep_alive(None)
        .with_cancellation_token(shutdown.clone());
    let service: StreamableHttpService<SlowHttpMock, LocalSessionManager> =
        StreamableHttpService::new(
            move || Ok::<_, std::io::Error>(factory.clone()),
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
    let mut spec = ServerSpec::new(
        "slow-server",
        TransportSpec::StreamableHttp {
            url: format!("http://{address}/mcp"),
            headers: BTreeMap::new(),
        },
    );
    spec.connect_timeout = Duration::from_secs(5);
    spec.call_timeout = Duration::from_secs(10);
    let runtime = Arc::new(McpRuntime::with_authorizer(Arc::new(Approve), None));
    runtime.register(spec).await.unwrap();
    runtime.connect("slow-server").await.unwrap();

    let cancel = CancellationToken::new();
    let caller = {
        let runtime = runtime.clone();
        let cancel = cancel.clone();
        tokio::spawn(async move {
            runtime
                .call_tool_with_cancel("slow-server", "slow", Default::default(), &cancel)
                .await
        })
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        while mock.slow_started.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    cancel.cancel();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), caller)
            .await
            .unwrap()
            .unwrap()
            .err(),
        Some(RuntimeError::Cancelled)
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while mock.slow_cancelled.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        runtime.status("slow-server").await.unwrap().state,
        ConnectionState::Ready
    );
    let result = runtime
        .call_tool("slow-server", "fast", Default::default())
        .await
        .unwrap();
    assert!(matches!(result, CallToolResponse::Complete(_)));
    assert_eq!(mock.fast_finished.load(Ordering::SeqCst), 1);

    let pre_cancelled = CancellationToken::new();
    pre_cancelled.cancel();
    assert_eq!(
        runtime
            .call_tool_with_cancel("slow-server", "slow", Default::default(), &pre_cancelled,)
            .await
            .err(),
        Some(RuntimeError::Cancelled)
    );
    assert_eq!(mock.slow_started.load(Ordering::SeqCst), 1);
    runtime.unregister("slow-server").await.unwrap();
    shutdown.cancel();
    server.abort();
}

#[derive(Default)]
struct LegacyMockState {
    sender:
        tokio::sync::Mutex<Option<tokio::sync::mpsc::UnboundedSender<axum::response::sse::Event>>>,
    slow_started: AtomicUsize,
    cancellations: AtomicUsize,
    fast_calls: AtomicUsize,
    connect_attempts: AtomicUsize,
    reject_connect: AtomicBool,
    hang_connect: AtomicBool,
    release_connect: CancellationToken,
    close_stream: tokio::sync::Mutex<Option<CancellationToken>>,
}

async fn legacy_sse_get(
    axum::extract::State(state): axum::extract::State<Arc<LegacyMockState>>,
) -> axum::response::Response {
    use axum::response::sse::{Event, Sse};
    use axum::response::IntoResponse;
    use futures_util::StreamExt;
    use tokio_stream::wrappers::UnboundedReceiverStream;

    state.connect_attempts.fetch_add(1, Ordering::SeqCst);
    if state.reject_connect.load(Ordering::SeqCst) {
        return axum::http::StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    if state.hang_connect.load(Ordering::SeqCst) {
        state.release_connect.cancelled().await;
    }
    let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
    sender
        .send(
            Event::default()
                .event("endpoint")
                .data("/messages?session=local"),
        )
        .unwrap();
    *state.sender.lock().await = Some(sender);
    let close_stream = CancellationToken::new();
    *state.close_stream.lock().await = Some(close_stream.clone());
    Sse::new(
        UnboundedReceiverStream::new(receiver)
            .take_until(close_stream.cancelled_owned())
            .map(Ok::<_, std::convert::Infallible>),
    )
    .into_response()
}

async fn legacy_sse_post(
    axum::extract::State(state): axum::extract::State<Arc<LegacyMockState>>,
    axum::extract::Query(query): axum::extract::Query<std::collections::HashMap<String, String>>,
    axum::Json(request): axum::Json<serde_json::Value>,
) -> axum::http::StatusCode {
    assert_eq!(query.get("session").map(String::as_str), Some("local"));
    let method = request.get("method").and_then(serde_json::Value::as_str);
    let id = request.get("id").cloned();
    let result = match method {
        Some("initialize") => Some(serde_json::json!({
            "protocolVersion": request["params"]["protocolVersion"],
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "local-legacy-sse", "version": "1.0"}
        })),
        Some("tools/list") => Some(serde_json::json!({
            "tools": [
                {"name":"slow", "inputSchema":{"type":"object"}},
                {"name":"fast", "inputSchema":{"type":"object"}}
            ]
        })),
        Some("tools/call") if request["params"]["name"] == "slow" => {
            state.slow_started.fetch_add(1, Ordering::SeqCst);
            None
        }
        Some("tools/call") => {
            state.fast_calls.fetch_add(1, Ordering::SeqCst);
            Some(serde_json::json!({
                "content": [{"type":"text", "text":"fast result"}],
                "isError": false
            }))
        }
        Some("notifications/cancelled") => {
            state.cancellations.fetch_add(1, Ordering::SeqCst);
            None
        }
        Some("ping") => Some(serde_json::json!({})),
        _ => None,
    };
    if let (Some(id), Some(result)) = (id, result) {
        let response = serde_json::json!({"jsonrpc":"2.0", "id":id, "result":result});
        if let Some(sender) = state.sender.lock().await.as_ref() {
            let _ = sender.send(
                axum::response::sse::Event::default()
                    .event("message")
                    .data(response.to_string()),
            );
        }
    }
    axum::http::StatusCode::ACCEPTED
}

#[tokio::test]
async fn abandoned_connect_attempt_does_not_strand_service_or_reconnect_implicitly() {
    use axum::{
        routing::{get, post},
        Router,
    };
    let state = Arc::new(LegacyMockState::default());
    state.hang_connect.store(true, Ordering::SeqCst);
    let router = Router::new()
        .route("/sse", get(legacy_sse_get))
        .route("/messages", post(legacy_sse_post))
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let runtime = Arc::new(McpRuntime::new());
    let mut spec = ServerSpec::new(
        "abandoned",
        TransportSpec::LegacySse {
            url: format!("http://{address}/sse"),
            headers: BTreeMap::new(),
        },
    );
    spec.connect_timeout = Duration::from_secs(10);
    runtime.register(spec).await.unwrap();
    let connector = {
        let runtime = runtime.clone();
        tokio::spawn(async move { runtime.connect("abandoned").await })
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        while state.connect_attempts.load(Ordering::SeqCst) != 1 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        runtime.status("abandoned").await.unwrap().state,
        ConnectionState::Connecting
    );
    connector.abort();
    assert!(connector.await.unwrap_err().is_cancelled());
    assert_eq!(
        runtime.status("abandoned").await.unwrap().state,
        ConnectionState::Disconnected
    );
    // Merely observing an abandoned slot must not send another request.
    assert_eq!(state.connect_attempts.load(Ordering::SeqCst), 1);
    let excluded = runtime.tools_for_model_step_filtered(&HashSet::new()).await;
    assert!(excluded.services.is_empty());
    assert!(excluded.failures.is_empty());
    assert_eq!(state.connect_attempts.load(Ordering::SeqCst), 1);
    state.hang_connect.store(false, Ordering::SeqCst);
    runtime.connect("abandoned").await.unwrap();
    assert_eq!(
        runtime.status("abandoned").await.unwrap().state,
        ConnectionState::Ready
    );
    assert_eq!(state.connect_attempts.load(Ordering::SeqCst), 2);
    runtime.unregister("abandoned").await.unwrap();
    server.abort();
}

#[tokio::test]
async fn removed_connect_cannot_publish_over_same_name_successor() {
    use axum::{
        routing::{get, post},
        Router,
    };
    let state = Arc::new(LegacyMockState::default());
    state.hang_connect.store(true, Ordering::SeqCst);
    let router = Router::new()
        .route("/sse", get(legacy_sse_get))
        .route("/messages", post(legacy_sse_post))
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let runtime = Arc::new(McpRuntime::new());
    let spec = || {
        let mut spec = ServerSpec::new(
            "same-name",
            TransportSpec::LegacySse {
                url: format!("http://{address}/sse"),
                headers: BTreeMap::new(),
            },
        );
        spec.connect_timeout = Duration::from_secs(10);
        spec
    };
    runtime.register(spec()).await.unwrap();
    let previous = {
        let runtime = runtime.clone();
        tokio::spawn(async move { runtime.connect("same-name").await })
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        while state.connect_attempts.load(Ordering::SeqCst) != 1 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let old_identity = runtime.status("same-name").await.unwrap().approval_identity;
    runtime.unregister("same-name").await.unwrap();
    runtime.register(spec()).await.unwrap();
    state.hang_connect.store(false, Ordering::SeqCst);
    runtime.connect("same-name").await.unwrap();
    let current = runtime.status("same-name").await.unwrap();
    assert_eq!(current.state, ConnectionState::Ready);
    assert_ne!(current.approval_identity, old_identity);
    state.release_connect.cancel();
    assert_eq!(previous.await.unwrap().err(), Some(RuntimeError::NotReady));
    assert_eq!(runtime.status("same-name").await.unwrap(), current);
    runtime.unregister("same-name").await.unwrap();
    server.abort();
}

#[tokio::test]
async fn legacy_sse_connects_calls_cancels_and_notices_disconnect() {
    use axum::{
        routing::{get, post},
        Router,
    };
    let state = Arc::new(LegacyMockState::default());
    let router = Router::new()
        .route("/sse", get(legacy_sse_get))
        .route("/messages", post(legacy_sse_post))
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let runtime = Arc::new(McpRuntime::with_authorizer(Arc::new(Approve), None));
    let mut spec = ServerSpec::new(
        "old",
        TransportSpec::LegacySse {
            url: format!("http://{address}/sse"),
            headers: BTreeMap::new(),
        },
    );
    spec.connect_timeout = Duration::from_secs(3);
    spec.call_timeout = Duration::from_secs(5);
    runtime.register(spec).await.unwrap();
    runtime.connect("old").await.unwrap();
    assert_eq!(
        runtime.status("old").await.unwrap().state,
        ConnectionState::Ready
    );
    assert_eq!(
        runtime
            .tools("old")
            .await
            .unwrap()
            .tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<Vec<_>>(),
        ["slow", "fast"]
    );
    assert!(matches!(
        runtime
            .call_tool("old", "fast", Default::default())
            .await
            .unwrap(),
        CallToolResponse::Complete(_)
    ));
    assert_eq!(state.fast_calls.load(Ordering::SeqCst), 1);

    let cancel = CancellationToken::new();
    let caller = {
        let runtime = runtime.clone();
        let cancel = cancel.clone();
        tokio::spawn(async move {
            runtime
                .call_tool_with_cancel("old", "slow", Default::default(), &cancel)
                .await
        })
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        while state.slow_started.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    cancel.cancel();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), caller)
            .await
            .unwrap()
            .unwrap()
            .err(),
        Some(RuntimeError::Cancelled)
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        while state.cancellations.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        runtime.status("old").await.unwrap().state,
        ConnectionState::Ready
    );
    runtime
        .call_tool("old", "fast", Default::default())
        .await
        .unwrap();
    assert_eq!(state.fast_calls.load(Ordering::SeqCst), 2);

    state.close_stream.lock().await.take().unwrap().cancel();
    *state.sender.lock().await = None;
    tokio::time::timeout(Duration::from_secs(2), async {
        while runtime.status("old").await.unwrap().state != ConnectionState::Failed {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    runtime.connect("old").await.unwrap();
    assert_eq!(
        runtime.status("old").await.unwrap().state,
        ConnectionState::Ready
    );
    runtime
        .call_tool("old", "fast", Default::default())
        .await
        .unwrap();
    assert_eq!(state.fast_calls.load(Ordering::SeqCst), 3);
    runtime.unregister("old").await.unwrap();
    server.abort();
}

#[tokio::test]
async fn legacy_sse_reconnects_after_backoff_only_for_allowed_model_steps() {
    use axum::{
        routing::{get, post},
        Router,
    };
    let state = Arc::new(LegacyMockState::default());
    let router = Router::new()
        .route("/sse", get(legacy_sse_get))
        .route("/messages", post(legacy_sse_post))
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let runtime = Arc::new(McpRuntime::with_authorizer(Arc::new(Approve), None));
    let mut spec = ServerSpec::new(
        "recover",
        TransportSpec::LegacySse {
            url: format!("http://{address}/sse"),
            headers: BTreeMap::new(),
        },
    );
    spec.connect_timeout = Duration::from_secs(3);
    spec.call_timeout = Duration::from_secs(5);
    runtime.register(spec).await.unwrap();
    runtime.connect("recover").await.unwrap();
    assert_eq!(state.connect_attempts.load(Ordering::SeqCst), 1);

    // The tool reaches the service but has not replied when its stream dies.
    // Recovery must not replay this potentially side-effecting invocation.
    let in_flight = {
        let runtime = runtime.clone();
        tokio::spawn(async move {
            runtime
                .call_tool("recover", "slow", Default::default())
                .await
        })
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        while state.slow_started.load(Ordering::SeqCst) != 1 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    state.reject_connect.store(true, Ordering::SeqCst);
    state.close_stream.lock().await.take().unwrap().cancel();
    *state.sender.lock().await = None;
    tokio::time::timeout(Duration::from_secs(2), async {
        while runtime.status("recover").await.unwrap().state != ConnectionState::Failed {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(2), in_flight)
        .await
        .unwrap()
        .unwrap()
        .is_err());
    assert_eq!(runtime.status("recover").await.unwrap().tool_count, 0);

    // A step before the retry deadline reports failure without an HTTP GET.
    let early = runtime.tools_for_model_step().await;
    assert!(early.services.is_empty());
    assert_eq!(state.connect_attempts.load(Ordering::SeqCst), 1);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let failed = runtime.tools_for_model_step().await;
    assert!(failed.services.is_empty());
    assert_eq!(state.connect_attempts.load(Ordering::SeqCst), 2);
    assert_eq!(
        runtime.status("recover").await.unwrap().state,
        ConnectionState::Failed
    );
    let _ = runtime.tools_for_model_step().await;
    assert_eq!(state.connect_attempts.load(Ordering::SeqCst), 2);

    state.reject_connect.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(550)).await;
    let restored = runtime.tools_for_model_step().await;
    assert!(restored.failures.is_empty());
    assert_eq!(restored.services[0].tools.len(), 2);
    assert_eq!(state.connect_attempts.load(Ordering::SeqCst), 3);
    assert_eq!(state.slow_started.load(Ordering::SeqCst), 1);
    assert_eq!(state.fast_calls.load(Ordering::SeqCst), 0);
    runtime
        .call_tool("recover", "fast", Default::default())
        .await
        .unwrap();
    assert_eq!(state.fast_calls.load(Ordering::SeqCst), 1);

    // The filtered catalog is the session-grant boundary. An ungranted
    // service cannot reconnect just because its backoff elapsed.
    state.close_stream.lock().await.take().unwrap().cancel();
    *state.sender.lock().await = None;
    tokio::time::timeout(Duration::from_secs(2), async {
        while runtime.status("recover").await.unwrap().state != ConnectionState::Failed {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let ungranted = runtime.tools_for_model_step_filtered(&HashSet::new()).await;
    assert!(ungranted.services.is_empty());
    assert!(ungranted.failures.is_empty());
    assert_eq!(state.connect_attempts.load(Ordering::SeqCst), 3);
    let allowed = HashSet::from(["recover".to_owned()]);
    let restored = runtime.tools_for_model_step_filtered(&allowed).await;
    assert!(restored.failures.is_empty());
    assert_eq!(state.connect_attempts.load(Ordering::SeqCst), 4);

    runtime.set_enabled("recover", false).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(runtime.tools_for_model_step().await.services.is_empty());
    assert_eq!(state.connect_attempts.load(Ordering::SeqCst), 4);
    runtime.unregister("recover").await.unwrap();
    server.abort();
}

#[tokio::test]
async fn disabling_cancels_an_automatic_reconnect_in_progress() {
    use axum::{
        routing::{get, post},
        Router,
    };
    let state = Arc::new(LegacyMockState::default());
    let router = Router::new()
        .route("/sse", get(legacy_sse_get))
        .route("/messages", post(legacy_sse_post))
        .with_state(state.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let runtime = Arc::new(McpRuntime::new());
    let mut spec = ServerSpec::new(
        "cancellable",
        TransportSpec::LegacySse {
            url: format!("http://{address}/sse"),
            headers: BTreeMap::new(),
        },
    );
    spec.connect_timeout = Duration::from_secs(10);
    runtime.register(spec).await.unwrap();
    runtime.connect("cancellable").await.unwrap();
    state.hang_connect.store(true, Ordering::SeqCst);
    state.close_stream.lock().await.take().unwrap().cancel();
    *state.sender.lock().await = None;
    tokio::time::timeout(Duration::from_secs(2), async {
        while runtime.status("cancellable").await.unwrap().state != ConnectionState::Failed {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let scan = {
        let runtime = runtime.clone();
        tokio::spawn(async move { runtime.tools_for_model_step().await })
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        while state.connect_attempts.load(Ordering::SeqCst) != 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        runtime.status("cancellable").await.unwrap().state,
        ConnectionState::Connecting
    );
    tokio::time::timeout(
        Duration::from_secs(2),
        runtime.set_enabled("cancellable", false),
    )
    .await
    .unwrap()
    .unwrap();
    let catalog = tokio::time::timeout(Duration::from_secs(2), scan)
        .await
        .unwrap()
        .unwrap();
    assert!(catalog.services.is_empty());
    assert_eq!(
        runtime.status("cancellable").await.unwrap().state,
        ConnectionState::Disabled
    );
    state.release_connect.cancel();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(runtime.tools_for_model_step().await.services.is_empty());
    assert_eq!(state.connect_attempts.load(Ordering::SeqCst), 2);
    runtime.unregister("cancellable").await.unwrap();
    server.abort();
}

#[tokio::test]
async fn legacy_sse_unauthorized_get_preserves_challenge_without_connecting() {
    use axum::{
        http::{HeaderMap, StatusCode},
        routing::get,
        Router,
    };
    let attempts = Arc::new(AtomicUsize::new(0));
    let counted_attempts = attempts.clone();
    let router = Router::new().route(
        "/sse",
        get(move || {
            let attempts = counted_attempts.clone();
            async move {
                attempts.fetch_add(1, Ordering::SeqCst);
                let mut headers = HeaderMap::new();
                headers.insert(
                    "www-authenticate",
                    "Bearer resource_metadata=\"http://127.0.0.1/metadata\""
                        .parse()
                        .unwrap(),
                );
                (
                    StatusCode::UNAUTHORIZED,
                    headers,
                    "do not surface this body",
                )
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let runtime = McpRuntime::new();
    let mut spec = ServerSpec::new(
        "legacy-auth",
        TransportSpec::LegacySse {
            url: format!("http://{address}/sse"),
            headers: BTreeMap::new(),
        },
    );
    spec.connect_timeout = Duration::from_secs(3);
    runtime.register(spec).await.unwrap();
    assert_eq!(
        runtime.connect("legacy-auth").await.err(),
        Some(RuntimeError::AuthorizationRequired)
    );
    assert_eq!(
        runtime.status("legacy-auth").await.unwrap().state,
        ConnectionState::AuthorizationRequired
    );
    assert_eq!(
        runtime
            .authorization_challenge("legacy-auth")
            .await
            .unwrap()
            .as_deref(),
        Some("Bearer resource_metadata=\"http://127.0.0.1/metadata\"")
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    let catalog = runtime.tools_for_model_step().await;
    assert!(catalog.services.is_empty());
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
    server.abort();
}
