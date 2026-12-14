use std::{
    collections::BTreeMap,
    future::Future,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

use linden_mcp_config::{attach_action, resolve_server, AttachError, AttachOutcome, ResolveError};
use linden_mcp_import::{
    parse_import, plan_import, CurrentSnapshot, DecisionKind, Destination, ImportDecision,
    ImportFormat, ImportOrigin, ParsedImport, Platform,
};
use linden_mcp_runtime::{ConnectionState, McpRuntime, RuntimeError, TransportSpec};
use rmcp::{
    model::{ListToolsResult, ProtocolVersion, ServerCapabilities, ServerConfig, Tool},
    service::{RequestContext, RoleServer},
    transport::streamable_http_server::{
        session::local::LocalSessionManager, StreamableHttpServerConfig, StreamableHttpService,
    },
    ServerHandler,
};
use tokio_util::sync::CancellationToken;

struct MockServer;

impl ServerHandler for MockServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        _request: Option<rmcp::model::PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        Ok(ListToolsResult::with_all_items(vec![Tool::new(
            "remote_echo",
            "A local fixture tool",
            Arc::new(Default::default()),
        )]))
    }
}

async fn fixture() -> (String, CancellationToken, tokio::task::JoinHandle<()>) {
    let shutdown = CancellationToken::new();
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(true)
        .with_json_response(true)
        .with_sse_keep_alive(None)
        .with_cancellation_token(shutdown.clone());
    let service: StreamableHttpService<MockServer, LocalSessionManager> =
        StreamableHttpService::new(
            || Ok::<_, std::io::Error>(MockServer),
            Default::default(),
            config,
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        axum::serve(listener, axum::Router::new().nest_service("/mcp", service))
            .await
            .unwrap();
    });
    (format!("http://{address}/mcp"), shutdown, task)
}

#[derive(Clone, Default)]
struct OldProtocolServer;

impl ServerHandler for OldProtocolServer {
    fn get_info(&self) -> ServerConfig {
        let mut config = ServerConfig::new(ServerCapabilities::builder().enable_tools().build());
        config.protocol_version = ProtocolVersion::V_2025_11_25;
        config
    }

    fn discover(
        &self,
        _context: RequestContext<RoleServer>,
    ) -> impl Future<Output = Result<rmcp::model::DiscoverResult, rmcp::ErrorData>>
           + rmcp::service::MaybeSendFuture
           + '_ {
        std::future::ready(Err(rmcp::ErrorData::new(
            rmcp::model::ErrorCode::METHOD_NOT_FOUND,
            "Method not found",
            None,
        )))
    }

    async fn list_tools(
        &self,
        _request: Option<rmcp::model::PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        Ok(ListToolsResult::with_all_items(vec![Tool::new(
            "old_protocol_echo",
            "A local old-protocol fixture tool",
            Arc::new(Default::default()),
        )]))
    }
}

async fn old_protocol_fixture() -> (String, CancellationToken, tokio::task::JoinHandle<()>) {
    let shutdown = CancellationToken::new();
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(true)
        .with_json_response(true)
        .with_sse_keep_alive(None)
        .with_cancellation_token(shutdown.clone());
    let service: StreamableHttpService<OldProtocolServer, LocalSessionManager> =
        StreamableHttpService::new(
            || Ok::<_, std::io::Error>(OldProtocolServer),
            Default::default(),
            config,
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        axum::serve(listener, axum::Router::new().nest_service("/mcp", service))
            .await
            .unwrap();
    });
    (format!("http://{address}/mcp"), shutdown, task)
}

fn plan(
    parsed: &ParsedImport,
    decision: DecisionKind,
    platform: Platform,
) -> linden_mcp_import::ImportPlan {
    plan_import(
        parsed,
        &[ImportDecision {
            name: "demo".into(),
            kind: decision,
        }],
        0,
        &CurrentSnapshot::default(),
        &Destination::Account {
            profile_id: "fixture-profile".into(),
        },
        platform,
    )
    .unwrap()
}

#[tokio::test]
async fn selected_codex_remote_connects_and_discovers_tools() {
    let (url, shutdown, server) = fixture().await;
    let config = format!("[mcp_servers.demo]\nurl = \"{url}\"\n");
    let parsed = parse_import(
        ImportFormat::CodexToml,
        config.as_bytes(),
        ImportOrigin::Pasted,
    )
    .unwrap();
    let plan = plan(&parsed, DecisionKind::Create, Platform::Chat);
    let runtime = McpRuntime::new();
    let outcome = attach_action(&runtime, &plan.actions[0], &BTreeMap::new(), Platform::Chat)
        .await
        .unwrap();
    assert!(
        matches!(outcome, AttachOutcome::Ready(status) if status.state == ConnectionState::Ready && status.tool_count == 1)
    );
    assert_eq!(
        runtime.tools("demo").await.unwrap().tools[0].name,
        "remote_echo"
    );
    runtime.unregister("demo").await.unwrap();
    shutdown.cancel();
    server.abort();
}

#[tokio::test]
async fn imported_private_protocol_mode_controls_legacy_fallback() {
    let (url, shutdown, server) = old_protocol_fixture().await;
    for (field, should_connect) in [
        (",\"protocol\":\"2026-07-28\"", false),
        (",\"protocol\":\"auto\"", true),
        ("", true),
    ] {
        let config = format!(
            r#"{{"mcp":{{"servers":{{"demo":{{"type":"remote","url":"{url}"{field}}}}}}}}}"#
        );
        let parsed = parse_import(
            ImportFormat::OpenCodeJsonc,
            config.as_bytes(),
            ImportOrigin::Pasted,
        )
        .unwrap();
        let plan = plan(&parsed, DecisionKind::Create, Platform::Chat);
        let runtime = McpRuntime::new();
        let outcome = attach_action(&runtime, &plan.actions[0], &BTreeMap::new(), Platform::Chat)
            .await
            .unwrap();
        if should_connect {
            assert!(matches!(outcome, AttachOutcome::Ready(_)));
            assert_eq!(
                runtime.tools("demo").await.unwrap().tools[0].name,
                "old_protocol_echo"
            );
        } else {
            assert!(matches!(outcome, AttachOutcome::Failed { .. }));
            assert_eq!(
                runtime.status("demo").await.unwrap().state,
                ConnectionState::Failed
            );
        }
        runtime.unregister("demo").await.unwrap();
    }
    shutdown.cancel();
    server.abort();
}

#[tokio::test]
async fn posthog_default_header_reaches_local_mcp_wire() {
    // Resolve the exact PostHog declaration, then remap only its URL to the
    // local fixture. No public PostHog endpoint or credential is contacted.
    let parsed = parse_import(
        ImportFormat::OpenCodeJsonc,
        br#"{"mcp":{"servers":{"demo":{"type":"remote","url":"https://mcp.posthog.com/mcp","codemode":true}}}}"#,
        ImportOrigin::Pasted,
    )
    .unwrap();
    let planned = plan(&parsed, DecisionKind::Create, Platform::Chat);
    let mut resolved = resolve_server(
        planned.actions[0].server.as_ref().unwrap(),
        &BTreeMap::new(),
        Platform::Chat,
    )
    .unwrap();
    assert_eq!(resolved.compatibility.codemode, Some(true));
    let observed = Arc::new(AtomicUsize::new(0));
    let observed_layer = observed.clone();
    let shutdown = CancellationToken::new();
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(true)
        .with_json_response(true)
        .with_sse_keep_alive(None)
        .with_cancellation_token(shutdown.clone());
    let service: StreamableHttpService<MockServer, LocalSessionManager> =
        StreamableHttpService::new(
            || Ok::<_, std::io::Error>(MockServer),
            Default::default(),
            config,
        );
    let router =
        axum::Router::new()
            .nest_service("/mcp", service)
            .layer(axum::middleware::from_fn(
                move |request: axum::extract::Request, next: axum::middleware::Next| {
                    let observed = observed_layer.clone();
                    async move {
                        if request
                            .headers()
                            .get("x-posthog-mcp-mode")
                            .and_then(|value| value.to_str().ok())
                            == Some("tools")
                        {
                            observed.fetch_add(1, Ordering::SeqCst);
                        }
                        next.run(request).await
                    }
                },
            ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let TransportSpec::StreamableHttp { url, headers } = &mut resolved.runtime.transport else {
        panic!("wrong transport")
    };
    assert_eq!(
        headers.get("x-posthog-mcp-mode").map(String::as_str),
        Some("tools")
    );
    *url = format!("http://{address}/mcp");
    let runtime = McpRuntime::new();
    runtime.register(resolved.runtime).await.unwrap();
    runtime.connect("demo").await.unwrap();
    assert!(observed.load(Ordering::SeqCst) > 0);
    assert_eq!(
        runtime.tools_for_model_step().await.services[0].tools[0].name,
        "remote_echo"
    );
    runtime.unregister("demo").await.unwrap();
    shutdown.cancel();
    server.abort();
}

#[tokio::test]
async fn codemode_is_preserved_but_never_filters_discovered_tools() {
    let (url, shutdown, server) = fixture().await;
    for (field, expected) in [
        ("", None),
        (",\"codemode\":false", Some(false)),
        (",\"codemode\":true", Some(true)),
    ] {
        let config = format!(
            r#"{{"mcp":{{"servers":{{"demo":{{"type":"remote","url":"{url}"{field}}}}}}}}}"#
        );
        let parsed = parse_import(
            ImportFormat::OpenCodeJsonc,
            config.as_bytes(),
            ImportOrigin::Pasted,
        )
        .unwrap();
        let plan = plan(&parsed, DecisionKind::Create, Platform::Chat);
        assert_eq!(
            plan.actions[0].server.as_ref().unwrap().runtime.codemode,
            expected
        );
        let runtime = McpRuntime::new();
        let result = attach_action(&runtime, &plan.actions[0], &BTreeMap::new(), Platform::Chat)
            .await
            .unwrap();
        assert!(matches!(result, AttachOutcome::Ready(_)));
        let catalog = runtime.tools_for_model_step().await;
        assert!(catalog.failures.is_empty());
        assert_eq!(catalog.services.len(), 1);
        assert_eq!(catalog.services[0].server_id, "demo");
        assert_eq!(catalog.services[0].tools.len(), 1);
        assert_eq!(catalog.services[0].tools[0].name, "remote_echo");
        runtime.unregister("demo").await.unwrap();
    }
    shutdown.cancel();
    server.abort();
}

#[tokio::test]
async fn selected_disabled_service_registers_without_connecting() {
    let parsed = parse_import(
        ImportFormat::OpenCodeJsonc,
        br#"{"mcp":{"servers":{"demo":{"type":"remote","url":"http://127.0.0.1:9/mcp","disabled":true}}}}"#,
        ImportOrigin::SelectedFile,
    )
    .unwrap();
    let plan = plan(&parsed, DecisionKind::Create, Platform::Chat);
    let runtime = McpRuntime::new();
    let outcome = attach_action(&runtime, &plan.actions[0], &BTreeMap::new(), Platform::Chat)
        .await
        .unwrap();
    assert!(
        matches!(outcome, AttachOutcome::Disabled(status) if status.state == ConnectionState::Disabled)
    );
    assert_eq!(
        runtime.status("demo").await.unwrap().state,
        ConnectionState::Disabled
    );
    runtime.unregister("demo").await.unwrap();
}

#[tokio::test]
async fn re_enabling_disabled_explicit_oauth_never_connects_as_plain_http() {
    // This local MCP fixture accepts requests without authentication. If the
    // disabled slot loses its OAuth requirement, set_enabled would reach Ready.
    let (url, shutdown, server) = fixture().await;
    let config = format!(
        r#"{{"mcp":{{"servers":{{"demo":{{"type":"remote","url":"{url}","disabled":true,"oauth":{{"client_id":"fixture-client"}}}}}}}}}}"#
    );
    let parsed = parse_import(
        ImportFormat::OpenCodeJsonc,
        config.as_bytes(),
        ImportOrigin::Pasted,
    )
    .unwrap();
    let plan = plan(&parsed, DecisionKind::Create, Platform::Chat);
    let runtime = McpRuntime::new();
    let outcome = attach_action(&runtime, &plan.actions[0], &BTreeMap::new(), Platform::Chat)
        .await
        .unwrap();
    assert!(matches!(outcome, AttachOutcome::Disabled(_)));
    assert_eq!(
        runtime.set_enabled("demo", true).await,
        Err(RuntimeError::AuthorizationRequired)
    );
    assert_eq!(
        runtime.status("demo").await.unwrap().state,
        ConnectionState::AuthorizationRequired
    );
    assert!(runtime.tools_for_model_step().await.services.is_empty());
    runtime.unregister("demo").await.unwrap();
    shutdown.cancel();
    server.abort();
}

#[tokio::test]
async fn configured_oauth_requires_explicit_authorization_and_preserves_fields() {
    let parsed = parse_import(
        ImportFormat::OpenCodeJsonc,
        br#"{"mcp":{"servers":{"demo":{"type":"remote","url":"https://example.invalid/mcp","oauth":{"client_id":"fixture-client","callback_port":42657,"scope":"read"}}}}}"#,
        ImportOrigin::Pasted,
    )
    .unwrap();
    let plan = plan(&parsed, DecisionKind::Create, Platform::Chat);
    let runtime = McpRuntime::new();
    let outcome = attach_action(&runtime, &plan.actions[0], &BTreeMap::new(), Platform::Chat)
        .await
        .unwrap();
    let AttachOutcome::NeedsAuth(request) = outcome else {
        panic!("expected needs_auth");
    };
    assert_eq!(request.service_id, "demo");
    assert!(request.enabled);
    assert_eq!(request.options.client_id.as_deref(), Some("fixture-client"));
    assert_eq!(
        request.options.redirect_uri.as_deref(),
        Some("http://127.0.0.1:42657/callback")
    );
    assert_eq!(request.options.scopes, ["read"]);
    assert_eq!(
        runtime.status("demo").await.err(),
        Some(RuntimeError::NotFound)
    );
}

#[tokio::test]
async fn unsupported_oauth_option_fails_before_registering() {
    let parsed = parse_import(
        ImportFormat::OpenCodeJsonc,
        br#"{"mcp":{"servers":{"demo":{"type":"remote","url":"https://example.invalid/mcp","oauth":{"client_secret":"fixture-only"}}}}}"#,
        ImportOrigin::Pasted,
    )
    .unwrap();
    let plan = plan(&parsed, DecisionKind::Create, Platform::Chat);
    let runtime = McpRuntime::new();
    assert!(matches!(
        attach_action(&runtime, &plan.actions[0], &BTreeMap::new(), Platform::Chat).await,
        Err(AttachError::Resolve(ResolveError::UnsupportedOAuthOption))
    ));
    assert_eq!(
        runtime.status("demo").await.err(),
        Some(RuntimeError::NotFound)
    );
}

#[tokio::test]
async fn replacement_is_rejected_until_authoritative_commit_exists() {
    let parsed = parse_import(
        ImportFormat::CodexToml,
        b"[mcp_servers.demo]\nurl = \"https://example.invalid/mcp\"\n",
        ImportOrigin::Pasted,
    )
    .unwrap();
    let server = plan(&parsed, DecisionKind::Create, Platform::Chat)
        .actions
        .remove(0)
        .server;
    let action = linden_mcp_import::PlannedAction {
        name: "demo".into(),
        decision: DecisionKind::Replace,
        server,
    };
    let runtime = McpRuntime::new();
    assert!(matches!(
        attach_action(&runtime, &action, &BTreeMap::new(), Platform::Chat).await,
        Err(AttachError::ReplacementRequiresCommit)
    ));
    assert_eq!(
        runtime.status("demo").await.err(),
        Some(RuntimeError::NotFound)
    );
}

#[cfg(feature = "desktop-stdio")]
#[tokio::test]
async fn selected_local_service_connects_only_with_desktop_capability() {
    let path = format!(
        "{}/tests/fixtures/simple_stdio.py",
        env!("CARGO_MANIFEST_DIR")
    );
    let config =
        format!(r#"{{"mcpServers":{{"demo":{{"command":"python3","args":["-u","{path}"]}}}}}}"#);
    let parsed = parse_import(
        ImportFormat::ClaudeJson,
        config.as_bytes(),
        ImportOrigin::SelectedFile,
    )
    .unwrap();
    let plan = plan(&parsed, DecisionKind::Create, Platform::Desktop);
    let runtime = McpRuntime::new();
    let outcome = attach_action(
        &runtime,
        &plan.actions[0],
        &BTreeMap::new(),
        Platform::Desktop,
    )
    .await
    .unwrap();
    assert!(matches!(outcome, AttachOutcome::Ready(status) if status.tool_count == 1));
    assert_eq!(
        runtime.tools("demo").await.unwrap().tools[0].name,
        "local_echo"
    );
    runtime.unregister("demo").await.unwrap();
}

#[tokio::test]
async fn unauthenticated_401_exposes_needs_auth_without_opening_a_browser() {
    use axum::{http::header::WWW_AUTHENTICATE, http::StatusCode, routing::any, Router};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            Router::new().route(
                "/mcp",
                any(|| async { (StatusCode::UNAUTHORIZED, [(WWW_AUTHENTICATE, "Bearer")]) }),
            ),
        )
        .await
        .unwrap();
    });
    let config = format!("[mcp_servers.demo]\nurl = \"http://{address}/mcp\"\n");
    let parsed = parse_import(
        ImportFormat::CodexToml,
        config.as_bytes(),
        ImportOrigin::Pasted,
    )
    .unwrap();
    let plan = plan(&parsed, DecisionKind::Create, Platform::Chat);
    let runtime = McpRuntime::new();
    let result = attach_action(&runtime, &plan.actions[0], &BTreeMap::new(), Platform::Chat)
        .await
        .unwrap();
    let AttachOutcome::NeedsAuth(auth) = result else {
        panic!("expected needs_auth");
    };
    assert_eq!(auth.service_id, "demo");
    assert_eq!(auth.options.resource_url, format!("http://{address}/mcp"));
    assert_eq!(
        runtime.status("demo").await.unwrap().state,
        ConnectionState::AuthorizationRequired
    );
    runtime.unregister("demo").await.unwrap();
    server.abort();
}
