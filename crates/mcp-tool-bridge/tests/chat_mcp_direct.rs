//! Exercises the chat-only MCP path with local MCP and model fixtures: import,
//! attach, connect, discover, normalize, and send direct tools without desktop
//! or code mode.

use axum::body::Body;
use axum::http::{header, HeaderMap};
use axum::routing::post;
use axum::{Json, Router};
use linden_mcp_config::{attach_action, AttachOutcome};
use linden_mcp_import::{
    parse_import, plan_import, preview_import, CurrentSnapshot, DecisionKind, Destination,
    ImportDecision, ImportFormat, ImportOrigin, Platform,
};
use linden_mcp_runtime::normalize_model_tool_name;
use linden_mcp_tool_bridge::McpToolBridge;
use linden_model_http::GatewayModelClient;
use linden_protocol::{ContentPart, Message, Role, TextProtocol, ToolDefinition, TurnRequest};
use rmcp::{
    model::{ListToolsResult, ServerCapabilities, ServerConfig, Tool},
    service::{RequestContext, RoleServer},
    transport::streamable_http_server::{
        session::local::LocalSessionManager, StreamableHttpServerConfig, StreamableHttpService,
    },
    ServerHandler,
};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use tokio_util::sync::CancellationToken;

struct FixtureMcp;

impl ServerHandler for FixtureMcp {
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
            "Local fixture echo",
            Arc::new(Default::default()),
        )]))
    }
}

async fn fake_mcp() -> (String, CancellationToken, tokio::task::JoinHandle<()>) {
    let shutdown = CancellationToken::new();
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(true)
        .with_json_response(true)
        .with_sse_keep_alive(None)
        .with_cancellation_token(shutdown.clone());
    let service: StreamableHttpService<FixtureMcp, LocalSessionManager> =
        StreamableHttpService::new(
            || Ok::<_, std::io::Error>(FixtureMcp),
            Default::default(),
            config,
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(listener, Router::new().nest_service("/mcp", service))
            .await
            .unwrap();
    });
    (url, shutdown, task)
}

async fn fake_model() -> (String, Arc<Mutex<Vec<Value>>>, tokio::task::JoinHandle<()>) {
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let requests = recorded.clone();
    let router = Router::new().route(
        "/v1/chat/completions",
        post(move |headers: HeaderMap, Json(request): Json<Value>| {
            let requests = requests.clone();
            async move {
                assert_eq!(headers[header::AUTHORIZATION], "Bearer fixture-bearer");
                requests.lock().unwrap().push(request);
                (
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    Body::from(concat!(
                        "data: {\"choices\":[{\"delta\":{\"content\":\"ready\"},\"finish_reason\":\"stop\"}]}\n\n",
                        "data: [DONE]\n\n"
                    )),
                )
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (origin, recorded, task)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn chat_sends_all_codemode_variants_as_direct_model_tools() {
    let (mcp_url, shutdown, mcp_task) = fake_mcp().await;
    let source = format!(
        r#"{{"mcp":{{"servers":{{"mode_default":{{"type":"remote","url":"{mcp_url}"}},"mode_true":{{"type":"remote","url":"{mcp_url}","codemode":true}},"mode_false":{{"type":"remote","url":"{mcp_url}","codemode":false}}}}}}}}"#
    );
    let parsed = parse_import(
        ImportFormat::OpenCodeJsonc,
        source.as_bytes(),
        ImportOrigin::Pasted,
    )
    .unwrap();
    let snapshot = CurrentSnapshot::default();
    let destination = Destination::Account {
        profile_id: "fixture-profile".into(),
    };
    let preview = preview_import(&parsed, &snapshot, &destination, Platform::Chat);
    let decisions = preview
        .entries
        .iter()
        .map(|entry| ImportDecision {
            name: entry.name.clone(),
            kind: DecisionKind::Create,
        })
        .collect::<Vec<_>>();
    let plan = plan_import(
        &parsed,
        &decisions,
        preview.expected_revision,
        &snapshot,
        &destination,
        Platform::Chat,
    )
    .unwrap();
    let configured = plan
        .actions
        .iter()
        .map(|action| {
            (
                action.name.as_str(),
                action.server.as_ref().unwrap().runtime.codemode,
            )
        })
        .collect::<BTreeMap<_, _>>();
    assert_eq!(configured["mode_default"], None);
    assert_eq!(configured["mode_true"], Some(true));
    assert_eq!(configured["mode_false"], Some(false));

    let bridge = McpToolBridge::new(tokio::runtime::Handle::current());
    for action in &plan.actions {
        assert!(matches!(
            attach_action(
                bridge.runtime().as_ref(),
                action,
                &BTreeMap::new(),
                Platform::Chat
            )
            .await
            .unwrap(),
            AttachOutcome::Ready(_)
        ));
    }
    let catalog = bridge.tools_for_model_step().await;
    assert!(catalog.failures.is_empty());
    assert_eq!(catalog.services.len(), 3);
    let definitions = catalog
        .services
        .iter()
        .flat_map(|service| {
            service.tools.iter().map(|tool| ToolDefinition {
                name: normalize_model_tool_name(&service.server_id, &tool.name).unwrap(),
                description: tool.description.clone().unwrap_or_default(),
                input_schema: tool.input_schema.clone(),
            })
        })
        .collect::<Vec<_>>();
    let names = definitions
        .iter()
        .map(|definition| definition.name.clone())
        .collect::<BTreeSet<_>>();
    assert_eq!(
        names,
        ["mode_default_echo", "mode_false_echo", "mode_true_echo"]
            .into_iter()
            .map(str::to_owned)
            .collect::<BTreeSet<_>>()
    );

    let (origin, recorded, model_task) = fake_model().await;
    let client = GatewayModelClient::new(&origin, "fixture-bearer").unwrap();
    let mut request = TurnRequest::new("fixture-model");
    request.messages.push(Message {
        role: Role::User,
        content: vec![ContentPart::Text("hello".into())],
    });
    request.tools = definitions;
    let output = client
        .stream_step(
            TextProtocol::ChatCompletions,
            &request,
            &CancellationToken::new(),
            |_| {},
        )
        .await
        .unwrap();
    assert_eq!(output.finish_reason.as_deref(), Some("stop"));
    let received = recorded.lock().unwrap().clone();
    assert_eq!(received.len(), 1);
    let wire_names = received[0]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["function"]["name"].as_str().unwrap().to_owned())
        .collect::<BTreeSet<_>>();
    assert_eq!(wire_names, names);
    assert!(!received[0].to_string().contains("\"execute\""));
    assert!(!received[0].to_string().contains("\"search\""));

    for service in ["mode_default", "mode_true", "mode_false"] {
        bridge.runtime().unregister(service).await.unwrap();
    }
    shutdown.cancel();
    mcp_task.abort();
    model_task.abort();
}
