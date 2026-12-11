use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::Router;
use base64::Engine;
use linden_mcp_runtime::{ServerSpec, TransportSpec};
use linden_mcp_tool_bridge::McpToolBridge;
use linden_server::{router, ServerState};
use linden_session_store::SessionStore;
use rmcp::{
    model::{
        ElicitRequestParams, ElicitationAction, ElicitationSchema, ListToolsResult,
        ProtocolVersion, ServerCapabilities, ServerConfig,
    },
    service::{Peer, RequestContext, RoleServer},
    transport::streamable_http_server::{
        session::local::LocalSessionManager, StreamableHttpServerConfig, StreamableHttpService,
    },
    ServerHandler,
};
use serde_json::{json, Value};
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tower::ServiceExt;

#[derive(Clone, Default)]
struct FakeMcp {
    peer: Arc<Mutex<Option<Peer<RoleServer>>>>,
}

impl ServerHandler for FakeMcp {
    fn supported_protocol_versions(&self) -> Cow<'static, [ProtocolVersion]> {
        Cow::Owned(vec![ProtocolVersion::V_2025_11_25])
    }

    async fn discover(
        &self,
        _context: RequestContext<RoleServer>,
    ) -> Result<rmcp::model::DiscoverResult, rmcp::ErrorData> {
        Err(rmcp::ErrorData::method_not_found::<
            rmcp::model::DiscoverRequestMethod,
        >())
    }

    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_protocol_version(ProtocolVersion::V_2025_11_25)
    }

    async fn list_tools(
        &self,
        _request: Option<rmcp::model::PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        *self.peer.lock().await = Some(context.peer);
        Ok(ListToolsResult::with_all_items(Vec::new()))
    }
}

async fn setup() -> (
    TempDir,
    Router,
    McpToolBridge,
    FakeMcp,
    tokio::task::JoinHandle<()>,
) {
    let temp = tempfile::tempdir().unwrap();
    let fake = FakeMcp::default();
    let handler = fake.clone();
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(true)
        .with_json_response(true)
        .with_sse_keep_alive(None);
    let service: StreamableHttpService<FakeMcp, LocalSessionManager> = StreamableHttpService::new(
        move || Ok::<_, std::io::Error>(handler.clone()),
        Default::default(),
        config,
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, Router::new().nest_service("/mcp", service))
            .await
            .unwrap();
    });
    let bridge = McpToolBridge::new(tokio::runtime::Handle::current());
    let spec = ServerSpec::new(
        "ordinary_service",
        TransportSpec::StreamableHttp {
            url: format!("http://{address}/mcp"),
            headers: BTreeMap::new(),
        },
    );
    bridge.runtime().register(spec).await.unwrap();
    bridge.runtime().connect("ordinary_service").await.unwrap();
    let app = router(
        ServerState::new(
            SessionStore::open(temp.path().join("sessions.sqlite")).unwrap(),
            "fixture-only".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap()
        .with_mcp_bridge(bridge.clone(), tokio::runtime::Handle::current()),
    );
    (temp, app, bridge, fake, server)
}

fn request(method: Method, path: &str, body: Option<Value>, auth: bool) -> Request<Body> {
    let mut builder = Request::builder().method(method).uri(path);
    if auth {
        let credential = base64::engine::general_purpose::STANDARD.encode("linden:fixture-only");
        builder = builder.header(header::AUTHORIZATION, format!("Basic {credential}"));
    }
    let body = if let Some(value) = body {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
        Body::from(value.to_string())
    } else {
        Body::empty()
    };
    builder.body(body).unwrap()
}

async fn send(app: &Router, req: Request<Body>) -> (StatusCode, Value) {
    let response = app.clone().oneshot(req).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, body)
}

async fn start_form(
    fake: &FakeMcp,
    app: &Router,
) -> (
    String,
    tokio::task::JoinHandle<Result<rmcp::model::ElicitResult, rmcp::service::ServiceError>>,
) {
    let peer = fake.peer.lock().await.clone().unwrap();
    let requested_schema: ElicitationSchema = serde_json::from_value(json!({
        "type":"object",
        "properties":{
            "name":{"type":"string","minLength":2,"maxLength":16},
            "agree":{"type":"boolean"}
        },
        "required":["name","agree"]
    }))
    .unwrap();
    let mut task = tokio::spawn(async move {
        peer.create_elicitation(ElicitRequestParams::FormElicitationParams {
            meta: None,
            message: "Enter a name".into(),
            requested_schema,
        })
        .await
    });
    let id = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let (status, body) =
                send(app, request(Method::GET, "/api/linden/form", None, true)).await;
            assert_eq!(status, StatusCode::OK, "{body}");
            if let Some(id) = body["data"][0]["id"].as_str() {
                break id.to_owned();
            }
            if task.is_finished() {
                panic!("MCP request ended: {:?}", (&mut task).await);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "no form appeared; MCP task finished: {}",
            task.is_finished()
        )
    });
    (id, task)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_mcp_form_auth_validation_and_single_settlement() {
    let (_temp, app, bridge, fake, server) = setup().await;
    let (id, task) = start_form(&fake, &app).await;
    let detail = format!("/api/linden/form/{id}");
    let reply = format!("{detail}/reply");
    let (status, _) = send(&app, request(Method::GET, "/api/linden/form", None, false)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, body) = send(&app, request(Method::GET, &detail, None, true)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["sessionID"], "global");
    assert_eq!(body["data"]["metadata"]["kind"], "mcp-elicitation");
    assert_eq!(body["data"]["metadata"]["server"], "ordinary_service");
    assert_eq!(
        body["data"]["title"],
        "ordinary_service is requesting input"
    );
    assert_eq!(body["data"]["state"]["status"], "pending");
    assert!(!body.to_string().contains("requestState"));
    let (status, global_list) =
        send(&app, request(Method::GET, "/api/linden/form", None, true)).await;
    assert_eq!(status, StatusCode::OK, "{global_list}");
    let (status, public_list) =
        send(&app, request(Method::GET, "/api/linden/form", None, true)).await;
    assert_eq!(status, StatusCode::OK, "{public_list}");
    assert_eq!(global_list, public_list);
    assert_eq!(public_list["data"][0]["id"], id);
    let (status, _) = send(
        &app,
        request(
            Method::GET,
            &format!("/api/linden/session/ses_other/form/{id}"),
            None,
            true,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    for answer in [
        json!({"name":"A","agree":true}),
        json!({"name":"Ada","agree":1}),
        json!({"name":"Ada","agree":true,"extra":"no"}),
        json!({"name":"x".repeat(33_000),"agree":true}),
    ] {
        let (status, body) = send(
            &app,
            request(Method::POST, &reply, Some(json!({"answer":answer})), true),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    }
    let (status, body) = send(
        &app,
        request(
            Method::POST,
            &reply,
            Some(json!({"answer":{"name":"Ada","agree":true}})),
            true,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    let result = tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(result.action, ElicitationAction::Accept);
    assert_eq!(result.content, Some(json!({"name":"Ada","agree":true})));
    let (status, body) = send(&app, request(Method::GET, "/api/linden/form", None, true)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"], json!([]));
    let (status, body) = send(&app, request(Method::GET, &detail, None, true)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["state"]["status"], "answered");
    let (status, _) = send(
        &app,
        request(
            Method::POST,
            &reply,
            Some(json!({"answer":{"name":"Bob","agree":true}})),
            true,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (id, task) = start_form(&fake, &app).await;
    let detail = format!("/api/linden/form/{id}");
    let (status, _) = send(&app, request(Method::DELETE, &detail, None, true)).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let result = tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(result.action, ElicitationAction::Cancel);
    let (status, _) = send(&app, request(Method::DELETE, &detail, None, true)).await;
    assert_eq!(status, StatusCode::CONFLICT);
    bridge
        .runtime()
        .unregister("ordinary_service")
        .await
        .unwrap();
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connection_loss_and_restart_never_leave_answerable_pending_form() {
    let (temp, app, bridge, fake, server) = setup().await;
    let (id, task) = start_form(&fake, &app).await;
    bridge
        .runtime()
        .set_enabled("ordinary_service", false)
        .await
        .unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(3), task).await;
    let detail = format!("/api/linden/form/{id}");
    let (status, body) = send(&app, request(Method::GET, &detail, None, true)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["state"]["status"], "cancelled");
    let (status, body) = send(&app, request(Method::GET, "/api/linden/form", None, true)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"], json!([]));
    let (status, _) = send(
        &app,
        request(
            Method::POST,
            &format!("{detail}/reply"),
            Some(json!({"answer":{"name":"Ada","agree":true}})),
            true,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let restarted = router(
        ServerState::new(
            SessionStore::open(temp.path().join("sessions.sqlite")).unwrap(),
            "fixture-only".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap(),
    );
    let (status, body) = send(
        &restarted,
        request(Method::GET, "/api/linden/form", None, true),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"], json!([]));
    let (status, _) = send(&restarted, request(Method::GET, &detail, None, true)).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    server.abort();
}
