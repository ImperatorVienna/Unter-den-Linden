use linden_mcp_tool_bridge::{McpToolBridge, ServiceAllowlist};
use linden_server::{router, ServerState};
use linden_session_store::SessionStore;
use reqwest::{Client, Method, StatusCode, Url};
use rmcp::{
    model::{ListToolsResult, ProtocolVersion, ServerCapabilities, ServerConfig, Tool},
    service::{RequestContext, RoleServer},
    transport::streamable_http_server::{
        session::local::LocalSessionManager, StreamableHttpServerConfig, StreamableHttpService,
    },
    ServerHandler,
};
use serde_json::{json, Value};
use std::future::Future;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tempfile::TempDir;
use tokio::net::TcpListener;

struct Host {
    _temp: TempDir,
    base: String,
    client: Client,
    server: tokio::task::JoinHandle<()>,
}

impl Host {
    fn url(&self, path: &str, directory: &std::path::Path) -> Url {
        let mut url = Url::parse(&format!("{}{path}", self.base)).unwrap();
        url.query_pairs_mut()
            .append_pair("location[directory]", &directory.to_string_lossy());
        url
    }

    async fn request(
        &self,
        method: Method,
        path: &str,
        directory: &std::path::Path,
        body: Option<Value>,
    ) -> reqwest::Response {
        let mut request = self
            .client
            .request(method, self.url(path, directory))
            .basic_auth("linden", Some("fixture-password"));
        if let Some(body) = body {
            request = request.json(&body);
        }
        request.send().await.unwrap()
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn host() -> Host {
    let temp = TempDir::new().unwrap();
    let store = SessionStore::open(temp.path().join("sessions.sqlite")).unwrap();
    let bridge = McpToolBridge::new(tokio::runtime::Handle::current());
    let state = ServerState::new(
        store,
        "fixture-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_mcp_registry(bridge, tokio::runtime::Handle::current(), |_| {
        ServiceAllowlist::default()
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router(state)).await.unwrap() });
    Host {
        _temp: temp,
        base,
        client: Client::new(),
        server,
    }
}

fn disabled_remote(url: &str) -> Value {
    json!({"config":{"type":"remote","url":url,"disabled":true,"codemode":true}})
}

#[tokio::test]
async fn old_host_routes_keep_location_status_and_no_content_semantics() {
    let host = host().await;
    let directory = host._temp.path().join("project");
    std::fs::create_dir_all(&directory).unwrap();
    let response = host
        .request(Method::GET, "/api/linden/mcp", &directory, None)
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let listed: Value = response.json().await.unwrap();
    assert_eq!(listed["data"], json!([]));
    assert_eq!(
        listed["location"]["directory"],
        json!(directory.to_string_lossy())
    );

    let response = host
        .request(
            Method::PUT,
            "/api/linden/mcp/example",
            &directory,
            Some(disabled_remote("http://127.0.0.1:9/mcp")),
        )
        .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = host
        .request(Method::GET, "/api/linden/mcp", &directory, None)
        .await;
    let listed: Value = response.json().await.unwrap();
    assert_eq!(listed["data"][0]["name"], "example");
    assert_eq!(listed["data"][0]["status"]["status"], "disabled");
    let integration = listed["data"][0]["integrationID"].as_str().unwrap();
    assert!(integration.starts_with("mcp_"));
    let response = host
        .request(
            Method::GET,
            &format!("/api/linden/integration/{integration}"),
            &directory,
            None,
        )
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let info: Value = response.json().await.unwrap();
    assert_eq!(info["data"]["methods"][0]["type"], "oauth");

    // Same-location configuration replacement must not silently keep the old URL.
    let response = host
        .request(
            Method::PUT,
            "/api/linden/mcp/example",
            &directory,
            Some(disabled_remote("http://127.0.0.1:10/mcp")),
        )
        .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = host
        .request(Method::DELETE, "/api/linden/mcp/example", &directory, None)
        .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = host
        .request(Method::GET, "/api/linden/mcp", &directory, None)
        .await;
    assert_eq!(response.json::<Value>().await.unwrap()["data"], json!([]));
    let response = host
        .request(Method::DELETE, "/api/linden/mcp/example", &directory, None)
        .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn reject_cross_directory_config_collision_oauth_and_credential_echo() {
    let host = host().await;
    let a = host._temp.path().join("a");
    let b = host._temp.path().join("b");
    std::fs::create_dir_all(&a).unwrap();
    std::fs::create_dir_all(&b).unwrap();
    let response = host
        .request(
            Method::PUT,
            "/api/linden/mcp/example",
            &a,
            Some(disabled_remote("http://127.0.0.1:9/mcp")),
        )
        .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = host
        .request(
            Method::PUT,
            "/api/linden/mcp/example",
            &b,
            Some(disabled_remote("http://127.0.0.1:10/mcp")),
        )
        .await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let response = host.request(Method::PUT, "/api/linden/mcp/secret", &a, Some(json!({"config":{"type":"remote","url":"http://127.0.0.1:9/mcp","headers":{"authorization":"Bearer never-echo-this"},"oauth":{"client_id":"never-echo-this"}}}))).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert!(!response.text().await.unwrap().contains("never-echo-this"));
    let response = host.request(Method::GET, "/api/linden/mcp", &a, None).await;
    assert_eq!(
        response.json::<Value>().await.unwrap()["data"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn built_in_registration_requires_literal_loopback_and_authorization() {
    let host = host().await;
    let directory = host._temp.path().join("project");
    std::fs::create_dir_all(&directory).unwrap();
    let response = host
        .client
        .put(host.url("/api/linden/mcp/linden_folder", &directory))
        .json(&disabled_remote("http://127.0.0.1:9/mcp"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let response = host
        .request(
            Method::PUT,
            "/api/linden/mcp/linden_folder",
            &directory,
            Some(disabled_remote("http://localhost:9/mcp")),
        )
        .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let response = host
        .request(
            Method::PUT,
            "/api/linden/mcp/linden_folder",
            &directory,
            Some(json!({"config":{"type":"remote","url":"http://127.0.0.1:9/mcp","disabled":true,"codemode":true,"timeout":{"startup":500,"catalog":1000,"execution":1500}}})),
        )
        .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = host.request(Method::PUT, "/api/linden/mcp/linden_speech", &directory,
        Some(json!({"config":{"type":"remote","url":"http://127.0.0.1:9/mcp","disabled":true,"oauth":false,"codemode":false,"timeout":{"execution":310000}}}))).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    // The former image-service name cannot enter the trusted legacy path.
    let response = host
        .request(
            Method::PUT,
            "/api/linden/mcp/linden_image",
            &directory,
            Some(disabled_remote("http://127.0.0.1:9/mcp")),
        )
        .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

// Local (stdio) MCP entries exist only with the `local-mcp` feature.
#[cfg(feature = "local-mcp")]
#[tokio::test]
async fn disabled_local_shape_is_accepted_without_spawning_and_relative_location_is_rejected() {
    let host = host().await;
    let directory = host._temp.path().join("project");
    std::fs::create_dir_all(&directory).unwrap();
    let response = host.request(Method::PUT, "/api/linden/mcp/local_sample", &directory,
        Some(json!({"config":{"type":"local","command":["/definitely/not/a/program","--flag"],"cwd":".","environment":{"FIXTURE":"value"},"disabled":true}}))).await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = host
        .request(Method::GET, "/api/linden/mcp", &directory, None)
        .await;
    assert_eq!(
        response.json::<Value>().await.unwrap()["data"],
        json!([{"name":"local_sample","status":{"status":"disabled"}}])
    );
    let relative = std::path::Path::new("project");
    let response = host
        .request(Method::GET, "/api/linden/mcp", relative, None)
        .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn connect_and_disconnect_report_actual_runtime_state() {
    let host = host().await;
    let directory = host._temp.path().join("project");
    std::fs::create_dir_all(&directory).unwrap();
    let response = host.request(Method::PUT, "/api/linden/mcp/example", &directory,
        Some(json!({"config":{"type":"remote","url":"http://127.0.0.1:9/mcp","disabled":true,"timeout":{"startup":500,"execution":500}}}))).await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = host
        .request(
            Method::POST,
            "/api/linden/mcp/example/connect",
            &directory,
            None,
        )
        .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = host
        .request(Method::GET, "/api/linden/mcp", &directory, None)
        .await;
    assert_eq!(
        response.json::<Value>().await.unwrap()["data"][0]["status"],
        json!({"status":"failed","error":"MCP connection failed"})
    );
    let response = host
        .request(
            Method::POST,
            "/api/linden/mcp/example/disconnect",
            &directory,
            None,
        )
        .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = host
        .request(Method::GET, "/api/linden/mcp", &directory, None)
        .await;
    assert_eq!(
        response.json::<Value>().await.unwrap()["data"][0]["status"],
        json!({"status":"disabled"})
    );
}

#[tokio::test]
async fn strict_modern_protocol_and_catalog_timeout_are_accepted_but_unknown_mode_fails_closed() {
    let host = host().await;
    let directory = host._temp.path().join("project");
    std::fs::create_dir_all(&directory).unwrap();
    let response = host.request(Method::PUT, "/api/linden/mcp/modern_sample", &directory,
        Some(json!({"config":{"type":"remote","url":"http://127.0.0.1:9/mcp","disabled":true,"protocol":"2026-07-28","timeout":{"execution":600000}}}))).await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = host
        .request(
            Method::DELETE,
            "/api/linden/mcp/modern_sample",
            &directory,
            None,
        )
        .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = host.request(Method::PUT, "/api/linden/mcp/modern_sample", &directory,
        Some(json!({"config":{"type":"remote","url":"http://127.0.0.1:9/mcp","disabled":true,"protocol":"2026-07-28","timeout":{"execution":600001}}}))).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let response = host.request(Method::PUT, "/api/linden/mcp/example", &directory,
        Some(json!({"config":{"type":"remote","url":"http://127.0.0.1:9/mcp","disabled":true,"protocol":"2025-11-25"}}))).await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let response = host.request(Method::PUT, "/api/linden/mcp/example", &directory,
        Some(json!({"config":{"type":"remote","url":"http://127.0.0.1:9/mcp","disabled":true,"timeout":{"startup":500,"catalog":1000,"execution":1500}}}))).await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = host
        .request(Method::GET, "/api/linden/mcp", &directory, None)
        .await;
    assert_eq!(
        response.json::<Value>().await.unwrap()["data"][0]["status"]["status"],
        "disabled"
    );
}

#[derive(Clone)]
struct ProtocolFixture {
    version: ProtocolVersion,
    listed: Arc<AtomicUsize>,
}

impl ServerHandler for ProtocolFixture {
    fn get_info(&self) -> ServerConfig {
        let mut config = ServerConfig::new(ServerCapabilities::builder().enable_tools().build());
        config.protocol_version = self.version.clone();
        config
    }

    async fn list_tools(
        &self,
        _request: Option<rmcp::model::PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        self.listed.fetch_add(1, Ordering::SeqCst);
        Ok(ListToolsResult::with_all_items(vec![Tool::new(
            "echo",
            "Fixture protocol tool",
            std::sync::Arc::new(Default::default()),
        )]))
    }
}

#[derive(Clone, Default)]
struct LegacyOnlyFixture;

impl ServerHandler for LegacyOnlyFixture {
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
            "legacy_echo",
            "Fixture legacy tool",
            Arc::new(Default::default()),
        )]))
    }
}

async fn legacy_service() -> (String, tokio::task::JoinHandle<()>) {
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(true)
        .with_json_response(true)
        .with_sse_keep_alive(None);
    let service: StreamableHttpService<LegacyOnlyFixture, LocalSessionManager> =
        StreamableHttpService::new(
            || Ok::<_, std::io::Error>(LegacyOnlyFixture),
            Default::default(),
            config,
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, axum::Router::new().nest_service("/mcp", service))
            .await
            .unwrap();
    });
    (url, server)
}

async fn protocol_service(
    version: ProtocolVersion,
) -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let listed = Arc::new(AtomicUsize::new(0));
    let fixture = ProtocolFixture {
        version,
        listed: listed.clone(),
    };
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(true)
        .with_json_response(true)
        .with_sse_keep_alive(None);
    let service: StreamableHttpService<ProtocolFixture, LocalSessionManager> =
        StreamableHttpService::new(
            move || Ok::<_, std::io::Error>(fixture.clone()),
            Default::default(),
            config,
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, axum::Router::new().nest_service("/mcp", service))
            .await
            .unwrap();
    });
    (url, listed, server)
}

#[tokio::test]
async fn strict_protocol_connects_without_legacy_fallback() {
    let host = host().await;
    let directory = host._temp.path().join("project");
    std::fs::create_dir_all(&directory).unwrap();
    let (modern_url, modern_listed, modern_server) =
        protocol_service(ProtocolVersion::V_2026_07_28).await;
    let response = host.request(Method::PUT, "/api/linden/mcp/modern_sample", &directory,
        Some(json!({"config":{"type":"remote","url":modern_url,"protocol":"2026-07-28","timeout":{"execution":300000}}}))).await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = host
        .request(Method::GET, "/api/linden/mcp", &directory, None)
        .await;
    let listed: Value = response.json().await.unwrap();
    assert_eq!(listed["data"][0]["name"], "modern_sample");
    assert_eq!(listed["data"][0]["status"]["status"], "connected");
    assert!(modern_listed.load(Ordering::SeqCst) >= 1);

    let (old_url, old_server) = legacy_service().await;
    let response = host
        .request(
            Method::PUT,
            "/api/linden/mcp/linden_speech",
            &directory,
            Some(json!({"config":{"type":"remote","url":old_url,"protocol":"2026-07-28"}})),
        )
        .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let response = host
        .request(
            Method::PUT,
            "/api/linden/mcp/linden-speech",
            &directory,
            Some(json!({"config":{"type":"remote","url":old_url,"protocol":"2026-07-28"}})),
        )
        .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = host
        .request(Method::GET, "/api/linden/mcp", &directory, None)
        .await;
    let listed: Value = response.json().await.unwrap();
    let entries = listed["data"].as_array().unwrap();
    let ordinary_speech = entries
        .iter()
        .find(|entry| entry["name"] == "linden-speech")
        .unwrap();
    assert_eq!(ordinary_speech["status"]["status"], "failed");
    // The same endpoint is valid in auto mode: the strict registration failed
    // because it cannot use 2026-07-28, not because the service is unreachable.
    let response = host
        .request(
            Method::PUT,
            "/api/linden/mcp/example",
            &directory,
            Some(json!({"config":{"type":"remote","url":old_url,"protocol":"auto"}})),
        )
        .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let response = host
        .request(Method::GET, "/api/linden/mcp", &directory, None)
        .await;
    let listed: Value = response.json().await.unwrap();
    let auto = listed["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["name"] == "example")
        .unwrap()
        .clone();
    assert_eq!(auto["status"]["status"], "connected");
    modern_server.abort();
    old_server.abort();
}
