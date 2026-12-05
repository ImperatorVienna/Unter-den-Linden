use std::{
    collections::{BTreeMap, HashMap},
    io::Write,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex as StdMutex,
    },
    time::Duration,
};

use axum::{
    extract::{Form, State},
    http::{header::AUTHORIZATION, StatusCode},
    middleware::{from_fn, Next},
    response::IntoResponse,
    routing::{any, get, post},
    Json, Router,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use linden_mcp_runtime::oauth::{
    authorize_with_browser, authorize_with_browser_cancellable, restore_authorization,
    BrowserFuture, BrowserLauncher, OAuthError, OAuthOptions, SharedOAuthCredentials,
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
    transport::{
        auth::CredentialStore,
        streamable_http_server::{
            session::local::LocalSessionManager, StreamableHttpServerConfig, StreamableHttpService,
        },
    },
    ServerHandler,
};
use sha2::{Digest, Sha256};
use tokio::sync::{oneshot, Mutex};
use tokio_util::sync::CancellationToken;
use url::Url;

#[derive(Default)]
struct ServerData {
    origin: String,
    token_requests: Mutex<Vec<HashMap<String, String>>>,
    registrations: AtomicUsize,
    reject_exchange: bool,
    test_token_override: Option<&'static str>,
}

async fn metadata(State(data): State<Arc<ServerData>>) -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "issuer": data.origin,
        "authorization_endpoint": format!("{}/authorize", data.origin),
        "token_endpoint": format!("{}/token", data.origin),
        "response_types_supported": ["code"],
        "code_challenge_methods_supported": ["S256"],
        "scopes_supported": ["mcp:tools", "offline_access"],
        "authorization_response_iss_parameter_supported": true,
        "registration_endpoint": format!("{}/register", data.origin),
        "client_id_metadata_document_supported": true,
    }))
}

async fn protected_resource(State(data): State<Arc<ServerData>>) -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "resource": format!("{}/mcp", data.origin),
        "authorization_servers": [data.origin],
    }))
}

async fn register(
    State(data): State<Arc<ServerData>>,
    Json(_request): Json<serde_json::Value>,
) -> Json<serde_json::Value> {
    data.registrations.fetch_add(1, Ordering::SeqCst);
    Json(serde_json::json!({"client_id": "registered", "redirect_uris": []}))
}

async fn token(
    State(data): State<Arc<ServerData>>,
    Form(fields): Form<HashMap<String, String>>,
) -> (StatusCode, Json<serde_json::Value>) {
    let grant = fields.get("grant_type").cloned().unwrap_or_default();
    data.token_requests.lock().await.push(fields);
    if data.reject_exchange && grant == "authorization_code" {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error":"invalid_grant"})),
        );
    }
    if grant == "refresh_token" {
        return (
            StatusCode::OK,
            Json(serde_json::json!({
                "access_token":"second", "token_type":"Bearer",
                "refresh_token":"refresh-new", "expires_in":3600
            })),
        );
    }
    let access_token = data.test_token_override.unwrap_or("first");
    let refresh_token = if data.test_token_override.is_some() {
        "mock-refresh-secret-never-log-8c3c"
    } else {
        "refresh-old"
    };
    (
        StatusCode::OK,
        Json(serde_json::json!({
            "access_token":access_token, "token_type":"Bearer",
            "refresh_token":refresh_token, "expires_in":3600
        })),
    )
}

async fn mock_server(reject_exchange: bool) -> (Arc<ServerData>, tokio::task::JoinHandle<()>) {
    mock_server_with_token(reject_exchange, None).await
}

async fn mock_server_with_token(
    reject_exchange: bool,
    test_token_override: Option<&'static str>,
) -> (Arc<ServerData>, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let data = Arc::new(ServerData {
        origin,
        token_requests: Mutex::new(Vec::new()),
        registrations: AtomicUsize::new(0),
        reject_exchange,
        test_token_override,
    });
    let router = Router::new()
        .route(
            "/.well-known/oauth-protected-resource/mcp",
            get(protected_resource),
        )
        .route(
            "/.well-known/oauth-protected-resource",
            get(protected_resource),
        )
        .route("/.well-known/oauth-authorization-server", get(metadata))
        .route("/.well-known/oauth-authorization-server/mcp", get(metadata))
        .route("/token", post(token))
        .route("/register", post(register))
        .route("/mcp", any(|| async { StatusCode::UNAUTHORIZED }))
        .with_state(data.clone());
    let task = tokio::spawn(async { axum::serve(listener, router).await.unwrap() });
    (data, task)
}

#[derive(Default)]
struct BrowserData {
    challenge: Mutex<Option<String>>,
    authorization_url: Mutex<Option<String>>,
    wrong_status: Mutex<Option<StatusCode>>,
    wrong_issuer_status: Mutex<Option<StatusCode>>,
    success_status: Mutex<Option<StatusCode>>,
    duplicate_status: Mutex<Option<StatusCode>>,
    page: Mutex<Option<String>>,
}

struct MockBrowser(Arc<BrowserData>);

impl BrowserLauncher for MockBrowser {
    fn open<'a>(&'a self, authorization_url: &'a str) -> BrowserFuture<'a> {
        Box::pin(async move {
            let url = Url::parse(authorization_url).map_err(|_| OAuthError::BrowserOpenFailed)?;
            let pairs = url.query_pairs().into_owned().collect::<HashMap<_, _>>();
            let challenge = pairs.get("code_challenge").cloned().unwrap();
            assert_eq!(
                pairs.get("code_challenge_method").map(String::as_str),
                Some("S256")
            );
            *self.0.challenge.lock().await = Some(challenge);
            let redirect = pairs.get("redirect_uri").unwrap();
            let mut wrong = Url::parse(redirect).unwrap();
            wrong
                .query_pairs_mut()
                .append_pair("code", "accepted")
                .append_pair("state", "wrong");
            let client = reqwest::Client::new();
            let response = client.get(wrong).send().await.unwrap();
            *self.0.wrong_status.lock().await = Some(response.status());
            let mut wrong_issuer = Url::parse(redirect).unwrap();
            wrong_issuer
                .query_pairs_mut()
                .append_pair("code", "accepted")
                .append_pair("state", pairs.get("state").unwrap())
                .append_pair("iss", "https://imposter.example");
            let response = client.get(wrong_issuer).send().await.unwrap();
            *self.0.wrong_issuer_status.lock().await = Some(response.status());
            let mut callback = Url::parse(redirect).unwrap();
            callback
                .query_pairs_mut()
                .append_pair("code", "accepted")
                .append_pair("state", pairs.get("state").unwrap())
                .append_pair("iss", url.origin().ascii_serialization().as_str());
            let response = client.get(callback.clone()).send().await.unwrap();
            *self.0.success_status.lock().await = Some(response.status());
            *self.0.page.lock().await = Some(response.text().await.unwrap());
            let duplicate = client.get(callback).send().await.unwrap();
            *self.0.duplicate_status.lock().await = Some(duplicate.status());
            Ok(())
        })
    }
}

fn options(resource: &str) -> OAuthOptions {
    let mut options = OAuthOptions::new(resource);
    options.client_id = Some("test-client".into());
    options.scopes = vec!["mcp:tools".into()];
    options.timeout = Duration::from_secs(5);
    options
}

#[derive(Clone)]
struct CaptureWriter(Arc<StdMutex<Vec<u8>>>);

impl Write for CaptureWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn sdk_debug_logs_do_not_expose_oauth_code_token_or_authorization_url() {
    // This global subscriber also sees the callback server task. A subscriber
    // set only on the test future would miss rmcp's SDK logs in that task.
    let captured = Arc::new(StdMutex::new(Vec::new()));
    let writer = CaptureWriter(captured.clone());
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    tracing::subscriber::set_global_default(subscriber).unwrap();
    tracing::debug!(target: "linden_mcp_runtime::oauth_test", "oauth-log-probe");

    const ACCESS_SECRET: &str = "mock-access-secret-never-log-6bd4";
    const CALLBACK_SECRET: &str = "mock-callback-secret-never-log-9247";
    let (server, task) = mock_server_with_token(false, Some(ACCESS_SECRET)).await;
    let browser_data = Arc::new(BrowserData::default());
    let browser = SecretBrowser {
        data: browser_data.clone(),
        code: CALLBACK_SECRET,
    };
    let grant = authorize_with_browser(
        options(&format!("{}/mcp", server.origin)),
        SharedOAuthCredentials::new(),
        &browser,
    )
    .await
    .unwrap();
    assert_eq!(grant.access_token().await.unwrap(), ACCESS_SECRET);
    let authorization_url = browser_data.authorization_url.lock().await.clone().unwrap();
    let state = Url::parse(&authorization_url)
        .unwrap()
        .query_pairs()
        .find(|(key, _)| key == "state")
        .unwrap()
        .1
        .into_owned();
    let logs = String::from_utf8(captured.lock().unwrap().clone()).unwrap();
    assert!(logs.contains("oauth-log-probe"));
    assert!(!logs.contains(CALLBACK_SECRET));
    assert!(!logs.contains(ACCESS_SECRET));
    assert!(!logs.contains("mock-refresh-secret-never-log-8c3c"));
    assert!(!logs.contains(&authorization_url));
    assert!(!logs.contains(&state));
    task.abort();
}

struct SecretBrowser {
    data: Arc<BrowserData>,
    code: &'static str,
}

impl BrowserLauncher for SecretBrowser {
    fn open<'a>(&'a self, authorization_url: &'a str) -> BrowserFuture<'a> {
        Box::pin(async move {
            *self.data.authorization_url.lock().await = Some(authorization_url.to_string());
            let url = Url::parse(authorization_url).map_err(|_| OAuthError::BrowserOpenFailed)?;
            let pairs = url.query_pairs().into_owned().collect::<HashMap<_, _>>();
            let mut callback = Url::parse(pairs.get("redirect_uri").unwrap()).unwrap();
            callback
                .query_pairs_mut()
                .append_pair("code", self.code)
                .append_pair("state", pairs.get("state").unwrap())
                .append_pair("iss", url.origin().ascii_serialization().as_str());
            let response = reqwest::Client::new().get(callback).send().await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            Ok(())
        })
    }
}

#[tokio::test]
async fn browser_callback_checks_state_pkce_and_refreshes_persisted_grant() {
    let (server, task) = mock_server(false).await;
    let store = SharedOAuthCredentials::new();
    let browser_data = Arc::new(BrowserData::default());
    let browser = MockBrowser(browser_data.clone());
    let resource = format!("{}/mcp?dial=query", server.origin);
    let auth = authorize_with_browser(options(&resource), store.clone(), &browser)
        .await
        .unwrap();
    assert_eq!(
        *browser_data.wrong_status.lock().await,
        Some(StatusCode::BAD_REQUEST)
    );
    assert_eq!(
        *browser_data.wrong_issuer_status.lock().await,
        Some(StatusCode::BAD_REQUEST)
    );
    assert_eq!(
        *browser_data.success_status.lock().await,
        Some(StatusCode::OK)
    );
    assert_eq!(
        *browser_data.duplicate_status.lock().await,
        Some(StatusCode::CONFLICT)
    );
    assert!(browser_data
        .page
        .lock()
        .await
        .as_deref()
        .unwrap()
        .contains("Authorization successful"));
    assert_eq!(auth.access_token().await.unwrap(), "first");
    assert_eq!(server.registrations.load(Ordering::SeqCst), 0);
    let requests = server.token_requests.lock().await;
    assert_eq!(requests.len(), 1);
    let first = &requests[0];
    assert_eq!(
        first.get("grant_type").map(String::as_str),
        Some("authorization_code")
    );
    assert_eq!(
        first.get("resource"),
        Some(&format!("{}/mcp", server.origin))
    );
    let verifier = first.get("code_verifier").unwrap();
    let derived = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
    assert_eq!(Some(&derived), browser_data.challenge.lock().await.as_ref());
    drop(requests);

    let mut row = store.load().await.unwrap().unwrap();
    row.token_received_at = Some(0);
    store.save(row).await.unwrap();
    assert_eq!(auth.access_token().await.unwrap(), "second");
    assert_eq!(auth.access_token().await.unwrap(), "second");
    let requests = server.token_requests.lock().await;
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[1].get("grant_type").map(String::as_str),
        Some("refresh_token")
    );
    assert_eq!(
        requests[1].get("refresh_token").map(String::as_str),
        Some("refresh-old")
    );
    drop(requests);
    let restored = restore_authorization(&resource, store).await.unwrap();
    assert_eq!(restored.access_token().await.unwrap(), "second");
    task.abort();
}

#[tokio::test]
async fn failed_exchange_is_not_displayed_as_success_or_persisted() {
    let (server, task) = mock_server(true).await;
    let store = SharedOAuthCredentials::new();
    let browser_data = Arc::new(BrowserData::default());
    let browser = MockBrowser(browser_data.clone());
    let result = authorize_with_browser(
        options(&format!("{}/mcp", server.origin)),
        store.clone(),
        &browser,
    )
    .await;
    assert!(matches!(result, Err(OAuthError::ExchangeFailed)));
    assert_eq!(
        *browser_data.success_status.lock().await,
        Some(StatusCode::BAD_REQUEST)
    );
    let page = browser_data.page.lock().await.clone().unwrap();
    assert!(page.contains("Authorization failed"));
    assert!(!page.contains("accepted"));
    assert!(store.load().await.unwrap().is_none());
    task.abort();
}

#[tokio::test]
async fn chooses_cimd_then_dynamic_registration_when_no_client_id() {
    let (server, task) = mock_server(false).await;
    let resource = format!("{}/mcp", server.origin);
    let mut metadata_client = options(&resource);
    metadata_client.client_id = None;
    metadata_client.client_metadata_url =
        Some("https://linden.example/client-metadata.json".into());
    let browser = MockBrowser(Arc::new(BrowserData::default()));
    authorize_with_browser(metadata_client, SharedOAuthCredentials::new(), &browser)
        .await
        .unwrap();
    assert_eq!(server.registrations.load(Ordering::SeqCst), 0);
    let requests = server.token_requests.lock().await;
    assert_eq!(
        requests[0].get("client_id").map(String::as_str),
        Some("https://linden.example/client-metadata.json")
    );
    drop(requests);

    let mut dynamic = options(&resource);
    dynamic.client_id = None;
    authorize_with_browser(dynamic, SharedOAuthCredentials::new(), &browser)
        .await
        .unwrap();
    assert_eq!(server.registrations.load(Ordering::SeqCst), 1);
    let requests = server.token_requests.lock().await;
    assert_eq!(
        requests[1].get("client_id").map(String::as_str),
        Some("registered")
    );
    task.abort();
}

#[tokio::test]
async fn uses_challenge_metadata_when_well_known_resource_metadata_is_absent() {
    let (authorization_server, authorization_task) = mock_server(false).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let resource_url = format!("{origin}/mcp");
    let challenge = format!("Bearer resource_metadata=\"{origin}/custom-prm\"");
    let auth_origin = authorization_server.origin.clone();
    let metadata_resource = resource_url.clone();
    let router = Router::new()
        .route(
            "/mcp",
            post({
                let challenge = challenge.clone();
                move || {
                    let challenge = challenge.clone();
                    async move { (StatusCode::UNAUTHORIZED, [("www-authenticate", challenge)]) }
                }
            }),
        )
        .route(
            "/custom-prm",
            get(move || {
                let auth_origin = auth_origin.clone();
                let metadata_resource = metadata_resource.clone();
                async move {
                    Json(serde_json::json!({
                        "resource": metadata_resource,
                        "authorization_servers": [auth_origin],
                    }))
                }
            }),
        );
    let resource_task = tokio::spawn(async { axum::serve(listener, router).await.unwrap() });
    let runtime = McpRuntime::new();
    let mut spec = ServerSpec::new(
        "reactive",
        TransportSpec::StreamableHttp {
            url: resource_url.clone(),
            headers: BTreeMap::new(),
        },
    );
    spec.connect_timeout = Duration::from_secs(3);
    runtime.register(spec).await.unwrap();
    assert_eq!(
        runtime.connect("reactive").await.err(),
        Some(RuntimeError::AuthorizationRequired)
    );
    let captured = runtime
        .authorization_challenge("reactive")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(captured, challenge);
    let mut opts = options(&resource_url);
    opts.challenge = Some(captured);
    let browser = MockBrowser(Arc::new(BrowserData::default()));
    let store = SharedOAuthCredentials::new();
    let auth = authorize_with_browser(opts, store, &browser).await.unwrap();
    assert_eq!(auth.access_token().await.unwrap(), "first");
    let requests = authorization_server.token_requests.lock().await;
    assert_eq!(requests[0].get("resource"), Some(&resource_url));
    resource_task.abort();
    authorization_task.abort();
}

struct SilentBrowser;
impl BrowserLauncher for SilentBrowser {
    fn open<'a>(&'a self, _authorization_url: &'a str) -> BrowserFuture<'a> {
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test]
async fn rejects_invalid_config_and_times_out_without_callback() {
    let store = SharedOAuthCredentials::new();
    let bad = OAuthOptions::new("http://remote.example/mcp");
    assert!(matches!(
        authorize_with_browser(bad, store.clone(), &SilentBrowser).await,
        Err(OAuthError::InvalidConfig)
    ));
    let mut bad_redirect = options("https://example.com/mcp");
    bad_redirect.redirect_uri = Some("https://example.com/callback".into());
    assert!(matches!(
        authorize_with_browser(bad_redirect, store.clone(), &SilentBrowser).await,
        Err(OAuthError::InvalidConfig)
    ));
    let (server, task) = mock_server(false).await;
    let mut waiting = options(&format!("{}/mcp", server.origin));
    waiting.timeout = Duration::from_millis(30);
    assert!(matches!(
        authorize_with_browser(waiting, store.clone(), &SilentBrowser).await,
        Err(OAuthError::TimedOut)
    ));
    assert!(store.load().await.unwrap().is_none());
    task.abort();
}

#[derive(Clone)]
struct ToolServer(Arc<AtomicUsize>);
impl ServerHandler for ToolServer {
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
            "Echo input",
            Arc::new(Default::default()),
        )]))
    }
    async fn call_tool(
        &self,
        _request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, rmcp::ErrorData> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(CallToolResult::default().into())
    }
}

struct Approve;
impl ToolAuthorizer for Approve {
    fn authorize<'a>(&'a self, _request: ToolCallRequest<'a>) -> PolicyFuture<'a, bool> {
        Box::pin(async { true })
    }
}

#[tokio::test]
async fn rejected_refresh_only_clears_the_credential_it_used() {
    let (server, task) = mock_server(false).await;
    let store = SharedOAuthCredentials::new();
    let browser = MockBrowser(Arc::new(BrowserData::default()));
    authorize_with_browser(
        options(&format!("{}/mcp", server.origin)),
        store.clone(),
        &browser,
    )
    .await
    .unwrap();
    let old = store.load().await.unwrap().unwrap();
    let mut replacement = old.clone();
    replacement.token_received_at = Some(123);
    store.save(replacement.clone()).await.unwrap();
    store.on_refresh_token_rejected(&old).await.unwrap();
    assert!(store.load().await.unwrap().is_some());
    store.on_refresh_token_rejected(&replacement).await.unwrap();
    assert!(store.load().await.unwrap().is_none());
    task.abort();
}

#[tokio::test]
async fn oauth_client_authenticates_tool_requests_and_refreshes_in_place() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let data = Arc::new(ServerData {
        origin: origin.clone(),
        token_requests: Mutex::new(Vec::new()),
        registrations: AtomicUsize::new(0),
        reject_exchange: false,
        test_token_override: None,
    });
    let calls = Arc::new(AtomicUsize::new(0));
    let server = ToolServer(calls.clone());
    let service: StreamableHttpService<ToolServer, LocalSessionManager> =
        StreamableHttpService::new(
            move || Ok::<_, std::io::Error>(server.clone()),
            Default::default(),
            StreamableHttpServerConfig::default()
                .with_legacy_session_mode(true)
                .with_json_response(true)
                .with_sse_keep_alive(None),
        );
    let gated_mcp = Router::new()
        .nest_service("/mcp", service)
        .route_layer(from_fn(
            |request: axum::extract::Request, next: Next| async move {
                let token = request
                    .headers()
                    .get(AUTHORIZATION)
                    .and_then(|h| h.to_str().ok());
                if matches!(token, Some("Bearer first" | "Bearer second")) {
                    next.run(request).await
                } else {
                    StatusCode::UNAUTHORIZED.into_response()
                }
            },
        ));
    let auth_routes = Router::new()
        .route(
            "/.well-known/oauth-protected-resource/mcp",
            get(protected_resource),
        )
        .route(
            "/.well-known/oauth-protected-resource",
            get(protected_resource),
        )
        .route("/.well-known/oauth-authorization-server", get(metadata))
        .route("/token", post(token))
        .route("/register", post(register))
        .with_state(data.clone());
    let router = gated_mcp.merge(auth_routes);
    let task = tokio::spawn(async { axum::serve(listener, router).await.unwrap() });

    let resource = format!("{origin}/mcp");
    let store = SharedOAuthCredentials::new();
    let browser_data = Arc::new(BrowserData::default());
    let authorized = Arc::new(
        authorize_with_browser(
            options(&resource),
            store.clone(),
            &MockBrowser(browser_data),
        )
        .await
        .unwrap(),
    );
    let runtime = McpRuntime::with_authorizer(Arc::new(Approve), None);
    let mut spec = ServerSpec::new(
        "oauth",
        TransportSpec::StreamableHttpOAuth {
            url: resource,
            headers: BTreeMap::new(),
            authorization: authorized,
        },
    );
    spec.connect_timeout = Duration::from_secs(5);
    spec.call_timeout = Duration::from_secs(5);
    runtime.register(spec).await.unwrap();
    runtime.connect("oauth").await.unwrap();
    assert_eq!(
        runtime.status("oauth").await.unwrap().state,
        ConnectionState::Ready
    );
    assert_eq!(runtime.tools("oauth").await.unwrap().tools[0].name, "echo");
    runtime
        .call_tool("oauth", "echo", Default::default())
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let mut row = store.load().await.unwrap().unwrap();
    row.token_received_at = Some(0);
    store.save(row).await.unwrap();
    runtime.refresh("oauth").await.unwrap();
    runtime
        .call_tool("oauth", "echo", Default::default())
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let requests = data.token_requests.lock().await;
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[1].get("grant_type").map(String::as_str),
        Some("refresh_token")
    );
    drop(requests);
    runtime.unregister("oauth").await.unwrap();
    task.abort();
}

struct HoldBrowser(StdMutex<Option<oneshot::Sender<String>>>);

impl BrowserLauncher for HoldBrowser {
    fn open<'a>(&'a self, authorization_url: &'a str) -> BrowserFuture<'a> {
        Box::pin(async move {
            let sender = self.0.lock().unwrap().take().unwrap();
            sender
                .send(authorization_url.to_owned())
                .map_err(|_| OAuthError::BrowserOpenFailed)
        })
    }
}

#[tokio::test]
async fn cancelling_authorization_closes_callback_listener_without_saving_credentials() {
    let (server, task) = mock_server(false).await;
    let credentials = SharedOAuthCredentials::new();
    let cancel = CancellationToken::new();
    let (sender, receiver) = oneshot::channel();
    let browser = HoldBrowser(StdMutex::new(Some(sender)));
    let resource = format!("{}/mcp", server.origin);
    let stored = credentials.clone();
    let stop = cancel.clone();
    let running = tokio::spawn(async move {
        authorize_with_browser_cancellable(options(&resource), stored, &browser, stop).await
    });
    let url = tokio::time::timeout(Duration::from_secs(3), receiver)
        .await
        .unwrap()
        .unwrap();
    let redirect = Url::parse(&url)
        .unwrap()
        .query_pairs()
        .find(|(key, _)| key == "redirect_uri")
        .unwrap()
        .1
        .into_owned();
    cancel.cancel();
    assert!(matches!(running.await.unwrap(), Err(OAuthError::Cancelled)));
    assert!(reqwest::Client::new().get(redirect).send().await.is_err());
    assert!(credentials.load().await.unwrap().is_none());
    task.abort();
}
