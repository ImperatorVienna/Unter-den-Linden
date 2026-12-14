use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use axum::{
    extract::{Form, State},
    http::{
        header::{AUTHORIZATION, WWW_AUTHENTICATE},
        StatusCode,
    },
    middleware::{from_fn_with_state, Next},
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use linden_mcp_config::{attach_action, attach_authorized_action, AttachOutcome};
use linden_mcp_import::{
    parse_import, plan_import, CurrentSnapshot, DecisionKind, Destination, ImportDecision,
    ImportFormat, ImportOrigin, ParsedImport, Platform,
};
use linden_mcp_runtime::{
    oauth::{
        authorize_with_browser, BrowserFuture, BrowserLauncher, OAuthError, SharedOAuthCredentials,
    },
    ConnectionState, McpRuntime, PolicyFuture, RuntimeError, ToolAuthorizer, ToolCallRequest,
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
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;
use url::Url;

struct FixtureData {
    origin: String,
    code_challenge: Mutex<Option<String>>,
    token_calls: AtomicUsize,
    mcp_calls: AtomicUsize,
    unauthorized_mcp_calls: AtomicUsize,
}

async fn protected_resource(State(data): State<Arc<FixtureData>>) -> Json<Value> {
    Json(json!({
        "resource": format!("{}/mcp", data.origin),
        "authorization_servers": [data.origin],
    }))
}

async fn metadata(State(data): State<Arc<FixtureData>>) -> Json<Value> {
    Json(json!({
        "issuer": data.origin,
        "authorization_endpoint": format!("{}/authorize", data.origin),
        "token_endpoint": format!("{}/token", data.origin),
        "response_types_supported": ["code"],
        "code_challenge_methods_supported": ["S256"],
        "scopes_supported": ["mcp:tools"],
        "authorization_response_iss_parameter_supported": true,
    }))
}

async fn token(
    State(data): State<Arc<FixtureData>>,
    Form(form): Form<HashMap<String, String>>,
) -> (StatusCode, Json<Value>) {
    data.token_calls.fetch_add(1, Ordering::SeqCst);
    let verifier = form.get("code_verifier").map(String::as_str).unwrap_or("");
    let derived = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
    let challenge = data.code_challenge.lock().await;
    if form.get("grant_type").map(String::as_str) != Some("authorization_code")
        || form.get("code").map(String::as_str) != Some("accepted")
        || challenge.as_deref() != Some(derived.as_str())
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"invalid_grant"})),
        );
    }
    (
        StatusCode::OK,
        Json(json!({
            "access_token":"fixture-token", "token_type":"Bearer",
            "refresh_token":"fixture-refresh", "expires_in":3600
        })),
    )
}

#[derive(Clone)]
struct ProtectedMcp(Arc<FixtureData>);

impl ServerHandler for ProtectedMcp {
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
            "Local authenticated fixture",
            Arc::new(Default::default()),
        )]))
    }

    async fn call_tool(
        &self,
        _request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, rmcp::ErrorData> {
        self.0.mcp_calls.fetch_add(1, Ordering::SeqCst);
        Ok(CallToolResult::default().into())
    }
}

async fn fixture() -> (Arc<FixtureData>, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let data = Arc::new(FixtureData {
        origin,
        code_challenge: Mutex::new(None),
        token_calls: AtomicUsize::new(0),
        mcp_calls: AtomicUsize::new(0),
        unauthorized_mcp_calls: AtomicUsize::new(0),
    });
    let service: StreamableHttpService<ProtectedMcp, LocalSessionManager> =
        StreamableHttpService::new(
            {
                let data = data.clone();
                move || Ok::<_, std::io::Error>(ProtectedMcp(data.clone()))
            },
            Default::default(),
            StreamableHttpServerConfig::default()
                .with_legacy_session_mode(true)
                .with_json_response(true)
                .with_sse_keep_alive(None),
        );
    let protected =
        Router::new()
            .nest_service("/mcp", service)
            .route_layer(from_fn_with_state(
                data.clone(),
                |State(data): State<Arc<FixtureData>>,
                 request: axum::extract::Request,
                 next: Next| async move {
                    let bearer = request
                        .headers()
                        .get(AUTHORIZATION)
                        .and_then(|value| value.to_str().ok());
                    if bearer == Some("Bearer fixture-token") {
                        next.run(request).await
                    } else {
                        data.unauthorized_mcp_calls.fetch_add(1, Ordering::SeqCst);
                        let challenge = format!(
                            "Bearer resource_metadata=\"{}/.well-known/oauth-protected-resource/mcp\"",
                            data.origin
                        );
                        (StatusCode::UNAUTHORIZED, [(WWW_AUTHENTICATE, challenge)]).into_response()
                    }
                },
            ));
    let router = protected.merge(
        Router::new()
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
            .with_state(data.clone()),
    );
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (data, task)
}

fn plan(resource: &str) -> linden_mcp_import::ImportPlan {
    let text = format!(
        r#"{{"mcp":{{"servers":{{"demo":{{"type":"remote","url":"{resource}","oauth":{{"client_id":"fixture-client","scope":"mcp:tools"}}}}}}}}}}"#
    );
    let parsed: ParsedImport = parse_import(
        ImportFormat::OpenCodeJsonc,
        text.as_bytes(),
        ImportOrigin::Pasted,
    )
    .unwrap();
    plan_import(
        &parsed,
        &[ImportDecision {
            name: "demo".into(),
            kind: DecisionKind::Create,
        }],
        0,
        &CurrentSnapshot::default(),
        &Destination::Account {
            profile_id: "fixture-profile".into(),
        },
        Platform::Chat,
    )
    .unwrap()
}

fn plain_plan(resource: &str) -> linden_mcp_import::ImportPlan {
    let text = format!("[mcp_servers.demo]\nurl = \"{resource}\"\n");
    let parsed = parse_import(
        ImportFormat::CodexToml,
        text.as_bytes(),
        ImportOrigin::Pasted,
    )
    .unwrap();
    plan_import(
        &parsed,
        &[ImportDecision {
            name: "demo".into(),
            kind: DecisionKind::Create,
        }],
        0,
        &CurrentSnapshot::default(),
        &Destination::Account {
            profile_id: "fixture-profile".into(),
        },
        Platform::Chat,
    )
    .unwrap()
}

#[derive(Clone, Copy)]
enum BrowserMode {
    Success,
    WrongState,
    Denied,
}

struct SimulatedBrowser {
    data: Arc<FixtureData>,
    mode: BrowserMode,
    callback_status: Arc<Mutex<Option<StatusCode>>>,
}

impl BrowserLauncher for SimulatedBrowser {
    fn open<'a>(&'a self, authorization_url: &'a str) -> BrowserFuture<'a> {
        Box::pin(async move {
            let url = Url::parse(authorization_url).map_err(|_| OAuthError::BrowserOpenFailed)?;
            let parameters = url.query_pairs().into_owned().collect::<HashMap<_, _>>();
            if parameters.get("code_challenge_method").map(String::as_str) != Some("S256") {
                return Err(OAuthError::BrowserOpenFailed);
            }
            *self.data.code_challenge.lock().await = parameters.get("code_challenge").cloned();
            let mut callback = Url::parse(
                parameters
                    .get("redirect_uri")
                    .ok_or(OAuthError::BrowserOpenFailed)?,
            )
            .map_err(|_| OAuthError::BrowserOpenFailed)?;
            match self.mode {
                BrowserMode::Success => {
                    callback
                        .query_pairs_mut()
                        .append_pair("code", "accepted")
                        .append_pair(
                            "state",
                            parameters
                                .get("state")
                                .ok_or(OAuthError::BrowserOpenFailed)?,
                        )
                        .append_pair("iss", url.origin().ascii_serialization().as_str());
                }
                BrowserMode::WrongState => {
                    callback
                        .query_pairs_mut()
                        .append_pair("code", "accepted")
                        .append_pair("state", "wrong-state")
                        .append_pair("iss", url.origin().ascii_serialization().as_str());
                }
                BrowserMode::Denied => {
                    callback
                        .query_pairs_mut()
                        .append_pair("error", "access_denied")
                        .append_pair(
                            "state",
                            parameters
                                .get("state")
                                .ok_or(OAuthError::BrowserOpenFailed)?,
                        );
                }
            }
            let response = reqwest::Client::new()
                .get(callback)
                .send()
                .await
                .map_err(|_| OAuthError::BrowserOpenFailed)?;
            *self.callback_status.lock().await = Some(response.status());
            Ok(())
        })
    }
}

struct Approve;
impl ToolAuthorizer for Approve {
    fn authorize<'a>(&'a self, _request: ToolCallRequest<'a>) -> PolicyFuture<'a, bool> {
        Box::pin(async { true })
    }
}

#[tokio::test]
async fn oauth_import_authorizes_connects_discovers_and_calls_local_mcp_tool() {
    let (server, task) = fixture().await;
    let plan = plan(&format!("{}/mcp", server.origin));
    let action = &plan.actions[0];
    let runtime = McpRuntime::with_authorizer(Arc::new(Approve), None);
    let AttachOutcome::NeedsAuth(request) =
        attach_action(&runtime, action, &BTreeMap::new(), Platform::Chat)
            .await
            .unwrap()
    else {
        panic!("expected needs_auth");
    };
    assert_eq!(request.service_id, "demo");
    assert_eq!(
        runtime.status("demo").await.err(),
        Some(RuntimeError::NotFound)
    );
    assert_eq!(server.token_calls.load(Ordering::SeqCst), 0);
    assert_eq!(server.mcp_calls.load(Ordering::SeqCst), 0);

    let store = SharedOAuthCredentials::new();
    let callback_status = Arc::new(Mutex::new(None));
    let mut options = request.options;
    options.timeout = Duration::from_secs(3);
    let authorized = Arc::new(
        authorize_with_browser(
            options,
            store.clone(),
            &SimulatedBrowser {
                data: server.clone(),
                mode: BrowserMode::Success,
                callback_status: callback_status.clone(),
            },
        )
        .await
        .unwrap(),
    );
    assert_eq!(*callback_status.lock().await, Some(StatusCode::OK));
    assert_eq!(authorized.access_token().await.unwrap(), "fixture-token");
    assert_eq!(server.token_calls.load(Ordering::SeqCst), 1);
    assert!(store.load().await.unwrap().is_some());
    // rmcp may probe the protected resource without a token during metadata
    // discovery. The authorized transport itself must add no rejected calls.
    let rejected_before_connection = server.unauthorized_mcp_calls.load(Ordering::SeqCst);

    let outcome = attach_authorized_action(
        &runtime,
        action,
        &BTreeMap::new(),
        Platform::Chat,
        authorized,
    )
    .await
    .unwrap();
    assert!(
        matches!(outcome, AttachOutcome::Ready(status) if status.state == ConnectionState::Ready && status.tool_count == 1)
    );
    assert_eq!(runtime.tools("demo").await.unwrap().tools[0].name, "echo");
    runtime
        .call_tool("demo", "echo", Default::default())
        .await
        .unwrap();
    assert_eq!(server.mcp_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        server.unauthorized_mcp_calls.load(Ordering::SeqCst),
        rejected_before_connection
    );
    runtime.unregister("demo").await.unwrap();
    task.abort();
}

#[tokio::test]
async fn failed_or_invalid_callback_does_not_attach_service_or_save_token() {
    for (mode, expected_error) in [
        (BrowserMode::WrongState, OAuthError::TimedOut),
        (BrowserMode::Denied, OAuthError::Denied),
    ] {
        let (server, task) = fixture().await;
        let plan = plan(&format!("{}/mcp", server.origin));
        let action = &plan.actions[0];
        let runtime = McpRuntime::new();
        let AttachOutcome::NeedsAuth(mut request) =
            attach_action(&runtime, action, &BTreeMap::new(), Platform::Chat)
                .await
                .unwrap()
        else {
            panic!("expected needs_auth");
        };
        request.options.timeout = Duration::from_secs(1);
        let store = SharedOAuthCredentials::new();
        let callback_status = Arc::new(Mutex::new(None));
        let result = authorize_with_browser(
            request.options,
            store.clone(),
            &SimulatedBrowser {
                data: server.clone(),
                mode,
                callback_status: callback_status.clone(),
            },
        )
        .await;
        assert!(matches!(result, Err(error) if error == expected_error));
        assert_eq!(*callback_status.lock().await, Some(StatusCode::BAD_REQUEST));
        assert_eq!(
            runtime.status("demo").await.err(),
            Some(RuntimeError::NotFound)
        );
        assert!(store.load().await.unwrap().is_none());
        assert_eq!(server.token_calls.load(Ordering::SeqCst), 0);
        assert_eq!(server.mcp_calls.load(Ordering::SeqCst), 0);
        task.abort();
    }
}

#[tokio::test]
async fn implicit_401_slot_is_replaced_only_after_valid_browser_authorization() {
    let (server, task) = fixture().await;
    let plan = plain_plan(&format!("{}/mcp", server.origin));
    let action = &plan.actions[0];
    let runtime = McpRuntime::with_authorizer(Arc::new(Approve), None);
    let AttachOutcome::NeedsAuth(mut request) =
        attach_action(&runtime, action, &BTreeMap::new(), Platform::Chat)
            .await
            .unwrap()
    else {
        panic!("expected needs_auth after 401");
    };
    assert_eq!(
        runtime.status("demo").await.unwrap().state,
        ConnectionState::AuthorizationRequired
    );
    assert!(server.unauthorized_mcp_calls.load(Ordering::SeqCst) > 0);
    request.options.client_id = Some("fixture-client".into());
    request.options.timeout = Duration::from_secs(3);
    let grant = Arc::new(
        authorize_with_browser(
            request.options,
            SharedOAuthCredentials::new(),
            &SimulatedBrowser {
                data: server.clone(),
                mode: BrowserMode::Success,
                callback_status: Arc::new(Mutex::new(None)),
            },
        )
        .await
        .unwrap(),
    );
    let rejected_before_connection = server.unauthorized_mcp_calls.load(Ordering::SeqCst);
    let result = attach_authorized_action(
        &runtime,
        action,
        &BTreeMap::new(),
        Platform::Chat,
        grant.clone(),
    )
    .await
    .unwrap();
    assert!(matches!(result, AttachOutcome::Ready(status) if status.tool_count == 1));
    runtime
        .call_tool("demo", "echo", Default::default())
        .await
        .unwrap();
    assert_eq!(server.mcp_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        server.unauthorized_mcp_calls.load(Ordering::SeqCst),
        rejected_before_connection
    );
    assert!(matches!(
        attach_authorized_action(&runtime, action, &BTreeMap::new(), Platform::Chat, grant).await,
        Err(linden_mcp_config::AttachError::Runtime(
            RuntimeError::AlreadyExists
        ))
    ));
    assert_eq!(
        runtime.status("demo").await.unwrap().state,
        ConnectionState::Ready
    );
    runtime.unregister("demo").await.unwrap();
    task.abort();
}
