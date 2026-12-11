//! Interactive MCP OAuth, kept separate from MCP connection state.
//!
//! The host supplies a browser opener and a credential store. Nothing in this
//! module reads browser profiles, scans other applications, or opens a browser
//! by itself. Public errors and callback pages never include tokens or codes.

use std::{future::Future, pin::Pin, sync::Arc, time::Duration};

use async_trait::async_trait;
use axum::{
    extract::{RawQuery, State},
    http::StatusCode,
    response::{Html, IntoResponse},
    routing::any,
    Router,
};
use rmcp::transport::auth::{
    AuthClient, AuthError, AuthorizationManager, AuthorizationRequest, AuthorizationSession,
    CredentialRefreshGuard, CredentialStore, StoredCredentials,
};
use thiserror::Error;
use tokio::{
    net::TcpListener,
    sync::{oneshot, Mutex, RwLock},
};
use tokio_util::sync::CancellationToken;
use url::Url;

pub type BrowserFuture<'a> = Pin<Box<dyn Future<Output = Result<(), OAuthError>> + Send + 'a>>;

/// The host opens this URL in the system browser and returns as soon as the
/// browser handoff succeeds. The URL includes a CSRF state; do not log it.
pub trait BrowserLauncher: Send + Sync {
    fn open<'a>(&'a self, authorization_url: &'a str) -> BrowserFuture<'a>;
}

/// Only public, bounded error categories cross the core/host boundary.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum OAuthError {
    #[error("invalid MCP OAuth configuration")]
    InvalidConfig,
    #[error("could not listen for MCP OAuth callback")]
    CallbackBindFailed,
    #[error("MCP OAuth metadata or registration failed")]
    DiscoveryFailed,
    #[error("could not open system browser")]
    BrowserOpenFailed,
    #[error("MCP OAuth callback timed out")]
    TimedOut,
    #[error("MCP OAuth authorization was cancelled")]
    Cancelled,
    #[error("MCP OAuth authorization was denied")]
    Denied,
    #[error("MCP OAuth callback was invalid")]
    InvalidCallback,
    #[error("MCP OAuth token exchange failed")]
    ExchangeFailed,
    #[error("MCP OAuth authorization is required")]
    AuthorizationRequired,
    #[error("MCP OAuth token refresh failed")]
    RefreshFailed,
    #[error("MCP OAuth credential store failed")]
    CredentialStoreFailed,
}

/// Interactive authorization for an explicit MCP resource URL. The URL is
/// normalized without query/fragment for RFC 8707 resource binding. Local
/// plaintext HTTP is accepted only for loopback test/development servers.
#[derive(Clone)]
pub struct OAuthOptions {
    pub resource_url: String,
    pub client_name: String,
    pub client_id: Option<String>,
    pub client_metadata_url: Option<String>,
    /// Optional WWW-Authenticate value from the MCP server's 401 response.
    pub challenge: Option<String>,
    pub scopes: Vec<String>,
    /// Optional fixed loopback redirect. Must use HTTP on 127.0.0.1 or localhost.
    pub redirect_uri: Option<String>,
    pub timeout: Duration,
}

impl OAuthOptions {
    pub fn new(resource_url: impl Into<String>) -> Self {
        Self {
            resource_url: resource_url.into(),
            client_name: "Linden Core".into(),
            client_id: None,
            client_metadata_url: None,
            challenge: None,
            scopes: Vec::new(),
            redirect_uri: None,
            timeout: Duration::from_secs(300),
        }
    }
}

/// The default in-memory store coordinates concurrent refreshes and clears a
/// rejected token only if it is still the credential that was presented.
#[derive(Default, Clone)]
pub struct SharedOAuthCredentials {
    row: Arc<RwLock<Option<StoredCredentials>>>,
    refresh_gate: Arc<Mutex<()>>,
}

impl SharedOAuthCredentials {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl CredentialStore for SharedOAuthCredentials {
    async fn load(&self) -> Result<Option<StoredCredentials>, AuthError> {
        Ok(self.row.read().await.clone())
    }

    async fn save(&self, credentials: StoredCredentials) -> Result<(), AuthError> {
        *self.row.write().await = Some(credentials);
        Ok(())
    }

    async fn clear(&self) -> Result<(), AuthError> {
        *self.row.write().await = None;
        Ok(())
    }

    async fn acquire_refresh_guard(&self) -> Result<Option<CredentialRefreshGuard>, AuthError> {
        Ok(Some(CredentialRefreshGuard::new(
            self.refresh_gate.clone().lock_owned().await,
        )))
    }

    async fn on_refresh_token_rejected(
        &self,
        presented: &StoredCredentials,
    ) -> Result<(), AuthError> {
        let mut row = self.row.write().await;
        if row.as_ref().is_some_and(|current| {
            current.client_id == presented.client_id
                && current.issuer == presented.issuer
                && current.token_received_at == presented.token_received_at
                && matches!(
                    (serde_json::to_value(&current.token_response),
                     serde_json::to_value(&presented.token_response)),
                    (Ok(current), Ok(presented)) if current == presented
                )
        }) {
            *row = None;
        }
        Ok(())
    }
}

/// Holds the SDK authorization manager after a verified callback. Tokens are
/// deliberately returned only to the transport adapter, never to UI status.
pub struct AuthorizedMcpOAuth {
    client: AuthClient<reqwest::Client>,
    resource: Url,
}

impl AuthorizedMcpOAuth {
    pub async fn access_token(&self) -> Result<String, OAuthError> {
        self.client
            .get_access_token()
            .await
            .map_err(map_token_error)
    }

    pub(crate) fn transport_client(&self) -> AuthClient<reqwest::Client> {
        self.client.clone()
    }

    pub(crate) fn matches_transport_url(&self, url: &str) -> bool {
        normalized_resource(url).is_ok_and(|candidate| candidate == self.resource)
    }
}

/// Recover an existing grant from the host's store. No browser is opened.
pub async fn restore_authorization<S: CredentialStore + 'static>(
    resource_url: &str,
    store: S,
) -> Result<AuthorizedMcpOAuth, OAuthError> {
    let resource = normalized_resource(resource_url)?;
    let mut manager = AuthorizationManager::new(resource.clone())
        .await
        .map_err(map_setup_error)?;
    manager.set_credential_store(store);
    if !manager
        .initialize_from_store()
        .await
        .map_err(map_setup_error)?
    {
        return Err(OAuthError::AuthorizationRequired);
    }
    Ok(AuthorizedMcpOAuth {
        client: AuthClient::new(reqwest::Client::new(), manager),
        resource,
    })
}

struct CallbackState {
    expected_state: String,
    session: Mutex<Option<AuthorizationSession>>,
    finish: Mutex<Option<oneshot::Sender<Result<AuthorizationManager, OAuthError>>>>,
}

const OK_PAGE: &str = "<!doctype html><meta charset=utf-8><title>Authorization successful</title><p>Authorization successful. You can return to Linden Core.</p>";
const FAIL_PAGE: &str = "<!doctype html><meta charset=utf-8><title>Authorization failed</title><p>Authorization failed. Return to Linden Core and try again.</p>";
const INVALID_PAGE: &str = "<!doctype html><meta charset=utf-8><title>Invalid callback</title><p>Invalid authorization callback.</p>";

/// Bind callback before opening the browser, verify CSRF/issuer and exchange
/// the code, then render success. A callback merely arriving is not success.
pub async fn authorize_with_browser<S: CredentialStore + 'static>(
    options: OAuthOptions,
    store: S,
    browser: &dyn BrowserLauncher,
) -> Result<AuthorizedMcpOAuth, OAuthError> {
    authorize_with_browser_cancellable(options, store, browser, CancellationToken::new()).await
}

/// The host may cancel an unfinished attempt. Cancellation tears down the
/// callback listener and never yields a credential to the MCP transport.
pub async fn authorize_with_browser_cancellable<S: CredentialStore + 'static>(
    options: OAuthOptions,
    store: S,
    browser: &dyn BrowserLauncher,
    cancel: CancellationToken,
) -> Result<AuthorizedMcpOAuth, OAuthError> {
    if cancel.is_cancelled() {
        return Err(OAuthError::Cancelled);
    }
    let resource = normalized_resource(&options.resource_url)?;
    if options.timeout.is_zero()
        || options.client_name.trim().is_empty()
        || options
            .challenge
            .as_ref()
            .is_some_and(|value| value.len() > 8_192)
    {
        return Err(OAuthError::InvalidConfig);
    }
    let (bind_port, path, host) = callback_address(options.redirect_uri.as_deref())?;
    let listener = TcpListener::bind(("127.0.0.1", bind_port))
        .await
        .map_err(|_| OAuthError::CallbackBindFailed)?;
    let port = listener
        .local_addr()
        .map_err(|_| OAuthError::CallbackBindFailed)?
        .port();
    let redirect_uri = format!("http://{host}:{port}{path}");

    let mut manager = tokio::select! {
        _ = cancel.cancelled() => return Err(OAuthError::Cancelled),
        result = AuthorizationManager::new(resource.clone()) => {
            result.map_err(map_setup_error)?
        }
    };
    manager.set_credential_store(store);
    let resolution = tokio::select! {
        _ = cancel.cancelled() => return Err(OAuthError::Cancelled),
        result = manager.resolve_metadata_from_challenge(options.challenge.as_deref()) => {
            result.map_err(map_setup_error)?
        }
    };
    manager.set_metadata(resolution.metadata);
    let mut request = AuthorizationRequest::new(redirect_uri.clone())
        .with_client_name(options.client_name)
        .with_scopes(options.scopes);
    if let Some(client_id) = options.client_id {
        request = request.with_preregistered_client(client_id);
    }
    if let Some(metadata_url) = options.client_metadata_url {
        request = request.with_client_metadata_url(metadata_url);
    }
    let session = tokio::select! {
        _ = cancel.cancelled() => return Err(OAuthError::Cancelled),
        result = AuthorizationSession::new(manager, request) => {
            result.map_err(|(_, error)| map_setup_error(error))?
        }
    };
    let authorization_url = session.get_authorization_url().to_string();
    let expected_state = Url::parse(&authorization_url)
        .ok()
        .and_then(|url| {
            url.query_pairs()
                .find(|(key, _)| key == "state")
                .map(|(_, value)| value.into_owned())
        })
        .filter(|state| !state.is_empty())
        .ok_or(OAuthError::DiscoveryFailed)?;
    let (sender, receiver) = oneshot::channel();
    let state = Arc::new(CallbackState {
        expected_state,
        session: Mutex::new(Some(session)),
        finish: Mutex::new(Some(sender)),
    });
    let shutdown = CancellationToken::new();
    let router = Router::new().route(&path, any(callback)).with_state(state);
    let stop = shutdown.clone();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router)
            .with_graceful_shutdown(async move { stop.cancelled().await })
            .await;
    });
    let opened = tokio::select! {
        _ = cancel.cancelled() => Err(OAuthError::Cancelled),
        result = tokio::time::timeout(options.timeout, browser.open(&authorization_url)) => {
            match result {
                Ok(Ok(())) => Ok(()),
                Ok(Err(_)) => Err(OAuthError::BrowserOpenFailed),
                Err(_) => Err(OAuthError::TimedOut),
            }
        }
    };
    if let Err(error) = opened {
        shutdown.cancel();
        let _ = server.await;
        return Err(error);
    }
    let result = tokio::select! {
        _ = cancel.cancelled() => Err(OAuthError::Cancelled),
        result = tokio::time::timeout(options.timeout, receiver) => {
            match result {
                Ok(Ok(outcome)) => outcome,
                Ok(Err(_)) => Err(OAuthError::InvalidCallback),
                Err(_) => Err(OAuthError::TimedOut),
            }
        }
    };
    shutdown.cancel();
    let _ = server.await;
    result.map(|manager| AuthorizedMcpOAuth {
        client: AuthClient::new(reqwest::Client::new(), manager),
        resource,
    })
}

async fn callback(
    State(state): State<Arc<CallbackState>>,
    RawQuery(query): RawQuery,
) -> impl IntoResponse {
    let Some(query) = query else {
        return (StatusCode::BAD_REQUEST, Html(INVALID_PAGE));
    };
    if query.len() > 8_192 {
        return (StatusCode::BAD_REQUEST, Html(INVALID_PAGE));
    }
    let mut code: Option<String> = None;
    let mut csrf: Option<String> = None;
    let mut issuer: Option<String> = None;
    let mut denial: Option<String> = None;
    for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
        let target = match key.as_ref() {
            "code" => Some(&mut code),
            "state" => Some(&mut csrf),
            "iss" => Some(&mut issuer),
            "error" => Some(&mut denial),
            _ => None,
        };
        if let Some(target) = target {
            if target.is_some() || value.len() > 2_048 {
                return (StatusCode::BAD_REQUEST, Html(INVALID_PAGE));
            }
            *target = Some(value.into_owned());
        }
    }
    let Some(csrf) = csrf else {
        return (StatusCode::BAD_REQUEST, Html(INVALID_PAGE));
    };
    if csrf != state.expected_state {
        return (StatusCode::BAD_REQUEST, Html(INVALID_PAGE));
    }
    if denial.is_none() && code.as_deref().is_none_or(str::is_empty) {
        return (StatusCode::BAD_REQUEST, Html(INVALID_PAGE));
    }
    let Some(session) = state.session.lock().await.take() else {
        return (StatusCode::CONFLICT, Html(INVALID_PAGE));
    };
    let outcome = if denial.is_some() {
        Err(OAuthError::Denied)
    } else {
        // rmcp 3.10.0 emits the raw authorization code and token exchange
        // response at DEBUG in this path. Suppress its tracing subscriber for
        // every poll, including polls resumed after network I/O. Re-audit the
        // SDK's auth.rs when upgrading rmcp.
        match without_sdk_auth_tracing(session.handle_callback_with_issuer(
            code.as_deref().unwrap_or_default(),
            &csrf,
            issuer.as_deref(),
        ))
        .await
        {
            Ok(_) => Ok(session.auth_manager),
            Err(
                AuthError::AuthorizationServerMismatch { .. }
                | AuthError::AuthorizationServerMissingIssuer { .. },
            ) => {
                *state.session.lock().await = Some(session);
                return (StatusCode::BAD_REQUEST, Html(INVALID_PAGE));
            }
            Err(_) => Err(OAuthError::ExchangeFailed),
        }
    };
    let succeeded = outcome.is_ok();
    if let Some(finish) = state.finish.lock().await.take() {
        let _ = finish.send(outcome);
    }
    if succeeded {
        (StatusCode::OK, Html(OK_PAGE))
    } else {
        (StatusCode::BAD_REQUEST, Html(FAIL_PAGE))
    }
}

/// A per-poll dispatch is required: a synchronous `with_default` around
/// construction would not cover the OAuth future after an `.await` resumes.
async fn without_sdk_auth_tracing<T>(future: impl Future<Output = T>) -> T {
    let no_logs = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let mut future = Box::pin(future);
    std::future::poll_fn(|cx| {
        tracing::dispatcher::with_default(&no_logs, || future.as_mut().poll(cx))
    })
    .await
}

fn normalized_resource(input: &str) -> Result<Url, OAuthError> {
    let mut url = Url::parse(input).map_err(|_| OAuthError::InvalidConfig)?;
    if url.host_str().is_none() || !url.username().is_empty() || url.password().is_some() {
        return Err(OAuthError::InvalidConfig);
    }
    let loopback = matches!(url.host_str(), Some("127.0.0.1" | "localhost" | "[::1]"));
    if url.scheme() != "https" && !(url.scheme() == "http" && loopback) {
        return Err(OAuthError::InvalidConfig);
    }
    url.set_query(None);
    url.set_fragment(None);
    Ok(url)
}

fn callback_address(input: Option<&str>) -> Result<(u16, String, String), OAuthError> {
    let Some(input) = input else {
        return Ok((0, "/callback".into(), "127.0.0.1".into()));
    };
    let url = Url::parse(input).map_err(|_| OAuthError::InvalidConfig)?;
    if url.scheme() != "http"
        || !matches!(url.host_str(), Some("127.0.0.1" | "localhost"))
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(OAuthError::InvalidConfig);
    }
    let port = url
        .port()
        .filter(|port| *port != 0)
        .ok_or(OAuthError::InvalidConfig)?;
    let path = url.path();
    if path.is_empty() || !path.starts_with('/') || path.contains("..") {
        return Err(OAuthError::InvalidConfig);
    }
    Ok((
        port,
        path.to_string(),
        url.host_str().unwrap_or_default().to_string(),
    ))
}

fn map_setup_error(error: AuthError) -> OAuthError {
    match error {
        AuthError::CredentialStoreError(_) => OAuthError::CredentialStoreFailed,
        _ => OAuthError::DiscoveryFailed,
    }
}

fn map_token_error(error: AuthError) -> OAuthError {
    match error {
        AuthError::AuthorizationRequired | AuthError::TokenRefreshRejected(_) => {
            OAuthError::AuthorizationRequired
        }
        AuthError::CredentialStoreError(_) => OAuthError::CredentialStoreFailed,
        _ => OAuthError::RefreshFailed,
    }
}
