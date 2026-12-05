//! Dynamic MCP routes used by the old Linden host. Configuration is supplied
//! explicitly by the authenticated host and never read from another client.
//! The registry owns live, session-scoped grant handles grouped by directory: removing an entry
//! revokes an already-listed tool, including one parked at an approval prompt.

use crate::{ApiError, McpServiceGrants, McpSessionGate, ServerState};
use axum::extract::{rejection::JsonRejection, rejection::QueryRejection, Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use linden_mcp_config::{resolve_server, MAX_MCP_TIMEOUT_MS};
use linden_mcp_import::{
    LocalConfig, ParsedServer, Platform, RemoteConfig, RuntimeOptions, Source, Transport,
};
use linden_mcp_runtime::oauth::{
    authorize_with_browser_cancellable, AuthorizedMcpOAuth, BrowserFuture, BrowserLauncher,
    OAuthError, OAuthOptions, SharedOAuthCredentials,
};
use linden_mcp_runtime::{ConnectionState, McpProtocolMode, McpRuntime, ServerSpec, TransportSpec};
use linden_mcp_tool_bridge::ServiceAllowlist;
use linden_session_store::SessionInfo;
use serde::Deserialize;
use serde_json::{json, Value};
use sha1::{Digest, Sha1};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path as FilePath, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{oneshot, Mutex as AsyncMutex};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub(crate) const MAX_BODY_BYTES: usize = 64 * 1024;
const MAX_LOCATION_BYTES: usize = 4096;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LocationQuery {
    #[serde(rename = "location[directory]")]
    directory: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AddBody {
    config: InputConfig,
}

// These objects can contain credentials. Do not derive Debug or Serialize.
#[derive(Clone, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
enum InputConfig {
    Local {
        command: Vec<String>,
        cwd: Option<String>,
        environment: Option<BTreeMap<String, String>>,
        disabled: Option<bool>,
        codemode: Option<bool>,
        timeout: Option<InputTimeout>,
        protocol: Option<String>,
    },
    Remote {
        url: String,
        headers: Option<BTreeMap<String, String>>,
        oauth: Option<Value>,
        disabled: Option<bool>,
        codemode: Option<bool>,
        timeout: Option<InputTimeout>,
        protocol: Option<String>,
    },
}

#[derive(Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct InputTimeout {
    startup: Option<u64>,
    catalog: Option<u64>,
    execution: Option<u64>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct InputOAuth {
    client_id: Option<String>,
    scope: Option<String>,
}

fn configured_oauth(value: &Value) -> Result<Option<InputOAuth>, ApiError> {
    if value == &Value::Bool(false) {
        return Ok(None);
    }
    let options: InputOAuth = serde_json::from_value(value.clone())
        .map_err(|_| ApiError::invalid("Invalid MCP OAuth configuration"))?;
    if options
        .client_id
        .as_ref()
        .is_some_and(|value| value.len() > 1024)
        || options
            .scope
            .as_ref()
            .is_some_and(|value| value.len() > 2048)
    {
        return Err(ApiError::invalid("Invalid MCP OAuth configuration"));
    }
    Ok(Some(options))
}

fn integration_id(name: &str, url: &str) -> String {
    let mut hash = Sha1::new();
    hash.update(name.as_bytes());
    hash.update([0]);
    hash.update(url.as_bytes());
    let digest = format!("{:x}", hash.finalize());
    format!("mcp_{}", &digest[..16])
}

fn oauth_options(config: &InputConfig) -> Result<Option<OAuthOptions>, ApiError> {
    let InputConfig::Remote {
        url,
        headers,
        oauth,
        ..
    } = config
    else {
        return Ok(None);
    };
    if headers.as_ref().is_some_and(|headers| {
        headers
            .keys()
            .any(|name| name.eq_ignore_ascii_case("authorization"))
    }) {
        if oauth
            .as_ref()
            .is_some_and(|value| value != &Value::Bool(false))
        {
            return Err(ApiError::invalid("Conflicting MCP authorization methods"));
        }
        return Ok(None);
    }
    let explicit = match oauth {
        Some(value) => configured_oauth(value)?,
        None => Some(InputOAuth {
            client_id: None,
            scope: None,
        }),
    };
    let Some(explicit) = explicit else {
        return Ok(None);
    };
    let mut options = OAuthOptions::new(url.clone());
    options.client_id = explicit.client_id;
    options.scopes = explicit.scope.map(|scope| vec![scope]).unwrap_or_default();
    options.timeout = Duration::from_secs(120);
    Ok(Some(options))
}

impl InputConfig {
    fn initially_enabled(&self) -> bool {
        match self {
            Self::Local { disabled, .. } | Self::Remote { disabled, .. } => {
                !disabled.unwrap_or(false)
            }
        }
    }

    fn connection_key(&self) -> Self {
        let mut key = self.clone();
        match &mut key {
            Self::Local {
                disabled, codemode, ..
            }
            | Self::Remote {
                disabled, codemode, ..
            } => {
                *disabled = None;
                // Tool exposure no longer changes with legacy codemode.
                // Keep the saved field, but do not tear down an authorized
                // connection when the host adds it to the same config.
                *codemode = None;
            }
        }
        key
    }

    fn spec(&self, name: &str, directory: &FilePath) -> Result<ServerSpec, ApiError> {
        let (timeout, protocol, codemode) = match self {
            Self::Local {
                timeout,
                protocol,
                codemode,
                ..
            }
            | Self::Remote {
                timeout,
                protocol,
                codemode,
                ..
            } => (timeout, protocol, codemode),
        };
        // Direct MCP tools are always exposed on all platforms. The legacy
        // codemode field remains accepted verbatim for configuration equality.
        let _ = codemode;
        let protocol_mode = match protocol.as_deref() {
            None | Some("auto") => McpProtocolMode::Auto,
            Some("2026-07-28") if matches!(self, Self::Remote { .. }) => {
                McpProtocolMode::Require2026July28
            }
            _ => {
                return Err(ApiError::unavailable_reason(
                    "Requested MCP protocol mode is unavailable",
                ));
            }
        };
        let startup = timeout.as_ref().and_then(|value| value.startup);
        let catalog = timeout.as_ref().and_then(|value| value.catalog);
        let runtime = RuntimeOptions {
            startup_timeout_ms: startup,
            catalog_timeout_ms: catalog,
            tool_timeout_ms: timeout.as_ref().and_then(|value| value.execution),
            codemode: *codemode,
            protocol: protocol.clone(),
            ..Default::default()
        };
        // Parse OAuth declarations before registering the plain MCP slot.
        // Credentials enter the transport only after an explicit OAuth attempt succeeds.
        let _ = oauth_options(self)?;
        let (transport, local, remote) = match self {
            Self::Local {
                command,
                cwd,
                environment,
                ..
            } => {
                let Some((program, args)) = command.split_first() else {
                    return Err(ApiError::invalid("Invalid local MCP command"));
                };
                let cwd = cwd.as_ref().map(|value| {
                    let path = FilePath::new(value);
                    if path.is_absolute() {
                        path.to_path_buf()
                    } else {
                        directory.join(path)
                    }
                });
                let cwd = cwd
                    .map(|path| {
                        path.to_str()
                            .map(str::to_owned)
                            .ok_or_else(|| ApiError::invalid("Invalid MCP working directory"))
                    })
                    .transpose()?;
                (
                    Transport::Stdio,
                    Some(LocalConfig {
                        command: program.clone(),
                        args: args.to_vec(),
                        cwd,
                        environment: environment.clone().unwrap_or_default(),
                        inherit_environment: Vec::new(),
                    }),
                    None,
                )
            }
            Self::Remote {
                url,
                headers,
                oauth,
                ..
            } => (
                Transport::StreamableHttp,
                None,
                Some(RemoteConfig {
                    url: url.clone(),
                    headers: headers.clone().unwrap_or_default(),
                    environment_headers: BTreeMap::new(),
                    bearer_token_env_var: None,
                    oauth: None,
                    oauth_disabled: matches!(oauth, Some(Value::Bool(false))),
                }),
            ),
        };
        let parsed = ParsedServer {
            id: name.to_owned(),
            source: if local.is_some() {
                Source::DirectLocal
            } else {
                Source::DirectRemote
            },
            enabled: self.initially_enabled(),
            transport,
            local,
            remote,
            runtime,
        };
        if name.starts_with("linden_") {
            if name != "linden_folder" {
                return Err(ApiError::invalid("Invalid MCP service name"));
            }
            let Self::Remote { url, headers, .. } = self else {
                return Err(ApiError::invalid("Invalid built-in MCP transport"));
            };
            // The specialized runtime registration validates a literal
            // loopback HTTP URL. No user-defined service can use this path.
            let mut spec = ServerSpec::new(
                name,
                TransportSpec::StreamableHttp {
                    url: url.clone(),
                    headers: headers.clone().unwrap_or_default(),
                },
            );
            spec.enabled = self.initially_enabled();
            spec.protocol_mode = protocol_mode;
            if let Some(ms) = startup {
                spec.connect_timeout = bounded_timeout(ms)?;
            }
            if let Some(ms) = catalog {
                spec.catalog_timeout = Some(bounded_timeout(ms)?);
            }
            if let Some(ms) = timeout.as_ref().and_then(|value| value.execution) {
                spec.call_timeout = bounded_timeout(ms)?;
            }
            return Ok(spec);
        }
        resolve_server(&parsed, &BTreeMap::new(), Platform::Desktop)
            .map(|resolved| {
                let mut spec = resolved.runtime;
                spec.protocol_mode = protocol_mode;
                spec
            })
            .map_err(|_| ApiError::invalid("Invalid MCP service configuration"))
    }
}

fn bounded_timeout(ms: u64) -> Result<Duration, ApiError> {
    if ms == 0 || ms > MAX_MCP_TIMEOUT_MS {
        return Err(ApiError::invalid("Invalid MCP timeout"));
    }
    Ok(Duration::from_millis(ms))
}

struct Entry {
    config: InputConfig,
    enabled: bool,
}

struct SessionGrant {
    directory: String,
    created_at_ms: i64,
    grants: ServiceAllowlist,
}

#[derive(Default)]
struct LocationState {
    entries: BTreeMap<String, Entry>,
    sessions: HashMap<String, SessionGrant>,
}

impl LocationState {
    fn dynamic_ids(&self) -> HashSet<String> {
        self.entries
            .iter()
            .filter(|(_, entry)| entry.enabled)
            .map(|(name, _)| name.clone())
            .collect()
    }

    fn refresh_grants(&self, dynamic: &HashSet<String>) {
        for grant in self.sessions.values() {
            grant.grants.replace_dynamic(dynamic.iter().cloned());
        }
    }

    fn revoke_service(&mut self, name: &str) {
        // A waiting approval holds a clone of this handle. Revoke that exact
        // handle before rotating; a later re-add must not revive it.
        for grant in self.sessions.values_mut() {
            grant.grants = grant.grants.revoke_and_rotate(name);
        }
    }
}

struct AccountProjection {
    root: PathBuf,
    private_chat: PathBuf,
}

impl AccountProjection {
    fn includes(&self, directory: &FilePath) -> bool {
        directory != self.root
            && directory != self.private_chat
            && std::fs::canonicalize(&self.private_chat)
                .map_or(true, |private_chat| directory != private_chat)
    }
}

struct GlobalService {
    config: InputConfig,
    owners: HashSet<PathBuf>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum OAuthAttemptStatus {
    Pending,
    Complete,
    Failed,
    Expired,
}

struct OAuthAttempt {
    directory: PathBuf,
    service: String,
    integration_id: String,
    config_key: InputConfig,
    created_ms: i64,
    expires_ms: i64,
    status: OAuthAttemptStatus,
    cancel: CancellationToken,
}

impl OAuthAttempt {
    fn time(&self) -> Value {
        json!({"created": self.created_ms, "expires": self.expires_ms})
    }

    fn public_status(&self) -> Value {
        let status = match self.status {
            OAuthAttemptStatus::Pending => "pending",
            OAuthAttemptStatus::Complete => "complete",
            OAuthAttemptStatus::Failed => "failed",
            OAuthAttemptStatus::Expired => "expired",
        };
        if self.status == OAuthAttemptStatus::Failed {
            json!({"status": status, "message": "MCP authorization failed", "time": self.time()})
        } else {
            json!({"status": status, "time": self.time()})
        }
    }
}

#[derive(Default)]
struct RegistryState {
    locations: HashMap<PathBuf, LocationState>,
    services: HashMap<String, GlobalService>,
    oauth_attempts: HashMap<String, OAuthAttempt>,
    // A live host edit wins over a still-pending account JSONC snapshot item.
    online_mutations: HashSet<(PathBuf, String)>,
    // Status only: never retain the snapshot configuration or credentials here.
    // A live delete may tombstone either a pending or failed snapshot item.
    account_bootstrap_status: HashMap<String, AccountBootstrapStatus>,
    // The host removes an account service from root, then repeats remove
    // across open work/chat directories that only saw its projection.
    account_deleted_names: HashSet<String>,
}

#[derive(Clone, Copy)]
enum AccountBootstrapStatus {
    Pending,
    Failed,
}

impl RegistryState {
    fn dynamic_ids_for(
        &self,
        directory: &FilePath,
        projection: Option<&AccountProjection>,
    ) -> HashSet<String> {
        let mut dynamic = projection
            .filter(|projection| projection.includes(directory))
            .and_then(|projection| self.locations.get(&projection.root))
            .map(LocationState::dynamic_ids)
            .unwrap_or_default();
        if let Some(location) = self.locations.get(directory) {
            // An explicit location entry takes precedence over an account
            // declaration using the same service name.
            dynamic.retain(|name| !location.entries.contains_key(name));
            dynamic.extend(location.dynamic_ids());
        }
        dynamic
    }

    fn refresh_location(
        &mut self,
        directory: &FilePath,
        projection: Option<&AccountProjection>,
        revoked_service: Option<&str>,
    ) {
        let dynamic = self.dynamic_ids_for(directory, projection);
        if let Some(location) = self.locations.get_mut(directory) {
            if let Some(name) = revoked_service {
                location.revoke_service(name);
            }
            location.refresh_grants(&dynamic);
        }
    }

    fn refresh_changed(
        &mut self,
        directory: &FilePath,
        projection: Option<&AccountProjection>,
        revoked_service: Option<&str>,
    ) {
        if projection.is_some_and(|projection| projection.root == directory) {
            for location in self.locations.keys().cloned().collect::<Vec<_>>() {
                self.refresh_location(&location, projection, revoked_service);
            }
        } else {
            self.refresh_location(directory, projection, revoked_service);
        }
    }

    fn cancel_service_attempts(&mut self, directory: &FilePath, service: &str) {
        self.oauth_attempts.retain(|_, attempt| {
            if attempt.directory == directory && attempt.service == service {
                attempt.cancel.cancel();
                false
            } else {
                true
            }
        });
    }
}

struct UrlHandoff {
    sender: Mutex<Option<oneshot::Sender<String>>>,
}

impl BrowserLauncher for UrlHandoff {
    fn open<'a>(&'a self, authorization_url: &'a str) -> BrowserFuture<'a> {
        Box::pin(async move {
            let sender = self
                .sender
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
                .ok_or(OAuthError::BrowserOpenFailed)?;
            sender
                .send(authorization_url.to_owned())
                .map_err(|_| OAuthError::BrowserOpenFailed)
        })
    }
}

pub(crate) struct McpRegistry {
    runtime: Arc<McpRuntime>,
    static_grants: Arc<McpServiceGrants>,
    session_guard: Option<Arc<McpSessionGate>>,
    account_projection: Option<AccountProjection>,
    state: Mutex<RegistryState>,
    operations: AsyncMutex<()>,
}

impl McpRegistry {
    pub(crate) fn new(runtime: Arc<McpRuntime>, static_grants: Arc<McpServiceGrants>) -> Self {
        Self {
            runtime,
            static_grants,
            session_guard: None,
            account_projection: None,
            state: Mutex::new(RegistryState::default()),
            operations: AsyncMutex::new(()),
        }
    }

    pub(crate) fn with_session_guard(mut self, guard: Arc<McpSessionGate>) -> Self {
        self.session_guard = Some(guard);
        self
    }

    /// The root is an identity boundary supplied by the host process, not
    /// inferred from a caller-controlled HTTP location.
    pub(crate) fn new_with_account_root(
        runtime: Arc<McpRuntime>,
        static_grants: Arc<McpServiceGrants>,
        account_root: PathBuf,
        private_chat: PathBuf,
    ) -> Result<Self, ApiError> {
        Self::new(runtime, static_grants).with_account_projection(account_root, private_chat)
    }

    /// Both paths come from the trusted desktop host, never an HTTP location
    /// query. The private chat folder keeps its narrower tool whitelist.
    fn with_account_projection(
        mut self,
        account_root: PathBuf,
        private_chat: PathBuf,
    ) -> Result<Self, ApiError> {
        let root = canonical_directory(
            account_root
                .to_str()
                .ok_or_else(|| ApiError::invalid("Invalid MCP account projection"))?,
        )?;
        if !private_chat.is_absolute() || private_chat == root {
            return Err(ApiError::invalid("Invalid MCP account projection"));
        }
        self.account_projection = Some(AccountProjection { root, private_chat });
        Ok(self)
    }

    /// Materialize the host's selected account JSONC entries. Legacy
    /// reserved linden_* IDs are not restored from account configuration;
    /// independent image and speech services need ordinary, non-reserved IDs.
    /// Stage snapshot names before HTTP accepts live edits. No network call.
    pub(crate) fn stage_account_services(
        &self,
        entries: &BTreeMap<String, Value>,
    ) -> Result<(), ApiError> {
        let root = self
            .account_projection
            .as_ref()
            .map(|projection| &projection.root)
            .ok_or_else(|| ApiError::unavailable_reason("MCP account projection is unavailable"))?;
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for name in entries.keys() {
            if !name.starts_with("linden_")
                && !state
                    .online_mutations
                    .contains(&(root.clone(), name.clone()))
                && !state
                    .locations
                    .get(root)
                    .is_some_and(|location| location.entries.contains_key(name))
            {
                state
                    .account_bootstrap_status
                    .entry(name.clone())
                    .or_insert(AccountBootstrapStatus::Pending);
            }
        }
        Ok(())
    }

    pub(crate) async fn bootstrap_account_services(
        &self,
        entries: BTreeMap<String, Value>,
    ) -> Result<Vec<(String, Result<(), ApiError>)>, ApiError> {
        let root = self
            .account_projection
            .as_ref()
            .map(|projection| projection.root.clone())
            .ok_or_else(|| ApiError::unavailable_reason("MCP account projection is unavailable"))?;
        self.stage_account_services(&entries)?;
        let mut results = Vec::new();
        for (name, value) in entries {
            if name.starts_with("linden_") {
                continue;
            }
            let result = serde_json::from_value::<InputConfig>(value)
                .map_err(|_| ApiError::invalid("Invalid MCP service configuration"));
            let result = match result {
                Ok(config) => {
                    self.add_from_bootstrap(root.clone(), name.clone(), config)
                        .await
                }
                Err(error) => Err(error),
            };
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.account_bootstrap_status.remove(&name);
            if result.is_err()
                && !state
                    .online_mutations
                    .contains(&(root.clone(), name.clone()))
                && !state
                    .locations
                    .get(&root)
                    .is_some_and(|location| location.entries.contains_key(&name))
            {
                state
                    .account_bootstrap_status
                    .insert(name.clone(), AccountBootstrapStatus::Failed);
            }
            results.push((name, result));
        }
        Ok(results)
    }

    pub(crate) fn grants_for_session(&self, session: &SessionInfo) -> ServiceAllowlist {
        let Ok(directory) = canonical_directory(&session.directory) else {
            return ServiceAllowlist::default();
        };
        // Check outside the registry lock: the host guard reads SessionStore.
        if self
            .session_guard
            .as_ref()
            .is_some_and(|guard| !guard(session))
        {
            return ServiceAllowlist::default();
        }
        let static_grants = self.static_grants.clone();
        let static_session = session.clone();
        let session_guard = self.session_guard.clone();
        let guarded_session = session.clone();
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.locations.entry(directory.clone()).or_default();
        let dynamic = state.dynamic_ids_for(&directory, self.account_projection.as_ref());
        let location = state
            .locations
            .get_mut(&directory)
            .expect("location exists");
        if location.sessions.get(&session.id).is_some_and(|grant| {
            grant.directory != session.directory || grant.created_at_ms != session.created_at_ms
        }) {
            // An old approval may still hold this handle. Replacing its whole
            // allowlist permanently revokes both static and dynamic IDs.
            if let Some(old) = location.sessions.remove(&session.id) {
                old.grants.replace(Vec::<String>::new());
            }
        }
        location
            .sessions
            .entry(session.id.clone())
            .or_insert_with(|| SessionGrant {
                directory: session.directory.clone(),
                created_at_ms: session.created_at_ms,
                grants: ServiceAllowlist::with_live_additions(move || {
                    (static_grants)(&static_session).service_ids()
                })
                .with_live_gate(move || {
                    session_guard
                        .as_ref()
                        .is_none_or(|guard| guard(&guarded_session))
                }),
            });
        location.refresh_grants(&dynamic);
        location
            .sessions
            .get(&session.id)
            .expect("session grant exists")
            .grants
            .clone()
    }

    fn oauth_service(
        &self,
        directory: &FilePath,
        integration: &str,
    ) -> Result<(String, InputConfig), ApiError> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let location = state
            .locations
            .get(directory)
            .ok_or_else(|| ApiError::invalid("MCP integration not found"))?;
        location
            .entries
            .iter()
            .find_map(|(name, entry)| {
                let InputConfig::Remote { url, .. } = &entry.config else {
                    return None;
                };
                (integration_id(name, url) == integration)
                    .then(|| (name.clone(), entry.config.clone()))
            })
            .ok_or_else(|| ApiError::invalid("MCP integration not found"))
    }

    fn integration_info(&self, directory: &FilePath, integration: &str) -> Result<Value, ApiError> {
        let (name, config) = self.oauth_service(directory, integration)?;
        if oauth_options(&config)?.is_none() {
            return Err(ApiError::invalid("MCP integration not found"));
        }
        Ok(json!({
            "id": integration,
            "name": name,
            "metadata": {"source": "mcp"},
            "methods": [{"id": integration, "type": "oauth", "label": name}],
            "connections": []
        }))
    }

    async fn begin_oauth(
        self: &Arc<Self>,
        directory: PathBuf,
        integration: String,
        method: String,
    ) -> Result<Value, ApiError> {
        if integration != method {
            return Err(ApiError::invalid("Invalid MCP OAuth method"));
        }
        let (service, config) = self.oauth_service(&directory, &integration)?;
        let mut options = oauth_options(&config)?
            .ok_or_else(|| ApiError::invalid("MCP authorization unavailable"))?;
        // The protected resource's exact challenge may include metadata or scopes.
        options.challenge = self
            .runtime
            .authorization_challenge(&service)
            .await
            .map_err(|_| unavailable())?;
        let created_ms = chrono::Utc::now().timestamp_millis();
        let expires_ms = created_ms + 120_000;
        let attempt_id = format!("con_{}", Uuid::new_v4());
        let cancel = CancellationToken::new();
        {
            // Registration changes use this same lock. Recheck after remote
            // metadata discovery so a removed or replaced service cannot
            // leave behind a live authorization attempt.
            let _operation = self.operations.lock().await;
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let current = state
                .locations
                .get(&directory)
                .and_then(|location| location.entries.get(&service))
                .is_some_and(|entry| entry.config.connection_key() == config.connection_key());
            if !current {
                return Err(ApiError::invalid("MCP integration not found"));
            }
            state
                .oauth_attempts
                .retain(|_, attempt| attempt.expires_ms > created_ms);
            if state.oauth_attempts.len() >= 64 {
                return Err(ApiError::unavailable_reason(
                    "Too many MCP authorization attempts",
                ));
            }
            state.oauth_attempts.insert(
                attempt_id.clone(),
                OAuthAttempt {
                    directory: directory.clone(),
                    service: service.clone(),
                    integration_id: integration.clone(),
                    config_key: config.connection_key(),
                    created_ms,
                    expires_ms,
                    status: OAuthAttemptStatus::Pending,
                    cancel: cancel.clone(),
                },
            );
        }
        let (send_url, receive_url) = oneshot::channel();
        let handoff = UrlHandoff {
            sender: Mutex::new(Some(send_url)),
        };
        let registry = Arc::clone(self);
        let task_id = attempt_id.clone();
        tokio::spawn(async move {
            let result = authorize_with_browser_cancellable(
                options,
                SharedOAuthCredentials::new(),
                &handoff,
                cancel,
            )
            .await;
            registry.finish_oauth(&task_id, result).await;
        });
        let url = match tokio::time::timeout(Duration::from_secs(15), receive_url).await {
            Ok(Ok(url)) => url,
            outcome => {
                let _ = self
                    .cancel_oauth(&directory, &integration, &attempt_id)
                    .await;
                return Err(match outcome {
                    Err(_) => ApiError::unavailable_reason("MCP authorization setup timed out"),
                    Ok(Err(_)) => ApiError::unavailable_reason("MCP authorization setup failed"),
                    Ok(Ok(_)) => unreachable!(),
                });
            }
        };
        Ok(json!({
            "attemptID": attempt_id,
            "url": url,
            "instructions": "Complete authorization in the system browser.",
            "mode": "auto",
            "time": {"created": created_ms, "expires": expires_ms}
        }))
    }

    async fn finish_oauth(&self, attempt_id: &str, result: Result<AuthorizedMcpOAuth, OAuthError>) {
        let _operation = self.operations.lock().await;
        let (directory, service, config_key) = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(attempt) = state.oauth_attempts.get_mut(attempt_id) else {
                return;
            };
            if attempt.status != OAuthAttemptStatus::Pending {
                return;
            }
            if chrono::Utc::now().timestamp_millis() >= attempt.expires_ms {
                attempt.cancel.cancel();
                attempt.status = OAuthAttemptStatus::Expired;
                return;
            }
            if attempt.cancel.is_cancelled() {
                return;
            }
            (
                attempt.directory.clone(),
                attempt.service.clone(),
                attempt.config_key.clone(),
            )
        };
        let status = match result {
            Ok(authorization) => {
                let current = {
                    let state = self
                        .state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    state
                        .locations
                        .get(&directory)
                        .and_then(|location| location.entries.get(&service))
                        .filter(|entry| entry.config.connection_key() == config_key)
                        .map(|entry| entry.config.clone())
                };
                match current {
                    Some(config) => {
                        self.attach_oauth(&directory, &service, &config, Arc::new(authorization))
                            .await
                    }
                    None => OAuthAttemptStatus::Failed,
                }
            }
            Err(OAuthError::TimedOut) => OAuthAttemptStatus::Expired,
            Err(_) => OAuthAttemptStatus::Failed,
        };
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(attempt) = state.oauth_attempts.get_mut(attempt_id) {
            if attempt.status == OAuthAttemptStatus::Pending {
                attempt.status = status;
            }
        }
    }

    async fn attach_oauth(
        &self,
        directory: &FilePath,
        name: &str,
        config: &InputConfig,
        authorization: Arc<AuthorizedMcpOAuth>,
    ) -> OAuthAttemptStatus {
        let Ok(mut spec) = config.spec(name, directory) else {
            return OAuthAttemptStatus::Failed;
        };
        let TransportSpec::StreamableHttp { url, headers } = spec.transport else {
            return OAuthAttemptStatus::Failed;
        };
        spec.transport = TransportSpec::StreamableHttpOAuth {
            url,
            headers,
            authorization,
        };
        if self.runtime.unregister(name).await.is_err()
            || self.runtime.register(spec).await.is_err()
        {
            return OAuthAttemptStatus::Failed;
        }
        if config.initially_enabled() && self.runtime.connect(name).await.is_err() {
            return OAuthAttemptStatus::Failed;
        }
        OAuthAttemptStatus::Complete
    }

    fn oauth_status(
        &self,
        directory: &FilePath,
        integration: &str,
        attempt_id: &str,
    ) -> Result<Value, ApiError> {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let attempt = state
            .oauth_attempts
            .get_mut(attempt_id)
            .filter(|attempt| {
                attempt.directory == directory && attempt.integration_id == integration
            })
            .ok_or_else(|| ApiError::invalid("MCP authorization attempt not found"))?;
        if attempt.status == OAuthAttemptStatus::Pending
            && chrono::Utc::now().timestamp_millis() >= attempt.expires_ms
        {
            attempt.cancel.cancel();
            attempt.status = OAuthAttemptStatus::Expired;
        }
        Ok(attempt.public_status())
    }

    async fn cancel_oauth(
        &self,
        directory: &FilePath,
        integration: &str,
        attempt_id: &str,
    ) -> Result<(), ApiError> {
        let _operation = self.operations.lock().await;
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let attempt = state
            .oauth_attempts
            .get(attempt_id)
            .filter(|attempt| {
                attempt.directory == directory && attempt.integration_id == integration
            })
            .ok_or_else(|| ApiError::invalid("MCP authorization attempt not found"))?;
        attempt.cancel.cancel();
        state.oauth_attempts.remove(attempt_id);
        Ok(())
    }

    async fn add(
        &self,
        directory: PathBuf,
        name: String,
        config: InputConfig,
    ) -> Result<(), ApiError> {
        self.add_inner(directory, name, config, false).await
    }

    async fn add_from_bootstrap(
        &self,
        directory: PathBuf,
        name: String,
        config: InputConfig,
    ) -> Result<(), ApiError> {
        self.add_inner(directory, name, config, true).await
    }

    async fn add_inner(
        &self,
        directory: PathBuf,
        name: String,
        config: InputConfig,
        bootstrap: bool,
    ) -> Result<(), ApiError> {
        valid_name(&name)?;
        let _operation = self.operations.lock().await;
        if bootstrap
            && self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .online_mutations
                .contains(&(directory.clone(), name.clone()))
        {
            // The host edited this service after the snapshot was read.
            // Applying the older value now would undo that live edit.
            return Ok(());
        }
        let spec = config.spec(&name, &directory)?;
        // Validate the new spec without touching the live slot. A failed
        // replacement must not discard the old working service.
        Self::validate_registration(&name, config.spec(&name, &directory)?).await?;
        let connection_key = config.connection_key();
        let (existing, other_owners) = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let existing = state
                .locations
                .get(&directory)
                .and_then(|location| location.entries.get(&name))
                .map(|entry| (entry.config.clone(), entry.enabled));
            let other = state
                .services
                .get(&name)
                .map(|global| global.owners.iter().any(|owner| owner != &directory))
                .unwrap_or(false);
            if state
                .services
                .get(&name)
                .is_some_and(|global| global.config.connection_key() != connection_key)
                && other
            {
                return Err(ApiError::unavailable_reason(
                    "MCP service name has a different configuration in another location",
                ));
            }
            (existing, other)
        };
        if let Some((old, old_enabled)) = &existing {
            if old.connection_key() != connection_key {
                if other_owners {
                    return Err(ApiError::unavailable_reason(
                        "Shared MCP service cannot be reconfigured",
                    ));
                }
                // Revoke first: a parked approval must not execute against
                // either the old or the replacement process during a swap.
                {
                    let mut state = self
                        .state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    state.cancel_service_attempts(&directory, &name);
                    let location = state
                        .locations
                        .get_mut(&directory)
                        .expect("location exists");
                    location
                        .entries
                        .get_mut(&name)
                        .expect("entry exists")
                        .enabled = false;
                    state.refresh_changed(
                        &directory,
                        self.account_projection.as_ref(),
                        Some(&name),
                    );
                }
                self.runtime
                    .unregister(&name)
                    .await
                    .map_err(|_| unavailable())?;
                if self.register(name.as_str(), spec).await.is_err() {
                    let restored = match old.spec(&name, &directory) {
                        Ok(old_spec) => self.register(name.as_str(), old_spec).await.is_ok(),
                        Err(_) => false,
                    };
                    let mut state = self
                        .state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if restored {
                        let location = state
                            .locations
                            .get_mut(&directory)
                            .expect("location exists");
                        location
                            .entries
                            .get_mut(&name)
                            .expect("entry exists")
                            .enabled = *old_enabled;
                        state.refresh_changed(&directory, self.account_projection.as_ref(), None);
                    } else {
                        // A vanished old slot must not leave a listed or
                        // executable ghost service behind.
                        state
                            .locations
                            .get_mut(&directory)
                            .expect("location exists")
                            .entries
                            .remove(&name);
                        state.refresh_changed(&directory, self.account_projection.as_ref(), None);
                        state.services.remove(&name);
                    }
                    return Err(unavailable());
                }
                let mut state = self
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                state
                    .services
                    .get_mut(&name)
                    .expect("service exists")
                    .config = connection_key.clone();
            }
        } else if self.runtime.status(&name).await.is_ok() {
            // An existing global service is usable only when it belongs to
            // this registry with an identical configuration.
            let state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !state
                .services
                .get(&name)
                .is_some_and(|global| global.config.connection_key() == connection_key)
            {
                return Err(ApiError::unavailable_reason(
                    "MCP service name is already registered",
                ));
            }
        } else {
            self.register(name.as_str(), spec)
                .await
                .map_err(|_| ApiError::invalid("Invalid MCP service configuration"))?;
        }
        {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state
                .services
                .entry(name.clone())
                .or_insert_with(|| GlobalService {
                    config: connection_key,
                    owners: HashSet::new(),
                })
                .owners
                .insert(directory.clone());
            let location = state.locations.entry(directory.clone()).or_default();
            location.entries.insert(
                name.clone(),
                Entry {
                    enabled: config.initially_enabled(),
                    config,
                },
            );
            if !bootstrap {
                state
                    .online_mutations
                    .insert((directory.clone(), name.clone()));
            }
            if self
                .account_projection
                .as_ref()
                .is_some_and(|projection| projection.root == directory)
            {
                state.account_deleted_names.remove(&name);
                state.account_bootstrap_status.remove(&name);
            }
            state.refresh_changed(&directory, self.account_projection.as_ref(), None);
        }
        self.reconcile_runtime(&name).await;
        Ok(())
    }

    async fn validate_registration(name: &str, spec: ServerSpec) -> Result<(), ApiError> {
        let isolated = McpRuntime::new();
        let result = if name == "linden_folder" {
            isolated.register_host_builtin(spec).await
        } else {
            isolated.register(spec).await
        };
        result.map_err(|_| ApiError::invalid("Invalid MCP service configuration"))
    }

    async fn register(
        &self,
        name: &str,
        spec: ServerSpec,
    ) -> Result<(), linden_mcp_runtime::RuntimeError> {
        if name == "linden_folder" {
            self.runtime.register_host_builtin(spec).await
        } else {
            self.runtime.register(spec).await
        }
    }

    async fn reconcile_runtime(&self, name: &str) {
        let any_enabled = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.services.get(name).is_some_and(|global| {
                global.owners.iter().any(|directory| {
                    state
                        .locations
                        .get(directory)
                        .and_then(|location| location.entries.get(name))
                        .is_some_and(|entry| entry.enabled)
                })
            })
        };
        // Failed connection is represented honestly by GET status. The old
        // write endpoint is a configuration operation, not an auth flow.
        let _ = self.runtime.set_enabled(name, any_enabled).await;
    }

    async fn remove(&self, directory: PathBuf, name: String) -> Result<(), ApiError> {
        let _operation = self.operations.lock().await;
        let last_owner = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let entry_exists = state
                .locations
                .get(&directory)
                .is_some_and(|location| location.entries.contains_key(&name));
            if !entry_exists {
                if self
                    .account_projection
                    .as_ref()
                    .is_some_and(|projection| projection.root == directory)
                    && state.account_bootstrap_status.remove(&name).is_some()
                {
                    state.account_deleted_names.insert(name.clone());
                    state.online_mutations.insert((directory, name));
                    return Ok(());
                }
                if self
                    .account_projection
                    .as_ref()
                    .is_some_and(|projection| projection.root != directory)
                    && state.account_deleted_names.contains(&name)
                {
                    // The account entry was just removed; this location had
                    // only inherited it, so the host's repeated delete
                    // is an idempotent no-op.
                    return Ok(());
                }
                return Err(not_found(&name));
            }
            state
                .locations
                .get_mut(&directory)
                .expect("entry location exists")
                .entries
                .remove(&name);
            state
                .online_mutations
                .insert((directory.clone(), name.clone()));
            if self
                .account_projection
                .as_ref()
                .is_some_and(|projection| projection.root == directory)
            {
                state.account_deleted_names.insert(name.clone());
                state.account_bootstrap_status.remove(&name);
            }
            state.refresh_changed(&directory, self.account_projection.as_ref(), Some(&name));
            state.cancel_service_attempts(&directory, &name);
            let global = state.services.get_mut(&name).ok_or_else(unavailable)?;
            global.owners.remove(&directory);
            if global.owners.is_empty() {
                state.services.remove(&name);
                true
            } else {
                false
            }
        };
        if last_owner {
            self.runtime
                .unregister(&name)
                .await
                .map_err(|_| unavailable())?;
        } else {
            self.reconcile_runtime(&name).await;
        }
        Ok(())
    }

    async fn set_enabled(
        &self,
        directory: PathBuf,
        name: String,
        enabled: bool,
    ) -> Result<(), ApiError> {
        let _operation = self.operations.lock().await;
        {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let location = state
                .locations
                .get_mut(&directory)
                .ok_or_else(|| not_found(&name))?;
            let entry = location
                .entries
                .get_mut(&name)
                .ok_or_else(|| not_found(&name))?;
            let revoked = entry.enabled && !enabled;
            entry.enabled = enabled;
            state
                .online_mutations
                .insert((directory.clone(), name.clone()));
            if self
                .account_projection
                .as_ref()
                .is_some_and(|projection| projection.root == directory)
            {
                state.account_bootstrap_status.remove(&name);
            }
            state.refresh_changed(
                &directory,
                self.account_projection.as_ref(),
                revoked.then_some(name.as_str()),
            );
            if revoked {
                state.cancel_service_attempts(&directory, &name);
            }
        }
        self.reconcile_runtime(&name).await;
        Ok(())
    }

    /// Session-facing status includes the directory's own entries and, when
    /// projected here, account-root services. An explicit directory entry
    /// wins over the account declaration with the same name, just as grants do.
    pub(crate) async fn list_for_session(&self, directory: &FilePath) -> Vec<Value> {
        let mut visible = self.list(directory).await;
        let account_root = self
            .account_projection
            .as_ref()
            .filter(|projection| projection.includes(directory))
            .map(|projection| projection.root.clone());
        if let Some(root) = account_root {
            let names = visible
                .iter()
                .filter_map(|row| row["name"].as_str().map(str::to_owned))
                .collect::<HashSet<_>>();
            visible.extend(self.list(&root).await.into_iter().filter(|row| {
                row["name"]
                    .as_str()
                    .is_some_and(|name| !names.contains(name))
            }));
            visible.sort_by(|left, right| left["name"].as_str().cmp(&right["name"].as_str()));
        }
        visible
    }

    async fn list(&self, directory: &FilePath) -> Vec<Value> {
        let (entries, snapshot_status) = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let entries = state
                .locations
                .get(directory)
                .map(|location| {
                    location
                        .entries
                        .iter()
                        .map(|(name, entry)| {
                            let integration = match &entry.config {
                                InputConfig::Remote { url, .. }
                                    if oauth_options(&entry.config).ok().flatten().is_some() =>
                                {
                                    Some(integration_id(name, url))
                                }
                                _ => None,
                            };
                            (name.clone(), entry.enabled, integration)
                        })
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            let snapshot_status = if self
                .account_projection
                .as_ref()
                .is_some_and(|projection| projection.root == directory)
            {
                state
                    .account_bootstrap_status
                    .iter()
                    .filter(|(name, _)| {
                        !state
                            .locations
                            .get(directory)
                            .is_some_and(|location| location.entries.contains_key(*name))
                    })
                    .map(|(name, status)| (name.clone(), *status))
                    .collect::<Vec<_>>()
            } else {
                Vec::new()
            };
            (entries, snapshot_status)
        };
        let mut result = Vec::with_capacity(entries.len() + snapshot_status.len());
        for (name, enabled, integration) in entries {
            let status = if !enabled {
                json!({"status":"disabled"})
            } else {
                match self.runtime.status(&name).await {
                    Ok(status) => match status.state {
                        ConnectionState::Ready => json!({"status":"connected"}),
                        ConnectionState::Disabled => json!({"status":"disabled"}),
                        ConnectionState::Disconnected | ConnectionState::Connecting => {
                            json!({"status":"pending"})
                        }
                        ConnectionState::AuthorizationRequired => {
                            json!({"status":"needs_auth","error":"MCP authorization required"})
                        }
                        ConnectionState::DiscoveryFailed => {
                            json!({"status":"failed","error":"MCP tool discovery failed"})
                        }
                        ConnectionState::Failed => {
                            json!({"status":"failed","error":"MCP connection failed"})
                        }
                    },
                    Err(_) => json!({"status":"failed","error":"MCP service unavailable"}),
                }
            };
            let mut row = json!({"name":name,"status":status});
            if let Some(integration) = integration {
                row["integrationID"] = json!(integration);
            }
            result.push(row);
        }
        for (name, state) in snapshot_status {
            let status = match state {
                AccountBootstrapStatus::Pending => json!({"status":"pending"}),
                AccountBootstrapStatus::Failed => {
                    json!({"status":"failed","error":"MCP service could not be restored"})
                }
            };
            result.push(json!({"name":name,"status":status}));
        }
        result.sort_by(|left, right| left["name"].as_str().cmp(&right["name"].as_str()));
        result
    }
}

fn valid_name(name: &str) -> Result<(), ApiError> {
    if name.is_empty()
        || name.len() > 64
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
    {
        return Err(ApiError::invalid("Invalid MCP service name"));
    }
    Ok(())
}

fn canonical_directory(directory: &str) -> Result<PathBuf, ApiError> {
    if directory.is_empty()
        || directory.len() > MAX_LOCATION_BYTES
        || !FilePath::new(directory).is_absolute()
    {
        return Err(ApiError::invalid("Invalid MCP location"));
    }
    let path =
        std::fs::canonicalize(directory).map_err(|_| ApiError::invalid("Invalid MCP location"))?;
    if !path.is_dir() {
        return Err(ApiError::invalid("Invalid MCP location"));
    }
    Ok(path)
}

fn requested_location(
    query: Result<Query<LocationQuery>, QueryRejection>,
) -> Result<PathBuf, ApiError> {
    let Query(query) = query.map_err(|_| ApiError::invalid("Invalid MCP location"))?;
    canonical_directory(
        query
            .directory
            .as_deref()
            .ok_or_else(|| ApiError::invalid("Missing MCP location"))?,
    )
}

fn registry(state: &ServerState) -> Result<&Arc<McpRegistry>, ApiError> {
    state
        .mcp_registry
        .as_ref()
        .ok_or_else(|| ApiError::unavailable_reason("Dynamic MCP registry is unavailable"))
}

fn unavailable() -> ApiError {
    ApiError::unavailable_reason("MCP runtime operation failed")
}

fn not_found(name: &str) -> ApiError {
    ApiError {
        status: StatusCode::NOT_FOUND,
        tag: "McpServerNotFoundError",
        message: "MCP service not found",
        id: Some(name.to_owned()),
    }
}

pub(crate) async fn list(
    State(state): State<ServerState>,
    query: Result<Query<LocationQuery>, QueryRejection>,
) -> Result<Json<Value>, ApiError> {
    let directory = requested_location(query)?;
    let data = if let Some(private) = &state.private_mcp_list {
        private.list(&directory).await?
    } else {
        registry(&state)?.list(&directory).await
    };
    Ok(Json(
        json!({"location":{"directory":directory.to_string_lossy()},"data":data}),
    ))
}

pub(crate) async fn add(
    State(state): State<ServerState>,
    Path(name): Path<String>,
    query: Result<Query<LocationQuery>, QueryRejection>,
    body: Result<Json<AddBody>, JsonRejection>,
) -> Result<StatusCode, ApiError> {
    let directory = requested_location(query)?;
    let Json(body) = body.map_err(|_| ApiError::invalid("Invalid MCP service configuration"))?;
    registry(&state)?.add(directory, name, body.config).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn remove(
    State(state): State<ServerState>,
    Path(name): Path<String>,
    query: Result<Query<LocationQuery>, QueryRejection>,
) -> Result<StatusCode, ApiError> {
    let directory = requested_location(query)?;
    registry(&state)?.remove(directory, name).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn connect(
    State(state): State<ServerState>,
    Path(name): Path<String>,
    query: Result<Query<LocationQuery>, QueryRejection>,
) -> Result<StatusCode, ApiError> {
    let directory = requested_location(query)?;
    registry(&state)?.set_enabled(directory, name, true).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn disconnect(
    State(state): State<ServerState>,
    Path(name): Path<String>,
    query: Result<Query<LocationQuery>, QueryRejection>,
) -> Result<StatusCode, ApiError> {
    let directory = requested_location(query)?;
    registry(&state)?
        .set_enabled(directory, name, false)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OAuthConnectBody {
    #[serde(rename = "methodID")]
    method_id: String,
    label: Option<String>,
    answer: Option<Value>,
}

pub(crate) async fn integration_get(
    State(state): State<ServerState>,
    Path(integration): Path<String>,
    query: Result<Query<LocationQuery>, QueryRejection>,
) -> Result<Json<Value>, ApiError> {
    let directory = requested_location(query)?;
    let data = registry(&state)?.integration_info(&directory, &integration)?;
    Ok(Json(
        json!({"location":{"directory":directory.to_string_lossy()},"data":data}),
    ))
}

pub(crate) async fn oauth_connect(
    State(state): State<ServerState>,
    Path(integration): Path<String>,
    query: Result<Query<LocationQuery>, QueryRejection>,
    body: Result<Json<OAuthConnectBody>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let directory = requested_location(query)?;
    let Json(body) = body.map_err(|_| ApiError::invalid("Invalid MCP authorization request"))?;
    if body.label.is_some() || body.answer.is_some() {
        return Err(ApiError::invalid(
            "MCP authorization answers are unavailable",
        ));
    }
    let data = registry(&state)?
        .begin_oauth(directory.clone(), integration, body.method_id)
        .await?;
    Ok(Json(
        json!({"location":{"directory":directory.to_string_lossy()},"data":data}),
    ))
}

pub(crate) async fn oauth_status(
    State(state): State<ServerState>,
    Path((integration, attempt)): Path<(String, String)>,
    query: Result<Query<LocationQuery>, QueryRejection>,
) -> Result<Json<Value>, ApiError> {
    let directory = requested_location(query)?;
    let data = registry(&state)?.oauth_status(&directory, &integration, &attempt)?;
    Ok(Json(
        json!({"location":{"directory":directory.to_string_lossy()},"data":data}),
    ))
}

pub(crate) async fn oauth_cancel(
    State(state): State<ServerState>,
    Path((integration, attempt)): Path<(String, String)>,
    query: Result<Query<LocationQuery>, QueryRejection>,
) -> Result<StatusCode, ApiError> {
    let directory = requested_location(query)?;
    registry(&state)?
        .cancel_oauth(&directory, &integration, &attempt)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use super::*;
    use linden_mcp_tool_bridge::McpToolBridge;
    use tempfile::TempDir;

    fn session(directory: &FilePath) -> SessionInfo {
        SessionInfo {
            mode: linden_session_store::SessionMode::Work,
            id: "ses_legacy_mcp".into(),
            parent_id: None,
            directory: directory.to_string_lossy().into_owned(),
            title: None,
            permissions: None,
            metadata: None,
            created_at_ms: 0,
            updated_at_ms: 0,
            staged_revert: false,
        }
    }

    fn disabled_remote(url: &str) -> InputConfig {
        InputConfig::Remote {
            url: url.into(),
            headers: None,
            oauth: None,
            disabled: Some(true),
            codemode: Some(true),
            timeout: None,
            protocol: None,
        }
    }

    #[tokio::test]
    async fn oauth_attempt_expires_and_cancellation_removes_it() {
        let temp = TempDir::new().unwrap();
        let directory = std::fs::canonicalize(temp.path()).unwrap();
        let bridge = McpToolBridge::new(tokio::runtime::Handle::current());
        let registry =
            McpRegistry::new(bridge.runtime(), Arc::new(|_| ServiceAllowlist::default()));
        let integration = "mcp_test";
        let expired_token = CancellationToken::new();
        let cancel_token = CancellationToken::new();
        let now = chrono::Utc::now().timestamp_millis();
        {
            let mut state = registry
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for (id, expires_ms, token) in [
                ("con_expired", now - 1, expired_token.clone()),
                ("con_cancel", now + 120_000, cancel_token.clone()),
            ] {
                state.oauth_attempts.insert(
                    id.into(),
                    OAuthAttempt {
                        directory: directory.clone(),
                        service: "sample".into(),
                        integration_id: integration.into(),
                        config_key: disabled_remote("http://127.0.0.1:9/mcp"),
                        created_ms: now - 1_000,
                        expires_ms,
                        status: OAuthAttemptStatus::Pending,
                        cancel: token,
                    },
                );
            }
        }
        let expired = registry
            .oauth_status(&directory, integration, "con_expired")
            .unwrap();
        assert_eq!(expired["status"], "expired");
        assert!(expired_token.is_cancelled());
        registry
            .cancel_oauth(&directory, integration, "con_cancel")
            .await
            .unwrap();
        assert!(cancel_token.is_cancelled());
        assert!(registry
            .oauth_status(&directory, integration, "con_cancel")
            .is_err());
    }

    #[tokio::test]
    async fn directory_handle_is_live_during_registration_and_removal() {
        let temp = TempDir::new().unwrap();
        let bridge = McpToolBridge::new(tokio::runtime::Handle::current());
        let registry = McpRegistry::new(
            bridge.runtime(),
            Arc::new(|_| ServiceAllowlist::new(["host_static".into()])),
        );
        let session = session(temp.path());
        let parked_approval_grants = registry.grants_for_session(&session);
        assert_eq!(
            parked_approval_grants.service_ids(),
            HashSet::from(["host_static".into()])
        );
        let directory = std::fs::canonicalize(temp.path()).unwrap();
        registry
            .add(
                directory.clone(),
                "dynamic".into(),
                disabled_remote("http://127.0.0.1:9/mcp"),
            )
            .await
            .unwrap();
        // A disabled service never gains a tool grant.
        assert_eq!(
            parked_approval_grants.service_ids(),
            HashSet::from(["host_static".into()])
        );
        registry
            .set_enabled(directory.clone(), "dynamic".into(), true)
            .await
            .unwrap();
        assert!(parked_approval_grants.service_ids().contains("dynamic"));
        registry.remove(directory, "dynamic".into()).await.unwrap();
        // The old cloned handle is the one a waiting tool approval holds.
        assert_eq!(
            parked_approval_grants.service_ids(),
            HashSet::from(["host_static".into()])
        );
    }

    #[tokio::test]
    async fn static_host_revoke_reaches_waiting_session_grant() {
        let temp = TempDir::new().unwrap();
        let bridge = McpToolBridge::new(tokio::runtime::Handle::current());
        let host_grants = ServiceAllowlist::new(["host_static".into()]);
        let other_host_grants = ServiceAllowlist::new(["other_static".into()]);
        let source = host_grants.clone();
        let other_source = other_host_grants.clone();
        let registry = McpRegistry::new(
            bridge.runtime(),
            Arc::new(move |session| {
                if session.id == "ses_other" {
                    other_source.clone()
                } else {
                    source.clone()
                }
            }),
        );
        let session = session(temp.path());
        let mut other_session = session.clone();
        other_session.id = "ses_other".into();
        let parked_approval_grants = registry.grants_for_session(&session);
        let other_grants = registry.grants_for_session(&other_session);
        assert!(parked_approval_grants.service_ids().contains("host_static"));
        assert_eq!(
            other_grants.service_ids(),
            HashSet::from(["other_static".into()])
        );
        host_grants.replace(Vec::<String>::new());
        assert!(
            !parked_approval_grants.service_ids().contains("host_static"),
            "a static host revocation must invalidate an already-issued session grant"
        );
        assert_eq!(
            other_grants.service_ids(),
            HashSet::from(["other_static".into()]),
            "one session's host revocation must not change another session's grants"
        );
    }

    #[tokio::test]
    async fn sessions_in_one_directory_keep_distinct_static_grants() {
        let temp = TempDir::new().unwrap();
        let bridge = McpToolBridge::new(tokio::runtime::Handle::current());
        let registry = McpRegistry::new(
            bridge.runtime(),
            Arc::new(|session| ServiceAllowlist::new([format!("static_{}", session.id)])),
        );
        let first = session(temp.path());
        let mut second = first.clone();
        second.id = "ses_other".into();
        let grant_first = registry.grants_for_session(&first);
        let grant_second = registry.grants_for_session(&second);
        assert_eq!(
            grant_first.service_ids(),
            HashSet::from(["static_ses_legacy_mcp".into()])
        );
        assert_eq!(
            grant_second.service_ids(),
            HashSet::from(["static_ses_other".into()])
        );
        let directory = std::fs::canonicalize(temp.path()).unwrap();
        registry
            .add(
                directory.clone(),
                "dynamic".into(),
                disabled_remote("http://127.0.0.1:9/mcp"),
            )
            .await
            .unwrap();
        registry
            .set_enabled(directory.clone(), "dynamic".into(), true)
            .await
            .unwrap();
        assert_eq!(
            grant_first.service_ids(),
            HashSet::from(["static_ses_legacy_mcp".into(), "dynamic".into()])
        );
        assert_eq!(
            grant_second.service_ids(),
            HashSet::from(["static_ses_other".into(), "dynamic".into()])
        );
        registry.remove(directory, "dynamic".into()).await.unwrap();
        assert_eq!(
            grant_first.service_ids(),
            HashSet::from(["static_ses_legacy_mcp".into()])
        );
        assert_eq!(
            grant_second.service_ids(),
            HashSet::from(["static_ses_other".into()])
        );
    }

    #[tokio::test]
    async fn issued_dynamic_grants_deny_archived_moved_and_deleted_sessions() {
        use linden_session_store::{
            CreateSession, SessionStore, SessionWorkspace, UpdateCoreSession,
        };

        let temp = TempDir::new().unwrap();
        let first = temp.path().join("first");
        let second = temp.path().join("second");
        std::fs::create_dir_all(&first).unwrap();
        std::fs::create_dir_all(&second).unwrap();
        let first = first.canonicalize().unwrap();
        let second = second.canonicalize().unwrap();
        let mut store = SessionStore::in_memory().unwrap();
        for id in ["ses_archived", "ses_moved", "ses_deleted"] {
            store
                .create_core_session(
                    CreateSession {
                        id: id.into(),
                        parent_id: None,
                        directory: Some(first.to_string_lossy().into_owned()),
                        title: None,
                        permissions: None,
                        metadata: None,
                        now_ms: 1,
                    },
                    Some((
                        &SessionWorkspace {
                            folders: vec![first.to_string_lossy().into_owned()],
                            ..SessionWorkspace::default()
                        },
                        &serde_json::json!([]),
                    )),
                )
                .unwrap();
        }
        let store = Arc::new(Mutex::new(store));
        let registry = McpRegistry::new(
            McpToolBridge::new(tokio::runtime::Handle::current()).runtime(),
            Arc::new(|_| ServiceAllowlist::default()),
        )
        .with_session_guard(crate::current_session_mcp_gate(store.clone()));
        // Populate the directory grant without connecting a network transport.
        registry
            .state
            .lock()
            .unwrap()
            .locations
            .entry(first.clone())
            .or_default()
            .entries
            .insert(
                "dynamic".into(),
                Entry {
                    config: disabled_remote("http://127.0.0.1:9/mcp"),
                    enabled: true,
                },
            );
        let grants: Vec<_> = ["ses_archived", "ses_moved", "ses_deleted"]
            .iter()
            .map(|id| {
                let session = store.lock().unwrap().get_session(id).unwrap().unwrap();
                registry.grants_for_session(&session)
            })
            .collect();
        for grant in &grants {
            assert!(grant.service_ids().contains("dynamic"));
        }
        {
            let mut store = store.lock().unwrap();
            store
                .update_core_session(
                    "ses_archived",
                    UpdateCoreSession {
                        title: None,
                        metadata: None,
                        archived: Some(true),
                        now_ms: 2,
                    },
                    |_| false,
                )
                .unwrap();
            store
                .move_core_conversation_when_idle("ses_moved", second.to_str().unwrap(), 2, |_| {
                    false
                })
                .unwrap();
            store.delete_core_session("ses_deleted", |_| false).unwrap();
        }
        for grant in &grants {
            assert!(grant.service_ids().is_empty());
        }

        // Reusing an ID in the same directory creates a distinct session.
        // Its fresh handle must work while the deleted session's handle stays
        // permanently revoked, including after registry maintenance.
        let recreated = store
            .lock()
            .unwrap()
            .create_core_session(
                CreateSession {
                    id: "ses_deleted".into(),
                    parent_id: None,
                    directory: Some(first.to_string_lossy().into_owned()),
                    title: None,
                    permissions: None,
                    metadata: None,
                    now_ms: 3,
                },
                Some((
                    &SessionWorkspace {
                        folders: vec![first.to_string_lossy().into_owned()],
                        ..SessionWorkspace::default()
                    },
                    &serde_json::json!([]),
                )),
            )
            .unwrap();
        let fresh = registry.grants_for_session(&recreated);
        assert!(fresh.service_ids().contains("dynamic"));
        assert!(grants[2].service_ids().is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn deleting_account_service_during_pending_approval_denies_real_mcp_call() {
        use axum::Router;
        use linden_tool_api::{NeverCancel, ResolvedRequest, ToolCall, ToolExecutor, ToolOutcome};
        use linden_tool_router::{AskEveryTime, BackendFailure, LocalBackend, ToolRouter};
        use rmcp::{
            model::{
                CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock,
                ListToolsResult, ServerCapabilities, ServerConfig, Tool,
            },
            service::{RequestContext, RoleServer},
            transport::streamable_http_server::{
                session::local::LocalSessionManager, StreamableHttpServerConfig,
                StreamableHttpService,
            },
            ServerHandler,
        };
        use serde_json::Map;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::net::TcpListener;
        use tokio_util::sync::CancellationToken;

        #[derive(Clone)]
        struct Echo(Arc<AtomicUsize>);
        impl ServerHandler for Echo {
            fn get_info(&self) -> ServerConfig {
                ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            }
            async fn list_tools(
                &self,
                _: Option<rmcp::model::PaginatedRequestParams>,
                _: RequestContext<RoleServer>,
            ) -> Result<ListToolsResult, rmcp::ErrorData> {
                Ok(ListToolsResult::with_all_items(vec![Tool::new(
                    "echo",
                    "Echo",
                    Arc::new(Default::default()),
                )]))
            }
            async fn call_tool(
                &self,
                _: CallToolRequestParams,
                _: RequestContext<RoleServer>,
            ) -> Result<CallToolResponse, rmcp::ErrorData> {
                self.0.fetch_add(1, Ordering::SeqCst);
                Ok(CallToolResult::success(vec![ContentBlock::text("called")]).into())
            }
        }
        struct NoLocal;
        impl LocalBackend for NoLocal {
            fn invoke(
                &mut self,
                _: &str,
                _: &Map<String, Value>,
                _: Option<&FilePath>,
                _: &dyn linden_tool_api::Cancellation,
            ) -> Result<Value, BackendFailure> {
                Err(BackendFailure::Denied)
            }
        }

        let calls = Arc::new(AtomicUsize::new(0));
        let shutdown = CancellationToken::new();
        let config = StreamableHttpServerConfig::default()
            .with_legacy_session_mode(true)
            .with_json_response(true)
            .with_sse_keep_alive(None)
            .with_cancellation_token(shutdown.clone());
        let service: StreamableHttpService<Echo, LocalSessionManager> = StreamableHttpService::new(
            {
                let echo = Echo(calls.clone());
                move || Ok::<_, std::io::Error>(echo.clone())
            },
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
        let temp = TempDir::new().unwrap();
        let account_root = temp.path().join("account");
        let work = temp.path().join("work");
        std::fs::create_dir_all(&account_root).unwrap();
        std::fs::create_dir_all(&work).unwrap();
        let directory = std::fs::canonicalize(account_root).unwrap();
        let bridge = McpToolBridge::new(tokio::runtime::Handle::current());
        let registry = McpRegistry::new_with_account_root(
            bridge.runtime(),
            Arc::new(|_| ServiceAllowlist::default()),
            directory.clone(),
            directory.join("chat-workspace"),
        )
        .unwrap();
        let session = session(&work);
        let grants = registry.grants_for_session(&session);
        registry
            .add(
                directory.clone(),
                "dynamic".into(),
                InputConfig::Remote {
                    url: format!("http://{address}/mcp"),
                    headers: None,
                    oauth: None,
                    disabled: None,
                    codemode: Some(false),
                    timeout: Some(InputTimeout {
                        startup: Some(5_000),
                        catalog: None,
                        execution: Some(5_000),
                    }),
                    protocol: Some("auto".into()),
                },
            )
            .await
            .unwrap();
        let scoped = bridge.restrict_to_services(grants);
        assert_eq!(scoped.tools_for_model_step().await.services.len(), 1);
        let tool = ToolCall {
            id: "call-1".into(),
            name: "dynamic_echo".into(),
            input: json!({}),
        };
        let mut router: ToolRouter<NoLocal, McpToolBridge, AskEveryTime> =
            ToolRouter::new(NoLocal, scoped.clone());
        router
            .register_mcp("dynamic_echo", "dynamic", "echo", "dynamic.echo")
            .unwrap();
        assert!(matches!(
            router.execute(&tool, None, &NeverCancel),
            Ok(ToolOutcome::Pause { .. })
        ));
        registry
            .remove(directory.clone(), "dynamic".into())
            .await
            .unwrap();
        registry
            .add(
                directory,
                "dynamic".into(),
                InputConfig::Remote {
                    url: format!("http://{address}/mcp"),
                    headers: None,
                    oauth: None,
                    disabled: None,
                    codemode: Some(false),
                    timeout: Some(InputTimeout {
                        startup: Some(5_000),
                        catalog: None,
                        execution: Some(5_000),
                    }),
                    protocol: Some("auto".into()),
                },
            )
            .await
            .unwrap();
        let approved = ResolvedRequest {
            kind: linden_tool_api::RequestKind::Permission,
            response: json!({"decision":"once"}),
            request_payload: Value::Null,
        };
        let result = tokio::task::spawn_blocking(move || {
            router.execute(&tool, Some(&approved), &NeverCancel)
        })
        .await
        .unwrap()
        .unwrap();
        assert!(
            matches!(result, ToolOutcome::Failed(ref reason) if reason == "tool_access_denied")
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(scoped.tools_for_model_step().await.services.is_empty());
        shutdown.cancel();
        server.abort();
    }

    #[tokio::test]
    async fn account_root_projects_to_work_sessions_and_revokes_cloned_grants() {
        let temp = TempDir::new().unwrap();
        let root = temp.path().join("engine");
        let private_chat = root.join("chat-workspace");
        let first = temp.path().join("work-first");
        let second = temp.path().join("work-second");
        let future = temp.path().join("work-future");
        for directory in [&root, &private_chat, &first, &second, &future] {
            std::fs::create_dir_all(directory).unwrap();
        }
        let root = std::fs::canonicalize(root).unwrap();
        let bridge = McpToolBridge::new(tokio::runtime::Handle::current());
        let registry = McpRegistry::new_with_account_root(
            bridge.runtime(),
            Arc::new(|_| ServiceAllowlist::default()),
            root.clone(),
            private_chat.clone(),
        )
        .unwrap();
        // Sessions may have been created before the host restores its JSONC.
        let parked_first = registry.grants_for_session(&session(&first));
        let parked_second = registry.grants_for_session(&session(&second));
        let private_grant = registry.grants_for_session(&session(&private_chat));
        assert!(parked_first.service_ids().is_empty());
        assert!(parked_second.service_ids().is_empty());

        registry
            .add(
                root.clone(),
                "account_service".into(),
                disabled_remote("http://127.0.0.1:9/mcp"),
            )
            .await
            .unwrap();
        registry
            .set_enabled(root.clone(), "account_service".into(), true)
            .await
            .unwrap();
        assert!(parked_first.service_ids().contains("account_service"));
        assert!(parked_second.service_ids().contains("account_service"));
        assert!(!private_grant.service_ids().contains("account_service"));

        registry
            .set_enabled(root.clone(), "account_service".into(), false)
            .await
            .unwrap();
        assert!(!parked_first.service_ids().contains("account_service"));
        assert!(!parked_second.service_ids().contains("account_service"));
        registry
            .set_enabled(root.clone(), "account_service".into(), true)
            .await
            .unwrap();
        // A waiting approval keeps its old clone; re-enabling cannot revive it.
        assert!(!parked_first.service_ids().contains("account_service"));
        assert!(!parked_second.service_ids().contains("account_service"));
        let listed_first = registry.grants_for_session(&session(&first));
        let listed_second = registry.grants_for_session(&session(&second));
        assert!(listed_first.service_ids().contains("account_service"));
        assert!(listed_second.service_ids().contains("account_service"));

        registry
            .remove(root, "account_service".into())
            .await
            .unwrap();
        assert!(!listed_first.service_ids().contains("account_service"));
        assert!(!listed_second.service_ids().contains("account_service"));
        assert!(!registry
            .grants_for_session(&session(&future))
            .service_ids()
            .contains("account_service"));
    }

    #[tokio::test]
    async fn non_root_service_stays_in_its_location_with_account_projection() {
        let temp = TempDir::new().unwrap();
        let root = temp.path().join("engine");
        let first = temp.path().join("work-first");
        let second = temp.path().join("work-second");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&first).unwrap();
        std::fs::create_dir_all(&second).unwrap();
        let bridge = McpToolBridge::new(tokio::runtime::Handle::current());
        let registry = McpRegistry::new_with_account_root(
            bridge.runtime(),
            Arc::new(|_| ServiceAllowlist::default()),
            root.clone(),
            root.join("chat-workspace"),
        )
        .unwrap();
        let first_grant = registry.grants_for_session(&session(&first));
        let second_grant = registry.grants_for_session(&session(&second));
        registry
            .add(
                std::fs::canonicalize(&first).unwrap(),
                "project_only".into(),
                disabled_remote("http://127.0.0.1:9/mcp"),
            )
            .await
            .unwrap();
        registry
            .set_enabled(
                std::fs::canonicalize(&first).unwrap(),
                "project_only".into(),
                true,
            )
            .await
            .unwrap();
        assert!(first_grant.service_ids().contains("project_only"));
        assert!(!second_grant.service_ids().contains("project_only"));
        assert!(!registry
            .grants_for_session(&session(&root))
            .service_ids()
            .contains("project_only"));
    }

    #[tokio::test]
    async fn account_bootstrap_reports_entries_without_exposing_config_and_skips_builtins() {
        let temp = TempDir::new().unwrap();
        let root = temp.path().join("engine");
        let work = temp.path().join("work");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&work).unwrap();
        let bridge = McpToolBridge::new(tokio::runtime::Handle::current());
        let registry = McpRegistry::new_with_account_root(
            bridge.runtime(),
            Arc::new(|_| ServiceAllowlist::default()),
            root.clone(),
            root.join("chat-workspace"),
        )
        .unwrap();
        let results = registry
            .bootstrap_account_services(BTreeMap::from([
                (
                    "account_service".into(),
                    json!({"type": "remote", "url": "http://127.0.0.1:9/mcp", "disabled": true}),
                ),
                ("broken".into(), json!({"type": "remote"})),
                (
                    "linden_folder".into(),
                    json!({"type": "remote", "url": "http://127.0.0.1:9/mcp"}),
                ),
            ]))
            .await
            .unwrap();
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].0, "account_service");
        assert!(results[0].1.is_ok());
        assert_eq!(results[1].0, "broken");
        assert!(results[1].1.is_err());
        let rows = registry.list(&std::fs::canonicalize(&root).unwrap()).await;
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["name"], "account_service");
        assert_eq!(rows[0]["status"]["status"], "disabled");
        assert_eq!(rows[1]["name"], "broken");
        assert_eq!(rows[1]["status"]["status"], "failed");
        assert!(!rows.iter().any(|row| row["name"] == "linden_folder"));
        registry
            .remove(std::fs::canonicalize(&root).unwrap(), "broken".into())
            .await
            .unwrap();
        assert_eq!(
            registry
                .list(&std::fs::canonicalize(&root).unwrap())
                .await
                .len(),
            1
        );
        assert!(!registry
            .grants_for_session(&session(&work))
            .service_ids()
            .contains("account_service"));
    }

    #[tokio::test]
    async fn account_projected_removal_accepts_old_host_location_repeats_only() {
        let temp = TempDir::new().unwrap();
        let root = temp.path().join("engine");
        let private_chat = root.join("chat-workspace");
        let work = temp.path().join("work");
        for path in [&root, &private_chat, &work] {
            std::fs::create_dir_all(path).unwrap();
        }
        let root = std::fs::canonicalize(root).unwrap();
        let private_chat = std::fs::canonicalize(private_chat).unwrap();
        let work = std::fs::canonicalize(work).unwrap();
        let bridge = McpToolBridge::new(tokio::runtime::Handle::current());
        let registry = McpRegistry::new_with_account_root(
            bridge.runtime(),
            Arc::new(|_| ServiceAllowlist::default()),
            root.clone(),
            private_chat.clone(),
        )
        .unwrap();
        assert!(registry
            .remove(work.clone(), "absent".into())
            .await
            .is_err());
        registry
            .add(
                root.clone(),
                "shared".into(),
                disabled_remote("http://127.0.0.1:9/mcp"),
            )
            .await
            .unwrap();
        registry
            .remove(root.clone(), "shared".into())
            .await
            .unwrap();
        registry
            .remove(work.clone(), "shared".into())
            .await
            .unwrap();
        registry
            .remove(private_chat, "shared".into())
            .await
            .unwrap();
        assert!(registry
            .remove(work.clone(), "absent".into())
            .await
            .is_err());
        registry
            .add(
                root,
                "shared".into(),
                disabled_remote("http://127.0.0.1:9/mcp"),
            )
            .await
            .unwrap();
        assert!(registry.remove(work, "shared".into()).await.is_err());
    }

    #[tokio::test]
    async fn online_account_edits_replace_staged_status_without_revival() {
        let temp = TempDir::new().unwrap();
        let root = temp.path().join("engine");
        std::fs::create_dir_all(&root).unwrap();
        let root = std::fs::canonicalize(root).unwrap();
        let bridge = McpToolBridge::new(tokio::runtime::Handle::current());
        let registry = McpRegistry::new_with_account_root(
            bridge.runtime(),
            Arc::new(|_| ServiceAllowlist::default()),
            root.clone(),
            root.join("chat-workspace"),
        )
        .unwrap();
        let snapshot = BTreeMap::from([(
            "edited".into(),
            json!({"type":"remote","url":"http://127.0.0.1:9/mcp","disabled":true}),
        )]);
        registry.stage_account_services(&snapshot).unwrap();
        assert_eq!(registry.list(&root).await[0]["status"]["status"], "pending");
        registry
            .add(
                root.clone(),
                "edited".into(),
                disabled_remote("http://127.0.0.1:10/mcp"),
            )
            .await
            .unwrap();
        assert_eq!(
            registry.list(&root).await[0]["status"]["status"],
            "disabled"
        );
        registry
            .set_enabled(root.clone(), "edited".into(), true)
            .await
            .unwrap();
        registry
            .set_enabled(root.clone(), "edited".into(), false)
            .await
            .unwrap();
        assert_eq!(
            registry.list(&root).await[0]["status"]["status"],
            "disabled"
        );
        registry
            .remove(root.clone(), "edited".into())
            .await
            .unwrap();
        assert!(registry.list(&root).await.is_empty());
        registry.bootstrap_account_services(snapshot).await.unwrap();
        assert!(registry.list(&root).await.is_empty());
    }

    #[tokio::test]
    async fn account_snapshot_pending_delete_tombstones_unrestored_service() {
        let temp = TempDir::new().unwrap();
        let root = temp.path().join("engine");
        std::fs::create_dir_all(&root).unwrap();
        let root = std::fs::canonicalize(root).unwrap();
        let bridge = McpToolBridge::new(tokio::runtime::Handle::current());
        let registry = McpRegistry::new_with_account_root(
            bridge.runtime(),
            Arc::new(|_| ServiceAllowlist::default()),
            root.clone(),
            root.join("chat-workspace"),
        )
        .unwrap();
        let snapshot = BTreeMap::from([
            (
                "pending_delete".into(),
                json!({"type":"remote","url":"http://127.0.0.1:9/mcp","disabled":true}),
            ),
            (
                "untouched".into(),
                json!({"type":"remote","url":"http://127.0.0.1:9/mcp","disabled":true}),
            ),
        ]);
        registry.stage_account_services(&snapshot).unwrap();
        let staged = registry.list(&root).await;
        assert_eq!(staged.len(), 2);
        assert!(staged
            .iter()
            .all(|row| row["status"]["status"] == "pending"));
        registry
            .remove(root.clone(), "pending_delete".into())
            .await
            .unwrap();
        let remaining = registry.list(&root).await;
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0]["name"], "untouched");
        assert!(registry
            .remove(root.clone(), "never_in_snapshot".into())
            .await
            .is_err());
        registry.bootstrap_account_services(snapshot).await.unwrap();
        let state = registry
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entries = &state.locations.get(&root).unwrap().entries;
        assert!(!entries.contains_key("pending_delete"));
        assert!(entries.contains_key("untouched"));
    }

    #[tokio::test]
    async fn account_snapshot_cannot_replace_live_edits_or_recreate_a_removed_service() {
        let temp = TempDir::new().unwrap();
        let root = temp.path().join("engine");
        std::fs::create_dir_all(&root).unwrap();
        let root = std::fs::canonicalize(root).unwrap();
        let bridge = McpToolBridge::new(tokio::runtime::Handle::current());
        let registry = McpRegistry::new_with_account_root(
            bridge.runtime(),
            Arc::new(|_| ServiceAllowlist::default()),
            root.clone(),
            root.join("chat-workspace"),
        )
        .unwrap();
        let edited = disabled_remote("http://127.0.0.1:10/mcp");
        registry
            .add(root.clone(), "edited".into(), edited.clone())
            .await
            .unwrap();
        registry
            .add(
                root.clone(),
                "removed".into(),
                disabled_remote("http://127.0.0.1:11/mcp"),
            )
            .await
            .unwrap();
        registry
            .remove(root.clone(), "removed".into())
            .await
            .unwrap();
        // A snapshot read before the HTTP endpoint accepted those edits can
        // still be queued for asynchronous restoration. It must lose to the
        // live edit, while unrelated snapshot items are restored normally.
        let results = registry
            .bootstrap_account_services(BTreeMap::from([
                (
                    "edited".into(),
                    json!({"type":"remote","url":"http://127.0.0.1:9/mcp","disabled":true}),
                ),
                (
                    "removed".into(),
                    json!({"type":"remote","url":"http://127.0.0.1:9/mcp","disabled":true}),
                ),
                (
                    "untouched".into(),
                    json!({"type":"remote","url":"http://127.0.0.1:9/mcp","disabled":true}),
                ),
            ]))
            .await
            .unwrap();
        assert_eq!(results.len(), 3);
        assert!(results.iter().all(|(_, result)| result.is_ok()));
        let state = registry
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entries = &state.locations.get(&root).unwrap().entries;
        assert!(entries.get("edited").unwrap().config == edited);
        assert!(!entries.contains_key("removed"));
        assert!(entries.contains_key("untouched"));
    }

    #[tokio::test]
    async fn two_directories_do_not_share_grants_or_different_configs() {
        let temp = TempDir::new().unwrap();
        let a = temp.path().join("a");
        let b = temp.path().join("b");
        std::fs::create_dir_all(&a).unwrap();
        std::fs::create_dir_all(&b).unwrap();
        let bridge = McpToolBridge::new(tokio::runtime::Handle::current());
        let registry =
            McpRegistry::new(bridge.runtime(), Arc::new(|_| ServiceAllowlist::default()));
        let grant_a = registry.grants_for_session(&session(&a));
        let grant_b = registry.grants_for_session(&session(&b));
        registry
            .add(
                a.clone(),
                "sample".into(),
                disabled_remote("http://127.0.0.1:9/mcp"),
            )
            .await
            .unwrap();
        let conflict = registry
            .add(
                b.clone(),
                "sample".into(),
                disabled_remote("http://127.0.0.1:10/mcp"),
            )
            .await;
        assert_eq!(
            conflict.unwrap_err().status,
            StatusCode::SERVICE_UNAVAILABLE
        );
        registry
            .add(
                b.clone(),
                "sample".into(),
                disabled_remote("http://127.0.0.1:9/mcp"),
            )
            .await
            .unwrap();
        registry
            .set_enabled(a.clone(), "sample".into(), true)
            .await
            .unwrap();
        assert!(grant_a.service_ids().contains("sample"));
        assert!(!grant_b.service_ids().contains("sample"));
        registry.remove(a, "sample".into()).await.unwrap();
        assert!(!grant_a.service_ids().contains("sample"));
        registry.remove(b, "sample".into()).await.unwrap();
    }
}
