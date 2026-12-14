//! Local HTTP shell for the core. The `/api/linden/*` endpoints expose
//! durable conversation state to independent hosts.

mod agent_catalog;
mod agent_config;
mod compaction;
mod conversation;
mod core_instruction_entry;
mod core_revert;
mod document;
mod durable_event;
mod forms;
mod goal;
mod interrupt;
mod local_model;
mod mcp;
mod memory_api;
mod office;
mod permission_validation;
mod pre_session;
mod prompt_api;
#[cfg(feature = "code-mode")]
mod script;
mod session_budget;
mod session_control;
mod session_move;
mod sketch;
mod skill_catalog;
mod subagent;
#[cfg(feature = "coding")]
mod tasks;
mod turn;
mod widget;
mod work;
mod workspace;
pub use pre_session::{PreSessionWorkGrant, PreSessionWorkGrants};
/// Whether this build includes the coding features (the `coding` Cargo feature): file and shell tools, work folders,
/// terminals, Git, change review and revert, file browsing and moving conversations between folders.
pub const CODING: bool = cfg!(feature = "coding");
/// Whether this build includes code mode (the `code-mode` Cargo feature): the
/// Engineering mode's script tool.
pub const CODE_MODE: bool = cfg!(feature = "code-mode");
pub use mcp::private_list::{PrivateMcpList, PrivateMcpRevisionGuard};
pub use turn::{
    mcp_model_name, CompactionBackendSelection, ConversationModel, ExternalSummaryBackend,
    ModelRuntimeConfig, ModelRuntimeError, ToolRuntime,
};
#[cfg(feature = "coding")]
pub use work::terminal::TerminalRevoke;

use axum::body::Body;
use axum::extract::{rejection::JsonRejection, Path, Query, State};
use axum::http::{header, HeaderValue, Method, Request, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine;
use linden_mcp_tool_bridge::{McpToolBridge, ServiceAllowlist};
use linden_session_store::{
    Admission, AdmitInbox, CoreClaimRecoveryCandidate, CreateSession, Delivery,
    ExclusiveDatabaseLock, ExclusiveDatabaseOwner, ForkCoreSession, InboxKind, NewRequest,
    RequestRecord, RequestStatus, SessionInfo, SessionStore, StoreError, UpdateCoreSession,
};
use linden_tool_api::RequestKind;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io;
use std::path::{Path as FilePath, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::runtime::Handle;
use tokio::sync::broadcast;
use uuid::Uuid;

/// Where a session's tools may work: the conversation folder, a core-owned
/// root the host adds to the tool roots without a lease, and whether the
/// working folders the host granted are used at all (not in chat mode).
#[derive(Clone, Copy)]
pub struct ToolPlaces<'a> {
    pub conversation_folder: Option<&'a std::path::Path>,
    pub working_folders: bool,
    /// Tools for a script (`docs/code-mode-design.zh-CN.md`): the shell keeps
    /// more output, since it does not enter the conversation, and runs no
    /// background commands.
    pub script: bool,
}

type ToolFactory =
    dyn Fn(&SessionInfo, ToolPlaces<'_>) -> Result<ToolRuntime, String> + Send + Sync;
/// Trusted host decision for the summary backend of one compaction run.
/// A failed external selection must be returned as an error, not as CurrentModel.
type CompactionSelector = dyn Fn(&SessionInfo, &ConversationModel) -> Result<CompactionBackendSelection, String>
    + Send
    + Sync;
/// Trusted host policy for the exact MCP service IDs this session may use.
/// The host must apply its no-folder chat whitelist before returning a handle.
type McpServiceGrants = dyn Fn(&SessionInfo) -> ServiceAllowlist + Send + Sync;
type McpSessionGate = dyn Fn(&SessionInfo) -> bool + Send + Sync;
/// Read the authoritative record without holding the registry lock. A cached
/// grant must fail if its session was removed, moved, recreated, or archived.
fn current_mcp_session(
    store: &Arc<Mutex<SessionStore>>,
    issued_for: &SessionInfo,
) -> Option<SessionInfo> {
    let store = store.lock().ok()?;
    let current = store.get_session(&issued_for.id).ok()??;
    if current.directory != issued_for.directory
        || current.created_at_ms != issued_for.created_at_ms
    {
        return None;
    }
    if store.session_archive_at_ms(&issued_for.id).ok()?.is_some() {
        return None;
    }
    Some(current)
}

/// The registry retains a session's first grant handle across paused approvals.
/// Re-read mutable permissions before asking the trusted host for static IDs.
fn current_session_mcp_grants(
    store: Arc<Mutex<SessionStore>>,
    grants: impl Fn(&SessionInfo) -> ServiceAllowlist + Send + Sync + 'static,
) -> Arc<McpServiceGrants> {
    Arc::new(move |issued_for| {
        let Some(current) = current_mcp_session(&store, issued_for) else {
            return ServiceAllowlist::default();
        };
        grants(&current)
    })
}

fn current_session_mcp_gate(store: Arc<Mutex<SessionStore>>) -> Arc<McpSessionGate> {
    Arc::new(move |issued_for| current_mcp_session(&store, issued_for).is_some())
}
/// Trusted host grants for additional MCP services in no-folder chat.
/// Default is empty; normal per-session grants are still required.
type ChatMcpServiceGrants = dyn Fn(&SessionInfo) -> ServiceAllowlist + Send + Sync;
/// Trusted host policy factory evaluated from the current session at each turn segment.
type McpApprovalFactory =
    dyn Fn(&SessionInfo) -> Box<dyn linden_tool_router::ApprovalPolicy + Send> + Send + Sync;
/// Trusted host's currently authorized roots for old URI attachments.
type PromptAttachmentRoots = dyn Fn(&SessionInfo) -> Vec<PathBuf> + Send + Sync;

#[derive(Clone)]
pub struct ServerState {
    store: Arc<Mutex<SessionStore>>,
    password: Arc<str>,
    public_url: Arc<str>,
    events: broadcast::Sender<Value>,
    global_forms: forms::global::GlobalForms,
    model: Option<Arc<ModelRuntimeConfig>>,
    /// The host's default cloud model when the startup catalogue could not be
    /// read: it resolves from the catalogue once a refresh has read it.
    default_model_id: Option<String>,
    cloud_models: Arc<std::sync::RwLock<CloudModels>>,
    cloud_model_refresh: Option<Arc<CloudModelRefresh>>,
    local_models: Arc<Mutex<BTreeMap<String, Arc<ModelRuntimeConfig>>>>,
    local_model_service: Option<Arc<local_model::LocalModelService>>,
    agent_catalog: Option<Arc<agent_catalog::AgentCatalog>>,
    /// The host's folderless location; see `session_move::agent_follows_location`.
    folderless_chat_directory: Option<PathBuf>,
    /// Actions that ask in the automatic approval mode (host-declared; see
    /// `workspace::rules`).
    ask_actions: Arc<Vec<String>>,
    /// The user's memories for the host routes (`memory_api`).
    memory: Option<Arc<linden_feature_memory::MemoryStore>>,
    /// The host can show a folder picker on a folder request, so the model
    /// gets `request_folder` (see `folder_tool`).
    folder_requests: bool,
    tool_factory: Option<Arc<ToolFactory>>,
    compaction_selector: Option<Arc<CompactionSelector>>,
    mcp_bridge: Option<(McpToolBridge, Handle)>,
    mcp_service_grants: Option<Arc<McpServiceGrants>>,
    chat_mcp_service_grants: Option<Arc<ChatMcpServiceGrants>>,
    mcp_approval_policy: Option<Arc<McpApprovalFactory>>,
    mcp_registry: Option<Arc<mcp::registry::McpRegistry>>,
    private_mcp_list: Option<PrivateMcpList>,
    client_mcp: Option<Arc<mcp::client::ClientMcpRegistry>>,
    #[cfg(feature = "coding")]
    terminal_registry: Option<Arc<work::terminal::TerminalRegistry>>,
    #[cfg(feature = "coding")]
    shell_jobs: Option<linden_desktop_tools::jobs::ShellJobs>,
    #[cfg(feature = "coding")]
    conversation_files: Option<conversation::files::ConversationFiles>,
    document: linden_feature_document::DocumentService,
    skill_catalog: Option<Arc<skill_catalog::SkillCatalog>>,
    prompt_attachment_roots: Option<Arc<PromptAttachmentRoots>>,
    pre_session_work_grants: Option<PreSessionWorkGrants>,
    active: Arc<Mutex<HashSet<String>>>,
    run_instance_id: Arc<str>,
    exclusive_database_lock: Option<Arc<ExclusiveDatabaseLock>>,
    interrupt_tokens: Arc<Mutex<HashMap<String, Arc<turn::RunToken>>>>,
    resume_scopes: Arc<Mutex<HashMap<String, String>>>,
    mcp_budget_status: Arc<Mutex<HashMap<String, Value>>>,
    /// Per session: what its latest model request carried besides the
    /// conversation (system prompt, instructions, memory, tools).
    context_parts: Arc<Mutex<HashMap<String, Value>>>,
}

impl ServerState {
    /// Install a trusted host's validated, immutable model catalogue. Model
    /// IDs, gateway origins and credentials are supplied only by the host;
    /// session requests can select a known ID but cannot supply a runtime.
    pub fn with_model_catalog(
        mut self,
        default_model_id: &str,
        catalog: BTreeMap<String, ModelRuntimeConfig>,
    ) -> Result<Self, &'static str> {
        if catalog.is_empty()
            || catalog
                .iter()
                .any(|(id, config)| id.is_empty() || id != &config.settings.model_id)
        {
            return Err("model catalog is invalid");
        }
        let catalog: BTreeMap<_, _> = catalog
            .into_iter()
            .map(|(id, config)| (id, Arc::new(config)))
            .collect();
        self.model = Some(
            catalog
                .get(default_model_id)
                .cloned()
                .ok_or("default model is absent")?,
        );
        *self
            .cloud_models
            .write()
            .map_err(|_| "model catalog is unavailable")? = Arc::new(catalog);
        Ok(self)
    }

    /// Compatibility alias for existing embedding hosts.
    pub fn with_cloud_model_catalog(
        self,
        default_model_id: &str,
        catalog: BTreeMap<String, ModelRuntimeConfig>,
    ) -> Result<Self, &'static str> {
        self.with_model_catalog(default_model_id, catalog)
    }

    /// Resolve a core-only session's persisted model ID against trusted
    /// runtimes. An unavailable saved ID must never fall back to the default.
    pub(crate) fn model_for_core_selection(
        &self,
        selected: Option<&str>,
    ) -> Option<Arc<ModelRuntimeConfig>> {
        let Some(key) = selected else {
            return self.default_model();
        };
        self.model_for_selection(Some(&core_selection(key)?))
    }

    /// Resolve a session selection against host-owned runtimes only.
    /// A host with one model continues to use its configured default.
    pub(crate) fn model_for_selection(
        &self,
        selected: Option<&Value>,
    ) -> Option<Arc<ModelRuntimeConfig>> {
        let selected = match selected {
            Some(value) => value,
            None => return self.default_model(),
        };
        let config = self.model_without_effort(selected)?;
        // The session's effort and speed levels must be ones the catalog
        // publishes for this model; otherwise the selection is unavailable like
        // a removed model.
        let variant = selected.get("variant").and_then(Value::as_str);
        let speed = selected.get("speed").and_then(Value::as_str);
        if matches!(variant, None | Some("default")) && matches!(speed, None | Some("standard")) {
            return Some(config);
        }
        config.with_selection(variant, speed).map(Arc::new)
    }

    /// Why a selection has no runtime: the model left the catalog, or only its
    /// effort level is no longer published (the client then falls back to the
    /// default level instead of choosing another model).
    pub(crate) fn selection_error(&self, selected: Option<&Value>) -> ApiError {
        let model = selected.and_then(|selected| self.model_without_effort(selected));
        let speed = selected
            .and_then(|value| value.get("speed"))
            .and_then(Value::as_str);
        let speed_only = model
            .as_ref()
            .is_some_and(|model| !model.offers_speed(speed));
        let effort_only = model.is_some() && !speed_only;
        // Clients see only the error tag; the engine log keeps what was refused.
        let field = |key: &str| {
            selected
                .and_then(|value| value.get(key))
                .and_then(Value::as_str)
                .unwrap_or("-")
                .to_owned()
        };
        log_line(&format!(
            "Model selection refused: {}/{} effort {} speed {}: {} (cloud catalog has {} models)",
            field("providerID"),
            field("id"),
            field("variant"),
            field("speed"),
            if speed_only {
                "speed level not published"
            } else if effort_only {
                "effort level not published"
            } else {
                "model not in catalog"
            },
            self.cloud_models().len(),
        ));
        if speed_only {
            ApiError::speed_unavailable()
        } else if effort_only {
            ApiError::effort_unavailable()
        } else {
            ApiError::model_unavailable()
        }
    }

    fn model_without_effort(&self, selected: &Value) -> Option<Arc<ModelRuntimeConfig>> {
        let id = selected.get("id").and_then(Value::as_str)?;
        if selected.get("providerID").and_then(Value::as_str) == Some("local") {
            return self.local_models.lock().ok()?.get(id).cloned();
        }
        if selected.get("providerID").and_then(Value::as_str) != Some("linden") {
            return None;
        }
        let models = self.cloud_models();
        if models.is_empty() {
            return self
                .model
                .as_ref()
                .filter(|config| config.accepts_selection(selected))
                .cloned();
        }
        models.get(id).cloned()
    }

    /// The current cloud model runtimes.
    pub(crate) fn cloud_models(&self) -> CloudModels {
        self.cloud_models
            .read()
            .map(|models| models.clone())
            .unwrap_or_default()
    }

    /// Let the trusted host's model gateway stay the only cloud catalogue:
    /// `fetch` reads its current text models. The startup catalogue only
    /// seeds the runtimes until the first refresh.
    /// Start without a cloud catalogue (it could not be read at startup):
    /// `id` becomes the default once a refresh reads the catalogue.
    pub fn with_default_cloud_model_id(mut self, id: impl Into<String>) -> Self {
        self.default_model_id = Some(id.into());
        self
    }

    /// The default model: the configured one, or the host's default cloud
    /// model from the current catalogue.
    pub(crate) fn default_model(&self) -> Option<Arc<ModelRuntimeConfig>> {
        self.model.clone().or_else(|| {
            let id = self.default_model_id.as_ref()?;
            self.cloud_models().get(id).cloned()
        })
    }

    /// Whether the host configured cloud models, read yet or not.
    pub(crate) fn has_cloud_models(&self) -> bool {
        self.model.is_some() || self.default_model_id.is_some()
    }

    pub fn with_cloud_model_refresh(
        mut self,
        fetch: impl Fn() -> CloudModelFetch + Send + Sync + 'static,
    ) -> Self {
        self.cloud_model_refresh = Some(Arc::new(CloudModelRefresh {
            fetch: Box::new(fetch),
            refreshed: tokio::sync::Mutex::new(None),
        }));
        self
    }

    /// Re-read the gateway catalogue unless it was read within `max_age`.
    /// A failed read keeps the last valid catalogue.
    pub(crate) async fn refresh_cloud_models(&self, max_age: std::time::Duration) {
        let Some(refresh) = &self.cloud_model_refresh else {
            return;
        };
        let mut refreshed = refresh.refreshed.lock().await;
        if refreshed.is_some_and(|at: std::time::Instant| at.elapsed() < max_age) {
            return;
        }
        // A failed read waits as long as a successful one before retrying,
        // so an unreachable gateway cannot slow every selection.
        *refreshed = Some(std::time::Instant::now());
        match (refresh.fetch)().await {
            Ok(catalog)
                if !catalog.is_empty()
                    && catalog
                        .iter()
                        .all(|(id, config)| !id.is_empty() && id == &config.settings.model_id) =>
            {
                let catalog = catalog
                    .into_iter()
                    .map(|(id, config)| (id, Arc::new(config)))
                    .collect();
                if let Ok(mut models) = self.cloud_models.write() {
                    *models = Arc::new(catalog);
                }
            }
            Ok(_) => log_line(
                "Cloud model catalog refresh returned no valid models; keeping the last catalog",
            ),
            Err(error) => log_line(&format!(
                "Cloud model catalog refresh failed; keeping the last catalog: {error}"
            )),
        }
    }

    pub fn new(
        store: SessionStore,
        password: String,
        public_url: String,
    ) -> Result<Self, &'static str> {
        if password.is_empty() {
            return Err("LINDEN_HTTP_PASSWORD must not be empty");
        }
        let (events, _) = broadcast::channel(1024);
        let global_forms = forms::global::GlobalForms::new(events.clone());
        Ok(Self {
            store: Arc::new(Mutex::new(store)),
            password: Arc::from(password),
            public_url: Arc::from(public_url),
            events,
            global_forms,
            model: None,
            default_model_id: None,
            cloud_models: Arc::new(std::sync::RwLock::new(Arc::new(BTreeMap::new()))),
            cloud_model_refresh: None,
            local_models: local_model::empty_local_catalog(),
            local_model_service: None,
            agent_catalog: None,
            folderless_chat_directory: None,
            ask_actions: Arc::new(Vec::new()),
            folder_requests: false,
            memory: None,
            tool_factory: None,
            compaction_selector: None,
            mcp_bridge: None,
            mcp_service_grants: None,
            chat_mcp_service_grants: None,
            mcp_approval_policy: None,
            mcp_registry: None,
            private_mcp_list: None,
            client_mcp: None,
            #[cfg(feature = "coding")]
            terminal_registry: None,
            #[cfg(feature = "coding")]
            shell_jobs: None,
            #[cfg(feature = "coding")]
            conversation_files: None,
            document: linden_feature_document::DocumentService::default(),
            skill_catalog: None,
            prompt_attachment_roots: None,
            pre_session_work_grants: None,
            active: Arc::new(Mutex::new(HashSet::new())),
            run_instance_id: Arc::from(Uuid::new_v4().simple().to_string()),
            exclusive_database_lock: None,
            interrupt_tokens: Arc::new(Mutex::new(HashMap::new())),
            resume_scopes: Arc::new(Mutex::new(HashMap::new())),
            mcp_budget_status: Arc::new(Mutex::new(HashMap::new())),
            context_parts: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// Construct the CLI-owned state from a sealed same-database lock and
    /// store pair. The lock remains alive in every state clone. Ordinary
    /// `new` and SQLite reopen do not acquire recovery authority.
    pub fn new_with_exclusive_database_owner(
        owner: ExclusiveDatabaseOwner,
        password: String,
        public_url: String,
    ) -> io::Result<Self> {
        let mut owner = owner;
        let run_instance_id =
            Arc::<str>::from(owner.register_new_run_owner().map_err(io::Error::other)?);
        let (lock, store) = owner.into_parts();
        let mut state = Self::new(store, password, public_url).map_err(io::Error::other)?;
        state.run_instance_id = run_instance_id;
        state.exclusive_database_lock = Some(Arc::new(lock));
        Ok(state)
    }

    /// Install only the agent metadata that this runtime can execute from the
    /// trusted host's old startup snapshot. The parser retains no provider
    /// credentials. Discovery advertises only agents whose per-step prompt and
    /// tool restrictions are enforced by this runtime.
    pub fn with_agent_snapshot(mut self, content: &str) -> Result<Self, &'static str> {
        let catalog = agent_catalog::AgentCatalog::parse_startup_snapshot(content)
            .map_err(|error| error.message())?;
        self.agent_catalog = Some(Arc::new(catalog));
        Ok(self)
    }

    /// The working window for automatic compaction (`compaction.width` in the
    /// host's live settings document): a share of each model's window, in
    /// thousandths. Absent, invalid or unreadable leaves the model's own rule.
    pub(crate) fn compaction_width_permille(&self) -> Option<u16> {
        let (_, document) = self.agent_catalog.as_deref()?.document().ok()??;
        let width = document.pointer("/compaction/width")?.as_f64()?;
        (width > 0.0 && width <= 1.0).then(|| ((width * 1000.0).round() as u16).max(1))
    }

    /// The host may explicitly pass its own config directory for live
    /// agent settings. No other platform directory is scanned.
    pub fn with_agent_config_directory(mut self, directory: PathBuf) -> Result<Self, &'static str> {
        let catalog = self
            .agent_catalog
            .take()
            .ok_or("agent snapshot is required")?;
        self.agent_catalog = Some(Arc::new(
            (*catalog)
                .clone()
                .with_config_directory(directory)
                .map_err(|error| error.message())?,
        ));
        Ok(self)
    }

    /// Set the trusted host policy for each session's MCP service grants. An
    /// absent policy denies every MCP service, even when connected and enabled.
    /// The host must apply its no-folder chat whitelist before returning a
    /// handle; the HTTP session directory alone does not identify chat mode.
    /// Keep a cloned `ServiceAllowlist` to revoke grants during a pending
    /// approval or a running turn. Derived bridges can only narrow access.
    pub fn with_mcp_service_grants(
        mut self,
        grants: impl Fn(&SessionInfo) -> ServiceAllowlist + Send + Sync + 'static,
    ) -> Self {
        self.mcp_service_grants = Some(Arc::new(grants));
        self
    }

    /// Permit additional ordinary MCP services in no-folder chat only when
    /// both this live host allowlist and the normal session allowlist grant
    /// their service ID. HTTP clients and imported config cannot set this.
    /// Without this policy no additional service is granted.
    pub fn with_chat_mcp_service_grants(
        mut self,
        grants: impl Fn(&SessionInfo) -> ServiceAllowlist + Send + Sync + 'static,
    ) -> Self {
        self.chat_mcp_service_grants = Some(Arc::new(grants));
        self
    }

    /// Set the host-owned MCP approval rules for a session. The default asks
    /// for every MCP call; connected services never imply automatic approval.
    /// Build a fresh policy from the current session for each turn segment.
    pub fn with_mcp_approval_policy(
        mut self,
        factory: impl Fn(&SessionInfo) -> Box<dyn linden_tool_router::ApprovalPolicy + Send>
            + Send
            + Sync
            + 'static,
    ) -> Self {
        self.mcp_approval_policy = Some(Arc::new(factory));
        self
    }

    /// Install old-host dynamic MCP routes and a live directory grant registry.
    /// Call this after `with_mcp_service_grants`; the supplied static policy
    /// remains part of each directory handle and dynamic revocation updates
    /// that same handle even while a tool approval is pending.
    pub fn with_mcp_registry(
        mut self,
        bridge: McpToolBridge,
        handle: Handle,
        static_grants: impl Fn(&SessionInfo) -> ServiceAllowlist + Send + Sync + 'static,
    ) -> Self {
        bridge
            .runtime()
            .set_elicitation_handler(Some(Arc::new(self.global_forms.clone())));
        let static_grants = current_session_mcp_grants(self.store.clone(), static_grants);
        let registry = Arc::new(
            mcp::registry::McpRegistry::new(bridge.runtime(), static_grants)
                .with_session_guard(current_session_mcp_gate(self.store.clone())),
        );
        let policy = registry.clone();
        self.mcp_bridge = Some((bridge, handle));
        self.mcp_service_grants = Some(Arc::new(move |session| policy.grants_for_session(session)));
        self.mcp_registry = Some(registry);
        self
    }

    /// Preserve the old desktop host's account-wide MCP visibility while
    /// retaining the private chat whitelist. The account root and private
    /// chat location are supplied by the trusted host, never by HTTP callers.
    pub fn with_mcp_registry_for_account(
        mut self,
        bridge: McpToolBridge,
        handle: Handle,
        static_grants: impl Fn(&SessionInfo) -> ServiceAllowlist + Send + Sync + 'static,
        account_root: PathBuf,
        private_chat: PathBuf,
    ) -> Self {
        bridge
            .runtime()
            .set_elicitation_handler(Some(Arc::new(self.global_forms.clone())));
        let static_grants = current_session_mcp_grants(self.store.clone(), static_grants);
        // Without a usable account location the services still work, but
        // only for this run: nothing is saved to the account.
        let registry = match mcp::registry::McpRegistry::new_with_account_root(
            bridge.runtime(),
            static_grants.clone(),
            account_root,
            private_chat,
        ) {
            Ok(registry) => registry,
            Err(_) => {
                log_line("Account MCP location is invalid; MCP services are not saved this run");
                mcp::registry::McpRegistry::new(bridge.runtime(), static_grants)
            }
        };
        let registry =
            Arc::new(registry.with_session_guard(current_session_mcp_gate(self.store.clone())));
        let policy = registry.clone();
        self.mcp_bridge = Some((bridge, handle));
        self.mcp_service_grants = Some(Arc::new(move |session| policy.grants_for_session(session)));
        self.mcp_registry = Some(registry);
        self
    }

    /// Expose the selected private account's read-only MCP service statuses.
    pub fn with_private_mcp_list(mut self, list: PrivateMcpList) -> Self {
        self.private_mcp_list = Some(list);
        self
    }

    /// Pre-register the trusted account snapshot's service names before HTTP
    /// serves live edits. The operation is local and does not connect services.
    pub fn stage_account_mcp_services(
        &self,
        entries: &BTreeMap<String, Value>,
    ) -> Result<(), &'static str> {
        self.mcp_registry
            .as_ref()
            .ok_or("MCP registry is not configured")?
            .stage_account_services(entries)
            .map_err(|_| "MCP account staging is unavailable")
    }

    /// Import only the trusted desktop host's selected account config snapshot.
    /// Per-service parse or connection failures are isolated; no configuration
    /// value or service name is included in the returned safe counts.
    pub async fn bootstrap_account_mcp_services(
        &self,
        entries: BTreeMap<String, Value>,
    ) -> Result<(usize, usize), &'static str> {
        let registry = self
            .mcp_registry
            .as_ref()
            .ok_or("MCP registry is not configured")?;
        let results = registry
            .bootstrap_account_services(entries)
            .await
            .map_err(|_| "MCP account bootstrap is unavailable")?;
        let accepted = results.iter().filter(|(_, result)| result.is_ok()).count();
        Ok((accepted, results.len() - accepted))
    }

    /// Accept the host-owned browser client over an authenticated, directory-
    /// scoped WebSocket. Only the trusted fixed tool catalog is exposed.
    pub fn with_client_mcp(mut self, log_path: Option<PathBuf>) -> Self {
        self.client_mcp = Some(Arc::new(mcp::client::ClientMcpRegistry::new(log_path)));
        self
    }

    /// Enable user-operated PTYs with the trusted host's explicit terminal
    /// environment snapshot. Missing or invalid snapshots must not inherit the
    /// engine process environment.
    #[cfg(feature = "coding")]
    pub fn with_terminal_registry(mut self, environment_json: &str) -> Result<Self, &'static str> {
        self.terminal_registry = Some(Arc::new(work::terminal::TerminalRegistry::new(
            environment_json,
        )?));
        Ok(self)
    }

    #[cfg(feature = "coding")]
    pub fn terminal_revoke_handle(&self) -> Option<TerminalRevoke> {
        self.terminal_registry
            .as_ref()
            .map(|registry| TerminalRevoke::new(registry.clone()))
    }

    /// The host's folderless conversation location.
    pub fn with_folderless_chat_directory(mut self, directory: PathBuf) -> Self {
        self.folderless_chat_directory = Some(directory);
        self
    }

    /// Actions (patterns with `*` and `?`) that always ask in the automatic
    /// approval mode, such as a host tool's form submissions.
    pub fn with_ask_actions(mut self, actions: Vec<String>) -> Self {
        self.ask_actions = Arc::new(actions);
        self
    }

    /// The folder of the user's memories, for the memory routes.
    pub fn with_memory_directory(mut self, directory: PathBuf) -> Self {
        self.memory = Some(Arc::new(linden_feature_memory::MemoryStore::new(directory)));
        self
    }

    /// Lets the model ask the user for a local folder (`request_folder`).
    /// Only for a host whose approval card lets the user choose a folder.
    pub fn with_folder_requests(mut self) -> Self {
        self.folder_requests = true;
        self
    }

    /// Configure native skill discovery from Linden-owned account settings
    /// and the active project's authorized directory. No other platform's
    /// configuration tree is scanned.
    pub fn with_skill_catalog(
        mut self,
        account_root: PathBuf,
        config_directory: PathBuf,
        startup_directory: PathBuf,
        private_chat_directory: PathBuf,
    ) -> Result<Self, &'static str> {
        self.skill_catalog = Some(Arc::new(skill_catalog::SkillCatalog::new(
            account_root,
            config_directory,
            startup_directory,
            private_chat_directory,
        )?));
        Ok(self)
    }

    /// Install a host-owned per-session file grant. A file:// prompt attachment
    /// remains unavailable unless this callback includes the session's current
    /// verified directory. The HTTP request cannot nominate another root.
    pub fn with_prompt_attachment_roots(
        mut self,
        roots: impl Fn(&SessionInfo) -> Vec<PathBuf> + Send + Sync + 'static,
    ) -> Self {
        self.prompt_attachment_roots = Some(Arc::new(roots));
        self
    }

    /// Let an in-process trusted host authorize an exact workspace before it
    /// creates the first session there. The host owns short-lived grant
    /// guards; HTTP Basic and `location[directory]` cannot create or extend a
    /// grant. CLI callers need a separate trusted host control channel before
    /// this can replace the old engine without modifying the host.
    pub fn with_pre_session_work_grants(mut self, grants: PreSessionWorkGrants) -> Self {
        self.pre_session_work_grants = Some(grants);
        self
    }

    /// Publish a volatile engine event. Subscribers receive only events sent
    /// after they connect; a lagged subscriber may lose older events.
    pub fn publish(&self, event_type: &str, data: Value) {
        let event = json!({
            "id": new_id("evt_"),
            "type": event_type,
            "data": data,
        });
        let _ = self.events.send(event);
    }
}

fn engine_log_path() -> Option<PathBuf> {
    std::env::var_os("XDG_DATA_HOME")
        .map(PathBuf::from)
        .filter(|directory| directory.is_absolute())
        .map(|directory| directory.join("linden/log/linden.log"))
}

/// Diagnostics go to standard error and to the engine log, so a host that discards the engine's output (as the old
/// desktop host does) can still find why a start failed. Lines never carry credentials or request content.
pub fn log_line(line: &str) {
    eprintln!("{line}");
    log_file_line(line);
}

/// Append to the engine log only; for lines already printed elsewhere.
pub fn log_file_line(line: &str) {
    use std::io::Write;
    let Some(path) = engine_log_path() else {
        return;
    };
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
    {
        let _ = writeln!(file, "{line}");
    }
}

/// How old a cloud catalogue read may be before a model selection re-reads it.
const CLOUD_MODEL_MAX_AGE: std::time::Duration = std::time::Duration::from_secs(5);

type CloudModels = Arc<BTreeMap<String, Arc<ModelRuntimeConfig>>>;
pub type CloudModelFetch = std::pin::Pin<
    Box<
        dyn std::future::Future<Output = Result<BTreeMap<String, ModelRuntimeConfig>, String>>
            + Send,
    >,
>;

struct CloudModelRefresh {
    fetch: Box<dyn Fn() -> CloudModelFetch + Send + Sync>,
    refreshed: tokio::sync::Mutex<Option<std::time::Instant>>,
}

pub fn router(state: ServerState) -> Router {
    if let Some((bridge, _)) = &state.mcp_bridge {
        bridge
            .runtime()
            .set_elicitation_handler(Some(Arc::new(state.global_forms.clone())));
    }
    let router = Router::new()
        .route(
            "/api/linden/session/{id}/markdown",
            get(conversation::markdown::get),
        )
        .route(
            "/api/linden/memory",
            get(memory_api::list).post(memory_api::change),
        )
        .route("/api/linden/memory/sync", post(memory_api::sync))
        .route(
            "/api/linden/memory/import-preview",
            post(memory_api::import_preview),
        )
        .route("/api/linden/memory/export", get(memory_api::export))
        .route(
            "/api/linden/session/{id}/workspace/worktree",
            get(workspace::worktree),
        )
        .route(
            "/api/linden/session/{id}/workspace",
            get(workspace::get).put(workspace::put),
        )
        .route(
            "/api/linden/session/{id}/goal",
            get(goal::get).put(goal::set).delete(goal::clear),
        )
        .route("/api/linden/session/{id}/goal/pause", post(goal::pause))
        .route("/api/linden/session/{id}/goal/resume", post(goal::resume))
        .route(
            "/api/linden/session/{id}/revert/stage",
            post(core_revert::stage),
        )
        .route(
            "/api/linden/session/{id}/revert/commit",
            post(core_revert::commit),
        )
        .route(
            "/api/linden/session/{id}/revert",
            get(core_revert::get).delete(core_revert::clear),
        )
        .route("/api/linden/event", get(durable_event::stream))
        .route(
            "/api/linden/session",
            get(list_sessions).post(create_session),
        )
        .route(
            "/api/linden/session/{id}",
            get(get_session)
                .patch(update_core_session)
                .delete(delete_core_session),
        )
        .route(
            "/api/linden/session/{id}/model",
            get(get_core_model).post(select_core_model),
        )
        .route(
            "/api/linden/session/{id}/model/recovery",
            get(get_core_model_recovery).post(abandon_core_model_claim),
        )
        .route("/api/linden/session/{id}/fork", post(fork_core_session))
        .route(
            "/api/linden/session/{id}/export",
            get(conversation::transfer::export),
        )
        .route(
            "/api/linden/session/import",
            // A record transcript can carry a long conversation with its tool
            // output; the text forms keep their own smaller limits.
            post(conversation::transfer::import)
                .layer(axum::extract::DefaultBodyLimit::max(200 * 1024 * 1024)),
        )
        .route(
            "/api/linden/session/{id}/append",
            post(conversation::transfer::append)
                .layer(axum::extract::DefaultBodyLimit::max(200 * 1024 * 1024)),
        )
        .route(
            "/api/linden/session/{id}/instructions/entries",
            get(core_instruction_entry::list),
        )
        .route(
            "/api/linden/session/{id}/instructions/entries/{key}",
            axum::routing::put(core_instruction_entry::put).delete(core_instruction_entry::remove),
        )
        .route("/api/linden/session/{id}/message", get(turn::messages))
        .route(
            "/api/linden/session/{id}/message/{message_id}",
            get(session_control::message),
        )
        .route(
            "/api/linden/session/{id}/interrupt",
            post(session_control::interrupt),
        )
        .route(
            "/api/linden/session/{id}/compact",
            post(session_control::compact),
        )
        .route("/api/linden/session/{id}/wait", post(session_control::wait))
        .route(
            "/api/linden/session/{id}/agent",
            post(session_control::select_agent),
        )
        .route("/api/linden/session/{id}/prompt", post(core_prompt))
        .route("/api/linden/session/{id}/turn", post(turn::start))
        .route(
            "/api/linden/session/{id}/run/latest",
            get(turn::latest_run_status),
        )
        .route(
            "/api/linden/session/{id}/run/{run_id}",
            get(turn::run_status),
        )
        .route(
            "/api/linden/session/{id}/skill",
            get(skill_catalog::list_for_session).post(skill_catalog::activate),
        )
        .route("/api/linden/skill", get(skill_catalog::list_global))
        .route("/api/linden/mcp", get(mcp::status::list_global))
        .route(
            "/api/linden/mcp/{server}",
            axum::routing::put(mcp::registry::add)
                .delete(mcp::registry::remove)
                .layer(axum::extract::DefaultBodyLimit::max(
                    mcp::registry::MAX_BODY_BYTES,
                )),
        )
        .route(
            "/api/linden/mcp/{server}/connect",
            post(mcp::registry::connect),
        )
        .route(
            "/api/linden/mcp/{server}/disconnect",
            post(mcp::registry::disconnect),
        )
        .route(
            "/api/linden/integration/{integration}",
            get(mcp::registry::integration_get),
        )
        .route(
            "/api/linden/integration/{integration}/connect/oauth",
            post(mcp::registry::oauth_connect),
        )
        .route(
            "/api/linden/integration/{integration}/connect/oauth/{attempt}",
            get(mcp::registry::oauth_status).delete(mcp::registry::oauth_cancel),
        )
        .route("/api/linden/agent", get(agent_catalog::list))
        .route("/api/linden/agent/{agent_id}", get(agent_catalog::get))
        .route("/api/linden/config", get(agent_config::get))
        .route("/api/linden/model", get(local_model::list))
        .route("/api/linden/info", get(info))
        .route(
            "/api/linden/document/{method}",
            post(document::call).layer(axum::extract::DefaultBodyLimit::max(
                document::MAX_BODY_BYTES,
            )),
        )
        .route(
            "/api/linden/office/{method}",
            post(office::call).layer(axum::extract::DefaultBodyLimit::max(office::MAX_BODY_BYTES)),
        )
        .route("/api/linden/client-mcp", get(mcp::client::websocket))
        .route("/api/linden/client-mcp/token", post(mcp::client::token))
        .route("/api/linden/form", get(forms::global::list))
        .route(
            "/api/linden/form/{form_id}",
            get(forms::global::get).delete(forms::global::cancel),
        )
        .route(
            "/api/linden/form/{form_id}/reply",
            post(forms::global::reply),
        )
        .route("/api/linden/session/{id}/budget", get(session_budget::get))
        .route("/api/linden/session/{id}/mcp", get(mcp::status::list))
        .route(
            "/api/linden/session/{id}/mcp/budget",
            get(turn::mcp_budget_status),
        )
        .route(
            "/api/linden/session/{id}/inbox",
            get(list_inbox).post(admit_inbox),
        )
        .route(
            "/api/linden/session/{id}/inbox/{inbox_id}",
            axum::routing::patch(change_delivery).delete(cancel_inbox),
        )
        .route(
            "/api/linden/session/{id}/inbox/{inbox_id}/send-now",
            post(send_inbox_now),
        )
        .route(
            "/api/linden/session/{id}/request",
            get(list_requests).post(record_request),
        )
        .route(
            "/api/linden/session/{id}/request/{request_id}/reply",
            post(reply_request),
        )
        // A conversation's questions as forms, for either kind of session.
        .route(
            "/api/linden/session/{id}/form",
            get(forms::api::list).post(forms::api::create),
        )
        .route(
            "/api/linden/session/{id}/form/{form_id}",
            get(forms::api::get).delete(forms::api::cancel),
        )
        .route(
            "/api/linden/session/{id}/form/{form_id}/reply",
            post(forms::api::reply),
        );
    #[cfg(feature = "coding")]
    let router = coding_routes(router);
    router
        .fallback(not_found)
        .layer(middleware::from_fn_with_state(state.clone(), basic_auth))
        .with_state(state)
}

/// Routes of the coding features (Cargo feature `coding`): terminals, work-folder discovery and file browsing, Git,
/// worktrees, moving a conversation to another folder, and reviewing its file changes. A build without them answers
/// these paths with 404. Rewinding a conversation is in every build; only restoring files with it is coding.
#[cfg(feature = "coding")]
fn coding_routes(router: Router<ServerState>) -> Router<ServerState> {
    router
        .route("/api/linden/session/{id}/tasks", get(tasks::list))
        .route(
            "/api/linden/session/{id}/files",
            get(conversation::files::list)
                .post(conversation::files::upload)
                .layer(axum::extract::DefaultBodyLimit::max(72 * 1024 * 1024)),
        )
        .route(
            "/api/linden/session/{id}/files/{version}",
            get(conversation::files::read),
        )
        .route(
            "/api/linden/session/{id}/tasks/{task}/output",
            get(tasks::output),
        )
        .route(
            "/api/linden/session/{id}/tasks/{task}/stop",
            post(tasks::stop),
        )
        .route("/api/linden/session/{id}/diff", get(work::diff::get))
        // Folders the host leased: files, Git and terminals.
        .route("/api/linden/location", get(work::project::location_get))
        .route("/api/linden/fs/find", get(work::project::fs_find))
        .route("/api/linden/fs/list", get(work::fs::list))
        .route("/api/linden/fs/read/{*path}", get(work::fs::read))
        .route("/api/linden/git", get(work::project::vcs_get))
        .route("/api/linden/git/base", get(work::project::vcs_base))
        .route("/api/linden/git/branch", get(work::project::vcs_branch))
        .route("/api/linden/git/diff", get(work::project::vcs_diff))
        .route("/api/linden/git/status", get(work::project::vcs_status))
        .route(
            "/api/linden/terminal",
            get(work::terminal::list).post(work::terminal::create),
        )
        .route(
            "/api/linden/terminal/{id}",
            get(work::terminal::get)
                .put(work::terminal::update)
                .delete(work::terminal::remove),
        )
        .route(
            "/api/linden/terminal/{id}/connect-token",
            post(work::terminal::token),
        )
        .route(
            "/api/linden/terminal/{id}/connect",
            get(work::terminal::websocket),
        )
}

#[derive(Debug)]
struct ApiError {
    status: StatusCode,
    tag: &'static str,
    message: &'static str,
    id: Option<String>,
}

impl ApiError {
    const fn invalid(message: &'static str) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            tag: "InvalidRequestError",
            message,
            id: None,
        }
    }
    const fn unavailable() -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            tag: "ServiceUnavailableError",
            message: "This route requires a core capability that is not implemented",
            id: None,
        }
    }
    const fn unavailable_reason(message: &'static str) -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            tag: "ServiceUnavailableError",
            message,
            id: None,
        }
    }
    /// The selected cloud model is not in the gateway's current catalogue
    /// (removed or renamed). Hosts re-read their catalogue and fall back.
    pub(crate) fn model_unavailable() -> Self {
        Self {
            status: StatusCode::UNPROCESSABLE_ENTITY,
            tag: "ModelUnavailableError",
            message: "Selected model is not in the current model catalog",
            id: None,
        }
    }
    pub(crate) fn speed_unavailable() -> Self {
        Self {
            status: StatusCode::UNPROCESSABLE_ENTITY,
            tag: "SpeedUnavailableError",
            message: "Selected speed is not published for this model",
            id: None,
        }
    }
    pub(crate) fn effort_unavailable() -> Self {
        Self {
            status: StatusCode::UNPROCESSABLE_ENTITY,
            tag: "EffortUnavailableError",
            message: "Selected thinking effort is not published for this model",
            id: None,
        }
    }
    fn session_not_found(id: String) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            tag: "SessionNotFoundError",
            message: "Session not found",
            id: Some(id),
        }
    }
    #[cfg(feature = "coding")]
    fn not_found_reason(message: &'static str) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            tag: "NotFoundError",
            message,
            id: None,
        }
    }
    fn request_not_found(id: String) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            tag: "RequestNotFoundError",
            message: "Request not found",
            id: Some(id),
        }
    }
}

impl From<StoreError> for ApiError {
    fn from(error: StoreError) -> Self {
        match error {
            StoreError::NotFound(id) => Self::session_not_found(id),
            StoreError::Conflict(id) => Self {
                status: StatusCode::CONFLICT,
                tag: "ConflictError",
                message: "Record conflicts with existing state",
                id: Some(id),
            },
            StoreError::Busy(id) => Self {
                status: StatusCode::CONFLICT,
                tag: "SessionBusyError",
                message: "Session is busy",
                id: Some(id),
            },
            StoreError::Invalid(message) => Self::invalid(message),
            StoreError::InstructionEntryValueTooLarge { .. } => Self {
                status: StatusCode::PAYLOAD_TOO_LARGE,
                tag: "InstructionEntryValueTooLargeError",
                message: "Instruction entry value exceeds 256 KiB",
                id: None,
            },
            StoreError::Unsettled(_) => Self::invalid("Message is not settled"),
            StoreError::Unavailable(message) => Self::unavailable_reason(message),
            StoreError::Database(_) | StoreError::Json(_) | StoreError::UnknownDatabase => Self {
                status: StatusCode::INTERNAL_SERVER_ERROR,
                tag: "UnknownError",
                message: "Session store failed",
                id: None,
            },
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut body = json!({ "_tag": self.tag, "message": self.message });
        if let Some(id) = self.id {
            if self.tag == "SessionNotFoundError" || self.tag == "SessionBusyError" {
                body["sessionID"] = json!(id);
            } else if self.tag == "ConflictError" {
                body["resource"] = json!(id);
            } else if self.tag.starts_with("Form") {
                body["id"] = json!(id);
            } else if self.tag == "PermissionNotFoundError" {
                body["requestID"] = json!(id);
            }
        }
        (self.status, Json(body)).into_response()
    }
}

/// MCP's requestState is an opaque continuation token. Persist the original
/// request for the executor, but never return that state through HTTP or SSE.
fn public_request(request: &RequestRecord) -> Value {
    fn redact(value: &mut Value) {
        match value {
            Value::Object(fields) => {
                fields.remove("requestState");
                for value in fields.values_mut() {
                    redact(value);
                }
            }
            Value::Array(items) => {
                for value in items {
                    redact(value);
                }
            }
            _ => {}
        }
    }
    let mut value = json!(request);
    redact(&mut value);
    value
}

fn lock_store(state: &ServerState) -> Result<std::sync::MutexGuard<'_, SessionStore>, ApiError> {
    state.store.lock().map_err(|_| ApiError {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        tag: "UnknownError",
        message: "Session store lock failed",
        id: None,
    })
}

fn parse_body<T>(input: Result<Json<T>, JsonRejection>) -> Result<T, ApiError> {
    input
        .map(|Json(value)| value)
        .map_err(|_| ApiError::invalid("Invalid JSON request body"))
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

fn new_id(prefix: &str) -> String {
    format!("{prefix}{}", Uuid::new_v4().simple())
}

fn equal_secret(expected: &[u8], actual: &[u8]) -> bool {
    let mut diff = expected.len() ^ actual.len();
    for (index, byte) in expected.iter().enumerate() {
        diff |= usize::from(*byte ^ actual.get(index).copied().unwrap_or_default());
    }
    diff == 0
}

async fn basic_auth(
    State(state): State<ServerState>,
    request: Request<axum::body::Body>,
    next: Next,
) -> Response {
    let token_route = mcp::client::is_token_path(request.uri().path());
    let token_headers = token_route.then(|| request.headers().clone());
    if token_route && request.method() == Method::OPTIONS {
        if !mcp::client::allowed_origin(request.headers())
            || request
                .headers()
                .get(header::ACCESS_CONTROL_REQUEST_METHOD)
                .and_then(|value| value.to_str().ok())
                != Some("POST")
        {
            return StatusCode::FORBIDDEN.into_response();
        }
        let mut response = StatusCode::NO_CONTENT.into_response();
        mcp::client::add_token_cors(request.headers(), &mut response);
        response.headers_mut().insert(
            header::ACCESS_CONTROL_ALLOW_METHODS,
            HeaderValue::from_static("POST"),
        );
        response.headers_mut().insert(
            header::ACCESS_CONTROL_ALLOW_HEADERS,
            HeaderValue::from_static("authorization,x-linden-ticket,content-type"),
        );
        return response;
    }
    let ticketed_client_mcp = request.method() == Method::GET
        && request.uri().path() == mcp::client::SOCKET_PATH
        && request.uri().query().is_some_and(|query| {
            url::form_urlencoded::parse(query.as_bytes())
                .any(|(key, value)| key == "ticket" && !value.is_empty())
        });
    // A valid terminal ticket can authenticate a socket connection.
    let ticketed_pty = request.method() == Method::GET
        && request
            .uri()
            .path()
            .strip_prefix("/api/linden/terminal/")
            .is_some_and(|rest| {
                rest.strip_suffix("/connect")
                    .is_some_and(|id| !id.is_empty() && !id.contains('/'))
            })
        && request.uri().query().is_some_and(|query| {
            url::form_urlencoded::parse(query.as_bytes())
                .any(|(key, value)| key == "ticket" && !value.is_empty())
        });
    let valid = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|header| header.to_str().ok())
        .filter(|header| header.len() <= 8192)
        .and_then(|header| header.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("basic"))
        .and_then(|(_, encoded)| {
            base64::engine::general_purpose::STANDARD
                .decode(encoded)
                .ok()
        })
        .and_then(|decoded| {
            decoded.iter().position(|byte| *byte == b':').map(|index| {
                let (user, password) = decoded.split_at(index);
                user == b"linden" && equal_secret(state.password.as_bytes(), &password[1..])
            })
        })
        .unwrap_or(false);
    if valid || ticketed_client_mcp || ticketed_pty {
        let mut response = next.run(request).await;
        if let Some(headers) = token_headers.as_ref() {
            mcp::client::add_token_cors(headers, &mut response);
        }
        return response;
    }
    let browser_fetch = matches!(
        request.headers().get("sec-fetch-mode").and_then(|v| v.to_str().ok()),
        Some(mode) if mode != "navigate"
    );
    let mut response = (
        StatusCode::UNAUTHORIZED,
        Json(json!({ "_tag": "UnauthorizedError", "message": "Authentication required" })),
    )
        .into_response();
    if !browser_fetch {
        response.headers_mut().insert(
            header::WWW_AUTHENTICATE,
            HeaderValue::from_static("Basic realm=\"Secure Area\""),
        );
    }
    if let Some(headers) = token_headers.as_ref() {
        mcp::client::add_token_cors(headers, &mut response);
    }
    response
}

async fn info(State(state): State<ServerState>) -> Json<Value> {
    Json(json!({
        "version": env!("CARGO_PKG_VERSION"),
        "pid": std::process::id(),
        "urls": [state.public_url.as_ref()],
        "paths": { "tmp": std::env::temp_dir().to_string_lossy() },
        "features": { "coding": CODING, "codeMode": CODE_MODE },
    }))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LocationInput {
    directory: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct CreateInput {
    id: Option<String>,
    parent_id: Option<String>,
    /// A root's working folders, the current one first; none to chat.
    folders: Option<Vec<String>>,
    approval_mode: Option<String>,
    /// Where a root without folders chats.
    location: Option<LocationInput>,
    title: Option<String>,
    metadata: Option<Value>,
}

async fn create_session(
    State(state): State<ServerState>,
    input: Result<Json<CreateInput>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let input = parse_body(input)?;
    if input
        .metadata
        .as_ref()
        .is_some_and(|value| !value.is_object())
    {
        return Err(ApiError::invalid("Session metadata must be an object"));
    }
    let session_id = input.id.unwrap_or_else(|| new_id("ses_"));
    // A subagent follows its conversation's folders and settings.
    let root = if input.parent_id.is_some() {
        if input.folders.is_some() || input.approval_mode.is_some() || input.location.is_some() {
            return Err(ApiError::invalid(
                "A subagent follows its conversation's settings",
            ));
        }
        None
    } else {
        Some(workspace::new_root(
            &state,
            &session_id,
            input.folders.unwrap_or_default(),
            input.approval_mode.as_deref(),
            input.location.map(|location| location.directory),
        )?)
    };
    let info = lock_store(&state)?.create_core_session(
        CreateSession {
            id: session_id,
            parent_id: input.parent_id,
            directory: root.as_ref().map(|(directory, _, _)| directory.clone()),
            title: input.title,
            permissions: None,
            metadata: input.metadata,
            now_ms: now_ms(),
        },
        root.as_ref()
            .map(|(_, workspace, rules)| (workspace, rules)),
    )?;
    let store = lock_store(&state)?;
    Ok(Json(
        json!({ "data": core_session_view(&state, &store, &info)? }),
    ))
}

/// The live agent catalog, or the startup one when the live settings
/// document cannot be read.
fn current_agents(state: &ServerState) -> Option<agent_catalog::AgentCatalog> {
    state
        .agent_catalog
        .as_ref()
        .map(|catalog| catalog.live().unwrap_or_else(|_| catalog.startup()))
}

fn core_session_view(
    state: &ServerState,
    store: &SessionStore,
    info: &SessionInfo,
) -> Result<Value, ApiError> {
    core_session_view_with(current_agents(state).as_ref(), store, info)
}

/// A core session as the API shows it: its record, archive time, fork
/// source, agent, last execution outcome and time, and last viewed time. An
/// agent that no longer exists shows as the default mode the next run falls
/// back to.
fn core_session_view_with(
    agents: Option<&agent_catalog::AgentCatalog>,
    store: &SessionStore,
    info: &SessionInfo,
) -> Result<Value, ApiError> {
    let mut data = json!(info);
    data["archived_at_ms"] = json!(store.session_archive_at_ms(&info.id)?);
    if let Some(fork) = store.get_core_fork(&info.id)? {
        data["fork"] = json!(fork);
    }
    let session_state = store.session_state(&info.id)?;
    let agent = match agents {
        Some(agents) => agents.effective_agent(session_state.agent),
        None => session_state.agent,
    };
    data["agent"] = json!(agent);
    data["idle_outcome"] = json!(session_state.idle_outcome);
    data["idle_at_ms"] = json!(session_state.idle_at_ms);
    data["viewed_at_ms"] = json!(session_state.viewed_at_ms);
    Ok(data)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListSessionsQuery {
    /// `1` lists only sessions running a step or waiting for an answer.
    active: Option<String>,
}

async fn list_sessions(
    State(state): State<ServerState>,
    Query(query): Query<ListSessionsQuery>,
) -> Result<Json<Value>, ApiError> {
    let active = match query.active.as_deref() {
        None | Some("0") => None,
        Some("1") => Some(active_session_ids(&state)?),
        Some(_) => return Err(ApiError::invalid("active must be 1 or 0")),
    };
    let agents = current_agents(&state);
    let store = lock_store(&state)?;
    let sessions = store.list_sessions()?;
    let data = sessions
        .iter()
        .filter(|info| active.as_ref().is_none_or(|ids| ids.contains(&info.id)))
        .map(|info| core_session_view_with(agents.as_ref(), &store, info))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Json(json!({ "data": data })))
}

async fn get_session(
    State(state): State<ServerState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let store = lock_store(&state)?;
    let info = store
        .get_session(&id)?
        .ok_or_else(|| ApiError::session_not_found(id))?;
    Ok(Json(
        json!({ "data": core_session_view(&state, &store, &info)? }),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CoreSessionUpdateInput {
    title: Option<String>,
    metadata: Option<Value>,
    archived: Option<bool>,
    /// `true` records that someone viewed the session now.
    viewed: Option<bool>,
}

async fn update_core_session(
    State(state): State<ServerState>,
    Path(id): Path<String>,
    input: Result<Json<CoreSessionUpdateInput>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let input = parse_body(input)?;
    if input
        .metadata
        .as_ref()
        .is_some_and(|value| !value.is_object())
    {
        return Err(ApiError::invalid("Session metadata must be an object"));
    }
    if input.viewed == Some(false) {
        return Err(ApiError::invalid("A session can only be marked viewed"));
    }
    let (title, title_snapshot) = if input.title.as_deref() == Some("") {
        let (title, snapshot) = conversation::title::generate(&state, &id).await?;
        (Some(title), Some(snapshot))
    } else {
        (input.title.clone(), None)
    };
    // Viewing is recorded at any time, also while a reply runs.
    if input.viewed == Some(true) {
        let mut store = lock_store(&state)?;
        store.mark_session_viewed(&id, now_ms())?;
        if input.title.is_none() && input.metadata.is_none() && input.archived.is_none() {
            let info = store
                .get_session(&id)?
                .ok_or_else(|| ApiError::session_not_found(id.clone()))?;
            return Ok(Json(
                json!({ "data": core_session_view(&state, &store, &info)? }),
            ));
        }
    }
    let active = state.active.lock().map_err(|_| ApiError::unavailable())?;
    let mut store = lock_store(&state)?;
    if let Some(snapshot) = title_snapshot {
        if active.contains(&id)
            || store.has_execution_claim(&id)?
            || !snapshot.unchanged(&store, &id)?
        {
            return Err(
                StoreError::Conflict("Session changed during title generation".into()).into(),
            );
        }
    }
    let outcome = store.update_core_session(
        &id,
        UpdateCoreSession {
            title: title.clone(),
            metadata: input.metadata.clone(),
            archived: input.archived,
            now_ms: now_ms(),
        },
        |candidate| active.contains(candidate),
    )?;
    drop(store);
    drop(active);
    if outcome.title_changed {
        if let Some(title) = title {
            state.publish("session.renamed", json!({"sessionID":id,"title":title}));
        }
    }
    if outcome.metadata_changed {
        let metadata = input.metadata.expect("metadata changed only when supplied");
        state.publish(
            "session.metadata.updated",
            json!({"sessionID":id,"metadata":metadata}),
        );
    }
    if outcome.archive_changed {
        let archived = input.archived.expect("archive changed only when supplied");
        state.publish(
            if archived {
                "session.archived"
            } else {
                "session.unarchived"
            },
            json!({"sessionID":id}),
        );
    }
    let store = lock_store(&state)?;
    Ok(Json(
        json!({ "data": core_session_view(&state, &store, &outcome.info)? }),
    ))
}

#[derive(Deserialize)]
struct RemoveSessionQuery {
    worktree: Option<String>,
}

async fn delete_core_session(
    State(state): State<ServerState>,
    Path(id): Path<String>,
    Query(query): Query<RemoveSessionQuery>,
) -> Result<StatusCode, ApiError> {
    match query.worktree.as_deref() {
        None | Some("keep") => {}
        #[cfg(feature = "coding")]
        Some("remove") => {
            if state
                .active
                .lock()
                .map_err(|_| ApiError::unavailable())?
                .contains(&id)
            {
                return Err(ApiError::from(StoreError::Busy(id)));
            }
            workspace::remove_copy_before_delete(&state, &id).await?;
        }
        Some(_) => return Err(ApiError::invalid("Invalid worktree choice")),
    }
    let active = state.active.lock().map_err(|_| ApiError::unavailable())?;
    let removed =
        lock_store(&state)?.delete_core_session(&id, |candidate| active.contains(candidate))?;
    drop(active);
    if let Ok(mut budgets) = state.mcp_budget_status.lock() {
        for session_id in &removed {
            budgets.remove(session_id);
        }
    }
    if let Ok(mut parts) = state.context_parts.lock() {
        for session_id in &removed {
            parts.remove(session_id);
        }
    }
    for session_id in removed {
        #[cfg(feature = "coding")]
        if let Some(jobs) = state.shell_jobs() {
            jobs.stop_session(&session_id);
        }
        #[cfg(feature = "coding")]
        if let Some(files) = &state.conversation_files {
            files.remove(&session_id);
        }
        state.publish("session.deleted", json!({"sessionID":session_id}));
    }
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CoreForkInput {
    before: Option<String>,
    /// Keep only the turn that ends at the boundary.
    #[serde(default)]
    turn: bool,
}

async fn fork_core_session(
    State(state): State<ServerState>,
    Path(source_id): Path<String>,
    input: Result<Json<CoreForkInput>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let input = parse_body(input)?;
    if input
        .before
        .as_deref()
        .is_some_and(|id| !id.starts_with("msg_"))
    {
        return Err(ApiError::invalid("Invalid fork boundary message ID"));
    }
    // The active gate is taken before the worker's durable claim. The store
    // repeats all durable checks in its own immediate transaction.
    let active = state.active.lock().map_err(|_| ApiError::unavailable())?;
    if active.contains(&source_id) {
        return Err(ApiError::from(StoreError::Busy(source_id)));
    }
    let (info, fork) = lock_store(&state)?.fork_core_session(ForkCoreSession {
        source_id,
        target_id: new_id("ses_"),
        before: input.before,
        turn: input.turn,
        now_ms: now_ms(),
    })?;
    drop(active);
    workspace::copy_to_fork(&state, &fork.session_id, &info.id)?;
    let data = core_session_view(&state, &*lock_store(&state)?, &info)?;
    state.publish(
        "session.forked",
        json!({
            "sessionID":info.id,
            "sourceSessionID":fork.session_id,
            "boundary":{"type":fork.boundary_type,"messageID":fork.message_id},
        }),
    );
    Ok(Json(json!({ "data": data })))
}

/// A core session's model choice as the store keeps it: the selection old
/// sessions use (`{id, providerID, variant}`; no variant is the provider's
/// default level; no speed is standard speed) as JSON text, which runs and
/// recovery compare exactly.
pub(crate) fn core_selection_key(
    id: &str,
    provider_id: &str,
    variant: Option<&str>,
    speed: Option<&str>,
) -> String {
    let mut selection = json!({"id": id, "providerID": provider_id});
    if let Some(variant) = variant.filter(|variant| *variant != "default") {
        selection["variant"] = json!(variant);
    }
    if let Some(speed) = speed.filter(|speed| *speed != "standard") {
        selection["speed"] = json!(speed);
    }
    selection.to_string()
}

/// The selection a stored core model choice names (`core_selection_key`).
pub(crate) fn core_selection(key: &str) -> Option<Value> {
    serde_json::from_str::<Value>(key)
        .ok()
        .filter(|selection| selection["id"].is_string() && selection["providerID"].is_string())
}

pub(crate) fn core_model_status(state: &ServerState, selected: Option<&str>) -> Value {
    let model = selected.and_then(core_selection).or_else(|| {
        state
            .default_model()
            .map(|model| json!({"id": model.settings.model_id, "providerID": "linden"}))
    });
    let available = state.model_for_core_selection(selected).is_some();
    json!({
        "model": model,
        "modelID": model.as_ref().map(|model| model["id"].clone()),
        "persisted": selected.is_some(),
        "available": available,
    })
}

async fn get_core_model(
    State(state): State<ServerState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let selected = lock_store(&state)?.core_model_id(&id)?;
    state.refresh_cloud_models(CLOUD_MODEL_MAX_AGE).await;
    Ok(Json(
        json!({ "data": core_model_status(&state, selected.as_deref()) }),
    ))
}

fn core_claim_recovery_view(candidate: &CoreClaimRecoveryCandidate) -> Value {
    json!({
        "modelID": candidate.model_id,
        "runID": candidate.run_id,
        "claimedAtMs": candidate.claimed_at_ms,
        "resumeAttempts": candidate.resume_attempts,
    })
}

/// Recovery is available only in the CLI state that holds the original
/// same-database sidecar lock. Inspection never clears an old claim.
async fn get_core_model_recovery(
    State(state): State<ServerState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    if !state
        .exclusive_database_lock
        .as_ref()
        .is_some_and(|lock| lock.is_current())
    {
        return Err(ApiError::unavailable_reason(
            "Exclusive database ownership is required",
        ));
    }
    let store = lock_store(&state)?;
    let selected = store.core_model_id(&id)?;
    let Some(selected) = selected else {
        return Ok(Json(json!({"data": null})));
    };
    if state.model_for_core_selection(Some(&selected)).is_some() {
        return Ok(Json(json!({"data": null})));
    }
    let candidate = store.core_claim_recovery_candidate(&id, &state.run_instance_id)?;
    Ok(Json(
        json!({"data": candidate.as_ref().map(core_claim_recovery_view)}),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct CoreModelRecoveryInput {
    #[serde(rename = "modelID")]
    model_id: String,
    #[serde(rename = "runID")]
    run_id: String,
    claimed_at_ms: i64,
    resume_attempts: i64,
}

async fn abandon_core_model_claim(
    State(state): State<ServerState>,
    Path(id): Path<String>,
    input: Result<Json<CoreModelRecoveryInput>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let input = parse_body(input)?;
    let exclusive_lock = state
        .exclusive_database_lock
        .as_ref()
        .filter(|lock| lock.is_current())
        .ok_or_else(|| ApiError::unavailable_reason("Exclusive database ownership is required"))?;
    // Same lock order as ActiveRun: in-process gate, then BEGIN IMMEDIATE.
    let active = state.active.lock().map_err(|_| ApiError::unavailable())?;
    if active.contains(&id) {
        return Err(ApiError::from(StoreError::Busy(id)));
    }
    let mut store = lock_store(&state)?;
    let selected = store.core_model_id(&id)?;
    if selected.as_deref() != Some(input.model_id.as_str()) {
        return Err(ApiError::from(StoreError::Conflict(
            "selected model changed".into(),
        )));
    }
    if state
        .model_for_core_selection(selected.as_deref())
        .is_some()
    {
        return Err(ApiError::from(StoreError::Conflict(
            "selected model is available".into(),
        )));
    }
    let expected = CoreClaimRecoveryCandidate {
        model_id: input.model_id,
        run_id: input.run_id,
        claimed_at_ms: input.claimed_at_ms,
        resume_attempts: input.resume_attempts,
    };
    store.abandon_orphaned_core_model_claim(
        exclusive_lock,
        &id,
        &state.run_instance_id,
        &expected,
        now_ms(),
    )?;
    drop(store);
    drop(active);
    state.publish(
        "session.execution.failed",
        json!({
            "sessionID": id,
            "runID": expected.run_id,
            "error": {"type": "aborted", "message": "Previous run outcome is indeterminate; its claim was explicitly abandoned."}
        }),
    );
    Ok(Json(json!({
        "data": {"runID": expected.run_id, "status": "failed", "failureCode": "internal"}
    })))
}

/// A model of the cloud catalog (`linden`) or a local model (`local`), and
/// an effort level the catalog publishes for it.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CoreModelInput {
    id: String,
    #[serde(rename = "providerID")]
    provider_id: String,
    variant: Option<String>,
    speed: Option<String>,
}

async fn select_core_model(
    State(state): State<ServerState>,
    Path(id): Path<String>,
    input: Result<Json<CoreModelInput>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let input = parse_body(input)?;
    if input.id.is_empty()
        || input.provider_id.is_empty()
        || input.variant.as_deref().is_some_and(str::is_empty)
        || input.speed.as_deref().is_some_and(str::is_empty)
    {
        return Err(ApiError::invalid("Invalid model selection"));
    }
    let key = core_selection_key(
        &input.id,
        &input.provider_id,
        input.variant.as_deref(),
        input.speed.as_deref(),
    );
    // A model or effort level the gateway published since the last read is selectable.
    state.refresh_cloud_models(CLOUD_MODEL_MAX_AGE).await;
    if state.model_for_core_selection(Some(&key)).is_none() {
        return Err(state.selection_error(core_selection(&key).as_ref()));
    }
    // ActiveRun claims this gate before its durable execution claim. The
    // store transaction also rejects claims and pending work across instances.
    let active = state.active.lock().map_err(|_| ApiError::unavailable())?;
    if active.contains(&id) {
        return Err(ApiError::from(StoreError::Busy(id)));
    }
    let previous = lock_store(&state)?.switch_core_model_when_idle(&id, &key, now_ms())?;
    drop(active);
    if previous.as_deref() != Some(key.as_str()) {
        if let Ok(mut budgets) = state.mcp_budget_status.lock() {
            budgets.remove(&id);
        }
    }
    Ok(Json(json!({
        "data": core_model_status(&state, Some(&key)),
    })))
}

fn ordinary_directory(input: &str) -> Result<PathBuf, ApiError> {
    let path = FilePath::new(input);
    if !path.is_absolute() {
        return Err(ApiError::invalid("Session directory must be absolute"));
    }
    let path = path
        .canonicalize()
        .map_err(|_| ApiError::invalid("Session directory does not exist"))?;
    if !path.is_dir() {
        return Err(ApiError::invalid("Session location is not a directory"));
    }
    Ok(path)
}

async fn core_prompt(
    State(state): State<ServerState>,
    Path(id): Path<String>,
    request: Request<Body>,
) -> Result<Response, ApiError> {
    prompt_api::post_core(&state, &id, request).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InboxInput {
    id: Option<String>,
    kind: InboxKind,
    payload: Value,
    delivery: Option<Delivery>,
}

async fn admit_inbox(
    State(state): State<ServerState>,
    Path(id): Path<String>,
    input: Result<Json<InboxInput>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let input = parse_body(input)?;
    match input.kind {
        InboxKind::User | InboxKind::Synthetic
            if !input.payload.as_object().is_some_and(|payload| {
                payload.len() == 1
                    && payload
                        .get("text")
                        .and_then(Value::as_str)
                        .is_some_and(|text| text.len() <= 2_000_000)
            }) =>
        {
            return Err(ApiError::invalid(
                "Message inbox payload requires only bounded text",
            ));
        }
        InboxKind::Compaction if input.payload != json!({}) => {
            return Err(ApiError::invalid("Compaction payload must be empty"));
        }
        InboxKind::Move
            if !input
                .payload
                .pointer("/location/directory")
                .and_then(Value::as_str)
                .is_some_and(|directory| std::path::Path::new(directory).is_absolute()) =>
        {
            return Err(ApiError::invalid(
                "Move payload requires an absolute directory",
            ));
        }
        _ => {}
    }
    let mut store = lock_store(&state)?;
    if input.kind == InboxKind::Move {
        store
            .get_session(&id)?
            .ok_or_else(|| ApiError::session_not_found(id.clone()))?;
        return Err(ApiError::unavailable_reason(
            "Sessions must use the idle move route",
        ));
    }
    let admission = store.admit_inbox(AdmitInbox {
        id: input.id.unwrap_or_else(|| new_id("msg_")),
        session_id: id,
        kind: input.kind,
        payload: input.payload,
        delivery: input.delivery.unwrap_or(Delivery::Steer),
        now_ms: now_ms(),
    })?;
    let (status, item) = match admission {
        Admission::Enqueued(item) => ("enqueued", json!(item)),
        Admission::AlreadyPending(item) => ("already_pending", json!(item)),
        Admission::AlreadyDelivered(message) => ("already_delivered", json!(message)),
    };
    Ok(Json(json!({ "status": status, "data": item })))
}

async fn list_inbox(
    State(state): State<ServerState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let items = lock_store(&state)?.inbox(&id)?;
    Ok(Json(json!({ "data": items })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeliveryInput {
    delivery: Delivery,
}

async fn change_delivery(
    State(state): State<ServerState>,
    Path((id, inbox_id)): Path<(String, String)>,
    input: Result<Json<DeliveryInput>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let input = parse_body(input)?;
    let item = lock_store(&state)?.change_delivery(&id, &inbox_id, input.delivery)?;
    Ok(Json(json!({ "data": item })))
}

/// Delivers a waiting message at once: it goes alone into the step that
/// replaces the interrupted one; other steered input follows a step later.
/// An idle session starts a step for it.
async fn send_inbox_now(
    State(state): State<ServerState>,
    Path((id, inbox_id)): Path<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    let item = lock_store(&state)?.send_inbox_now(&id, &inbox_id, now_ms())?;
    interrupt::interrupt_session(&state, &id, true)?;
    Ok(Json(json!({ "data": item })))
}

async fn cancel_inbox(
    State(state): State<ServerState>,
    Path((id, inbox_id)): Path<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    let cancelled = lock_store(&state)?.cancel_inbox(&id, &inbox_id)?;
    Ok(Json(json!({ "cancelled": cancelled })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NewRequestInput {
    id: Option<String>,
    kind: RequestKind,
    payload: Value,
}

async fn record_request(
    State(state): State<ServerState>,
    Path(id): Path<String>,
    input: Result<Json<NewRequestInput>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let input = parse_body(input)?;
    // This is a core-internal request registration endpoint, not the old
    // permission evaluator or a form definition validator.
    let prefix = match input.kind {
        RequestKind::Permission => {
            let valid = input
                .payload
                .get("action")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty())
                && input
                    .payload
                    .get("resources")
                    .and_then(Value::as_array)
                    .is_some_and(|items| items.iter().all(Value::is_string));
            if !valid {
                return Err(ApiError::invalid("Invalid permission request payload"));
            }
            "per_"
        }
        RequestKind::Question => {
            let valid = input
                .payload
                .get("title")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty())
                && input
                    .payload
                    .get("fields")
                    .and_then(Value::as_array)
                    .is_some_and(|items| !items.is_empty());
            if !valid {
                return Err(ApiError::invalid("Invalid question request payload"));
            }
            "frm_"
        }
    };
    if input.id.as_deref().is_some_and(|id| id.starts_with("req:")) {
        return Err(ApiError::invalid("Executor request IDs are reserved"));
    }
    let request = lock_store(&state)?.record_request(NewRequest {
        id: input.id.unwrap_or_else(|| new_id(prefix)),
        session_id: id,
        kind: input.kind,
        payload: input.payload,
        now_ms: now_ms(),
    })?;
    Ok(Json(json!({ "data": public_request(&request) })))
}

async fn list_requests(
    State(state): State<ServerState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let requests = lock_store(&state)?.pending_requests(&id)?;
    Ok(Json(
        json!({ "data": requests.iter().map(public_request).collect::<Vec<_>>() }),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplyInput {
    response: Value,
}

async fn reply_request(
    State(state): State<ServerState>,
    Path((id, request_id)): Path<(String, String)>,
    input: Result<Json<ReplyInput>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let input = parse_body(input)?;
    let active = state.active.lock().map_err(|_| ApiError::unavailable())?;
    let mut store = lock_store(&state)?;
    let pending = store
        .pending_requests(&id)?
        .into_iter()
        .find(|request| request.id == request_id)
        .ok_or_else(|| ApiError::request_not_found(request_id.clone()))?;
    if pending.status != RequestStatus::Pending {
        return Err(ApiError::invalid("Request is already settled"));
    }
    let mut response = input.response;
    let compaction_owned = pending.kind == RequestKind::Question
        && pending.id.starts_with("req:compaction:")
        && pending.payload["owner"] == "compaction";
    match pending.kind {
        RequestKind::Permission => {
            response = permission_validation::validated_reply(&response)?;
        }
        RequestKind::Question => {
            if compaction_owned {
                // The store independently enforces the exact two choices in
                // the same transaction that settles the control and claim.
                if !linden_tool_router::question::valid_answer(
                    &pending.payload["request"],
                    &response,
                ) {
                    return Err(ApiError::invalid("Invalid compaction answer"));
                }
            } else {
                // Only executor-owned questions can resume a model tool call.
                // Native question answers use the same shape as the model tool;
                // MCP elicitation uses its own keyed input response shape.
                let request = pending.payload.get("request").unwrap_or(&Value::Null);
                let executor_owned =
                    pending.id.starts_with("req:") && pending.payload.get("tool_call").is_some();
                if executor_owned && request.get("questions").is_some() {
                    if !linden_tool_router::question::valid_answer(request, &response) {
                        return Err(ApiError::invalid("Invalid question answer"));
                    }
                } else {
                    let expected = request.get("inputRequests").and_then(Value::as_object);
                    let is_mcp_continuation = executor_owned
                        && request.get("type").and_then(Value::as_str)
                            == Some("mcp_input_required");
                    if !is_mcp_continuation || expected.is_none() {
                        return Err(ApiError::unavailable());
                    }
                    let expected = expected.expect("checked above");
                    let response = response
                        .as_object()
                        .ok_or_else(|| ApiError::invalid("Invalid MCP input response"))?;
                    let responses = response
                        .get("inputResponses")
                        .and_then(Value::as_object)
                        .ok_or_else(|| ApiError::invalid("Invalid MCP input response"))?;
                    if response.len() != 1
                        || expected.is_empty()
                        || responses.len() != expected.len()
                        || expected.keys().any(|key| !responses.contains_key(key))
                    {
                        return Err(ApiError::invalid("Invalid MCP input response"));
                    }
                }
            }
        }
    }
    let folder_reply = if pending.kind == RequestKind::Permission {
        workspace::reply_folder_request(&state, &mut store, &pending, &response)?
    } else {
        None
    };
    let mut moved = None;
    let (resolved, saved_permissions, resume_queued) = if compaction_owned {
        let (resolved, retry) =
            store.resolve_compaction_failure_request(&id, &request_id, response, now_ms())?;
        (resolved, None, retry)
    } else if let Some((resolved, folder_move)) = folder_reply {
        moved = folder_move;
        let resume = pending.id.starts_with("req:") && pending.payload.get("tool_call").is_some();
        (resolved, None, resume)
    } else if pending.kind == RequestKind::Permission && response["decision"] == "always" {
        let resume = pending.id.starts_with("req:") && pending.payload.get("tool_call").is_some();
        // A conversation with workspace settings remembers the grant there.
        if let Some(resolved) = workspace::remember(&state, &mut store, &pending)? {
            (resolved, None, resume)
        } else {
            let (resolved, permissions) = store.resolve_permission_always(
                &id,
                &request_id,
                now_ms(),
                active.contains(&id),
            )?;
            (resolved, Some(permissions), resume)
        }
    } else {
        let resolved = store.resolve_request(&id, &request_id, response, now_ms())?;
        let resume = pending.id.starts_with("req:") && pending.payload.get("tool_call").is_some();
        (resolved, None, resume)
    };
    drop(store);
    drop(active);
    workspace::finish_move(&state, moved)?;
    if let Some(permissions) = saved_permissions {
        state.publish(
            "session.permissions",
            json!({"sessionID": id, "permissions": permissions}),
        );
    }
    state.publish(
        "session.request.resolved",
        json!({ "sessionID": id, "request": public_request(&resolved) }),
    );
    if resume_queued {
        turn::resume_after_reply(state, id);
    } else if compaction_owned {
        state.publish(
            "session.compaction.cancelled",
            json!({"sessionID":id,"requestID":request_id}),
        );
        state.publish(
            "session.execution.interrupted",
            json!({"sessionID":id,"reason":"user"}),
        );
    }
    Ok(Json(
        json!({ "data": public_request(&resolved), "resumeQueued": resume_queued }),
    ))
}

/// The host keeps a session drain active while a native tool call is
/// waiting for approval or a question answer. Include those durable pending
/// requests as well as currently executing workers; standalone forms do not
/// turn a session into a model drain.
/// Sessions running a step in this process or waiting on a native question.
fn active_session_ids(state: &ServerState) -> Result<HashSet<String>, ApiError> {
    let mut ids = state
        .active
        .lock()
        .map_err(|_| ApiError {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            tag: "UnknownError",
            message: "Active run lock failed",
            id: None,
        })?
        .clone();
    ids.extend(lock_store(state)?.pending_native_request_sessions()?);
    Ok(ids)
}

async fn not_found() -> (StatusCode, Json<Value>) {
    (
        StatusCode::NOT_FOUND,
        Json(json!({ "_tag": "NotFoundError", "message": "Route not found" })),
    )
}

#[cfg(test)]
mod core_model_recovery_tests {
    use super::*;

    #[tokio::test]
    async fn core_recovery_refuses_an_active_worker_even_with_valid_candidate() {
        use linden_session_store::ExclusiveDatabaseOwner;
        let temp = tempfile::tempdir().unwrap();
        let database = temp.path().join("active-recovery.sqlite");
        let session_id = "ses_active_recovery";
        let mut old = ExclusiveDatabaseOwner::open(&database).unwrap();
        let old_id = old.register_new_run_owner().unwrap();
        let store = old.store_mut();
        store
            .create_session(CreateSession {
                id: session_id.into(),
                parent_id: None,
                directory: Some(temp.path().to_string_lossy().into_owned()),
                title: None,
                permissions: None,
                metadata: None,
                now_ms: 1,
            })
            .unwrap();
        store
            .switch_core_model_when_idle(session_id, "removed", 2)
            .unwrap();
        store
            .accept_run_with_core_model_selection(
                session_id,
                "run_old",
                &old_id,
                3,
                Some("removed"),
                None,
            )
            .unwrap();
        store.claim_execution(session_id, 4).unwrap();
        drop(old);
        let owner = ExclusiveDatabaseOwner::open(&database).unwrap();
        let state = ServerState::new_with_exclusive_database_owner(
            owner,
            "fixture-password".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap();
        let candidate = state
            .store
            .lock()
            .unwrap()
            .core_claim_recovery_candidate(session_id, &state.run_instance_id)
            .unwrap()
            .unwrap();
        state.active.lock().unwrap().insert(session_id.into());
        let result = abandon_core_model_claim(
            State(state.clone()),
            Path(session_id.into()),
            Ok(Json(CoreModelRecoveryInput {
                model_id: candidate.model_id,
                run_id: candidate.run_id,
                claimed_at_ms: candidate.claimed_at_ms,
                resume_attempts: candidate.resume_attempts,
            })),
        )
        .await;
        assert!(result.is_err());
        assert!(state
            .store
            .lock()
            .unwrap()
            .has_execution_claim(session_id)
            .unwrap());
        assert_eq!(
            state
                .store
                .lock()
                .unwrap()
                .run(session_id, "run_old")
                .unwrap()
                .unwrap()
                .status,
            "accepted"
        );
    }
}
