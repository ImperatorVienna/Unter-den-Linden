//! MCP connection lifecycle and tool registry for Linden Core.
//!
//! Configuration import, OAuth browser flow, credential persistence and host
//! permission UI are separate layers. This crate only connects explicitly
//! registered services. It never scans configuration directories.

mod legacy_sse;
mod model;
pub mod oauth;
pub use model::*;

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex as StdMutex, RwLock as StdRwLock,
    },
    time::{Duration, Instant},
};

use futures_util::future::join_all;
use http::{HeaderName, HeaderValue};
#[cfg(feature = "desktop-stdio")]
use rmcp::transport::TokioChildProcess;
use rmcp::{
    model::{
        CallToolRequestParams, CallToolResponse, ClientCapabilities, ClientConfig, ClientRequest,
        ElicitRequestParams, ElicitResult, ElicitationAction, ElicitationCapability,
        FormElicitationCapability, Implementation, ListToolsRequest, PaginatedRequestParams,
        ProtocolVersion, ServerResult,
    },
    service::{NotificationContext, Peer, RoleClient, RunningService, ServiceError},
    transport::{
        streamable_http_client::StreamableHttpClientTransportConfig, StreamableHttpClientTransport,
    },
    ClientHandler, ClientLifecycleMode, ClientServiceExt, ServiceExt,
};
#[cfg(feature = "desktop-stdio")]
use rmcp::{
    service::{RxJsonRpcMessage, TxJsonRpcMessage},
    transport::Transport,
};
use thiserror::Error;
use tokio::sync::{watch, Mutex, RwLock};
use tokio_util::sync::CancellationToken;
use url::{Host, Url};

const MAX_TOOLS: usize = 1_000;
const MAX_PAGES: usize = 100;
const MAX_STEP_REFRESH_ATTEMPTS: usize = 3;
const DEFAULT_TOOL_RECHECK_INTERVAL: Duration = Duration::from_secs(5 * 60);
// rmcp stdio waits up to three seconds for exit, then up to three more
// after SIGTERM before force-killing; allow that cleanup to finish.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(7);
const INITIAL_RECONNECT_BACKOFF: Duration = Duration::from_millis(250);
const MAX_RECONNECT_BACKOFF: Duration = Duration::from_secs(30);

/// All public errors are deliberately bounded codes. SDK errors may contain
/// remote response bodies or configured URLs and are never exposed verbatim.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum RuntimeError {
    #[error("invalid MCP service configuration")]
    InvalidConfig,
    #[error("MCP service already exists")]
    AlreadyExists,
    #[error("MCP service not found")]
    NotFound,
    #[error("MCP service is disabled")]
    Disabled,
    #[error("MCP service is not ready")]
    NotReady,
    #[error("MCP server requires authorization")]
    AuthorizationRequired,
    #[error("MCP connection failed")]
    ConnectionFailed,
    #[error("MCP tool discovery failed")]
    DiscoveryFailed,
    #[error("MCP tool not found")]
    ToolNotFound,
    #[error("MCP tool call was not approved")]
    ApprovalDenied,
    #[error("MCP tool call failed")]
    CallFailed,
    #[error("MCP tool call was cancelled")]
    Cancelled,
    #[error("MCP operation timed out")]
    Timeout,
}

struct ConnectFailure {
    error: RuntimeError,
    /// Raw server challenge, kept internal and never included in status/debug output.
    challenge: Option<String>,
}

impl From<RuntimeError> for ConnectFailure {
    fn from(error: RuntimeError) -> Self {
        Self {
            error,
            challenge: None,
        }
    }
}

#[derive(Clone)]
struct RuntimeClientHandler {
    changed: watch::Sender<u64>,
    server_id: String,
    cancel: CancellationToken,
    elicitation: Arc<StdRwLock<Option<Arc<dyn ElicitationHandler>>>>,
}

impl ClientHandler for RuntimeClientHandler {
    fn get_info(&self) -> ClientConfig {
        let mut capabilities = ClientCapabilities::default();
        // Tool calls can return MCP InputRequired with a form even when there
        // is no server-initiated elicitation hook. The bridge forwards that
        // form to the host as a durable question; without this declaration,
        // 2026-07-28 services reject tools/call before returning the form.
        let form = ElicitationCapability::new().with_form(FormElicitationCapability::new());
        capabilities.elicitation = Some(form);
        ClientConfig::new(
            capabilities,
            Implementation::new("linden-core", env!("CARGO_PKG_VERSION")),
        )
    }

    async fn create_elicitation(
        &self,
        request: ElicitRequestParams,
        context: rmcp::service::RequestContext<RoleClient>,
    ) -> Result<ElicitResult, rmcp::ErrorData> {
        let handler = self.elicitation.read().ok().and_then(|hook| hook.clone());
        match handler {
            Some(handler) => {
                let response = tokio::select! {
                    biased;
                    _ = self.cancel.cancelled() => ElicitResult::new(ElicitationAction::Cancel),
                    _ = context.ct.cancelled() => ElicitResult::new(ElicitationAction::Cancel),
                    response = handler.respond(&self.server_id, request) => response,
                };
                Ok(response)
            }
            None => Ok(ElicitResult::new(ElicitationAction::Decline)),
        }
    }

    async fn on_tool_list_changed(&self, _context: NotificationContext<RoleClient>) {
        self.changed
            .send_modify(|version| *version = version.saturating_add(1));
    }
}

type ClientConnection = RunningService<RoleClient, RuntimeClientHandler>;

struct SlotInner {
    enabled: bool,
    state: ConnectionState,
    connection: Option<ClientConnection>,
    transport_shutdown: Option<Arc<TransportShutdown>>,
    auth_challenge: Option<String>,
    cancel: CancellationToken,
    tools: Vec<ToolInfo>,
    instructions: Option<String>,
    revision: u64,
    seen_notification: u64,
    notifications: watch::Receiver<u64>,
    last_tool_check: Option<Instant>,
    epoch: u64,
    reconnect_eligible: bool,
    reconnect_failures: u32,
    next_reconnect_at: Option<Instant>,
}

/// A transport can still be shutting down after its startup future is
/// dropped. The slot's next attempt waits for the transport itself to finish.
struct TransportShutdown {
    spawned: AtomicBool,
    done: CancellationToken,
}

impl TransportShutdown {
    fn new() -> Self {
        Self {
            spawned: AtomicBool::new(false),
            done: CancellationToken::new(),
        }
    }
}

#[cfg(feature = "desktop-stdio")]
struct TrackedStdio {
    transport: Option<TokioChildProcess>,
    shutdown: Arc<TransportShutdown>,
}

#[cfg(feature = "desktop-stdio")]
impl Transport<RoleClient> for TrackedStdio {
    type Error = std::io::Error;

    fn send(
        &mut self,
        item: TxJsonRpcMessage<RoleClient>,
    ) -> impl std::future::Future<Output = Result<(), Self::Error>> + Send + 'static {
        self.transport
            .as_mut()
            .expect("stdio transport present")
            .send(item)
    }

    async fn receive(&mut self) -> Option<RxJsonRpcMessage<RoleClient>> {
        self.transport.as_mut()?.receive().await
    }

    async fn close(&mut self) -> Result<(), Self::Error> {
        self.transport
            .as_mut()
            .expect("stdio transport present")
            .close()
            .await
    }
}

#[cfg(feature = "desktop-stdio")]
impl Drop for TrackedStdio {
    fn drop(&mut self) {
        if let Some(mut transport) = self.transport.take() {
            let shutdown = self.shutdown.clone();
            spawn_cleanup(async move {
                // An in-flight write can prevent the graceful close from
                // taking the stdio lock. Bound it, then kill and reap the
                // child directly before releasing the slot cleanup barrier.
                let _ = tokio::time::timeout(SHUTDOWN_TIMEOUT, transport.graceful_shutdown()).await;
                let reaped = if let Some(mut child) = transport.into_inner() {
                    matches!(
                        tokio::time::timeout(SHUTDOWN_TIMEOUT, Box::into_pin(child.kill())).await,
                        Ok(Ok(()))
                    ) || child.try_wait().is_ok_and(|status| status.is_some())
                } else {
                    true
                };
                if reaped {
                    shutdown.done.cancel();
                } else {
                    // Do not permit a successor on this same registration
                    // while the previous child's exit is unconfirmed.
                    tracing::error!("stdio MCP child exit unconfirmed after forced cleanup");
                }
            });
        }
    }
}

fn spawn_cleanup(future: impl std::future::Future<Output = ()> + Send + 'static) {
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.spawn(future);
    } else {
        // A future may be dropped outside its original runtime during host
        // shutdown. Build a temporary executor so cleanup still completes.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("temporary cleanup runtime");
        runtime.block_on(future);
    }
}

/// Dropping an in-progress connect must retire its local work even when the
/// caller aborts the future before it can update the slot under the async lock.
/// The next status check or authorized model step observes the cancelled token
/// and makes the slot reconnectable; neither operation starts work on its own.
struct ConnectAttempt {
    slot_cancel: CancellationToken,
    cleanup_done: CancellationToken,
    transport_shutdown: Arc<TransportShutdown>,
    previous_shutdown: Option<Arc<TransportShutdown>>,
    connection: Option<ClientConnection>,
    committed: bool,
}

impl ConnectAttempt {
    fn new(
        slot_cancel: CancellationToken,
        cleanup_done: CancellationToken,
        transport_shutdown: Arc<TransportShutdown>,
    ) -> Self {
        Self {
            slot_cancel,
            cleanup_done,
            transport_shutdown,
            previous_shutdown: None,
            connection: None,
            committed: false,
        }
    }
}

impl Drop for ConnectAttempt {
    fn drop(&mut self) {
        if self.committed {
            self.cleanup_done.cancel();
            return;
        }
        self.slot_cancel.cancel();
        let connection = self.connection.take();
        let cleanup_done = self.cleanup_done.clone();
        let transport_shutdown = self.transport_shutdown.clone();
        let previous_shutdown = self.previous_shutdown.take();
        // The transport future is dropped before this guard. If it never
        // spawned a child, there is no transport shutdown to await.
        if !transport_shutdown.spawned.load(Ordering::Acquire) {
            transport_shutdown.done.cancel();
        }
        spawn_cleanup(async move {
            if let Some(mut connection) = connection {
                let _ = connection.close_with_timeout(SHUTDOWN_TIMEOUT).await;
            }
            if let Some(previous_shutdown) = previous_shutdown {
                if previous_shutdown.spawned.load(Ordering::Acquire) {
                    previous_shutdown.done.cancelled().await;
                }
            }
            transport_shutdown.done.cancelled().await;
            cleanup_done.cancel();
        });
    }
}

struct ServerSlot {
    registration_id: String,
    spec: ServerSpec,
    host_builtin: bool,
    inner: Mutex<SlotInner>,
    refresh_gate: Mutex<()>,
    pending_attempts: StdMutex<Vec<(u64, CancellationToken)>>,
}

impl ServerSlot {
    fn approval_identity(&self, inner: &SlotInner) -> String {
        format!(
            "{}:{}:{}",
            self.registration_id, inner.epoch, inner.revision
        )
    }

    fn new(spec: ServerSpec, host_builtin: bool, registration_id: Option<String>) -> Self {
        let (_, receiver) = watch::channel(0);
        let state = if spec.enabled {
            ConnectionState::Disconnected
        } else {
            ConnectionState::Disabled
        };
        Self {
            // The persisted digest is only for saved `always` policy. Append a
            // fresh nonce so a parked one-time approval cannot survive restart.
            registration_id: registration_id.map_or_else(
                || uuid::Uuid::new_v4().to_string(),
                |identity| format!("{identity}.{}", uuid::Uuid::new_v4()),
            ),
            inner: Mutex::new(SlotInner {
                enabled: spec.enabled,
                state,
                connection: None,
                transport_shutdown: None,
                auth_challenge: None,
                cancel: CancellationToken::new(),
                tools: Vec::new(),
                instructions: None,
                revision: 0,
                seen_notification: 0,
                notifications: receiver,
                last_tool_check: None,
                epoch: 0,
                reconnect_eligible: false,
                reconnect_failures: 0,
                next_reconnect_at: None,
            }),
            refresh_gate: Mutex::new(()),
            pending_attempts: StdMutex::new(Vec::new()),
            spec,
            host_builtin,
        }
    }
}

/// Identifies exactly one registration, even if another service later reuses
/// the same ID. Cleanup can remove the old slot without touching its successor.
#[derive(Clone)]
pub struct RegistrationHandle {
    id: String,
    slot: Arc<ServerSlot>,
}

/// Separate slots allow one MCP server to fail or stall without blocking the others.
pub struct McpRuntime {
    slots: RwLock<BTreeMap<String, Arc<ServerSlot>>>,
    authorizer: Arc<dyn ToolAuthorizer>,
    elicitation: Arc<StdRwLock<Option<Arc<dyn ElicitationHandler>>>>,
    tool_recheck_interval: Duration,
    /// Services the trusted host designated at startup to receive the calling
    /// session's ID in request metadata, like the built-in folder service.
    session_context: StdRwLock<HashSet<String>>,
    host_only: StdRwLock<HashSet<String>>,
}

impl Default for McpRuntime {
    fn default() -> Self {
        Self::new()
    }
}

impl McpRuntime {
    /// Tool execution is denied until the host provides an approval policy.
    pub fn new() -> Self {
        Self::with_authorizer(Arc::new(DenyAll), None)
    }

    pub fn with_authorizer(
        authorizer: Arc<dyn ToolAuthorizer>,
        elicitation: Option<Arc<dyn ElicitationHandler>>,
    ) -> Self {
        Self {
            slots: RwLock::new(BTreeMap::new()),
            authorizer,
            elicitation: Arc::new(StdRwLock::new(elicitation)),
            tool_recheck_interval: DEFAULT_TOOL_RECHECK_INTERVAL,
            session_context: StdRwLock::new(HashSet::new()),
            host_only: StdRwLock::new(HashSet::new()),
        }
    }

    /// Replace the services only the host itself calls (for example the
    /// compaction summary service). Their tools are never listed for a model
    /// step, and a model's tool call cannot reach them.
    pub fn set_host_only_services(&self, service_ids: impl IntoIterator<Item = String>) {
        if let Ok(mut installed) = self.host_only.write() {
            *installed = service_ids.into_iter().collect();
        }
    }

    pub fn is_host_only(&self, service_id: &str) -> bool {
        self.host_only
            .read()
            .is_ok_and(|ids| ids.contains(service_id))
    }

    /// Replace the host-designated services that receive the calling session's
    /// ID (`ai.linden/sessionID`) in tool call metadata. Only a trusted host
    /// sets this; no service, config file or HTTP request can add itself.
    pub fn set_session_context_services(&self, service_ids: impl IntoIterator<Item = String>) {
        if let Ok(mut installed) = self.session_context.write() {
            *installed = service_ids.into_iter().collect();
        }
    }

    /// Install a host form handler for existing and future connections. The
    /// advertised capability is limited to form elicitation.
    pub fn set_elicitation_handler(&self, handler: Option<Arc<dyn ElicitationHandler>>) {
        if let Ok(mut installed) = self.elicitation.write() {
            *installed = handler;
        }
    }

    /// Reconcile the full list even when a connected server's change notice
    /// was lost. The default is five minutes; zero forces a check each step.
    /// This affects only this runtime and never silently hides tools.
    pub fn with_tool_recheck_interval(mut self, interval: Duration) -> Self {
        self.tool_recheck_interval = interval;
        self
    }

    pub async fn register(&self, spec: ServerSpec) -> Result<(), RuntimeError> {
        self.register_tracked(spec).await.map(|_| ())
    }

    /// Register and return an identity-bound cleanup handle. A caller that
    /// may be cancelled after registration can retain this handle and later
    /// remove only this exact slot, never a same-name replacement.
    pub async fn register_tracked(
        &self,
        spec: ServerSpec,
    ) -> Result<RegistrationHandle, RuntimeError> {
        validate_spec(&spec, false)?;
        self.insert_spec(spec, false, None).await
    }

    /// Register a committed declaration with a store-issued stable identity.
    /// The trusted host must rotate it on configuration, endpoint, or
    /// authorization changes. Uncommitted services use `register_tracked`.
    pub async fn register_tracked_persisted(
        &self,
        spec: ServerSpec,
        registration_id: String,
    ) -> Result<RegistrationHandle, RuntimeError> {
        validate_spec(&spec, false)?;
        if registration_id.len() != 65
            || !registration_id.starts_with('p')
            || !registration_id[1..]
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit())
        {
            return Err(RuntimeError::InvalidConfig);
        }
        self.insert_spec(spec, false, Some(registration_id)).await
    }

    /// Register an old Linden host-owned built-in. This is deliberately not
    /// the general import path: only `linden_folder` on a literal loopback
    /// Streamable HTTP endpoint is accepted. The host must authenticate that
    /// endpoint and grant it to the specific conversation separately.
    pub async fn register_host_builtin(&self, spec: ServerSpec) -> Result<(), RuntimeError> {
        validate_spec(&spec, true)?;
        if spec.id != "linden_folder" || !host_builtin_loopback(&spec.transport) {
            return Err(RuntimeError::InvalidConfig);
        }
        self.insert_spec(spec, true, None).await.map(|_| ())
    }

    async fn insert_spec(
        &self,
        spec: ServerSpec,
        host_builtin: bool,
        registration_id: Option<String>,
    ) -> Result<RegistrationHandle, RuntimeError> {
        let mut slots = self.slots.write().await;
        if slots.contains_key(&spec.id) {
            return Err(RuntimeError::AlreadyExists);
        }
        let id = spec.id.clone();
        let slot = Arc::new(ServerSlot::new(spec, host_builtin, registration_id));
        slots.insert(id.clone(), Arc::clone(&slot));
        Ok(RegistrationHandle { id, slot })
    }

    pub async fn unregister(&self, id: &str) -> Result<(), RuntimeError> {
        let slot = self
            .slots
            .write()
            .await
            .remove(id)
            .ok_or(RuntimeError::NotFound)?;
        stop(&slot, false).await;
        Ok(())
    }

    /// Remove a registration only if it is still the same slot. In particular,
    /// a delayed cancellation cleanup cannot remove a service re-registered
    /// under the same ID by a newer restore.
    pub async fn unregister_if_current(&self, handle: RegistrationHandle) -> bool {
        let removed = {
            let mut slots = self.slots.write().await;
            if slots
                .get(&handle.id)
                .is_some_and(|current| Arc::ptr_eq(current, &handle.slot))
            {
                slots.remove(&handle.id);
                true
            } else {
                false
            }
        };
        // A previous cleanup may have been cancelled after map removal but
        // before stopping this old slot. Stop by identity even when a newer
        // registration now occupies the same name.
        stop(&handle.slot, false).await;
        removed
    }

    pub async fn set_enabled(&self, id: &str, enabled: bool) -> Result<(), RuntimeError> {
        let slot = self.slot(id).await?;
        if !enabled {
            stop(&slot, true).await;
            return Ok(());
        }
        {
            let mut inner = slot.inner.lock().await;
            sync_closed(&mut inner);
            if inner.enabled
                && matches!(
                    inner.state,
                    ConnectionState::Ready | ConnectionState::Connecting
                )
            {
                return Ok(());
            }
            inner.enabled = true;
            inner.state = ConnectionState::Disconnected;
        }
        self.connect(id).await
    }

    pub async fn connect(&self, id: &str) -> Result<(), RuntimeError> {
        let slot = self.slot(id).await?;
        let (
            cancel,
            epoch,
            previous_connection,
            previous_shutdown,
            previous_attempts,
            cleanup_done,
        ) = {
            let mut inner = slot.inner.lock().await;
            sync_closed(&mut inner);
            if !inner.enabled {
                return Err(RuntimeError::Disabled);
            }
            if inner.state == ConnectionState::Connecting {
                return Err(RuntimeError::NotReady);
            }
            if inner.state == ConnectionState::Ready
                && inner
                    .connection
                    .as_ref()
                    .is_some_and(|client| !client.is_closed())
            {
                return Ok(());
            }
            let previous_connection = inner.connection.take();
            let previous_shutdown = inner.transport_shutdown.take();
            inner.cancel.cancel();
            inner.cancel = CancellationToken::new();
            inner.epoch = inner.epoch.wrapping_add(1);
            inner.state = ConnectionState::Connecting;
            inner.auth_challenge = None;
            inner.last_tool_check = None;
            inner.reconnect_eligible = true;
            inner.next_reconnect_at = None;
            if !inner.tools.is_empty() {
                inner.revision = inner.revision.saturating_add(1);
            }
            inner.tools.clear();
            inner.instructions = None;
            // This queue belongs to the original slot, not its public name.
            // Register the attempt before the first await so a successor sees
            // cleanup still in flight even after status becomes Disconnected.
            let mut pending = slot.pending_attempts.lock().expect("attempt lock poisoned");
            pending.retain(|(_, done)| !done.is_cancelled());
            let previous_attempts = pending
                .iter()
                .map(|(_, done)| done.clone())
                .collect::<Vec<_>>();
            let cleanup_done = CancellationToken::new();
            pending.push((inner.epoch, cleanup_done.clone()));
            (
                inner.cancel.clone(),
                inner.epoch,
                previous_connection,
                previous_shutdown,
                previous_attempts,
                cleanup_done,
            )
        };
        let transport_shutdown = Arc::new(TransportShutdown::new());
        let mut attempt = ConnectAttempt::new(cancel.clone(), cleanup_done, transport_shutdown);
        attempt.connection = previous_connection;
        attempt.previous_shutdown = previous_shutdown;
        let cleanup_deadline = tokio::time::Instant::now() + SHUTDOWN_TIMEOUT;
        for previous_done in previous_attempts {
            let waited = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(RuntimeError::NotReady),
                waited = tokio::time::timeout_at(cleanup_deadline, previous_done.cancelled()) => waited,
            };
            if waited.is_err() {
                // Never start a successor while the previous transport may
                // still be alive. Return a bounded error and retire this
                // attempt; a later explicit connect may try again.
                cancel.cancel();
                let mut inner = slot.inner.lock().await;
                if inner.epoch == epoch && inner.state == ConnectionState::Connecting {
                    inner.state = ConnectionState::Failed;
                    inner.reconnect_eligible = false;
                    inner.next_reconnect_at = None;
                }
                return Err(RuntimeError::Timeout);
            }
        }
        if let Some(previous_connection) = attempt.connection.as_mut() {
            // Keep ownership in the guard while closing. If the waiting
            // caller is aborted here, Drop continues closing independently.
            let _ = previous_connection
                .close_with_timeout(SHUTDOWN_TIMEOUT)
                .await;
            attempt.connection = None;
        }
        if let Some(previous_shutdown) = attempt.previous_shutdown.as_ref() {
            if previous_shutdown.spawned.load(Ordering::Acquire) {
                // Closing a committed service and confirming transport exit
                // each get one bounded window. A close timeout does not mean
                // the child is gone, but it may finish just afterward.
                let shutdown_deadline = tokio::time::Instant::now() + SHUTDOWN_TIMEOUT;
                let waited = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(RuntimeError::NotReady),
                    waited = tokio::time::timeout_at(shutdown_deadline, previous_shutdown.done.cancelled()) => waited,
                };
                if waited.is_err() {
                    cancel.cancel();
                    let mut inner = slot.inner.lock().await;
                    if inner.epoch == epoch && inner.state == ConnectionState::Connecting {
                        inner.state = ConnectionState::Failed;
                        inner.reconnect_eligible = false;
                        inner.next_reconnect_at = None;
                    }
                    return Err(RuntimeError::Timeout);
                }
            }
        }
        let (tx, rx) = watch::channel(0);
        let seen_notification = *rx.borrow();
        let handler = RuntimeClientHandler {
            changed: tx,
            server_id: slot.spec.id.clone(),
            cancel: cancel.clone(),
            elicitation: self.elicitation.clone(),
        };
        let startup_deadline = tokio::time::Instant::now() + slot.spec.connect_timeout;
        let result = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(RuntimeError::NotReady),
            result = async {
                let client = tokio::time::timeout_at(
                    startup_deadline,
                    connect_transport(
                        &slot.spec.transport,
                        slot.spec.protocol_mode,
                        handler,
                        slot.host_builtin,
                        attempt.transport_shutdown.clone(),
                    ),
                )
                .await
                .map_err(|_| ConnectFailure::from(RuntimeError::Timeout))??;
                let peer = client.peer().clone();
                let instructions = peer.peer_info().and_then(|info| info.instructions.clone());
                attempt.connection = Some(client);
                // With no explicit catalog timeout, retain the former shared
                // startup deadline for handshake plus initial discovery.
                let discovered = if let Some(timeout) = slot.spec.catalog_timeout {
                    tokio::time::timeout(timeout, fetch_tools(&peer)).await
                } else {
                    tokio::time::timeout_at(startup_deadline, fetch_tools(&peer)).await
                };
                let tools = discovered
                    .map_err(|_| ConnectFailure::from(RuntimeError::Timeout))?
                    .map_err(ConnectFailure::from)?;
                Ok::<_, ConnectFailure>((tools, instructions))
            } => result,
        };
        let mut inner = slot.inner.lock().await;
        if inner.epoch != epoch || !inner.enabled {
            return Err(RuntimeError::NotReady);
        }
        match result {
            Ok((tools, instructions)) => {
                inner.instructions = instructions;
                inner.seen_notification = seen_notification;
                inner.notifications = rx;
                inner.connection = attempt.connection.take();
                inner.transport_shutdown = Some(attempt.transport_shutdown.clone());
                inner.tools = tools;
                inner.revision = inner.revision.saturating_add(1);
                inner.state = ConnectionState::Ready;
                inner.last_tool_check = Some(Instant::now());
                inner.auth_challenge = None;
                inner.reconnect_failures = 0;
                inner.next_reconnect_at = None;
                attempt.committed = true;
                Ok(())
            }
            Err(failure) => {
                inner.state = state_for_error(failure.error);
                inner.auth_challenge = failure.challenge;
                if retryable_connection_error(failure.error) {
                    schedule_reconnect(&mut inner);
                } else {
                    inner.reconnect_eligible = false;
                    inner.reconnect_failures = 0;
                    inner.next_reconnect_at = None;
                }
                Err(failure.error)
            }
        }
    }

    pub async fn reconnect(&self, id: &str) -> Result<(), RuntimeError> {
        let slot = self.slot(id).await?;
        stop(&slot, false).await;
        self.connect(id).await
    }

    pub async fn status(&self, id: &str) -> Result<ServerStatus, RuntimeError> {
        let slot = self.slot(id).await?;
        let mut inner = slot.inner.lock().await;
        sync_closed(&mut inner);
        let stale = tool_list_stale(&inner, self.tool_recheck_interval);
        Ok(ServerStatus {
            id: slot.spec.id.clone(),
            transport: slot.spec.transport.kind(),
            state: inner.state,
            tool_count: inner.tools.len(),
            tool_revision: inner.revision,
            approval_identity: slot.approval_identity(&inner),
            tools_stale: stale || inner.state == ConnectionState::DiscoveryFailed,
        })
    }

    /// Raw WWW-Authenticate challenge from the last failed initialization.
    /// Pass only to `OAuthOptions.challenge`; it is intentionally absent from
    /// public status/diagnostics because remote values may contain sensitive data.
    pub async fn authorization_challenge(&self, id: &str) -> Result<Option<String>, RuntimeError> {
        let slot = self.slot(id).await?;
        let inner = slot.inner.lock().await;
        Ok(if inner.state == ConnectionState::AuthorizationRequired {
            inner.auth_challenge.clone()
        } else {
            None
        })
    }

    pub async fn statuses(&self) -> Vec<ServerStatus> {
        let slots = self
            .slots
            .read()
            .await
            .values()
            .cloned()
            .collect::<Vec<_>>();
        let mut result = Vec::with_capacity(slots.len());
        for slot in slots {
            let mut inner = slot.inner.lock().await;
            sync_closed(&mut inner);
            result.push(ServerStatus {
                id: slot.spec.id.clone(),
                transport: slot.spec.transport.kind(),
                state: inner.state,
                tool_count: inner.tools.len(),
                tool_revision: inner.revision,
                approval_identity: slot.approval_identity(&inner),
                tools_stale: tool_list_stale(&inner, self.tool_recheck_interval)
                    || inner.state == ConnectionState::DiscoveryFailed,
            });
        }
        result
    }

    pub async fn tools(&self, id: &str) -> Result<ToolSnapshot, RuntimeError> {
        let slot = self.slot(id).await?;
        let mut inner = slot.inner.lock().await;
        sync_closed(&mut inner);
        if inner.state != ConnectionState::Ready {
            return Err(RuntimeError::NotReady);
        }
        let stale = tool_list_stale(&inner, self.tool_recheck_interval);
        Ok(ToolSnapshot {
            revision: inner.revision,
            approval_identity: slot.approval_identity(&inner),
            stale,
            instructions: inner.instructions.clone(),
            tools: inner.tools.clone(),
        })
    }

    /// Forces an uncached tools/list request, including all pagination pages.
    pub async fn refresh(&self, id: &str) -> Result<ToolSnapshot, RuntimeError> {
        let slot = self.slot(id).await?;
        let _gate = slot.refresh_gate.lock().await;
        self.refresh_slot(&slot).await
    }

    /// A model step only fetches a dirty or expired directory. Concurrent
    /// steps share the same per-service gate and the second rechecks freshness.
    async fn refresh_if_needed(&self, id: &str) -> Result<ToolSnapshot, RuntimeError> {
        let slot = self.slot(id).await?;
        let _gate = slot.refresh_gate.lock().await;
        {
            let mut inner = slot.inner.lock().await;
            sync_closed(&mut inner);
            if inner.state == ConnectionState::Ready
                && !tool_list_stale(&inner, self.tool_recheck_interval)
            {
                return Ok(ToolSnapshot {
                    revision: inner.revision,
                    approval_identity: slot.approval_identity(&inner),
                    stale: false,
                    instructions: inner.instructions.clone(),
                    tools: inner.tools.clone(),
                });
            }
            if !matches!(
                inner.state,
                ConnectionState::Ready | ConnectionState::DiscoveryFailed
            ) {
                return Err(status_error(inner.state));
            }
        }
        self.refresh_slot(&slot).await
    }

    async fn refresh_slot(&self, slot: &ServerSlot) -> Result<ToolSnapshot, RuntimeError> {
        let (peer, cancel, epoch, notification) = {
            let mut inner = slot.inner.lock().await;
            sync_closed(&mut inner);
            if !matches!(
                inner.state,
                ConnectionState::Ready | ConnectionState::DiscoveryFailed
            ) {
                return Err(RuntimeError::NotReady);
            }
            let peer = inner
                .connection
                .as_ref()
                .ok_or(RuntimeError::NotReady)?
                .peer()
                .clone();
            let notification = *inner.notifications.borrow();
            (peer, inner.cancel.clone(), inner.epoch, notification)
        };
        let fetched = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(RuntimeError::NotReady),
            result = tokio::time::timeout(slot.spec.catalog_timeout.unwrap_or(slot.spec.connect_timeout), fetch_tools(&peer)) => result,
        };
        let tools = match fetched {
            Ok(Ok(tools)) => tools,
            Ok(Err(error)) => {
                if error == RuntimeError::ConnectionFailed {
                    mark_transport_disconnected(slot, epoch).await;
                } else {
                    mark_discovery_failed(slot, epoch).await;
                }
                return Err(error);
            }
            Err(_) => {
                mark_discovery_failed(slot, epoch).await;
                return Err(RuntimeError::Timeout);
            }
        };
        let mut inner = slot.inner.lock().await;
        if inner.epoch != epoch
            || !inner.enabled
            || !matches!(
                inner.state,
                ConnectionState::Ready | ConnectionState::DiscoveryFailed
            )
        {
            return Err(RuntimeError::NotReady);
        }
        if inner.tools != tools {
            inner.revision = inner.revision.saturating_add(1);
        }
        inner.tools = tools;
        inner.state = ConnectionState::Ready;
        inner.seen_notification = notification;
        inner.last_tool_check = Some(Instant::now());
        let stale = tool_list_stale(&inner, self.tool_recheck_interval);
        Ok(ToolSnapshot {
            revision: inner.revision,
            approval_identity: slot.approval_identity(&inner),
            stale,
            instructions: inner.instructions.clone(),
            tools: inner.tools.clone(),
        })
    }

    pub async fn refresh_all(&self) -> Vec<(String, Result<ToolSnapshot, RuntimeError>)> {
        let ids = self.slots.read().await.keys().cloned().collect::<Vec<_>>();
        let mut result = Vec::with_capacity(ids.len());
        for id in ids {
            let outcome = self.refresh(&id).await;
            result.push((id, outcome));
        }
        result
    }

    /// Get current, service-qualified tools before each model step. Dirty or
    /// expired services refresh concurrently, so a slow service cannot delay
    /// a faster service's request. A notification racing with tools/list causes a
    /// bounded retry; after repeated races or errors that service contributes
    /// no tools. The caller must inspect failures and decide how to present
    /// them. A notification arriving after this method returns is handled on
    /// the next step, and call_tool rechecks staleness before invocation.
    pub async fn tools_for_model_step(&self) -> StepToolCatalog {
        self.tools_for_model_step_matching(None).await
    }

    /// Discover only these exact registered service IDs for one model step.
    /// Excluded services are skipped before status inspection or `tools/list`;
    /// this does not change their connection, notification, or TTL state.
    pub async fn tools_for_model_step_filtered(
        &self,
        allowed_service_ids: &HashSet<String>,
    ) -> StepToolCatalog {
        self.tools_for_model_step_matching(Some(allowed_service_ids))
            .await
    }

    async fn tools_for_model_step_matching(
        &self,
        allowed_service_ids: Option<&HashSet<String>>,
    ) -> StepToolCatalog {
        let ids = self
            .slots
            .read()
            .await
            .keys()
            .filter(|id| allowed_service_ids.is_none_or(|allowed| allowed.contains(*id)))
            .filter(|id| !self.is_host_only(id))
            .cloned()
            .collect::<Vec<_>>();
        let outcomes = join_all(ids.into_iter().map(|id| self.refresh_for_step(id))).await;
        let mut catalog = StepToolCatalog::default();
        for outcome in outcomes.into_iter().flatten() {
            match outcome {
                Ok(service) => catalog.services.push(service),
                Err(failure) => catalog.failures.push(failure),
            }
        }
        catalog
    }

    async fn refresh_for_step(
        &self,
        id: String,
    ) -> Option<Result<StepServiceTools, StepServiceFailure>> {
        let mut status = match self.status(&id).await {
            Ok(status) => status,
            Err(RuntimeError::NotFound) => return None,
            Err(error) => {
                return Some(Err(StepServiceFailure {
                    server_id: id,
                    error,
                }));
            }
        };
        if status.state == ConnectionState::Disabled {
            return None;
        }
        if matches!(
            status.state,
            ConnectionState::Disconnected | ConnectionState::Failed
        ) {
            // A never-connected slot has no retry deadline. Previously
            // attempted services retry only after bounded backoff.
            let _ = self.reconnect_if_due(&id).await;
            status = match self.status(&id).await {
                Ok(status) => status,
                Err(RuntimeError::NotFound) => return None,
                Err(error) => {
                    return Some(Err(StepServiceFailure {
                        server_id: id,
                        error,
                    }));
                }
            };
            if status.state == ConnectionState::Disabled {
                return None;
            }
        }
        if !matches!(
            status.state,
            ConnectionState::Ready | ConnectionState::DiscoveryFailed
        ) {
            return Some(Err(StepServiceFailure {
                server_id: id,
                error: status_error(status.state),
            }));
        }
        for _ in 0..MAX_STEP_REFRESH_ATTEMPTS {
            let snapshot = match if self.tool_recheck_interval.is_zero() {
                self.refresh(&id).await
            } else {
                self.refresh_if_needed(&id).await
            } {
                Ok(snapshot) => snapshot,
                Err(error) => {
                    return Some(Err(StepServiceFailure {
                        server_id: id,
                        error,
                    }));
                }
            };
            if snapshot.stale {
                continue;
            }
            let latest = match self.status(&id).await {
                Ok(status) => status,
                Err(RuntimeError::NotFound) => return None,
                Err(error) => {
                    return Some(Err(StepServiceFailure {
                        server_id: id,
                        error,
                    }));
                }
            };
            if latest.state != ConnectionState::Ready {
                return Some(Err(StepServiceFailure {
                    server_id: id,
                    error: status_error(latest.state),
                }));
            }
            if !latest.tools_stale
                && latest.tool_revision == snapshot.revision
                && latest.approval_identity == snapshot.approval_identity
            {
                return Some(Ok(StepServiceTools {
                    server_id: id,
                    revision: snapshot.revision,
                    approval_identity: snapshot.approval_identity,
                    instructions: snapshot.instructions,
                    tools: snapshot.tools,
                }));
            }
        }
        Some(Err(StepServiceFailure {
            server_id: id,
            error: RuntimeError::DiscoveryFailed,
        }))
    }

    /// Model-step recovery only. A failed tool call is never replayed because
    /// the remote service may already have performed its side effect.
    async fn reconnect_if_due(&self, id: &str) -> Result<(), RuntimeError> {
        let slot = self.slot(id).await?;
        let _gate = slot.refresh_gate.lock().await;
        let due = {
            let mut inner = slot.inner.lock().await;
            sync_closed(&mut inner);
            inner.enabled
                && inner.reconnect_eligible
                && matches!(
                    inner.state,
                    ConnectionState::Disconnected | ConnectionState::Failed
                )
                && inner
                    .next_reconnect_at
                    .is_some_and(|deadline| Instant::now() >= deadline)
        };
        if due {
            self.connect(id).await
        } else {
            Ok(())
        }
    }

    /// A single MCP tool call. A server-side elicitation is forwarded only if
    /// the host installed an elicitation hook. Input-required responses remain
    /// explicit for the host to handle; no implicit replay of side-effecting tools.
    pub async fn call_tool(
        &self,
        id: &str,
        tool_name: &str,
        arguments: serde_json::Map<String, serde_json::Value>,
    ) -> Result<CallToolResponse, RuntimeError> {
        let cancel = CancellationToken::new();
        self.call_tool_with_cancel(id, tool_name, arguments, &cancel)
            .await
    }

    /// Cancel only this tool invocation, including a pending host approval.
    /// Dropping rmcp's `call_tool_once` future sends a best-effort MCP
    /// `notifications/cancelled`; the service remains connected for later calls.
    pub async fn call_tool_with_cancel(
        &self,
        id: &str,
        tool_name: &str,
        arguments: serde_json::Map<String, serde_json::Value>,
        external_cancel: &CancellationToken,
    ) -> Result<CallToolResponse, RuntimeError> {
        self.call_tool_round(id, tool_name, arguments, None, None, external_cancel)
            .await
    }

    /// Carry the calling session's ID only to the built-in folder service or a
    /// service the host designated with `set_session_context_services`. Other
    /// MCP services never see this field.
    /// The bridge must still present a one-use, router-approved ticket.
    /// `continuation` resumes an input-required round without repeating it.
    pub async fn call_tool_with_cancel_in_session_context(
        &self,
        id: &str,
        tool_name: &str,
        arguments: serde_json::Map<String, serde_json::Value>,
        continuation: Option<(Option<String>, rmcp::model::InputResponses)>,
        session_id: &str,
        external_cancel: &CancellationToken,
    ) -> Result<CallToolResponse, RuntimeError> {
        validate_session_context_id(session_id)?;
        if continuation
            .as_ref()
            .is_some_and(|(request_state, responses)| {
                request_state.as_deref() == Some("") || responses.is_empty()
            })
        {
            return Err(RuntimeError::InvalidConfig);
        }
        self.call_tool_round(
            id,
            tool_name,
            arguments,
            continuation,
            Some(session_id),
            external_cancel,
        )
        .await
    }

    /// Continue a previously returned `InputRequired` round. The caller must
    /// persist the server's opaque state (when it sent one) and the user's
    /// responses before invoking this. A stateless server receives the
    /// original arguments again together with the responses; it asked before
    /// acting, so the responses decide what happens. Never resend without them.
    pub async fn continue_tool_with_cancel(
        &self,
        id: &str,
        tool_name: &str,
        arguments: serde_json::Map<String, serde_json::Value>,
        request_state: Option<String>,
        input_responses: rmcp::model::InputResponses,
        external_cancel: &CancellationToken,
    ) -> Result<CallToolResponse, RuntimeError> {
        if request_state.as_deref() == Some("") || input_responses.is_empty() {
            return Err(RuntimeError::InvalidConfig);
        }
        self.call_tool_round(
            id,
            tool_name,
            arguments,
            Some((request_state, input_responses)),
            None,
            external_cancel,
        )
        .await
    }

    async fn call_tool_round(
        &self,
        id: &str,
        tool_name: &str,
        arguments: serde_json::Map<String, serde_json::Value>,
        continuation: Option<(Option<String>, rmcp::model::InputResponses)>,
        session_context_id: Option<&str>,
        external_cancel: &CancellationToken,
    ) -> Result<CallToolResponse, RuntimeError> {
        if external_cancel.is_cancelled() {
            return Err(RuntimeError::Cancelled);
        }
        let snapshot = tokio::select! {
            biased;
            _ = external_cancel.cancelled() => return Err(RuntimeError::Cancelled),
            result = self.tools(id) => result?,
        };
        if snapshot.stale {
            tokio::select! {
                biased;
                _ = external_cancel.cancelled() => return Err(RuntimeError::Cancelled),
                result = self.refresh_if_needed(id) => { result?; },
            }
        }
        let slot = tokio::select! {
            biased;
            _ = external_cancel.cancelled() => return Err(RuntimeError::Cancelled),
            result = self.slot(id) => result?,
        };
        let (peer, service_cancel, epoch, approval_identity) = {
            let mut inner = slot.inner.lock().await;
            sync_closed(&mut inner);
            if inner.state != ConnectionState::Ready {
                return Err(RuntimeError::NotReady);
            }
            if !inner.tools.iter().any(|tool| tool.name == tool_name) {
                return Err(RuntimeError::ToolNotFound);
            }
            (
                inner
                    .connection
                    .as_ref()
                    .ok_or(RuntimeError::NotReady)?
                    .peer()
                    .clone(),
                inner.cancel.clone(),
                inner.epoch,
                slot.approval_identity(&inner),
            )
        };
        let approved = tokio::select! {
            biased;
            _ = external_cancel.cancelled() => return Err(RuntimeError::Cancelled),
            _ = service_cancel.cancelled() => return Err(RuntimeError::NotReady),
            approved = self.authorizer.authorize(ToolCallRequest {
                server_id: id,
                tool_name,
                approval_identity: &approval_identity,
                arguments: &arguments,
            }) => approved,
        };
        if !approved {
            return Err(RuntimeError::ApprovalDenied);
        }
        {
            let inner = slot.inner.lock().await;
            if inner.epoch != epoch
                || slot.approval_identity(&inner) != approval_identity
                || !inner.enabled
                || inner.state != ConnectionState::Ready
                || tool_list_stale(&inner, self.tool_recheck_interval)
            {
                return Err(RuntimeError::NotReady);
            }
            if !inner.tools.iter().any(|tool| tool.name == tool_name) {
                return Err(RuntimeError::ToolNotFound);
            }
        }
        let mut request =
            CallToolRequestParams::new(tool_name.to_owned()).with_arguments(arguments);
        let session_context = (slot.host_builtin && slot.spec.id == "linden_folder")
            || self
                .session_context
                .read()
                .is_ok_and(|ids| ids.contains(&slot.spec.id));
        if session_context {
            let session_id = session_context_id.ok_or(RuntimeError::InvalidConfig)?;
            let mut meta = rmcp::model::RequestMetaObject::new();
            meta.insert(
                "ai.linden/sessionID".into(),
                serde_json::Value::String(session_id.to_owned()),
            );
            request.meta = Some(meta);
        }
        if let Some((state, responses)) = continuation {
            if let Some(state) = state {
                request = request.with_request_state(state);
            }
            if !responses.is_empty() {
                request = request.with_input_responses(responses);
            }
        }
        let result = tokio::select! {
            biased;
            _ = external_cancel.cancelled() => return Err(RuntimeError::Cancelled),
            _ = service_cancel.cancelled() => return Err(RuntimeError::NotReady),
            outcome = tokio::time::timeout(slot.spec.call_timeout, peer.call_tool_once(request)) => outcome,
        };
        match result {
            Ok(Ok(outcome)) => Ok(outcome),
            Ok(Err(error)) => {
                if is_transport_failure(&error) {
                    mark_transport_disconnected(&slot, epoch).await;
                    Err(RuntimeError::ConnectionFailed)
                } else {
                    Err(RuntimeError::CallFailed)
                }
            }
            Err(_) => Err(RuntimeError::Timeout),
        }
    }

    async fn slot(&self, id: &str) -> Result<Arc<ServerSlot>, RuntimeError> {
        self.slots
            .read()
            .await
            .get(id)
            .cloned()
            .ok_or(RuntimeError::NotFound)
    }
}

/// A definite transport error invalidates the connection and its directory.
/// Keep the old connection only so the next reconnect can close it before
/// starting another transport; no call or catalogue may use it meanwhile.
async fn mark_transport_disconnected(slot: &ServerSlot, epoch: u64) {
    let mut inner = slot.inner.lock().await;
    if inner.epoch != epoch
        || !inner.enabled
        || !matches!(
            inner.state,
            ConnectionState::Ready | ConnectionState::DiscoveryFailed
        )
    {
        return;
    }
    if !inner.tools.is_empty() {
        inner.tools.clear();
        inner.revision = inner.revision.saturating_add(1);
    }
    inner.state = ConnectionState::Failed;
    inner.instructions = None;
    inner.last_tool_check = None;
    inner.cancel.cancel();
    schedule_reconnect(&mut inner);
}

/// Invalidate a failed discovery without closing the transport. A later
/// model step may retry through the same connection; neither status nor a tool
/// call may use the previously successful tool directory in the meantime.
async fn mark_discovery_failed(slot: &ServerSlot, epoch: u64) {
    let mut inner = slot.inner.lock().await;
    if inner.epoch != epoch
        || !inner.enabled
        || !matches!(
            inner.state,
            ConnectionState::Ready | ConnectionState::DiscoveryFailed
        )
    {
        return;
    }
    if !inner.tools.is_empty() {
        inner.tools.clear();
        inner.revision = inner.revision.saturating_add(1);
    }
    inner.state = ConnectionState::DiscoveryFailed;
    inner.last_tool_check = None;
}

async fn stop(slot: &ServerSlot, disabled: bool) {
    let connection = {
        let mut inner = slot.inner.lock().await;
        inner.cancel.cancel();
        let retired_epoch = inner.epoch;
        inner.epoch = inner.epoch.wrapping_add(1);
        if let Some(shutdown) = inner.transport_shutdown.take() {
            if shutdown.spawned.load(Ordering::Acquire) && !shutdown.done.is_cancelled() {
                // A committed connection can outlive close_with_timeout.
                // Keep its actual transport completion in this exact slot's
                // barrier queue before exposing a new epoch.
                slot.pending_attempts
                    .lock()
                    .expect("attempt lock poisoned")
                    .push((retired_epoch, shutdown.done.clone()));
            }
        }
        inner.enabled = !disabled;
        inner.auth_challenge = None;
        inner.last_tool_check = None;
        inner.reconnect_eligible = false;
        inner.reconnect_failures = 0;
        inner.next_reconnect_at = None;
        inner.state = if disabled {
            ConnectionState::Disabled
        } else {
            ConnectionState::Disconnected
        };
        inner.tools.clear();
        inner.instructions = None;
        inner.revision = inner.revision.saturating_add(1);
        inner.connection.take()
    };
    if let Some(mut connection) = connection {
        let _ = connection.close_with_timeout(SHUTDOWN_TIMEOUT).await;
    }
}

fn sync_closed(inner: &mut SlotInner) {
    if inner.state == ConnectionState::Connecting && inner.cancel.is_cancelled() {
        inner.state = ConnectionState::Disconnected;
        inner.auth_challenge = None;
        inner.last_tool_check = None;
        schedule_reconnect(inner);
    }
    if matches!(
        inner.state,
        ConnectionState::Ready | ConnectionState::DiscoveryFailed
    ) && inner
        .connection
        .as_ref()
        .is_none_or(|client| client.is_closed())
    {
        inner.state = ConnectionState::Failed;
        inner.tools.clear();
        inner.instructions = None;
        inner.last_tool_check = None;
        inner.revision = inner.revision.saturating_add(1);
        inner.cancel.cancel();
        schedule_reconnect(inner);
    }
}

fn is_transport_failure(error: &ServiceError) -> bool {
    matches!(
        error,
        ServiceError::TransportSend(_) | ServiceError::TransportClosed
    )
}

fn retryable_connection_error(error: RuntimeError) -> bool {
    matches!(
        error,
        RuntimeError::ConnectionFailed | RuntimeError::DiscoveryFailed | RuntimeError::Timeout
    )
}

fn schedule_reconnect(inner: &mut SlotInner) {
    if !inner.enabled || !inner.reconnect_eligible {
        return;
    }
    inner.reconnect_failures = inner.reconnect_failures.saturating_add(1);
    let exponent = inner.reconnect_failures.saturating_sub(1).min(7);
    let backoff = INITIAL_RECONNECT_BACKOFF
        .saturating_mul(1u32 << exponent)
        .min(MAX_RECONNECT_BACKOFF);
    inner.next_reconnect_at = Some(Instant::now() + backoff);
}

fn tool_list_stale(inner: &SlotInner, interval: Duration) -> bool {
    *inner.notifications.borrow() != inner.seen_notification
        || inner
            .last_tool_check
            .is_none_or(|last_check| !interval.is_zero() && last_check.elapsed() >= interval)
}

fn state_for_error(error: RuntimeError) -> ConnectionState {
    match error {
        RuntimeError::AuthorizationRequired => ConnectionState::AuthorizationRequired,
        _ => ConnectionState::Failed,
    }
}

fn status_error(state: ConnectionState) -> RuntimeError {
    match state {
        ConnectionState::AuthorizationRequired => RuntimeError::AuthorizationRequired,
        ConnectionState::DiscoveryFailed => RuntimeError::DiscoveryFailed,
        ConnectionState::Failed => RuntimeError::ConnectionFailed,
        ConnectionState::Disabled => RuntimeError::Disabled,
        _ => RuntimeError::NotReady,
    }
}

fn validate_session_context_id(session_id: &str) -> Result<(), RuntimeError> {
    if session_id.is_empty()
        || session_id.len() > 256
        || !session_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
    {
        return Err(RuntimeError::InvalidConfig);
    }
    Ok(())
}

fn host_builtin_loopback(transport: &TransportSpec) -> bool {
    let TransportSpec::StreamableHttp { url, .. } = transport else {
        return false;
    };
    let Ok(parsed) = Url::parse(url) else {
        return false;
    };
    parsed.scheme() == "http"
        && parsed.username().is_empty()
        && parsed.password().is_none()
        && match parsed.host() {
            Some(Host::Ipv4(ip)) => ip.is_loopback(),
            Some(Host::Ipv6(ip)) => ip.is_loopback(),
            _ => false,
        }
}

fn validate_spec(spec: &ServerSpec, host_builtin: bool) -> Result<(), RuntimeError> {
    let id = &spec.id;
    if id.is_empty()
        || id.len() > 64
        || !id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
        || (id.starts_with("linden_") && !(host_builtin && id == "linden_folder"))
        || matches!(id.as_str(), "__proto__" | "constructor" | "prototype")
        || spec.connect_timeout.is_zero()
        || spec
            .catalog_timeout
            .is_some_and(|timeout| timeout.is_zero())
        || spec.call_timeout.is_zero()
    {
        return Err(RuntimeError::InvalidConfig);
    }
    if spec.protocol_mode == McpProtocolMode::Require2026July28
        && !matches!(
            spec.transport,
            TransportSpec::StreamableHttp { .. }
                | TransportSpec::StreamableHttpOAuth { .. }
                | TransportSpec::StreamableHttpOAuthPending { .. }
        )
    {
        return Err(RuntimeError::InvalidConfig);
    }
    match &spec.transport {
        #[cfg(feature = "desktop-stdio")]
        TransportSpec::Stdio {
            program,
            args,
            cwd,
            environment,
        } => {
            if program.is_empty()
                || program.len() > 8192
                || args.len() > 99
                || args.iter().any(|arg| arg.len() > 8192)
                || cwd
                    .as_ref()
                    .is_some_and(|path| path.as_os_str().len() > 4096)
                || environment.iter().any(|(key, value)| {
                    key.is_empty()
                        || key.len() > 128
                        || key.contains('=')
                        || key.contains('\0')
                        || value.len() > 8192
                        || value.contains('\0')
                })
            {
                return Err(RuntimeError::InvalidConfig);
            }
        }
        TransportSpec::StreamableHttp { url, headers }
        | TransportSpec::StreamableHttpOAuth { url, headers, .. }
        | TransportSpec::StreamableHttpOAuthPending { url, headers }
        | TransportSpec::LegacySse { url, headers } => {
            if let TransportSpec::StreamableHttpOAuth { authorization, .. } = &spec.transport {
                if !authorization.matches_transport_url(url) {
                    return Err(RuntimeError::InvalidConfig);
                }
            }
            let parsed = Url::parse(url).map_err(|_| RuntimeError::InvalidConfig)?;
            if url.len() > 4096
                || !matches!(parsed.scheme(), "http" | "https")
                || !parsed.username().is_empty()
                || parsed.password().is_some()
                || parsed.fragment().is_some()
                || headers
                    .iter()
                    .any(|(key, value)| key.is_empty() || key.len() > 128 || value.len() > 8192)
            {
                return Err(RuntimeError::InvalidConfig);
            }
            let mut normalized = BTreeSet::new();
            for (key, value) in headers {
                let name = HeaderName::from_bytes(key.as_bytes())
                    .map_err(|_| RuntimeError::InvalidConfig)?;
                HeaderValue::from_str(value).map_err(|_| RuntimeError::InvalidConfig)?;
                if matches!(name.as_str(), "accept" | "mcp-session-id" | "last-event-id")
                    || (matches!(
                        &spec.transport,
                        TransportSpec::StreamableHttpOAuth { .. }
                            | TransportSpec::StreamableHttpOAuthPending { .. }
                    ) && name == http::header::AUTHORIZATION)
                    || !normalized.insert(name.as_str().to_owned())
                {
                    return Err(RuntimeError::InvalidConfig);
                }
            }
        }
    }
    Ok(())
}

fn modern_http_lifecycle(protocol_mode: McpProtocolMode) -> ClientLifecycleMode {
    match protocol_mode {
        McpProtocolMode::Auto => ClientLifecycleMode::Auto {
            preferred_versions: vec![ProtocolVersion::V_2026_07_28, ProtocolVersion::V_2025_11_25],
            legacy_version: Some(ProtocolVersion::V_2025_11_25),
        },
        McpProtocolMode::Require2026July28 => ClientLifecycleMode::Discover {
            preferred_versions: vec![ProtocolVersion::V_2026_07_28],
        },
    }
}

async fn connect_transport(
    transport: &TransportSpec,
    protocol_mode: McpProtocolMode,
    handler: RuntimeClientHandler,
    host_builtin: bool,
    shutdown: Arc<TransportShutdown>,
) -> Result<ClientConnection, ConnectFailure> {
    #[cfg(not(feature = "desktop-stdio"))]
    let _ = shutdown;
    match transport {
        #[cfg(feature = "desktop-stdio")]
        TransportSpec::Stdio {
            program,
            args,
            cwd,
            environment,
        } => {
            let mut command = tokio::process::Command::new(program);
            command.args(args);
            if let Some(cwd) = cwd {
                command.current_dir(cwd);
            }
            for (key, value) in environment {
                command.env(key, value);
            }
            // A caller may abort connect while stdio initialize or tools/list
            // is pending. Do not leave the spawned MCP server running after
            // its transport future is dropped.
            command.kill_on_drop(true);
            let transport = TokioChildProcess::new(command)
                .map_err(|_| ConnectFailure::from(RuntimeError::ConnectionFailed))?;
            let transport = TrackedStdio {
                transport: Some(transport),
                shutdown: shutdown.clone(),
            };
            shutdown.spawned.store(true, Ordering::Release);
            handler.serve(transport).await.map_err(map_connection_error)
        }
        TransportSpec::StreamableHttp { url, headers } => {
            let config = http_config(url, headers)?;
            // A trusted built-in may carry a conversation ID in tool-call metadata.
            // Keep the connection on literal loopback: no environment proxy and no
            // HTTP redirect can move that metadata to another origin.
            let transport = if host_builtin {
                let client = reqwest::Client::builder()
                    .no_proxy()
                    .redirect(reqwest::redirect::Policy::none())
                    .build()
                    .map_err(|_| ConnectFailure::from(RuntimeError::InvalidConfig))?;
                StreamableHttpClientTransport::with_client(client, config)
            } else {
                StreamableHttpClientTransport::from_config(config)
            };
            handler
                .serve_with_lifecycle(transport, modern_http_lifecycle(protocol_mode))
                .await
                .map_err(map_connection_error)
        }
        TransportSpec::StreamableHttpOAuthPending { .. } => {
            // The disabled slot may be re-enabled by the generic runtime API.
            // Do not send unauthenticated HTTP; an explicit host OAuth flow must
            // replace the slot with StreamableHttpOAuth first.
            Err(ConnectFailure::from(RuntimeError::AuthorizationRequired))
        }
        TransportSpec::StreamableHttpOAuth {
            url,
            headers,
            authorization,
        } => {
            let config = http_config(url, headers)?;
            let transport = StreamableHttpClientTransport::with_client(
                authorization.transport_client(),
                config,
            );
            handler
                .serve_with_lifecycle(transport, modern_http_lifecycle(protocol_mode))
                .await
                .map_err(map_connection_error)
        }
        TransportSpec::LegacySse { url, headers } => {
            let transport = legacy_sse::LegacySseTransport::open(url, headers).await?;
            let disconnected = transport.disconnected();
            let client = handler
                .serve(transport)
                .await
                .map_err(map_connection_error)?;
            // rmcp 3.10.0 leaves RunningService::is_closed() false after a
            // natural input EOF until its background task is joined. Reflect
            // SSE EOF immediately without closing any other MCP connection.
            let service_cancel = client.cancellation_token();
            tokio::spawn(async move {
                disconnected.cancelled().await;
                service_cancel.cancel();
            });
            Ok(client)
        }
    }
}

fn http_config(
    url: &str,
    headers: &BTreeMap<String, String>,
) -> Result<StreamableHttpClientTransportConfig, RuntimeError> {
    let mut parsed_headers = HashMap::new();
    for (key, value) in headers {
        let key =
            HeaderName::from_bytes(key.as_bytes()).map_err(|_| RuntimeError::InvalidConfig)?;
        let value = HeaderValue::from_str(value).map_err(|_| RuntimeError::InvalidConfig)?;
        parsed_headers.insert(key, value);
    }
    Ok(StreamableHttpClientTransportConfig::with_uri(url)
        .custom_headers(parsed_headers)
        // An expired session must fail the original request. Reinitializing here
        // would replay tools/call, whose side effects cannot be assumed safe.
        .reinit_on_expired_session(false))
}

fn map_connection_error(error: rmcp::service::ClientInitializeError) -> ConnectFailure {
    if error.is_authorization_required() {
        let challenge = error
            .auth_challenge()
            .filter(|value| value.len() <= 8_192)
            .map(str::to_owned);
        ConnectFailure {
            error: RuntimeError::AuthorizationRequired,
            challenge,
        }
    } else {
        ConnectFailure::from(RuntimeError::ConnectionFailed)
    }
}

async fn fetch_tools(peer: &Peer<RoleClient>) -> Result<Vec<ToolInfo>, RuntimeError> {
    let mut tools = Vec::new();
    let mut cursor = None;
    let mut cursors = BTreeSet::new();
    let mut names = BTreeSet::new();
    for _ in 0..MAX_PAGES {
        let request = ClientRequest::ListToolsRequest(ListToolsRequest::with_param(
            PaginatedRequestParams::default().with_cursor(cursor),
        ));
        let response = peer.send_request(request).await.map_err(|error| {
            if is_transport_failure(&error) {
                RuntimeError::ConnectionFailed
            } else {
                RuntimeError::DiscoveryFailed
            }
        })?;
        let ServerResult::ListToolsResult(page) = response else {
            return Err(RuntimeError::DiscoveryFailed);
        };
        if tools.len() + page.tools.len() > MAX_TOOLS {
            return Err(RuntimeError::DiscoveryFailed);
        }
        for tool in page.tools {
            let name = tool.name.into_owned();
            if name.is_empty() || !names.insert(name.clone()) {
                return Err(RuntimeError::DiscoveryFailed);
            }
            tools.push(ToolInfo {
                name,
                title: tool.title,
                description: tool.description.map(|text| text.into_owned()),
                input_schema: serde_json::Value::Object((*tool.input_schema).clone()),
            });
        }
        match page.next_cursor {
            None => return Ok(tools),
            Some(next) if cursors.insert(next.clone()) => cursor = Some(next),
            Some(_) => return Err(RuntimeError::DiscoveryFailed),
        }
    }
    Err(RuntimeError::DiscoveryFailed)
}

#[cfg(test)]
mod capability_tests {
    use super::*;

    #[tokio::test]
    async fn delayed_registration_cleanup_never_removes_same_name_successor() {
        fn disabled_spec() -> ServerSpec {
            let mut spec = ServerSpec::new(
                "demo",
                TransportSpec::StreamableHttp {
                    url: "http://127.0.0.1:1/mcp".into(),
                    headers: BTreeMap::new(),
                },
            );
            spec.enabled = false;
            spec
        }

        let runtime = McpRuntime::new();
        let old = runtime.register_tracked(disabled_spec()).await.unwrap();
        let old_slot = Arc::clone(&old.slot);
        // Simulate a cancelled cleanup between map removal and `stop`.
        runtime.slots.write().await.remove("demo");
        let successor = runtime.register_tracked(disabled_spec()).await.unwrap();
        assert!(!runtime.unregister_if_current(old).await);
        assert_eq!(
            old_slot.inner.lock().await.state,
            ConnectionState::Disconnected
        );
        assert_eq!(
            runtime.status("demo").await.unwrap().state,
            ConnectionState::Disabled
        );
        assert!(runtime.unregister_if_current(successor).await);
        assert!(runtime.statuses().await.is_empty());
    }

    #[tokio::test]
    async fn unconfirmed_previous_cleanup_times_out_without_starting_a_transport() {
        let runtime = McpRuntime::new();
        let spec = ServerSpec::new(
            "pending-cleanup",
            TransportSpec::StreamableHttp {
                url: "http://127.0.0.1:1/mcp".into(),
                headers: BTreeMap::new(),
            },
        );
        runtime.register(spec).await.unwrap();
        let slot = runtime.slot("pending-cleanup").await.unwrap();
        slot.pending_attempts
            .lock()
            .unwrap()
            .push((0, CancellationToken::new()));
        let started = Instant::now();
        assert_eq!(
            runtime.connect("pending-cleanup").await.err(),
            Some(RuntimeError::Timeout)
        );
        assert!(started.elapsed() < SHUTDOWN_TIMEOUT + Duration::from_secs(2));
        let inner = slot.inner.lock().await;
        assert_eq!(inner.state, ConnectionState::Failed);
        assert!(inner.connection.is_none());
        assert!(!inner.reconnect_eligible);
    }

    #[test]
    fn initialize_advertises_form_input_required_without_url_hook() {
        let (changed, _) = watch::channel(0_u64);
        let handler = RuntimeClientHandler {
            changed,
            server_id: "fixture".into(),
            cancel: CancellationToken::new(),
            elicitation: Arc::new(StdRwLock::new(None)),
        };
        let info = serde_json::to_value(handler.get_info()).unwrap();
        assert_eq!(
            info["capabilities"]["elicitation"]["form"],
            serde_json::json!({})
        );
        assert!(info["capabilities"]["elicitation"].get("url").is_none());
        struct FormOnly;
        impl ElicitationHandler for FormOnly {
            fn respond<'a>(
                &'a self,
                _server_id: &'a str,
                _request: ElicitRequestParams,
            ) -> PolicyFuture<'a, ElicitResult> {
                Box::pin(async { ElicitResult::new(ElicitationAction::Decline) })
            }
        }
        handler
            .elicitation
            .write()
            .unwrap()
            .replace(Arc::new(FormOnly));
        let info = serde_json::to_value(handler.get_info()).unwrap();
        assert_eq!(
            info["capabilities"]["elicitation"]["form"],
            serde_json::json!({})
        );
        assert!(info["capabilities"]["elicitation"].get("url").is_none());
    }
}
