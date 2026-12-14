//! Connects a router-approved tool call to the actual MCP runtime. Approval is
//! scoped to one Tokio task and one exact invocation; direct runtime calls stay
//! denied. The synchronous `McpBackend` must run on a blocking worker.

use std::collections::{HashMap, HashSet};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Condvar, Mutex, RwLock,
};
use std::time::{Duration, Instant};

use linden_mcp_runtime::{
    ElicitationHandler, McpRuntime, PolicyFuture, RuntimeError, StepToolCatalog, ToolAuthorizer,
    ToolCallRequest,
};
use linden_tool_api::Cancellation;
use linden_tool_router::{
    BackendFailure, InvocationTicket, McpBackend, McpBackendOutcome, McpContinuation,
};
use rmcp::model::{CallToolResponse, ElicitRequestParams, InputRequest};
use serde_json::{Map, Value};
use tokio::runtime::Handle;
use tokio_util::sync::CancellationToken;

struct ActiveApproval {
    ticket: InvocationTicket,
    used: AtomicBool,
    allowed_services: Vec<ServiceRestriction>,
}

/// One call the host makes itself to a host-only service (never a model's).
struct HostCall {
    server_id: String,
    tool_name: String,
    used: AtomicBool,
}

tokio::task_local! {
    static ACTIVE_APPROVAL: ActiveApproval;
    static HOST_CALL: HostCall;
}

#[derive(Clone)]
struct ServiceRestriction {
    dynamic: ServiceAllowlist,
    fixed: Arc<HashSet<String>>,
}

impl ServiceRestriction {
    fn allows(&self, service_id: &str) -> bool {
        self.fixed.contains(service_id) || self.dynamic.allows(service_id)
    }

    fn completion_allows(
        &self,
        service_id: &str,
        grant_cancel: &CancellationToken,
        cancel: &dyn Cancellation,
    ) -> bool {
        self.fixed.contains(service_id)
            || self
                .dynamic
                .completion_allows(service_id, grant_cancel, cancel)
    }

    fn begin_call(
        &self,
        service_id: &str,
        cancel: &CancellationToken,
    ) -> Option<Option<CallPermit>> {
        if self.fixed.contains(service_id) {
            Some(None)
        } else {
            self.dynamic
                .begin_call(service_id, cancel.clone())
                .map(Some)
        }
    }

    fn snapshot(&self) -> HashSet<String> {
        let mut ids = self.dynamic.snapshot();
        ids.extend(self.fixed.iter().cloned());
        ids
    }
}

struct TicketAuthorizer;

impl ToolAuthorizer for TicketAuthorizer {
    fn authorize<'a>(&'a self, request: ToolCallRequest<'a>) -> PolicyFuture<'a, bool> {
        let approved = ACTIVE_APPROVAL
            .try_with(|scope| {
                scope
                    .ticket
                    .matches(request.server_id, request.tool_name, request.arguments)
                    && scope
                        .ticket
                        .matches_approval_identity(request.approval_identity)
                    && scope
                        .allowed_services
                        .iter()
                        .all(|allowlist| allowlist.allows(request.server_id))
                    && scope
                        .used
                        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
            })
            .unwrap_or(false)
            || HOST_CALL
                .try_with(|call| {
                    call.server_id == request.server_id
                        && call.tool_name == request.tool_name
                        && call
                            .used
                            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                            .is_ok()
                })
                .unwrap_or(false);
        Box::pin(async move { approved })
    }
}

/// A host owns this bridge and can use `runtime()` to register/connect MCP
/// services. It must not create a separate runtime with a global allow policy.
/// Session-scoped users must pass a restricted bridge to both the model-step
/// catalog and the router backend.
#[derive(Clone)]
pub struct McpToolBridge {
    runtime: Arc<McpRuntime>,
    handle: Handle,
    allowed_services: Vec<ServiceRestriction>,
    session_context_id: Option<Arc<str>>,
}

/// Exact service IDs a session may use. Clone this handle and replace the set
/// when that session's grants change. Revocation applies even after a tool was
/// listed or an approval was shown.
type CompletionGate =
    Arc<dyn Fn(&str, &CancellationToken, &dyn Cancellation) -> bool + Send + Sync>;

#[derive(Clone)]
pub struct ServiceAllowlist {
    state: Arc<RwLock<AllowlistState>>,
    active: Arc<ActiveCalls>,
    generation: u128,
    live_additions: Option<Arc<dyn Fn() -> HashSet<String> + Send + Sync>>,
    live_gate: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    completion_gate: Option<CompletionGate>,
}

#[derive(Default)]
struct ActiveCalls {
    inner: Mutex<ActiveCallState>,
    changed: Condvar,
}

#[derive(Default)]
struct ActiveCallState {
    next_id: u64,
    next_generation: u128,
    calls: HashMap<u64, ActiveCall>,
}

struct ActiveCall {
    service_id: String,
    generation: u128,
    cancel: CancellationToken,
}

struct CallPermit {
    active: Arc<ActiveCalls>,
    id: u64,
}

impl Drop for CallPermit {
    fn drop(&mut self) {
        let mut state = self
            .active
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.calls.remove(&self.id);
        self.active.inner.clear_poison();
        self.active.changed.notify_all();
    }
}

#[derive(Default)]
struct AllowlistState {
    ids: HashSet<String>,
    revoked: HashSet<String>,
    // A direct host `replace` overrides the entire combined grant. Registry
    // maintenance only changes its own dynamic IDs and cannot undo that host
    // revocation.
    overridden: bool,
}

impl Default for ServiceAllowlist {
    fn default() -> Self {
        Self::new(std::iter::empty())
    }
}

impl ServiceAllowlist {
    pub fn new(service_ids: impl IntoIterator<Item = String>) -> Self {
        Self {
            state: Arc::new(RwLock::new(AllowlistState {
                ids: service_ids.into_iter().collect(),
                ..AllowlistState::default()
            })),
            active: Arc::new(ActiveCalls::default()),
            generation: 0,
            live_additions: None,
            live_gate: None,
            completion_gate: None,
        }
    }

    /// Require a live host check at tool discovery and actual invocation.
    /// A false or failed check denies every service on this handle, including
    /// already listed tools and parked approvals.
    pub fn with_live_gate(mut self, gate: impl Fn() -> bool + Send + Sync + 'static) -> Self {
        self.live_gate = Some(Arc::new(gate));
        self
    }

    /// Add a second live condition without replacing an existing revision or
    /// scope gate. Clones keep the shared revocable IDs, and both conditions
    /// are rechecked for discovery and immediately before invocation.
    pub fn with_additional_live_gate(
        mut self,
        gate: impl Fn() -> bool + Send + Sync + 'static,
    ) -> Self {
        let previous = self.live_gate.take();
        self.live_gate = Some(Arc::new(move || {
            previous.as_ref().is_none_or(|previous| previous()) && gate()
        }));
        self
    }

    /// For an already admitted call, recheck the current host authority at
    /// completion. A private host may rotate a whole grant when one service
    /// changes while unrelated calls remain in flight. This check does not
    /// admit new calls; discovery, approval, and admission still use live_gate.
    /// The cancellation token belongs to the admitted call, so a targeted
    /// revocation must always fail closed here.
    pub fn with_completion_gate(
        mut self,
        gate: impl Fn(&str, &CancellationToken, &dyn Cancellation) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.completion_gate = Some(Arc::new(gate));
        self
    }

    /// Compose registry-owned dynamic IDs with a trusted host policy that may
    /// change while an approval is parked. The host policy is read again at
    /// discovery and at the actual invocation, never flattened to an ID list.
    pub fn with_live_additions(
        additions: impl Fn() -> HashSet<String> + Send + Sync + 'static,
    ) -> Self {
        Self {
            live_additions: Some(Arc::new(additions)),
            ..Self::default()
        }
    }

    /// Replace the entire grant. On a composite handle this also suppresses
    /// its inherited host policy, so the caller can explicitly revoke all.
    pub fn replace(&self, service_ids: impl IntoIterator<Item = String>) {
        let mut state = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.ids = service_ids.into_iter().collect();
        state.overridden = true;
        self.state.clear_poison();
    }

    /// Update only the registry-owned IDs, preserving a live host policy.
    /// A direct replacement of the whole handle remains authoritative.
    pub fn replace_dynamic(&self, service_ids: impl IntoIterator<Item = String>) {
        let mut state = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !state.overridden {
            state.ids = service_ids.into_iter().collect();
        }
        self.state.clear_poison();
    }

    /// Permanently revoke this exact issued handle, then return a fresh one
    /// for future turns. Re-adding a service cannot revive an old approval.
    pub fn revoke_and_rotate(&self, service_id: &str) -> Self {
        let mut state = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.ids.remove(service_id);
        state.revoked.insert(service_id.to_owned());
        let replacement = AllowlistState {
            ids: state.ids.clone(),
            overridden: state.overridden,
            ..AllowlistState::default()
        };
        self.state.clear_poison();
        Self {
            state: Arc::new(RwLock::new(replacement)),
            active: Arc::new(ActiveCalls::default()),
            generation: 0,
            live_additions: self.live_additions.clone(),
            live_gate: self.live_gate.clone(),
            completion_gate: self.completion_gate.clone(),
        }
    }

    /// Seal this private-controller grant and issue a successor while retaining
    /// older in-flight calls in the same registry. The increasing generation
    /// lets an older revoker ignore later same-name calls.
    pub fn successor(&self, service_ids: impl IntoIterator<Item = String>) -> Option<Self> {
        self.replace([]);
        let mut active = self.active.inner.lock().ok()?;
        let generation = active.next_generation.checked_add(1)?;
        active.next_generation = generation;
        drop(active);
        let mut next = Self::new(service_ids);
        next.active = self.active.clone();
        next.generation = generation;
        next.completion_gate = self.completion_gate.clone();
        Some(next)
    }

    /// Revoke this issued grant, cancel only the named in-flight service calls,
    /// and wait for their local bridge invocations to return. Unrelated calls
    /// already in flight are not cancelled. Rotated grants share the active
    /// registry, but a prior revoker ignores calls from higher generations.
    /// A timeout leaves the old grant revoked and must not be acknowledged as
    /// a successful host mutation.
    pub fn revoke_all_and_drain(
        &self,
        service_ids: impl IntoIterator<Item = String>,
        timeout: Duration,
    ) -> bool {
        self.replace([]);
        let target = service_ids.into_iter().collect::<HashSet<_>>();
        if target.is_empty() {
            return true;
        }
        let matches = |call: &ActiveCall| {
            call.generation <= self.generation && target.contains(&call.service_id)
        };
        let state = self
            .active
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let cancellations = state
            .calls
            .values()
            .filter(|call| matches(call))
            .map(|call| call.cancel.clone())
            .collect::<Vec<_>>();
        drop(state);
        // Cancellation may wake the tool worker. Do not hold the registry
        // mutex while delivering it; the worker needs that mutex to retire.
        for cancel in cancellations {
            cancel.cancel();
        }
        let deadline = Instant::now() + timeout;
        let mut state = self
            .active
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while state.calls.values().any(&matches) {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            let waited = self.active.changed.wait_timeout(state, remaining);
            match waited {
                Ok((next, _)) => state = next,
                Err(poisoned) => {
                    let (next, _) = poisoned.into_inner();
                    state = next;
                    self.active.inner.clear_poison();
                }
            }
        }
        true
    }

    fn begin_call(&self, service_id: &str, cancel: CancellationToken) -> Option<CallPermit> {
        if self.live_gate.as_ref().is_some_and(|gate| !gate()) {
            return None;
        }
        let live = self
            .live_additions
            .as_ref()
            .is_some_and(|additions| additions().contains(service_id));
        let allowed = self.state.read().ok()?;
        if allowed.revoked.contains(service_id)
            || !(allowed.ids.contains(service_id) || (!allowed.overridden && live))
        {
            return None;
        }
        let mut active = self.active.inner.lock().ok()?;
        let id = active.next_id.checked_add(1)?;
        active.next_id = id;
        active.calls.insert(
            id,
            ActiveCall {
                service_id: service_id.to_owned(),
                generation: self.generation,
                cancel,
            },
        );
        Some(CallPermit {
            active: self.active.clone(),
            id,
        })
    }

    fn completion_allows(
        &self,
        service_id: &str,
        grant_cancel: &CancellationToken,
        cancel: &dyn Cancellation,
    ) -> bool {
        if grant_cancel.is_cancelled() || cancel.is_cancelled() {
            return false;
        }
        self.completion_gate.as_ref().map_or_else(
            || self.allows(service_id),
            |gate| gate(service_id, grant_cancel, cancel),
        )
    }

    fn allows(&self, service_id: &str) -> bool {
        if self.live_gate.as_ref().is_some_and(|gate| !gate()) {
            return false;
        }
        let live = self
            .live_additions
            .as_ref()
            .is_some_and(|additions| additions().contains(service_id));
        self.state.read().is_ok_and(|state| {
            !state.revoked.contains(service_id)
                && (state.ids.contains(service_id) || (!state.overridden && live))
        })
    }

    /// Read current service IDs for a host policy that composes explicit
    /// per-session grants. This is a snapshot; retain the original handle for
    /// live revocation during a pending approval.
    pub fn service_ids(&self) -> HashSet<String> {
        self.snapshot()
    }

    fn snapshot(&self) -> HashSet<String> {
        if self.live_gate.as_ref().is_some_and(|gate| !gate()) {
            return HashSet::new();
        }
        let live = self.live_additions.as_ref().map(|additions| additions());
        self.state
            .read()
            .map(|state| {
                let mut ids = state.ids.clone();
                if !state.overridden {
                    if let Some(live) = live {
                        ids.extend(live);
                    }
                }
                ids.retain(|id| !state.revoked.contains(id));
                ids
            })
            .unwrap_or_default()
    }
}

impl McpToolBridge {
    pub fn new(handle: Handle) -> Self {
        Self::with_elicitation(handle, None)
    }

    pub fn with_elicitation(
        handle: Handle,
        elicitation: Option<Arc<dyn ElicitationHandler>>,
    ) -> Self {
        Self {
            runtime: Arc::new(McpRuntime::with_authorizer(
                Arc::new(TicketAuthorizer),
                elicitation,
            )),
            handle,
            allowed_services: Vec::new(),
            session_context_id: None,
        }
    }

    /// Override the fallback tool recheck interval for a host that needs a
    /// tighter freshness bound. Change notifications still refresh sooner.
    pub fn with_tool_recheck_interval(handle: Handle, interval: Duration) -> Self {
        Self {
            runtime: Arc::new(
                McpRuntime::with_authorizer(Arc::new(TicketAuthorizer), None)
                    .with_tool_recheck_interval(interval),
            ),
            handle,
            allowed_services: Vec::new(),
            session_context_id: None,
        }
    }

    /// The host's own call to a host-only service, outside any model step and
    /// session grant. Blocks the calling (non-async) thread; `cancel` stops it.
    pub fn call_host_service(
        &self,
        server_id: &str,
        tool_name: &str,
        input: Map<String, Value>,
        cancel: &dyn Cancellation,
    ) -> Result<CallToolResponse, RuntimeError> {
        if !self.runtime.is_host_only(server_id) {
            return Err(RuntimeError::ApprovalDenied);
        }
        let scope = HostCall {
            server_id: server_id.to_owned(),
            tool_name: tool_name.to_owned(),
            used: AtomicBool::new(false),
        };
        let external_cancel = CancellationToken::new();
        let runtime = self.runtime.clone();
        self.handle.block_on(HOST_CALL.scope(scope, async {
            tokio::select! {
                biased;
                _ = async {
                    loop {
                        if cancel.is_cancelled() {
                            external_cancel.cancel();
                            return;
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                } => Err(RuntimeError::Cancelled),
                result = runtime.call_tool_with_cancel(server_id, tool_name, input, &external_cancel) => result,
            }
        }))
    }

    pub fn runtime(&self) -> Arc<McpRuntime> {
        self.runtime.clone()
    }

    /// Return a session-scoped bridge. Restrictions are intersected, so a
    /// derived bridge cannot widen access. An empty set denies every service.
    /// The original bridge keeps its existing unrestricted behavior.
    pub fn restrict_to_services(&self, allowed: ServiceAllowlist) -> Self {
        self.restrict_to_services_or_fixed(allowed, std::iter::empty())
    }

    /// Add one restriction that permits the live host allowlist or a fixed
    /// host-builtin service ID. This restriction still intersects every earlier
    /// restriction, so fixed IDs cannot bypass the session's normal grants.
    /// Only a trusted host may supply the fixed IDs.
    pub fn restrict_to_services_or_fixed(
        &self,
        allowed: ServiceAllowlist,
        fixed: impl IntoIterator<Item = String>,
    ) -> Self {
        let mut restricted = self.clone();
        restricted.allowed_services.push(ServiceRestriction {
            dynamic: allowed,
            fixed: Arc::new(fixed.into_iter().collect()),
        });
        restricted
    }

    /// Bind a trusted host session to this bridge clone. The runtime
    /// sends its ID only to the host-owned `linden_folder` service on an
    /// authenticated loopback endpoint, never to ordinary MCP services. The host must
    /// derive this ID from the authenticated session, not an HTTP tool input.
    pub fn with_session_context_id(&self, session_id: &str) -> Result<Self, &'static str> {
        if session_id.is_empty()
            || session_id.len() > 256
            || !session_id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
        {
            return Err("invalid session context ID");
        }
        let mut bound = self.clone();
        bound.session_context_id = Some(Arc::from(session_id));
        Ok(bound)
    }

    fn allows_service(&self, service_id: &str) -> bool {
        self.allowed_services
            .iter()
            .all(|allowlist| allowlist.allows(service_id))
    }

    fn completion_allows(
        &self,
        service_id: &str,
        grant_cancel: &CancellationToken,
        cancel: &dyn Cancellation,
    ) -> bool {
        self.allowed_services
            .iter()
            .all(|allowlist| allowlist.completion_allows(service_id, grant_cancel, cancel))
    }

    fn begin_call_permits(
        &self,
        service_id: &str,
        cancel: &CancellationToken,
    ) -> Option<Vec<CallPermit>> {
        let mut permits = Vec::new();
        for restriction in &self.allowed_services {
            if let Some(permit) = restriction.begin_call(service_id, cancel)? {
                permits.push(permit);
            }
        }
        Some(permits)
    }

    fn allowed_service_ids_for_step(&self) -> Option<HashSet<String>> {
        let mut restrictions = self.allowed_services.iter();
        let mut allowed = restrictions.next()?.snapshot();
        for restriction in restrictions {
            let next = restriction.snapshot();
            allowed.retain(|id| next.contains(id));
        }
        Some(allowed)
    }

    /// Call before each model step. This refreshes dirty or expired services
    /// and returns raw (service ID, tool name) identities with per-service errors.
    /// Register only returned tools for that step; failures never include a
    /// cached tool list. The host still owns model-facing name mapping.
    pub async fn tools_for_model_step(&self) -> StepToolCatalog {
        let mut catalog = match self.allowed_service_ids_for_step() {
            Some(allowed) => self.runtime.tools_for_model_step_filtered(&allowed).await,
            None => self.runtime.tools_for_model_step().await,
        };
        // A grant may be revoked while a permitted service is refreshing.
        // Recheck the live policy before returning anything to the model.
        catalog
            .services
            .retain(|service| self.allows_service(&service.server_id));
        catalog
            .failures
            .retain(|failure| self.allows_service(&failure.server_id));
        catalog
    }
}

impl McpBackend for McpToolBridge {
    fn invoke(
        &mut self,
        server_id: &str,
        tool_name: &str,
        input: &Map<String, Value>,
        ticket: &InvocationTicket,
        cancel: &dyn Cancellation,
    ) -> Result<Value, BackendFailure> {
        match self.invoke_with_continuation(server_id, tool_name, input, None, ticket, cancel)? {
            McpBackendOutcome::Complete(value) => Ok(value),
            McpBackendOutcome::InputRequired { .. } | McpBackendOutcome::Blocked(_) => {
                Err(BackendFailure::Failed)
            }
        }
    }

    fn invoke_with_continuation(
        &mut self,
        server_id: &str,
        tool_name: &str,
        input: &Map<String, Value>,
        continuation: Option<&McpContinuation>,
        ticket: &InvocationTicket,
        cancel: &dyn Cancellation,
    ) -> Result<McpBackendOutcome, BackendFailure> {
        if cancel.is_cancelled() {
            return Err(BackendFailure::Cancelled);
        }
        if !self.allows_service(server_id) || self.runtime.is_host_only(server_id) {
            return Err(BackendFailure::Denied);
        }
        // Register under the exact shared grant before sending the call. A
        // revoker either sees this permit or makes registration fail; it never
        // misses a call created concurrently with the mutation.
        let grant_cancel = CancellationToken::new();
        let _permits = self
            .begin_call_permits(server_id, &grant_cancel)
            .ok_or(BackendFailure::Denied)?;
        // A clone of an approved ticket cannot be replayed, even after a
        // cancelled or failed attempt. The router issues a fresh one per round.
        if !ticket.claim_once(server_id, tool_name, input) {
            return Err(BackendFailure::Denied);
        }
        let scope = ActiveApproval {
            ticket: ticket.clone(),
            used: AtomicBool::new(false),
            allowed_services: self.allowed_services.clone(),
        };
        let external_cancel = CancellationToken::new();
        let runtime = self.runtime.clone();
        let continuation = continuation.cloned();
        let session_context_id = self.session_context_id.clone();
        let result = self.handle.block_on(ACTIVE_APPROVAL.scope(scope, async {
            tokio::select! {
                biased;
                _ = grant_cancel.cancelled() => Err(RuntimeError::Cancelled),
                _ = async {
                    loop {
                        if cancel.is_cancelled() {
                            external_cancel.cancel();
                            return;
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                } => Err(RuntimeError::Cancelled),
                result = async {
                    match (continuation, session_context_id.as_deref()) {
                        (Some(round), Some(session_id)) => runtime.call_tool_with_cancel_in_session_context(
                            server_id,
                            tool_name,
                            input.clone(),
                            Some((round.request_state, round.input_responses)),
                            session_id,
                            &external_cancel,
                        ).await,
                        (Some(round), None) => runtime.continue_tool_with_cancel(
                            server_id,
                            tool_name,
                            input.clone(),
                            round.request_state,
                            round.input_responses,
                            &external_cancel,
                        ).await,
                        (None, Some(session_id)) => runtime.call_tool_with_cancel_in_session_context(
                            server_id,
                            tool_name,
                            input.clone(),
                            None,
                            session_id,
                            &external_cancel,
                        ).await,
                        (None, None) => runtime.call_tool_with_cancel(
                            server_id,
                            tool_name,
                            input.clone(),
                            &external_cancel,
                        ).await,
                    }
                } => result,
            }
        }));
        // The old grant may have been sealed before the revoker could reach
        // this permit's cancellation token. Never accept a remote completion
        // from that interval as a successful tool result.
        if !self.completion_allows(server_id, &grant_cancel, cancel) {
            return Err(BackendFailure::Denied);
        }
        if cancel.is_cancelled() {
            return Err(BackendFailure::Cancelled);
        }
        match result {
            Ok(CallToolResponse::Complete(completed)) => {
                // Preserve content, structuredContent and isError for the model.
                // A server-declared tool error is still a completed MCP call.
                serde_json::to_value(completed)
                    .map(McpBackendOutcome::Complete)
                    .map_err(|_| BackendFailure::Failed)
            }
            Ok(CallToolResponse::InputRequired(required)) => {
                // A stateless server sends no state; an empty one is malformed.
                let state = required.request_state;
                if state.as_deref() == Some("") {
                    return Ok(McpBackendOutcome::Blocked("mcp_input_required_unresumable"));
                }
                let Some(requests) = required.input_requests.filter(|value| !value.is_empty())
                else {
                    return Ok(McpBackendOutcome::Blocked(
                        "mcp_input_required_no_human_input",
                    ));
                };
                if !requests
                    .values()
                    .all(|request| matches!(request, InputRequest::Elicitation(item) if matches!(&item.params, ElicitRequestParams::FormElicitationParams { .. })))
                {
                    return Ok(McpBackendOutcome::Blocked(
                        "mcp_input_required_unsupported_request",
                    ));
                }
                let requests =
                    serde_json::to_value(requests).map_err(|_| BackendFailure::Failed)?;
                Ok(McpBackendOutcome::InputRequired {
                    request_state: state,
                    input_requests: requests,
                })
            }
            Ok(CallToolResponse::Task(_)) => Ok(McpBackendOutcome::Blocked("mcp_task_unsupported")),
            Ok(_) => Err(BackendFailure::Failed),
            Err(RuntimeError::Cancelled) => Err(BackendFailure::Cancelled),
            Err(RuntimeError::ApprovalDenied) => Err(BackendFailure::Denied),
            Err(RuntimeError::ToolNotFound | RuntimeError::InvalidConfig) => {
                Err(BackendFailure::InvalidInput)
            }
            Err(
                RuntimeError::NotReady | RuntimeError::ConnectionFailed | RuntimeError::Timeout,
            ) => Err(BackendFailure::Transient),
            Err(_) => Err(BackendFailure::Failed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::thread;

    #[test]
    fn drain_reclaims_older_generations_without_cancelling_unrelated_or_future_calls() {
        let first = ServiceAllowlist::new(["alpha".to_owned(), "seed".to_owned()]);
        let first_cancel = CancellationToken::new();
        let first_alpha = first.begin_call("alpha", first_cancel.clone()).unwrap();
        // An unrelated mutation rotates the grant while alpha is still
        // active. Its older permit must remain visible to a later remove.
        first.replace([]);
        let current = first
            .successor(["alpha".to_owned(), "seed".to_owned()])
            .unwrap();
        drop(first);
        let current_cancel = CancellationToken::new();
        let current_alpha = current.begin_call("alpha", current_cancel.clone()).unwrap();
        let seed_cancel = CancellationToken::new();
        let seed = current.begin_call("seed", seed_cancel.clone()).unwrap();
        let current_for_revoke = current.clone();
        let (replied, reply) = mpsc::channel();
        let revoker = thread::spawn(move || {
            replied
                .send(
                    current_for_revoke
                        .revoke_all_and_drain(["alpha".to_owned()], Duration::from_secs(2)),
                )
                .unwrap();
        });
        for _ in 0..100 {
            if first_cancel.is_cancelled() && current_cancel.is_cancelled() {
                break;
            }
            thread::sleep(Duration::from_millis(1));
        }
        assert!(first_cancel.is_cancelled());
        assert!(current_cancel.is_cancelled());
        assert!(!seed_cancel.is_cancelled());
        assert!(reply.recv_timeout(Duration::from_millis(30)).is_err());
        assert!(current
            .begin_call("alpha", CancellationToken::new())
            .is_none());
        // The old revoker took its generation snapshot before this grant.
        // Its same-name call remains live and cannot prolong the old wait.
        let future = current.successor(["alpha".to_owned()]).unwrap();
        let future_cancel = CancellationToken::new();
        let future_alpha = future.begin_call("alpha", future_cancel.clone()).unwrap();
        drop(first_alpha);
        assert!(reply.recv_timeout(Duration::from_millis(30)).is_err());
        drop(current_alpha);
        assert!(reply.recv_timeout(Duration::from_secs(1)).unwrap());
        assert!(!future_cancel.is_cancelled());
        revoker.join().unwrap();
        drop(seed);
        drop(future_alpha);
    }

    #[test]
    fn drain_timeout_keeps_old_grant_sealed() {
        let old = ServiceAllowlist::new(["alpha".to_owned()]);
        let cancel = CancellationToken::new();
        let call = old.begin_call("alpha", cancel.clone()).unwrap();
        assert!(!old.revoke_all_and_drain(["alpha".to_owned()], Duration::from_millis(1),));
        assert!(cancel.is_cancelled());
        assert!(old.begin_call("alpha", CancellationToken::new()).is_none());
        drop(call);
    }
}
