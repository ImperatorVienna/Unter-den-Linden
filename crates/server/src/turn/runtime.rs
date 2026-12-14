//! The tools a turn can call: the session's tool runtime, its combinators
//! (subagent, native tools, restrictions), and MCP refresh with name budgeting.

use super::*;

/// A session-scoped, host-owned tool registry. Definitions must match the
/// registered ToolRouter names exactly; HTTP callers cannot add tool routes.
pub struct ToolRuntime {
    pub(super) definitions: Vec<ToolDefinition>,
    pub(super) executor: Box<dyn ToolExecutor + Send>,
    pub(super) refresh: Option<Box<StepRefresh>>,
    /// Only native question registrations survive the chat-agent
    /// boundary. A coincidentally named local/MCP tool is not sufficient.
    pub(super) question_names: HashSet<String>,
    /// Exact host-registered local memory routes allowed in folderless chat.
    pub(super) memory_names: HashSet<String>,
    /// Exact host-registered webfetch route allowed without a work folder.
    pub(super) webfetch_names: HashSet<String>,
}

pub(super) type StepRefresh =
    dyn FnMut(&dyn Cancellation) -> Result<RefreshedTools, ModelFailure> + Send;

/// The request's tools for one step: the epoch's declared set (top-level
/// `tools`) and every tool declared so far, later additions included.
pub(super) struct DeclaredTools {
    pub(super) epoch: Vec<ToolDefinition>,
    pub(super) all: Vec<ToolDefinition>,
}

pub(super) fn tool_value(tool: &ToolDefinition) -> Value {
    json!({
        "name": tool.name,
        "description": tool.description,
        "input_schema": tool.input_schema,
    })
}

pub(super) fn tools_from_value(value: Option<&Value>) -> Result<Vec<ToolDefinition>, ModelFailure> {
    let invalid = || ModelFailure::Failed("declared tools are unavailable".into());
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    value
        .as_array()
        .ok_or_else(invalid)?
        .iter()
        .map(|tool| {
            Ok(ToolDefinition {
                name: tool["name"].as_str().ok_or_else(invalid)?.to_owned(),
                description: tool["description"].as_str().ok_or_else(invalid)?.to_owned(),
                input_schema: tool.get("input_schema").cloned().ok_or_else(invalid)?,
            })
        })
        .collect()
}

pub(super) struct RefreshedTools {
    pub(super) definitions: Vec<ToolDefinition>,
    pub(super) failures: Vec<(String, &'static str)>,
    pub(super) mcp_services: Vec<(String, Vec<ToolDefinition>)>,
    pub(super) mcp_guidance: Vec<(String, String)>,
}

pub(super) struct NoLocal;

impl LocalBackend for NoLocal {
    fn invoke(
        &mut self,
        _tool_id: &str,
        _input: &serde_json::Map<String, Value>,
        _authorized_path: Option<&FilePath>,
        _cancel: &dyn Cancellation,
    ) -> Result<Value, BackendFailure> {
        Err(BackendFailure::Denied)
    }
}

pub(super) struct DynamicPolicy(pub(super) Box<dyn ApprovalPolicy + Send>);
impl ApprovalPolicy for DynamicPolicy {
    fn decide(&self, context: ApprovalContext<'_>) -> PolicyDecision {
        self.0.decide(context)
    }

    fn decide_external_directory(&self, scope_dir: &FilePath) -> PolicyDecision {
        self.0.decide_external_directory(scope_dir)
    }
}

pub(super) struct DynamicMcpRouter {
    pub(super) router: ToolRouter<NoLocal, McpToolBridge, DynamicPolicy>,
    pub(super) previous_services: BTreeSet<String>,
}

pub(super) struct SharedMcpTools(pub(super) Arc<Mutex<DynamicMcpRouter>>);

impl ToolExecutor for SharedMcpTools {
    fn requires_attempt_guard(&self, _call: &ToolCall) -> bool {
        // This router contains only MCP routes. Guard unknown names as well so
        // a tool removed before approval resume cannot lose its attempt record.
        true
    }

    fn execute(
        &mut self,
        call: &ToolCall,
        response: Option<&ResolvedRequest>,
        cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        self.0
            .lock()
            .map_err(|_| ToolFailure::Failed("MCP router lock failed".into()))?
            .router
            .execute(call, response, cancel)
    }
}

/// Which tools a mode keeps and where they may work
/// (`docs/conversation-files-design.zh-CN.md` §2.2).
#[derive(Default)]
pub(super) struct ToolScope {
    pub(super) allowed: HashSet<String>,
    /// The conversation folder, canonical: every mode may write there.
    pub(super) conversation: Option<PathBuf>,
    /// Tools allowed only on paths in the conversation folder.
    pub(super) conversation_only: HashSet<String>,
    /// Where relative tool paths resolve: the first working folder, or the
    /// conversation folder when there is none.
    pub(super) base: Option<PathBuf>,
}

/// File tools besides the Office document tools.
pub(super) const FILE_TOOLS: [&str; 5] = ["read", "glob", "grep", "write", "edit"];

pub(super) struct RestrictedTools {
    pub(super) inner: Box<dyn ToolExecutor + Send>,
    pub(super) scope: ToolScope,
}

impl RestrictedTools {
    /// The canonical target of a call's `path`, or where it would be created.
    pub(super) fn target(&self, path: &FilePath) -> Option<PathBuf> {
        let candidate = if path.is_absolute() {
            path.to_path_buf()
        } else {
            self.scope.base.as_ref()?.join(path)
        };
        std::fs::canonicalize(&candidate).ok().or_else(|| {
            let parent = std::fs::canonicalize(candidate.parent()?).ok()?;
            Some(parent.join(candidate.file_name()?))
        })
    }

    pub(super) fn denial(&self, call: &ToolCall) -> Option<&'static str> {
        let scope = &self.scope;
        if !scope.allowed.contains(&call.name) {
            return Some("tool_not_registered");
        }
        let path = call
            .input
            .get("path")
            .and_then(Value::as_str)
            .map(FilePath::new);
        let in_conversation = || {
            path.and_then(|path| self.target(path))
                .zip(scope.conversation.as_ref())
                .is_some_and(|(target, root)| target.starts_with(root))
        };
        if scope.conversation_only.contains(&call.name) && !in_conversation() {
            return Some("conversation_files_only");
        }
        None
    }
}

impl ToolExecutor for RestrictedTools {
    fn requires_attempt_guard(&self, call: &ToolCall) -> bool {
        self.denial(call).is_some() || self.inner.requires_attempt_guard(call)
    }

    fn supports_safe_request_rounds(&self, call: &ToolCall) -> bool {
        self.denial(call).is_none() && self.inner.supports_safe_request_rounds(call)
    }

    fn recover_started(
        &mut self,
        call: &ToolCall,
        attempt_id: &str,
        cancel: &dyn Cancellation,
    ) -> Result<Option<ToolOutcome>, ToolFailure> {
        if self.denial(call).is_some() {
            return Ok(None);
        }
        self.inner.recover_started(call, attempt_id, cancel)
    }

    fn execute_with_attempt(
        &mut self,
        call: &ToolCall,
        response: Option<&ResolvedRequest>,
        attempt_id: &str,
        cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        if let Some(reason) = self.denial(call) {
            return Ok(ToolOutcome::Failed(reason.into()));
        }
        self.inner
            .execute_with_attempt(call, response, attempt_id, cancel)
    }

    fn execute(
        &mut self,
        call: &ToolCall,
        response: Option<&ResolvedRequest>,
        cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        if let Some(reason) = self.denial(call) {
            return Ok(ToolOutcome::Failed(reason.into()));
        }
        self.inner.execute(call, response, cancel)
    }
}

pub(super) struct WithSubagent {
    pub(super) inner: Box<dyn ToolExecutor + Send>,
    pub(super) child: crate::subagent::SubagentTool,
}
impl ToolExecutor for WithSubagent {
    fn requires_attempt_guard(&self, call: &ToolCall) -> bool {
        if call.name == "subagent" {
            true
        } else {
            self.inner.requires_attempt_guard(call)
        }
    }
    fn supports_safe_request_rounds(&self, call: &ToolCall) -> bool {
        call.name != "subagent" && self.inner.supports_safe_request_rounds(call)
    }
    fn recover_started(
        &mut self,
        call: &ToolCall,
        attempt_id: &str,
        cancel: &dyn Cancellation,
    ) -> Result<Option<ToolOutcome>, ToolFailure> {
        if call.name == "subagent" {
            self.child.recover_started(call, attempt_id, cancel)
        } else {
            self.inner.recover_started(call, attempt_id, cancel)
        }
    }

    fn execute_with_attempt(
        &mut self,
        call: &ToolCall,
        response: Option<&ResolvedRequest>,
        attempt_id: &str,
        cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        if call.name == "subagent" {
            self.child
                .execute_with_attempt(call, response, attempt_id, cancel)
        } else {
            self.inner
                .execute_with_attempt(call, response, attempt_id, cancel)
        }
    }

    fn execute(
        &mut self,
        call: &ToolCall,
        response: Option<&ResolvedRequest>,
        cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        if call.name == "subagent" {
            self.child.execute(call, response, cancel)
        } else {
            self.inner.execute(call, response, cancel)
        }
    }
}

/// Core-owned tools (background tasks, the goal) layered over a runtime.
/// Their names are reserved, like `subagent`.
pub(super) struct WithNative {
    pub(super) inner: Box<dyn ToolExecutor + Send>,
    pub(super) names: Vec<String>,
    pub(super) tools: Box<dyn ToolExecutor + Send>,
}

impl WithNative {
    pub(super) fn owns(&self, call: &ToolCall) -> bool {
        self.names.iter().any(|name| name == &call.name)
    }
}

impl ToolExecutor for WithNative {
    // A native tool answers for itself: one with side effects (a script)
    // asks for the attempt guard so it is never run twice by itself.
    fn requires_attempt_guard(&self, call: &ToolCall) -> bool {
        if self.owns(call) {
            self.tools.requires_attempt_guard(call)
        } else {
            self.inner.requires_attempt_guard(call)
        }
    }
    fn supports_safe_request_rounds(&self, call: &ToolCall) -> bool {
        if self.owns(call) {
            self.tools.supports_safe_request_rounds(call)
        } else {
            self.inner.supports_safe_request_rounds(call)
        }
    }
    fn recover_started(
        &mut self,
        call: &ToolCall,
        attempt_id: &str,
        cancel: &dyn Cancellation,
    ) -> Result<Option<ToolOutcome>, ToolFailure> {
        if self.owns(call) {
            self.tools.recover_started(call, attempt_id, cancel)
        } else {
            self.inner.recover_started(call, attempt_id, cancel)
        }
    }
    fn execute_with_attempt(
        &mut self,
        call: &ToolCall,
        response: Option<&ResolvedRequest>,
        attempt_id: &str,
        cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        if self.owns(call) {
            self.tools.execute(call, response, cancel)
        } else {
            self.inner
                .execute_with_attempt(call, response, attempt_id, cancel)
        }
    }
    fn execute(
        &mut self,
        call: &ToolCall,
        response: Option<&ResolvedRequest>,
        cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        if self.owns(call) {
            self.tools.execute(call, response, cancel)
        } else {
            self.inner.execute(call, response, cancel)
        }
    }
}

pub(super) struct CombinedTools {
    pub(super) local: Box<dyn ToolExecutor + Send>,
    pub(super) mcp: Box<dyn ToolExecutor + Send>,
    pub(super) local_names: HashSet<String>,
    pub(super) mcp_names: Arc<Mutex<HashSet<String>>>,
}

impl ToolExecutor for CombinedTools {
    fn requires_attempt_guard(&self, call: &ToolCall) -> bool {
        if self.local_names.contains(&call.name) {
            return self.local.requires_attempt_guard(call);
        }
        // Unknown names are guarded too: they must not be replayed if a
        // dynamic catalogue disappears between an approval and its resume.
        self.mcp_names.lock().map_or(true, |names| {
            !names.contains(&call.name) || self.mcp.requires_attempt_guard(call)
        })
    }

    fn supports_safe_request_rounds(&self, call: &ToolCall) -> bool {
        self.local_names.contains(&call.name) && self.local.supports_safe_request_rounds(call)
    }

    fn recover_started(
        &mut self,
        call: &ToolCall,
        attempt_id: &str,
        cancel: &dyn Cancellation,
    ) -> Result<Option<ToolOutcome>, ToolFailure> {
        if self.local_names.contains(&call.name) {
            self.local.recover_started(call, attempt_id, cancel)
        } else if self
            .mcp_names
            .lock()
            .is_ok_and(|names| names.contains(&call.name))
        {
            self.mcp.recover_started(call, attempt_id, cancel)
        } else {
            Ok(None)
        }
    }

    fn execute_with_attempt(
        &mut self,
        call: &ToolCall,
        response: Option<&ResolvedRequest>,
        attempt_id: &str,
        cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        if self.local_names.contains(&call.name) {
            self.local
                .execute_with_attempt(call, response, attempt_id, cancel)
        } else if self
            .mcp_names
            .lock()
            .is_ok_and(|names| names.contains(&call.name))
        {
            self.mcp
                .execute_with_attempt(call, response, attempt_id, cancel)
        } else {
            Ok(ToolOutcome::Failed("tool_not_registered".into()))
        }
    }

    fn execute(
        &mut self,
        call: &ToolCall,
        response: Option<&ResolvedRequest>,
        cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        if self.local_names.contains(&call.name) {
            return self.local.execute(call, response, cancel);
        }
        let is_mcp = self
            .mcp_names
            .lock()
            .map_err(|_| ToolFailure::Failed("MCP catalogue lock failed".into()))?
            .contains(&call.name);
        if is_mcp {
            self.mcp.execute(call, response, cancel)
        } else {
            Ok(ToolOutcome::Failed("tool_not_registered".into()))
        }
    }
}

/// Legacy direct-MCP model name and permission action. Match the old JS
/// `/[^a-zA-Z0-9_-]/g` replacement per UTF-16 code unit; keep the original
/// service/tool pair separately for invocation. Never truncate a name.
pub fn mcp_model_name(server_id: &str, tool_name: &str) -> Result<String, &'static str> {
    normalize_model_tool_name(server_id, tool_name)
}

pub(super) fn mcp_failure_code(error: RuntimeError) -> &'static str {
    match error {
        RuntimeError::NotReady => "not_ready",
        RuntimeError::AuthorizationRequired => "authorization_required",
        RuntimeError::ConnectionFailed => "connection_failed",
        RuntimeError::DiscoveryFailed => "discovery_failed",
        RuntimeError::Timeout => "timeout",
        RuntimeError::Disabled => "disabled",
        _ => "unavailable",
    }
}

pub(super) fn refresh_mcp_router(
    state: &Arc<Mutex<DynamicMcpRouter>>,
    catalog: StepToolCatalog,
    reserved_names: &HashSet<String>,
) -> Result<RefreshedTools, ModelFailure> {
    let mut failures = catalog
        .failures
        .into_iter()
        .map(|failure| (failure.server_id, mcp_failure_code(failure.error)))
        .collect::<Vec<_>>();
    let mut planned = Vec::new();
    let mut owners: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for service in catalog.services {
        let mut registrations = Vec::new();
        let mut definitions = Vec::new();
        let mut invalid = false;
        for tool in &service.tools {
            let name = match mcp_model_name(&service.server_id, &tool.name) {
                Ok(name) => name,
                Err(_) => {
                    invalid = true;
                    break;
                }
            };
            registrations.push(McpToolRegistration {
                model_name: name.clone(),
                tool_name: tool.name.clone(),
                action: name.clone(),
                approval_identity: service.approval_identity.clone(),
            });
            definitions.push(ToolDefinition {
                name,
                description: tool
                    .description
                    .as_ref()
                    .or(tool.title.as_ref())
                    .cloned()
                    .unwrap_or_default(),
                input_schema: tool.input_schema.clone(),
            });
        }
        if invalid {
            failures.push((service.server_id, "invalid_tool_identity"));
        } else {
            for registration in &registrations {
                owners
                    .entry(registration.model_name.clone())
                    .or_default()
                    .push(service.server_id.clone());
            }
            planned.push((service, registrations, definitions));
        }
    }
    // A normalized name is safe only when it identifies exactly one tool and
    // does not shadow a host-local tool. Drop every affected service before
    // mutating routes, so a collision cannot invoke the wrong backend.
    let colliding_services: HashSet<String> = owners
        .into_iter()
        .filter(|(name, services)| services.len() > 1 || reserved_names.contains(name))
        .flat_map(|(_, services)| services)
        .collect();
    planned.retain(|(service, _, _)| {
        if colliding_services.contains(&service.server_id) {
            failures.push((service.server_id.clone(), "name_collision"));
            false
        } else {
            true
        }
    });
    let mut state = state
        .lock()
        .map_err(|_| ModelFailure::Failed("MCP router lock failed".into()))?;
    for server_id in std::mem::take(&mut state.previous_services) {
        state
            .router
            .replace_mcp_tools(&server_id, Vec::<McpToolRegistration>::new())
            .map_err(|_| ModelFailure::Failed("MCP router refresh failed".into()))?;
    }
    let mut definitions = Vec::new();
    let mut mcp_services = Vec::new();
    let mut mcp_guidance = Vec::new();
    for (service, registrations, service_definitions) in planned {
        let server_id = service.server_id.clone();
        if state
            .router
            .replace_mcp_tools(&server_id, registrations)
            .is_ok()
        {
            state.previous_services.insert(server_id);
            definitions.extend(service_definitions.clone());
            if !service_definitions.is_empty() {
                if let Some(instructions) = service.instructions.filter(|text| !text.is_empty()) {
                    mcp_guidance.push((service.server_id.clone(), instructions));
                }
            }
            mcp_services.push((service.server_id, service_definitions));
        } else {
            failures.push((server_id, "registration_failed"));
        }
    }
    mcp_guidance.sort_by(|left, right| left.0.cmp(&right.0));
    Ok(RefreshedTools {
        definitions,
        failures,
        mcp_services,
        mcp_guidance,
    })
}

/// Advisory tool-definition size measured from the selected protocol's
/// actual encoded `tools` array. Keep the full local + MCP total for diagnosis,
/// but warn only when MCP definitions themselves exceed the budget: disabling
/// MCP services must be able to clear the MCP warning.
pub(super) fn definition_budget(
    protocol: linden_protocol::TextProtocol,
    definitions: &[ToolDefinition],
    mcp_services: &[(String, Vec<ToolDefinition>)],
    context_limit: u32,
) -> Result<Value, ModelFailure> {
    let total = estimate_tool_wire(protocol, definitions)
        .map_err(|error| ModelFailure::Failed(error.to_string()))?;
    let mcp_definitions = mcp_services
        .iter()
        .flat_map(|(_, definitions)| definitions.iter().cloned())
        .collect::<Vec<_>>();
    let mcp_total = estimate_tool_wire(protocol, &mcp_definitions)
        .map_err(|error| ModelFailure::Failed(error.to_string()))?;
    let services = mcp_services
        .iter()
        .map(|(server_id, definitions)| {
            let estimate = estimate_tool_wire(protocol, definitions)
                .map_err(|error| ModelFailure::Failed(error.to_string()))?;
            Ok(json!({
                "serverID": server_id,
                "toolCount": definitions.len(),
                "estimatedTokens": estimate.estimated_tokens,
                "serializedBytes": estimate.serialized_bytes,
            }))
        })
        .collect::<Result<Vec<_>, ModelFailure>>()?;
    let budget_tokens = usize::try_from(context_limit).unwrap_or(usize::MAX) / 10;
    Ok(json!({
        "protocol": protocol,
        "contextLimit": context_limit,
        "budgetTokens": budget_tokens,
        "estimatedTokens": total.estimated_tokens,
        "serializedBytes": total.serialized_bytes,
        "mcpEstimatedTokens": mcp_total.estimated_tokens,
        "mcpSerializedBytes": mcp_total.serialized_bytes,
        "exceeded": !mcp_definitions.is_empty() && mcp_total.estimated_tokens > budget_tokens,
        "services": services,
    }))
}

impl ServerState {
    /// The parts of a session's latest model request (see
    /// `GuardedModel::record_context_parts`); kept in memory only.
    pub(super) fn record_context_parts(&self, session_id: &str, parts: Value) {
        if let Ok(mut all) = self.context_parts.lock() {
            all.insert(session_id.to_owned(), parts);
        }
    }

    pub(super) fn publish_mcp_budget(&self, session_id: &str, run_id: &str, mut budget: Value) {
        budget["observedAt"] = json!(now_ms());
        budget["runID"] = json!(run_id);
        budget["sessionID"] = json!(session_id);
        if let Ok(mut statuses) = self.mcp_budget_status.lock() {
            statuses.insert(session_id.to_owned(), budget.clone());
        }
        self.publish(
            "session.mcp.definition_budget",
            json!({"runID":run_id,"sessionID":session_id,"budget":budget}),
        );
    }
}

/// Last observed budget from an actual model step, not a live MCP catalogue.
/// A null value means no assessment has run (including an unknown model limit).
pub(crate) async fn mcp_budget_status(
    State(state): State<ServerState>,
    Path(session_id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    if lock_store(&state)?.get_session(&session_id)?.is_none() {
        return Err(ApiError::session_not_found(session_id));
    }
    let status = state
        .mcp_budget_status
        .lock()
        .map_err(|_| ApiError::unavailable_reason("MCP budget status is unavailable"))?
        .get(&session_id)
        .cloned();
    Ok(Json(json!({"data":status})))
}

pub(super) fn publish_mcp_failures(
    state: &ServerState,
    session_id: &str,
    run_id: &str,
    failures: Vec<(String, &'static str)>,
) {
    for (server_id, code) in failures {
        state.publish(
            "session.mcp.discovery_failed",
            json!({"runID":run_id,"sessionID":session_id,"serverID":server_id,"code":code}),
        );
    }
}

impl ToolRuntime {
    pub fn from_router<L, M, P>(
        router: ToolRouter<L, M, P>,
        definitions: Vec<ToolDefinition>,
    ) -> Result<Self, &'static str>
    where
        L: LocalBackend + Send + 'static,
        M: McpBackend + Send + 'static,
        P: ApprovalPolicy + Send + 'static,
    {
        let registered: HashSet<_> = router
            .definitions()
            .map(|definition| definition.model_name.as_str())
            .collect();
        let declared: HashSet<_> = definitions
            .iter()
            .map(|definition| definition.name.as_str())
            .collect();
        let question_names = router
            .definitions()
            .filter(|definition| matches!(definition.source, ToolSource::Question { .. }))
            .map(|definition| definition.model_name.clone())
            .collect();
        let memory_names = router
            .definitions()
            .filter(|definition| {
                matches!(
                    &definition.source,
                    ToolSource::Local { tool_id }
                        if tool_id == &definition.model_name
                            && matches!(tool_id.as_str(), "linden_memory_lookup" | "linden_memory_save" | "linden_memory_update" | "linden_memory_delete")
                )
            })
            .map(|definition| definition.model_name.clone())
            .collect();
        let webfetch_names = router
            .definitions()
            .filter(|definition| {
                matches!(
                    &definition.source,
                    ToolSource::Local { tool_id }
                        if tool_id == "webfetch" && definition.model_name == "webfetch"
                )
            })
            .map(|definition| definition.model_name.clone())
            .collect();
        if declared.len() != definitions.len() || declared != registered {
            return Err("model tool definitions must match registered routes exactly");
        }
        Ok(Self {
            definitions,
            executor: Box::new(router),
            refresh: None,
            question_names,
            memory_names,
            webfetch_names,
        })
    }

    /// Build a session-scoped MCP router. The bridge is cloned into both the
    /// discovery hook and the invocation backend, guaranteeing one runtime.
    pub fn from_mcp_bridge(bridge: McpToolBridge, handle: Handle) -> Self {
        Self::from_mcp_bridge_with_reserved(bridge, handle, HashSet::new(), Box::new(AskEveryTime))
    }

    pub(super) fn from_mcp_bridge_with_reserved(
        bridge: McpToolBridge,
        handle: Handle,
        reserved_names: HashSet<String>,
        policy: Box<dyn ApprovalPolicy + Send>,
    ) -> Self {
        let router = Arc::new(Mutex::new(DynamicMcpRouter {
            router: ToolRouter::with_policy(NoLocal, bridge.clone(), DynamicPolicy(policy)),
            previous_services: BTreeSet::new(),
        }));
        let refresh_router = router.clone();
        let refresh = move |cancel: &dyn Cancellation| {
            if cancel.is_cancelled() {
                return Err(ModelFailure::Cancelled);
            }
            let catalog = handle.block_on(async {
                tokio::select! {
                    biased;
                    _ = async {
                        while !cancel.is_cancelled() {
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                    } => Err(ModelFailure::Cancelled),
                    catalog = bridge.tools_for_model_step() => Ok(catalog),
                }
            })?;
            if cancel.is_cancelled() {
                return Err(ModelFailure::Cancelled);
            }
            refresh_mcp_router(&refresh_router, catalog, &reserved_names)
        };
        Self {
            definitions: Vec::new(),
            executor: Box::new(SharedMcpTools(router)),
            refresh: Some(Box::new(refresh)),
            question_names: HashSet::new(),
            memory_names: HashSet::new(),
            webfetch_names: HashSet::new(),
        }
    }

    /// Merge two fixed tool groups before the dynamic MCP catalogue is
    /// refreshed. Browser client MCP belongs to a verified directory, while
    /// native file/question tools come from the host's session policy.
    pub(super) fn merge_static(mut left: Self, right: Self) -> Result<Self, &'static str> {
        if left.refresh.is_some() || right.refresh.is_some() {
            return Err("static tool group has a refresh hook");
        }
        let left_names: HashSet<String> = left
            .definitions
            .iter()
            .map(|definition| definition.name.clone())
            .collect();
        let right_names: HashSet<String> = right
            .definitions
            .iter()
            .map(|definition| definition.name.clone())
            .collect();
        if left_names.len() != left.definitions.len()
            || right_names.len() != right.definitions.len()
            || !left_names.is_disjoint(&right_names)
        {
            return Err("static tool names overlap");
        }
        left.definitions.extend(right.definitions);
        left.question_names.extend(right.question_names);
        left.memory_names.extend(right.memory_names);
        left.webfetch_names.extend(right.webfetch_names);
        Ok(Self {
            definitions: left.definitions,
            executor: Box::new(CombinedTools {
                local: left.executor,
                mcp: right.executor,
                local_names: left_names,
                mcp_names: Arc::new(Mutex::new(right_names)),
            }),
            refresh: None,
            question_names: left.question_names,
            memory_names: left.memory_names,
            webfetch_names: left.webfetch_names,
        })
    }

    pub(super) fn combine(local: Self, mut mcp: Self) -> Self {
        let local_definitions = local.definitions.clone();
        let local_names: HashSet<String> = local_definitions
            .iter()
            .map(|definition| definition.name.clone())
            .collect();
        let mcp_names = Arc::new(Mutex::new(HashSet::new()));
        let refresh_names = mcp_names.clone();
        let route_names = local_names.clone();
        let mut mcp_refresh = mcp.refresh.take().expect("MCP runtime has a refresh hook");
        let refresh = move |cancel: &dyn Cancellation| {
            let mut snapshot = match mcp_refresh(cancel) {
                Ok(snapshot) => snapshot,
                Err(error) => {
                    *refresh_names
                        .lock()
                        .map_err(|_| ModelFailure::Failed("MCP catalogue lock failed".into()))? =
                        HashSet::new();
                    return Err(error);
                }
            };
            let new_names: HashSet<String> = snapshot
                .definitions
                .iter()
                .map(|definition| definition.name.clone())
                .collect();
            if new_names.len() != snapshot.definitions.len() || !route_names.is_disjoint(&new_names)
            {
                *refresh_names
                    .lock()
                    .map_err(|_| ModelFailure::Failed("MCP catalogue lock failed".into()))? =
                    HashSet::new();
                return Err(ModelFailure::Failed(
                    "MCP and local tool names overlap".into(),
                ));
            }
            *refresh_names
                .lock()
                .map_err(|_| ModelFailure::Failed("MCP catalogue lock failed".into()))? = new_names;
            let mut definitions = local_definitions.clone();
            definitions.append(&mut snapshot.definitions);
            snapshot.definitions = definitions;
            Ok(snapshot)
        };
        Self {
            definitions: local.definitions,
            executor: Box::new(CombinedTools {
                local: local.executor,
                mcp: mcp.executor,
                local_names,
                mcp_names,
            }),
            refresh: Some(Box::new(refresh)),
            question_names: local.question_names,
            memory_names: local.memory_names,
            webfetch_names: local.webfetch_names,
        }
    }

    /// Tools the core itself provides, with nothing else in the turn.
    pub(super) fn native(
        definitions: Vec<ToolDefinition>,
        executor: Box<dyn ToolExecutor + Send>,
    ) -> Self {
        Self {
            definitions,
            executor,
            refresh: None,
            question_names: HashSet::new(),
            memory_names: HashSet::new(),
            webfetch_names: HashSet::new(),
        }
    }

    /// On a name overlap the runtime comes back unchanged with the reason.
    pub(super) fn attach_subagent(
        mut self,
        child: crate::subagent::SubagentTool,
    ) -> Result<Self, (Box<Self>, &'static str)> {
        if self
            .definitions
            .iter()
            .any(|definition| definition.name == "subagent")
        {
            return Err((
                Box::new(self),
                "native subagent tool name overlaps another tool",
            ));
        }
        let definition = child.definition();
        self.definitions.push(definition.clone());
        self.executor = Box::new(WithSubagent {
            inner: self.executor,
            child,
        });
        if let Some(mut refresh) = self.refresh {
            self.refresh = Some(Box::new(move |cancel| {
                let mut catalog = refresh(cancel)?;
                if catalog
                    .definitions
                    .iter()
                    .any(|item| item.name == "subagent")
                {
                    return Err(ModelFailure::Failed(
                        "native subagent tool name overlaps another tool".into(),
                    ));
                }
                catalog.definitions.push(definition.clone());
                Ok(catalog)
            }));
        }
        Ok(self)
    }

    /// Adds core-owned tools (see [`WithNative`]). On a name overlap the
    /// runtime comes back unchanged with the reason.
    pub(super) fn attach_native(
        mut self,
        added: Vec<ToolDefinition>,
        tools: Box<dyn ToolExecutor + Send>,
    ) -> Result<Self, (Box<Self>, &'static str)> {
        if self
            .definitions
            .iter()
            .any(|definition| added.iter().any(|item| item.name == definition.name))
        {
            return Err((Box::new(self), "native tool names overlap another tool"));
        }
        self.definitions.extend(added.iter().cloned());
        self.executor = Box::new(WithNative {
            inner: self.executor,
            names: added.iter().map(|tool| tool.name.clone()).collect(),
            tools,
        });
        if let Some(mut refresh) = self.refresh {
            self.refresh = Some(Box::new(move |cancel| {
                let mut catalog = refresh(cancel)?;
                if catalog
                    .definitions
                    .iter()
                    .any(|definition| added.iter().any(|item| item.name == definition.name))
                {
                    return Err(ModelFailure::Failed(
                        "native tool names overlap another tool".into(),
                    ));
                }
                catalog.definitions.extend(added.iter().cloned());
                Ok(catalog)
            }));
        }
        Ok(self)
    }

    /// Explore: reading the working folders (and the conversation folder,
    /// which is among the roots).
    pub(super) fn restrict_to_reads(self) -> Self {
        let mut allowed = self.defined(|name| matches!(name, "read" | "glob" | "grep"));
        allowed.extend(self.question_names.iter().cloned());
        if self.memory_names.contains("linden_memory_lookup") {
            allowed.insert("linden_memory_lookup".to_owned());
        }
        allowed.insert("skill".to_owned());
        self.restrict_to(ToolScope {
            allowed,
            ..ToolScope::default()
        })
    }

    /// Tools of a conversation without working folders: questions, memory,
    /// web fetch and skills, plus finding, reading, creating and changing
    /// files in the conversation folder.
    pub(super) fn chat_tools(&self) -> HashSet<String> {
        let mut allowed = self.question_names.clone();
        allowed.extend(self.memory_names.iter().cloned());
        allowed.extend(self.webfetch_names.iter().cloned());
        allowed.insert("skill".to_owned());
        allowed
    }

    /// Ask mode: only webfetch, for a link in the question or a page the
    /// answer needs. No files, memory, questions or skills.
    pub(super) fn restrict_to_ask_tools(self) -> Self {
        let allowed = self.webfetch_names.clone();
        self.restrict_to(ToolScope {
            allowed,
            ..ToolScope::default()
        })
    }

    pub(super) fn restrict_to_chat_tools(self, conversation: Option<PathBuf>) -> Self {
        let mut allowed = self.chat_tools();
        let mut conversation_only = HashSet::new();
        if conversation.is_some() {
            conversation_only =
                self.defined(|name| FILE_TOOLS.contains(&name) || OFFICE_TOOLS.contains(&name));
            allowed.extend(conversation_only.iter().cloned());
        }
        self.restrict_to(ToolScope {
            allowed,
            base: conversation.clone(),
            conversation,
            conversation_only,
        })
    }

    /// Office mode (Plan mode merged into it on 2026-11-28): the chat tools
    /// plus finding, reading and writing text files and the document tools,
    /// in the working folders (by the approval settings) and the conversation
    /// folder (`docs/conversation-files-design.zh-CN.md` §2.2). No shell,
    /// subagents or other MCP tools.
    pub(super) fn restrict_to_office_tools(self) -> Self {
        let mut allowed = self.chat_tools();
        allowed.extend(
            self.defined(|name| FILE_TOOLS.contains(&name) || OFFICE_TOOLS.contains(&name)),
        );
        self.restrict_to(ToolScope {
            allowed,
            ..ToolScope::default()
        })
    }

    /// Only the named tools this runtime has.
    #[cfg(feature = "code-mode")]
    pub(super) fn restrict_to_names<'a>(self, names: impl IntoIterator<Item = &'a str>) -> Self {
        let names = names.into_iter().collect::<HashSet<_>>();
        let allowed = self.defined(|name| names.contains(name));
        self.restrict_to(ToolScope {
            allowed,
            ..ToolScope::default()
        })
    }

    pub(super) fn defined(&self, keep: impl Fn(&str) -> bool) -> HashSet<String> {
        self.definitions
            .iter()
            .filter(|definition| keep(&definition.name))
            .map(|definition| definition.name.clone())
            .collect()
    }

    pub(super) fn restrict_to(mut self, scope: ToolScope) -> Self {
        let allowed = scope.allowed.clone();
        self.definitions
            .retain(|definition| allowed.contains(&definition.name));
        self.executor = Box::new(RestrictedTools {
            inner: self.executor,
            scope,
        });
        self.refresh = self.refresh.map(|mut refresh| {
            Box::new(move |cancel: &dyn Cancellation| {
                let mut catalog = refresh(cancel)?;
                catalog
                    .definitions
                    .retain(|definition| allowed.contains(&definition.name));
                catalog.mcp_services.clear();
                catalog.mcp_guidance.clear();
                Ok(catalog)
            }) as Box<StepRefresh>
        });
        self
    }
}

/// The Office document tools.
pub(super) const OFFICE_TOOLS: [&str; 4] = [
    "linden_document_read",
    "linden_document_create",
    "linden_document_edit",
    "linden_document_convert",
];

#[cfg(test)]
mod direct_mcp_name_tests {
    use super::mcp_model_name;

    #[cfg(feature = "coding")]
    #[test]
    fn office_mode_reads_and_writes_text_and_documents_in_both_folders() {
        use super::ToolRuntime;
        use linden_core::local_tools::desktop_tool_router;
        use linden_tool_api::{NeverCancel, ToolCall, ToolOutcome};
        use linden_tool_router::{ApprovalContext, ApprovalPolicy, PolicyDecision};
        use serde_json::json;

        struct Allow;
        impl ApprovalPolicy for Allow {
            fn decide(&self, _: ApprovalContext<'_>) -> PolicyDecision {
                PolicyDecision::Allow
            }
        }

        let directory = tempfile::tempdir().unwrap();
        let conversation = tempfile::tempdir().unwrap();
        let conversation_root = std::fs::canonicalize(conversation.path()).unwrap();
        let work = std::fs::canonicalize(directory.path()).unwrap();
        std::fs::write(directory.path().join("notes.txt"), "plain text").unwrap();
        let (router, definitions) = desktop_tool_router(
            directory.path(),
            [work.clone(), conversation_root.clone()],
            Allow,
            None,
            None,
        )
        .unwrap();
        let mut runtime = ToolRuntime::from_router(router, definitions)
            .unwrap()
            .restrict_to_office_tools();
        let names = runtime
            .definitions
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<std::collections::HashSet<_>>();
        for name in [
            "glob",
            "read",
            "write",
            "edit",
            "grep",
            "linden_document_read",
            "linden_document_create",
            "linden_document_edit",
            "linden_document_convert",
        ] {
            assert!(names.contains(name), "{name} missing from {names:?}");
        }
        for name in ["shell", "subagent", "task_output"] {
            assert!(!names.contains(name), "{name} offered in Office mode");
        }
        let mut call = |name: &str, input: serde_json::Value| {
            runtime
                .executor
                .execute(
                    &ToolCall {
                        id: format!("{name}_call"),
                        name: name.into(),
                        input,
                    },
                    None,
                    &NeverCancel,
                )
                .unwrap()
        };
        // Text files in the working folder, as Plan mode once did, and in the
        // conversation folder.
        let notes = work.join("notes.txt");
        assert!(matches!(
            call("read", json!({"path":notes})),
            ToolOutcome::Complete(_)
        ));
        let changed = call("write", json!({"path":notes,"content":"changed"}));
        assert!(matches!(changed, ToolOutcome::Complete(_)), "{changed:?}");
        assert_eq!(std::fs::read_to_string(&notes).unwrap(), "changed");
        let summary = conversation_root.join("summary.md");
        let written = call("write", json!({"path":summary,"content":"# Summary"}));
        assert!(matches!(written, ToolOutcome::Complete(_)), "{written:?}");
        let report = directory.path().join("report.docx");
        let created = call(
            "linden_document_create",
            json!({"path":report,"markdown":"# Report\n\nDone."}),
        );
        assert!(matches!(created, ToolOutcome::Complete(_)), "{created:?}");
        let ToolOutcome::Complete(read) = call("linden_document_read", json!({"path":report}))
        else {
            panic!("document read failed");
        };
        assert!(read["content"].as_str().unwrap().contains("Done."));
    }

    #[cfg(feature = "coding")]
    #[test]
    fn chat_works_in_the_conversation_folder_only() {
        use super::ToolRuntime;
        use linden_core::local_tools::desktop_tool_router;
        use linden_tool_api::{NeverCancel, ToolCall, ToolOutcome};
        use linden_tool_router::{ApprovalContext, ApprovalPolicy, PolicyDecision};
        use serde_json::json;

        struct Allow;
        impl ApprovalPolicy for Allow {
            fn decide(&self, _: ApprovalContext<'_>) -> PolicyDecision {
                PolicyDecision::Allow
            }
        }
        let work = tempfile::tempdir().unwrap();
        let work_root = std::fs::canonicalize(work.path()).unwrap();
        let conversation = tempfile::tempdir().unwrap();
        let conversation_root = std::fs::canonicalize(conversation.path()).unwrap();
        let call = |runtime: &mut ToolRuntime, name: &str, input: serde_json::Value| {
            runtime
                .executor
                .execute(
                    &ToolCall {
                        id: format!("{name}_call"),
                        name: name.into(),
                        input,
                    },
                    None,
                    &NeverCancel,
                )
                .unwrap()
        };

        // Chat: file tools only in the conversation folder; relative paths
        // resolve there.
        let (router, definitions) =
            desktop_tool_router(work.path(), [conversation_root.clone()], Allow, None, None)
                .unwrap();
        let mut chat = ToolRuntime::from_router(router, definitions)
            .unwrap()
            .restrict_to_chat_tools(Some(conversation_root.clone()));
        let names = chat
            .definitions
            .iter()
            .map(|tool| tool.name.clone())
            .collect::<Vec<_>>();
        for name in [
            "read",
            "glob",
            "grep",
            "write",
            "edit",
            "linden_document_create",
        ] {
            assert!(
                names.iter().any(|item| item == name),
                "{name} missing from {names:?}"
            );
        }
        assert!(!names.iter().any(|item| item == "shell"));
        let written = call(
            &mut chat,
            "write",
            json!({"path":"totals.csv","content":"a,b\n1,2\n"}),
        );
        assert!(matches!(written, ToolOutcome::Complete(_)), "{written:?}");
        assert!(conversation_root.join("totals.csv").is_file());
        assert_eq!(
            call(
                &mut chat,
                "write",
                json!({"path":work_root.join("x.md"),"content":"x"})
            ),
            ToolOutcome::Failed("conversation_files_only".into())
        );
        assert!(!work_root.join("x.md").exists());
    }

    #[test]
    fn folderless_chat_keeps_only_registered_memory_question_and_webfetch_tools() {
        use super::ToolRuntime;
        use linden_core::local_tools::chat_tool_router;
        use linden_tool_router::AskEveryTime;

        let directory = tempfile::tempdir().unwrap();
        let (router, definitions) = chat_tool_router(directory.path(), AskEveryTime, None).unwrap();
        let runtime = ToolRuntime::from_router(router, definitions)
            .unwrap()
            .restrict_to_chat_tools(None);
        let names = runtime
            .definitions
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<std::collections::HashSet<_>>();
        assert_eq!(
            names,
            std::collections::HashSet::from([
                "question",
                "linden_memory_lookup",
                "linden_memory_save",
                "linden_memory_update",
                "linden_memory_delete",
                "webfetch",
            ])
        );
    }

    #[test]
    fn legacy_direct_name_replaces_each_non_ascii_utf16_unit_without_truncation() {
        assert_eq!(
            mcp_model_name("Git.Hub", "find/tool").unwrap(),
            "Git_Hub_find_tool"
        );
        assert_eq!(mcp_model_name("服务", "🔎").unwrap(), "_____");
        assert_eq!(mcp_model_name("A-B_c", "D.E").unwrap(), "A-B_c_D_E");
        let long = "t".repeat(90);
        assert_eq!(
            mcp_model_name("service", &long).unwrap(),
            format!("service_{long}")
        );
        assert!(mcp_model_name("", "tool").is_err());
    }

    fn service(server_id: &str, tools: &[&str]) -> linden_mcp_runtime::StepServiceTools {
        linden_mcp_runtime::StepServiceTools {
            server_id: server_id.into(),
            approval_identity: "fixture:1:1".into(),
            revision: 1,
            instructions: None,
            tools: tools
                .iter()
                .map(|name| linden_mcp_runtime::ToolInfo {
                    name: (*name).into(),
                    title: None,
                    description: Some("Fixture".into()),
                    input_schema: serde_json::json!({"type":"object"}),
                })
                .collect(),
        }
    }

    #[test]
    fn budget_uses_selected_protocol_wire_for_combined_local_and_mcp_tools() {
        use super::definition_budget;
        use linden_protocol::{estimate_tool_wire, TextProtocol, ToolDefinition};
        use serde_json::json;

        let local = ToolDefinition {
            name: "memory_search".into(),
            description: "Local memory".into(),
            input_schema: json!({"type":"object","properties":{"query":{"type":"string"}}}),
        };
        let remote = ToolDefinition {
            name: "linear_list".into(),
            description: "Remote task list".into(),
            input_schema: json!({"type":"object","properties":{"limit":{"type":"integer"}}}),
        };
        let all = vec![local, remote.clone()];
        let services = vec![("linear".into(), vec![remote.clone()])];
        for protocol in [
            TextProtocol::ChatCompletions,
            TextProtocol::Responses,
            TextProtocol::Messages,
        ] {
            let budget = definition_budget(protocol, &all, &services, 100).unwrap();
            let total = estimate_tool_wire(protocol, &all).unwrap();
            let one_service = estimate_tool_wire(protocol, std::slice::from_ref(&remote)).unwrap();
            assert_eq!(budget["serializedBytes"], total.serialized_bytes);
            assert_eq!(budget["estimatedTokens"], total.estimated_tokens);
            assert_eq!(
                budget["services"][0]["serializedBytes"],
                one_service.serialized_bytes
            );
            assert_eq!(budget["services"][0]["toolCount"], 1);
            assert_eq!(budget["exceeded"], true);
        }
    }

    #[test]
    fn mcp_budget_warning_is_cleared_by_disabling_mcp_even_with_large_local_tools() {
        use super::definition_budget;
        use linden_protocol::{TextProtocol, ToolDefinition};
        use serde_json::json;

        let local = ToolDefinition {
            name: "local_large".into(),
            description: "local only".repeat(2_000),
            input_schema: json!({"type":"object"}),
        };
        let empty_service = vec![("empty".into(), Vec::new())];
        let local_only = definition_budget(
            TextProtocol::ChatCompletions,
            std::slice::from_ref(&local),
            &empty_service,
            1_000,
        )
        .unwrap();
        assert!(local_only["estimatedTokens"].as_u64().unwrap() > 100);
        assert_eq!(local_only["mcpEstimatedTokens"], 0);
        assert_eq!(local_only["services"][0]["toolCount"], 0);
        assert_eq!(local_only["exceeded"], false);

        let remote = ToolDefinition {
            name: "remote_small".into(),
            description: "Remote fixture".into(),
            input_schema: json!({"type":"object"}),
        };
        let with_remote = definition_budget(
            TextProtocol::ChatCompletions,
            &[local, remote.clone()],
            &[("remote".into(), vec![remote])],
            1_000,
        )
        .unwrap();
        assert!(with_remote["estimatedTokens"].as_u64().unwrap() > 100);
        assert!(with_remote["mcpEstimatedTokens"].as_u64().unwrap() < 100);
        assert_eq!(with_remote["services"][0]["toolCount"], 1);
        assert_eq!(with_remote["exceeded"], false);
    }

    #[tokio::test]
    async fn colliding_mcp_names_fail_closed_and_remove_prior_routes() {
        use super::{refresh_mcp_router, DynamicMcpRouter, NoLocal};
        use linden_mcp_runtime::StepToolCatalog;
        use linden_mcp_tool_bridge::McpToolBridge;
        use linden_tool_router::ToolRouter;
        use std::collections::{BTreeSet, HashSet};
        use std::sync::{Arc, Mutex};

        let bridge = McpToolBridge::new(tokio::runtime::Handle::current());
        let state = Arc::new(Mutex::new(DynamicMcpRouter {
            router: ToolRouter::with_policy(
                NoLocal,
                bridge,
                super::DynamicPolicy(Box::new(super::AskEveryTime)),
            ),
            previous_services: BTreeSet::new(),
        }));
        let catalog = |services| StepToolCatalog {
            services,
            failures: Vec::new(),
        };
        let first = refresh_mcp_router(
            &state,
            catalog(vec![service("active", &["good"])]),
            &HashSet::new(),
        )
        .unwrap();
        assert_eq!(first.definitions[0].name, "active_good");
        assert_eq!(state.lock().unwrap().router.definitions().count(), 1);

        let collision = refresh_mcp_router(
            &state,
            catalog(vec![
                service("active", &["a.b", "a/b"]),
                service("a.b", &["tool"]),
                service("a/b", &["tool"]),
                service("safe", &["ok"]),
            ]),
            &HashSet::new(),
        )
        .unwrap();
        assert_eq!(collision.definitions.len(), 1);
        assert_eq!(collision.definitions[0].name, "safe_ok");
        assert_eq!(state.lock().unwrap().router.definitions().count(), 1);
        let failed: HashSet<_> = collision
            .failures
            .into_iter()
            .filter(|(_, code)| *code == "name_collision")
            .map(|(server, _)| server)
            .collect();
        assert_eq!(
            failed,
            HashSet::from(["active".into(), "a.b".into(), "a/b".into()])
        );
        assert_eq!(collision.mcp_services.len(), 1);
        assert_eq!(collision.mcp_services[0].0, "safe");
        assert_eq!(collision.mcp_services[0].1.len(), 1);
    }

    #[tokio::test]
    async fn local_name_collision_excludes_mcp_service_without_affecting_others() {
        use super::{refresh_mcp_router, DynamicMcpRouter, NoLocal};
        use linden_mcp_runtime::StepToolCatalog;
        use linden_mcp_tool_bridge::McpToolBridge;
        use linden_tool_router::ToolRouter;
        use std::collections::{BTreeSet, HashSet};
        use std::sync::{Arc, Mutex};

        let state = Arc::new(Mutex::new(DynamicMcpRouter {
            router: ToolRouter::with_policy(
                NoLocal,
                McpToolBridge::new(tokio::runtime::Handle::current()),
                super::DynamicPolicy(Box::new(super::AskEveryTime)),
            ),
            previous_services: BTreeSet::new(),
        }));
        let snapshot = refresh_mcp_router(
            &state,
            StepToolCatalog {
                services: vec![service("local", &["tool"]), service("safe", &["ok"])],
                failures: Vec::new(),
            },
            &HashSet::from(["local_tool".into()]),
        )
        .unwrap();
        assert_eq!(snapshot.definitions.len(), 1);
        assert_eq!(snapshot.definitions[0].name, "safe_ok");
        assert_eq!(snapshot.failures, vec![("local".into(), "name_collision")]);
        assert_eq!(snapshot.mcp_services.len(), 1);
        assert_eq!(state.lock().unwrap().router.definitions().count(), 1);
    }

    /// A service whose tool takes the name of a tool the core provides itself
    /// is refused alone; the turn and the other services go on.
    #[tokio::test]
    async fn mcp_tool_named_like_a_core_tool_is_refused_alone() {
        use super::{core_tool_names, refresh_mcp_router, DynamicMcpRouter, NoLocal};
        use linden_mcp_runtime::StepToolCatalog;
        use linden_mcp_tool_bridge::McpToolBridge;
        use linden_tool_router::ToolRouter;
        use std::collections::BTreeSet;
        use std::sync::{Arc, Mutex};

        let reserved = core_tool_names();
        assert!(reserved.contains("draw_sketch") && reserved.contains("subagent"));
        let state = Arc::new(Mutex::new(DynamicMcpRouter {
            router: ToolRouter::with_policy(
                NoLocal,
                McpToolBridge::new(tokio::runtime::Handle::current()),
                super::DynamicPolicy(Box::new(super::AskEveryTime)),
            ),
            previous_services: BTreeSet::new(),
        }));
        let snapshot = refresh_mcp_router(
            &state,
            StepToolCatalog {
                services: vec![service("draw", &["sketch"]), service("safe", &["ok"])],
                failures: Vec::new(),
            },
            &reserved,
        )
        .unwrap();
        assert_eq!(snapshot.definitions.len(), 1);
        assert_eq!(snapshot.definitions[0].name, "safe_ok");
        assert_eq!(snapshot.failures, vec![("draw".into(), "name_collision")]);
    }
}
