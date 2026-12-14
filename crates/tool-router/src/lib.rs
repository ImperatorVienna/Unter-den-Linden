//! Registered tool routing and a fail-closed permission boundary.
//!
//! This crate is deliberately synchronous to implement executor::ToolExecutor.
//! An async MCP runtime requires a host bridge that checks cancellation and
//! preserves the runtime's own authorizer; it is not implicitly wired here.

mod document_path;
pub mod question;

use linden_tool_api::RequestKind;
use linden_tool_api::{
    Cancellation, ResolvedRequest, ToolCall, ToolExecutor, ToolFailure, ToolOutcome,
};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::path::{Component, Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ToolSource {
    Local {
        tool_id: String,
    },
    Mcp {
        server_id: String,
        tool_name: String,
    },
    Question {
        tool_id: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WorkspaceAccess {
    None,
    /// One host-pinned work root for a foreground command. The model cannot
    /// choose another directory. Only the local shell route may use this.
    BoundCommand {
        root: PathBuf,
    },
    /// A non-path input field is the exact permission resource. The backend
    /// remains responsible for validating and pinning the target before I/O.
    InputResource {
        argument: String,
    },
    /// Only pre-existing paths are supported. The backend must use the
    /// canonical authorized_path, never reopen the unvalidated input string.
    ExistingPath {
        argument: String,
    },
    /// Authorize the requested pathname first, then resolve its real path and
    /// authorize that identity again when they differ. Used by document reads.
    ExistingPathTwoStage {
        argument: String,
    },
    /// Existing files or a new file whose parent directory already exists.
    /// The backend receives the canonical target or canonical parent plus
    /// filename, and must not reopen the unvalidated input path.
    CreatablePath {
        argument: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolDefinition {
    pub model_name: String,
    pub action: String,
    pub source: ToolSource,
    pub access: WorkspaceAccess,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McpToolRegistration {
    pub model_name: String,
    pub tool_name: String,
    pub action: String,
    /// Exact runtime registration, connection and tool-catalogue identity.
    pub approval_identity: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RegistrationError {
    InvalidDefinition,
    DuplicateModelName,
    DuplicateToolIdentity,
    InvalidWorkspaceRoot,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BackendFailure {
    Cancelled,
    /// Transport or resource may recover; executor may retry the same call.
    Transient,
    InvalidInput,
    Denied,
    Failed,
    /// Fixed, non-sensitive tool error text for host built-in capabilities.
    Reported(&'static str),
    /// Fixed error text about one item of a list argument, given by its
    /// 1-based position (for example the third of several edit operations).
    ReportedItem(&'static str, usize),
}

impl BackendFailure {
    /// The text a reported failure gives the model, if it is a reported one.
    pub fn reported_text(self) -> Option<String> {
        match self {
            Self::Reported(message) => Some(message.into()),
            Self::ReportedItem(message, item) => Some(format!("Item {item}: {message}")),
            _ => None,
        }
    }
}

pub trait LocalBackend {
    /// Side-effecting local calls need durable intent before execution. If the
    /// process dies after an uncertain effect, the executor must not replay it.
    fn requires_attempt_guard(&self, _tool_id: &str) -> bool {
        false
    }

    /// Prepare an immutable, human-visible bound-command request. The default
    /// denies it so accidental registration cannot bypass exact approval.
    fn bound_command_approval(
        &self,
        _tool_id: &str,
        _input: &Map<String, Value>,
        _root: &Path,
    ) -> Result<Value, BackendFailure> {
        Err(BackendFailure::Denied)
    }

    /// Called only after the router matches the stored request and acquires
    /// the host's exact live work-root execution permit.
    fn invoke_bound_command(
        &mut self,
        _tool_id: &str,
        _input: &Map<String, Value>,
        _root: &Path,
        _approved_payload: &Value,
        _cancel: &dyn Cancellation,
    ) -> Result<Value, BackendFailure> {
        Err(BackendFailure::Denied)
    }

    /// A directory outside the session roots may be used for one exact call
    /// only after the router has resolved an external_directory request. The
    /// backend must pin scope_dir and reject targets outside that handle.
    fn invoke_external(
        &mut self,
        _tool_id: &str,
        _input: &Map<String, Value>,
        _authorized_path: &Path,
        _scope_dir: &Path,
        _cancel: &dyn Cancellation,
    ) -> Result<Value, BackendFailure> {
        Err(BackendFailure::Denied)
    }

    fn invoke(
        &mut self,
        tool_id: &str,
        input: &Map<String, Value>,
        authorized_path: Option<&Path>,
        cancel: &dyn Cancellation,
    ) -> Result<Value, BackendFailure>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthorizationBasis {
    PolicyAllow,
    ApprovedOnce,
}

/// The router issues this only after its policy/permission check. A host MCP
/// bridge must present it to a one-use runtime authorizer for this invocation,
/// matching the exact service, tool and arguments. This is not a bearer secret.
#[derive(Clone, Debug)]
pub struct InvocationTicket {
    call_id: String,
    server_id: String,
    tool_name: String,
    arguments: Map<String, Value>,
    approval_identity: Option<String>,
    basis: AuthorizationBasis,
    spent: Arc<AtomicBool>,
}

impl PartialEq for InvocationTicket {
    fn eq(&self, other: &Self) -> bool {
        self.call_id == other.call_id
            && self.server_id == other.server_id
            && self.tool_name == other.tool_name
            && self.arguments == other.arguments
            && self.approval_identity == other.approval_identity
            && self.basis == other.basis
    }
}

impl InvocationTicket {
    pub fn call_id(&self) -> &str {
        &self.call_id
    }

    pub fn basis(&self) -> AuthorizationBasis {
        self.basis
    }

    /// A ticket from a previous MCP slot/connection/catalogue may not call
    /// a newly registered service with the same public name.
    pub fn matches_approval_identity(&self, current: &str) -> bool {
        self.approval_identity
            .as_deref()
            .is_none_or(|expected| expected == current)
    }

    pub fn matches(
        &self,
        server_id: &str,
        tool_name: &str,
        arguments: &Map<String, Value>,
    ) -> bool {
        self.server_id == server_id && self.tool_name == tool_name && self.arguments == *arguments
    }

    /// Reserve this exact invocation once. All clones share the spent bit;
    /// a cancelled or failed call is not silently replayed with the same ticket.
    pub fn claim_once(
        &self,
        server_id: &str,
        tool_name: &str,
        arguments: &Map<String, Value>,
    ) -> bool {
        self.matches(server_id, tool_name, arguments)
            && self
                .spent
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
    }
}

/// A host adapter can implement this using MCP runtime. The adapter must
/// install a one-use authorizer scoped to the supplied ticket and provide
/// per-call cancellation. It must reject a second or mismatched runtime call.
/// Returning a value without invoking the server is not a successful tool call.
/// A user-answer round for a previously returned MCP InputRequired result.
/// The opaque state, when the server sent one, must be echoed exactly as
/// received. A stateless server sends none and receives the original
/// arguments again with the user's responses, as the protocol prescribes.
#[derive(Clone, Debug, PartialEq)]
pub struct McpContinuation {
    pub request_state: Option<String>,
    pub input_responses: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum McpBackendOutcome {
    Complete(Value),
    InputRequired {
        request_state: Option<String>,
        input_requests: Value,
    },
    /// An unsupported or unsafe intermediate result; never replay blindly.
    Blocked(&'static str),
}

pub trait McpBackend {
    fn invoke(
        &mut self,
        server_id: &str,
        tool_name: &str,
        input: &Map<String, Value>,
        ticket: &InvocationTicket,
        cancel: &dyn Cancellation,
    ) -> Result<Value, BackendFailure>;

    /// Hosts supporting MRTR override this. The default keeps older adapters
    /// fail-closed on continuation, while preserving source compatibility.
    fn invoke_with_continuation(
        &mut self,
        server_id: &str,
        tool_name: &str,
        input: &Map<String, Value>,
        continuation: Option<&McpContinuation>,
        ticket: &InvocationTicket,
        cancel: &dyn Cancellation,
    ) -> Result<McpBackendOutcome, BackendFailure> {
        if continuation.is_some() {
            return Err(BackendFailure::InvalidInput);
        }
        self.invoke(server_id, tool_name, input, ticket, cancel)
            .map(McpBackendOutcome::Complete)
    }
}

pub struct ApprovalContext<'a> {
    pub tool: &'a ToolDefinition,
    pub input: &'a Map<String, Value>,
    pub authorized_path: Option<&'a Path>,
    pub input_resource: Option<&'a str>,
    /// Exact active MCP registration, connection and catalogue identity.
    pub approval_identity: Option<&'a str>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PolicyDecision {
    Deny,
    Ask,
    Allow,
}

pub trait ApprovalPolicy {
    fn decide(&self, context: ApprovalContext<'_>) -> PolicyDecision;

    /// Stable host-owned identity for a path's current workspace lease. When
    /// present, every durable file approval carries it across turn segments;
    /// a later grant for the same path must not consume an older approval.
    /// Policies without revocable host leases keep the existing payload shape.
    fn approval_binding_for_path(&self, _path: &Path) -> Option<String> {
        None
    }

    /// Pin a revocable workspace lease from the final authorization check
    /// through the local backend's last I/O. The host must compare the exact
    /// binding observed before approval; a replacement lease is not a retry.
    /// Policies without host leases need no execution permit.
    fn acquire_execution_permit(
        &self,
        _path: &Path,
        _binding: Option<&str>,
    ) -> Result<Option<Box<dyn Send>>, &'static str> {
        Ok(None)
    }

    /// Default deny preserves the normal workspace boundary. Only a host
    /// explicitly supporting external-directory grants should override this.
    fn decide_external_directory(&self, _scope_dir: &Path) -> PolicyDecision {
        PolicyDecision::Deny
    }
}

fn approval_binding_matches(payload: &Value, expected: Option<&str>) -> bool {
    match expected {
        Some(id) => payload.get("workspaceLeaseID").and_then(Value::as_str) == Some(id),
        None => payload.get("workspaceLeaseID").is_none(),
    }
}

fn add_approval_binding(payload: &mut Value, binding: Option<&str>) {
    if let Some(id) = binding {
        payload["workspaceLeaseID"] = json!(id);
    }
}

pub struct AskEveryTime;
impl ApprovalPolicy for AskEveryTime {
    fn decide(&self, _context: ApprovalContext<'_>) -> PolicyDecision {
        PolicyDecision::Ask
    }
}

/// Each instance is scoped to one session's approved workspace roots. With
/// zero roots, path-gated local tools fail closed. The host must ensure roots
/// were granted by the user before calling set_workspace_roots.
pub struct ToolRouter<L, M, P = AskEveryTime> {
    local: L,
    mcp: M,
    policy: P,
    routes: BTreeMap<String, ToolDefinition>,
    mcp_approval_identities: BTreeMap<String, String>,
    workspace_roots: Vec<PathBuf>,
}

impl<L, M> ToolRouter<L, M, AskEveryTime> {
    pub fn new(local: L, mcp: M) -> Self {
        Self::with_policy(local, mcp, AskEveryTime)
    }
}

impl<L, M, P> ToolRouter<L, M, P> {
    pub fn with_policy(local: L, mcp: M, policy: P) -> Self {
        Self {
            local,
            mcp,
            policy,
            routes: BTreeMap::new(),
            mcp_approval_identities: BTreeMap::new(),
            workspace_roots: Vec::new(),
        }
    }

    pub fn set_workspace_roots(
        &mut self,
        roots: impl IntoIterator<Item = PathBuf>,
    ) -> Result<(), RegistrationError> {
        let mut next = Vec::new();
        for root in roots {
            let canonical = root
                .canonicalize()
                .map_err(|_| RegistrationError::InvalidWorkspaceRoot)?;
            if !canonical.is_dir() {
                return Err(RegistrationError::InvalidWorkspaceRoot);
            }
            if !next.contains(&canonical) {
                next.push(canonical);
            }
        }
        self.workspace_roots = next;
        Ok(())
    }

    pub fn register_local(
        &mut self,
        model_name: impl Into<String>,
        tool_id: impl Into<String>,
        action: impl Into<String>,
        access: WorkspaceAccess,
    ) -> Result<(), RegistrationError> {
        self.register(ToolDefinition {
            model_name: model_name.into(),
            action: action.into(),
            source: ToolSource::Local {
                tool_id: tool_id.into(),
            },
            access,
        })
    }

    pub fn register_mcp(
        &mut self,
        model_name: impl Into<String>,
        server_id: impl Into<String>,
        tool_name: impl Into<String>,
        action: impl Into<String>,
    ) -> Result<(), RegistrationError> {
        self.register(ToolDefinition {
            model_name: model_name.into(),
            action: action.into(),
            source: ToolSource::Mcp {
                server_id: server_id.into(),
                tool_name: tool_name.into(),
            },
            access: WorkspaceAccess::None,
        })
    }

    /// Register the built-in question request. It has no backend side effect;
    /// a session policy may still require approval before showing the form.
    pub fn register_question(
        &mut self,
        model_name: impl Into<String>,
    ) -> Result<(), RegistrationError> {
        let model_name = model_name.into();
        self.register(ToolDefinition {
            source: ToolSource::Question {
                tool_id: model_name.clone(),
            },
            model_name,
            action: "question".into(),
            access: WorkspaceAccess::None,
        })
    }

    pub fn register(&mut self, definition: ToolDefinition) -> Result<(), RegistrationError> {
        validate_definition(&definition)?;
        if self.routes.contains_key(&definition.model_name) {
            return Err(RegistrationError::DuplicateModelName);
        }
        if self
            .routes
            .values()
            .any(|existing| existing.source == definition.source)
        {
            return Err(RegistrationError::DuplicateToolIdentity);
        }
        self.routes
            .insert(definition.model_name.clone(), definition);
        Ok(())
    }

    pub fn unregister(&mut self, model_name: &str) -> bool {
        self.mcp_approval_identities.remove(model_name);
        self.routes.remove(model_name).is_some()
    }

    /// Replace one MCP server's discovered tools atomically. If a new name or
    /// identity collides, the previous tool snapshot remains active.
    pub fn replace_mcp_tools(
        &mut self,
        server_id: &str,
        tools: impl IntoIterator<Item = McpToolRegistration>,
    ) -> Result<(), RegistrationError> {
        if !valid_name(server_id) {
            return Err(RegistrationError::InvalidDefinition);
        }
        let mut next = self.routes.clone();
        next.retain(|_, route| !matches!(&route.source, ToolSource::Mcp { server_id: id, .. } if id == server_id));
        let mut identities = self.mcp_approval_identities.clone();
        identities.retain(|name, _| next.contains_key(name));
        for tool in tools {
            if tool.approval_identity.is_empty() {
                return Err(RegistrationError::InvalidDefinition);
            }
            let approval_identity = tool.approval_identity;
            let definition = ToolDefinition {
                model_name: tool.model_name,
                action: tool.action,
                source: ToolSource::Mcp {
                    server_id: server_id.to_owned(),
                    tool_name: tool.tool_name,
                },
                access: WorkspaceAccess::None,
            };
            validate_definition(&definition)?;
            if next.contains_key(&definition.model_name) {
                return Err(RegistrationError::DuplicateModelName);
            }
            if next
                .values()
                .any(|existing| existing.source == definition.source)
            {
                return Err(RegistrationError::DuplicateToolIdentity);
            }
            identities.insert(definition.model_name.clone(), approval_identity);
            next.insert(definition.model_name.clone(), definition);
        }
        self.routes = next;
        self.mcp_approval_identities = identities;
        Ok(())
    }

    pub fn definitions(&self) -> impl Iterator<Item = &ToolDefinition> {
        self.routes.values()
    }

    fn authorized_path(
        &self,
        access: &WorkspaceAccess,
        input: &Map<String, Value>,
    ) -> Result<Option<(PathBuf, Option<PathBuf>)>, &'static str> {
        let argument = match access {
            WorkspaceAccess::None | WorkspaceAccess::InputResource { .. } => return Ok(None),
            WorkspaceAccess::BoundCommand { .. } => return Err("invalid_tool_definition"),
            WorkspaceAccess::ExistingPath { argument }
            | WorkspaceAccess::ExistingPathTwoStage { argument }
            | WorkspaceAccess::CreatablePath { argument } => argument,
        };
        let value = input
            .get(argument)
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or("invalid_tool_input")?;
        let first = self
            .workspace_roots
            .first()
            .ok_or("workspace_access_denied")?;
        let supplied = Path::new(value);
        if supplied
            .components()
            .any(|part| part == Component::ParentDir)
        {
            return Err("workspace_access_denied");
        }
        let candidate = if supplied.is_absolute() {
            supplied.to_path_buf()
        } else {
            first.join(supplied)
        };
        let canonical = match access {
            WorkspaceAccess::ExistingPath { .. } | WorkspaceAccess::ExistingPathTwoStage { .. } => {
                candidate
                    .canonicalize()
                    .map_err(|_| "workspace_access_denied")?
            }
            WorkspaceAccess::CreatablePath { .. } => {
                if candidate.symlink_metadata().is_ok() {
                    candidate
                        .canonicalize()
                        .map_err(|_| "workspace_access_denied")?
                } else {
                    let name = candidate.file_name().ok_or("invalid_tool_input")?;
                    let parent = candidate
                        .parent()
                        .ok_or("workspace_access_denied")?
                        .canonicalize()
                        .map_err(|_| "workspace_access_denied")?;
                    parent.join(name)
                }
            }
            WorkspaceAccess::None
            | WorkspaceAccess::InputResource { .. }
            | WorkspaceAccess::BoundCommand { .. } => unreachable!(),
        };
        let in_workspace = self
            .workspace_roots
            .iter()
            .any(|root| canonical.starts_with(root));
        let external_scope = if in_workspace {
            None
        } else if canonical.is_dir() {
            Some(canonical.clone())
        } else {
            Some(
                canonical
                    .parent()
                    .ok_or("workspace_access_denied")?
                    .to_path_buf(),
            )
        };
        Ok(Some((canonical, external_scope)))
    }
}

fn valid_name(value: &str) -> bool {
    !value.trim().is_empty() && value.len() <= 256 && !value.chars().any(char::is_control)
}

fn validate_definition(definition: &ToolDefinition) -> Result<(), RegistrationError> {
    if !valid_name(&definition.model_name) || !valid_name(&definition.action) {
        return Err(RegistrationError::InvalidDefinition);
    }
    match &definition.source {
        ToolSource::Local { tool_id } if !valid_name(tool_id) => {
            return Err(RegistrationError::InvalidDefinition)
        }
        ToolSource::Mcp {
            server_id,
            tool_name,
        } if !valid_name(server_id) || !valid_name(tool_name) => {
            return Err(RegistrationError::InvalidDefinition)
        }
        ToolSource::Question { tool_id } if !valid_name(tool_id) => {
            return Err(RegistrationError::InvalidDefinition)
        }
        _ => {}
    }
    if !matches!(&definition.source, ToolSource::Local { .. })
        && !matches!(&definition.access, WorkspaceAccess::None)
    {
        return Err(RegistrationError::InvalidDefinition);
    }
    if let WorkspaceAccess::BoundCommand { root } = &definition.access {
        if definition.model_name != "shell"
            || definition.action != "shell"
            || !matches!(&definition.source, ToolSource::Local { tool_id } if tool_id == "shell")
            || !root.is_absolute()
            || root.canonicalize().ok().as_deref() != Some(root)
        {
            return Err(RegistrationError::InvalidDefinition);
        }
    }
    match &definition.access {
        WorkspaceAccess::InputResource { argument }
        | WorkspaceAccess::ExistingPath { argument }
        | WorkspaceAccess::ExistingPathTwoStage { argument }
        | WorkspaceAccess::CreatablePath { argument }
            if !valid_name(argument) =>
        {
            return Err(RegistrationError::InvalidDefinition);
        }
        _ => {}
    }
    Ok(())
}

fn parse_mcp_continuation(
    answer: &ResolvedRequest,
    server_id: &str,
    tool_name: &str,
    approval_identity: Option<&str>,
) -> Result<(McpContinuation, AuthorizationBasis), &'static str> {
    let payload = &answer.request_payload;
    if payload.get("type").and_then(Value::as_str) != Some("mcp_input_required")
        || payload.get("serverId").and_then(Value::as_str) != Some(server_id)
        || payload.get("toolName").and_then(Value::as_str) != Some(tool_name)
        || approval_identity.is_some_and(|identity| {
            payload.get("registrationID").and_then(Value::as_str) != Some(identity)
        })
    {
        return Err("invalid_mcp_continuation");
    }
    let state = match payload.get("requestState") {
        None => None,
        Some(state) => Some(
            state
                .as_str()
                .filter(|state| !state.is_empty())
                .ok_or("invalid_mcp_continuation")?
                .to_owned(),
        ),
    };
    let requests = payload
        .get("inputRequests")
        .and_then(Value::as_object)
        .filter(|requests| !requests.is_empty())
        .ok_or("invalid_mcp_continuation")?;
    let responses = answer
        .response
        .get("inputResponses")
        .and_then(Value::as_object)
        .ok_or("invalid_mcp_response")?;
    if responses.len() != requests.len() || requests.keys().any(|key| !responses.contains_key(key))
    {
        return Err("invalid_mcp_response");
    }
    for response in responses.values() {
        let Some(response) = response.as_object() else {
            return Err("invalid_mcp_response");
        };
        match response.get("action").and_then(Value::as_str) {
            Some("accept") if response.get("content").is_some_and(Value::is_object) => {}
            Some("decline" | "cancel") if response.get("content").is_none() => {}
            _ => return Err("invalid_mcp_response"),
        }
    }
    let basis = match payload.get("authorizationBasis").and_then(Value::as_str) {
        Some("approved_once") => AuthorizationBasis::ApprovedOnce,
        Some("policy_allow") => AuthorizationBasis::PolicyAllow,
        _ => return Err("invalid_mcp_continuation"),
    };
    Ok((
        McpContinuation {
            request_state: state,
            input_responses: responses
                .iter()
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect(),
        },
        basis,
    ))
}

impl<L: LocalBackend, M: McpBackend, P: ApprovalPolicy> ToolRouter<L, M, P> {
    /// A bound command never goes through ordinary local invocation. The
    /// request records the exact command, deadline, shell generation and
    /// host-issued workspace lease. A policy wildcard cannot skip this card.
    fn execute_bound_command(
        &mut self,
        definition: &ToolDefinition,
        input: &Map<String, Value>,
        root: &Path,
        response: Option<&ResolvedRequest>,
        cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        let ToolSource::Local { tool_id } = &definition.source else {
            return Ok(ToolOutcome::Failed("invalid_tool_definition".into()));
        };
        if !self.workspace_roots.iter().any(|item| item == root) {
            return Ok(ToolOutcome::Failed("workspace_access_denied".into()));
        }
        let Some(host_lease) = self.policy.approval_binding_for_path(root) else {
            return Ok(ToolOutcome::Failed("workspace_access_denied".into()));
        };
        if self.policy.decide(ApprovalContext {
            tool: definition,
            input,
            authorized_path: Some(root),
            input_resource: None,
            approval_identity: None,
        }) == PolicyDecision::Deny
        {
            return Ok(ToolOutcome::Failed("approval_denied".into()));
        }
        let mut payload = match self.local.bound_command_approval(tool_id, input, root) {
            Ok(value) => value,
            Err(BackendFailure::Cancelled) => return Err(ToolFailure::Cancelled),
            Err(BackendFailure::InvalidInput) => {
                return Ok(ToolOutcome::Failed("invalid_tool_input".into()))
            }
            Err(_) => return Ok(ToolOutcome::Failed("tool_access_denied".into())),
        };
        if payload.get("action") != Some(&json!(definition.action))
            || payload.get("tool") != Some(&json!(definition.model_name))
            || payload.get("shellRoot") != Some(&json!(root.to_string_lossy()))
            || payload
                .get("shellLeaseID")
                .and_then(Value::as_str)
                .is_none_or(str::is_empty)
        {
            return Ok(ToolOutcome::Failed("invalid_tool_definition".into()));
        }
        add_approval_binding(&mut payload, Some(&host_lease));
        let Some(answer) = response else {
            return Ok(ToolOutcome::Pause {
                kind: RequestKind::Permission,
                payload,
            });
        };
        if answer.kind != RequestKind::Permission || answer.request_payload != payload {
            return Ok(ToolOutcome::Failed("stale_shell_approval".into()));
        }
        if answer.response.get("decision").and_then(Value::as_str) != Some("once") {
            return Ok(ToolOutcome::Failed("approval_denied".into()));
        }
        let Some(_host_permit) = (match self
            .policy
            .acquire_execution_permit(root, Some(&host_lease))
        {
            Ok(permit) => permit,
            Err(code) => return Ok(ToolOutcome::Failed(code.into())),
        }) else {
            return Ok(ToolOutcome::Failed("workspace_access_denied".into()));
        };
        if cancel.is_cancelled() {
            return Err(ToolFailure::Cancelled);
        }
        let result = self
            .local
            .invoke_bound_command(tool_id, input, root, &payload, cancel);
        if cancel.is_cancelled() {
            return Err(ToolFailure::Cancelled);
        }
        if self.policy.approval_binding_for_path(root).as_deref() != Some(&host_lease) {
            return Ok(ToolOutcome::Failed("stale_workspace_approval".into()));
        }
        match result {
            Ok(value) => Ok(ToolOutcome::Complete(value)),
            Err(BackendFailure::Cancelled) => Err(ToolFailure::Cancelled),
            Err(BackendFailure::InvalidInput) => {
                Ok(ToolOutcome::Failed("invalid_tool_input".into()))
            }
            Err(BackendFailure::Denied) => Ok(ToolOutcome::Failed("tool_access_denied".into())),
            Err(BackendFailure::Failed | BackendFailure::Transient) => {
                Ok(ToolOutcome::Failed("tool_failed".into()))
            }
            Err(failure @ (BackendFailure::Reported(_) | BackendFailure::ReportedItem(..))) => Ok(
                ToolOutcome::Failed(failure.reported_text().unwrap_or_default()),
            ),
        }
    }
}

impl<L: LocalBackend, M: McpBackend, P: ApprovalPolicy> ToolExecutor for ToolRouter<L, M, P> {
    fn requires_attempt_guard(&self, call: &ToolCall) -> bool {
        self.routes
            .get(&call.name)
            .is_some_and(|definition| match &definition.source {
                ToolSource::Mcp { .. } => true,
                ToolSource::Local { tool_id } => self.local.requires_attempt_guard(tool_id),
                ToolSource::Question { .. } => false,
            })
    }

    fn supports_safe_request_rounds(&self, call: &ToolCall) -> bool {
        self.routes.get(&call.name).is_some_and(|definition| {
            matches!(definition.source, ToolSource::Question { .. })
                || matches!(definition.source, ToolSource::Local { .. })
                    && !matches!(
                        definition.access,
                        WorkspaceAccess::None | WorkspaceAccess::BoundCommand { .. }
                    )
        })
    }

    fn execute(
        &mut self,
        call: &ToolCall,
        response: Option<&ResolvedRequest>,
        cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        if cancel.is_cancelled() {
            return Err(ToolFailure::Cancelled);
        }
        let Some(definition) = self.routes.get(&call.name).cloned() else {
            return Ok(ToolOutcome::Failed("tool_not_registered".into()));
        };
        let Some(input) = call.input.as_object() else {
            return Ok(ToolOutcome::Failed("invalid_tool_input".into()));
        };
        if let WorkspaceAccess::BoundCommand { root } = &definition.access {
            return self.execute_bound_command(&definition, input, root, response, cancel);
        }
        if let ToolSource::Question { tool_id } = &definition.source {
            if !question::valid_input(&call.input) {
                return Ok(ToolOutcome::Failed("invalid_question_input".into()));
            }
            let decision = self.policy.decide(ApprovalContext {
                tool: &definition,
                input,
                authorized_path: None,
                input_resource: None,
                approval_identity: None,
            });
            if decision == PolicyDecision::Deny {
                return Ok(ToolOutcome::Failed("approval_denied".into()));
            }
            return match response {
                None if decision == PolicyDecision::Ask => Ok(ToolOutcome::Pause {
                    kind: RequestKind::Permission,
                    payload: json!({
                        "action":definition.action,
                        "resources":[format!("question:{tool_id}")],
                        "tool":definition.model_name,
                    }),
                }),
                None => Ok(ToolOutcome::Pause {
                    kind: RequestKind::Question,
                    payload: call.input.clone(),
                }),
                // An `always` reply can make the saved rule Allow before this
                // exact pending permission resumes. An unsolicited permission
                // response to a question that was already Allow stays invalid.
                Some(answer)
                    if answer.kind == RequestKind::Permission
                        && (decision == PolicyDecision::Ask
                            || answer.request_payload.get("action")
                                == Some(&json!(definition.action))
                                && answer.request_payload.get("tool")
                                    == Some(&json!(definition.model_name))
                                && answer.request_payload.get("resources")
                                    == Some(&json!([format!("question:{tool_id}")]))) =>
                {
                    match answer.response.get("decision").and_then(Value::as_str) {
                        Some("once" | "allow") => Ok(ToolOutcome::Pause {
                            kind: RequestKind::Question,
                            payload: call.input.clone(),
                        }),
                        Some("reject" | "deny") => {
                            Ok(ToolOutcome::Failed("approval_denied".into()))
                        }
                        _ => Ok(ToolOutcome::Failed("invalid_approval".into())),
                    }
                }
                Some(answer) if answer.kind == RequestKind::Permission => {
                    Ok(ToolOutcome::Failed("invalid_question_response".into()))
                }
                Some(answer)
                    if answer.kind == RequestKind::Question
                        && question::valid_answer(&call.input, &answer.response) =>
                {
                    Ok(ToolOutcome::Complete(answer.response.clone()))
                }
                Some(answer) if answer.kind == RequestKind::Question => {
                    if let Some(message) = question::cancellation_message(&answer.response) {
                        Ok(ToolOutcome::Failed(message.into()))
                    } else {
                        Ok(ToolOutcome::Failed("invalid_question_response".into()))
                    }
                }
                Some(_) => Ok(ToolOutcome::Failed("invalid_question_response".into())),
            };
        }
        if matches!(
            definition.access,
            WorkspaceAccess::ExistingPathTwoStage { .. }
        ) {
            return self.execute_two_stage_path(&definition, input, response, cancel);
        }
        let (authorized_path, external_scope) =
            match self.authorized_path(&definition.access, input) {
                Ok(Some((path, scope))) => (Some(path), scope),
                Ok(None) => (None, None),
                Err(code) => return Ok(ToolOutcome::Failed(code.into())),
            };
        let input_resource = match &definition.access {
            WorkspaceAccess::InputResource { argument } => {
                let Some(resource) = input.get(argument).and_then(Value::as_str).filter(|value| {
                    !value.is_empty() && value.len() <= 8192 && !value.chars().any(char::is_control)
                }) else {
                    return Ok(ToolOutcome::Failed("invalid_tool_input".into()));
                };
                Some(resource)
            }
            _ => None,
        };
        let approval_identity = self
            .mcp_approval_identities
            .get(&definition.model_name)
            .cloned();
        let decision = self.policy.decide(ApprovalContext {
            tool: &definition,
            input,
            authorized_path: authorized_path.as_deref(),
            input_resource,
            approval_identity: approval_identity.as_deref(),
        });
        if decision == PolicyDecision::Deny {
            return Ok(ToolOutcome::Failed("approval_denied".into()));
        }
        let external_decision = external_scope
            .as_deref()
            .map(|scope| self.policy.decide_external_directory(scope));
        if external_decision == Some(PolicyDecision::Deny) {
            return Ok(ToolOutcome::Failed("workspace_access_denied".into()));
        }
        let external_resource = external_scope
            .as_ref()
            .map(|scope| format!("{}/*", scope.display()));
        let path_binding = authorized_path
            .as_deref()
            .and_then(|path| self.policy.approval_binding_for_path(path));
        let external_binding = external_scope
            .as_deref()
            .and_then(|scope| self.policy.approval_binding_for_path(scope));
        let external_answer = response.is_some_and(|answer| {
            answer.request_payload.get("action").and_then(Value::as_str)
                == Some("external_directory")
        });
        if let Some(answer) = response.filter(|answer| answer.kind == RequestKind::Permission) {
            let expected = if external_answer {
                external_binding.as_deref()
            } else {
                path_binding.as_deref()
            };
            if !approval_binding_matches(&answer.request_payload, expected) {
                return Ok(ToolOutcome::Failed("stale_workspace_approval".into()));
            }
            if path_binding.is_some() && !external_answer {
                if let (ToolSource::Local { .. }, Some(path)) =
                    (&definition.source, authorized_path.as_deref())
                {
                    if answer.request_payload.get("action") != Some(&json!(definition.action))
                        || answer.request_payload.get("tool") != Some(&json!(definition.model_name))
                        || answer.request_payload.get("resources")
                            != Some(&json!([path.to_string_lossy()]))
                    {
                        return Ok(ToolOutcome::Failed("invalid_approval".into()));
                    }
                }
            }
        }
        if let Some(resource) = &external_resource {
            if external_answer {
                let answer = response.expect("external answer exists");
                if answer.kind != RequestKind::Permission
                    || answer.request_payload.get("tool") != Some(&json!(definition.model_name))
                    || answer.request_payload.get("resources") != Some(&json!([resource]))
                    || !matches!(
                        answer.response.get("decision").and_then(Value::as_str),
                        Some("once" | "allow")
                    )
                {
                    return Ok(ToolOutcome::Failed("invalid_external_approval".into()));
                }
                if decision == PolicyDecision::Ask {
                    let mut payload = json!({
                        "action":definition.action,
                        "resources":[authorized_path.as_ref().expect("external path").to_string_lossy()],
                        "tool":definition.model_name,
                        "externalDirectoryApproved":resource,
                    });
                    add_approval_binding(&mut payload, path_binding.as_deref());
                    return Ok(ToolOutcome::Pause {
                        kind: RequestKind::Permission,
                        payload,
                    });
                }
            } else if external_decision == Some(PolicyDecision::Ask) {
                if let Some(answer) = response {
                    if answer.kind != RequestKind::Permission
                        || answer.request_payload.get("externalDirectoryApproved")
                            != Some(&json!(resource))
                        || answer.request_payload.get("action") != Some(&json!(definition.action))
                        || answer.request_payload.get("resources")
                            != Some(&json!([authorized_path
                                .as_ref()
                                .expect("external path")
                                .to_string_lossy()]))
                    {
                        return Ok(ToolOutcome::Failed("invalid_external_approval".into()));
                    }
                } else {
                    let mut payload = json!({
                        "action":"external_directory",
                        "resources":[resource],
                        "tool":definition.model_name,
                    });
                    add_approval_binding(&mut payload, external_binding.as_deref());
                    return Ok(ToolOutcome::Pause {
                        kind: RequestKind::Permission,
                        payload,
                    });
                }
            }
        }
        if let Some(resource) = input_resource {
            if let Some(answer) = response {
                // A saved `always` rule may have changed Ask to Allow after
                // this request was persisted. Its one-time answer remains
                // valid only for the same action, tool and exact resource.
                if answer.kind != RequestKind::Permission
                    || answer.request_payload.get("action") != Some(&json!(definition.action))
                    || answer.request_payload.get("tool") != Some(&json!(definition.model_name))
                    || answer.request_payload.get("resources") != Some(&json!([resource]))
                {
                    return Ok(ToolOutcome::Failed("invalid_approval".into()));
                }
            }
        }
        if let Some(answer) = response.filter(|answer| answer.kind == RequestKind::Permission) {
            if approval_identity.as_deref().is_some_and(|identity| {
                answer
                    .request_payload
                    .get("registrationID")
                    .and_then(Value::as_str)
                    != Some(identity)
            }) {
                return Ok(ToolOutcome::Failed("stale_mcp_approval".into()));
            }
        }
        let continuation = match (&definition.source, response) {
            (
                ToolSource::Mcp {
                    server_id,
                    tool_name,
                },
                Some(answer),
            ) if answer.kind == RequestKind::Question => {
                match parse_mcp_continuation(
                    answer,
                    server_id,
                    tool_name,
                    approval_identity.as_deref(),
                ) {
                    Ok(value) => Some(value),
                    Err(code) => return Ok(ToolOutcome::Failed(code.into())),
                }
            }
            _ => None,
        };
        match response {
            Some(_) if external_answer => {}
            Some(answer) if answer.kind == RequestKind::Question && continuation.is_some() => {}
            Some(answer) if answer.kind != RequestKind::Permission => {
                return Ok(ToolOutcome::Failed("invalid_approval".into()));
            }
            Some(answer) => match answer.response.get("decision").and_then(Value::as_str) {
                Some("once" | "allow") => {}
                _ => return Ok(ToolOutcome::Failed("approval_denied".into())),
            },
            None if decision == PolicyDecision::Ask => {
                let resource = match &definition.source {
                    ToolSource::Local { tool_id } => input_resource
                        .map(str::to_owned)
                        .or_else(|| {
                            authorized_path
                                .as_ref()
                                .map(|path| path.to_string_lossy().into_owned())
                        })
                        .unwrap_or_else(|| format!("local:{tool_id}")),
                    ToolSource::Mcp {
                        server_id,
                        tool_name,
                    } => format!("mcp:{server_id}/{tool_name}"),
                    ToolSource::Question { tool_id } => format!("question:{tool_id}"),
                };
                let mut payload = json!({
                    "action": definition.action,
                    "resources": [resource],
                    "tool": definition.model_name,
                });
                if let Some(identity) = &approval_identity {
                    payload["registrationID"] = json!(identity);
                }
                add_approval_binding(&mut payload, path_binding.as_deref());
                return Ok(ToolOutcome::Pause {
                    kind: RequestKind::Permission,
                    payload,
                });
            }
            None => {}
        }
        if cancel.is_cancelled() {
            return Err(ToolFailure::Cancelled);
        }
        let basis = continuation.as_ref().map_or_else(
            || {
                if response.is_some() {
                    AuthorizationBasis::ApprovedOnce
                } else {
                    AuthorizationBasis::PolicyAllow
                }
            },
            |(_, basis)| *basis,
        );
        // A host can revoke a workspace while a tool is awaiting approval.
        // Hold the exact approved lease until the backend has finished I/O.
        let _execution_permit = if let (ToolSource::Local { .. }, Some(path)) =
            (&definition.source, authorized_path.as_deref())
        {
            match self
                .policy
                .acquire_execution_permit(path, path_binding.as_deref())
            {
                Ok(permit) => permit,
                Err(code) => return Ok(ToolOutcome::Failed(code.into())),
            }
        } else {
            None
        };
        let result = match &definition.source {
            ToolSource::Local { tool_id } => {
                let result = if let (Some(path), Some(scope)) =
                    (authorized_path.as_deref(), external_scope.as_deref())
                {
                    self.local
                        .invoke_external(tool_id, input, path, scope, cancel)
                } else {
                    self.local
                        .invoke(tool_id, input, authorized_path.as_deref(), cancel)
                };
                result.map(McpBackendOutcome::Complete)
            }
            ToolSource::Mcp {
                server_id,
                tool_name,
            } => {
                let ticket = InvocationTicket {
                    call_id: call.id.clone(),
                    server_id: server_id.clone(),
                    tool_name: tool_name.clone(),
                    arguments: input.clone(),
                    approval_identity: approval_identity.clone(),
                    basis,
                    spent: Arc::new(AtomicBool::new(false)),
                };
                self.mcp.invoke_with_continuation(
                    server_id,
                    tool_name,
                    input,
                    continuation.as_ref().map(|(value, _)| value),
                    &ticket,
                    cancel,
                )
            }
            ToolSource::Question { .. } => {
                return Ok(ToolOutcome::Failed("invalid_tool_definition".into()))
            }
        };
        if cancel.is_cancelled() {
            return Err(ToolFailure::Cancelled);
        }
        match result {
            Ok(McpBackendOutcome::Complete(value)) => Ok(ToolOutcome::Complete(value)),
            Ok(McpBackendOutcome::InputRequired {
                request_state,
                input_requests,
            }) => {
                let ToolSource::Mcp {
                    server_id,
                    tool_name,
                } = &definition.source
                else {
                    return Ok(ToolOutcome::Failed("invalid_mcp_result".into()));
                };
                if request_state.as_deref() == Some("")
                    || !input_requests
                        .as_object()
                        .is_some_and(|requests| !requests.is_empty())
                {
                    return Ok(ToolOutcome::Failed("mcp_input_required_unresumable".into()));
                }
                let basis = match basis {
                    AuthorizationBasis::PolicyAllow => "policy_allow",
                    AuthorizationBasis::ApprovedOnce => "approved_once",
                };
                let mut payload = json!({
                    "type":"mcp_input_required",
                    "serverId":server_id,
                    "toolName":tool_name,
                    "inputRequests":input_requests,
                    "authorizationBasis":basis,
                });
                if let Some(state) = &request_state {
                    payload["requestState"] = json!(state);
                }
                if let Some(identity) = &approval_identity {
                    payload["registrationID"] = json!(identity);
                }
                Ok(ToolOutcome::Pause {
                    kind: RequestKind::Question,
                    payload,
                })
            }
            Ok(McpBackendOutcome::Blocked(code)) => Ok(ToolOutcome::Failed(code.into())),
            Err(BackendFailure::Cancelled) => Err(ToolFailure::Cancelled),
            Err(BackendFailure::Transient) => {
                Err(ToolFailure::Failed("tool backend unavailable".into()))
            }
            Err(BackendFailure::InvalidInput) => {
                Ok(ToolOutcome::Failed("invalid_tool_input".into()))
            }
            Err(BackendFailure::Denied) => Ok(ToolOutcome::Failed("tool_access_denied".into())),
            Err(BackendFailure::Failed) => Ok(ToolOutcome::Failed("tool_failed".into())),
            Err(failure @ (BackendFailure::Reported(_) | BackendFailure::ReportedItem(..))) => Ok(
                ToolOutcome::Failed(failure.reported_text().unwrap_or_default()),
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use linden_tool_api::NeverCancel;
    use tempfile::TempDir;

    struct LocalSpy {
        calls: Vec<(String, Option<PathBuf>)>,
        external_calls: Vec<(PathBuf, PathBuf)>,
        failure: Option<BackendFailure>,
    }

    impl LocalSpy {
        fn new() -> Self {
            Self {
                calls: Vec::new(),
                external_calls: Vec::new(),
                failure: None,
            }
        }
    }

    impl LocalBackend for LocalSpy {
        fn invoke_external(
            &mut self,
            _tool_id: &str,
            _input: &Map<String, Value>,
            authorized_path: &Path,
            scope_dir: &Path,
            _cancel: &dyn Cancellation,
        ) -> Result<Value, BackendFailure> {
            self.external_calls
                .push((authorized_path.to_path_buf(), scope_dir.to_path_buf()));
            Ok(json!({"external":"ok"}))
        }

        fn invoke(
            &mut self,
            tool_id: &str,
            _input: &Map<String, Value>,
            authorized_path: Option<&Path>,
            _cancel: &dyn Cancellation,
        ) -> Result<Value, BackendFailure> {
            self.calls
                .push((tool_id.into(), authorized_path.map(Path::to_path_buf)));
            if let Some(failure) = self.failure {
                return Err(failure);
            }
            Ok(json!({"local":tool_id}))
        }
    }

    struct McpSpy {
        calls: Vec<(String, String)>,
        tickets: Vec<InvocationTicket>,
        failure: Option<BackendFailure>,
    }

    impl McpSpy {
        fn new() -> Self {
            Self {
                calls: Vec::new(),
                tickets: Vec::new(),
                failure: None,
            }
        }
    }

    impl McpBackend for McpSpy {
        fn invoke(
            &mut self,
            server_id: &str,
            tool_name: &str,
            input: &Map<String, Value>,
            ticket: &InvocationTicket,
            _cancel: &dyn Cancellation,
        ) -> Result<Value, BackendFailure> {
            assert!(ticket.matches(server_id, tool_name, input));
            self.calls.push((server_id.into(), tool_name.into()));
            self.tickets.push(ticket.clone());
            if let Some(failure) = self.failure {
                return Err(failure);
            }
            Ok(json!({"mcp":tool_name}))
        }
    }

    struct FixedPolicy(PolicyDecision);
    impl ApprovalPolicy for FixedPolicy {
        fn decide(&self, _context: ApprovalContext<'_>) -> PolicyDecision {
            self.0
        }
    }

    struct AlwaysCancel;
    impl Cancellation for AlwaysCancel {
        fn is_cancelled(&self) -> bool {
            true
        }
    }

    fn call(name: &str, input: Value) -> ToolCall {
        ToolCall {
            id: "call_1".into(),
            name: name.into(),
            input,
        }
    }

    fn answer(decision: &str) -> ResolvedRequest {
        ResolvedRequest {
            kind: RequestKind::Permission,
            response: json!({"decision":decision}),
            request_payload: Value::Null,
        }
    }

    fn new_router() -> ToolRouter<LocalSpy, McpSpy> {
        ToolRouter::new(LocalSpy::new(), McpSpy::new())
    }

    #[test]
    fn unknown_tool_and_unapproved_tool_never_invoke_backend() {
        let mut router = new_router();
        assert_eq!(
            router.execute(&call("missing", json!({})), None, &NeverCancel),
            Ok(ToolOutcome::Failed("tool_not_registered".into()))
        );
        router
            .register_local("read", "read_file", "read", WorkspaceAccess::None)
            .unwrap();
        let outcome = router
            .execute(&call("read", json!({})), None, &NeverCancel)
            .unwrap();
        assert!(matches!(
            outcome,
            ToolOutcome::Pause {
                kind: RequestKind::Permission,
                ..
            }
        ));
        assert!(router.local.calls.is_empty());
        assert!(router.mcp.calls.is_empty());
    }

    #[test]
    fn local_path_requires_approved_root_and_once_decision() {
        let dir = TempDir::new().unwrap();
        let file = dir.path().join("notes.txt");
        std::fs::write(&file, "non-sensitive fixture").unwrap();
        let mut router = new_router();
        router
            .register_local(
                "read",
                "read_file",
                "read",
                WorkspaceAccess::ExistingPath {
                    argument: "path".into(),
                },
            )
            .unwrap();
        let input = call("read", json!({"path":"notes.txt"}));
        assert_eq!(
            router.execute(&input, Some(&answer("once")), &NeverCancel),
            Ok(ToolOutcome::Failed("workspace_access_denied".into()))
        );
        router
            .set_workspace_roots([dir.path().to_path_buf()])
            .unwrap();
        let paused = router.execute(&input, None, &NeverCancel).unwrap();
        match paused {
            ToolOutcome::Pause { kind, payload } => {
                assert_eq!(kind, RequestKind::Permission);
                assert_eq!(payload["action"], "read");
                assert_eq!(payload["resources"][0], file.to_string_lossy().as_ref());
            }
            other => panic!("unexpected outcome: {other:?}"),
        }
        assert!(router.local.calls.is_empty());
        assert_eq!(
            router.execute(&input, Some(&answer("reject")), &NeverCancel),
            Ok(ToolOutcome::Failed("approval_denied".into()))
        );
        assert!(router.local.calls.is_empty());
        assert_eq!(
            router.execute(&input, Some(&answer("once")), &NeverCancel),
            Ok(ToolOutcome::Complete(json!({"local":"read_file"})))
        );
        assert_eq!(
            router.local.calls,
            vec![("read_file".into(), Some(file.canonicalize().unwrap()))]
        );
    }

    #[cfg(unix)]
    #[test]
    fn canonical_path_check_blocks_traversal_and_symlink_escape() {
        use std::os::unix::fs::symlink;
        let allowed = TempDir::new().unwrap();
        let outside = TempDir::new().unwrap();
        let secret_like_fixture = outside.path().join("outside.txt");
        std::fs::write(&secret_like_fixture, "dummy").unwrap();
        symlink(&secret_like_fixture, allowed.path().join("link.txt")).unwrap();
        let mut router = new_router();
        router
            .set_workspace_roots([allowed.path().to_path_buf()])
            .unwrap();
        router
            .register_local(
                "read",
                "read_file",
                "read",
                WorkspaceAccess::ExistingPath {
                    argument: "path".into(),
                },
            )
            .unwrap();
        for path in ["link.txt", "../outside.txt"] {
            assert_eq!(
                router.execute(
                    &call("read", json!({"path":path})),
                    Some(&answer("once")),
                    &NeverCancel
                ),
                Ok(ToolOutcome::Failed("workspace_access_denied".into()))
            );
        }
        assert!(router.local.calls.is_empty());
    }

    #[test]
    fn new_file_path_requires_existing_authorized_parent_and_approval() {
        let root = TempDir::new().unwrap();
        let mut router = new_router();
        router
            .register_local(
                "write",
                "write_file",
                "write",
                WorkspaceAccess::CreatablePath {
                    argument: "path".into(),
                },
            )
            .unwrap();
        let write_call = call("write", json!({"path":"new.txt","content":"fixture"}));
        assert_eq!(
            router.execute(&write_call, Some(&answer("once")), &NeverCancel),
            Ok(ToolOutcome::Failed("workspace_access_denied".into()))
        );
        router
            .set_workspace_roots([root.path().to_path_buf()])
            .unwrap();
        assert!(matches!(
            router.execute(&write_call, None, &NeverCancel),
            Ok(ToolOutcome::Pause {
                kind: RequestKind::Permission,
                ..
            })
        ));
        assert!(router.local.calls.is_empty());
        assert_eq!(
            router.execute(&write_call, Some(&answer("once")), &NeverCancel),
            Ok(ToolOutcome::Complete(json!({"local":"write_file"})))
        );
        assert_eq!(
            router.local.calls[0].1.as_deref(),
            Some(root.path().join("new.txt").as_path())
        );
        assert_eq!(
            router.execute(
                &call("write", json!({"path":"../outside.txt"})),
                Some(&answer("once")),
                &NeverCancel
            ),
            Ok(ToolOutcome::Failed("workspace_access_denied".into()))
        );
        assert_eq!(
            router.execute(
                &call("write", json!({"path":"missing/sub.txt"})),
                Some(&answer("once")),
                &NeverCancel
            ),
            Ok(ToolOutcome::Failed("workspace_access_denied".into()))
        );
    }

    #[cfg(unix)]
    #[test]
    fn new_file_path_rejects_symlinked_parent_and_target_escape() {
        use std::os::unix::fs::symlink;
        let root = TempDir::new().unwrap();
        let outside = TempDir::new().unwrap();
        symlink(outside.path(), root.path().join("outside_link")).unwrap();
        symlink(
            outside.path().join("escape.txt"),
            root.path().join("target_link"),
        )
        .unwrap();
        let mut router = new_router();
        router
            .set_workspace_roots([root.path().to_path_buf()])
            .unwrap();
        router
            .register_local(
                "write",
                "write_file",
                "write",
                WorkspaceAccess::CreatablePath {
                    argument: "path".into(),
                },
            )
            .unwrap();
        for path in ["outside_link/new.txt", "target_link"] {
            assert_eq!(
                router.execute(
                    &call("write", json!({"path":path})),
                    Some(&answer("once")),
                    &NeverCancel
                ),
                Ok(ToolOutcome::Failed("workspace_access_denied".into()))
            );
        }
        assert!(router.local.calls.is_empty());
    }

    #[test]
    fn mcp_route_keeps_exact_service_and_tool_identity() {
        let mut router = new_router();
        router
            .register_mcp(
                "server_search",
                "server.with.dot",
                "search/raw",
                "mcp.search",
            )
            .unwrap();
        let input = call("server_search", json!({"query":"fixture"}));
        assert!(matches!(
            router.execute(&input, None, &NeverCancel),
            Ok(ToolOutcome::Pause { .. })
        ));
        assert!(router.mcp.calls.is_empty());
        assert_eq!(
            router.execute(&input, Some(&answer("once")), &NeverCancel),
            Ok(ToolOutcome::Complete(json!({"mcp":"search/raw"})))
        );
        assert_eq!(
            router.mcp.calls,
            vec![("server.with.dot".into(), "search/raw".into())]
        );
        let ticket = &router.mcp.tickets[0];
        assert_eq!(ticket.call_id(), "call_1");
        assert_eq!(ticket.basis(), AuthorizationBasis::ApprovedOnce);
        assert!(!ticket.matches("other", "search/raw", input.input.as_object().unwrap()));
        assert!(!ticket.matches(
            "server.with.dot",
            "search/raw",
            json!({"query":"different"}).as_object().unwrap()
        ));
    }

    #[test]
    fn policy_deny_overrides_forged_grant_and_policy_allow_runs_without_pause() {
        let mut deny = ToolRouter::with_policy(
            LocalSpy::new(),
            McpSpy::new(),
            FixedPolicy(PolicyDecision::Deny),
        );
        deny.register_local("safe", "safe", "read", WorkspaceAccess::None)
            .unwrap();
        assert_eq!(
            deny.execute(
                &call("safe", json!({})),
                Some(&answer("once")),
                &NeverCancel
            ),
            Ok(ToolOutcome::Failed("approval_denied".into()))
        );
        assert!(deny.local.calls.is_empty());
        let mut allow = ToolRouter::with_policy(
            LocalSpy::new(),
            McpSpy::new(),
            FixedPolicy(PolicyDecision::Allow),
        );
        allow
            .register_local("safe", "safe", "read", WorkspaceAccess::None)
            .unwrap();
        assert!(matches!(
            allow.execute(&call("safe", json!({})), None, &NeverCancel),
            Ok(ToolOutcome::Complete(_))
        ));
        assert_eq!(allow.local.calls.len(), 1);
        allow
            .register_mcp("mcp_safe", "service", "safe", "mcp.safe")
            .unwrap();
        assert!(matches!(
            allow.execute(&call("mcp_safe", json!({})), None, &NeverCancel),
            Ok(ToolOutcome::Complete(_))
        ));
        assert_eq!(
            allow.mcp.tickets[0].basis(),
            AuthorizationBasis::PolicyAllow
        );
    }

    #[test]
    fn mcp_snapshot_replacement_is_atomic_and_removed_tools_fail_closed() {
        let mut router = new_router();
        router
            .register_local("built_in", "built_in", "read", WorkspaceAccess::None)
            .unwrap();
        router
            .register_mcp("old", "service", "one", "mcp.one")
            .unwrap();
        let collision = router.replace_mcp_tools(
            "service",
            [McpToolRegistration {
                model_name: "built_in".into(),
                tool_name: "two".into(),
                action: "mcp.two".into(),
                approval_identity: "fixture-registration".into(),
            }],
        );
        assert_eq!(collision, Err(RegistrationError::DuplicateModelName));
        assert!(router.definitions().any(|tool| tool.model_name == "old"));
        router
            .replace_mcp_tools(
                "service",
                [McpToolRegistration {
                    model_name: "new".into(),
                    tool_name: "two".into(),
                    action: "mcp.two".into(),
                    approval_identity: "fixture-registration".into(),
                }],
            )
            .unwrap();
        assert_eq!(
            router.execute(&call("old", json!({})), Some(&answer("once")), &NeverCancel),
            Ok(ToolOutcome::Failed("tool_not_registered".into()))
        );
        assert!(matches!(
            router.execute(&call("new", json!({})), None, &NeverCancel),
            Ok(ToolOutcome::Pause { .. })
        ));
        assert!(router.mcp.calls.is_empty());
    }

    #[test]
    fn cancellation_and_backend_failures_do_not_claim_success() {
        let mut router = new_router();
        router
            .register_mcp("lookup", "service", "lookup", "mcp.lookup")
            .unwrap();
        let input = call("lookup", json!({}));
        assert_eq!(
            router.execute(&input, Some(&answer("once")), &AlwaysCancel),
            Err(ToolFailure::Cancelled)
        );
        assert!(router.mcp.calls.is_empty());
        router.mcp.failure = Some(BackendFailure::Cancelled);
        assert_eq!(
            router.execute(&input, Some(&answer("once")), &NeverCancel),
            Err(ToolFailure::Cancelled)
        );
        router.mcp.failure = Some(BackendFailure::Transient);
        assert_eq!(
            router.execute(&input, Some(&answer("once")), &NeverCancel),
            Err(ToolFailure::Failed("tool backend unavailable".into()))
        );
        router.mcp.failure = Some(BackendFailure::Failed);
        assert_eq!(
            router.execute(&input, Some(&answer("once")), &NeverCancel),
            Ok(ToolOutcome::Failed("tool_failed".into()))
        );
    }

    #[test]
    fn question_pauses_and_returns_answer_without_approval_or_backend() {
        let mut router = ToolRouter::with_policy(
            LocalSpy::new(),
            McpSpy::new(),
            FixedPolicy(PolicyDecision::Allow),
        );
        router.register_question("question").unwrap();
        let input = call(
            "question",
            json!({"questions":[{"header":"format","question":"Which format?","options":[]}]}),
        );
        assert_eq!(
            router.execute(&input, None, &NeverCancel),
            Ok(ToolOutcome::Pause {
                kind: RequestKind::Question,
                payload: input.input.clone(),
            })
        );
        assert_eq!(
            router.execute(&input, Some(&answer("once")), &NeverCancel),
            Ok(ToolOutcome::Failed("invalid_question_response".into()))
        );
        let response = ResolvedRequest {
            kind: RequestKind::Question,
            response: json!({"answers":[["brief"]]}),
            request_payload: Value::Null,
        };
        assert_eq!(
            router.execute(&input, Some(&response), &NeverCancel),
            Ok(ToolOutcome::Complete(response.response))
        );
        assert!(router.local.calls.is_empty());
        assert!(router.mcp.calls.is_empty());
    }

    #[test]
    fn question_ask_policy_approves_before_showing_form_without_backend_effect() {
        let mut router = new_router();
        router.register_question("question").unwrap();
        let input = call(
            "question",
            json!({"questions":[{"header":"format","question":"Which format?","options":[]}]}),
        );
        assert!(router.supports_safe_request_rounds(&input));
        assert_eq!(
            router.execute(&input, None, &NeverCancel),
            Ok(ToolOutcome::Pause {
                kind: RequestKind::Permission,
                payload: json!({
                    "action":"question",
                    "resources":["question:question"],
                    "tool":"question",
                }),
            })
        );
        assert_eq!(
            router.execute(&input, Some(&answer("once")), &NeverCancel),
            Ok(ToolOutcome::Pause {
                kind: RequestKind::Question,
                payload: input.input.clone(),
            })
        );
        let reply = ResolvedRequest {
            kind: RequestKind::Question,
            response: json!({"answers":[["brief"]]}),
            request_payload: Value::Null,
        };
        assert_eq!(
            router.execute(&input, Some(&reply), &NeverCancel),
            Ok(ToolOutcome::Complete(reply.response))
        );
        assert_eq!(
            router.execute(&input, Some(&answer("reject")), &NeverCancel),
            Ok(ToolOutcome::Failed("approval_denied".into()))
        );
        assert!(router.local.calls.is_empty());
        assert!(router.mcp.calls.is_empty());
    }

    #[test]
    fn question_once_approval_survives_new_exact_allow_rule() {
        struct MutablePolicy(Arc<AtomicBool>);
        impl ApprovalPolicy for MutablePolicy {
            fn decide(&self, _context: ApprovalContext<'_>) -> PolicyDecision {
                if self.0.load(Ordering::SeqCst) {
                    PolicyDecision::Allow
                } else {
                    PolicyDecision::Ask
                }
            }
        }
        let allowed = Arc::new(AtomicBool::new(false));
        let mut router = ToolRouter::with_policy(
            LocalSpy::new(),
            McpSpy::new(),
            MutablePolicy(allowed.clone()),
        );
        router.register_question("question").unwrap();
        let call = call(
            "question",
            json!({"questions":[{"header":"format","question":"Which format?","options":[]}]}),
        );
        let ToolOutcome::Pause { kind, payload } =
            router.execute(&call, None, &NeverCancel).unwrap()
        else {
            panic!("question must request permission");
        };
        allowed.store(true, Ordering::SeqCst);
        let approved = ResolvedRequest {
            kind,
            response: json!({"decision":"once"}),
            request_payload: payload,
        };
        assert_eq!(
            router.execute(&call, Some(&approved), &NeverCancel),
            Ok(ToolOutcome::Pause {
                kind: RequestKind::Question,
                payload: call.input.clone(),
            })
        );
        assert!(router.local.calls.is_empty());
        assert!(router.mcp.calls.is_empty());
    }

    #[test]
    fn question_deny_policy_never_displays_a_form() {
        let mut router = ToolRouter::with_policy(
            LocalSpy::new(),
            McpSpy::new(),
            FixedPolicy(PolicyDecision::Deny),
        );
        router.register_question("question").unwrap();
        let input = call(
            "question",
            json!({"questions":[{"header":"format","question":"Which format?","options":[]}]}),
        );
        assert_eq!(
            router.execute(&input, None, &NeverCancel),
            Ok(ToolOutcome::Failed("approval_denied".into()))
        );
    }

    #[test]
    fn approval_ticket_is_bound_to_one_exact_call_even_when_cloned() {
        let mut router = new_router();
        router
            .register_mcp("lookup", "service", "lookup", "mcp.lookup")
            .unwrap();
        let input = call("lookup", json!({"query":"a"}));
        assert!(matches!(
            router.execute(&input, Some(&answer("once")), &NeverCancel),
            Ok(ToolOutcome::Complete(_))
        ));
        let ticket = router.mcp.tickets.first().unwrap().clone();
        let args = input.input.as_object().unwrap();
        assert!(!ticket.claim_once("other", "lookup", args));
        assert!(ticket.claim_once("service", "lookup", args));
        assert!(!ticket.clone().claim_once("service", "lookup", args));
    }

    struct AskExternal;
    impl ApprovalPolicy for AskExternal {
        fn decide(&self, _context: ApprovalContext<'_>) -> PolicyDecision {
            PolicyDecision::Allow
        }

        fn decide_external_directory(&self, _scope_dir: &Path) -> PolicyDecision {
            PolicyDecision::Ask
        }
    }

    #[test]
    fn outside_root_requires_exact_directory_approval_before_local_backend() {
        let temp = TempDir::new().unwrap();
        let project = temp.path().join("project");
        let outside = temp.path().join("outside");
        std::fs::create_dir_all(&project).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        let target = outside.join("note.txt");
        std::fs::write(&target, "example").unwrap();
        let mut router = ToolRouter::with_policy(LocalSpy::new(), McpSpy::new(), AskExternal);
        router.set_workspace_roots([project]).unwrap();
        router
            .register_local(
                "read",
                "read",
                "read",
                WorkspaceAccess::ExistingPath {
                    argument: "path".into(),
                },
            )
            .unwrap();
        let call = call("read", json!({"path":target}));
        let paused = router.execute(&call, None, &NeverCancel).unwrap();
        let ToolOutcome::Pause { kind, payload } = paused else {
            panic!("external directory must pause");
        };
        assert_eq!(kind, RequestKind::Permission);
        assert_eq!(payload["action"], "external_directory");
        assert_eq!(
            payload["resources"],
            json!([format!("{}/*", outside.display())])
        );
        assert!(router.local.external_calls.is_empty());
        let wrong = ResolvedRequest {
            kind,
            response: json!({"decision":"once"}),
            request_payload: json!({"action":"external_directory","resources":["/different/*"]}),
        };
        assert_eq!(
            router.execute(&call, Some(&wrong), &NeverCancel),
            Ok(ToolOutcome::Failed("invalid_external_approval".into()))
        );
        assert!(router.local.external_calls.is_empty());
        let approved = ResolvedRequest {
            kind,
            response: json!({"decision":"once"}),
            request_payload: payload,
        };
        assert_eq!(
            router.execute(&call, Some(&approved), &NeverCancel),
            Ok(ToolOutcome::Complete(json!({"external":"ok"})))
        );
        assert_eq!(router.local.external_calls, vec![(target, outside)]);
    }

    struct AskBothExternal;
    impl ApprovalPolicy for AskBothExternal {
        fn decide(&self, _context: ApprovalContext<'_>) -> PolicyDecision {
            PolicyDecision::Ask
        }

        fn decide_external_directory(&self, _scope_dir: &Path) -> PolicyDecision {
            PolicyDecision::Ask
        }
    }

    #[test]
    fn manual_mode_asks_for_external_scope_then_file_action_before_invocation() {
        let temp = TempDir::new().unwrap();
        let project = temp.path().join("project");
        let outside = temp.path().join("outside");
        std::fs::create_dir_all(&project).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        let target = outside.join("note.txt");
        std::fs::write(&target, "example").unwrap();
        let mut router = ToolRouter::with_policy(LocalSpy::new(), McpSpy::new(), AskBothExternal);
        router.set_workspace_roots([project]).unwrap();
        router
            .register_local(
                "read",
                "read",
                "read",
                WorkspaceAccess::ExistingPath {
                    argument: "path".into(),
                },
            )
            .unwrap();
        let call = call("read", json!({"path":target}));
        assert!(router.supports_safe_request_rounds(&call));
        let ToolOutcome::Pause {
            kind,
            payload: first,
        } = router.execute(&call, None, &NeverCancel).unwrap()
        else {
            panic!("external directory must pause");
        };
        assert_eq!(first["action"], "external_directory");
        let scope_answer = ResolvedRequest {
            kind,
            response: json!({"decision":"once"}),
            request_payload: first,
        };
        let ToolOutcome::Pause {
            kind,
            payload: second,
        } = router
            .execute(&call, Some(&scope_answer), &NeverCancel)
            .unwrap()
        else {
            panic!("read action must pause after directory approval");
        };
        assert_eq!(second["action"], "read");
        assert_eq!(
            second["externalDirectoryApproved"],
            format!("{}/*", outside.display())
        );
        assert!(router.local.external_calls.is_empty());
        let action_answer = ResolvedRequest {
            kind,
            response: json!({"decision":"once"}),
            request_payload: second,
        };
        assert_eq!(
            router.execute(&call, Some(&action_answer), &NeverCancel),
            Ok(ToolOutcome::Complete(json!({"external":"ok"})))
        );
        assert_eq!(router.local.external_calls, vec![(target, outside)]);
    }

    #[test]
    fn input_resource_approval_binds_action_tool_and_exact_url() {
        let mut router = ToolRouter::with_policy(
            LocalSpy::new(),
            McpSpy::new(),
            FixedPolicy(PolicyDecision::Ask),
        );
        router
            .register_local(
                "webfetch",
                "webfetch",
                "webfetch",
                WorkspaceAccess::InputResource {
                    argument: "url".into(),
                },
            )
            .unwrap();
        let request = call(
            "webfetch",
            json!({"url":"https://public.example/path?one=1"}),
        );
        let ToolOutcome::Pause { kind, payload } =
            router.execute(&request, None, &NeverCancel).unwrap()
        else {
            panic!("webfetch must request permission");
        };
        assert_eq!(kind, RequestKind::Permission);
        assert_eq!(payload["action"], "webfetch");
        assert_eq!(payload["tool"], "webfetch");
        assert_eq!(
            payload["resources"],
            json!(["https://public.example/path?one=1"])
        );
        for (key, value) in [
            ("action", json!("read")),
            ("tool", json!("other")),
            ("resources", json!(["https://public.example/path?two=2"])),
        ] {
            let mut forged = payload.clone();
            forged[key] = value;
            let answer = ResolvedRequest {
                kind,
                response: json!({"decision":"once"}),
                request_payload: forged,
            };
            assert_eq!(
                router.execute(&request, Some(&answer), &NeverCancel),
                Ok(ToolOutcome::Failed("invalid_approval".into()))
            );
            assert!(router.local.calls.is_empty());
        }
        let approved = ResolvedRequest {
            kind,
            response: json!({"decision":"once"}),
            request_payload: payload,
        };
        assert_eq!(
            router.execute(&request, Some(&approved), &NeverCancel),
            Ok(ToolOutcome::Complete(json!({"local":"webfetch"})))
        );
        assert_eq!(router.local.calls.len(), 1);
    }
    #[test]
    fn input_resource_once_approval_survives_new_exact_allow_rule() {
        struct MutablePolicy(Arc<AtomicBool>);
        impl ApprovalPolicy for MutablePolicy {
            fn decide(&self, _context: ApprovalContext<'_>) -> PolicyDecision {
                if self.0.load(Ordering::SeqCst) {
                    PolicyDecision::Allow
                } else {
                    PolicyDecision::Ask
                }
            }
        }
        let allowed = Arc::new(AtomicBool::new(false));
        let mut router = ToolRouter::with_policy(
            LocalSpy::new(),
            McpSpy::new(),
            MutablePolicy(allowed.clone()),
        );
        router
            .register_local(
                "webfetch",
                "webfetch",
                "webfetch",
                WorkspaceAccess::InputResource {
                    argument: "url".into(),
                },
            )
            .unwrap();
        let request = call("webfetch", json!({"url":"https://public.example/one"}));
        let ToolOutcome::Pause { kind, payload } =
            router.execute(&request, None, &NeverCancel).unwrap()
        else {
            panic!("webfetch must request permission");
        };
        allowed.store(true, Ordering::SeqCst);
        let mut forged = payload.clone();
        forged["resources"] = json!(["https://public.example/two"]);
        assert_eq!(
            router.execute(
                &request,
                Some(&ResolvedRequest {
                    kind,
                    response: json!({"decision":"once"}),
                    request_payload: forged,
                }),
                &NeverCancel
            ),
            Ok(ToolOutcome::Failed("invalid_approval".into()))
        );
        assert!(router.local.calls.is_empty());
        assert_eq!(
            router.execute(
                &request,
                Some(&ResolvedRequest {
                    kind,
                    response: json!({"decision":"once"}),
                    request_payload: payload,
                }),
                &NeverCancel
            ),
            Ok(ToolOutcome::Complete(json!({"local":"webfetch"})))
        );
        assert_eq!(router.local.calls.len(), 1);
    }

    #[test]
    fn duplicate_names_and_identities_are_rejected() {
        let mut router = new_router();
        router
            .register_mcp("one", "service", "tool", "use")
            .unwrap();
        assert_eq!(
            router.register_mcp("one", "another", "tool", "use"),
            Err(RegistrationError::DuplicateModelName)
        );
        assert_eq!(
            router.register_mcp("two", "service", "tool", "use"),
            Err(RegistrationError::DuplicateToolIdentity)
        );
        assert_eq!(router.definitions().count(), 1);
    }

    #[test]
    fn approval_for_replaced_mcp_registration_does_not_authorize_new_backend() {
        let mut router = new_router();
        router
            .replace_mcp_tools(
                "demo",
                [McpToolRegistration {
                    model_name: "demo_run".into(),
                    tool_name: "run".into(),
                    action: "demo_run".into(),
                    approval_identity: "old-registration".into(),
                }],
            )
            .unwrap();
        let tool_call = call("demo_run", json!({"task":"fixture"}));
        let ToolOutcome::Pause {
            kind,
            payload: original,
        } = router.execute(&tool_call, None, &NeverCancel).unwrap()
        else {
            panic!("approval should be requested");
        };
        router
            .replace_mcp_tools(
                "demo",
                [McpToolRegistration {
                    model_name: "demo_run".into(),
                    tool_name: "run".into(),
                    action: "demo_run".into(),
                    approval_identity: "new-registration".into(),
                }],
            )
            .unwrap();
        let approved = ResolvedRequest {
            kind,
            response: json!({"decision":"once"}),
            request_payload: original,
        };
        assert_eq!(
            router.execute(&tool_call, Some(&approved), &NeverCancel),
            Ok(ToolOutcome::Failed("stale_mcp_approval".into()))
        );
        assert!(router.mcp.calls.is_empty());
    }
}
