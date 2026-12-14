//! Session-scoped local tool composition for the host.
//!
//! `chat_tool_router` exposes account memory, webfetch and question tools; the host may add
//! skill lookup when it supplies a signed-in account's skill root.
//! The desktop variant adds file tools rooted in directories already granted to this session. The
//! host must pass the signed-in account's own memory configuration directory;
//! no user-supplied request field may select another account's directory.

use crate::{question, webfetch_tool};
use linden_feature_memory::{
    self as memory, MemoryToolBackend, TOOL_DELETE, TOOL_LOOKUP, TOOL_SAVE, TOOL_UPDATE,
};
use linden_protocol::ToolDefinition as ModelToolDefinition;
use linden_tool_api::Cancellation;
use linden_tool_router::{
    ApprovalPolicy, BackendFailure, InvocationTicket, LocalBackend, McpBackend, RegistrationError,
    ToolRouter, WorkspaceAccess,
};
use serde_json::{json, Map, Value};
use std::path::{Path, PathBuf};
use std::sync::Arc;

const SKILL: &str = "skill";
#[cfg(feature = "desktop")]
const SHELL: &str = "shell";

pub type SkillLookup =
    Arc<dyn Fn(&Map<String, Value>) -> Result<Value, BackendFailure> + Send + Sync>;

fn skill_definition() -> ModelToolDefinition {
    ModelToolDefinition {
        name: SKILL.into(),
        description: "List skills, or read one skill's instructions by ID. Check the list when a task may match a skill.".into(),
        input_schema: json!({"type":"object","properties":{"action":{"type":"string","enum":["list","read"]},"id":{"type":"string","description":"Skill ID when action is read"}},"required":["action"],"additionalProperties":false}),
    }
}

#[cfg(feature = "desktop")]
use linden_desktop_tools::{self as files, DesktopTools};

/// A deliberately inert MCP backend for the local router. MCP discovery and
/// invocation are attached separately by the host's dynamic MCP bridge.
pub struct NoMcp;

impl McpBackend for NoMcp {
    fn invoke(
        &mut self,
        _: &str,
        _: &str,
        _: &Map<String, Value>,
        _: &InvocationTicket,
        _: &dyn Cancellation,
    ) -> Result<Value, BackendFailure> {
        Err(BackendFailure::Denied)
    }
}

/// Tools every platform has: account memory, web fetch and, when the host
/// supplies a lookup, skills. Both local backends delegate to it.
struct CommonTools {
    memory: MemoryToolBackend,
    webfetch: webfetch_tool::WebFetchTool,
    skills: Option<SkillLookup>,
}

impl CommonTools {
    fn new(memory_directory: impl Into<PathBuf>, skills: Option<SkillLookup>) -> Self {
        Self {
            memory: MemoryToolBackend::new(memory_directory),
            webfetch: webfetch_tool::WebFetchTool::new(),
            skills,
        }
    }

    /// None when the tool is not one of the common tools.
    fn requires_attempt_guard(&self, tool_id: &str) -> Option<bool> {
        if tool_id == webfetch_tool::NAME {
            Some(true)
        } else if is_memory_tool(tool_id) {
            Some(self.memory.requires_attempt_guard(tool_id))
        } else {
            None
        }
    }

    /// None when the tool is not one of the common tools.
    fn invoke(
        &mut self,
        tool_id: &str,
        input: &Map<String, Value>,
        authorized_path: Option<&Path>,
        cancel: &dyn Cancellation,
    ) -> Option<Result<Value, BackendFailure>> {
        Some(if tool_id == SKILL {
            self.skills
                .as_ref()
                .ok_or(BackendFailure::Denied)
                .and_then(|lookup| lookup(input))
        } else if tool_id == webfetch_tool::NAME {
            self.webfetch.invoke(input, cancel)
        } else if is_memory_tool(tool_id) {
            self.memory.invoke(tool_id, input, authorized_path, cancel)
        } else {
            return None;
        })
    }
}

/// Register web fetch, question and (when present) skill after the
/// platform-specific tools, and append their model definitions in the same
/// order.
fn register_common_tail<L: LocalBackend, P: ApprovalPolicy>(
    router: &mut ToolRouter<L, NoMcp, P>,
    definitions: &mut Vec<ModelToolDefinition>,
    skills: bool,
) -> Result<(), RegistrationError> {
    webfetch_tool::register_tools(router)?;
    router.register_question(linden_tool_router::question::NAME)?;
    if skills {
        router.register_local(SKILL, SKILL, SKILL, WorkspaceAccess::None)?;
    }
    definitions.push(webfetch_tool::model_definition());
    definitions.push(question::model_definition());
    if skills {
        definitions.push(skill_definition());
    }
    Ok(())
}

/// The local backend available in a chat-only build. File tools are neither
/// registered nor linked in this feature graph.
pub struct ChatLocalTools(CommonTools);

impl ChatLocalTools {
    pub fn new(memory_directory: impl Into<PathBuf>) -> Self {
        Self(CommonTools::new(memory_directory, None))
    }
}

impl LocalBackend for ChatLocalTools {
    fn requires_attempt_guard(&self, tool_id: &str) -> bool {
        self.0.requires_attempt_guard(tool_id).unwrap_or(false)
    }

    fn invoke(
        &mut self,
        tool_id: &str,
        input: &Map<String, Value>,
        authorized_path: Option<&Path>,
        cancel: &dyn Cancellation,
    ) -> Result<Value, BackendFailure> {
        self.0
            .invoke(tool_id, input, authorized_path, cancel)
            .unwrap_or(Err(BackendFailure::Denied))
    }
}

pub type ChatToolRouter<P> = ToolRouter<ChatLocalTools, NoMcp, P>;
pub type ChatToolAssembly<P> = (ChatToolRouter<P>, Vec<ModelToolDefinition>);

/// Build the chat-only, session-scoped local router and its exact model schema
/// set; `skills` adds the skill tool. The host can pass both to
/// `ToolRuntime::from_router` and attach the dynamic MCP bridge independently.
pub fn chat_tool_router<P: ApprovalPolicy>(
    memory_directory: impl Into<PathBuf>,
    policy: P,
    skills: Option<SkillLookup>,
) -> Result<ChatToolAssembly<P>, RegistrationError> {
    let has_skills = skills.is_some();
    let local = ChatLocalTools(CommonTools::new(memory_directory, skills));
    let mut router = ToolRouter::with_policy(local, NoMcp, policy);
    memory::register_tools(&mut router)?;
    let mut definitions = memory::model_tool_definitions();
    register_common_tail(&mut router, &mut definitions, has_skills)?;
    Ok((router, definitions))
}

#[cfg(feature = "desktop")]
pub struct DesktopLocalTools {
    common: CommonTools,
    files: DesktopTools,
    shell: Option<files::shell::ShellRunner>,
}

#[cfg(feature = "desktop")]
impl LocalBackend for DesktopLocalTools {
    fn bound_command_approval(
        &self,
        tool_id: &str,
        input: &Map<String, Value>,
        root: &Path,
    ) -> Result<Value, BackendFailure> {
        if tool_id != SHELL {
            return Err(BackendFailure::Denied);
        }
        self.shell
            .as_ref()
            .ok_or(BackendFailure::Denied)?
            .model_approval_payload(input, root)
    }

    fn invoke_bound_command(
        &mut self,
        tool_id: &str,
        input: &Map<String, Value>,
        root: &Path,
        approved_payload: &Value,
        cancel: &dyn Cancellation,
    ) -> Result<Value, BackendFailure> {
        if tool_id != SHELL {
            return Err(BackendFailure::Denied);
        }
        self.shell
            .as_ref()
            .ok_or(BackendFailure::Denied)?
            .run_model_approved(input, root, approved_payload, cancel)
    }

    fn requires_attempt_guard(&self, tool_id: &str) -> bool {
        if tool_id == SHELL {
            true
        } else if let Some(guard) = self.common.requires_attempt_guard(tool_id) {
            guard
        } else {
            files::is_file_tool(tool_id) && self.files.requires_attempt_guard(tool_id)
        }
    }

    fn invoke(
        &mut self,
        tool_id: &str,
        input: &Map<String, Value>,
        authorized_path: Option<&Path>,
        cancel: &dyn Cancellation,
    ) -> Result<Value, BackendFailure> {
        if let Some(result) = self.common.invoke(tool_id, input, authorized_path, cancel) {
            result
        } else if files::is_file_tool(tool_id) {
            self.files.invoke(tool_id, input, authorized_path, cancel)
        } else {
            Err(BackendFailure::Denied)
        }
    }

    fn invoke_external(
        &mut self,
        tool_id: &str,
        input: &Map<String, Value>,
        authorized_path: &Path,
        scope_dir: &Path,
        cancel: &dyn Cancellation,
    ) -> Result<Value, BackendFailure> {
        if files::is_file_tool(tool_id) {
            self.files
                .invoke_external(tool_id, input, authorized_path, scope_dir, cancel)
        } else {
            Err(BackendFailure::Denied)
        }
    }
}

#[cfg(feature = "desktop")]
#[derive(Debug)]
pub enum DesktopAssemblyError {
    Workspace(std::io::Error),
    Registration(RegistrationError),
}

#[cfg(feature = "desktop")]
impl From<RegistrationError> for DesktopAssemblyError {
    fn from(error: RegistrationError) -> Self {
        Self::Registration(error)
    }
}

#[cfg(feature = "desktop")]
impl std::fmt::Display for DesktopAssemblyError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Workspace(error) => write!(formatter, "workspace: {error}"),
            Self::Registration(error) => write!(formatter, "registration: {error:?}"),
        }
    }
}

#[cfg(feature = "desktop")]
impl std::error::Error for DesktopAssemblyError {}

#[cfg(feature = "desktop")]
pub type DesktopToolRouter<P> = ToolRouter<DesktopLocalTools, NoMcp, P>;
#[cfg(feature = "desktop")]
pub type DesktopToolAssembly<P> = (DesktopToolRouter<P>, Vec<ModelToolDefinition>);

/// Build one desktop local router from the session's approved workspaces and
/// the signed-in account's memory directory. The same roots are installed in
/// ToolRouter's permission boundary and DesktopTools' capability handles.
/// No roots still exposes memory, while all file calls fail closed. Shell is
/// added only when the trusted host supplies a live lease for this session's
/// primary root; `skills` adds the skill tool.
#[cfg(feature = "desktop")]
pub fn desktop_tool_router<P: ApprovalPolicy>(
    memory_directory: impl Into<PathBuf>,
    workspace_roots: impl IntoIterator<Item = PathBuf>,
    policy: P,
    shell: Option<files::shell::ShellRunner>,
    skills: Option<SkillLookup>,
) -> Result<DesktopToolAssembly<P>, DesktopAssemblyError> {
    let has_skills = skills.is_some();
    let roots = workspace_roots.into_iter().collect::<Vec<_>>();
    let shell_root = shell
        .as_ref()
        .map(|runner| runner.lease().root_path().to_path_buf());
    if shell_root.is_some() && roots.first() != shell_root.as_ref() {
        return Err(RegistrationError::InvalidWorkspaceRoot.into());
    }
    let local = DesktopLocalTools {
        common: CommonTools::new(memory_directory, skills),
        files: DesktopTools::from_workspace_roots(roots.clone())
            .map_err(DesktopAssemblyError::Workspace)?,
        shell,
    };
    let mut router = ToolRouter::with_policy(local, NoMcp, policy);
    router.set_workspace_roots(roots)?;
    memory::register_tools(&mut router)?;
    files::register_tools(&mut router)?;
    let mut definitions = memory::model_tool_definitions();
    definitions.extend(files::model_tool_definitions());
    if let Some(root) = shell_root {
        router.register_local(SHELL, SHELL, SHELL, WorkspaceAccess::BoundCommand { root })?;
        definitions.push(files::shell::model_definition());
    }
    register_common_tail(&mut router, &mut definitions, has_skills)?;
    Ok((router, definitions))
}

fn is_memory_tool(tool_id: &str) -> bool {
    matches!(tool_id, TOOL_LOOKUP | TOOL_SAVE | TOOL_UPDATE | TOOL_DELETE)
}
