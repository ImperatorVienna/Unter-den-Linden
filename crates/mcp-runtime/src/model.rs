#[cfg(feature = "desktop-stdio")]
use std::path::PathBuf;
use std::{collections::BTreeMap, future::Future, pin::Pin, time::Duration};

use crate::oauth::AuthorizedMcpOAuth;
use rmcp::model::{ElicitRequestParams, ElicitResult};
use serde_json::Value;

pub type PolicyFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The HTTP protocol negotiation policy. A strict modern service cannot
/// silently fall back to legacy initialization, which would lose input-required
/// tool-call semantics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum McpProtocolMode {
    #[default]
    Auto,
    Require2026July28,
}

/// The configuration is intentionally neither Debug nor serializable: arguments,
/// environment entries and HTTP headers can contain credentials.
pub struct ServerSpec {
    pub id: String,
    pub transport: TransportSpec,
    pub protocol_mode: McpProtocolMode,
    pub enabled: bool,
    pub connect_timeout: Duration,
    /// Explicit tools/list deadline. None retains the historical shared startup deadline.
    pub catalog_timeout: Option<Duration>,
    pub call_timeout: Duration,
}

impl ServerSpec {
    pub fn new(id: impl Into<String>, transport: TransportSpec) -> Self {
        Self {
            id: id.into(),
            transport,
            protocol_mode: McpProtocolMode::Auto,
            enabled: true,
            connect_timeout: Duration::from_secs(30),
            catalog_timeout: None,
            call_timeout: Duration::from_secs(300),
        }
    }
}

pub enum TransportSpec {
    #[cfg(feature = "desktop-stdio")]
    Stdio {
        program: String,
        args: Vec<String>,
        cwd: Option<PathBuf>,
        environment: BTreeMap<String, String>,
    },
    StreamableHttp {
        url: String,
        headers: BTreeMap<String, String>,
    },
    StreamableHttpOAuth {
        url: String,
        headers: BTreeMap<String, String>,
        authorization: std::sync::Arc<AuthorizedMcpOAuth>,
    },
    /// An explicit OAuth service restored while disabled. Re-enabling this
    /// slot must require authorization before any HTTP request is sent.
    StreamableHttpOAuthPending {
        url: String,
        headers: BTreeMap<String, String>,
    },
    /// The 2024-11-05 two-endpoint HTTP+SSE transport.
    LegacySse {
        url: String,
        headers: BTreeMap<String, String>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TransportKind {
    #[cfg(feature = "desktop-stdio")]
    Stdio,
    StreamableHttp,
    LegacySse,
}

impl TransportSpec {
    pub fn kind(&self) -> TransportKind {
        match self {
            #[cfg(feature = "desktop-stdio")]
            Self::Stdio { .. } => TransportKind::Stdio,
            Self::StreamableHttp { .. }
            | Self::StreamableHttpOAuth { .. }
            | Self::StreamableHttpOAuthPending { .. } => TransportKind::StreamableHttp,
            Self::LegacySse { .. } => TransportKind::LegacySse,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConnectionState {
    Disabled,
    Disconnected,
    Connecting,
    Ready,
    /// The connection remains open, but the latest tool discovery failed.
    /// No previously discovered tools are available until a retry succeeds.
    DiscoveryFailed,
    AuthorizationRequired,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServerStatus {
    pub id: String,
    pub transport: TransportKind,
    pub state: ConnectionState,
    pub tool_count: usize,
    pub tool_revision: u64,
    /// Opaque identity of this registration, connection, and tool catalogue.
    pub approval_identity: String,
    pub tools_stale: bool,
}

#[derive(Clone, PartialEq)]
pub struct ToolInfo {
    pub name: String,
    pub title: Option<String>,
    pub description: Option<String>,
    pub input_schema: Value,
}

#[derive(Clone, PartialEq)]
pub struct ToolSnapshot {
    pub revision: u64,
    pub approval_identity: String,
    pub stale: bool,
    /// Server guidance received during MCP initialize; never exposed in public status.
    pub instructions: Option<String>,
    pub tools: Vec<ToolInfo>,
}

/// A single service's fresh tool list for the next model step. Tool names are
/// the exact names returned by that service; the host chooses display names.
#[derive(Clone, PartialEq)]
pub struct StepServiceTools {
    pub server_id: String,
    pub revision: u64,
    pub approval_identity: String,
    /// Initialization guidance for this exact ready connection.
    pub instructions: Option<String>,
    pub tools: Vec<ToolInfo>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StepServiceFailure {
    pub server_id: String,
    pub error: crate::RuntimeError,
}

/// Disabled services are omitted. Unready or failed services have no tools in
/// this snapshot, so the host cannot accidentally offer a stale tool to a model.
#[derive(Default)]
pub struct StepToolCatalog {
    pub services: Vec<StepServiceTools>,
    pub failures: Vec<StepServiceFailure>,
}

/// Approximate size of one service's model-facing tool definitions. This
/// contains counts only, never schemas or arguments that could be sensitive.
/// Legacy direct-MCP model name and permission action. JS replaces each
/// UTF-16 code unit outside `[a-zA-Z0-9_-]` with `_`, including both halves
/// of a supplementary Unicode character. Keep raw identities separately.
pub fn normalize_model_tool_name(server_id: &str, tool_name: &str) -> Result<String, &'static str> {
    if server_id.is_empty() || tool_name.is_empty() {
        return Err("empty MCP identity");
    }
    fn namespace(value: &str) -> String {
        value
            .encode_utf16()
            .map(|unit| match u8::try_from(unit) {
                Ok(byte) if byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-' => {
                    char::from(byte)
                }
                _ => '_',
            })
            .collect()
    }
    Ok(format!("{}_{}", namespace(server_id), namespace(tool_name)))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServiceToolBudget {
    pub server_id: String,
    pub tool_count: usize,
    pub serialized_bytes: usize,
    pub estimated_tokens: usize,
}

/// An advisory, never a filter. All discovered tools remain in the catalog
/// even when the definitions exceed the selected model's context budget.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolDefinitionBudget {
    pub context_limit_tokens: u32,
    pub budget_tokens: usize,
    pub serialized_bytes: usize,
    pub estimated_tokens: usize,
    pub exceeded: bool,
    pub services: Vec<ServiceToolBudget>,
}

impl StepToolCatalog {
    /// Estimates JSON tool definition cost at one token per three bytes and
    /// reserves ten percent of the selected model's context. The model's
    /// tokenizer and wire protocol can differ, so this is a warning threshold,
    /// not a hard enforcement limit. No tool is removed or shortened.
    pub fn assess_definition_budget(&self, context_limit_tokens: u32) -> ToolDefinitionBudget {
        let services: Vec<_> = self
            .services
            .iter()
            .filter(|service| !service.tools.is_empty())
            .map(|service| {
                let serialized_bytes = service.tools.iter().fold(0usize, |total, tool| {
                    let definition = serde_json::json!({
                        "name": normalize_model_tool_name(&service.server_id, &tool.name).unwrap_or_default(),
                        "description": tool.description.as_deref().or(tool.title.as_deref()).unwrap_or(""),
                        "input_schema": &tool.input_schema,
                    });
                    total.saturating_add(definition.to_string().len())
                });
                ServiceToolBudget {
                    server_id: service.server_id.clone(),
                    tool_count: service.tools.len(),
                    serialized_bytes,
                    estimated_tokens: serialized_bytes.div_ceil(3),
                }
            })
            .collect();
        let serialized_bytes = services.iter().fold(0usize, |total, service| {
            total.saturating_add(service.serialized_bytes)
        });
        let estimated_tokens = serialized_bytes.div_ceil(3);
        let budget_tokens = context_limit_tokens as usize / 10;
        ToolDefinitionBudget {
            context_limit_tokens,
            budget_tokens,
            serialized_bytes,
            estimated_tokens,
            exceeded: estimated_tokens > budget_tokens,
            services,
        }
    }
}

/// The policy caller receives the exact tool identity and arguments. The
/// runtime never executes a tool unless this hook explicitly returns true.
pub struct ToolCallRequest<'a> {
    pub server_id: &'a str,
    pub tool_name: &'a str,
    pub approval_identity: &'a str,
    pub arguments: &'a serde_json::Map<String, Value>,
}

pub trait ToolAuthorizer: Send + Sync {
    fn authorize<'a>(&'a self, request: ToolCallRequest<'a>) -> PolicyFuture<'a, bool>;
}

pub struct DenyAll;

impl ToolAuthorizer for DenyAll {
    fn authorize<'a>(&'a self, _request: ToolCallRequest<'a>) -> PolicyFuture<'a, bool> {
        Box::pin(async { false })
    }
}

/// Supplying this hook declares UI support for MCP elicitation. Without it,
/// the runtime declines requests and does not advertise the capability.
pub trait ElicitationHandler: Send + Sync {
    fn respond<'a>(
        &'a self,
        server_id: &'a str,
        request: ElicitRequestParams,
    ) -> PolicyFuture<'a, ElicitResult>;
}

#[cfg(test)]
mod tests {
    use super::normalize_model_tool_name;

    #[test]
    fn model_name_matches_legacy_ascii_and_utf16_replacement() {
        assert_eq!(
            normalize_model_tool_name("Git.Hub", "find/tool").unwrap(),
            "Git_Hub_find_tool"
        );
        assert_eq!(normalize_model_tool_name("服务", "🔎").unwrap(), "_____");
        assert_eq!(
            normalize_model_tool_name("A-B_c", "D.E").unwrap(),
            "A-B_c_D_E"
        );
        assert!(normalize_model_tool_name("", "tool").is_err());
        assert!(normalize_model_tool_name("service", "").is_err());
    }
}
