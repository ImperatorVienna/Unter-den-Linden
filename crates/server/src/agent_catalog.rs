//! Old-host agent discovery. A trusted startup snapshot supplies the
//! restricted folderless chat profile and exact client instruction files.
//! The host's explicit JSONC document is read on demand for live agent
//! settings; no other application directory is scanned.

use super::{ApiError, ServerState};
use axum::extract::{rejection::QueryRejection, Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use jsonc_parser::{parse_to_serde_value, ParseOptions};
use serde::Deserialize;
use serde_json::Value;
use std::path::Path as FilePath;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AgentQuery {
    #[serde(rename = "location[directory]")]
    directory: Option<String>,
}

fn requested_location(
    query: Result<Query<AgentQuery>, QueryRejection>,
) -> Result<String, ApiError> {
    let Query(query) = query.map_err(|_| ApiError::invalid("Invalid agent location"))?;
    match query.directory {
        Some(directory) if !directory.is_empty() && FilePath::new(&directory).is_absolute() => {
            Ok(directory)
        }
        Some(_) => Err(ApiError::invalid("Invalid agent location")),
        None => std::env::current_dir()
            .ok()
            .and_then(|directory| directory.to_str().map(str::to_owned))
            .ok_or_else(|| ApiError::unavailable_reason("Default agent location is unavailable")),
    }
}

fn executable_catalog(state: &ServerState) -> Result<&AgentCatalog, ApiError> {
    if !state.has_cloud_models() && state.local_model_service.is_none() {
        return Err(ApiError::unavailable_reason(
            "Agent discovery requires a configured model runtime",
        ));
    }
    state.agent_catalog.as_deref().ok_or_else(|| {
        ApiError::unavailable_reason(
            "Agent discovery requires executable agent prompts and permissions",
        )
    })
}

pub(super) async fn list(
    State(state): State<ServerState>,
    query: Result<Query<AgentQuery>, QueryRejection>,
) -> Result<Json<Value>, ApiError> {
    let location = requested_location(query)?;
    let catalog = executable_catalog(&state)?.live().map_err(|_| {
        ApiError::unavailable_reason("Agent configuration is invalid or unavailable")
    })?;
    Ok(Json(
        json!({"location":{"directory":location},"data":catalog.public_list()}),
    ))
}

pub(super) async fn get(
    State(state): State<ServerState>,
    Path(agent_id): Path<String>,
    query: Result<Query<AgentQuery>, QueryRejection>,
) -> Result<Json<Value>, ApiError> {
    let location = requested_location(query)?;
    let catalog = executable_catalog(&state)?.live().map_err(|_| {
        ApiError::unavailable_reason("Agent configuration is invalid or unavailable")
    })?;
    let agent = catalog.public_info(&agent_id).ok_or(ApiError {
        status: StatusCode::NOT_FOUND,
        tag: "AgentNotFoundError",
        message: "Agent not found",
        id: Some(agent_id),
    })?;
    Ok(Json(
        json!({"location":{"directory":location},"data":agent}),
    ))
}

use serde_json::{json, Map};
use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::fs::{self, OpenOptions};
use std::io::Read;
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Component, PathBuf};

const MAX_STARTUP_SNAPSHOT_BYTES: usize = 4 * 1024 * 1024;
const MAX_INSTRUCTION_FILES: usize = 32;
const MAX_INSTRUCTION_FILE_BYTES: u64 = 256 * 1024;
const MAX_TOTAL_INSTRUCTION_BYTES: usize = 512 * 1024;
const MAX_AGENT_DOCUMENT_BYTES: u64 = 1024 * 1024;
/// Plan mode was merged into Office mode on 2026-11-28
/// (`docs/conversation-files-design.zh-CN.md` §2.2); a `plan` entry left in an
/// older settings document is ignored rather than read as a custom agent.
const FORMER_BUILT_IN: &str = "plan";
/// The mode a conversation falls back to when its own mode no longer exists.
pub(crate) const DEFAULT_AGENT: &str = "chat";
const CHAT_DENIES: [&str; 6] = [
    "read",
    "glob",
    "grep",
    "edit",
    "shell",
    "external_directory",
];

/// Executable agent metadata from the explicit startup snapshot and, when
/// configured, the host-owned JSONC document. Provider credentials and
/// unrelated settings are not retained. Instructions come only from absolute
/// files named by the trusted startup snapshot.
#[derive(Clone)]
pub(super) struct AgentCatalog {
    entries: BTreeMap<String, CatalogAgent>,
    shared_instruction_paths: Vec<PathBuf>,
    config_directory: Option<PathBuf>,
    depth: u64,
}

#[derive(Clone)]
struct CatalogAgent {
    id: String,
    name: String,
    description: Option<String>,
    system: Option<String>,
    permissions: Value,
    mode: String,
    hidden: bool,
    steps: Option<u64>,
    model: Option<Value>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum AgentConfigError {
    TooLarge,
    InvalidJson,
    InvalidAgents,
    UnsupportedEngineering,
    UnsupportedChat,
    InvalidInstructions,
    InvalidDocument,
}

impl AgentConfigError {
    pub(super) const fn message(self) -> &'static str {
        match self {
            Self::TooLarge => "agent configuration is too large",
            Self::InvalidJson => "agent configuration is not valid JSON",
            Self::InvalidAgents => "agent configuration has invalid agents",
            Self::UnsupportedEngineering => "engineering agent configuration is unsupported",
            Self::UnsupportedChat => "chat agent configuration is unsupported",
            Self::InvalidInstructions => "client instructions are invalid or unavailable",
            Self::InvalidDocument => "agent settings document is invalid or unavailable",
        }
    }
}

impl fmt::Display for AgentConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.message())
    }
}

impl AgentCatalog {
    pub(super) fn parse_startup_snapshot(input: &str) -> Result<Self, AgentConfigError> {
        if input.len() > MAX_STARTUP_SNAPSHOT_BYTES {
            return Err(AgentConfigError::TooLarge);
        }
        let root: Value = serde_json::from_str(input).map_err(|_| AgentConfigError::InvalidJson)?;
        let root = root.as_object().ok_or(AgentConfigError::InvalidJson)?;
        read_explicit_instructions(root.get("instructions"))?;
        let shared_instruction_paths = root
            .get("instructions")
            .and_then(Value::as_array)
            .map(|paths| {
                paths
                    .iter()
                    .filter_map(Value::as_str)
                    .map(PathBuf::from)
                    .collect()
            })
            .unwrap_or_default();
        let agents = match root.get("agents") {
            Some(value) => value.as_object().ok_or(AgentConfigError::InvalidAgents)?,
            None => {
                return Ok(Self {
                    entries: default_entries(),
                    shared_instruction_paths,
                    config_directory: None,
                    depth: 1,
                });
            }
        };
        if let Some(engineering) = agents.get("engineering") {
            let engineering = engineering
                .as_object()
                .ok_or(AgentConfigError::UnsupportedEngineering)?;
            if !engineering.is_empty() {
                return Err(AgentConfigError::UnsupportedEngineering);
            }
        }
        let mut entries = default_entries();
        if let Some(chat) = agents.get("chat") {
            let chat = parse_chat(chat)?;
            entries.insert(chat.id.clone(), chat);
        }
        Ok(Self {
            entries,
            shared_instruction_paths,
            config_directory: None,
            depth: 1,
        })
    }

    /// The host explicitly supplies its own XDG config directory. Only
    /// that exact document is consulted; other applications are never scanned.
    pub(super) fn with_config_directory(
        mut self,
        directory: PathBuf,
    ) -> Result<Self, AgentConfigError> {
        if !directory.is_absolute()
            || directory
                .components()
                .any(|part| matches!(part, Component::ParentDir))
        {
            return Err(AgentConfigError::InvalidDocument);
        }
        self.config_directory = Some(directory);
        Ok(self)
    }

    pub(super) fn live(&self) -> Result<Self, AgentConfigError> {
        let mut current = self.clone();
        if let Some((_, document)) = self.document()? {
            // The result is a step-local snapshot. A config write cannot change
            // an active turn halfway through its tool policy or system prompt.
            current.apply_document(&document)?;
        }
        current.config_directory = None;
        Ok(current)
    }

    /// The host's startup settings without the live document: what a turn
    /// uses when the live document cannot be read.
    pub(super) fn startup(&self) -> Self {
        let mut current = self.clone();
        current.config_directory = None;
        current
    }

    pub(super) fn depth(&self) -> u64 {
        self.depth
    }

    pub(super) fn document(&self) -> Result<Option<(PathBuf, Value)>, AgentConfigError> {
        let Some(directory) = &self.config_directory else {
            return Ok(None);
        };
        if directory.exists()
            && fs::canonicalize(directory).map_err(|_| AgentConfigError::InvalidDocument)?
                != *directory
        {
            return Err(AgentConfigError::InvalidDocument);
        }
        let jsonc = directory.join("linden.jsonc");
        let json = directory.join("linden.json");
        let selected = if path_present(&jsonc)? {
            jsonc
        } else if path_present(&json)? {
            json
        } else {
            jsonc
        };
        if !path_present(&selected)? {
            return Ok(Some((selected, json!({}))));
        }
        let mut options = OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        let file = options
            .open(&selected)
            .map_err(|_| AgentConfigError::InvalidDocument)?;
        let metadata = file
            .metadata()
            .map_err(|_| AgentConfigError::InvalidDocument)?;
        if !metadata.is_file() || metadata.len() > MAX_AGENT_DOCUMENT_BYTES {
            return Err(AgentConfigError::InvalidDocument);
        }
        let mut bytes = Vec::new();
        file.take(MAX_AGENT_DOCUMENT_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| AgentConfigError::InvalidDocument)?;
        if bytes.len() as u64 > MAX_AGENT_DOCUMENT_BYTES {
            return Err(AgentConfigError::InvalidDocument);
        }
        let source = String::from_utf8(bytes).map_err(|_| AgentConfigError::InvalidDocument)?;
        let options = ParseOptions {
            allow_comments: true,
            allow_trailing_commas: true,
            allow_loose_object_property_names: false,
            allow_missing_commas: false,
            allow_single_quoted_strings: false,
            allow_hexadecimal_numbers: false,
            allow_unary_plus_numbers: false,
            allow_bare_decimal_point_numbers: false,
            allow_non_finite_numbers: false,
            allow_extended_string_escapes: false,
        };
        let value: Value = parse_to_serde_value(&source, &options)
            .map_err(|_| AgentConfigError::InvalidDocument)?;
        if !value.is_object() {
            return Err(AgentConfigError::InvalidDocument);
        }
        Ok(Some((selected, value)))
    }

    fn apply_document(&mut self, document: &Value) -> Result<(), AgentConfigError> {
        let root = document
            .as_object()
            .ok_or(AgentConfigError::InvalidDocument)?;
        if let Some(experimental) = root.get("experimental") {
            let experimental = experimental
                .as_object()
                .ok_or(AgentConfigError::InvalidDocument)?;
            if let Some(depth) = experimental.get("subagent_depth") {
                self.depth = depth
                    .as_u64()
                    .filter(|depth| *depth <= 32)
                    .ok_or(AgentConfigError::InvalidDocument)?;
            }
        }
        let Some(agents) = root.get("agents") else {
            return Ok(());
        };
        let agents = agents
            .as_object()
            .ok_or(AgentConfigError::InvalidDocument)?;
        if agents.len() > 100 {
            return Err(AgentConfigError::InvalidDocument);
        }
        for (id, value) in agents {
            let config = value.as_object().ok_or(AgentConfigError::InvalidDocument)?;
            if id == FORMER_BUILT_IN {
                continue;
            }
            if matches!(id.as_str(), "ask" | "chat" | "engineering" | "office") {
                if let Some(steps) = config.get("steps") {
                    let steps = steps
                        .as_u64()
                        .filter(|steps| *steps > 0 && *steps <= 1_000_000)
                        .ok_or(AgentConfigError::InvalidDocument)?;
                    if let Some(entry) = self.entries.get_mut(id) {
                        entry.steps = Some(steps)
                    }
                }
                continue;
            }
            if !valid_agent_id(id) {
                return Err(AgentConfigError::InvalidDocument);
            }
            if config
                .get("disabled")
                .is_some_and(|flag| flag.as_bool() == Some(true))
            {
                self.entries.remove(id);
                continue;
            }
            if config
                .get("disabled")
                .is_some_and(|flag| !flag.is_boolean())
            {
                return Err(AgentConfigError::InvalidDocument);
            }
            let mode = config
                .get("mode")
                .map(Value::as_str)
                .unwrap_or(Some("subagent"))
                .filter(|mode| matches!(*mode, "primary" | "subagent" | "all"))
                .ok_or(AgentConfigError::InvalidDocument)?;
            let hidden = config
                .get("hidden")
                .map(Value::as_bool)
                .unwrap_or(Some(false))
                .ok_or(AgentConfigError::InvalidDocument)?;
            let description = optional_text(config.get("description"), 20_000)?;
            let system = optional_text(config.get("system"), 100_000)?;
            let steps = config
                .get("steps")
                .map(|value| {
                    value
                        .as_u64()
                        .filter(|steps| *steps > 0 && *steps <= 1_000_000)
                        .ok_or(AgentConfigError::InvalidDocument)
                })
                .transpose()?;
            let permissions = match config.get("permissions") {
                Some(value) => validate_permissions(value)?,
                None => json!([]),
            };
            let model = match config.get("model") {
                Some(Value::String(model)) if !model.is_empty() && model.len() <= 256 => {
                    let (provider, id) =
                        model.split_once('/').unwrap_or(("linden", model.as_str()));
                    Some(json!({"providerID":provider,"id":id}))
                }
                Some(Value::Object(model)) => {
                    let provider = model
                        .get("providerID")
                        .and_then(Value::as_str)
                        .filter(|value| !value.is_empty() && value.len() <= 100)
                        .ok_or(AgentConfigError::InvalidDocument)?;
                    let id = model
                        .get("model")
                        .and_then(Value::as_str)
                        .filter(|value| !value.is_empty() && value.len() <= 256)
                        .ok_or(AgentConfigError::InvalidDocument)?;
                    Some(json!({"providerID":provider,"id":id}))
                }
                Some(_) => return Err(AgentConfigError::InvalidDocument),
                None => None,
            };
            self.entries.insert(
                id.clone(),
                CatalogAgent {
                    id: id.clone(),
                    name: agent_name(id),
                    description,
                    system,
                    permissions,
                    mode: mode.into(),
                    hidden,
                    steps,
                    model,
                },
            );
        }
        Ok(())
    }

    pub(super) fn system(&self, id: &str) -> Option<&str> {
        self.entries
            .get(id)
            .and_then(|entry| entry.system.as_deref())
    }

    /// Re-read only paths explicitly supplied by the trusted Linden host.
    /// Keep their order in the old engine's single `core/instructions` source.
    pub(super) fn instruction_sources(&self) -> Result<Vec<(String, Value)>, AgentConfigError> {
        let paths = self.shared_instruction_paths.clone();
        if paths.is_empty() {
            return Ok(Vec::new());
        }
        let values = Value::Array(
            paths
                .iter()
                .map(|path| Value::String(path.to_string_lossy().into_owned()))
                .collect(),
        );
        let content = read_explicit_instructions(Some(&values))?;
        let files = paths
            .into_iter()
            .zip(content)
            .map(|(path, content)| json!({"path": path.to_string_lossy(), "content": content}))
            .collect::<Vec<_>>();
        Ok(vec![("core/instructions".into(), Value::Array(files))])
    }

    pub(super) fn is_chat(&self, id: &str) -> bool {
        id == "chat" && self.entries.contains_key(id)
    }

    /// Chat and Ask bring their whole system prompt themselves and never
    /// inherit the generic coding instructions.
    pub(super) fn owns_system(&self, id: &str) -> bool {
        folderless_agent(Some(id)) && self.entries.contains_key(id)
    }

    /// The mode a conversation runs in: its own, or the default mode when
    /// its own no longer exists.
    pub(super) fn effective_agent(&self, agent: Option<String>) -> Option<String> {
        match agent {
            Some(agent) if !self.entries.contains_key(&agent) => Some(DEFAULT_AGENT.to_owned()),
            other => other,
        }
    }

    pub(super) fn public_info(&self, id: &str) -> Option<Value> {
        let agent = self.entries.get(id)?;
        let mut info = json!({
            "id":agent.id,
            "name":agent.name,
            "request":{"settings":{},"headers":{},"body":{}},
            "mode":agent.mode,
            "hidden":agent.hidden,
            "permissions":agent.permissions,
        });
        if let Some(description) = &agent.description {
            info["description"] = json!(description);
        }
        if let Some(system) = &agent.system {
            info["system"] = json!(system);
        }
        if let Some(steps) = agent.steps {
            info["steps"] = json!(steps);
        }
        if let Some(model) = &agent.model {
            info["model"] = model.clone();
        }
        Some(info)
    }

    /// Agents a session can hand work to (`subagent` or `all` mode, not hidden), with their descriptions.
    pub(super) fn subagents(&self) -> Vec<(String, Option<String>)> {
        self.entries
            .values()
            .filter(|agent| !agent.hidden && matches!(agent.mode.as_str(), "subagent" | "all"))
            .map(|agent| (agent.id.clone(), agent.description.clone()))
            .collect()
    }

    pub(super) fn public_list(&self) -> Vec<Value> {
        self.entries
            .keys()
            .filter_map(|id| self.public_info(id))
            .collect()
    }
}

/// Agents that never work in folders, even in a conversation that has them:
/// Chat (only the conversation folder) and Ask (no files at all).
pub(crate) fn folderless_agent(agent: Option<&str>) -> bool {
    matches!(agent, Some("chat" | "ask"))
}

fn default_entries() -> BTreeMap<String, CatalogAgent> {
    BTreeMap::from([
        ("ask".into(), default_ask()),
        ("chat".into(), default_chat()),
        ("engineering".into(), default_engineering()),
        ("explore".into(), default_explore()),
        ("general".into(), default_general()),
        ("office".into(), default_office()),
    ])
}

fn default_chat() -> CatalogAgent {
    CatalogAgent {
        id: "chat".into(),
        name: "Chat".into(),
        description: Some("Conversation without local coding tools.".into()),
        system: Some("You are in Chat mode. Answer conversational requests. You can find, read, create and change files in the conversation folder, such as tables, notes or documents the user asks for, but you cannot use other files on this computer or run commands. Ask for a mode change when a task needs other capabilities.".into()),
        permissions: json!([
            {"action":"question","resource":"*","effect":"allow"},
            {"action":"read","resource":"*","effect":"deny"},
            {"action":"glob","resource":"*","effect":"deny"},
            {"action":"grep","resource":"*","effect":"deny"},
            {"action":"edit","resource":"*","effect":"deny"},
            {"action":"shell","resource":"*","effect":"deny"},
            {"action":"external_directory","resource":"*","effect":"deny"}
        ]),
        mode: "primary".into(),
        hidden: false,
        steps: None,
        model: None,
    }
}

/// Ask mode: each question goes out alone, without the conversation's
/// earlier questions and answers, with webfetch as its only tool
/// (`docs/ask-mode.zh-CN.md`).
fn default_ask() -> CatalogAgent {
    CatalogAgent {
        id: "ask".into(),
        name: "Ask".into(),
        description: Some("One question at a time, without earlier context.".into()),
        system: Some("You are in Ask mode. Each request carries only the user's current question: earlier questions and answers in this conversation are not sent, and nothing is remembered between questions. Answer the question directly and concisely, in the user's language. When it is ambiguous, say which reading you answer instead of asking back. When the user gives a link, or the answer needs a page you know of, open it with webfetch. You cannot use files, run commands or ask the user questions; suggest Chat mode when the user wants a longer discussion that builds on earlier answers.".into()),
        permissions: json!([]),
        mode: "primary".into(),
        hidden: false,
        steps: None,
        model: None,
    }
}

fn default_general() -> CatalogAgent {
    CatalogAgent {
        id: "general".into(),
        name: "General".into(),
        description: Some("Delegate a focused task to a child session.".into()),
        system: None,
        permissions: json!([]),
        mode: "subagent".into(),
        hidden: false,
        steps: None,
        model: None,
    }
}

fn default_explore() -> CatalogAgent {
    CatalogAgent {
        id: "explore".into(),
        name: "Explore".into(),
        description: Some("Read-only exploration of the approved workspace.".into()),
        system: Some(
            "Explore the approved workspace without modifying files or running commands.".into(),
        ),
        permissions: json!([
            {"action":"write","resource":"*","effect":"deny"},
            {"action":"edit","resource":"*","effect":"deny"},
            {"action":"shell","resource":"*","effect":"deny"},
            {"action":"external_directory","resource":"*","effect":"deny"}
        ]),
        mode: "subagent".into(),
        hidden: false,
        steps: None,
        model: None,
    }
}

fn default_office() -> CatalogAgent {
    CatalogAgent {
        id: "office".into(),
        name: "Office".into(),
        description: Some("Work with documents and everyday office tasks.".into()),
        system: Some("You are in Office mode. Help with documents, plans and office tasks. In the working folders and the conversation folder, find files with glob and grep, read and write text files with read, write and edit, read documents with linden_document_read, and create, edit or convert Word, Excel and PowerPoint files with linden_document_create, linden_document_edit and linden_document_convert. Read a document before editing it. You cannot run commands or delegate work.".into()),
        permissions: json!([]),
        mode: "primary".into(),
        hidden: false,
        steps: None,
        model: None,
    }
}

fn default_engineering() -> CatalogAgent {
    CatalogAgent {
        id: "engineering".into(),
        name: "Engineering".into(),
        description: None,
        system: None,
        permissions: json!([]),
        mode: "primary".into(),
        hidden: false,
        steps: None,
        model: None,
    }
}

fn parse_chat(value: &Value) -> Result<CatalogAgent, AgentConfigError> {
    let config = value.as_object().ok_or(AgentConfigError::UnsupportedChat)?;
    for field in config.keys() {
        if !matches!(
            field.as_str(),
            "description" | "system" | "mode" | "permissions"
        ) {
            return Err(AgentConfigError::UnsupportedChat);
        }
    }
    if config.get("mode").and_then(Value::as_str) != Some("primary") {
        return Err(AgentConfigError::UnsupportedChat);
    }
    let system = nonempty_string(config, "system").ok_or(AgentConfigError::UnsupportedChat)?;
    let description = match config.get("description") {
        Some(value) => Some(
            value
                .as_str()
                .filter(|description| description.len() <= 20_000)
                .ok_or(AgentConfigError::UnsupportedChat)?
                .to_owned(),
        ),
        None => None,
    };
    let permissions = config
        .get("permissions")
        .and_then(Value::as_array)
        .ok_or(AgentConfigError::UnsupportedChat)?;
    if permissions.len() != CHAT_DENIES.len() + 1 {
        return Err(AgentConfigError::UnsupportedChat);
    }
    let mut actions = HashSet::new();
    for rule in permissions {
        let rule = rule.as_object().ok_or(AgentConfigError::UnsupportedChat)?;
        if rule.len() != 3 || rule.get("resource").and_then(Value::as_str) != Some("*") {
            return Err(AgentConfigError::UnsupportedChat);
        }
        let action = rule
            .get("action")
            .and_then(Value::as_str)
            .ok_or(AgentConfigError::UnsupportedChat)?;
        let expected_effect = if action == "question" {
            "allow"
        } else if CHAT_DENIES.contains(&action) {
            "deny"
        } else {
            return Err(AgentConfigError::UnsupportedChat);
        };
        if rule.get("effect").and_then(Value::as_str) != Some(expected_effect)
            || !actions.insert(action)
        {
            return Err(AgentConfigError::UnsupportedChat);
        }
    }
    if actions.len() != CHAT_DENIES.len() + 1 {
        return Err(AgentConfigError::UnsupportedChat);
    }
    Ok(CatalogAgent {
        id: "chat".into(),
        name: "Chat".into(),
        description,
        system: Some(system.to_owned()),
        permissions: Value::Array(permissions.clone()),
        mode: "primary".into(),
        hidden: false,
        steps: None,
        model: None,
    })
}

fn path_present(path: &FilePath) -> Result<bool, AgentConfigError> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(_) => Err(AgentConfigError::InvalidDocument),
    }
}

fn valid_agent_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 100
        && !matches!(id, "__proto__" | "constructor" | "prototype")
        && id
            .bytes()
            .all(|part| part.is_ascii_alphanumeric() || matches!(part, b'_' | b'-'))
}

fn agent_name(id: &str) -> String {
    let mut chars = id.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
        None => String::new(),
    }
}

fn optional_text(value: Option<&Value>, max: usize) -> Result<Option<String>, AgentConfigError> {
    value
        .map(|value| {
            value
                .as_str()
                .filter(|text| text.len() <= max)
                .map(str::to_owned)
                .ok_or(AgentConfigError::InvalidDocument)
        })
        .transpose()
}

fn validate_permissions(value: &Value) -> Result<Value, AgentConfigError> {
    let rules = value
        .as_array()
        .filter(|rules| rules.len() <= 200)
        .ok_or(AgentConfigError::InvalidDocument)?;
    for rule in rules {
        let rule = rule.as_object().ok_or(AgentConfigError::InvalidDocument)?;
        if rule.len() != 3
            || !rule
                .get("action")
                .and_then(Value::as_str)
                .is_some_and(|text| !text.trim().is_empty() && text.len() <= 200)
            || !rule
                .get("resource")
                .and_then(Value::as_str)
                .is_some_and(|text| !text.trim().is_empty() && text.len() <= 2000)
            || !matches!(
                rule.get("effect").and_then(Value::as_str),
                Some("ask" | "allow" | "deny")
            )
        {
            return Err(AgentConfigError::InvalidDocument);
        }
    }
    Ok(value.clone())
}

fn read_explicit_instructions(value: Option<&Value>) -> Result<Vec<String>, AgentConfigError> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    let paths = value
        .as_array()
        .ok_or(AgentConfigError::InvalidInstructions)?;
    if paths.len() > MAX_INSTRUCTION_FILES {
        return Err(AgentConfigError::InvalidInstructions);
    }
    let mut seen = HashSet::<PathBuf>::new();
    let mut result = Vec::with_capacity(paths.len());
    let mut total = 0_usize;
    for value in paths {
        let path = value
            .as_str()
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
            .ok_or(AgentConfigError::InvalidInstructions)?;
        if !path.is_absolute()
            || path
                .components()
                .any(|component| matches!(component, Component::ParentDir))
            || !seen.insert(path.clone())
            || fs::canonicalize(&path)
                .map_err(|_| AgentConfigError::InvalidInstructions)?
                .as_os_str()
                != path.as_os_str()
        {
            return Err(AgentConfigError::InvalidInstructions);
        }
        let mut options = OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        let file = options
            .open(&path)
            .map_err(|_| AgentConfigError::InvalidInstructions)?;
        let metadata = file
            .metadata()
            .map_err(|_| AgentConfigError::InvalidInstructions)?;
        if !metadata.is_file() || metadata.len() > MAX_INSTRUCTION_FILE_BYTES {
            return Err(AgentConfigError::InvalidInstructions);
        }
        let mut bytes = Vec::new();
        file.take(MAX_INSTRUCTION_FILE_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| AgentConfigError::InvalidInstructions)?;
        total = total.saturating_add(bytes.len());
        if bytes.len() as u64 > MAX_INSTRUCTION_FILE_BYTES || total > MAX_TOTAL_INSTRUCTION_BYTES {
            return Err(AgentConfigError::InvalidInstructions);
        }
        result.push(String::from_utf8(bytes).map_err(|_| AgentConfigError::InvalidInstructions)?);
    }
    Ok(result)
}

fn nonempty_string<'a>(value: &'a Map<String, Value>, field: &str) -> Option<&'a str> {
    value
        .get(field)
        .and_then(Value::as_str)
        .filter(|text| !text.trim().is_empty() && text.len() <= 100_000)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snapshot() -> Value {
        json!({
            "model":"linden/fixture",
            "providers":{"linden":{"settings":{"apiKey":"fake-secret-must-not-appear"}}},
            "agents":{"chat":{
                "description":"Folderless chat",
                "system":"Only answer conversational requests.",
                "mode":"primary",
                "permissions":[
                    {"action":"question","resource":"*","effect":"allow"},
                    {"action":"read","resource":"*","effect":"deny"},
                    {"action":"glob","resource":"*","effect":"deny"},
                    {"action":"grep","resource":"*","effect":"deny"},
                    {"action":"edit","resource":"*","effect":"deny"},
                    {"action":"shell","resource":"*","effect":"deny"},
                    {"action":"external_directory","resource":"*","effect":"deny"}
                ]
            }}
        })
    }

    #[test]
    fn strict_snapshot_extracts_executable_primary_agent_metadata() {
        let catalog = AgentCatalog::parse_startup_snapshot(&snapshot().to_string()).unwrap();
        assert_eq!(catalog.public_list().len(), 6);
        assert_eq!(
            catalog.system("chat"),
            Some("Only answer conversational requests.")
        );
        assert!(catalog.is_chat("chat"));
        assert_eq!(catalog.public_info("ask").unwrap()["mode"], "primary");
        assert!(catalog.owns_system("ask") && catalog.owns_system("chat"));
        assert!(!catalog.owns_system("office"));
        assert!(catalog.system("ask").unwrap().contains("Ask mode"));
        assert_eq!(
            catalog.public_info("engineering").unwrap()["mode"],
            "primary"
        );
        assert_eq!(catalog.public_info("office").unwrap()["mode"], "primary");
        // Plan mode was merged into Office mode.
        assert!(catalog.public_info("plan").is_none());
        assert!(catalog.system("office").unwrap().contains("text files"));
        assert_eq!(
            catalog.public_info("chat").unwrap()["permissions"]
                .as_array()
                .unwrap()
                .len(),
            7
        );
        assert!(!catalog
            .public_list()
            .iter()
            .map(Value::to_string)
            .collect::<String>()
            .contains("fake-secret-must-not-appear"));
    }

    #[test]
    fn unsafe_chat_rules_and_unhandled_engineering_overrides_are_rejected() {
        let mut source = snapshot();
        source["agents"]["chat"]["permissions"]
            .as_array_mut()
            .unwrap()
            .pop();
        assert_eq!(
            AgentCatalog::parse_startup_snapshot(&source.to_string()).err(),
            Some(AgentConfigError::UnsupportedChat)
        );
        let mut source = snapshot();
        source["agents"]["chat"]["permissions"][1]["effect"] = json!("allow");
        assert_eq!(
            AgentCatalog::parse_startup_snapshot(&source.to_string()).err(),
            Some(AgentConfigError::UnsupportedChat)
        );
        let mut source = snapshot();
        source["agents"]["chat"]["model"] = json!("unrecognized-model");
        assert_eq!(
            AgentCatalog::parse_startup_snapshot(&source.to_string()).err(),
            Some(AgentConfigError::UnsupportedChat)
        );
        let mut source = snapshot();
        source["agents"]["engineering"] = json!({"system":"ignored if allowed"});
        assert_eq!(
            AgentCatalog::parse_startup_snapshot(&source.to_string()).err(),
            Some(AgentConfigError::UnsupportedEngineering)
        );
    }

    #[test]
    fn explicit_instruction_file_is_validated_and_invalid_paths_fail_closed() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("instructions.md");
        fs::write(
            &path,
            "Use Mermaid for diagrams.
",
        )
        .unwrap();
        let mut source = snapshot();
        source["instructions"] = json!([path]);
        let catalog = AgentCatalog::parse_startup_snapshot(&source.to_string()).unwrap();
        assert_eq!(
            catalog.instruction_sources().unwrap()[0].1[0]["content"],
            "Use Mermaid for diagrams.\n"
        );
        assert!(!json!(catalog.public_list()).to_string().contains("Mermaid"));

        source["instructions"] = json!(["relative/instructions.md"]);
        assert_eq!(
            AgentCatalog::parse_startup_snapshot(&source.to_string()).err(),
            Some(AgentConfigError::InvalidInstructions)
        );
        source["instructions"] = json!([path, path]);
        assert_eq!(
            AgentCatalog::parse_startup_snapshot(&source.to_string()).err(),
            Some(AgentConfigError::InvalidInstructions)
        );
        source["instructions"] = json!([path]);
        fs::write(&path, "x".repeat(MAX_INSTRUCTION_FILE_BYTES as usize + 1)).unwrap();
        assert_eq!(
            AgentCatalog::parse_startup_snapshot(&source.to_string()).err(),
            Some(AgentConfigError::InvalidInstructions)
        );
    }

    #[cfg(unix)]
    #[test]
    fn explicit_instruction_symlink_is_rejected() {
        let temp = tempfile::tempdir().unwrap();
        let target = temp.path().join("target.md");
        let link = temp.path().join("instructions.md");
        fs::write(&target, "text").unwrap();
        std::os::unix::fs::symlink(&target, &link).unwrap();
        let mut source = snapshot();
        source["instructions"] = json!([link]);
        assert_eq!(
            AgentCatalog::parse_startup_snapshot(&source.to_string()).err(),
            Some(AgentConfigError::InvalidInstructions)
        );
    }
    #[test]
    fn explicit_document_hot_reload_applies_agent_settings_without_leaking_unrelated_fields() {
        let temp = tempfile::tempdir().unwrap();
        let directory = temp.path().join("config").join("linden");
        fs::create_dir_all(&directory).unwrap();
        let path = directory.join("linden.jsonc");
        let base = AgentCatalog::parse_startup_snapshot(&snapshot().to_string())
            .unwrap()
            .with_config_directory(directory)
            .unwrap();
        assert_eq!(base.live().unwrap().depth(), 1);
        fs::write(&path, r##"{
            // host preserves unrelated user config
            "experimental": {"subagent_depth": 0, "secret": "must-not-appear"},
            "agents": {
                "plan": {"steps": 5, "system": "ignored override"},
                "general": {"color":"#123456", "system":"AGENT_SETTINGS_NATIVE_OK", "mode":"subagent", "description":"Configured agent", "model":{"providerID":"linden","model":"linden-preview"}, "steps": 3, "permissions":[{"action":"shell","resource":"*","effect":"allow"}]},
                "reviewer": {"system":"REVIEWER_OK","mode":"subagent"}
            }
        }"##).unwrap();
        let current = base.live().unwrap();
        assert_eq!(current.depth(), 0);
        // A leftover entry of the former Plan mode is not read as an agent.
        assert!(current.public_info("plan").is_none());
        assert_eq!(current.system("general"), Some("AGENT_SETTINGS_NATIVE_OK"));
        assert_eq!(
            current.public_info("general").unwrap()["model"],
            json!({"providerID":"linden","id":"linden-preview"})
        );
        assert_eq!(
            current.public_info("reviewer").unwrap()["system"],
            "REVIEWER_OK"
        );
        assert!(!json!(current.public_list())
            .to_string()
            .contains("must-not-appear"));
        fs::write(&path, r#"{"experimental":{"subagent_depth":1},"agents":{"general":{"disabled":true},"checker":{"system":"CHECKER_OK","mode":"subagent"}}}"#).unwrap();
        let updated = base.live().unwrap();
        assert_eq!(updated.depth(), 1);
        assert!(updated.public_info("general").is_none());
        assert!(updated.public_info("reviewer").is_none());
        assert_eq!(updated.system("checker"), Some("CHECKER_OK"));
        assert!(updated.public_info("plan").is_none());
    }

    #[test]
    fn instruction_sources_keep_ordered_paths_and_refresh_text() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("instructions.md");
        fs::write(&path, "FIRST").unwrap();
        let mut source = snapshot();
        source["instructions"] = json!([path]);
        let catalog = AgentCatalog::parse_startup_snapshot(&source.to_string()).unwrap();
        assert_eq!(
            catalog.instruction_sources().unwrap(),
            [(
                "core/instructions".into(),
                json!([{"path":path,"content":"FIRST"}])
            )]
        );
        fs::write(&path, "SECOND").unwrap();
        assert_eq!(
            catalog.instruction_sources().unwrap(),
            [(
                "core/instructions".into(),
                json!([{"path":path,"content":"SECOND"}])
            )]
        );
    }

    #[cfg(unix)]
    #[test]
    fn explicit_document_symlink_and_invalid_settings_fail_closed() {
        let temp = tempfile::tempdir().unwrap();
        let directory = temp.path().join("linden");
        fs::create_dir_all(&directory).unwrap();
        let path = directory.join("linden.jsonc");
        let base = AgentCatalog::parse_startup_snapshot(&snapshot().to_string())
            .unwrap()
            .with_config_directory(directory)
            .unwrap();
        fs::write(&path, r#"{"agents":{"general":{"permissions":[{"action":"shell","resource":"*","effect":"allow","extra":true}]}}}"#).unwrap();
        assert_eq!(base.live().err(), Some(AgentConfigError::InvalidDocument));
        fs::remove_file(&path).unwrap();
        let outside = temp.path().join("outside.jsonc");
        fs::write(&outside, "{}").unwrap();
        std::os::unix::fs::symlink(&outside, &path).unwrap();
        assert_eq!(base.live().err(), Some(AgentConfigError::InvalidDocument));
    }
}
