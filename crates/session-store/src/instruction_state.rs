//! Native instruction projections. An observation is a complete, ordered set of
//! trusted sources; a missing key is a removal, while JSON null is a value.

use crate::{
    session::get_session,
    transfer::{insert_message, messages as stored_messages},
    MessageRecord, NewMessage, Result, SessionStore, StoreError,
};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};

const DISCOVERY_KEY: &str = "core/instructions";
const DATE_KEY: &str = "core/date";
const MCP_GUIDANCE_KEY: &str = "core/mcp-guidance";
/// The selected agent and its instructions: `{"name": string|null,
/// "system": [string]}`.
const AGENT_KEY: &str = "core/agent";
/// The harness line and authorized folder: `{"harness": bool,
/// "directory": string|null}`.
const ENVIRONMENT_KEY: &str = "core/environment";
/// Every tool declared in this epoch, sorted by name, each
/// `{"name","description","input_schema"}`. The host only ever adds to it, so
/// the request's tool set never shrinks; its epoch value is the request's
/// top-level tools and later additions travel in notices.
pub const TOOLS_KEY: &str = "core/tools";
/// Names of declared tools that are unavailable now, present only when some
/// are.
pub const TOOL_AVAILABILITY_KEY: &str = "core/tool-availability";
/// The session's goal: `{"objective": string, "status": "active"|"paused"|
/// "budget_limited"|"complete"}`, present while the session has one.
pub const GOAL_KEY: &str = "core/goal";

/// SHA-256 of recursively key-sorted JSON. Rust's number spelling is
/// deterministic across a write/reload of this store; it is not a claim of
/// byte-for-byte legacy JavaScript JSON.stringify parity for all numbers.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct InstructionHash(String);

impl InstructionHash {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct InstructionBlob {
    pub hash: InstructionHash,
    pub value: Value,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstructionState {
    pub epoch_start: i64,
    pub through_seq: i64,
    pub initial_values: BTreeMap<String, InstructionHash>,
    pub current_values: BTreeMap<String, InstructionHash>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstructionNotice {
    pub message_id: String,
    pub seq: i64,
    pub text: String,
    pub sources: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstructionObservation {
    pub state: InstructionState,
    pub notice: Option<InstructionNotice>,
}

fn canonical(value: &Value) -> Result<String> {
    match value {
        Value::Null | Value::Bool(_) | Value::String(_) => Ok(serde_json::to_string(value)?),
        Value::Number(number) => Ok(number.to_string()),
        Value::Array(items) => Ok(format!(
            "[{}]",
            items
                .iter()
                .map(canonical)
                .collect::<Result<Vec<_>>>()?
                .join(",")
        )),
        Value::Object(object) => {
            let mut entries = object.iter().collect::<Vec<_>>();
            entries.sort_by(|(a, _), (b, _)| a.encode_utf16().cmp(b.encode_utf16()));
            let mut parts = Vec::with_capacity(entries.len());
            for (key, value) in entries {
                parts.push(format!(
                    "{}:{}",
                    serde_json::to_string(key)?,
                    canonical(value)?
                ));
            }
            Ok(format!("{{{}}}", parts.join(",")))
        }
    }
}

pub fn hash_instruction_value(value: &Value) -> Result<InstructionHash> {
    let digest = Sha256::digest(canonical(value)?.as_bytes());
    Ok(InstructionHash(format!("{digest:x}")))
}

fn valid_source_key(key: &str) -> bool {
    let Some((prefix, rest)) = key.split_once('/') else {
        return false;
    };
    let first = |text: &str| {
        text.as_bytes()
            .first()
            .is_some_and(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
    };
    first(prefix)
        && first(rest)
        && prefix.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'.' | b'_' | b'-')
        })
        && rest.bytes().all(|byte| {
            byte.is_ascii_lowercase()
                || byte.is_ascii_digit()
                || matches!(byte, b'.' | b'_' | b'-' | b'/')
        })
}

fn parse_hashes(raw: String) -> Result<BTreeMap<String, InstructionHash>> {
    let parsed: BTreeMap<String, String> = serde_json::from_str(&raw)?;
    parsed
        .into_iter()
        .map(|(key, hash)| {
            if !valid_source_key(&key)
                || hash.len() != 64
                || !hash
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            {
                return Err(StoreError::Invalid("invalid stored instruction hash map"));
            }
            Ok((key, InstructionHash(hash)))
        })
        .collect()
}

fn encode_hashes(values: &BTreeMap<String, InstructionHash>) -> Result<String> {
    Ok(serde_json::to_string(
        &values
            .iter()
            .map(|(key, hash)| (key, hash.as_str()))
            .collect::<BTreeMap<_, _>>(),
    )?)
}

fn load_state(conn: &Connection, session_id: &str) -> Result<Option<InstructionState>> {
    let row: Option<(i64, i64, String, String)> = conn
        .query_row(
            "SELECT epoch_start,through_seq,initial_values_json,current_values_json
               FROM linden_session_instruction_state WHERE session_id=?1",
            [session_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()?;
    row.map(|(epoch_start, through_seq, initial, current)| {
        Ok(InstructionState {
            epoch_start,
            through_seq,
            initial_values: parse_hashes(initial)?,
            current_values: parse_hashes(current)?,
        })
    })
    .transpose()
}

fn store_state(tx: &Transaction<'_>, session_id: &str, state: &InstructionState) -> Result<()> {
    tx.execute(
        "INSERT INTO linden_session_instruction_state
           (session_id,epoch_start,through_seq,initial_values_json,current_values_json)
         VALUES (?1,?2,?3,?4,?5)
         ON CONFLICT(session_id) DO UPDATE SET
           epoch_start=excluded.epoch_start,through_seq=excluded.through_seq,
           initial_values_json=excluded.initial_values_json,
           current_values_json=excluded.current_values_json",
        params![
            session_id,
            state.epoch_start,
            state.through_seq,
            encode_hashes(&state.initial_values)?,
            encode_hashes(&state.current_values)?
        ],
    )?;
    Ok(())
}

fn insert_blob(tx: &Transaction<'_>, value: &Value) -> Result<InstructionHash> {
    let hash = hash_instruction_value(value)?;
    tx.execute(
        "INSERT INTO linden_instruction_blob(hash,value_json) VALUES (?1,?2)
         ON CONFLICT(hash) DO NOTHING",
        params![hash.as_str(), serde_json::to_string(value)?],
    )?;
    Ok(hash)
}

struct DiscoveryFile<'a> {
    path: &'a str,
    content: &'a str,
}

fn discovery_files(value: &Value) -> Result<Vec<DiscoveryFile<'_>>> {
    let files = value
        .as_array()
        .filter(|files| !files.is_empty())
        .ok_or(StoreError::Invalid("invalid core instruction files"))?;
    let mut seen = HashSet::new();
    files
        .iter()
        .map(|file| {
            let fields = file
                .as_object()
                .filter(|fields| fields.len() == 2)
                .ok_or(StoreError::Invalid("invalid core instruction file"))?;
            let path = fields
                .get("path")
                .and_then(Value::as_str)
                .ok_or(StoreError::Invalid("invalid core instruction path"))?;
            let content = fields
                .get("content")
                .and_then(Value::as_str)
                .ok_or(StoreError::Invalid("invalid core instruction content"))?;
            if !seen.insert(path) {
                return Err(StoreError::Invalid("duplicate core instruction path"));
            }
            Ok(DiscoveryFile { path, content })
        })
        .collect()
}

fn render_discovery_file(file: &DiscoveryFile<'_>) -> String {
    format!("Instructions from: {}\n{}", file.path, file.content)
}

fn render_discovery_initial(value: &Value) -> Result<String> {
    Ok(discovery_files(value)?
        .iter()
        .map(render_discovery_file)
        .collect::<Vec<_>>()
        .join("\n\n"))
}

/// Reproduce the hunk body of jsdiff createPatch with three context lines
/// for ordinary LF-delimited instruction files. A bounded line diff keeps a
/// large or unusual file from making every model step do quadratic work;
/// those files still receive the complete replacement notice.
fn discovery_patch(before: &str, after: &str) -> Option<String> {
    const MAX_LINES: usize = 512;
    const MAX_BYTES: usize = 64 * 1024;
    const CONTEXT: usize = 3;

    if before.len().saturating_add(after.len()) > MAX_BYTES
        || before.contains('\r')
        || after.contains('\r')
    {
        return None;
    }
    let old = before.split_inclusive('\n').collect::<Vec<_>>();
    let new = after.split_inclusive('\n').collect::<Vec<_>>();
    if old.len() > MAX_LINES || new.len() > MAX_LINES {
        return None;
    }

    #[derive(Clone, Copy)]
    enum Line<'a> {
        Context(&'a str),
        Removed(&'a str),
        Added(&'a str),
    }

    let width = new.len() + 1;
    let mut common = vec![0_u16; (old.len() + 1) * width];
    for i in (0..old.len()).rev() {
        for j in (0..new.len()).rev() {
            common[i * width + j] = if old[i] == new[j] {
                common[(i + 1) * width + j + 1] + 1
            } else {
                common[(i + 1) * width + j].max(common[i * width + j + 1])
            };
        }
    }

    let mut lines = Vec::with_capacity(old.len() + new.len());
    let (mut i, mut j) = (0, 0);
    while i < old.len() || j < new.len() {
        if i < old.len() && j < new.len() && old[i] == new[j] {
            lines.push(Line::Context(old[i]));
            i += 1;
            j += 1;
        } else if i < old.len()
            && (j == new.len() || common[(i + 1) * width + j] >= common[i * width + j + 1])
        {
            lines.push(Line::Removed(old[i]));
            i += 1;
        } else {
            lines.push(Line::Added(new[j]));
            j += 1;
        }
    }

    let changed = lines
        .iter()
        .enumerate()
        .filter_map(|(index, line)| (!matches!(line, Line::Context(_))).then_some(index))
        .collect::<Vec<_>>();
    let &first = changed.first()?;
    let mut ranges = Vec::new();
    let mut start = first;
    let mut last = first;
    for &index in changed.iter().skip(1) {
        if index - last - 1 > 2 * CONTEXT {
            ranges.push((start, last));
            start = index;
        }
        last = index;
    }
    ranges.push((start, last));

    let mut patch = String::new();
    for (first, last) in ranges {
        let begin = first.saturating_sub(CONTEXT);
        let end = (last + CONTEXT + 1).min(lines.len());
        let old_before = lines[..begin]
            .iter()
            .filter(|line| !matches!(line, Line::Added(_)))
            .count();
        let new_before = lines[..begin]
            .iter()
            .filter(|line| !matches!(line, Line::Removed(_)))
            .count();
        let old_count = lines[begin..end]
            .iter()
            .filter(|line| !matches!(line, Line::Added(_)))
            .count();
        let new_count = lines[begin..end]
            .iter()
            .filter(|line| !matches!(line, Line::Removed(_)))
            .count();
        let old_start = old_before + usize::from(old_count != 0);
        let new_start = new_before + usize::from(new_count != 0);
        patch.push_str(&format!(
            "@@ -{old_start},{old_count} +{new_start},{new_count} @@\n"
        ));
        for line in &lines[begin..end] {
            let (prefix, content) = match line {
                Line::Context(content) => (' ', content),
                Line::Removed(content) => ('-', content),
                Line::Added(content) => ('+', content),
            };
            patch.push(prefix);
            patch.push_str(content.trim_end_matches('\n'));
            patch.push('\n');
            if !content.ends_with('\n') {
                patch.push_str("\\ No newline at end of file\n");
            }
        }
    }
    Some(patch.trim_end().to_owned())
}

fn render_discovery_update(previous: &Value, value: &Value) -> Result<String> {
    let before = discovery_files(previous)?;
    let after = discovery_files(value)?;
    let before_by_path = before
        .iter()
        .map(|file| (file.path, file.content))
        .collect::<HashMap<_, _>>();
    let after_paths = after.iter().map(|file| file.path).collect::<HashSet<_>>();
    let mut parts = Vec::new();
    for file in &before {
        if !after_paths.contains(file.path) {
            parts.push(format!(
                "The instructions from {} no longer apply.",
                file.path
            ));
        }
    }
    for file in &after {
        if !before_by_path.contains_key(file.path) {
            parts.push(format!(
                "New instructions apply from:\n{}",
                render_discovery_file(file)
            ));
        }
    }
    for file in &after {
        if let Some(content) = before_by_path
            .get(file.path)
            .filter(|content| **content != file.content)
        {
            let replacement = format!("The instructions changed:\n{}", render_discovery_file(file));
            let diff = discovery_patch(content, file.content).map(|patch| {
                format!(
                    "The instructions from {} changed. Here's the diff:\n```diff\n{}\n```",
                    file.path, patch
                )
            });
            // JavaScript String.length counts UTF-16 units, not UTF-8 bytes.
            parts.push(match diff {
                Some(diff) if diff.encode_utf16().count() < replacement.encode_utf16().count() => {
                    diff
                }
                _ => replacement,
            });
        }
    }
    if parts.is_empty() {
        // A pure order change still changes the array hash. Render the complete
        // replacement so the resulting notice is meaningful and nonempty.
        parts.push(format!(
            "The instructions changed:\n{}",
            render_discovery_initial(value)?
        ));
    }
    Ok(parts.join("\n\n"))
}

fn load_blob(conn: &Connection, hash: &InstructionHash) -> Result<Option<InstructionBlob>> {
    let value: Option<String> = conn
        .query_row(
            "SELECT value_json FROM linden_instruction_blob WHERE hash=?1",
            [hash.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    value
        .map(|raw| {
            let value: Value = serde_json::from_str(&raw)?;
            if hash_instruction_value(&value)? != *hash {
                return Err(StoreError::Invalid("instruction blob hash mismatch"));
            }
            Ok(InstructionBlob {
                hash: hash.clone(),
                value,
            })
        })
        .transpose()
}

struct McpGuidanceServer<'a> {
    server: &'a str,
    instructions: &'a str,
}

fn mcp_guidance_servers(value: &Value) -> Result<Vec<McpGuidanceServer<'_>>> {
    let servers = value
        .as_array()
        .filter(|servers| !servers.is_empty())
        .ok_or(StoreError::Invalid("invalid MCP guidance servers"))?;
    let mut seen = HashSet::new();
    servers
        .iter()
        .map(|entry| {
            let fields = entry
                .as_object()
                .filter(|fields| fields.len() == 2)
                .ok_or(StoreError::Invalid("invalid MCP guidance server"))?;
            let server = fields
                .get("server")
                .and_then(Value::as_str)
                .ok_or(StoreError::Invalid("invalid MCP guidance server ID"))?;
            if server.is_empty()
                || server.len() > 64
                || !server
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
            {
                return Err(StoreError::Invalid("invalid MCP guidance server ID"));
            }
            if !seen.insert(server) {
                return Err(StoreError::Invalid("duplicate MCP guidance server ID"));
            }
            let instructions = fields
                .get("instructions")
                .and_then(Value::as_str)
                .filter(|instructions| !instructions.trim().is_empty())
                .ok_or(StoreError::Invalid("invalid MCP guidance instructions"))?;
            Ok(McpGuidanceServer {
                server,
                instructions,
            })
        })
        .collect()
}

fn append_mcp_guidance_entry(lines: &mut Vec<String>, entry: &McpGuidanceServer<'_>) {
    lines.push(format!("  <server name=\"{}\">", entry.server));
    lines.extend(
        entry
            .instructions
            .split('\n')
            .map(|line| format!("    {line}")),
    );
    lines.push("  </server>".into());
}

fn render_mcp_guidance_initial(value: &Value) -> Result<String> {
    let servers = mcp_guidance_servers(value)?;
    let mut lines = vec!["<mcp_instructions>".into()];
    for server in &servers {
        append_mcp_guidance_entry(&mut lines, server);
    }
    lines.push("</mcp_instructions>".into());
    Ok(lines.join("\n"))
}

fn render_mcp_guidance_update(previous: &Value, value: &Value) -> Result<String> {
    let before = mcp_guidance_servers(previous)?;
    let after = mcp_guidance_servers(value)?;
    let before_by_name = before
        .iter()
        .map(|entry| (entry.server, entry.instructions))
        .collect::<HashMap<_, _>>();
    let after_names = after
        .iter()
        .map(|entry| entry.server)
        .collect::<HashSet<_>>();
    let added = after
        .iter()
        .filter(|entry| !before_by_name.contains_key(entry.server))
        .collect::<Vec<_>>();
    let changed = after
        .iter()
        .filter(|entry| {
            before_by_name
                .get(entry.server)
                .is_some_and(|instructions| *instructions != entry.instructions)
        })
        .collect::<Vec<_>>();
    let removed = before
        .iter()
        .filter(|entry| !after_names.contains(entry.server))
        .collect::<Vec<_>>();
    if added.is_empty() && changed.is_empty() && removed.is_empty() {
        return Ok(format!(
            "The available MCP server instructions have changed. This list supersedes the previous one.\n{}",
            render_mcp_guidance_initial(value)?
        ));
    }
    let mut lines = Vec::new();
    if !added.is_empty() {
        lines.push(
            "New MCP server instructions are available in addition to those previously listed:"
                .into(),
        );
        for entry in added {
            append_mcp_guidance_entry(&mut lines, entry);
        }
    }
    if !changed.is_empty() {
        lines.push(
            "The following MCP server instructions have changed. Each entry replaces the previously listed server with the same name:".into(),
        );
        for entry in changed {
            append_mcp_guidance_entry(&mut lines, entry);
        }
    }
    if !removed.is_empty() {
        lines.push(format!(
            "Instructions for the following MCP servers are no longer available: {}.",
            removed
                .iter()
                .map(|entry| entry.server)
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    Ok(lines.join("\n"))
}

fn agent_value(value: &Value) -> Result<(Option<&str>, Vec<&str>)> {
    let invalid = || StoreError::Invalid("invalid agent instruction value");
    let fields = value.as_object().ok_or_else(invalid)?;
    if fields.len() != 2 {
        return Err(invalid());
    }
    let name = match &fields.get("name").ok_or_else(invalid)? {
        Value::Null => None,
        Value::String(name) if !name.is_empty() => Some(name.as_str()),
        _ => return Err(invalid()),
    };
    let system = fields
        .get("system")
        .and_then(Value::as_array)
        .ok_or_else(invalid)?
        .iter()
        .map(|block| block.as_str().ok_or_else(invalid))
        .collect::<Result<Vec<_>>>()?;
    Ok((name, system))
}

fn render_agent(value: &Value) -> Result<String> {
    Ok(agent_value(value)?
        .1
        .into_iter()
        .filter(|block| !block.is_empty())
        .collect::<Vec<_>>()
        .join("\n\n"))
}

fn render_agent_update(value: &Value) -> Result<String> {
    let (name, _) = agent_value(value)?;
    let system = render_agent(value)?;
    let lead = match name {
        Some(name) => format!("The active agent is now {name}."),
        None => "The active agent changed.".to_owned(),
    };
    Ok(if system.is_empty() {
        format!("{lead} The earlier agent instructions no longer apply.")
    } else {
        format!("{lead} These instructions replace the earlier agent instructions:\n\n{system}")
    })
}

fn environment_value(value: &Value) -> Result<(bool, Option<&str>)> {
    let invalid = || StoreError::Invalid("invalid environment instruction value");
    let fields = value.as_object().ok_or_else(invalid)?;
    if fields.len() != 2 {
        return Err(invalid());
    }
    let harness = fields
        .get("harness")
        .and_then(Value::as_bool)
        .ok_or_else(invalid)?;
    let directory = match fields.get("directory").ok_or_else(invalid)? {
        Value::Null => None,
        Value::String(directory) => Some(directory.as_str()),
        _ => return Err(invalid()),
    };
    Ok((harness, directory))
}

fn render_environment(value: &Value) -> Result<String> {
    let (harness, directory) = environment_value(value)?;
    let mut blocks = Vec::new();
    if harness {
        blocks.push(
            "You are a coding agent harness working in the user's authorized folder.".to_owned(),
        );
    }
    if let Some(directory) = directory {
        blocks.push(format!(
            "Here is some useful information about the environment you are running in:\n<env>\n  Working directory: {directory}\n</env>"
        ));
    }
    Ok(blocks.join("\n\n"))
}

const ENVIRONMENT_GONE: &str =
    "You no longer have an authorized folder. The earlier environment information no longer applies.";

fn render_environment_update(value: &Value) -> Result<String> {
    let rendered = render_environment(value)?;
    Ok(if rendered.is_empty() {
        ENVIRONMENT_GONE.to_owned()
    } else {
        format!("The environment changed. This replaces the earlier environment information:\n\n{rendered}")
    })
}

fn tool_values(value: &Value) -> Result<Vec<(&str, &Value)>> {
    let invalid = || StoreError::Invalid("invalid tool instruction value");
    let mut previous: Option<&str> = None;
    value
        .as_array()
        .ok_or_else(invalid)?
        .iter()
        .map(|tool| {
            let fields = tool.as_object().ok_or_else(invalid)?;
            let name = fields
                .get("name")
                .and_then(Value::as_str)
                .filter(|name| !name.is_empty())
                .ok_or_else(invalid)?;
            if fields.len() != 3
                || !fields.get("description").is_some_and(Value::is_string)
                || !fields.get("input_schema").is_some_and(Value::is_object)
                || previous.is_some_and(|before| before >= name)
            {
                return Err(invalid());
            }
            previous = Some(name);
            Ok((name, tool))
        })
        .collect()
}

/// Definitions in `value` that are new or differ from `previous`, by name.
fn tool_additions<'a>(previous: Option<&Value>, value: &'a Value) -> Result<Vec<&'a Value>> {
    let before = previous
        .map(tool_values)
        .transpose()?
        .unwrap_or_default()
        .into_iter()
        .collect::<HashMap<_, _>>();
    Ok(tool_values(value)?
        .into_iter()
        .filter(|(name, tool)| before.get(name) != Some(tool))
        .map(|(_, tool)| tool)
        .collect())
}

fn render_tools_update(previous: Option<&Value>, value: &Value) -> Result<String> {
    let before = previous.map(tool_values).transpose()?.unwrap_or_default();
    let known = before.iter().map(|(name, _)| *name).collect::<HashSet<_>>();
    let mut added = Vec::new();
    let mut changed = Vec::new();
    for tool in tool_additions(previous, value)? {
        let name = tool["name"].as_str().unwrap_or_default();
        if known.contains(name) {
            changed.push(name);
        } else {
            added.push(name);
        }
    }
    let mut lines = Vec::new();
    if !added.is_empty() {
        lines.push(format!(
            "New tools are now available: {}.",
            added.join(", ")
        ));
    }
    if !changed.is_empty() {
        lines.push(format!(
            "These tools changed; their new definitions replace the earlier ones: {}.",
            changed.join(", ")
        ));
    }
    Ok(lines.join("\n"))
}

fn tool_names(value: &Value) -> Result<Vec<&str>> {
    let invalid = || StoreError::Invalid("invalid tool availability value");
    let names = value
        .as_array()
        .filter(|names| !names.is_empty())
        .ok_or_else(invalid)?
        .iter()
        .map(|name| {
            name.as_str()
                .filter(|name| !name.is_empty())
                .ok_or_else(invalid)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(names)
}

fn render_tool_availability(value: &Value) -> Result<String> {
    Ok(format!(
        "These tools are declared but unavailable right now. Do not call them: {}.",
        tool_names(value)?.join(", ")
    ))
}

fn goal_value(value: &Value) -> Result<(&str, &str)> {
    let invalid = || StoreError::Invalid("invalid goal instruction value");
    let fields = value.as_object().ok_or_else(invalid)?;
    let objective = fields
        .get("objective")
        .and_then(Value::as_str)
        .filter(|objective| !objective.is_empty())
        .ok_or_else(invalid)?;
    let status = fields
        .get("status")
        .and_then(Value::as_str)
        .filter(|status| matches!(*status, "active" | "paused" | "budget_limited" | "complete"))
        .ok_or_else(invalid)?;
    if fields.len() != 2 {
        return Err(invalid());
    }
    Ok((objective, status))
}

fn render_goal(value: &Value) -> Result<String> {
    let (objective, status) = goal_value(value)?;
    Ok(match status {
        "active" => format!(
            "The user set a goal for this conversation. Keep working toward it across turns until it is done:\n\n{objective}\n\nWhen every part of it is done and you have checked each against evidence (files, commands, test results, artifacts), call goal_complete with that evidence. Do not call it for partial progress."
        ),
        "paused" => format!(
            "The goal for this conversation is paused. Work only on what the user asks until they resume it:\n\n{objective}"
        ),
        "budget_limited" => format!(
            "The budget for this conversation's goal is used up. Do no more substantive work on it; summarize what is done, what is left and what blocks it:\n\n{objective}"
        ),
        _ => format!("The goal for this conversation is complete:\n\n{objective}"),
    })
}

fn validate_core_value(key: &str, value: &Value) -> Result<()> {
    match key {
        DISCOVERY_KEY => discovery_files(value).map(drop),
        MCP_GUIDANCE_KEY => mcp_guidance_servers(value).map(drop),
        DATE_KEY if !value.is_string() => {
            Err(StoreError::Invalid("invalid date instruction value"))
        }
        AGENT_KEY => agent_value(value).map(drop),
        ENVIRONMENT_KEY => environment_value(value).map(drop),
        TOOLS_KEY => tool_values(value).map(drop),
        TOOL_AVAILABILITY_KEY => tool_names(value).map(drop),
        GOAL_KEY => goal_value(value).map(drop),
        _ => Ok(()),
    }
}

fn render_value(key: &str, value: &Value) -> Result<String> {
    match key {
        AGENT_KEY => return render_agent(value),
        ENVIRONMENT_KEY => return render_environment(value),
        // The epoch's tools are the request's top-level tool definitions.
        TOOLS_KEY => return tool_values(value).map(|_| String::new()),
        TOOL_AVAILABILITY_KEY => return render_tool_availability(value),
        GOAL_KEY => return render_goal(value),
        _ => {}
    }
    if key == DISCOVERY_KEY {
        return render_discovery_initial(value);
    }
    if key == MCP_GUIDANCE_KEY {
        return render_mcp_guidance_initial(value);
    }
    if key == DATE_KEY {
        let date = value
            .as_str()
            .ok_or(StoreError::Invalid("invalid date instruction value"))?;
        return Ok(format!("Today's date: {date}"));
    }
    let content = match value {
        Value::String(value) => value.clone(),
        _ => serde_json::to_string_pretty(value)?,
    };
    let display_key = key.strip_prefix("api/").unwrap_or(key);
    Ok(format!(
        "<context key=\"{display_key}\">\n{content}\n</context>"
    ))
}

fn render_change(key: &str, previous: Option<&Value>, value: &Value) -> Result<String> {
    match key {
        AGENT_KEY => return render_agent_update(value),
        ENVIRONMENT_KEY => return render_environment_update(value),
        TOOLS_KEY => return render_tools_update(previous, value),
        TOOL_AVAILABILITY_KEY => {
            return render_tool_availability(value)
                .map(|text| format!("Tool availability changed. {text}"))
        }
        GOAL_KEY => return render_goal(value),
        _ => {}
    }
    if key == DISCOVERY_KEY {
        return match previous {
            Some(previous) => render_discovery_update(previous, value),
            None => render_discovery_initial(value),
        };
    }
    if key == MCP_GUIDANCE_KEY {
        return match previous {
            Some(previous) => render_mcp_guidance_update(previous, value),
            None => render_mcp_guidance_initial(value),
        };
    }
    if key == DATE_KEY {
        let date = value
            .as_str()
            .ok_or(StoreError::Invalid("invalid date instruction value"))?;
        return Ok(if previous.is_some() {
            format!("Today's date is now: {date}")
        } else {
            format!("Today's date: {date}")
        });
    }
    let rendered = render_value(key, value)?;
    if previous.is_some() {
        let display_key = key.strip_prefix("api/").unwrap_or(key);
        Ok(format!(
            "The context under \"{display_key}\" changed and supersedes the previous value:\n{rendered}"
        ))
    } else {
        Ok(rendered)
    }
}

fn render_removal(key: &str) -> String {
    if key == AGENT_KEY {
        "The earlier agent instructions no longer apply.".into()
    } else if key == ENVIRONMENT_KEY {
        ENVIRONMENT_GONE.into()
    } else if key == TOOLS_KEY {
        "The earlier tool declarations no longer apply.".into()
    } else if key == TOOL_AVAILABILITY_KEY {
        "All declared tools are available again.".into()
    } else if key == GOAL_KEY {
        "The user cleared the goal for this conversation. Work only on what they ask.".into()
    } else if key == DISCOVERY_KEY {
        "Previously loaded instructions no longer apply.".into()
    } else if key == MCP_GUIDANCE_KEY {
        "MCP server instructions are no longer available.".into()
    } else {
        let display_key = key.strip_prefix("api/").unwrap_or(key);
        format!("The context under \"{display_key}\" no longer applies. Disregard it.")
    }
}

/// Only store-produced instruction notices may bypass the narrower core
/// text-transfer validator. Fork copies preserve this exact body shape.
pub(crate) fn is_native_instruction_notice(message: &crate::MessageRecord) -> bool {
    let body = &message.body;
    message.kind == "system"
        && body.as_object().is_some_and(|fields| {
            fields.len() == 7
                && fields.keys().all(|key| {
                    matches!(
                        key.as_str(),
                        "id" | "type"
                            | "linden_instruction_notice"
                            | "text"
                            | "description"
                            | "metadata"
                            | "time"
                    )
                })
        })
        && body["id"] == message.id
        && body["type"] == "system"
        && body["linden_instruction_notice"] == 1
        && body["text"].is_string()
        && body["description"].is_string()
        && body["time"].as_object().is_some_and(|time| time.len() == 1)
        && body["time"]["created"] == message.created_at_ms
        && body["metadata"].as_object().is_some_and(|metadata| {
            metadata.len() == 2
                || (metadata.len() == 3
                    && metadata.get("toolAdditions").is_some_and(|tools| {
                        tools.as_array().is_some_and(|tools| {
                            !tools.is_empty()
                                && tools.iter().all(|tool| {
                                    tool.as_object().is_some_and(|fields| fields.len() == 3)
                                        && tool["name"].as_str().is_some_and(|n| !n.is_empty())
                                        && tool["description"].is_string()
                                        && tool["input_schema"].is_object()
                                })
                        })
                    }))
        })
        && body["metadata"]["notice"] == "instructions"
        && body["metadata"]["instructionSources"]
            .as_array()
            .is_some_and(|sources| {
                !sources.is_empty()
                    && sources
                        .iter()
                        .all(|source| source.as_str().is_some_and(valid_source_key))
            })
}

pub(crate) fn compact_tx(tx: &Transaction<'_>, session_id: &str, seq: i64) -> Result<()> {
    if let Some(mut state) = load_state(tx, session_id)? {
        state.epoch_start = seq;
        state.through_seq = seq;
        state.initial_values = state.current_values.clone();
        store_state(tx, session_id, &state)?;
    }
    Ok(())
}

pub(crate) fn rewind_tx(tx: &Transaction<'_>, session_id: &str, boundary_seq: i64) -> Result<()> {
    tx.execute(
        "DELETE FROM linden_session_instruction_state
          WHERE session_id=?1 AND through_seq>=?2",
        params![session_id, boundary_seq],
    )?;
    Ok(())
}

pub(crate) fn derive_tx(
    tx: &Transaction<'_>,
    source_id: &str,
    target_id: &str,
    epoch_seq: i64,
) -> Result<()> {
    if let Some(source) = load_state(tx, source_id)? {
        let values = source.current_values;
        store_state(
            tx,
            target_id,
            &InstructionState {
                epoch_start: epoch_seq,
                through_seq: epoch_seq,
                initial_values: values.clone(),
                current_values: values,
            },
        )?;
    }
    Ok(())
}

impl SessionStore {
    /// Start a fresh instruction epoch: the next observation becomes the
    /// baseline, and the notices before it leave the model view. Used when a
    /// request leaves out the earlier turns those notices followed.
    pub fn start_instruction_epoch(&mut self, session_id: &str) -> Result<()> {
        if get_session(&self.conn, session_id)?.is_none() {
            return Err(StoreError::NotFound(session_id.to_owned()));
        }
        self.conn.execute(
            "DELETE FROM linden_session_instruction_state WHERE session_id=?1",
            [session_id],
        )?;
        Ok(())
    }

    /// Read the hash projection; `None` means no trusted source observation has
    /// initialized this session yet.
    pub fn instruction_state(&self, session_id: &str) -> Result<Option<InstructionState>> {
        if get_session(&self.conn, session_id)?.is_none() {
            return Err(StoreError::NotFound(session_id.to_owned()));
        }
        load_state(&self.conn, session_id)
    }

    /// Return the model's raw history with notices already represented by
    /// the active epoch baseline removed. Public history remains unchanged.
    /// A missing state has no trusted baseline, so none of its old native
    /// notices may act as live model instructions.
    pub fn instruction_model_messages(&self, session_id: &str) -> Result<Vec<MessageRecord>> {
        let epoch_start = self
            .instruction_state(session_id)?
            .map(|state| state.epoch_start);
        Ok(stored_messages(&self.conn, session_id)?
            .into_iter()
            .filter(|message| {
                !is_native_instruction_notice(message)
                    || epoch_start.is_some_and(|epoch| message.seq > epoch)
            })
            .collect())
    }

    /// Resolve a content-addressed value. Blobs remain after rewind so an
    /// earlier epoch or a sibling fork can continue to use the same hash.
    pub fn instruction_blob(&self, hash: &InstructionHash) -> Result<Option<InstructionBlob>> {
        load_blob(&self.conn, hash)
    }

    /// Resolve the epoch's initial values for prompt construction. A missing
    /// blob is an error, because silently dropping an instruction is unsafe.
    pub fn instruction_epoch_initial_values(
        &self,
        session_id: &str,
    ) -> Result<Option<BTreeMap<String, Value>>> {
        let Some(state) = self.instruction_state(session_id)? else {
            return Ok(None);
        };
        let mut values = BTreeMap::new();
        for (key, hash) in state.initial_values {
            let blob = self
                .instruction_blob(&hash)?
                .ok_or(StoreError::Invalid("instruction blob is missing"))?;
            values.insert(key, blob.value);
        }
        Ok(Some(values))
    }

    fn render_initial_in_order(
        &self,
        state: &InstructionState,
        ordered_keys: &[String],
    ) -> Result<String> {
        let mut seen = HashSet::new();
        if ordered_keys.len() != state.current_values.len()
            || ordered_keys.iter().any(|key| {
                !valid_source_key(key)
                    || !seen.insert(key)
                    || !state.current_values.contains_key(key)
            })
        {
            return Err(StoreError::Invalid(
                "instruction source order does not match current state",
            ));
        }
        let mut rendered = Vec::new();
        for key in ordered_keys {
            let Some(hash) = state.initial_values.get(key) else {
                continue;
            };
            let blob = self
                .instruction_blob(hash)?
                .ok_or(StoreError::Invalid("instruction blob is missing"))?;
            let text = render_value(key, &blob.value)?;
            if !text.is_empty() {
                rendered.push(text);
            }
        }
        Ok(rendered.join("\n\n"))
    }

    /// The current value of one source, as last observed.
    pub fn instruction_current_value(&self, session_id: &str, key: &str) -> Result<Option<Value>> {
        let Some(state) = self.instruction_state(session_id)? else {
            return Ok(None);
        };
        state
            .current_values
            .get(key)
            .map(|hash| {
                self.instruction_blob(hash)?
                    .map(|blob| blob.value)
                    .ok_or(StoreError::Invalid("instruction blob is missing"))
            })
            .transpose()
    }

    /// Render the epoch initial context in deterministic key order. A missing
    /// state is `None`; an established empty baseline is `Some("")`. Runtime
    /// callers with an ordered trusted source list should use the ordered API.
    pub fn render_instruction_initial(&self, session_id: &str) -> Result<Option<String>> {
        let Some(state) = self.instruction_state(session_id)? else {
            return Ok(None);
        };
        let keys = state.current_values.keys().cloned().collect::<Vec<_>>();
        self.render_initial_in_order(&state, &keys).map(Some)
    }

    /// Render the epoch baseline in the trusted source order observed for this
    /// model step. The keys must exactly match the current hash projection;
    /// removed sources are omitted and later additions have no epoch-initial
    /// value. This avoids storing order in the hash-map schema.
    pub fn render_instruction_initial_for_sources(
        &self,
        session_id: &str,
        ordered_keys: &[String],
    ) -> Result<Option<String>> {
        let Some(state) = self.instruction_state(session_id)? else {
            return Ok(None);
        };
        self.render_initial_in_order(&state, ordered_keys).map(Some)
    }

    /// Observe the complete ordered set of trusted sources in one transaction.
    /// A first observation creates an epoch without a notice. Later changes
    /// write both the state and one system notice atomically. Omitted old keys
    /// are removed; explicit JSON null remains a present, hashed value.
    pub fn observe_instruction_sources(
        &mut self,
        session_id: &str,
        ordered: Vec<(String, Value)>,
        now_ms: i64,
    ) -> Result<InstructionObservation> {
        if now_ms < 0 {
            return Err(StoreError::Invalid(
                "invalid instruction observation timestamp",
            ));
        }
        let mut seen = HashSet::new();
        for (key, value) in &ordered {
            if !valid_source_key(key) || !seen.insert(key) {
                return Err(StoreError::Invalid(
                    "invalid or duplicate instruction source key",
                ));
            }
            canonical(value)?;
            validate_core_value(key, value)?;
        }
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if get_session(&tx, session_id)?.is_none() {
            return Err(StoreError::NotFound(session_id.to_owned()));
        }
        let previous = load_state(&tx, session_id)?;
        let mut current = BTreeMap::new();
        let mut parts = Vec::new();
        let mut sources = Vec::new();
        let mut added_tools = Vec::new();
        for (key, value) in &ordered {
            let hash = hash_instruction_value(value)?;
            let old_hash = previous
                .as_ref()
                .and_then(|state| state.current_values.get(key));
            if old_hash != Some(&hash) {
                insert_blob(&tx, value)?;
                if previous.is_some() {
                    let prior = old_hash
                        .map(|hash| {
                            load_blob(&tx, hash)?
                                .map(|blob| blob.value)
                                .ok_or(StoreError::Invalid("instruction blob is missing"))
                        })
                        .transpose()?;
                    let text = render_change(key, prior.as_ref(), value)?;
                    if !text.is_empty() {
                        parts.push(text);
                    }
                    if key == TOOLS_KEY {
                        added_tools
                            .extend(tool_additions(prior.as_ref(), value)?.into_iter().cloned());
                    }
                    sources.push(key.clone());
                }
            }
            current.insert(key.clone(), hash);
        }
        if let Some(previous) = &previous {
            for key in previous.current_values.keys() {
                if !current.contains_key(key) {
                    parts.push(render_removal(key));
                    sources.push(key.clone());
                }
            }
            if sources.is_empty() {
                tx.commit()?;
                return Ok(InstructionObservation {
                    state: previous.clone(),
                    notice: None,
                });
            }
        }
        let mut state = if let Some(previous) = previous {
            InstructionState {
                current_values: current,
                ..previous
            }
        } else {
            let seq: i64 = tx.query_row(
                "SELECT COALESCE(MAX(seq),0) FROM linden_message WHERE session_id=?1",
                [session_id],
                |row| row.get(0),
            )?;
            InstructionState {
                epoch_start: seq,
                through_seq: seq,
                initial_values: current.clone(),
                current_values: current,
            }
        };
        let notice = if sources.is_empty() {
            None
        } else {
            let next_seq: i64 = tx.query_row(
                "SELECT COALESCE(MAX(seq),0)+1 FROM linden_message WHERE session_id=?1",
                [session_id],
                |row| row.get(0),
            )?;
            let message_id = format!(
                "msg_instruction_{}_{}",
                session_id.trim_start_matches("ses_"),
                next_seq
            );
            let text = parts.join("\n\n");
            let mut metadata = json!({"notice": "instructions", "instructionSources": sources});
            if !added_tools.is_empty() {
                metadata["toolAdditions"] = Value::Array(added_tools);
            }
            let message = insert_message(
                &tx,
                &NewMessage {
                    id: message_id.clone(),
                    session_id: session_id.to_owned(),
                    kind: "system".into(),
                    body: json!({
                        "id": message_id,
                        "type": "system",
                        "linden_instruction_notice": 1,
                        "text": text,
                        "description": format!("Instructions updated: {}", sources.join(", ")),
                        "metadata": metadata,
                        "time": {"created": now_ms}
                    }),
                    created_at_ms: now_ms,
                },
            )?;
            state.through_seq = message.seq;
            tx.execute(
                "INSERT INTO linden_event_journal(kind,session_id,record_id)
                 VALUES ('session',?1,?1)",
                [session_id],
            )?;
            tx.execute(
                "DELETE FROM linden_event_journal WHERE sequence <=
                 (SELECT COALESCE(MAX(sequence),0)-4096 FROM linden_event_journal)",
                [],
            )?;
            Some(InstructionNotice {
                message_id,
                seq: message.seq,
                text,
                sources,
            })
        };
        store_state(&tx, session_id, &state)?;
        tx.commit()?;
        Ok(InstructionObservation { state, notice })
    }
}
