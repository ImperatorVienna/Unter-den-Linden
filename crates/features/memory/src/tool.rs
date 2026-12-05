//! Legacy-compatible model tools for the account-scoped memory feature.
//! The host chooses the account directory; the router decides approval.

use crate::{
    memory_title, short_id, MemoryAction, MemoryError, MemoryStore, PERMISSION_ACTION, TOOL_DELETE,
    TOOL_LOOKUP, TOOL_SAVE, TOOL_UPDATE,
};
use linden_protocol::ToolDefinition as ModelToolDefinition;
use linden_tool_api::Cancellation;
use linden_tool_router::{
    BackendFailure, LocalBackend, RegistrationError, ToolRouter, WorkspaceAccess,
};
use serde_json::{json, Map, Value};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

pub struct MemoryToolBackend {
    store: MemoryStore,
    clock: Box<dyn Fn() -> i64 + Send>,
}

impl MemoryToolBackend {
    /// The directory must be the currently signed-in Linden account's own
    /// configuration root, never a process-global or another account's root.
    pub fn new(directory: impl Into<PathBuf>) -> Self {
        Self::with_clock(directory, current_time_ms)
    }

    pub fn with_clock(
        directory: impl Into<PathBuf>,
        clock: impl Fn() -> i64 + Send + 'static,
    ) -> Self {
        Self {
            store: MemoryStore::new(directory),
            clock: Box::new(clock),
        }
    }
}

pub fn register_tools<L, M, P>(router: &mut ToolRouter<L, M, P>) -> Result<(), RegistrationError> {
    for name in [TOOL_LOOKUP, TOOL_SAVE, TOOL_UPDATE, TOOL_DELETE] {
        router.register_local(name, name, PERMISSION_ACTION, WorkspaceAccess::None)?;
    }
    Ok(())
}

pub fn model_tool_definitions() -> Vec<ModelToolDefinition> {
    [
        (
            TOOL_LOOKUP,
            "Read the user's saved memories (notes kept across conversations). No arguments: list up to 20 titles and IDs; query: search; id (full or a prefix of 8 or more characters): read one. Use only when they may help.",
            json!({"type":"object","properties":{"query":{"type":"string"},"id":{"type":"string"}},"additionalProperties":false}),
        ),
        (
            TOOL_SAVE,
            "Autonomously save a lasting user preference or fact as a memory: a title of at most 40 characters and a self-contained text of at most 500. Fails at 200 memories. Update an overlapping memory instead of adding a duplicate; never save secrets or task-only details.",
            json!({"type":"object","properties":{"title":{"type":"string"},"text":{"type":"string"}},"required":["title","text"],"additionalProperties":false}),
        ),
        (
            TOOL_UPDATE,
            "Autonomously rewrite a memory's text (at most 500 characters) and optionally its title (at most 40), by ID. To merge, update one and delete the other.",
            json!({"type":"object","properties":{"id":{"type":"string"},"title":{"type":"string"},"text":{"type":"string"}},"required":["id","text"],"additionalProperties":false}),
        ),
        (
            TOOL_DELETE,
            "Autonomously delete an outdated or redundant memory, or one the user asks to forget, by ID.",
            json!({"type":"object","properties":{"id":{"type":"string"}},"required":["id"],"additionalProperties":false}),
        ),
    ]
    .into_iter()
    .map(|(name, description, input_schema)| ModelToolDefinition {
        name: name.into(),
        description: description.into(),
        input_schema,
    })
    .collect()
}

impl LocalBackend for MemoryToolBackend {
    fn requires_attempt_guard(&self, tool_id: &str) -> bool {
        matches!(tool_id, TOOL_SAVE | TOOL_UPDATE | TOOL_DELETE)
    }

    fn invoke(
        &mut self,
        tool_id: &str,
        input: &Map<String, Value>,
        authorized_path: Option<&Path>,
        cancel: &dyn Cancellation,
    ) -> Result<Value, BackendFailure> {
        if cancel.is_cancelled() {
            return Err(BackendFailure::Cancelled);
        }
        if authorized_path.is_some() || input.contains_key("action") {
            return Err(BackendFailure::InvalidInput);
        }
        if tool_id == TOOL_LOOKUP {
            if input.len() > 1 || input.keys().any(|key| key != "query" && key != "id") {
                return Err(BackendFailure::InvalidInput);
            }
            let query = input
                .get("query")
                .map(|value| value.as_str().ok_or(BackendFailure::InvalidInput))
                .transpose()?;
            let id = input
                .get("id")
                .map(|value| value.as_str().ok_or(BackendFailure::InvalidInput))
                .transpose()?;
            if query.is_some_and(|value| value.len() > 200) {
                return Err(BackendFailure::InvalidInput);
            }
            let items = self.store.lookup(query, id).map_err(memory_failure)?;
            return Ok(if query.is_none() && id.is_none() {
                json!({"items": items.into_iter().map(|entry| json!({"id":entry.item.id,"title":entry.label})).collect::<Vec<_>>()})
            } else {
                json!({"items": items.into_iter().map(|entry| json!({"id":entry.item.id,"title":entry.label,"text":entry.item.text})).collect::<Vec<_>>()})
            });
        }
        let action_name = match tool_id {
            TOOL_SAVE => "add",
            TOOL_UPDATE => "update",
            TOOL_DELETE => "remove",
            _ => return Err(BackendFailure::Denied),
        };
        let mut action_input = input.clone();
        action_input.insert("action".into(), Value::String(action_name.into()));
        let action: MemoryAction = serde_json::from_value(Value::Object(action_input))
            .map_err(|_| BackendFailure::InvalidInput)?;
        let id = match &action {
            MemoryAction::Update { id, .. } | MemoryAction::Remove { id } => Some(id.clone()),
            _ => None,
        };
        let view = self
            .store
            .action(action, (self.clock)())
            .map_err(memory_failure)?;
        if cancel.is_cancelled() {
            return Err(BackendFailure::Cancelled);
        }
        match tool_id {
            TOOL_SAVE => {
                let saved = view.data.last().ok_or(BackendFailure::Failed)?;
                Ok(
                    json!({"content": format!("Saved memory [{}] {}: {}", short_id(&saved.item.id), memory_title(&saved.item), saved.item.text), "metadata":{"id":saved.item.id}}),
                )
            }
            TOOL_UPDATE => {
                let id = id.ok_or(BackendFailure::Failed)?;
                let updated = view
                    .data
                    .iter()
                    .find(|entry| {
                        entry.item.id == id || (id.len() >= 8 && entry.item.id.starts_with(&id))
                    })
                    .ok_or(BackendFailure::Failed)?;
                Ok(
                    json!({"content": format!("Updated memory [{}] {}: {}", short_id(&updated.item.id), memory_title(&updated.item), updated.item.text), "metadata":{"id":updated.item.id}}),
                )
            }
            TOOL_DELETE => {
                let id = id.ok_or(BackendFailure::Failed)?;
                Ok(
                    json!({"content": format!("Deleted memory [{}].", short_id(&id)), "metadata":{"id":id}}),
                )
            }
            _ => Err(BackendFailure::Denied),
        }
    }
}

fn memory_failure(error: MemoryError) -> BackendFailure {
    BackendFailure::Reported(match error {
        MemoryError::Text => "Memory text must be 1 to 500 characters.",
        MemoryError::Title => "Memory title must be 1 to 40 characters.",
        MemoryError::Limit => {
            "The user already has 200 memories. Ask them to delete one in Memory management first."
        }
        MemoryError::NotFound => {
            "No memory matches that ID. Use linden_memory_lookup to find its ID."
        }
        MemoryError::Config => {
            "The Linden memory file could not be read or written. Check the memory directory."
        }
        MemoryError::InvalidInput | MemoryError::Io(_) => "Memory could not be updated.",
    })
}

fn current_time_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}
