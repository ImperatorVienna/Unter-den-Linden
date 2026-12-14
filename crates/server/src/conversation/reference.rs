//! Read a conversation explicitly referenced by the user without copying its history into the prompt.

use crate::{lock_store, ServerState};
use linden_protocol::ToolDefinition;
use linden_tool_api::{
    Cancellation, ResolvedRequest, ToolCall, ToolExecutor, ToolFailure, ToolOutcome,
};
use serde_json::{json, Value};

const TOOL: &str = "conversation_read";

pub(crate) fn definition() -> ToolDefinition {
    ToolDefinition {
        name: TOOL.into(),
        description: "Read a conversation the user referenced as [[linden-conversation:SESSION_ID]], in numbered chunks; call again with next_offset until none remains.".into(),
        input_schema: json!({"type":"object","properties":{"session_id":{"type":"string"},"offset":{"type":"integer","minimum":0},"limit":{"type":"integer","minimum":1,"maximum":10}},"required":["session_id"],"additionalProperties":false}),
    }
}

fn text(body: &Value) -> String {
    if let Some(text) = body.get("text").and_then(Value::as_str) {
        return text.to_owned();
    }
    body.get("parts")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|part| {
            (part.get("type")?.as_str()? == "text")
                .then(|| part.get("text")?.as_str())
                .flatten()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

pub(crate) fn has_marker(body: &Value) -> bool {
    text(body).contains("[[linden-conversation:")
}

pub(crate) struct ConversationReferenceTool {
    state: ServerState,
    session_id: String,
}

impl ConversationReferenceTool {
    pub(crate) fn new(state: ServerState, session_id: String) -> Self {
        Self { state, session_id }
    }
}

impl ToolExecutor for ConversationReferenceTool {
    fn execute(
        &mut self,
        call: &ToolCall,
        _response: Option<&ResolvedRequest>,
        cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        if cancel.is_cancelled() {
            return Err(ToolFailure::Cancelled);
        }
        if call.name != TOOL {
            return Ok(ToolOutcome::Failed("tool_not_registered".into()));
        }
        let Some(target) = call.input.get("session_id").and_then(Value::as_str) else {
            return Ok(ToolOutcome::Failed("session_id required".into()));
        };
        let offset = call
            .input
            .get("offset")
            .and_then(Value::as_u64)
            .unwrap_or(0) as usize;
        let limit = call
            .input
            .get("limit")
            .and_then(Value::as_u64)
            .unwrap_or(5)
            .clamp(1, 10) as usize;
        let store = lock_store(&self.state)
            .map_err(|_| ToolFailure::Failed("session store unavailable".into()))?;
        let marker = format!("[[linden-conversation:{target}]]");
        let allowed = store
            .messages(&self.session_id)
            .map_err(|_| ToolFailure::Failed("session store unavailable".into()))?
            .iter()
            .any(|message| message.kind == "user" && text(&message.body).contains(&marker));
        if !allowed {
            return Ok(ToolOutcome::Failed(
                "Conversation was not referenced by the user".into(),
            ));
        }
        let records = match store.messages(target) {
            Ok(records) => records,
            Err(_) => {
                return Ok(ToolOutcome::Failed(
                    "Referenced conversation is unavailable".into(),
                ))
            }
        };
        let messages = records
            .iter()
            .filter(|record| matches!(record.kind.as_str(), "user" | "assistant"))
            .flat_map(|record| {
                let content = text(&record.body).chars().collect::<Vec<_>>();
                content
                    .chunks(4000)
                    .enumerate()
                    .map(|(part, chunk)| {
                        json!({"role":record.kind,"message_id":record.id,"part":part,"text":chunk.iter().collect::<String>()})
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        let total = messages.len();
        let page = messages
            .into_iter()
            .skip(offset)
            .take(limit)
            .collect::<Vec<_>>();
        let next_offset = (offset + page.len() < total).then_some(offset + page.len());
        Ok(ToolOutcome::Complete(
            json!({"messages":page,"total":total,"next_offset":next_offset}),
        ))
    }
}
