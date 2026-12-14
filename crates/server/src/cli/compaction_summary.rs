//! The host-designated compaction summary service (`--compaction-mcp-service`).
//! The core keeps the transcript, the summary prompt, rolling chunks and the
//! retry question; the service chooses the model that writes each summary.
//!
//! Contract (two tools on the service):
//! - `plan {conversation, needed}` → `{inputBudgetTokens}`: the transcript budget
//!   of the model the service will use for this many needed tokens.
//! - `summarize {conversation, needed, prompt}` → `{summary}`: one summary
//!   request; a tool error (`isError`) fails the compaction with its text.
//!
//! `conversation` is the conversation's own model: its catalogue ID, or
//! `local/<ID>` for a local model. The service is never shown to a model.

use linden_executor::compaction::{GeneratedSummary, SummaryGenerator};
use linden_executor::ModelFailure;
use linden_mcp_runtime::{ConnectionState, RuntimeError};
use linden_mcp_tool_bridge::McpToolBridge;
use linden_server::{CompactionBackendSelection, ConversationModel, ExternalSummaryBackend};
use linden_tool_api::Cancellation;
use rmcp::model::CallToolResponse;
use serde_json::{json, Map, Value};
use tokio::runtime::Handle;

/// Disabled or not registered: the conversation's model summarizes by itself.
/// Registered and enabled: the service writes every summary, and a failure
/// asks whether to retry; the core never silently switches to another model.
pub(super) fn select(
    handle: &Handle,
    bridges: &[McpToolBridge],
    service: &str,
    model: &ConversationModel,
) -> Result<CompactionBackendSelection, String> {
    let host =
        bridges.iter().find_map(
            |bridge| match handle.block_on(bridge.runtime().status(service)) {
                Ok(status) => Some((bridge, status.state)),
                Err(_) => None,
            },
        );
    let Some((bridge, state)) = host else {
        return Ok(CompactionBackendSelection::CurrentModel);
    };
    if state == ConnectionState::Disabled {
        return Ok(CompactionBackendSelection::CurrentModel);
    }
    let conversation = if model.local {
        format!("local/{}", model.id)
    } else {
        model.id.clone()
    };
    Ok(CompactionBackendSelection::External(
        ExternalSummaryBackend {
            backend_id: format!("mcp:{service}"),
            // Sized for each run by `plan`; zero fails closed if it never is.
            input_budget_tokens: 0,
            generator: Box::new(ServiceSummary {
                bridge: bridge.clone(),
                service: service.to_owned(),
                conversation,
                needed: 0,
            }),
        },
    ))
}

struct ServiceSummary {
    bridge: McpToolBridge,
    service: String,
    conversation: String,
    needed: u64,
}

impl ServiceSummary {
    fn call(
        &self,
        tool: &str,
        arguments: Value,
        cancel: &dyn Cancellation,
    ) -> Result<Map<String, Value>, ModelFailure> {
        let Value::Object(arguments) = arguments else {
            return Err(ModelFailure::Failed("invalid compaction request".into()));
        };
        let response = self
            .bridge
            .call_host_service(&self.service, tool, arguments, cancel)
            .map_err(|error| match error {
                RuntimeError::Cancelled => ModelFailure::Cancelled,
                _ => ModelFailure::Failed("compaction service unavailable".into()),
            })?;
        let CallToolResponse::Complete(result) = response else {
            return Err(ModelFailure::Failed(
                "compaction service unavailable".into(),
            ));
        };
        let result = serde_json::to_value(result)
            .map_err(|_| ModelFailure::Failed("compaction service unavailable".into()))?;
        if result["isError"] == true {
            let text = result["content"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|part| part["text"].as_str())
                .collect::<Vec<_>>()
                .join("\n");
            return Err(ModelFailure::Failed(if text.is_empty() {
                "compaction-failed".into()
            } else {
                text.chars().take(512).collect()
            }));
        }
        match result.get("structuredContent") {
            Some(Value::Object(content)) => Ok(content.clone()),
            _ => Err(ModelFailure::Failed(
                "compaction service unavailable".into(),
            )),
        }
    }
}

impl SummaryGenerator for ServiceSummary {
    fn input_budget(
        &mut self,
        needed_tokens: u64,
        cancel: &dyn Cancellation,
    ) -> Result<Option<u64>, ModelFailure> {
        self.needed = needed_tokens;
        let planned = self.call(
            "plan",
            json!({"conversation": self.conversation, "needed": needed_tokens}),
            cancel,
        )?;
        planned
            .get("inputBudgetTokens")
            .and_then(Value::as_u64)
            .filter(|budget| *budget > 0)
            .map(Some)
            .ok_or_else(|| ModelFailure::Failed("compaction service unavailable".into()))
    }

    /// The host bills its own summary request; it adds nothing to the session's usage.
    fn summarize(
        &mut self,
        prompt: &str,
        cancel: &dyn Cancellation,
    ) -> Result<GeneratedSummary, ModelFailure> {
        let written = self.call(
            "summarize",
            json!({"conversation": self.conversation, "needed": self.needed, "prompt": prompt}),
            cancel,
        )?;
        written
            .get("summary")
            .and_then(Value::as_str)
            .map(GeneratedSummary::from_host)
            .ok_or_else(|| ModelFailure::Failed("compaction service unavailable".into()))
    }
}
