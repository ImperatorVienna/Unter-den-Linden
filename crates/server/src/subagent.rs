//! Native child sessions. A child inherits its parent's mode and model.
use super::{new_id, now_ms, turn, ServerState};
use linden_protocol::ToolDefinition;
use linden_session_store::{
    Admission, AdmitInbox, CreateSession, CreateSubagentJob, Delivery, InboxKind, SessionInfo,
    SubagentJob,
};
use linden_tool_api::RequestKind;
use linden_tool_api::{
    Cancellation, ResolvedRequest, ToolCall, ToolExecutor, ToolFailure, ToolOutcome,
};
use serde_json::{json, Map, Value};
use std::{thread, time::Duration};
use tokio::runtime::Handle;

/// The tool as a session without an agent catalog sees it (only the built-in general agent).
pub(super) fn definition() -> ToolDefinition {
    definition_for(&[(
        "general".into(),
        Some("Delegate a focused task to a child session.".into()),
    )])
}

/// The tool lists the agents this session can hand work to, so the model knows what `agent` may be.
fn definition_for(agents: &[(String, Option<String>)]) -> ToolDefinition {
    let list = agents
        .iter()
        .map(|(id, description)| match description {
            Some(description) => format!("- {id}: {description}"),
            None => format!("- {id}"),
        })
        .collect::<Vec<_>>()
        .join("\n");
    ToolDefinition {
        name: "subagent".into(),
        description: format!("Delegate a self-contained task to a child conversation with its own context; returns sessionID, status and its final output. It uses this folder and model with at most these permissions, and may need approval. It cannot see this conversation, so prompt (up to 100000 characters) must say everything; description (up to 256) is its title. background: return at once and be told when it finishes. sessionID: continue an earlier child.\n\nAgents:\n{list}"),
        input_schema: json!({"type":"object","properties":{
            "agent":{"type":"string","enum":agents.iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>()},"description":{"type":"string"},"prompt":{"type":"string"},
            "model":{"type":"string"},"sessionID":{"type":"string"},"background":{"type":"boolean"}
        },"required":["agent","description","prompt"],"additionalProperties":false}),
    }
}

pub(super) struct SubagentTool {
    state: ServerState,
    parent: SessionInfo,
    catalog: Option<super::agent_catalog::AgentCatalog>,
    current_depth: u64,
    max_depth: u64,
}
impl SubagentTool {
    pub(super) fn new(
        state: ServerState,
        parent: SessionInfo,
        catalog: Option<super::agent_catalog::AgentCatalog>,
        current_depth: u64,
    ) -> Self {
        let max_depth = catalog.as_ref().map_or(1, |catalog| catalog.depth());
        Self {
            state,
            parent,
            catalog,
            current_depth,
            max_depth,
        }
    }
    /// This session's tool definition, listing the agents its catalog offers.
    pub(super) fn definition(&self) -> ToolDefinition {
        match &self.catalog {
            Some(catalog) => definition_for(&catalog.subagents()),
            None => definition(),
        }
    }

    fn decision(&self, agent: &str) -> &str {
        let mut result = "ask";
        if let Some(rules) = self.parent.permissions.as_ref().and_then(Value::as_array) {
            for rule in rules {
                if matches!(rule["action"].as_str(), Some("*" | "subagent"))
                    && (rule["resource"] == "*" || rule["resource"] == agent)
                    && matches!(rule["effect"].as_str(), Some("allow" | "ask" | "deny"))
                {
                    result = rule["effect"].as_str().unwrap_or("ask");
                }
            }
        }
        result
    }
    fn start(
        &self,
        input: &Map<String, Value>,
        attempt_id: &str,
    ) -> Result<SubagentJob, &'static str> {
        let prompt = input
            .get("prompt")
            .and_then(Value::as_str)
            .ok_or("invalid_subagent_input")?;
        let description = input
            .get("description")
            .and_then(Value::as_str)
            .ok_or("invalid_subagent_input")?;
        let agent = input
            .get("agent")
            .and_then(Value::as_str)
            .ok_or("invalid_subagent_input")?;
        let agent_spec = match &self.catalog {
            Some(catalog) => catalog
                .public_info(agent)
                .filter(|info| matches!(info["mode"].as_str(), Some("subagent" | "all")))
                .ok_or("subagent_agent_unavailable")?,
            None if agent == "general" => json!({"permissions":[]}),
            None => return Err("subagent_agent_unavailable"),
        };
        if prompt.trim().is_empty()
            || prompt.len() > 100_000
            || description.trim().is_empty()
            || description.len() > 256
            || input.keys().any(|key| {
                !matches!(
                    key.as_str(),
                    "agent" | "description" | "prompt" | "model" | "sessionID" | "background"
                )
            })
            || input
                .get("background")
                .is_some_and(|value| !value.is_boolean())
        {
            return Err("invalid_subagent_input");
        }
        let handle = Handle::try_current().map_err(|_| "subagent_runtime_unavailable")?;
        let mut store = self
            .state
            .store
            .lock()
            .map_err(|_| "subagent_store_unavailable")?;
        let selected = store
            .core_model_id(&self.parent.id)
            .map_err(|_| "subagent_store_unavailable")?;
        let parent_model =
            super::core_model_status(&self.state, selected.as_deref())["model"].clone();
        if !parent_model.is_object() {
            return Err("subagent_model_unavailable");
        }
        let parent_model = &parent_model;
        if input
            .get("model")
            .is_some_and(|value| value.as_str() != parent_model["id"].as_str())
            || agent_spec.get("model").is_some_and(|model| {
                model["providerID"] != parent_model["providerID"]
                    || model["id"] != parent_model["id"]
            })
        {
            return Err("subagent_model_unavailable");
        }
        let mut permissions = self.parent.permissions.clone().unwrap_or_else(|| json!([]));
        let rules = permissions
            .as_array_mut()
            .ok_or("subagent_permissions_invalid")?;
        if let Some(agent_rules) = agent_spec["permissions"].as_array() {
            rules.extend(
                agent_rules
                    .iter()
                    .filter(|rule| rule["effect"] != "allow")
                    .cloned(),
            );
        }
        let (id, reuse_existing_child) = match input.get("sessionID") {
            Some(Value::String(id)) => (id.clone(), true),
            Some(_) => return Err("invalid_subagent_input"),
            None => (new_id("ses_"), false),
        };
        let created = now_ms();
        let message_id = new_id("msg_");
        let notification_id = new_id("msg_");
        let job = store
            .create_subagent_job(CreateSubagentJob {
                attempt_id: attempt_id.to_owned(),
                parent_id: self.parent.id.clone(),
                child: CreateSession {
                    id,
                    parent_id: Some(self.parent.id.clone()),
                    directory: Some(self.parent.directory.clone()),
                    title: Some(description.to_owned()),
                    permissions: Some(permissions),
                    metadata: None,
                    now_ms: created,
                },
                agent: agent.into(),
                reuse_existing_child,
                input: Value::Object(input.clone()),
                background: input.get("background").and_then(Value::as_bool) == Some(true),
                prompt_id: message_id.clone(),
                prompt: json!({"id":message_id,
                    "text":format!("You are a subagent spawned by another session.\n{prompt}"),
                    "type":"user","files":[],"agents":[],"skills":[],"time":{"created":created}}),
                notification_id,
                now_ms: created,
            })
            .map_err(|_| "subagent_create_failed")?;
        drop(store);
        let _guard = handle.enter();
        Self::watch_job(&self.state, job.clone(), false);
        // Once the job transaction commits, a schedule failure must not be
        // recorded as a completed tool error: the child prompt is durable.
        // The watcher retries admission while the parent waits/continues.
        let _ = turn::schedule(&self.state, &job.child_id);
        Ok(job)
    }
    fn result(state: &ServerState, id: &str) -> Result<Option<Value>, &'static str> {
        let store = state
            .store
            .lock()
            .map_err(|_| "subagent_store_unavailable")?;
        if store
            .get_session(id)
            .map_err(|_| "subagent_store_unavailable")?
            .is_none()
        {
            return Err("subagent_session_unavailable");
        }
        let Some(outcome) = store
            .session_state(id)
            .map_err(|_| "subagent_store_unavailable")?
            .idle_outcome
        else {
            return Ok(None);
        };
        let output = store
            .messages(id)
            .map_err(|_| "subagent_store_unavailable")?
            .iter()
            .filter(|message| message.kind == "assistant")
            .flat_map(|message| message.body["parts"].as_array().into_iter().flatten())
            .filter(|part| part["type"] == "text")
            .filter_map(|part| part["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n");
        let status = match outcome.as_str() {
            "succeeded" => "completed",
            "interrupted" => "stopped",
            _ => "failed",
        };
        Ok(Some(
            json!({"sessionID":id,"status":status,"output":output}),
        ))
    }
    fn wait_result(&self, child_id: &str, cancel: &dyn Cancellation) -> Result<Value, ToolFailure> {
        loop {
            if cancel.is_cancelled() {
                let _ = turn::interrupt(&self.state, child_id, None);
                return Err(ToolFailure::Cancelled);
            }
            match Self::result(&self.state, child_id) {
                Ok(Some(result)) => return Ok(result),
                Ok(None) => thread::sleep(Duration::from_millis(25)),
                Err(code) => return Err(ToolFailure::Failed(code.into())),
            }
        }
    }

    /// A watcher is a volatile wake mechanism, never the durable notification.
    /// The job's immutable notification ID makes restart and duplicate watcher
    /// races safe after a child has committed its terminal outcome.
    pub(super) fn watch_job(state: &ServerState, job: SubagentJob, allow_recovery: bool) {
        let state = state.clone();
        let Ok(handle) = Handle::try_current() else {
            return;
        };
        handle.spawn(async move {
            let mut child_poll = Duration::from_millis(25);
            loop {
                tokio::time::sleep(child_poll).await;
                let result = match Self::result(&state, &job.child_id) {
                    Ok(Some(value)) => value,
                    Ok(None) => {
                        let pending_start = state.store.lock().ok().is_some_and(|store| {
                            !store.has_execution_claim(&job.child_id).unwrap_or(true)
                                && store.inbox(&job.child_id).ok().is_some_and(|items| {
                                    items.iter().any(|item| item.id == job.prompt_id)
                                })
                        });
                        if pending_start {
                            child_poll = if turn::schedule(&state, &job.child_id).is_ok() {
                                Duration::from_millis(100)
                            } else {
                                child_poll
                                    .saturating_mul(2)
                                    .max(Duration::from_millis(250))
                                    .min(Duration::from_secs(5))
                            };
                        } else {
                            child_poll = Duration::from_millis(250);
                        }
                        continue;
                    }
                    Err(_) => return,
                };
                let mut wake_plain = false;
                if job.background && result["status"] != "stopped" {
                    let Ok(mut store) = state.store.lock() else {
                        return;
                    };
                    let created = now_ms();
                    let admission = store.admit_inbox(AdmitInbox {
                        id: job.notification_id.clone(),
                        session_id: job.parent_id.clone(),
                        kind: InboxKind::Synthetic,
                        payload: json!({"id":job.notification_id,
                            "text":format!("Subagent {} finished: {}", job.child_id, result),
                            "type":"synthetic","time":{"created":created}}),
                        delivery: Delivery::Steer,
                        now_ms: created,
                    });
                    wake_plain = matches!(
                        admission,
                        Ok(Admission::Enqueued(_) | Admission::AlreadyPending(_))
                    );
                    if admission.is_err() {
                        return;
                    }
                }
                // The original foreground parent may still be waiting in this
                // process. Never spend a recovery attempt while it is active.
                let mut wake_delay = Duration::from_millis(25);
                loop {
                    let active = state
                        .active
                        .lock()
                        .ok()
                        .map(|runs| runs.contains(&job.parent_id));
                    if active != Some(false) {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }
                    let parent_claimed = state
                        .store
                        .lock()
                        .ok()
                        .and_then(|store| store.has_execution_claim(&job.parent_id).ok());
                    if parent_claimed == Some(true) {
                        if !allow_recovery {
                            return;
                        }
                        let unfinished_descendant = state
                            .store
                            .lock()
                            .ok()
                            .and_then(|store| {
                                store.has_unfinished_descendant_work(&job.parent_id).ok()
                            })
                            .unwrap_or(true);
                        if !unfinished_descendant {
                            match turn::schedule_recovery(&state, &job.parent_id) {
                                Ok(Some(_)) => return,
                                Ok(None) => {
                                    state.publish(
                                        "session.execution.failed",
                                        json!({"sessionID":job.parent_id,"error":{
                                            "type":"aborted",
                                            "message":"Execution was interrupted repeatedly and will not be resumed automatically."
                                        }}),
                                    );
                                    return;
                                }
                                Err(_) => {}
                            }
                        }
                    } else if parent_claimed == Some(false) {
                        let notice_still_pending = state
                            .store
                            .lock()
                            .ok()
                            .and_then(|store| store.inbox(&job.parent_id).ok())
                            .is_some_and(|items| {
                                items.iter().any(|item| item.id == job.notification_id)
                            });
                        if !wake_plain
                            || !notice_still_pending
                            || turn::schedule(&state, &job.parent_id).is_ok()
                        {
                            return;
                        }
                    }
                    wake_delay = wake_delay
                        .saturating_mul(2)
                        .max(Duration::from_millis(250))
                        .min(Duration::from_secs(5));
                    tokio::time::sleep(wake_delay).await;
                }
            }
        });
    }
}
impl ToolExecutor for SubagentTool {
    fn requires_attempt_guard(&self, _call: &ToolCall) -> bool {
        true
    }

    fn recover_started(
        &mut self,
        call: &ToolCall,
        attempt_id: &str,
        cancel: &dyn Cancellation,
    ) -> Result<Option<ToolOutcome>, ToolFailure> {
        let job = self
            .state
            .store
            .lock()
            .map_err(|_| ToolFailure::Failed("subagent_store_unavailable".into()))?
            .subagent_job(attempt_id)
            .map_err(|_| ToolFailure::Failed("subagent_store_unavailable".into()))?;
        let Some(job) = job else { return Ok(None) };
        if job.parent_id != self.parent.id || job.input != call.input {
            return Ok(None);
        }
        if job.background {
            return Ok(Some(ToolOutcome::Complete(json!({
                "sessionID":job.child_id,"status":"running","output":""
            }))));
        }
        self.wait_result(&job.child_id, cancel)
            .map(|result| Some(ToolOutcome::Complete(result)))
    }

    fn execute_with_attempt(
        &mut self,
        call: &ToolCall,
        response: Option<&ResolvedRequest>,
        attempt_id: &str,
        cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        if cancel.is_cancelled() {
            return Err(ToolFailure::Cancelled);
        }
        let Some(input) = call.input.as_object() else {
            return Ok(ToolOutcome::Failed("invalid_subagent_input".into()));
        };
        if self.current_depth >= self.max_depth {
            return Ok(ToolOutcome::Failed("subagent depth limit reached".into()));
        }
        let agent = input.get("agent").and_then(Value::as_str).unwrap_or("");
        match (self.decision(agent), response) {
            ("deny", _) => return Ok(ToolOutcome::Failed("approval_denied".into())),
            ("ask", None) => {
                return Ok(ToolOutcome::Pause {
                    kind: RequestKind::Permission,
                    payload: json!({"action":"subagent","resources":[agent],"tool":"subagent"}),
                });
            }
            (_, Some(answer))
                if answer.kind == RequestKind::Permission
                    && matches!(answer.response["decision"].as_str(), Some("once" | "allow")) => {}
            (_, Some(_)) => return Ok(ToolOutcome::Failed("approval_denied".into())),
            _ => {}
        }
        let job = match self.start(input, attempt_id) {
            Ok(job) => job,
            Err(code) => return Ok(ToolOutcome::Failed(code.into())),
        };
        if job.background {
            return Ok(ToolOutcome::Complete(
                json!({"sessionID":job.child_id,"status":"running","output":""}),
            ));
        }
        self.wait_result(&job.child_id, cancel)
            .map(ToolOutcome::Complete)
    }

    fn execute(
        &mut self,
        _call: &ToolCall,
        _response: Option<&ResolvedRequest>,
        _cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        // A direct call has no durable parent tool-attempt identity. It cannot
        // safely create a recoverable child on this path.
        Ok(ToolOutcome::Failed("subagent_attempt_unavailable".into()))
    }
}

#[cfg(test)]
mod definition_tests {
    use super::definition_for;

    #[test]
    fn lists_the_agents_the_session_can_use() {
        let definition = definition_for(&[
            ("explore".into(), Some("Read-only exploration.".into())),
            ("reviewer".into(), None),
        ]);
        assert!(definition
            .description
            .ends_with("Agents:\n- explore: Read-only exploration.\n- reviewer"));
        assert_eq!(
            definition.input_schema["properties"]["agent"]["enum"],
            serde_json::json!(["explore", "reviewer"])
        );
    }
}
