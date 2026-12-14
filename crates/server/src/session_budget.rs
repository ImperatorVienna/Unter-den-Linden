//! Read-only context budget for a fully projectable, quiescent model request.
//! The wire-size estimate is advisory; it is not a provider tokenizer result.

use super::{ApiError, ServerState};
use axum::extract::{Path, State};
use axum::Json;
use linden_feature_compaction::budget::{
    session_budget, BudgetSettings, ModelWindow, PromptTokenEstimate, SessionBudget,
};
use linden_model_adapter::{
    keep_replayable_reasoning, project_history, ModelGenerationOptions, ModelSettings,
};
use linden_protocol::{encode_request, ContentPart, TurnRequest};
use linden_session_store::MessageRecord;
use serde_json::{json, Value};
use std::sync::TryLockError;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BudgetEstimateError {
    UnprojectableHistory,
    UnsupportedMedia,
    InvalidModelRequest,
}

/// Estimate the same history projection and tool definitions used by a model
/// step. The caller must pass its post-refresh `ModelSettings`; the budget is
/// unavailable if media tokenization is unknown. An unknown model window
/// is reported as zero with no automatic-compaction ceiling. The
/// static estimate counts the whole encoded request; a settled provider usage
/// anchor is handled separately by `observed_settled_budget`.
pub(super) fn estimate_budget(
    history: &[MessageRecord],
    model: &ModelSettings,
    generation: &ModelGenerationOptions,
    window: ModelWindow,
    settings: BudgetSettings,
) -> Result<SessionBudget, BudgetEstimateError> {
    let mut projected =
        project_history(history).map_err(|_| BudgetEstimateError::UnprojectableHistory)?;
    // Measure what the step would send: reasoning the protocol cannot replay
    // is left out there too.
    keep_replayable_reasoning(model.protocol, &mut projected);
    if projected.iter().any(|message| {
        message
            .content
            .iter()
            .any(|part| matches!(part, ContentPart::Media(_)))
    }) {
        // Wire bytes do not describe image/video/document tokenization. A
        // remote URL can be short while its model context cost is large.
        return Err(BudgetEstimateError::UnsupportedMedia);
    }
    let mut request = TurnRequest::new(model.model_id.clone());
    request.system = model.system.clone();
    request.messages = projected;
    request.tools = model.tools.clone();
    request.max_output_tokens = model.max_output_tokens;
    request.tool_choice = generation.tool_choice.clone();
    request.temperature = generation.temperature;
    request.top_p = generation.top_p;
    request.stop = generation.stop.clone();
    let body = encode_request(model.protocol, &request)
        .map_err(|_| BudgetEstimateError::InvalidModelRequest)?
        .body;
    let bytes = serde_json::to_vec(&body)
        .map_err(|_| BudgetEstimateError::InvalidModelRequest)?
        .len();
    let estimated = u64::try_from(bytes.div_ceil(3)).unwrap_or(u64::MAX);
    Ok(session_budget(
        PromptTokenEstimate {
            measured: 0,
            estimated,
        },
        window,
        settings,
    ))
}

/// Dynamic tools and media cannot be reconstructed or tokenized safely by a
/// GET. After a completed model step, the selected provider's inclusive token
/// count is a truthful observed anchor for the context indicator. It becomes
/// unavailable if a new message, an unmeasured/imported assistant, or a model
/// switch follows that step.
fn observed_settled_budget(
    history: &[MessageRecord],
    model: &ModelSettings,
    window: ModelWindow,
    settings: BudgetSettings,
) -> Option<SessionBudget> {
    let last = history.last()?;
    if last.kind != "assistant"
        || last
            .body
            .pointer("/executor/version")
            .and_then(Value::as_u64)
            != Some(1)
        || last.body["finish_reason"].as_str() != Some("stop")
    {
        return None;
    }
    let selected = last
        .body
        .pointer("/executor/model_id")
        .and_then(Value::as_str);
    // A provider count without the selected model's identity cannot be used
    // after a model switch, even when the rest of the response is settled.
    if selected != Some(model.model_id.as_str()) {
        return None;
    }
    let usage = last.body.get("usage")?;
    let input = usage.get("input_tokens")?.as_u64()?;
    let output = usage.get("output_tokens")?.as_u64()?;
    let measured = usage.get("total_tokens")?.as_u64()?;
    // Some providers supply an inconsistent total. A lower value would make
    // the context indicator under-report usage, so refuse that anchor.
    if measured == 0 || measured < input.checked_add(output)? {
        return None;
    }
    Some(session_budget(
        PromptTokenEstimate {
            measured,
            estimated: 0,
        },
        window,
        settings,
    ))
}

/// Returns the budget for an idle core conversation.
pub(super) async fn get(
    State(state): State<ServerState>,
    Path(session_id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let active = state.active.lock().map_err(|_| {
        ApiError::unavailable_reason("Session activity cannot be verified for budget")
    })?;
    if active.contains(&session_id) {
        return Err(ApiError::unavailable_reason(
            "An active session has no stable budget snapshot",
        ));
    }
    let store = state.store.try_lock().map_err(|error| match error {
        TryLockError::WouldBlock => {
            ApiError::unavailable_reason("Session store is busy; budget snapshot is unavailable")
        }
        TryLockError::Poisoned(_) => {
            ApiError::unavailable_reason("Session store failed; budget snapshot is unavailable")
        }
    })?;
    let session = store
        .get_session(&session_id)?
        .ok_or_else(|| ApiError::session_not_found(session_id.clone()))?;
    if session.staged_revert
        || !store.inbox(&session_id)?.is_empty()
        || !store.pending_requests(&session_id)?.is_empty()
        || store
            .recoverable_claims()?
            .iter()
            .any(|claim| claim.session_id == session_id)
    {
        return Err(ApiError::unavailable_reason(
            "Session has pending work; its next model request cannot be projected",
        ));
    }
    let config = state
        .model_for_core_selection(store.core_model_id(&session_id)?.as_deref())
        .ok_or(ApiError::unavailable_reason(
            "Model configuration is unavailable for session budget",
        ))?;
    let history = store.messages(&session_id)?;
    drop(store);
    drop(active);

    let window = ModelWindow {
        input: 0,
        context: config.context_limit_tokens.map(u64::from).unwrap_or(0),
    };
    let settings = BudgetSettings {
        auto: config.auto_compaction,
        buffer: config.compaction_buffer_tokens,
        width_permille: state.compaction_width_permille(),
    };
    // A model that explicitly cannot use tools never receives the host's
    // dynamic tool catalogue, even when that catalogue is installed globally.
    // Its next request is therefore statically projectable without an observed
    // provider usage anchor.
    if config.supports_tools != Some(false)
        && (state.tool_factory.is_some() || state.mcp_bridge.is_some())
    {
        let observed = observed_settled_budget(&history, &config.settings, window, settings)
            .ok_or_else(|| {
                ApiError::unavailable_reason(
                    "Dynamic model context has no settled provider usage anchor",
                )
            })?;
        return Ok(Json(
            json!({ "data": with_parts(&state, &session_id, &config.settings.model_id, observed) }),
        ));
    }

    let budget = match estimate_budget(
        &history,
        &config.settings,
        &config.generation,
        window,
        settings,
    ) {
        Ok(budget) => budget,
        // A media URL or inline image has no reliable static token estimate.
        // A settled, selected-model provider usage record does give a measured
        // context anchor, but it becomes stale as soon as another message is
        // appended. Never use encoded URL/base64 bytes as its substitute.
        Err(BudgetEstimateError::UnsupportedMedia) => {
            observed_settled_budget(&history, &config.settings, window, settings).ok_or_else(
                || ApiError::unavailable_reason("Media token usage has no settled provider anchor"),
            )?
        }
        Err(error) => {
            return Err(match error {
                BudgetEstimateError::UnprojectableHistory => {
                    ApiError::unavailable_reason("Session history cannot be projected for budget")
                }
                BudgetEstimateError::UnsupportedMedia => unreachable!(),
                BudgetEstimateError::InvalidModelRequest => ApiError::unavailable_reason(
                    "Current model request cannot be encoded for budget",
                ),
            });
        }
    };
    Ok(Json(
        json!({ "data": with_parts(&state, &session_id, &config.settings.model_id, budget) }),
    ))
}

const FIXED_PARTS: [&str; 5] = ["system", "instructions", "memory", "tools", "mcp_tools"];

/// The budget with what the session's latest request to the same model
/// carried, by kind (`parts`): estimates of the system prompt,
/// instructions, memory and tool definitions, and the conversation as the
/// rest of the total. Estimates larger than the total are scaled down to it.
/// Without such a request (a new session, a restarted host, another model)
/// the budget has no parts.
fn with_parts(
    state: &ServerState,
    session_id: &str,
    model_id: &str,
    budget: SessionBudget,
) -> Value {
    let mut value = json!(budget);
    let recorded = state
        .context_parts
        .lock()
        .ok()
        .and_then(|all| all.get(session_id).cloned())
        .filter(|parts| parts["model_id"].as_str() == Some(model_id));
    let Some(recorded) = recorded else {
        return value;
    };
    let estimates = FIXED_PARTS.map(|key| recorded[key].as_u64().unwrap_or(0));
    let fixed = estimates
        .iter()
        .fold(0u64, |sum, part| sum.saturating_add(*part));
    let scale = |part: u64| {
        if fixed <= budget.used {
            part
        } else {
            u64::try_from(u128::from(part) * u128::from(budget.used) / u128::from(fixed))
                .unwrap_or(0)
        }
    };
    let mut parts = serde_json::Map::new();
    let mut shown = 0u64;
    for (key, part) in FIXED_PARTS.iter().zip(estimates) {
        let part = scale(part);
        shown = shown.saturating_add(part);
        parts.insert((*key).to_owned(), json!(part));
    }
    parts.insert("messages".into(), json!(budget.used.saturating_sub(shown)));
    value["parts"] = Value::Object(parts);
    value
}

#[cfg(test)]
mod tests {
    use super::*;
    use linden_protocol::{TextProtocol, ToolDefinition};
    use serde_json::json;

    #[test]
    fn estimator_counts_final_tool_definitions_for_selected_protocol() {
        let history = vec![MessageRecord {
            id: "msg_fixture".into(),
            session_id: "ses_fixture".into(),
            kind: "user".into(),
            body: json!({"text":"use the tool"}),
            seq: 1,
            created_at_ms: 1,
        }];
        let mut model = ModelSettings {
            protocol: TextProtocol::Responses,
            model_id: "selected-fixture-model".into(),
            system: vec!["Follow system rules.".into()],
            tools: Vec::new(),
            max_output_tokens: Some(512),
        };
        let window = ModelWindow {
            input: 32_000,
            context: 64_000,
        };
        let without_tools = estimate_budget(
            &history,
            &model,
            &ModelGenerationOptions::default(),
            window,
            BudgetSettings::default(),
        )
        .expect("base request is projectable");
        model.tools.push(ToolDefinition {
            name: "local_lookup".into(),
            description: "Look up a local fixture".into(),
            input_schema: json!({"type":"object","properties":{"key":{"type":"string"}}}),
        });
        let with_tools = estimate_budget(
            &history,
            &model,
            &ModelGenerationOptions::default(),
            window,
            BudgetSettings::default(),
        )
        .expect("tool request is projectable");
        assert!(with_tools.used > without_tools.used);
        assert_eq!(with_tools.window, 32_000);
        assert_eq!(with_tools.ceiling, Some(16_000));
    }
}
