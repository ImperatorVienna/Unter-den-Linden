//! Controls on a core conversation: interrupt, compact, wait for it to go
//! idle, switch its agent, and read one message.

#[cfg(feature = "coding")]
use super::session_move;
use super::{
    compaction, interrupt, lock_store, now_ms, parse_body, prompt_api::core_session, ApiError,
    ServerState, StoreError,
};
use axum::body::Bytes;
use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::Response;
use axum::Json;
use linden_session_store::InboxKind;
use serde::Deserialize;
use serde_json::{json, Value};
use std::time::{Duration, Instant};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct InterruptInput {
    /// Wake steered input and the first queued control after stopping.
    #[serde(default)]
    resume: bool,
}

/// Stops the current step, or dismisses a question the conversation is
/// parked on. The body is optional.
pub(super) async fn interrupt(
    State(state): State<ServerState>,
    Path(id): Path<String>,
    body: Bytes,
) -> Result<Json<Value>, ApiError> {
    let resume = if body.is_empty() {
        false
    } else {
        serde_json::from_slice::<InterruptInput>(&body)
            .map_err(|_| ApiError::invalid("Invalid session interrupt body"))?
            .resume
    };
    core_session(&*lock_store(&state)?, &id)?;
    let interrupted = interrupt::interrupt_session(&state, &id, resume)?;
    Ok(Json(json!({ "interrupted": interrupted })))
}

/// Queues a summary of the conversation with its current model and wakes a
/// step for it. Steered by default.
pub(super) async fn compact(
    State(state): State<ServerState>,
    Path(id): Path<String>,
    input: Result<Json<compaction::CompactInput>, JsonRejection>,
) -> Result<Response, ApiError> {
    let input = parse_body(input)?;
    state.refresh_cloud_models(super::CLOUD_MODEL_MAX_AGE).await;
    compaction::admit(&state, &id, input, |state, store, session| {
        core_session(store, &session.id)?;
        let selected = store.core_model_id(&session.id)?;
        state
            .model_for_core_selection(selected.as_deref())
            .map(|_| ())
            .ok_or_else(|| ApiError::unavailable_reason("Session model has no executable runtime"))
    })
}

/// How long a queued move may wait to start once nothing runs.
const MOVE_START_WINDOW: Duration = Duration::from_secs(15);

/// Returns 204 once the conversation runs nothing in this process and no move
/// waits to be applied; the caller then rereads what it needs.
pub(super) async fn wait(
    State(state): State<ServerState>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    core_session(&*lock_store(&state)?, &id)?;
    let mut idle_since = None;
    loop {
        let running = state
            .active
            .lock()
            .map_err(|_| ApiError::unavailable())?
            .contains(&id);
        let pending = lock_store(&state)?.inbox(&id)?;
        let pending_move = pending.iter().any(|item| item.kind == InboxKind::Move);
        #[cfg(feature = "coding")]
        if !running
            && pending.len() == 1
            && pending[0].kind == InboxKind::Move
            && session_move::validated_core_destination(&pending[0]).is_none()
        {
            return Err(ApiError::unavailable_reason(
                "Session move destination is no longer valid",
            ));
        }
        if !running && !pending_move {
            return Ok(StatusCode::NO_CONTENT);
        }
        if running {
            idle_since = None;
        } else if idle_since.get_or_insert_with(Instant::now).elapsed() > MOVE_START_WINDOW {
            return Err(ApiError::unavailable_reason("Session move remains pending"));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AgentInput {
    agent: String,
}

/// Switches the agent of an idle conversation. Folder access is checked
/// separately from the selected agent.
pub(super) async fn select_agent(
    State(state): State<ServerState>,
    Path(id): Path<String>,
    input: Result<Json<AgentInput>, JsonRejection>,
) -> Result<StatusCode, ApiError> {
    let AgentInput { agent } = parse_body(input)?;
    if agent.trim().is_empty() {
        return Err(ApiError::invalid("Agent must not be empty"));
    }
    let catalog = state
        .agent_catalog
        .as_deref()
        .ok_or_else(|| ApiError::unavailable_reason("Agent switching requires an agent catalog"))?
        .live()
        .map_err(|_| {
            ApiError::unavailable_reason("Agent configuration is invalid or unavailable")
        })?;
    // The chat agent is open to a conversation with folders too.
    if !catalog.is_chat(&agent)
        && !catalog
            .public_info(&agent)
            .is_some_and(|info| matches!(info["mode"].as_str(), Some("primary" | "all")))
    {
        return Err(ApiError {
            status: StatusCode::NOT_FOUND,
            tag: "AgentNotFoundError",
            message: "Agent not found",
            id: Some(agent),
        });
    }
    // A run takes this gate before it claims the session, so an agent change
    // never lands in the middle of a step.
    let active = state.active.lock().map_err(|_| ApiError::unavailable())?;
    if active.contains(&id) {
        return Err(ApiError::from(StoreError::Busy(id)));
    }
    let previous = {
        let mut store = lock_store(&state)?;
        core_session(&store, &id)?;
        store.switch_agent(&id, &agent, now_ms())?
    };
    drop(active);
    if previous.as_deref() != Some(agent.as_str()) {
        state.publish(
            "session.agent.selected",
            json!({"sessionID": id, "agent": agent, "previous": previous}),
        );
    }
    Ok(StatusCode::NO_CONTENT)
}

/// One message of the conversation, in the same shape as the message list.
pub(super) async fn message(
    State(state): State<ServerState>,
    Path((id, message_id)): Path<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    let message = lock_store(&state)?
        .messages(&id)?
        .into_iter()
        .find(|message| message.id == message_id)
        .ok_or(ApiError {
            status: StatusCode::NOT_FOUND,
            tag: "NotFoundError",
            message: "Message not found",
            id: Some(message_id),
        })?;
    Ok(Json(
        json!({ "data": linden_session_store::readable_record(message) }),
    ))
}
