//! Goal mode: the core keeps a session working toward the user's goal across
//! turns. After each turn it decides whether to queue a continuation; the
//! model reports completion with evidence through `goal_complete`; only the
//! user sets, pauses, resumes or clears the goal. Design:
//! `docs/background-jobs-and-goals-design.zh-CN.md` section 3.

use super::{lock_store, new_id, now_ms, turn, ApiError, ServerState};
use axum::extract::{rejection::JsonRejection, Path, State};
use axum::http::StatusCode;
use axum::Json;
use linden_protocol::ToolDefinition;
use linden_session_store::{
    Admission, AdmitInbox, Delivery, Goal, GoalStatus, InboxKind, SessionStore, SetGoal,
};
use linden_tool_api::{
    Cancellation, ResolvedRequest, ToolCall, ToolExecutor, ToolFailure, ToolOutcome,
};
use serde::Deserialize;
use serde_json::{json, Value};

pub(super) const GET_TOOL: &str = "goal_get";
pub(super) const COMPLETE_TOOL: &str = "goal_complete";
/// Automatic continuations in a row before the goal pauses for the user.
pub(super) const MAX_CONTINUATIONS: u32 = 50;

const CONTINUE_TEXT: &str = "Continue working toward the goal. First review what is done and what is left, then do the next step. Call goal_complete only after checking every part of the goal against evidence. If the budget or a blocker keeps you from going on, say what is done and what blocks you, then stop.";
const START_TEXT: &str = "Start working toward the goal the user set. Call goal_complete only after checking every part of it against evidence.";
const BUDGET_TEXT: &str = "The goal's budget is used up. Do no more substantive work on it: summarize what is done, what is left and what blocks it, then stop.";

pub(super) fn definitions() -> Vec<ToolDefinition> {
    vec![
        ToolDefinition {
            name: GET_TOOL.into(),
            description: "Read this conversation's goal, its status and budget use.".into(),
            input_schema: json!({"type":"object","properties":{},"additionalProperties":false}),
        },
        ToolDefinition {
            name: COMPLETE_TOOL.into(),
            description: "Mark the goal done, only once every part is done and checked. evidence names what shows it: files, commands and results, tests.".into(),
            input_schema: json!({
                "type":"object",
                "properties":{"evidence":{"type":"string","minLength":1,"maxLength":8000}},
                "required":["evidence"],
                "additionalProperties":false
            }),
        },
    ]
}

pub(super) fn goal_json(goal: &Goal, now: i64) -> Value {
    json!({
        "id": goal.goal_id,
        "objective": goal.objective,
        "status": goal.status.as_str(),
        "tokenBudget": goal.token_budget,
        "tokensUsed": goal.tokens_used,
        "timeBudgetMs": goal.time_budget_ms,
        "timeUsedMs": goal.time_used_at(now),
        "continuations": goal.continuations,
        "reason": goal.reason,
        "evidence": goal.evidence,
        "time": {"created": goal.created_at_ms, "updated": goal.updated_at_ms},
    })
}

/// The goal as the model's context sees it, while the session has one.
pub(super) fn instruction_value(store: &SessionStore, session_id: &str) -> Option<Value> {
    store
        .goal(session_id)
        .ok()
        .flatten()
        .map(|goal| json!({"objective": goal.objective, "status": goal.status.as_str()}))
}

/// Tokens the session has used so far, when every step reported usage.
fn tokens_now(store: &SessionStore, session_id: &str) -> Option<u64> {
    store.session_usage(session_id).ok().flatten().map(|usage| {
        usage
            .input
            .saturating_add(usage.output)
            .saturating_add(usage.reasoning)
            .saturating_add(usage.cache_read)
            .saturating_add(usage.cache_write)
    })
}

fn publish(state: &ServerState, session_id: &str, goal: Option<&Goal>) {
    let now = now_ms();
    state.publish(
        "session.goal.updated",
        json!({"sessionID": session_id, "goal": goal.map(|goal| goal_json(goal, now))}),
    );
}

/// Queues a goal notice and starts a turn once the session is idle.
fn queue_turn(state: &ServerState, session_id: &str, text: &str) -> bool {
    let id = new_id("msg_");
    let created = now_ms();
    let admitted = lock_store(state).ok().map(|mut store| {
        store.admit_inbox(AdmitInbox {
            id: id.clone(),
            session_id: session_id.to_owned(),
            kind: InboxKind::Synthetic,
            payload: json!({"id": id, "text": text, "type": "synthetic", "time": {"created": created}}),
            delivery: Delivery::Queue,
            now_ms: created,
        })
    });
    if !matches!(
        admitted,
        Some(Ok(Admission::Enqueued(_) | Admission::AlreadyPending(_)))
    ) {
        return false;
    }
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return false;
    };
    handle.spawn(turn::wake_when_idle(
        state.clone(),
        session_id.to_owned(),
        id,
    ));
    true
}

/// How a turn ended, for the goal.
#[derive(Debug)]
pub(super) enum TurnEnd {
    /// Finished; `steps` model steps (one step means no tool was called).
    Completed {
        steps: usize,
    },
    /// Waiting for an approval, a question or a control item.
    Waiting,
    /// Stopped by the user.
    Stopped,
    Failed(String),
}

/// Called when a turn of the session has ended. Runs once the session is
/// idle, so a continuation never races the turn that just ended.
pub(super) fn after_turn(state: &ServerState, session_id: &str, end: TurnEnd) {
    if matches!(end, TurnEnd::Waiting) {
        return;
    }
    let active = lock_store(state)
        .ok()
        .and_then(|store| store.goal(session_id).ok().flatten())
        .is_some_and(|goal| goal.status == GoalStatus::Active);
    if !active {
        return;
    }
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return;
    };
    let state = state.clone();
    let session_id = session_id.to_owned();
    handle.spawn(async move {
        for _ in 0..600 {
            let busy = state
                .active
                .lock()
                .map_or(true, |runs| runs.contains(&session_id));
            if !busy {
                decide(&state, &session_id, &end);
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    });
}

fn decide(state: &ServerState, session_id: &str, end: &TurnEnd) {
    let now = now_ms();
    let mut store = match lock_store(state) {
        Ok(store) => store,
        Err(_) => return,
    };
    let Some(goal) = store.goal(session_id).ok().flatten() else {
        return;
    };
    if goal.status != GoalStatus::Active {
        return;
    }
    let tokens = tokens_now(&store, session_id);
    let Ok(Some(goal)) = store.record_goal_usage(session_id, &goal.goal_id, tokens, now) else {
        return;
    };
    let pause = |store: &mut SessionStore, reason: &str| {
        store
            .settle_goal(
                session_id,
                Some(&goal.goal_id),
                GoalStatus::Paused,
                Some(reason),
                None,
                now,
            )
            .ok()
            .flatten()
    };
    let steps = match end {
        TurnEnd::Waiting => return,
        TurnEnd::Stopped => {
            let paused = pause(&mut store, "Stopped by the user.");
            drop(store);
            publish(state, session_id, paused.as_ref());
            return;
        }
        TurnEnd::Failed(message) => {
            let paused = pause(&mut store, &format!("A turn failed: {message}"));
            drop(store);
            publish(state, session_id, paused.as_ref());
            return;
        }
        TurnEnd::Completed { steps } => *steps,
    };
    // A user message since the last continuation starts the count again;
    // otherwise this turn was a continuation and must have made progress.
    let user_wrote = goal.last_continued_at_ms.is_some_and(|continued| {
        store.messages(session_id).is_ok_and(|messages| {
            messages
                .iter()
                .any(|message| message.kind == "user" && message.created_at_ms > continued)
        })
    });
    let mut continuations = goal.continuations;
    if user_wrote {
        let _ = store.reset_goal_continuations(session_id, now);
        continuations = 0;
    } else if continuations > 0 && steps <= 1 {
        let paused = pause(
            &mut store,
            "A continuation turn called no tools, so the goal paused instead of repeating itself. Resume it to go on.",
        );
        drop(store);
        publish(state, session_id, paused.as_ref());
        return;
    }
    if goal.over_budget(now) {
        let limited = store
            .settle_goal(
                session_id,
                Some(&goal.goal_id),
                GoalStatus::BudgetLimited,
                Some("The budget is used up."),
                None,
                now,
            )
            .ok()
            .flatten();
        drop(store);
        publish(state, session_id, limited.as_ref());
        // One last turn to summarize; the goal is no longer active after it.
        queue_turn(state, session_id, BUDGET_TEXT);
        return;
    }
    if continuations >= MAX_CONTINUATIONS {
        let paused = pause(
            &mut store,
            &format!(
                "{MAX_CONTINUATIONS} automatic continuations in a row. Resume the goal to go on."
            ),
        );
        drop(store);
        publish(state, session_id, paused.as_ref());
        return;
    }
    // Something else will start the next turn: queued input, or a running
    // background command whose end wakes the session.
    let pending = store.inbox(session_id).is_ok_and(|items| !items.is_empty());
    #[cfg(feature = "coding")]
    let waiting_for_job = state
        .shell_jobs()
        .is_some_and(|jobs| jobs.running_count(session_id) > 0);
    #[cfg(not(feature = "coding"))]
    let waiting_for_job = false;
    if pending || waiting_for_job {
        return;
    }
    let _ = store.count_goal_continuation(session_id, &goal.goal_id, now);
    let updated = store.goal(session_id).ok().flatten();
    drop(store);
    publish(state, session_id, updated.as_ref());
    queue_turn(state, session_id, CONTINUE_TEXT);
}

/// `goal_get` and `goal_complete` for a session that has a goal.
pub(super) struct GoalTools {
    state: ServerState,
    session_id: String,
}

impl GoalTools {
    pub(super) fn new(state: ServerState, session_id: String) -> Self {
        Self { state, session_id }
    }
}

impl ToolExecutor for GoalTools {
    fn execute(
        &mut self,
        call: &ToolCall,
        _response: Option<&ResolvedRequest>,
        cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        if cancel.is_cancelled() {
            return Err(ToolFailure::Cancelled);
        }
        let unavailable = || ToolFailure::Failed("session store unavailable".into());
        let input = call.input.as_object();
        let now = now_ms();
        match call.name.as_str() {
            GET_TOOL => {
                if input.is_some_and(|input| !input.is_empty()) {
                    return Ok(ToolOutcome::Failed("invalid_input".into()));
                }
                let goal = lock_store(&self.state)
                    .map_err(|_| unavailable())?
                    .goal(&self.session_id)
                    .map_err(|_| unavailable())?;
                Ok(match goal {
                    Some(goal) => ToolOutcome::Complete(goal_json(&goal, now)),
                    None => ToolOutcome::Failed("This conversation has no goal".into()),
                })
            }
            COMPLETE_TOOL => {
                let evidence = input
                    .filter(|input| input.len() == 1)
                    .and_then(|input| input.get("evidence"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|evidence| !evidence.is_empty());
                let Some(evidence) = evidence else {
                    return Ok(ToolOutcome::Failed(
                        "goal_complete needs the evidence that every part of the goal is done"
                            .into(),
                    ));
                };
                let completed = {
                    let mut store = lock_store(&self.state).map_err(|_| unavailable())?;
                    let tokens = tokens_now(&store, &self.session_id);
                    if let Some(goal) = store.goal(&self.session_id).map_err(|_| unavailable())? {
                        let _ =
                            store.record_goal_usage(&self.session_id, &goal.goal_id, tokens, now);
                    }
                    store
                        .settle_goal(
                            &self.session_id,
                            None,
                            GoalStatus::Complete,
                            None,
                            Some(evidence),
                            now,
                        )
                        .map_err(|_| unavailable())?
                };
                let Some(goal) = completed else {
                    return Ok(ToolOutcome::Failed("The goal is not active".into()));
                };
                publish(&self.state, &self.session_id, Some(&goal));
                Ok(ToolOutcome::Complete(json!({"status": "complete"})))
            }
            _ => Ok(ToolOutcome::Failed("tool_not_registered".into())),
        }
    }
}

// Host routes.

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct SetInput {
    objective: String,
    token_budget: Option<u64>,
    time_budget_ms: Option<u64>,
}

fn session_exists(state: &ServerState, session_id: &str) -> Result<(), ApiError> {
    if lock_store(state)?.get_session(session_id)?.is_none() {
        return Err(ApiError::session_not_found(session_id.to_owned()));
    }
    Ok(())
}

fn idle(state: &ServerState, session_id: &str) -> bool {
    state
        .active
        .lock()
        .is_ok_and(|runs| !runs.contains(session_id))
}

pub(super) async fn get(
    State(state): State<ServerState>,
    Path(session_id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    session_exists(&state, &session_id)?;
    let goal = lock_store(&state)?.goal(&session_id)?;
    Ok(Json(
        json!({"data": goal.map(|goal| goal_json(&goal, now_ms()))}),
    ))
}

/// Sets the goal (replacing any earlier one) and starts working on it when
/// the session is idle; a running turn continues into it when it ends.
pub(super) async fn set(
    State(state): State<ServerState>,
    Path(session_id): Path<String>,
    input: Result<Json<SetInput>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let Json(input) = input.map_err(|_| ApiError::invalid("Invalid goal"))?;
    session_exists(&state, &session_id)?;
    let goal = {
        let mut store = lock_store(&state)?;
        let tokens = tokens_now(&store, &session_id);
        store.set_goal(
            &session_id,
            &SetGoal {
                goal_id: &new_id("goal_"),
                objective: &input.objective,
                token_budget: input.token_budget,
                time_budget_ms: input.time_budget_ms,
                tokens_now: tokens,
                now_ms: now_ms(),
            },
        )?
    };
    publish(&state, &session_id, Some(&goal));
    if idle(&state, &session_id) {
        queue_turn(&state, &session_id, START_TEXT);
    }
    Ok(Json(json!({"data": goal_json(&goal, now_ms())})))
}

pub(super) async fn clear(
    State(state): State<ServerState>,
    Path(session_id): Path<String>,
) -> Result<StatusCode, ApiError> {
    session_exists(&state, &session_id)?;
    if lock_store(&state)?.clear_goal(&session_id)? {
        publish(&state, &session_id, None);
    }
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn pause(
    State(state): State<ServerState>,
    Path(session_id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    session_exists(&state, &session_id)?;
    let paused = lock_store(&state)?.settle_goal(
        &session_id,
        None,
        GoalStatus::Paused,
        Some("Paused by the user."),
        None,
        now_ms(),
    )?;
    let Some(goal) = paused else {
        return Err(ApiError::invalid("The goal is not active"));
    };
    publish(&state, &session_id, Some(&goal));
    Ok(Json(json!({"data": goal_json(&goal, now_ms())})))
}

pub(super) async fn resume(
    State(state): State<ServerState>,
    Path(session_id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    session_exists(&state, &session_id)?;
    let resumed = lock_store(&state)?.resume_goal(&session_id, now_ms())?;
    let Some(goal) = resumed else {
        return Err(ApiError::invalid("Only a paused goal can be resumed"));
    };
    publish(&state, &session_id, Some(&goal));
    if idle(&state, &session_id) {
        queue_turn(&state, &session_id, CONTINUE_TEXT);
    }
    Ok(Json(json!({"data": goal_json(&goal, now_ms())})))
}
