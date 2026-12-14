//! New-core-only model turn endpoint. Streaming frames are provisional; a
//! finished event is emitted only after the executor has persisted the step.

use super::{lock_store, new_id, now_ms, public_request, ApiError, ServerState, ToolPlaces};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use linden_executor::{
    compaction::{
        run_compaction, CompactionRequest, CompactionRunError, GeneratedSummary, SummaryGenerator,
    },
    Cancellation, Executor, MessageIds, ModelClient, ModelContext, ModelFailure, ModelPreflight,
    ProviderFailure, ResolvedRequest, RunOptions, RunOutcome, StepPreparer, ToolCall, ToolExecutor,
    ToolFailure, ToolOutcome,
};
use linden_feature_compaction::{
    budget::{BudgetSettings, ModelWindow},
    CompactionModel, ExternalSummaryOverride,
};
use linden_mcp_runtime::{normalize_model_tool_name, RuntimeError, StepToolCatalog};
use linden_mcp_tool_bridge::McpToolBridge;
use linden_model_adapter::{
    project_history, HttpModelAdapter, ModelGenerationOptions, ModelSettings,
};
use linden_model_http::{GatewayModelClient, RetryPolicy, TransportError};
use linden_protocol::{
    estimate_tool_wire, ContentPart, ContextUpdates, MediaKind, OutputEvent, OutputPart,
    ReasoningLevel, ToolDefinition,
};
use linden_session_store::{
    Admission, AdmitInbox, Delivery, ExecutionEnd, InboxKind, NewMessage, RunRecord,
    RunTerminalStatus, SessionInfo, SessionMode, SessionStore,
};
use linden_tool_router::{
    ApprovalContext, ApprovalPolicy, AskEveryTime, BackendFailure, LocalBackend, McpBackend,
    McpToolRegistration, PolicyDecision, ToolRouter, ToolSource,
};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt;
use std::path::{Path as FilePath, PathBuf};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc, Mutex, OnceLock,
};
use std::time::Duration;
use tokio::runtime::Handle;
use uuid::Uuid;

mod guarded_model;
mod instructions;
mod model_config;
mod runtime;
mod segment;
#[cfg(feature = "coding")]
mod snapshot;

use self::guarded_model::*;
use self::instructions::*;
pub use self::model_config::*;
pub use self::runtime::*;
use self::segment::*;
#[cfg(feature = "coding")]
use self::snapshot::*;

pub(super) struct RunToken {
    cancelled: Arc<AtomicBool>,
    finished: AtomicBool,
    run_id: OnceLock<String>,
}

impl RunToken {
    fn new() -> Self {
        Self {
            cancelled: Arc::new(AtomicBool::new(false)),
            finished: AtomicBool::new(false),
            run_id: OnceLock::new(),
        }
    }
}

struct ActiveRun {
    active: Arc<Mutex<HashSet<String>>>,
    interrupt_tokens: Arc<Mutex<std::collections::HashMap<String, Arc<RunToken>>>>,
    resume_scopes: Arc<Mutex<std::collections::HashMap<String, String>>>,
    session_id: String,
    resume_ticket: Option<String>,
    launched: bool,
}

impl ActiveRun {
    fn claim(
        state: &ServerState,
        session_id: &str,
        token: Arc<RunToken>,
    ) -> Result<Self, ApiError> {
        // The active gate and cancellation registration share a critical
        // section. Interrupt can never observe an owned run without its token.
        let mut active = state.active.lock().map_err(|_| ApiError::unavailable())?;
        if active.contains(session_id) {
            return Err(ApiError {
                status: StatusCode::CONFLICT,
                tag: "SessionBusyError",
                message: "A model turn is already running for this session",
                id: Some(session_id.to_owned()),
            });
        }
        let mut tokens = state
            .interrupt_tokens
            .lock()
            .map_err(|_| ApiError::unavailable())?;
        let mut scopes = state
            .resume_scopes
            .lock()
            .map_err(|_| ApiError::unavailable())?;
        let resume_ticket = scopes.remove(session_id);
        active.insert(session_id.to_owned());
        tokens.insert(session_id.to_owned(), token);
        Ok(Self {
            active: state.active.clone(),
            interrupt_tokens: state.interrupt_tokens.clone(),
            resume_scopes: state.resume_scopes.clone(),
            session_id: session_id.to_owned(),
            resume_ticket,
            launched: false,
        })
    }
}

impl Drop for ActiveRun {
    fn drop(&mut self) {
        if let Ok(mut active) = self.active.lock() {
            if let Ok(mut tokens) = self.interrupt_tokens.lock() {
                tokens.remove(&self.session_id);
                if !self.launched {
                    if let Some(ticket) = self.resume_ticket.take() {
                        if let Ok(mut scopes) = self.resume_scopes.lock() {
                            scopes.entry(self.session_id.clone()).or_insert(ticket);
                        }
                    }
                }
                active.remove(&self.session_id);
            }
        }
    }
}

/// Cancel a run owned by this process. A resume ticket is retained for the
/// first successor claim, regardless of which host wake wins that claim.
pub(super) fn interrupt(
    state: &ServerState,
    session_id: &str,
    resume_ticket: Option<String>,
) -> Result<bool, ApiError> {
    let active = state.active.lock().map_err(|_| ApiError::unavailable())?;
    let tokens = state
        .interrupt_tokens
        .lock()
        .map_err(|_| ApiError::unavailable())?;
    let mut scopes = state
        .resume_scopes
        .lock()
        .map_err(|_| ApiError::unavailable())?;
    let interrupted = active.contains(session_id)
        && tokens.get(session_id).is_some_and(|token| {
            !token.finished.load(Ordering::SeqCst) && !token.cancelled.swap(true, Ordering::SeqCst)
        });
    if let Some(ticket) = resume_ticket {
        scopes.insert(session_id.to_owned(), ticket);
    } else {
        // A later plain stop supersedes a previously requested auto-resume.
        scopes.remove(session_id);
    }
    Ok(interrupted)
}

pub(super) async fn messages(
    State(state): State<ServerState>,
    Path(session_id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let history = lock_store(&state)?.messages(&session_id)?;
    let history = history
        .into_iter()
        .map(linden_session_store::readable_record)
        .collect::<Vec<_>>();
    Ok(Json(json!({ "data": history })))
}

/// A run is bound to one session. A previous ServerState owner's unfinished
/// record is observation-only: neither this route nor a fresh SQLite connection
/// may resume, consume, or clear the old execution claim.
pub(super) async fn run_status(
    State(state): State<ServerState>,
    Path((session_id, run_id)): Path<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    let record = lock_store(&state)?
        .run(&session_id, &run_id)?
        .ok_or(ApiError {
            status: StatusCode::NOT_FOUND,
            tag: "NotFoundError",
            message: "Run not found",
            id: None,
        })?;
    Ok(Json(json!({"data":public_run_status(&state, &record)?})))
}

/// A reconnecting client can find a successor admitted during CLI startup
/// recovery, before the new process begins accepting SSE subscribers.
pub(super) async fn latest_run_status(
    State(state): State<ServerState>,
    Path(session_id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let record = {
        let store = lock_store(&state)?;
        if store.get_session(&session_id)?.is_none() {
            return Err(ApiError::session_not_found(session_id));
        }
        store.latest_run(&session_id)?
    };
    let data = record
        .as_ref()
        .map(|record| public_run_status(&state, record))
        .transpose()?;
    Ok(Json(json!({"data":data})))
}

fn public_run_status(state: &ServerState, record: &RunRecord) -> Result<Value, ApiError> {
    let live = state
        .interrupt_tokens
        .lock()
        .map_err(|_| ApiError::unavailable())?
        .get(&record.session_id)
        .is_some_and(|token| token.run_id.get().is_some_and(|id| id == &record.id));
    let status = if record.status == "accepted"
        && (record.owner_id != state.run_instance_id.as_ref() || !live)
    {
        "indeterminate"
    } else {
        &record.status
    };
    let mut result = json!({
        "runID":record.id,
        "sessionID":record.session_id,
        "status":status,
        "acceptedAtMs":record.accepted_at_ms,
        "finishedAtMs":record.finished_at_ms,
    });
    if status == "failed" {
        result["failureCode"] = json!(record.failure_code);
    }
    Ok(result)
}

/// POST /api/linden/session/{id}/turn triggers a bounded asynchronous
/// executor run. It never implies legacy API shape.
pub(super) async fn start(
    State(state): State<ServerState>,
    Path(session_id): Path<String>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let accepted = schedule(&state, &session_id)?;
    Ok((StatusCode::ACCEPTED, Json(accepted)))
}

#[derive(Debug)]
enum TurnFailure {
    ProviderQuota,
    ContextOverflow,
    Provider(ProviderFailure),
    Internal(String),
}

impl From<String> for TurnFailure {
    fn from(message: String) -> Self {
        Self::Internal(message)
    }
}

impl From<CompactionRunError> for TurnFailure {
    fn from(error: CompactionRunError) -> Self {
        match error {
            CompactionRunError::Generator(ModelFailure::ProviderQuota) => Self::ProviderQuota,
            CompactionRunError::Generator(ModelFailure::ContextOverflow) => Self::ContextOverflow,
            CompactionRunError::Generator(ModelFailure::Provider(kind)) => Self::Provider(kind),
            CompactionRunError::Generator(ModelFailure::Failed(reason)) => {
                Self::Internal(format!("summary generation failed: {reason}"))
            }
            CompactionRunError::Rule(rule) => {
                Self::Internal(format!("compaction rule rejected input: {rule:?}"))
            }
            other => Self::Internal(other.to_string()),
        }
    }
}

/// The failure a compaction question reports. A host service's message is
/// its own bounded code (for example why a local model could not run); the
/// conversation model's message is diagnostic text, not a code.
fn compaction_failure(failure: &ModelFailure, external: bool) -> Value {
    match failure {
        ModelFailure::ContextOverflow => json!({"reason":"context"}),
        ModelFailure::ProviderQuota => json!({"reason":"quota"}),
        ModelFailure::Provider(kind) => json!({"reason":"provider","provider":kind.code()}),
        ModelFailure::Failed(message) if external => json!({
            "reason":"service",
            "code":message.chars().take(256).collect::<String>(),
        }),
        _ => json!({"reason":"model"}),
    }
}

impl From<&str> for TurnFailure {
    fn from(message: &str) -> Self {
        Self::Internal(message.to_owned())
    }
}

impl fmt::Display for TurnFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ProviderQuota => f.write_str("model provider quota exhausted"),
            Self::ContextOverflow => f.write_str("model context window exceeded"),
            Self::Provider(kind) => f.write_str(kind.message()),
            // Internal details can contain host callback errors or store diagnostics.
            // The same Display output is sent to both current and legacy SSE clients.
            Self::Internal(private_detail) => {
                let _ = private_detail;
                f.write_str("model worker failed")
            }
        }
    }
}

impl TurnFailure {
    fn code(&self) -> String {
        match self {
            Self::ProviderQuota => "provider.quota".into(),
            Self::ContextOverflow => "provider.invalid-request".into(),
            Self::Provider(kind) => format!("provider.{}", kind.code()),
            Self::Internal(_) => "internal".into(),
        }
    }
}

pub(super) fn schedule(state: &ServerState, session_id: &str) -> Result<Value, ApiError> {
    schedule_with_mode(state, session_id, false)?.ok_or_else(ApiError::unavailable)
}

/// Only called by CLI-owned descendant completion watchers after the same
/// exclusive sidecar lock used by the initial sweep has been acquired.
pub(super) fn schedule_recovery(
    state: &ServerState,
    session_id: &str,
) -> Result<Option<Value>, ApiError> {
    if !state
        .exclusive_database_lock
        .as_ref()
        .is_some_and(|lock| lock.is_current())
    {
        return Err(ApiError::unavailable_reason(
            "Exclusive database ownership is required",
        ));
    }
    schedule_with_mode(state, session_id, true)
}

/// Only the CLI may call this after it holds the exclusive same-database
/// sidecar lock. A direct ServerState or SQLite reopen never proves that an
/// earlier owner has exited, so it must not invoke this sweep implicitly.
impl ServerState {
    pub fn settle_claimless_accepted_runs_after_exclusive_lock(
        &self,
        now_ms: i64,
    ) -> Result<usize, &'static str> {
        let lock = self
            .exclusive_database_lock
            .as_ref()
            .filter(|lock| lock.is_current())
            .ok_or("exclusive database ownership is required")?;
        let active = self.active.lock().map_err(|_| "active run gate failed")?;
        if !active.is_empty() {
            return Err("active run prevents claimless sweep");
        }
        let mut store = self.store.lock().map_err(|_| "session store lock failed")?;
        store
            .settle_claimless_accepted_runs_after_exclusive_lock(
                lock,
                &self.run_instance_id,
                now_ms,
            )
            .map_err(|_| "claimless sweep failed")
    }

    pub fn recover_orphaned_runs_after_exclusive_lock(
        &self,
    ) -> Result<(usize, usize, usize), &'static str> {
        if !self
            .exclusive_database_lock
            .as_ref()
            .is_some_and(|lock| lock.is_current())
        {
            return Err("exclusive database ownership is required");
        }
        let (child_claims, jobs, claims) = {
            let store = self.store.lock().map_err(|_| "session store lock failed")?;
            (
                store
                    .recoverable_subagent_claims()
                    .map_err(|_| "subagent recovery claim scan failed")?,
                store
                    .subagent_jobs()
                    .map_err(|_| "subagent job scan failed")?,
                store
                    .recoverable_claims()
                    .map_err(|_| "recovery claim scan failed")?,
            )
        };
        let mut resumed = 0;
        let mut exhausted = 0;
        let mut deferred = 0;
        // Children with durable parent-tool identity resume deepest first.
        // An unlinked older child claim remains untouched and keeps its root
        // deferred; guessing a parent tool call would risk replaying effects.
        for claim in child_claims {
            let descendants = self
                .store
                .lock()
                .map_err(|_| "session store lock failed")?
                .has_unfinished_descendant_work(&claim.session_id);
            if !matches!(descendants, Ok(false)) {
                deferred += 1;
                continue;
            }
            match schedule_with_mode(self, &claim.session_id, true) {
                Ok(Some(_)) => resumed += 1,
                Ok(None) => {
                    exhausted += 1;
                    self.publish(
                        "session.execution.failed",
                        json!({"sessionID":claim.session_id,"error":{
                            "type":"aborted",
                            "message":"Execution was interrupted repeatedly and will not be resumed automatically."
                        }}),
                    );
                }
                Err(_) => deferred += 1,
            }
        }
        // A process may die after the atomic child/prompt/job commit but
        // before schedule() acquires the child's claim. Start that prompt
        // once; an accepted-without-claim run still fails closed.
        for job in &jobs {
            let pending_start = {
                let store = self.store.lock().map_err(|_| "session store lock failed")?;
                let claimed = store.has_execution_claim(&job.child_id).unwrap_or(true);
                let outcome = store
                    .session_state(&job.child_id)
                    .ok()
                    .and_then(|state| state.idle_outcome);
                let prompt_pending = store
                    .inbox(&job.child_id)
                    .ok()
                    .is_some_and(|items| items.iter().any(|item| item.id == job.prompt_id));
                !claimed && outcome.is_none() && prompt_pending
            };
            if pending_start {
                match schedule(self, &job.child_id) {
                    Ok(_) => resumed += 1,
                    Err(_) => deferred += 1,
                }
            }
            super::subagent::SubagentTool::watch_job(self, job.clone(), true);
        }
        for claim in claims {
            let unfinished_descendant = self
                .store
                .lock()
                .map_err(|_| "session store lock failed")?
                .has_unfinished_descendant_work(&claim.session_id);
            if !matches!(unfinished_descendant, Ok(false)) {
                deferred += 1;
                continue;
            }
            match schedule_with_mode(self, &claim.session_id, true) {
                Ok(Some(_)) => resumed += 1,
                Ok(None) => {
                    exhausted += 1;
                    self.publish(
                        "session.execution.failed",
                        json!({"sessionID":claim.session_id,"error":{
                            "type":"aborted",
                            "message":"Execution was interrupted repeatedly and will not be resumed automatically."
                        }}),
                    );
                }
                // A missing model, unavailable tool or store error must leave
                // the durable claim intact for a later safe attempt.
                Err(_) => deferred += 1,
            }
        }
        Ok((resumed, exhausted, deferred))
    }
}

fn schedule_with_mode(
    state: &ServerState,
    session_id: &str,
    recovering: bool,
) -> Result<Option<Value>, ApiError> {
    // Claim in process before any potentially blocking store operation so a
    // second trigger for the same session is rejected immediately.
    let run_token = Arc::new(RunToken::new());
    let cancelled = run_token.cancelled.clone();
    let mut active = ActiveRun::claim(state, session_id, run_token.clone())?;
    let steered_resume = active.resume_ticket.is_some();
    let run_id = new_id("run_");
    if run_token.run_id.set(run_id.clone()).is_err() {
        return Err(ApiError::unavailable());
    }
    let config = {
        let mut store = lock_store(state)?;
        let session = store
            .get_session(session_id)?
            .ok_or_else(|| ApiError::session_not_found(session_id.to_owned()))?;
        if session.mode == SessionMode::Unclassified {
            return Err(ApiError::unavailable_reason(
                "Core session mode is unclassified",
            ));
        }
        let agent = store.session_state(session_id)?.agent;
        if session.mode == SessionMode::Work
            && !crate::agent_catalog::folderless_agent(agent.as_deref())
            && !super::workspace::awaiting_first_folder(state, &session)
            && core_work_lease(state, &session).is_none()
        {
            return Err(ApiError::unavailable_reason(
                "Work directory lease is unavailable",
            ));
        }
        let core_model_id = store.core_model_id(session_id)?;
        let config = state
            .model_for_core_selection(core_model_id.as_deref())
            .ok_or_else(|| {
                ApiError::unavailable_reason("Session model has no executable runtime")
            })?;
        // A missing choice is frozen in the same transaction as run admission,
        // so later restarts cannot silently change a session's model.
        let core_default = core_model_id
            .is_none()
            .then(|| crate::core_selection_key(&config.settings.model_id, "linden", None, None));
        let core_default = core_default.as_deref();
        if recovering {
            let admitted = store.accept_recovery_run_with_core_model_selection(
                session_id,
                &run_id,
                &state.run_instance_id,
                now_ms(),
                core_model_id.as_deref(),
                core_default,
            )?;
            if !admitted {
                return Ok(None);
            }
        } else {
            store.accept_run_with_core_model_selection(
                session_id,
                &run_id,
                &state.run_instance_id,
                now_ms(),
                core_model_id.as_deref(),
                core_default,
            )?;
        }
        config
    };
    active.launched = true;
    let accepted = json!({
        "runID": run_id,
        "sessionID": session_id,
        "status": "accepted"
    });
    state.publish("session.turn.started", accepted.clone());
    tokio::spawn({
        let state = ServerState::clone(state);
        let session_id = session_id.to_owned();
        let run_id = run_id.clone();
        async move {
            // Keep the in-process claim through terminal event publication so
            // a resumed successor cannot publish its start before this end.
            let _active = active;
            let worker_state = state.clone();
            let worker_run_id = run_id.clone();
            let worker_session_id = session_id.clone();
            let timeout = config.turn_timeout;
            let worker_cancelled = cancelled.clone();
            let worker_token = run_token.clone();
            let mut worker = tokio::task::spawn_blocking(move || {
                let result = run_turn(
                    &worker_state,
                    &config,
                    &worker_session_id,
                    &worker_run_id,
                    worker_cancelled,
                    steered_resume,
                );
                worker_token.finished.store(true, Ordering::SeqCst);
                result
            });
            let (result, timed_out) = match tokio::time::timeout(timeout, &mut worker).await {
                Ok(result) => (result, false),
                Err(_) => {
                    cancelled.store(true, Ordering::SeqCst);
                    (worker.await, true)
                }
            };
            run_token.finished.store(true, Ordering::SeqCst);
            if timed_out && !matches!(&result, Ok(Ok(RunOutcome::Completed { .. }))) {
                if !persist_terminal_or_report(
                    &state,
                    &session_id,
                    &run_id,
                    RunTerminalStatus::Failed,
                    Some("provider.timeout"),
                ) {
                    return;
                }
                state.publish(
                    "session.turn.failed",
                    json!({
                        "runID": run_id,
                        "sessionID": session_id,
                        "code": "provider.timeout",
                        "message": "model turn timed out"
                    }),
                );
                super::goal::after_turn(
                    &state,
                    &session_id,
                    super::goal::TurnEnd::Failed("the model turn timed out".into()),
                );
                return;
            }
            match result {
                Ok(Ok(outcome)) => {
                    if !persist_terminal_or_report(
                        &state,
                        &session_id,
                        &run_id,
                        terminal_status(&outcome),
                        None,
                    ) {
                        return;
                    }
                    // The always approval mode approves what the rules ask by
                    // itself; the turn resumes as after the user's answer.
                    if let RunOutcome::AwaitingRequest { request, .. } = &outcome {
                        let automatic = lock_store(&state).is_ok_and(|store| {
                            super::workspace::approves_automatically(&store, request)
                        });
                        if automatic && super::workspace::approve_once(&state, request) {
                            return;
                        }
                    }
                    if let RunOutcome::AwaitingRequest { request, .. } = &outcome {
                        state.publish(
                            "session.request.pending",
                            json!({"runID":run_id,"sessionID":session_id,"request":public_request(request)}),
                        );
                        if let Some(form) = crate::forms::api::info(request) {
                            state.publish("form.created", json!({"form":form}));
                        }
                    }
                    let (status, steps, detail) = outcome_data(&outcome);
                    state.publish(
                        "session.turn.finished",
                        json!({
                            "runID": run_id,
                            "sessionID": session_id,
                            "status": status,
                            "steps": steps,
                            "detail": detail
                        }),
                    );
                    super::goal::after_turn(&state, &session_id, goal_end(&outcome));
                }
                Ok(Err(message)) => {
                    if let TurnFailure::Internal(detail) = &message {
                        // Clients see only the generic message; the engine log keeps the cause.
                        crate::log_line(&format!(
                            "Session {session_id} run {run_id} failed: {detail}"
                        ));
                    }
                    if !persist_terminal_or_report(
                        &state,
                        &session_id,
                        &run_id,
                        RunTerminalStatus::Failed,
                        Some(&message.code()),
                    ) {
                        return;
                    }
                    state.publish(
                        "session.turn.failed",
                        json!({
                            "runID": run_id,
                            "sessionID": session_id,
                            "code": message.code(),
                            "message": message.to_string()
                        }),
                    );
                    super::goal::after_turn(
                        &state,
                        &session_id,
                        super::goal::TurnEnd::Failed(message.to_string()),
                    );
                }
                Err(error) => {
                    crate::log_line(&format!(
                        "Session {session_id} run {run_id} worker stopped: {error}"
                    ));
                    if !persist_terminal_or_report(
                        &state,
                        &session_id,
                        &run_id,
                        RunTerminalStatus::Failed,
                        Some("internal"),
                    ) {
                        return;
                    }
                    state.publish(
                        "session.turn.failed",
                        json!({
                            "runID": run_id,
                            "sessionID": session_id,
                            "code": "internal",
                            "message": "model worker failed"
                        }),
                    );
                    super::goal::after_turn(
                        &state,
                        &session_id,
                        super::goal::TurnEnd::Failed("the model worker failed".into()),
                    );
                }
            }
        }
    });
    Ok(Some(accepted))
}

fn goal_end(outcome: &RunOutcome) -> super::goal::TurnEnd {
    use super::goal::TurnEnd;
    match outcome {
        RunOutcome::Completed { steps } | RunOutcome::StepLimit { steps } => {
            TurnEnd::Completed { steps: *steps }
        }
        RunOutcome::AwaitingRequest { .. } | RunOutcome::AwaitingControl { .. } => TurnEnd::Waiting,
        RunOutcome::Interrupted { .. } => TurnEnd::Stopped,
    }
}

fn terminal_status(outcome: &RunOutcome) -> RunTerminalStatus {
    match outcome {
        RunOutcome::Completed { .. } => RunTerminalStatus::Completed,
        RunOutcome::AwaitingRequest { .. } => RunTerminalStatus::AwaitingRequest,
        RunOutcome::AwaitingControl { .. } => RunTerminalStatus::AwaitingControl,
        RunOutcome::StepLimit { .. } => RunTerminalStatus::StepLimit,
        RunOutcome::Interrupted { .. } => RunTerminalStatus::Interrupted,
    }
}

/// Never publish a successful terminal event if its durable observation row
/// was not committed. The failure event is intentionally generic; a caller
/// must treat the run as indeterminate and inspect persisted history.
fn persist_terminal_or_report(
    state: &ServerState,
    session_id: &str,
    run_id: &str,
    status: RunTerminalStatus,
    failure_code: Option<&str>,
) -> bool {
    let saved = lock_store(state).and_then(|mut store| {
        store
            .finish_run(
                session_id,
                run_id,
                &state.run_instance_id,
                status,
                failure_code,
                now_ms(),
            )
            .map_err(Into::into)
    });
    if saved.is_ok() {
        return true;
    }
    state.publish(
        "session.turn.failed",
        json!({"runID":run_id,"sessionID":session_id,"message":"run status unavailable"}),
    );
    false
}

/// Continue only executor-created requests; external request records have no
/// tool call to resume. The small retry closes the race between the request
/// becoming durable and its first worker releasing the in-process run claim.
pub(super) fn resume_after_reply(state: ServerState, session_id: String) {
    tokio::spawn(async move {
        for _ in 0..100 {
            match schedule(&state, &session_id) {
                Ok(_) => return,
                Err(error) if error.status == StatusCode::CONFLICT => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(_) => break,
            }
        }
        state.publish(
            "session.turn.failed",
            json!({"sessionID":session_id,"message":"automatic request resume failed; retry the turn route"}),
        );
    });
}

fn outcome_data(outcome: &RunOutcome) -> (&'static str, usize, Value) {
    match outcome {
        RunOutcome::Completed { steps } => ("completed", *steps, Value::Null),
        RunOutcome::AwaitingRequest { request, steps } => {
            ("awaiting_request", *steps, json!({"requestID":request.id}))
        }
        RunOutcome::AwaitingControl { item, steps } => {
            ("awaiting_control", *steps, json!({"inboxID":item.id}))
        }
        RunOutcome::StepLimit { steps } => ("step_limit", *steps, Value::Null),
        RunOutcome::Interrupted { steps } => ("interrupted", *steps, Value::Null),
    }
}

#[derive(Clone)]
struct WorkLeaseBinding {
    root: PathBuf,
    id: Uuid,
    grants: super::pre_session::PreSessionWorkGrants,
}

impl WorkLeaseBinding {
    fn is_current(&self) -> bool {
        self.grants.current_grant(&self.root) == Some(self.id)
    }
}

/// Only the trusted host can supply this lease. The directory stored in a
/// session is a location, not permission to use that directory.
fn core_work_lease(state: &ServerState, session: &SessionInfo) -> Option<WorkLeaseBinding> {
    let root = PathBuf::from(&session.directory);
    let trusted_roots = state.prompt_attachment_roots.as_ref()?;
    if !(trusted_roots)(session)
        .iter()
        .any(|allowed| allowed == &root)
    {
        return None;
    }
    let grants = state.pre_session_work_grants.clone()?;
    let id = grants.current_grant(&root)?;
    Some(WorkLeaseBinding { root, id, grants })
}

// Match the old built-in instruction gate: the final rule whose action glob
// matches `read` disables file-system guidance only when it denies all resources.
fn core_read_fully_disabled(permissions: Option<&Value>) -> bool {
    let mut last = None;
    for rule in permissions.and_then(Value::as_array).into_iter().flatten() {
        if rule
            .get("action")
            .and_then(Value::as_str)
            .is_some_and(action_glob_matches_read)
        {
            last = Some(rule);
        }
    }
    last.is_some_and(|rule| rule["resource"] == "*" && rule["effect"] == "deny")
}

fn action_glob_matches_read(pattern: &str) -> bool {
    let input = b"read";
    let mut matched = [false; 5];
    matched[0] = true;
    for token in pattern.bytes() {
        let mut next = [false; 5];
        if token == b'*' {
            next[0] = matched[0];
            for index in 1..=input.len() {
                next[index] = matched[index] || next[index - 1];
            }
        } else {
            for index in 1..=input.len() {
                next[index] = matched[index - 1] && (token == b'?' || token == input[index - 1]);
            }
        }
        matched = next;
    }
    matched[input.len()]
}

pub(super) fn has_core_work_lease(state: &ServerState, session: &SessionInfo) -> bool {
    core_work_lease(state, session).is_some()
}

struct DynTools(Box<dyn ToolExecutor + Send>);

impl ToolExecutor for DynTools {
    fn requires_attempt_guard(&self, call: &ToolCall) -> bool {
        self.0.requires_attempt_guard(call)
    }

    fn supports_safe_request_rounds(&self, call: &ToolCall) -> bool {
        self.0.supports_safe_request_rounds(call)
    }

    fn recover_started(
        &mut self,
        call: &ToolCall,
        attempt_id: &str,
        cancel: &dyn Cancellation,
    ) -> Result<Option<ToolOutcome>, ToolFailure> {
        self.0.recover_started(call, attempt_id, cancel)
    }

    fn execute_with_attempt(
        &mut self,
        call: &ToolCall,
        response: Option<&ResolvedRequest>,
        attempt_id: &str,
        cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        self.0
            .execute_with_attempt(call, response, attempt_id, cancel)
    }

    fn execute(
        &mut self,
        call: &ToolCall,
        response: Option<&ResolvedRequest>,
        cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        self.0.execute(call, response, cancel)
    }
}

struct NoTools;

impl ToolExecutor for NoTools {
    fn execute(
        &mut self,
        _call: &ToolCall,
        _response: Option<&ResolvedRequest>,
        _cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        Err(ToolFailure::Failed(
            "tool execution is not available".into(),
        ))
    }
}

struct UuidMessageIds;

impl MessageIds for UuidMessageIds {
    fn next_message_id(&mut self) -> String {
        new_id("msg_")
    }
}

struct FlagCancellation(Arc<AtomicBool>);

impl Cancellation for FlagCancellation {
    fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

enum SegmentOutcome {
    Final(Box<RunOutcome>),
    Moved { steps: usize },
}

/// Starts a turn for a pending notice once the session is idle. A running
/// turn takes the notice in as a steer, after which nothing is left to do.
pub(super) async fn wake_when_idle(state: ServerState, session_id: String, notice_id: String) {
    let mut delay = Duration::from_millis(100);
    for _ in 0..200 {
        let active = state
            .active
            .lock()
            .ok()
            .map(|runs| runs.contains(&session_id));
        if active == Some(false) {
            let (pending, claimed) = match lock_store(&state) {
                Ok(store) => (
                    store
                        .inbox(&session_id)
                        .is_ok_and(|items| items.iter().any(|item| item.id == notice_id)),
                    store.has_execution_claim(&session_id).unwrap_or(true),
                ),
                Err(_) => return,
            };
            // A claimed session is being recovered after a crash; its
            // recovery run takes the notice.
            if !pending || claimed || schedule(&state, &session_id).is_ok() {
                return;
            }
        }
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(Duration::from_secs(5));
    }
}

#[cfg(test)]
mod provider_failure_tests {
    use super::{CompactionRunError, ModelFailure, ProviderFailure, TurnFailure};

    #[test]
    fn internal_failure_redacts_public_message() {
        let marker = "private-response-marker";
        let failure = TurnFailure::Internal(format!("host callback leaked {marker}"));
        assert_eq!(failure.code(), "internal");
        assert_eq!(failure.to_string(), "model worker failed");

        assert!(!failure.to_string().contains(marker));
    }

    #[test]
    fn summary_model_failure_keeps_provider_kind_without_details() {
        let auth = TurnFailure::from(CompactionRunError::Generator(ModelFailure::Provider(
            ProviderFailure::Auth,
        )));
        assert_eq!(auth.code(), "provider.auth");
        assert_eq!(auth.to_string(), "model provider rejected authentication");

        let quota = TurnFailure::from(CompactionRunError::Generator(ModelFailure::ProviderQuota));
        assert_eq!(quota.code(), "provider.quota");

        let overflow =
            TurnFailure::from(CompactionRunError::Generator(ModelFailure::ContextOverflow));
        assert_eq!(overflow.code(), "provider.invalid-request");
        assert_eq!(overflow.to_string(), "model context window exceeded");

        let unknown = TurnFailure::from(CompactionRunError::Generator(ModelFailure::Failed(
            "private-response-marker".into(),
        )));
        assert_eq!(unknown.code(), "internal");
        assert!(!unknown.to_string().contains("private-response-marker"));
    }
}
