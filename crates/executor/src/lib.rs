//! Persistent step orchestration. Network and filesystem effects are injected.
//!
//! This crate appends complete assistant steps and tool results to SessionStore.
//! A crash between an external tool side effect and its result append can replay
//! the tool. The host must not promise exactly-once execution.

pub mod compaction;

pub use linden_tool_api::{
    Cancellation, NeverCancel, ResolvedRequest, ToolCall, ToolExecutor, ToolFailure, ToolOutcome,
};

use linden_protocol::{OutputPart, ReasoningContinuation, TurnOutput};
use linden_session_store::{
    Admission, AdmitInbox, Delivery, ExecutionEnd, InboxItem, InboxKind, MessageRecord, NewMessage,
    NewRequest, Promotion, PromotionScope, RequestKind, RequestRecord, RequestStatus, SessionInfo,
    SessionStore, StoreError, ToolAttemptState,
};
use serde_json::{json, Value};
use std::collections::HashSet;
use std::fmt;

const EXECUTOR_FORMAT: u64 = 1;
const MAX_TOOL_REQUEST_ROUNDS: i64 = 10;
const MAX_PROVIDER_PAUSE_STEPS: usize = 5;
pub const MAX_RECOVERY_ATTEMPTS: i64 = 10;

pub struct ModelContext<'a> {
    pub session: &'a SessionInfo,
    pub history: &'a [MessageRecord],
}

/// Decision immediately before a model request. The executor persists a
/// compaction control before returning it to the host; model implementations
/// cannot mutate history directly.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModelPreflight {
    Ready,
    NeedsCompaction,
}

/// One call equals one model step. Implementations must observe cancellation
/// during a long stream and return only a fully finalized TurnOutput.
pub trait ModelClient {
    /// Stable identifier for the selected model of this step. The executor
    /// records it with the assistant so later budget reads cannot mistake a
    /// different model's observed usage for this one.
    fn selected_model_id(&self) -> Option<&str> {
        None
    }

    /// The provider of that model (e.g. `local` for a model on this device),
    /// recorded beside it so a reader can tell where a step ran.
    fn selected_provider_id(&self) -> Option<&str> {
        None
    }

    /// Fingerprint of the request prefix (system prompt, tools, earlier
    /// messages) the last successful step was sent with. The executor stores
    /// it with the assistant so a later request can tell whether the
    /// provider would still accept that response's reasoning proofs.
    fn reasoning_binding(&self) -> Option<&str> {
        None
    }

    fn preflight(
        &mut self,
        _context: ModelContext<'_>,
        _cancel: &dyn Cancellation,
    ) -> std::result::Result<ModelPreflight, ModelFailure> {
        Ok(ModelPreflight::Ready)
    }

    fn step(
        &mut self,
        context: ModelContext<'_>,
        cancel: &dyn Cancellation,
    ) -> std::result::Result<TurnOutput, ModelFailure>;
}

/// Provider failure categories are deliberately closed and contain no raw
/// response body, request URL or credential. The host projects them to its
/// public notification vocabulary after the executor finishes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProviderFailure {
    RateLimit,
    Auth,
    ContentFilter,
    Transport,
    Timeout,
    InvalidRequest,
    UnsupportedOperation,
    NoRoute,
    /// The account's relay refused the request: sign-in missing or expired,
    /// relaying turned off, an address it does not forward to, or full.
    RelaySignIn,
    RelayOff,
    RelayAddress,
    RelayBusy,
}

impl ProviderFailure {
    pub const fn code(self) -> &'static str {
        match self {
            Self::RateLimit => "rate-limit",
            Self::Auth => "auth",
            Self::ContentFilter => "content-filter",
            Self::Transport => "transport",
            Self::Timeout => "timeout",
            Self::InvalidRequest => "invalid-request",
            Self::UnsupportedOperation => "unsupported-operation",
            Self::NoRoute => "no-route",
            Self::RelaySignIn => "relay-signin",
            Self::RelayOff => "relay-off",
            Self::RelayAddress => "relay-address",
            Self::RelayBusy => "relay-busy",
        }
    }

    pub const fn message(self) -> &'static str {
        match self {
            Self::RateLimit => "model provider is rate limiting requests",
            Self::Auth => "model provider rejected authentication",
            Self::ContentFilter => "model provider filtered the response",
            Self::Transport => "model provider connection failed",
            Self::Timeout => "model provider timed out",
            Self::InvalidRequest => "model provider rejected the request",
            Self::UnsupportedOperation => "model provider does not support this operation",
            Self::NoRoute => "model provider route is unavailable",
            Self::RelaySignIn => "relay needs a valid sign-in",
            Self::RelayOff => "relaying is turned off for the account",
            Self::RelayAddress => "relay does not forward to this provider address",
            Self::RelayBusy => "relay has too many requests in flight for the account",
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum ModelFailure {
    Cancelled,
    ProviderQuota,
    Provider(ProviderFailure),
    ContextOverflow,
    Failed(String),
}

/// Persist request-bound state before the executor reads model history. The
/// implementation owns the transaction that makes its writes atomic.
pub trait StepPreparer {
    fn prepare_step(
        &mut self,
        store: &mut SessionStore,
        session_id: &str,
        now_ms: i64,
        cancel: &dyn Cancellation,
    ) -> std::result::Result<(), ModelFailure>;

    /// Messages this run just made visible: delivered inbox input or a
    /// recorded assistant step. Hosts use it to publish live events.
    fn recorded(&mut self, _session_id: &str, _records: &[MessageRecord]) {}

    /// Tool results just recorded for a call of `assistant_id`.
    fn tool_recorded(
        &mut self,
        _session_id: &str,
        _assistant_id: &str,
        _records: &[MessageRecord],
    ) {
    }
}

/// Existing executor entry points use this preparer unless one is supplied.
pub struct NoopStepPreparer;

impl StepPreparer for NoopStepPreparer {
    fn prepare_step(
        &mut self,
        _store: &mut SessionStore,
        _session_id: &str,
        _now_ms: i64,
        _cancel: &dyn Cancellation,
    ) -> std::result::Result<(), ModelFailure> {
        Ok(())
    }
}

pub trait MessageIds {
    fn next_message_id(&mut self) -> String;
}

#[derive(Clone, Copy, Debug)]
pub struct RunOptions {
    pub now_ms: i64,
    pub max_steps: usize,
}

impl RunOptions {
    pub fn new(now_ms: i64) -> Self {
        Self {
            now_ms,
            max_steps: 10,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum RunOutcome {
    Completed {
        steps: usize,
    },
    AwaitingRequest {
        request: RequestRecord,
        steps: usize,
    },
    AwaitingControl {
        item: InboxItem,
        steps: usize,
    },
    StepLimit {
        steps: usize,
    },
    Interrupted {
        steps: usize,
    },
}

#[derive(Debug)]
pub enum RunError {
    Store(StoreError),
    Model(String),
    ProviderQuota,
    Provider(ProviderFailure),
    ContextOverflow,
    Tool(String),
    InvalidModelOutput(&'static str),
    InvalidState(&'static str),
    Cancelled,
    RecoveryLimit,
}

impl fmt::Display for RunError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Store(error) => write!(f, "session store: {error}"),
            Self::Model(_) => f.write_str("model step failed"),
            Self::ProviderQuota => f.write_str("model provider quota exhausted"),
            Self::Provider(kind) => f.write_str(kind.message()),
            Self::ContextOverflow => f.write_str("model context window exceeded"),
            Self::Tool(_) => f.write_str("tool execution failed"),
            Self::InvalidModelOutput(detail) => write!(f, "invalid model output: {detail}"),
            Self::InvalidState(detail) => write!(f, "invalid execution state: {detail}"),
            Self::Cancelled => f.write_str("execution cancelled"),
            Self::RecoveryLimit => f.write_str("session recovery attempts exceeded"),
        }
    }
}

impl std::error::Error for RunError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Store(error) => Some(error),
            _ => None,
        }
    }
}

impl From<StoreError> for RunError {
    fn from(value: StoreError) -> Self {
        Self::Store(value)
    }
}

pub struct Executor<'a, M, T, I> {
    pub store: &'a mut SessionStore,
    pub model: &'a mut M,
    pub tools: &'a mut T,
    pub ids: &'a mut I,
}

impl<M: ModelClient, T: ToolExecutor, I: MessageIds> Executor<'_, M, T, I> {
    /// A run claims the session before promoting inbox input. Awaiting and
    /// step-limit outcomes retain the claim; success, failure and user cancel
    /// release it. The caller owns process-level single-writer exclusion.
    pub fn run(
        &mut self,
        session_id: &str,
        options: RunOptions,
        cancel: &dyn Cancellation,
    ) -> Result<RunOutcome, RunError> {
        self.run_with_preparer(session_id, options, cancel, &mut NoopStepPreparer)
    }

    /// Run with a hook that persists step context before history is loaded.
    pub fn run_with_preparer<P: StepPreparer + ?Sized>(
        &mut self,
        session_id: &str,
        options: RunOptions,
        cancel: &dyn Cancellation,
        preparer: &mut P,
    ) -> Result<RunOutcome, RunError> {
        self.run_with_scope(session_id, options, cancel, PromotionScope::Input, preparer)
    }

    /// Resume steered input and the next queued control without admitting a
    /// normal queued prompt. Used after an explicit session interruption.
    pub fn run_steered(
        &mut self,
        session_id: &str,
        options: RunOptions,
        cancel: &dyn Cancellation,
    ) -> Result<RunOutcome, RunError> {
        self.run_steered_with_preparer(session_id, options, cancel, &mut NoopStepPreparer)
    }

    pub fn run_steered_with_preparer<P: StepPreparer + ?Sized>(
        &mut self,
        session_id: &str,
        options: RunOptions,
        cancel: &dyn Cancellation,
        preparer: &mut P,
    ) -> Result<RunOutcome, RunError> {
        self.run_with_scope(
            session_id,
            options,
            cancel,
            PromotionScope::SteerOrControl,
            preparer,
        )
    }

    fn run_with_scope<P: StepPreparer + ?Sized>(
        &mut self,
        session_id: &str,
        options: RunOptions,
        cancel: &dyn Cancellation,
        input_scope: PromotionScope,
        preparer: &mut P,
    ) -> Result<RunOutcome, RunError> {
        if options.max_steps == 0 {
            return Err(RunError::InvalidState("max_steps must be positive"));
        }
        let session = self
            .store
            .get_session(session_id)?
            .ok_or_else(|| StoreError::NotFound(session_id.to_owned()))?;
        if session.staged_revert {
            return Err(RunError::InvalidState("staged revert blocks execution"));
        }
        self.store.claim_execution(session_id, options.now_ms)?;
        let result = self.run_claimed(session_id, options, cancel, input_scope, preparer);
        match result {
            Ok(
                outcome @ (RunOutcome::AwaitingRequest { .. }
                | RunOutcome::AwaitingControl { .. }
                | RunOutcome::StepLimit { .. }),
            ) => Ok(outcome),
            Ok(outcome @ RunOutcome::Completed { .. }) => {
                self.store
                    .end_execution(session_id, ExecutionEnd::Completed)?;
                Ok(outcome)
            }
            Ok(outcome @ RunOutcome::Interrupted { .. }) => {
                self.store
                    .end_execution(session_id, ExecutionEnd::UserInterrupted)?;
                Ok(outcome)
            }
            Err(error) => {
                self.store.end_execution(session_id, ExecutionEnd::Failed)?;
                Err(error)
            }
        }
    }

    /// Call only after exclusive ownership is established and the old process
    /// is confirmed dead. The persisted attempt increments before any replay.
    pub fn resume_after_restart(
        &mut self,
        session_id: &str,
        options: RunOptions,
        cancel: &dyn Cancellation,
    ) -> Result<RunOutcome, RunError> {
        self.resume_after_restart_with_preparer(session_id, options, cancel, &mut NoopStepPreparer)
    }

    pub fn resume_after_restart_with_preparer<P: StepPreparer + ?Sized>(
        &mut self,
        session_id: &str,
        options: RunOptions,
        cancel: &dyn Cancellation,
        preparer: &mut P,
    ) -> Result<RunOutcome, RunError> {
        let attempts = self.store.increment_resume_attempts(session_id)?;
        if attempts > MAX_RECOVERY_ATTEMPTS {
            self.store.end_execution(session_id, ExecutionEnd::Failed)?;
            return Err(RunError::RecoveryLimit);
        }
        self.run_with_preparer(session_id, options, cancel, preparer)
    }

    fn run_claimed<P: StepPreparer + ?Sized>(
        &mut self,
        session_id: &str,
        options: RunOptions,
        cancel: &dyn Cancellation,
        input_scope: PromotionScope,
        preparer: &mut P,
    ) -> Result<RunOutcome, RunError> {
        let mut steps = 0;
        while steps < options.max_steps {
            if cancel.is_cancelled() {
                // Calls the model asked for but that never started are
                // settled too, unless one waits for the user's answer.
                if self.store.pending_requests(session_id)?.is_empty() {
                    if let Some((assistant_id, calls)) =
                        outstanding_tools(&self.store.messages(session_id)?)?
                    {
                        self.record_stopped(
                            session_id,
                            &assistant_id,
                            &calls,
                            false,
                            options.now_ms,
                            preparer,
                        )?;
                    }
                }
                return Ok(RunOutcome::Interrupted { steps });
            }
            if let Some(request) = self.store.pending_requests(session_id)?.into_iter().next() {
                return Ok(RunOutcome::AwaitingRequest { request, steps });
            }
            let before = self.store.messages(session_id)?;
            let unfinished = outstanding_tools(&before)?;
            // A crash after all tool results but before the next model step
            // must not promote queued user input into that tool continuation.
            let has_tool_continuation = unfinished.is_some()
                || last_assistant_called_tools(&before)
                || has_pending_provider_pause(&before);
            if let Some((assistant_id, calls)) = unfinished {
                for (index, call) in calls.iter().enumerate() {
                    if cancel.is_cancelled() {
                        self.record_stopped(
                            session_id,
                            &assistant_id,
                            &calls[index..],
                            false,
                            options.now_ms,
                            preparer,
                        )?;
                        return Ok(RunOutcome::Interrupted { steps });
                    }
                    let mut recorded = Vec::new();
                    let result = self.execute_call(
                        session_id,
                        &assistant_id,
                        call,
                        options.now_ms,
                        cancel,
                        &mut recorded,
                    );
                    if !recorded.is_empty() {
                        preparer.tool_recorded(session_id, &assistant_id, &recorded);
                    }
                    match result {
                        Ok(Some(request)) => {
                            return Ok(RunOutcome::AwaitingRequest { request, steps })
                        }
                        Ok(None) => {}
                        Err(RunError::Cancelled) => {
                            self.record_stopped(
                                session_id,
                                &assistant_id,
                                &calls[index..],
                                true,
                                options.now_ms,
                                preparer,
                            )?;
                            return Ok(RunOutcome::Interrupted { steps });
                        }
                        Err(error) => return Err(error),
                    }
                }
            }

            let scope = if has_tool_continuation {
                PromotionScope::Steer
            } else {
                input_scope
            };
            let promoted = self.store.promote(session_id, scope)?;
            if let Promotion::Delivered(records) = &promoted {
                preparer.recorded(session_id, records);
            }
            if let Promotion::NeedsControl(item) = promoted {
                return Ok(RunOutcome::AwaitingControl { item, steps });
            }
            if cancel.is_cancelled() {
                return Ok(RunOutcome::Interrupted { steps });
            }
            if matches!(promoted, Promotion::Idle)
                && !has_tool_continuation
                && !needs_model_step(&before)
            {
                return Ok(RunOutcome::Completed { steps });
            }
            match preparer.prepare_step(self.store, session_id, options.now_ms, cancel) {
                Ok(()) => {}
                Err(ModelFailure::Cancelled) => return Ok(RunOutcome::Interrupted { steps }),
                Err(ModelFailure::ProviderQuota) => return Err(RunError::ProviderQuota),
                Err(ModelFailure::Provider(kind)) => return Err(RunError::Provider(kind)),
                Err(ModelFailure::ContextOverflow) => return Err(RunError::ContextOverflow),
                Err(ModelFailure::Failed(error)) => return Err(RunError::Model(error)),
            }
            let session = self
                .store
                .get_session(session_id)?
                .ok_or_else(|| StoreError::NotFound(session_id.to_owned()))?;
            // The preparer has established the current instruction epoch.
            // Earlier native notices are still stored for display but their
            // content is already folded into the epoch's system baseline.
            let history = self.store.instruction_model_messages(session_id)?;
            let context = ModelContext {
                session: &session,
                history: &history,
            };
            match self.model.preflight(context, cancel) {
                Ok(ModelPreflight::Ready) => {}
                Ok(ModelPreflight::NeedsCompaction) => {
                    let admission = self.store.admit_inbox(AdmitInbox {
                        id: self.ids.next_message_id(),
                        session_id: session_id.to_owned(),
                        kind: InboxKind::Compaction,
                        payload: json!({"reason":"auto"}),
                        delivery: Delivery::Steer,
                        now_ms: options.now_ms,
                    })?;
                    let item = match admission {
                        Admission::Enqueued(item) | Admission::AlreadyPending(item) => item,
                        Admission::AlreadyDelivered(_) => {
                            return Err(RunError::InvalidState(
                                "compaction control cannot be a delivered message",
                            ));
                        }
                    };
                    return Ok(RunOutcome::AwaitingControl { item, steps });
                }
                Err(ModelFailure::Cancelled) => return Ok(RunOutcome::Interrupted { steps }),
                Err(ModelFailure::ProviderQuota) => return Err(RunError::ProviderQuota),
                Err(ModelFailure::Provider(kind)) => return Err(RunError::Provider(kind)),
                Err(ModelFailure::ContextOverflow) => return Err(RunError::ContextOverflow),
                Err(ModelFailure::Failed(error)) => return Err(RunError::Model(error)),
            }
            let output = match self.model.step(
                ModelContext {
                    session: &session,
                    history: &history,
                },
                cancel,
            ) {
                Ok(output) => output,
                Err(ModelFailure::Cancelled) => return Ok(RunOutcome::Interrupted { steps }),
                Err(ModelFailure::ProviderQuota) => return Err(RunError::ProviderQuota),
                Err(ModelFailure::Provider(kind)) => return Err(RunError::Provider(kind)),
                Err(ModelFailure::ContextOverflow) => return Err(RunError::ContextOverflow),
                Err(ModelFailure::Failed(error)) => return Err(RunError::Model(error)),
            };
            if cancel.is_cancelled() {
                return Ok(RunOutcome::Interrupted { steps });
            }
            validate_model_output(&output)?;
            let pause_limit_reached = output.finish_reason.as_deref() == Some("pause")
                && consecutive_provider_pauses(&history) + 1 >= MAX_PROVIDER_PAUSE_STEPS;
            let body = assistant_body(
                &output,
                options.now_ms,
                self.model.selected_model_id(),
                self.model.selected_provider_id(),
                self.model.reasoning_binding(),
            );
            let record = self.store.record_message(
                NewMessage {
                    id: self.ids.next_message_id(),
                    session_id: session_id.to_owned(),
                    kind: "assistant".into(),
                    body,
                    created_at_ms: options.now_ms,
                },
                options.now_ms,
            )?;
            preparer.recorded(session_id, std::slice::from_ref(&record));
            steps += 1;
            // The fifth persisted pause is a terminal failed continuation.
            // This boundary is recoverable after restart: the next queued
            // user input may start a new turn instead of hitting the cap again.
            if pause_limit_reached {
                return Err(RunError::InvalidModelOutput(
                    "provider pause continuation limit exceeded",
                ));
            }
        }
        let history = self.store.messages(session_id)?;
        if outstanding_tools(&history)?.is_none()
            && !has_pending_provider_pause(&history)
            && self.store.inbox(session_id)?.is_empty()
            && self.store.pending_requests(session_id)?.is_empty()
        {
            Ok(RunOutcome::Completed { steps })
        } else {
            Ok(RunOutcome::StepLimit { steps })
        }
    }

    fn execute_call(
        &mut self,
        session_id: &str,
        assistant_id: &str,
        call: &ToolCall,
        now_ms: i64,
        cancel: &dyn Cancellation,
        recorded: &mut Vec<MessageRecord>,
    ) -> Result<Option<RequestRecord>, RunError> {
        let request_id = format!("req:{assistant_id}:{}", call.id);
        let guarded = self.tools.requires_attempt_guard(call);
        let safe_rounds = !guarded && self.tools.supports_safe_request_rounds(call);
        let attempt = if guarded {
            self.store.tool_attempt(session_id, &request_id)?
        } else {
            None
        };
        // Pre-v2 databases can contain a request without a tool-attempt guard.
        // Its original call may already have reached an external service.
        if guarded && attempt.is_none() && self.store.request(session_id, &request_id)?.is_some() {
            return Err(RunError::InvalidState(
                "legacy tool request needs manual reconciliation",
            ));
        }
        let mut safe_round = 0_usize;
        let resolution = match &attempt {
            Some(record) if record.state == ToolAttemptState::Started => {
                // Only a tool with a matching durable job may observe and
                // complete this invocation. All other started attempts remain
                // blocked: a remote side effect must never be blindly replayed.
                let recovered = match self.tools.recover_started(call, &request_id, cancel) {
                    Ok(value) => value,
                    Err(ToolFailure::Cancelled) => return Err(RunError::Cancelled),
                    Err(ToolFailure::Failed(error)) => return Err(RunError::Tool(error)),
                };
                match recovered {
                    Some(ToolOutcome::Complete(value)) => {
                        self.record_tool_result(recorded, session_id, call, value, false, now_ms)?;
                        return Ok(None);
                    }
                    Some(ToolOutcome::Detailed {
                        result,
                        detail,
                        is_error,
                    }) => {
                        self.record_detailed_result(
                            recorded, session_id, call, result, detail, is_error, now_ms,
                        )?;
                        return Ok(None);
                    }
                    Some(ToolOutcome::Failed(error)) => {
                        self.record_tool_result(
                            recorded,
                            session_id,
                            call,
                            json!({"error":error}),
                            true,
                            now_ms,
                        )?;
                        return Ok(None);
                    }
                    Some(ToolOutcome::Pause { .. }) => {
                        return Err(RunError::InvalidState(
                            "started tool cannot create a new request during recovery",
                        ));
                    }
                    None => {
                        return Err(RunError::InvalidState(
                            "uncertain tool call; manual reconciliation required",
                        ));
                    }
                }
            }
            Some(record) => {
                let last_id = record
                    .request_id
                    .as_deref()
                    .ok_or(RunError::InvalidState("paused tool has no request ID"))?;
                let request = self
                    .store
                    .request(session_id, last_id)?
                    .ok_or(RunError::InvalidState("paused tool request is missing"))?;
                if request.status != RequestStatus::Resolved {
                    return Err(RunError::InvalidState("request still pending"));
                }
                Some(ResolvedRequest {
                    kind: request.kind,
                    response: request
                        .response
                        .ok_or(RunError::InvalidState("resolved request has no response"))?,
                    request_payload: request
                        .payload
                        .get("request")
                        .cloned()
                        .ok_or(RunError::InvalidState("resolved request has no payload"))?,
                })
            }
            None if !guarded => {
                let mut latest = self.store.request(session_id, &request_id)?;
                if safe_rounds {
                    for round in 1..MAX_TOOL_REQUEST_ROUNDS as usize {
                        if !latest
                            .as_ref()
                            .is_some_and(|record| record.status == RequestStatus::Resolved)
                        {
                            break;
                        }
                        let Some(next) = self
                            .store
                            .request(session_id, &format!("{request_id}:{round}"))?
                        else {
                            break;
                        };
                        latest = Some(next);
                        safe_round = round;
                    }
                }
                match latest {
                    Some(record) if record.status == RequestStatus::Resolved => {
                        Some(ResolvedRequest {
                            kind: record.kind,
                            response: record.response.ok_or(RunError::InvalidState(
                                "resolved request has no response",
                            ))?,
                            request_payload: record
                                .payload
                                .get("request")
                                .cloned()
                                .unwrap_or(Value::Null),
                        })
                    }
                    Some(_) => return Err(RunError::InvalidState("request still pending")),
                    None => None,
                }
            }
            None => None,
        };
        if let Some(ResolvedRequest {
            kind: RequestKind::Permission,
            response,
            ..
        }) = &resolution
        {
            match response.get("decision").and_then(Value::as_str) {
                Some("reject" | "deny") => {
                    let mut result = json!({"error":"permission denied"});
                    if let Some(message) = response.get("message").and_then(Value::as_str) {
                        // This durable tool result is projected into the next
                        // model step's history without calling the backend.
                        result["message"] = json!(message);
                    }
                    self.record_tool_result(recorded, session_id, call, result, true, now_ms)?;
                    return Ok(None);
                }
                Some("once" | "allow") => {}
                _ => {
                    // A malformed answer cannot grant side effects. Persist a
                    // denied result so an immutable response never stalls recovery.
                    self.record_tool_result(
                        recorded,
                        session_id,
                        call,
                        json!({"error":"permission not granted"}),
                        true,
                        now_ms,
                    )?;
                    return Ok(None);
                }
            }
        }
        if guarded {
            self.store.begin_tool_attempt(
                session_id,
                &request_id,
                attempt
                    .as_ref()
                    .and_then(|record| record.request_id.as_deref()),
            )?;
        }
        let outcome =
            match self
                .tools
                .execute_with_attempt(call, resolution.as_ref(), &request_id, cancel)
            {
                Ok(outcome) => outcome,
                Err(ToolFailure::Cancelled) => return Err(RunError::Cancelled),
                Err(ToolFailure::Failed(error)) => return Err(RunError::Tool(error)),
            };
        match outcome {
            ToolOutcome::Complete(value) => {
                self.record_tool_result(recorded, session_id, call, value, false, now_ms)?;
                Ok(None)
            }
            ToolOutcome::Detailed {
                result,
                detail,
                is_error,
            } => {
                self.record_detailed_result(
                    recorded, session_id, call, result, detail, is_error, now_ms,
                )?;
                Ok(None)
            }
            ToolOutcome::Failed(error) => {
                self.record_tool_result(
                    recorded,
                    session_id,
                    call,
                    json!({"error":error}),
                    true,
                    now_ms,
                )?;
                Ok(None)
            }
            ToolOutcome::Pause { kind, payload } => {
                let request_payload = json!({
                    "tool_call":{"id":call.id,"name":call.name,"input":call.input},
                    "request":payload
                });
                let request = if guarded {
                    if attempt
                        .as_ref()
                        .is_some_and(|record| record.pause_count >= MAX_TOOL_REQUEST_ROUNDS)
                    {
                        self.record_tool_result(
                            recorded,
                            session_id,
                            call,
                            json!({"error":"too_many_tool_request_rounds"}),
                            true,
                            now_ms,
                        )?;
                        return Ok(None);
                    }
                    self.store.record_tool_pause(
                        session_id,
                        &request_id,
                        kind,
                        request_payload,
                        now_ms,
                    )?
                } else {
                    let id = match resolution.as_ref() {
                        None => request_id,
                        Some(previous)
                            if safe_rounds
                                && previous.kind == RequestKind::Permission
                                && (kind == RequestKind::Question
                                    || (kind == RequestKind::Permission
                                        && previous
                                            .request_payload
                                            .get("action")
                                            .and_then(Value::as_str)
                                            == Some("external_directory")
                                        && payload.get("externalDirectoryApproved")
                                            == previous
                                                .request_payload
                                                .get("resources")
                                                .and_then(Value::as_array)
                                                .and_then(|resources| resources.first())
                                        || kind == RequestKind::Permission
                                            && previous
                                                .request_payload
                                                .get("documentAuth")
                                                .is_some()
                                            && payload.get("documentAuth").is_some()
                                            && payload.get("previousPermissionRequest")
                                                == Some(&previous.request_payload))) =>
                        {
                            if safe_round + 1 >= MAX_TOOL_REQUEST_ROUNDS as usize {
                                self.record_tool_result(
                                    recorded,
                                    session_id,
                                    call,
                                    json!({"error":"too_many_tool_request_rounds"}),
                                    true,
                                    now_ms,
                                )?;
                                return Ok(None);
                            }
                            format!("{request_id}:{}", safe_round + 1)
                        }
                        Some(_) => {
                            return Err(RunError::InvalidState(
                                "tool paused again after request resolution",
                            ));
                        }
                    };
                    self.store.record_request(NewRequest {
                        id,
                        session_id: session_id.to_owned(),
                        kind,
                        payload: request_payload,
                        now_ms,
                    })?
                };
                Ok(Some(request))
            }
        }
    }

    /// A stopped reply leaves no call without a result: the one that was
    /// running (`running`) may have partly taken effect, the rest never ran.
    /// So nothing runs again by itself, and the model learns what happened.
    fn record_stopped<P: StepPreparer + ?Sized>(
        &mut self,
        session_id: &str,
        assistant_id: &str,
        calls: &[ToolCall],
        running: bool,
        now_ms: i64,
        preparer: &mut P,
    ) -> Result<(), RunError> {
        let mut recorded = Vec::new();
        for (index, call) in calls.iter().enumerate() {
            let error = if running && index == 0 {
                "stopped by the user before it finished; it may have partly taken effect"
            } else {
                "not run: the user stopped the reply"
            };
            // `stopped` ends the step: the next model request carries the
            // user's next message with these results (`stopped_step`).
            let body = json!({
                "executor":{"version":EXECUTOR_FORMAT},
                "tool_call_id":call.id,
                "name":call.name,
                "result":{"error":error},
                "is_error":true,
                "stopped":true,
                "time":{"completed":now_ms}
            });
            self.record_tool_body(&mut recorded, session_id, body, now_ms)?;
        }
        if !recorded.is_empty() {
            preparer.tool_recorded(session_id, assistant_id, &recorded);
        }
        Ok(())
    }

    fn record_tool_result(
        &mut self,
        recorded: &mut Vec<MessageRecord>,
        session_id: &str,
        call: &ToolCall,
        value: Value,
        is_error: bool,
        now_ms: i64,
    ) -> Result<(), RunError> {
        let body = json!({
            "executor":{"version":EXECUTOR_FORMAT},
            "tool_call_id":call.id,
            "name":call.name,
            "result":value,
            "is_error":is_error,
            "time":{"completed":now_ms}
        });
        self.record_tool_body(recorded, session_id, body, now_ms)
    }

    /// `detail` is display data: the model projection reads only `result`.
    #[allow(clippy::too_many_arguments)]
    fn record_detailed_result(
        &mut self,
        recorded: &mut Vec<MessageRecord>,
        session_id: &str,
        call: &ToolCall,
        result: Value,
        detail: Value,
        is_error: bool,
        now_ms: i64,
    ) -> Result<(), RunError> {
        let body = json!({
            "executor":{"version":EXECUTOR_FORMAT},
            "tool_call_id":call.id,
            "name":call.name,
            "result":result,
            "detail":detail,
            "is_error":is_error,
            "time":{"completed":now_ms}
        });
        self.record_tool_body(recorded, session_id, body, now_ms)
    }

    fn record_tool_body(
        &mut self,
        recorded: &mut Vec<MessageRecord>,
        session_id: &str,
        body: Value,
        now_ms: i64,
    ) -> Result<(), RunError> {
        let record = self.store.record_message(
            NewMessage {
                id: self.ids.next_message_id(),
                session_id: session_id.to_owned(),
                kind: "tool".into(),
                body,
                created_at_ms: now_ms,
            },
            now_ms,
        )?;
        recorded.push(record);
        Ok(())
    }
}

fn validate_model_output(output: &TurnOutput) -> Result<(), RunError> {
    if output.finish_reason.as_deref() == Some("content-filter") {
        return Err(RunError::Provider(ProviderFailure::ContentFilter));
    }
    if output.provider_error.is_some() || output.finish_reason.as_deref() == Some("error") {
        return Err(RunError::InvalidModelOutput(
            "provider error in completed step",
        ));
    }
    if output.finish_reason.is_none() {
        return Err(RunError::InvalidModelOutput("missing finish reason"));
    }
    if output.finish_reason.as_deref() == Some("pause")
        && (output.parts.is_empty()
            || output
                .parts
                .iter()
                .any(|part| matches!(part, OutputPart::ToolCall { .. })))
    {
        return Err(RunError::InvalidModelOutput(
            "invalid provider pause output",
        ));
    }
    let mut ids = HashSet::new();
    for part in &output.parts {
        match part {
            OutputPart::ToolCall { id, name, .. } => {
                if id.is_empty() || id.len() > 256 || name.is_empty() || !ids.insert(id) {
                    return Err(RunError::InvalidModelOutput(
                        "invalid or duplicate tool call ID",
                    ));
                }
            }
            OutputPart::Reasoning {
                continuation: Some(ReasoningContinuation::Responses { item }),
                ..
            } if item["type"] != "reasoning"
                || item["id"].as_str().is_none_or(str::is_empty)
                || item["encrypted_content"].as_str().is_none_or(str::is_empty) =>
            {
                return Err(RunError::InvalidModelOutput(
                    "invalid Responses reasoning continuation",
                ))
            }
            OutputPart::Reasoning {
                continuation: Some(ReasoningContinuation::Messages { signature }),
                ..
            } if signature.is_empty() => {
                return Err(RunError::InvalidModelOutput(
                    "empty Messages thinking signature",
                ))
            }
            OutputPart::RedactedThinking { data } if data.is_empty() => {
                return Err(RunError::InvalidModelOutput(
                    "empty Messages redacted thinking",
                ))
            }
            OutputPart::ProviderBlock { protocol, block }
                if *protocol != linden_protocol::TextProtocol::Messages
                    || !block.is_object()
                    || block.get("type").and_then(Value::as_str).is_none() =>
            {
                return Err(RunError::InvalidModelOutput("invalid provider block"))
            }
            _ => {}
        }
    }
    Ok(())
}

fn assistant_body(
    output: &TurnOutput,
    now_ms: i64,
    selected_model_id: Option<&str>,
    selected_provider_id: Option<&str>,
    reasoning_binding: Option<&str>,
) -> Value {
    let parts = output
        .parts
        .iter()
        .map(|part| match part {
            OutputPart::Text { id, text } => json!({"type":"text","id":id,"text":text}),
            OutputPart::Reasoning {
                id,
                text,
                continuation,
            } => json!({
                "type":"reasoning","id":id,"text":text,
                "continuation":continuation
            }),
            OutputPart::RedactedThinking { data } => {
                json!({"type":"redacted_thinking","data":data})
            }
            OutputPart::ToolCall { id, name, input } => {
                json!({"type":"tool_call","id":id,"name":name,"input":input})
            }
            OutputPart::ProviderBlock { protocol, block } => {
                json!({"type":"provider_block","protocol":protocol,"block":block})
            }
        })
        .collect::<Vec<_>>();
    // The current model catalog carries no price tiers. As in the old engine
    // with an empty price table, its app-estimated cost is zero; provider token
    // counts remain unknown unless the response actually supplied them.
    let mut body = json!({
        "executor":{"version":EXECUTOR_FORMAT},
        "parts":parts,
        "finish_reason":output.finish_reason,
        "usage":output.usage,
        "cost":0.0,
        "time":{"completed":now_ms}
    });
    if let Some(id) = selected_model_id.filter(|id| !id.is_empty()) {
        body["executor"]["model_id"] = json!(id);
        if let Some(provider) = selected_provider_id.filter(|provider| !provider.is_empty()) {
            body["executor"]["provider_id"] = json!(provider);
        }
    }
    if let Some(binding) = reasoning_binding.filter(|binding| !binding.is_empty()) {
        body["executor"]["reasoning_binding"] = json!(binding);
    }
    body
}

/// Only messages in this crate's format are interpreted for tool continuation.
/// Imported legacy history remains visible to a ModelClient but never causes a
/// guessed tool retry.
fn outstanding_tools(
    history: &[MessageRecord],
) -> Result<Option<(String, Vec<ToolCall>)>, RunError> {
    let Some(index) = history.iter().rposition(|message| {
        message.kind == "assistant"
            && message
                .body
                .pointer("/executor/version")
                .and_then(Value::as_u64)
                == Some(EXECUTOR_FORMAT)
    }) else {
        return Ok(None);
    };
    let assistant = &history[index];
    let mut completed = HashSet::new();
    for message in &history[index + 1..] {
        if message.kind == "tool"
            && message
                .body
                .pointer("/executor/version")
                .and_then(Value::as_u64)
                == Some(EXECUTOR_FORMAT)
        {
            if let Some(id) = message.body.get("tool_call_id").and_then(Value::as_str) {
                completed.insert(id);
            }
        }
    }
    let parts = assistant.body["parts"]
        .as_array()
        .ok_or(RunError::InvalidState("assistant parts missing"))?;
    let mut calls = Vec::new();
    for part in parts {
        if part["type"] != "tool_call" {
            continue;
        }
        let id = part["id"]
            .as_str()
            .ok_or(RunError::InvalidState("tool call ID missing"))?;
        if completed.contains(id) {
            continue;
        }
        let name = part["name"]
            .as_str()
            .ok_or(RunError::InvalidState("tool name missing"))?;
        calls.push(ToolCall {
            id: id.to_owned(),
            name: name.to_owned(),
            input: part["input"].clone(),
        });
    }
    if calls.is_empty() {
        Ok(None)
    } else {
        Ok(Some((assistant.id.clone(), calls)))
    }
}

/// A promoted message or completed tool result without a following assistant
/// remains work even if its inbox entry has already been consumed. This makes
/// failed/cancelled model steps retryable without duplicating user input.
fn needs_model_step(history: &[MessageRecord]) -> bool {
    history.last().is_some_and(|message| {
        matches!(message.kind.as_str(), "user" | "synthetic")
            || (message.kind == "tool" && message.body["stopped"] != true)
            || (message.kind == "compaction" && message.body["resume_pending"] == true)
    }) || has_pending_provider_pause(history)
}

/// Five persisted pauses mark a terminal failed continuation. The count is
/// durable, so a later run can admit a queued user without repeating the
/// failed provider continuation or needing a separate mutable marker.
fn has_pending_provider_pause(history: &[MessageRecord]) -> bool {
    matches!(
        consecutive_provider_pauses(history),
        1..MAX_PROVIDER_PAUSE_STEPS
    )
}

/// Count only the uninterrupted provider-paused assistant suffix. A
/// compaction checkpoint can be appended after a pause while summarizing only
/// the prefix before the latest user, so it must not end that continuation.
/// The count also survives a step limit or process restart without admitting
/// queued user input.
fn consecutive_provider_pauses(history: &[MessageRecord]) -> usize {
    let mut count = 0;
    for message in history.iter().rev() {
        if matches!(
            message.kind.as_str(),
            "idle" | "agent-switched" | "model-switched" | "location-switched" | "compaction"
        ) {
            continue;
        }
        if message.kind == "assistant"
            && message
                .body
                .pointer("/executor/version")
                .and_then(Value::as_u64)
                == Some(EXECUTOR_FORMAT)
            && message.body["finish_reason"] == "pause"
        {
            count += 1;
        } else {
            break;
        }
    }
    count
}

/// Whether the user stopped the latest step while its tools ran: its calls
/// were settled as stopped, and the step does not continue on its own.
fn stopped_step(history: &[MessageRecord]) -> bool {
    history
        .iter()
        .rev()
        .take_while(|message| message.kind != "assistant")
        .any(|message| message.kind == "tool" && message.body["stopped"] == true)
}

fn last_assistant_called_tools(history: &[MessageRecord]) -> bool {
    if stopped_step(history) {
        return false;
    }
    history
        .iter()
        .rev()
        .find(|message| message.kind == "assistant")
        .filter(|message| {
            message
                .body
                .pointer("/executor/version")
                .and_then(Value::as_u64)
                == Some(EXECUTOR_FORMAT)
        })
        .and_then(|message| message.body.get("parts"))
        .and_then(Value::as_array)
        .is_some_and(|parts| parts.iter().any(|part| part["type"] == "tool_call"))
}
