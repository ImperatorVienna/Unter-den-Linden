//! The contract between the step executor and tool implementations.
//!
//! Tools (routers, local backends, MCP bridges) depend only on this crate, not
//! on the executor or the session store: a tool needs to know what a call, an
//! outcome and a cancellation are, not how steps are persisted.

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, PartialEq)]
pub struct ToolCall {
    pub id: String,
    pub name: String,
    pub input: Value,
}

/// The kind of durable request a tool may pause on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestKind {
    Permission,
    Question,
}

impl RequestKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Permission => "permission",
            Self::Question => "question",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "permission" => Some(Self::Permission),
            "question" => Some(Self::Question),
            _ => None,
        }
    }
}

/// Only the host's tool implementation may declare a request. A Pause may
/// follow a side-effecting call; the executor persists invocation intent before
/// each round and never automatically replays an uncertain attempt.
pub trait ToolExecutor {
    /// Mark calls that may have remote side effects. Such calls get a durable
    /// invocation intent and are never replayed after uncertain interruption.
    fn requires_attempt_guard(&self, _call: &ToolCall) -> bool {
        false
    }

    /// Side-effect-free tools may make bounded, durable permission requests
    /// after a grant. A restart may repeat each transition because it invokes
    /// no external backend and each request ID is deterministic.
    fn supports_safe_request_rounds(&self, _call: &ToolCall) -> bool {
        false
    }

    /// A started attempt is uncertain by default. A tool may opt in only if
    /// it can prove a durable, matching operation identity and observe its
    /// existing result without issuing the side effect again.
    fn recover_started(
        &mut self,
        _call: &ToolCall,
        _attempt_id: &str,
        _cancel: &dyn Cancellation,
    ) -> std::result::Result<Option<ToolOutcome>, ToolFailure> {
        Ok(None)
    }

    /// The executor's durable attempt identity is supplied to tools that
    /// must commit their own linked job before launching asynchronous work.
    fn execute_with_attempt(
        &mut self,
        call: &ToolCall,
        response: Option<&ResolvedRequest>,
        _attempt_id: &str,
        cancel: &dyn Cancellation,
    ) -> std::result::Result<ToolOutcome, ToolFailure> {
        self.execute(call, response, cancel)
    }

    fn execute(
        &mut self,
        call: &ToolCall,
        response: Option<&ResolvedRequest>,
        cancel: &dyn Cancellation,
    ) -> std::result::Result<ToolOutcome, ToolFailure>;
}

#[derive(Clone, Debug, PartialEq)]
pub struct ResolvedRequest {
    pub kind: RequestKind,
    pub response: Value,
    /// The immutable payload emitted by the tool for this request round.
    pub request_payload: Value,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ToolOutcome {
    Complete(Value),
    /// A result with data kept only for display: the model sees `result`;
    /// `detail` is stored beside it in the tool record and never sent.
    Detailed {
        result: Value,
        detail: Value,
        is_error: bool,
    },
    Failed(String),
    Pause {
        kind: RequestKind,
        payload: Value,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub enum ToolFailure {
    Cancelled,
    Failed(String),
}

pub trait Cancellation {
    fn is_cancelled(&self) -> bool;
}

pub struct NeverCancel;
impl Cancellation for NeverCancel {
    fn is_cancelled(&self) -> bool {
        false
    }
}
