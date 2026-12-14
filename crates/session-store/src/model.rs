use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Core mode is an authority boundary, not a property inferred from a path.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CoreSessionMode {
    Chat,
    Work,
}

impl CoreSessionMode {
    pub(crate) fn as_db(self) -> &'static str {
        match self {
            Self::Chat => "chat",
            Self::Work => "work",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SessionMode {
    Chat,
    Work,
    /// Existing core rows without an explicit mode have no work authority.
    Unclassified,
}

impl SessionMode {
    pub fn core(self) -> Option<CoreSessionMode> {
        match self {
            Self::Chat => Some(CoreSessionMode::Chat),
            Self::Work => Some(CoreSessionMode::Work),
            Self::Unclassified => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SessionInfo {
    pub id: String,
    pub mode: SessionMode,
    pub parent_id: Option<String>,
    pub directory: String,
    pub title: Option<String>,
    pub permissions: Option<Value>,
    pub metadata: Option<Value>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub staged_revert: bool,
}

/// What every session records about its use: the agent it runs as, how
/// and when its last execution ended, and when someone last viewed it. A
/// session is unread while it ended after it was last viewed.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct SessionState {
    pub agent: Option<String>,
    pub idle_outcome: Option<String>,
    pub idle_at_ms: Option<i64>,
    pub viewed_at_ms: Option<i64>,
}

#[derive(Clone, Debug)]
pub struct CreateSession {
    pub id: String,
    pub parent_id: Option<String>,
    pub directory: Option<String>,
    pub title: Option<String>,
    pub permissions: Option<Value>,
    pub metadata: Option<Value>,
    pub now_ms: i64,
}

/// Historical provenance for a core-only fork. The source ID remains a
/// snapshot label if its original session is later deleted.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoreFork {
    pub session_id: String,
    pub boundary_type: String,
    pub message_id: String,
}

#[derive(Clone, Debug)]
pub struct ForkCoreSession {
    pub source_id: String,
    pub target_id: String,
    pub before: Option<String>,
    /// Keep only the last turn of the selected history: from its final user
    /// message to the boundary.
    pub turn: bool,
    pub now_ms: i64,
}

/// Mutable presentation fields for a core-only session. File permissions and
/// location remain exclusively owned by their separate trusted host paths.
#[derive(Clone, Debug)]
pub struct UpdateCoreSession {
    pub title: Option<String>,
    pub metadata: Option<Value>,
    pub archived: Option<bool>,
    pub now_ms: i64,
}

#[derive(Clone, Debug)]
pub struct CoreSessionUpdateResult {
    pub info: SessionInfo,
    pub archived_at_ms: Option<i64>,
    pub title_changed: bool,
    pub metadata_changed: bool,
    pub archive_changed: bool,
}

#[derive(Clone, Debug)]
pub struct CoreSessionMoveResult {
    pub info: SessionInfo,
    pub changed: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Delivery {
    Steer,
    Queue,
}

impl Delivery {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Steer => "steer",
            Self::Queue => "queue",
        }
    }

    pub(crate) fn from_str(value: &str) -> Option<Self> {
        match value {
            "steer" => Some(Self::Steer),
            "queue" => Some(Self::Queue),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InboxKind {
    User,
    Synthetic,
    Compaction,
    Move,
}

impl InboxKind {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Synthetic => "synthetic",
            Self::Compaction => "compaction",
            Self::Move => "move",
        }
    }

    pub(crate) fn from_str(value: &str) -> Option<Self> {
        match value {
            "user" => Some(Self::User),
            "synthetic" => Some(Self::Synthetic),
            "compaction" => Some(Self::Compaction),
            "move" => Some(Self::Move),
            _ => None,
        }
    }

    pub(crate) const fn is_message(self) -> bool {
        matches!(self, Self::User | Self::Synthetic)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InboxItem {
    pub id: String,
    pub session_id: String,
    pub kind: InboxKind,
    pub payload: Value,
    pub delivery: Delivery,
    pub enqueued_seq: i64,
    pub created_at_ms: i64,
}

#[derive(Clone, Debug)]
pub struct AdmitInbox {
    pub id: String,
    pub session_id: String,
    pub kind: InboxKind,
    pub payload: Value,
    pub delivery: Delivery,
    pub now_ms: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Admission {
    Enqueued(InboxItem),
    AlreadyPending(InboxItem),
    AlreadyDelivered(MessageRecord),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PromotionScope {
    Steer,
    /// Steered input and the next queued control, without promoting a queued message.
    SteerOrControl,
    Input,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Promotion {
    Delivered(Vec<MessageRecord>),
    NeedsControl(InboxItem),
    Idle,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MessageRecord {
    pub id: String,
    pub session_id: String,
    pub kind: String,
    pub body: Value,
    pub seq: i64,
    pub created_at_ms: i64,
}

#[derive(Clone, Debug)]
pub struct NewMessage {
    pub id: String,
    pub session_id: String,
    pub kind: String,
    pub body: Value,
    pub created_at_ms: i64,
}

pub use linden_tool_api::RequestKind;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestStatus {
    Pending,
    Resolved,
}

impl RequestStatus {
    pub(crate) fn from_str(value: &str) -> Option<Self> {
        match value {
            "pending" => Some(Self::Pending),
            "resolved" => Some(Self::Resolved),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RequestRecord {
    pub id: String,
    pub session_id: String,
    pub kind: RequestKind,
    pub payload: Value,
    pub status: RequestStatus,
    pub response: Option<Value>,
    pub created_at_ms: i64,
    pub resolved_at_ms: Option<i64>,
}

/// Durable guard around one external tool call. `Started` means the previous
/// process may have sent a side-effecting request and must not replay it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ToolAttemptState {
    Started,
    Awaiting,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolAttemptRecord {
    pub id: String,
    pub session_id: String,
    pub state: ToolAttemptState,
    pub pause_count: i64,
    pub request_id: Option<String>,
}

#[derive(Clone, Debug)]
pub struct NewRequest {
    pub id: String,
    pub session_id: String,
    pub kind: RequestKind,
    pub payload: Value,
    pub now_ms: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ExecutionClaim {
    pub session_id: String,
    pub claimed_at_ms: i64,
    pub resume_attempts: i64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExecutionEnd {
    Completed,
    Failed,
    UserInterrupted,
    ShutdownInterrupted,
}
