use std::collections::BTreeMap;

/// The caller chooses the source format; it is never guessed from file paths.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ImportFormat {
    ClaudeJson,
    CodexToml,
    OpenCodeJsonc,
}

/// Origin is metadata only. No variant gives the parser permission to read a path.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ImportOrigin {
    Pasted,
    SelectedFile,
    LegacyLinden,
    DirectEntry,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Source {
    DirectLocal,
    DirectRemote,
    ClaudeJson,
    CodexToml,
    OpenCodeJsonc,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Transport {
    Stdio,
    StreamableHttp,
    LegacySse,
}

impl Transport {
    pub fn is_local(self) -> bool {
        matches!(self, Self::Stdio)
    }
}

/// Contains potentially sensitive values. Deliberately neither `Debug` nor `Serialize`.
#[derive(Clone, PartialEq)]
pub struct ParsedServer {
    pub id: String,
    pub source: Source,
    pub enabled: bool,
    pub transport: Transport,
    pub local: Option<LocalConfig>,
    pub remote: Option<RemoteConfig>,
    pub runtime: RuntimeOptions,
}

impl ParsedServer {
    /// Compare behavior without treating the recorded import source as a change.
    pub fn same_configuration(&self, other: &Self) -> bool {
        self.id == other.id
            && self.enabled == other.enabled
            && self.transport == other.transport
            && self.local == other.local
            && self.remote == other.remote
            && self.runtime == other.runtime
    }
}

/// Command arguments and environment values may contain secrets.
#[derive(Clone, PartialEq)]
pub struct LocalConfig {
    pub command: String,
    pub args: Vec<String>,
    pub cwd: Option<String>,
    pub environment: BTreeMap<String, String>,
    /// Names of environment variables to inherit at run time; not evaluated here.
    pub inherit_environment: Vec<String>,
}

/// Request headers, bearer variable names and the URL may contain secrets.
#[derive(Clone, PartialEq)]
pub struct RemoteConfig {
    pub url: String,
    pub headers: BTreeMap<String, String>,
    pub environment_headers: BTreeMap<String, String>,
    pub bearer_token_env_var: Option<String>,
    pub oauth: Option<OAuthOptions>,
    pub oauth_disabled: bool,
}

/// OAuth client configuration only. Never stores access or refresh tokens.
#[derive(Clone, Default, PartialEq)]
pub struct OAuthOptions {
    pub client_id: Option<String>,
    pub client_secret: Option<String>,
    pub callback_port: Option<u16>,
    pub callback_url: Option<String>,
    pub redirect_uri: Option<String>,
    pub scope: Option<String>,
    pub auth_server_metadata_url: Option<String>,
    pub scopes: Vec<String>,
}

#[derive(Clone, Default, PartialEq)]
pub struct RuntimeOptions {
    pub startup_timeout_ms: Option<u64>,
    pub tool_timeout_ms: Option<u64>,
    pub catalog_timeout_ms: Option<u64>,
    pub timeout_ms: Option<u64>,
    pub codemode: Option<bool>,
    pub protocol: Option<String>,
}

/// Values supplied by a future frontend for a local stdio service.
pub struct DirectLocal {
    pub name: String,
    pub command: String,
    pub args: Vec<String>,
    pub cwd: Option<String>,
    pub environment: BTreeMap<String, String>,
    pub enabled: bool,
}

/// Values supplied by a future frontend for a remote MCP service.
pub struct DirectRemote {
    pub name: String,
    pub url: String,
    pub transport: Transport,
    pub headers: BTreeMap<String, String>,
    pub oauth: Option<OAuthOptions>,
    pub oauth_disabled: bool,
    pub enabled: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Severity {
    Warning,
    Blocked,
}

/// Codes and field paths only: diagnostics must never embed a supplied value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DiagnosticCode {
    InvalidName,
    ReservedName,
    InvalidType,
    MissingRequired,
    FieldConflict,
    UnsupportedField,
    InvalidUrl,
    LimitExceeded,
    UnresolvedReference,
    UnavailableOnPlatform,
    DestinationNotAuthorized,
    ExistingName,
    MissingReplacement,
    TransportChange,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Diagnostic {
    pub severity: Severity,
    pub code: DiagnosticCode,
    pub field: String,
}

impl Diagnostic {
    pub(crate) fn blocked(code: DiagnosticCode, field: &str) -> Self {
        Self {
            severity: Severity::Blocked,
            code,
            field: field.to_owned(),
        }
    }

    pub(crate) fn warning(code: DiagnosticCode, field: &str) -> Self {
        Self {
            severity: Severity::Warning,
            code,
            field: field.to_owned(),
        }
    }
}

/// Contains original imported settings. Do not serialize or log this object.
pub struct ParsedImport {
    pub(crate) origin: ImportOrigin,
    pub(crate) entries: Vec<ParsedEntry>,
}

pub(crate) struct ParsedEntry {
    pub(crate) name: String,
    pub(crate) source: Source,
    pub(crate) spec: Option<ParsedServer>,
    pub(crate) diagnostics: Vec<Diagnostic>,
}

impl ParsedImport {
    pub fn origin(&self) -> ImportOrigin {
        self.origin
    }
    pub fn len(&self) -> usize {
        self.entries.len()
    }
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SyntaxCode {
    InvalidJson,
    InvalidToml,
    DuplicateKey,
    UnterminatedComment,
    UnterminatedString,
}

/// Does not carry parser error prose, source excerpts, or input values.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ImportError {
    InvalidUtf8,
    TooLarge,
    Syntax {
        code: SyntaxCode,
        line: usize,
        column: usize,
    },
    MissingContainer,
    InvalidContainer,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Platform {
    Desktop,
    Chat,
}

/// The host must supply a currently authorized project identifier; this crate
/// never discovers project directories or checks the file system.
#[derive(Clone, Eq, PartialEq)]
pub enum Destination {
    Account {
        profile_id: String,
    },
    Project {
        project_id: String,
        authorized: bool,
    },
}

#[derive(Clone, Default)]
pub struct CurrentSnapshot {
    pub revision: u64,
    pub services: BTreeMap<String, ParsedServer>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Difference {
    New,
    Unchanged,
    Changed,
}

/// Safe for presentation: no command, arguments, headers, OAuth fields or URL query.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PreviewEntry {
    pub name: String,
    pub source: Source,
    pub transport: Option<Transport>,
    pub enabled: Option<bool>,
    pub remote_origin: Option<String>,
    pub already_exists: bool,
    pub difference: Difference,
    pub diagnostics: Vec<Diagnostic>,
}

impl PreviewEntry {
    pub fn blocked(&self) -> bool {
        self.diagnostics
            .iter()
            .any(|d| d.severity == Severity::Blocked)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ImportPreview {
    pub expected_revision: u64,
    pub entries: Vec<PreviewEntry>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DecisionKind {
    Create,
    Replace,
    Skip,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ImportDecision {
    pub name: String,
    pub kind: DecisionKind,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PlanError {
    RevisionChanged,
    UnauthorizedDestination,
    MissingDecision,
    DuplicateDecision,
    UnknownDecision,
    BlockedEntry,
    NameAlreadyExists,
    ReplacementMissing,
    TransportChange,
}

/// An in-memory validated proposal, not a persisted configuration. Contains
/// original sensitive values; the eventual persistence layer must turn them
/// into local credential references before storing.
pub struct ImportPlan {
    pub expected_revision: u64,
    pub destination: Destination,
    pub platform: Platform,
    pub actions: Vec<PlannedAction>,
}

pub struct PlannedAction {
    pub name: String,
    pub decision: DecisionKind,
    pub server: Option<ParsedServer>,
}
