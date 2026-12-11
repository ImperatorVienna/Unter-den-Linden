//! Explicit MCP configuration import for Linden Core.
//!
//! The caller supplies a format and bytes from a paste or user-selected file.
//! This crate never reads paths, scans other products' directories, starts a
//! local process, connects to an MCP endpoint, or persists secrets. The current
//! boundary ends at a validated in-memory import plan. Credential-reference
//! storage and transactional commit remain separate future work.

mod model;
mod parse;
mod preview;

pub use model::{
    CurrentSnapshot, DecisionKind, Destination, Diagnostic, DiagnosticCode, Difference,
    DirectLocal, DirectRemote, ImportDecision, ImportError, ImportFormat, ImportOrigin, ImportPlan,
    ImportPreview, LocalConfig, OAuthOptions, ParsedImport, ParsedServer, PlanError, PlannedAction,
    Platform, PreviewEntry, RemoteConfig, RuntimeOptions, Severity, Source, SyntaxCode, Transport,
};
pub use parse::parse_import;
pub use preview::{plan_import, prepare_direct_local, prepare_direct_remote, preview_import};

#[cfg(test)]
mod tests;
