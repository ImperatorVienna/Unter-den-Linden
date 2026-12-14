//! Resolve explicit MCP declarations, commit them to private local storage, and
//! restore one authorized scope into a fresh runtime on host request.
//!
//! This crate never scans user files or other clients' configuration. The
//! host supplies the exact storage path, live scope authorization, and complete
//! environment snapshot. It never opens a browser; OAuth credentials persist
//! only through an explicitly bound, private account-scoped store.

mod activate;
mod approval;
mod oauth_store;
pub use oauth_store::PersistedOAuthCredentials;
mod reconcile;
mod restore;
pub mod store;
pub use activate::{
    attach_action, attach_authorized_action, attach_authorized_action_persisted, AttachError,
    AttachOutcome, AuthorizationRequest,
};
pub use reconcile::{ReconcileError, ReconcileReport, ScopedMcpRuntime};
pub use restore::{RestoreCallbacks, RestoreError, RestoreReport, RestoredService};

use http::{HeaderName, HeaderValue};
use linden_mcp_import::{OAuthOptions, ParsedServer, Platform, RuntimeOptions, Source, Transport};
use linden_mcp_runtime::{McpProtocolMode, ServerSpec, TransportSpec};
#[cfg(feature = "desktop-stdio")]
use std::path::PathBuf;
use std::{
    collections::{BTreeMap, BTreeSet},
    str::FromStr,
    time::Duration,
};
use url::Url;

const MAX_EXPANDED_BYTES: usize = 1024 * 1024;
pub const MAX_MCP_TIMEOUT_MS: u64 = 600_000;

/// Error codes deliberately contain no imported values or environment names.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResolveError {
    InvalidDefinition,
    MissingEnvironment,
    InvalidReference,
    ExpandedValueTooLarge,
    InvalidUrl,
    InvalidHeader,
    HeaderConflict,
    UnavailableOnPlatform,
    UnsupportedOAuthOption,
}

/// Potentially sensitive output. It is intentionally not Debug or Serialize.
/// OAuth client settings remain available to an explicit authorization flow;
/// OAuth access/refresh tokens are never part of an imported declaration.
pub struct ResolvedServer {
    pub runtime: ServerSpec,
    pub oauth: Option<OAuthOptions>,
    pub oauth_disabled: bool,
    pub compatibility: RuntimeOptions,
}

impl ResolvedServer {
    /// Build a browser authorization request only for OAuth settings that the
    /// current runtime can honor exactly. Unsupported imported fields fail
    /// closed instead of being silently discarded during authorization.
    pub fn oauth_request(
        &self,
    ) -> Result<Option<linden_mcp_runtime::oauth::OAuthOptions>, ResolveError> {
        if self.oauth_disabled {
            return Ok(None);
        }
        let Some(source) = &self.oauth else {
            return Ok(None);
        };
        if source.client_secret.is_some() || source.auth_server_metadata_url.is_some() {
            return Err(ResolveError::UnsupportedOAuthOption);
        }
        let url = match &self.runtime.transport {
            TransportSpec::StreamableHttp { url, headers } => {
                if headers
                    .keys()
                    .any(|name| name.eq_ignore_ascii_case("authorization"))
                {
                    return Err(ResolveError::HeaderConflict);
                }
                url
            }
            TransportSpec::LegacySse { .. }
            | TransportSpec::StreamableHttpOAuth { .. }
            | TransportSpec::StreamableHttpOAuthPending { .. } => {
                return Err(ResolveError::UnsupportedOAuthOption);
            }
            #[cfg(feature = "desktop-stdio")]
            TransportSpec::Stdio { .. } => return Err(ResolveError::InvalidDefinition),
        };
        let parsed = Url::parse(url).map_err(|_| ResolveError::InvalidUrl)?;
        if parsed.scheme() != "https" && !is_loopback(&parsed) {
            return Err(ResolveError::InvalidUrl);
        }
        let mut options = linden_mcp_runtime::oauth::OAuthOptions::new(url.clone());
        options.client_id = source.client_id.clone();
        if source.callback_port == Some(0) {
            return Err(ResolveError::InvalidDefinition);
        }
        let redirect = match (&source.redirect_uri, &source.callback_url) {
            (Some(a), Some(b)) if a != b => return Err(ResolveError::UnsupportedOAuthOption),
            (Some(value), _) | (_, Some(value)) => Some(value.clone()),
            (None, None) => None,
        };
        if let (Some(port), Some(uri)) = (source.callback_port, redirect.as_deref()) {
            if Url::parse(uri).ok().and_then(|url| url.port()) != Some(port) {
                return Err(ResolveError::UnsupportedOAuthOption);
            }
        }
        options.redirect_uri = redirect.or_else(|| {
            source
                .callback_port
                .map(|port| format!("http://127.0.0.1:{port}/callback"))
        });
        options.scopes = source.scopes.clone();
        if let Some(scope) = &source.scope {
            if !options.scopes.is_empty() {
                return Err(ResolveError::UnsupportedOAuthOption);
            }
            options.scopes = scope.split_whitespace().map(str::to_owned).collect();
        }
        Ok(Some(options))
    }
}

fn is_loopback(url: &Url) -> bool {
    url.scheme() == "http" && matches!(url.host_str(), Some("127.0.0.1" | "localhost" | "[::1]"))
}

fn posthog_needs_tools_header(url: &str, header_names: &BTreeSet<String>) -> bool {
    let Ok(parsed) = Url::parse(url) else {
        return false;
    };
    let is_posthog = matches!(
        parsed.host_str(),
        Some(
            "mcp.posthog.com" | "mcp-eu.posthog.com" | "mcp.us.posthog.com" | "mcp.eu.posthog.com"
        )
    );
    is_posthog
        && !parsed.query_pairs().any(|(name, _)| name == "mode")
        && !header_names.contains("x-posthog-mcp-mode")
}

/// Resolve only the environment snapshot supplied by the caller. No implicit
/// std::env access occurs. This operation has no network/process side effects.
/// It may be repeated immediately before a runtime connection or after the
/// host's environment changes. It does not grant permission to invoke tools.
pub fn resolve_server(
    source: &ParsedServer,
    environment: &BTreeMap<String, String>,
    platform: Platform,
) -> Result<ResolvedServer, ResolveError> {
    if source.id.is_empty()
        || source.id.len() > 64
        || !source
            .id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
        || source.id.starts_with("linden_")
        || matches!(
            source.id.as_str(),
            "__proto__" | "constructor" | "prototype"
        )
    {
        return Err(ResolveError::InvalidDefinition);
    }
    let transport = match source.transport {
        Transport::Stdio => {
            if platform != Platform::Desktop {
                return Err(ResolveError::UnavailableOnPlatform);
            }
            let local = source
                .local
                .as_ref()
                .ok_or(ResolveError::InvalidDefinition)?;
            if source.remote.is_some() || local.command.trim().is_empty() {
                return Err(ResolveError::InvalidDefinition);
            }
            #[cfg(not(feature = "desktop-stdio"))]
            {
                let _ = (local, environment);
                return Err(ResolveError::UnavailableOnPlatform);
            }
            #[cfg(feature = "desktop-stdio")]
            {
                let command = expand(&local.command, source.source, environment)?;
                if command.trim().is_empty() {
                    return Err(ResolveError::InvalidDefinition);
                }
                let args = local
                    .args
                    .iter()
                    .map(|arg| expand(arg, source.source, environment))
                    .collect::<Result<Vec<_>, _>>()?;
                let cwd = local
                    .cwd
                    .as_ref()
                    .map(|path| expand(path, source.source, environment).map(PathBuf::from))
                    .transpose()?;
                let mut inherited = BTreeMap::new();
                for name in &local.inherit_environment {
                    let value = lookup(environment, name)?;
                    if local.environment.contains_key(name)
                        || inherited.insert(name.clone(), value.to_owned()).is_some()
                    {
                        return Err(ResolveError::InvalidDefinition);
                    }
                }
                for (name, value) in &local.environment {
                    if !valid_variable(name) {
                        return Err(ResolveError::InvalidReference);
                    }
                    inherited.insert(name.clone(), expand(value, source.source, environment)?);
                }
                TransportSpec::Stdio {
                    program: command,
                    args,
                    cwd,
                    environment: inherited,
                }
            }
        }
        Transport::StreamableHttp | Transport::LegacySse => {
            let remote = source
                .remote
                .as_ref()
                .ok_or(ResolveError::InvalidDefinition)?;
            if source.local.is_some() || (remote.oauth_disabled && remote.oauth.is_some()) {
                return Err(ResolveError::InvalidDefinition);
            }
            let url = expand(&remote.url, source.source, environment)?;
            validate_url(&url)?;
            let mut headers = BTreeMap::new();
            let mut names = BTreeSet::new();
            for (name, value) in &remote.headers {
                insert_header(
                    &mut headers,
                    &mut names,
                    name,
                    expand(value, source.source, environment)?,
                )?;
            }
            for (name, variable) in &remote.environment_headers {
                insert_header(
                    &mut headers,
                    &mut names,
                    name,
                    lookup(environment, variable)?.to_owned(),
                )?;
            }
            if let Some(variable) = &remote.bearer_token_env_var {
                let token = lookup(environment, variable)?;
                insert_header(
                    &mut headers,
                    &mut names,
                    "authorization",
                    format!("Bearer {token}"),
                )?;
            }
            // PostHog otherwise wraps its tools in a server-side code-mode
            // tool. Preserve an explicit mode query/header exactly as the old
            // Linden default plugin did; do not rewrite the credential URL.
            if posthog_needs_tools_header(&url, &names) {
                insert_header(
                    &mut headers,
                    &mut names,
                    "x-posthog-mcp-mode",
                    "tools".to_owned(),
                )?;
            }
            match source.transport {
                Transport::StreamableHttp => TransportSpec::StreamableHttp { url, headers },
                Transport::LegacySse => TransportSpec::LegacySse { url, headers },
                Transport::Stdio => unreachable!(),
            }
        }
    };
    let mut runtime = ServerSpec::new(source.id.clone(), transport);
    runtime.protocol_mode = match source.runtime.protocol.as_deref() {
        None | Some("auto") => McpProtocolMode::Auto,
        Some("2026-07-28") if source.transport == Transport::StreamableHttp => {
            McpProtocolMode::Require2026July28
        }
        _ => return Err(ResolveError::InvalidDefinition),
    };
    runtime.enabled = source.enabled;
    if let Some(timeout) = source.runtime.startup_timeout_ms {
        runtime.connect_timeout = bounded_timeout(timeout)?;
    }
    if let Some(timeout) = source.runtime.catalog_timeout_ms {
        runtime.catalog_timeout = Some(bounded_timeout(timeout)?);
    }
    if let Some(timeout) = source.runtime.tool_timeout_ms.or(source.runtime.timeout_ms) {
        runtime.call_timeout = bounded_timeout(timeout)?;
    }
    Ok(ResolvedServer {
        runtime,
        oauth: source
            .remote
            .as_ref()
            .and_then(|remote| remote.oauth.clone()),
        oauth_disabled: source
            .remote
            .as_ref()
            .is_some_and(|remote| remote.oauth_disabled),
        compatibility: source.runtime.clone(),
    })
}

/// Ten minutes, the same ceiling the server applies to its own MCP services.
/// Long tools such as image generation set a little over five minutes.
fn bounded_timeout(ms: u64) -> Result<Duration, ResolveError> {
    if ms == 0 || ms > MAX_MCP_TIMEOUT_MS {
        return Err(ResolveError::InvalidDefinition);
    }
    Ok(Duration::from_millis(ms))
}

fn lookup<'a>(
    environment: &'a BTreeMap<String, String>,
    name: &str,
) -> Result<&'a str, ResolveError> {
    if !valid_variable(name) {
        return Err(ResolveError::InvalidReference);
    }
    environment
        .get(name)
        .map(String::as_str)
        .ok_or(ResolveError::MissingEnvironment)
}

fn valid_variable(name: &str) -> bool {
    let mut chars = name.chars();
    matches!(chars.next(), Some(c) if c == '_' || c.is_ascii_alphabetic())
        && chars.all(|c| c == '_' || c.is_ascii_alphanumeric())
}

fn expand(
    value: &str,
    source: Source,
    environment: &BTreeMap<String, String>,
) -> Result<String, ResolveError> {
    let output = match source {
        Source::ClaudeJson => expand_claude(value, environment)?,
        Source::OpenCodeJsonc => expand_opencode(value, environment)?,
        _ => value.to_owned(),
    };
    if output.len() > MAX_EXPANDED_BYTES {
        return Err(ResolveError::ExpandedValueTooLarge);
    }
    Ok(output)
}

fn expand_claude(
    value: &str,
    environment: &BTreeMap<String, String>,
) -> Result<String, ResolveError> {
    let mut output = String::new();
    let mut rest = value;
    while let Some(start) = rest.find("${") {
        output.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let end = after.find('}').ok_or(ResolveError::InvalidReference)?;
        let expression = &after[..end];
        let (name, default) = match expression.split_once(":-") {
            Some((name, default)) => (name, Some(default)),
            None => (expression, None),
        };
        if !valid_variable(name) {
            return Err(ResolveError::InvalidReference);
        }
        let replacement = environment
            .get(name)
            .map(String::as_str)
            .or(default)
            .ok_or(ResolveError::MissingEnvironment)?;
        output.push_str(replacement);
        if output.len() > MAX_EXPANDED_BYTES {
            return Err(ResolveError::ExpandedValueTooLarge);
        }
        rest = &after[end + 1..];
    }
    output.push_str(rest);
    Ok(output)
}

fn expand_opencode(
    value: &str,
    environment: &BTreeMap<String, String>,
) -> Result<String, ResolveError> {
    let mut output = String::new();
    let mut rest = value;
    while let Some(start) = rest.find("{env:") {
        output.push_str(&rest[..start]);
        let after = &rest[start + 5..];
        let end = after.find('}').ok_or(ResolveError::InvalidReference)?;
        output.push_str(lookup(environment, &after[..end])?);
        if output.len() > MAX_EXPANDED_BYTES {
            return Err(ResolveError::ExpandedValueTooLarge);
        }
        rest = &after[end + 1..];
    }
    output.push_str(rest);
    Ok(output)
}

fn validate_url(value: &str) -> Result<(), ResolveError> {
    if value.is_empty() || value.trim() != value || value.chars().any(char::is_control) {
        return Err(ResolveError::InvalidUrl);
    }
    let url = Url::parse(value).map_err(|_| ResolveError::InvalidUrl)?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(ResolveError::InvalidUrl);
    }
    Ok(())
}

fn insert_header(
    headers: &mut BTreeMap<String, String>,
    seen: &mut BTreeSet<String>,
    name: &str,
    value: String,
) -> Result<(), ResolveError> {
    let header = HeaderName::from_str(name).map_err(|_| ResolveError::InvalidHeader)?;
    HeaderValue::from_str(&value).map_err(|_| ResolveError::InvalidHeader)?;
    let normalized = header.as_str().to_owned();
    if !seen.insert(normalized) {
        return Err(ResolveError::HeaderConflict);
    }
    headers.insert(name.to_owned(), value);
    Ok(())
}
