//! Ephemeral attachment of an explicitly selected MCP import action.
//!
//! The host owns selection, environment, authorization and persistence. This
//! module never reads a path, process environment or credential store.

use crate::{
    approval::registration_id,
    resolve_server,
    store::{ConfigScope, ServiceReference},
    ResolveError,
};
use linden_mcp_import::{DecisionKind, PlannedAction, Platform};
use linden_mcp_runtime::{
    oauth::{AuthorizedMcpOAuth, OAuthOptions},
    ConnectionState, McpRuntime, RegistrationHandle, RuntimeError, ServerSpec, ServerStatus,
    TransportSpec,
};
use std::{collections::BTreeMap, sync::Arc};

/// Error categories contain no imported command, URL, header or credential.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AttachError {
    InvalidAction,
    ReplacementRequiresCommit,
    Resolve(ResolveError),
    Runtime(RuntimeError),
    OAuthDisabled,
    UnsupportedOAuthTransport,
}

impl From<ResolveError> for AttachError {
    fn from(value: ResolveError) -> Self {
        Self::Resolve(value)
    }
}

impl From<RuntimeError> for AttachError {
    fn from(value: RuntimeError) -> Self {
        Self::Runtime(value)
    }
}

/// The authorization options can include a private challenge or query string.
/// This type deliberately does not implement Debug or Serialize.
pub struct AuthorizationRequest {
    pub service_id: String,
    pub enabled: bool,
    pub options: OAuthOptions,
}

/// Runtime-only result. No variant claims a durable configuration commit.
pub enum AttachOutcome {
    Skipped,
    Ready(ServerStatus),
    Disabled(ServerStatus),
    NeedsAuth(AuthorizationRequest),
    Failed {
        status: ServerStatus,
        error: RuntimeError,
    },
}

fn selected_server(
    action: &PlannedAction,
) -> Result<&linden_mcp_import::ParsedServer, AttachError> {
    if action.decision == DecisionKind::Replace {
        return Err(AttachError::ReplacementRequiresCommit);
    }
    if action.decision != DecisionKind::Create {
        return Err(AttachError::InvalidAction);
    }
    action
        .server
        .as_ref()
        .filter(|server| server.id == action.name)
        .ok_or(AttachError::InvalidAction)
}

fn unauthenticated_oauth_options(spec: &ServerSpec) -> Option<OAuthOptions> {
    let TransportSpec::StreamableHttp { url, headers } = &spec.transport else {
        return None;
    };
    if headers
        .keys()
        .any(|name| name.eq_ignore_ascii_case("authorization"))
    {
        return None;
    }
    Some(OAuthOptions::new(url.clone()))
}

/// Attach one action from a caller-created `plan_import` to the in-memory MCP
/// runtime. The caller must keep its original plan for any later authorization.
/// Explicit OAuth settings produce `NeedsAuth` before registration for an
/// enabled service; they are never discarded in a plaintext connection
/// attempt. Disabled services register as disabled without authorization or a
/// connection. A 401 from an otherwise unconfigured Streamable HTTP service
/// also produces `NeedsAuth`.
///
/// This does not persist a service or replace an existing registration. The
/// host must commit configuration through its authoritative store and
/// recheck the import plan revision before calling this API in production.
pub async fn attach_action(
    runtime: &McpRuntime,
    action: &PlannedAction,
    environment: &BTreeMap<String, String>,
    platform: Platform,
) -> Result<AttachOutcome, AttachError> {
    attach_action_tracked(runtime, action, environment, platform, None, |_| {}).await
}

/// Attach only a committed declaration with a store-bound approval identity.
pub(crate) async fn attach_action_persisted(
    runtime: &McpRuntime,
    action: &PlannedAction,
    environment: &BTreeMap<String, String>,
    platform: Platform,
    scope: &ConfigScope,
    reference: &ServiceReference,
) -> Result<AttachOutcome, AttachError> {
    attach_action_tracked(
        runtime,
        action,
        environment,
        platform,
        Some((scope, reference)),
        |_| {},
    )
    .await
}

/// Like `attach_action`, but gives the owning restore an identity handle at
/// the registration boundary, before the next cancellation point.
pub(crate) async fn attach_action_tracked(
    runtime: &McpRuntime,
    action: &PlannedAction,
    environment: &BTreeMap<String, String>,
    platform: Platform,
    persisted: Option<(&ConfigScope, &ServiceReference)>,
    mut registered: impl FnMut(RegistrationHandle),
) -> Result<AttachOutcome, AttachError> {
    if action.decision == DecisionKind::Skip {
        return if action.server.is_none() {
            Ok(AttachOutcome::Skipped)
        } else {
            Err(AttachError::InvalidAction)
        };
    }
    let source = selected_server(action)?;
    let resolved = resolve_server(source, environment, platform)?;
    if !resolved.runtime.enabled {
        let has_explicit_oauth = resolved.oauth.is_some();
        let mut spec = resolved.runtime;
        if has_explicit_oauth {
            // A disabled service must remain inert when the generic runtime
            // set_enabled API is used later. Preserve the OAuth requirement in
            // the runtime slot instead of registering a plain HTTP transport.
            spec.transport = match spec.transport {
                TransportSpec::StreamableHttp { url, headers } => {
                    TransportSpec::StreamableHttpOAuthPending { url, headers }
                }
                _ => return Err(AttachError::UnsupportedOAuthTransport),
            };
        }
        let id = spec.id.clone();
        let handle = match persisted {
            Some((scope, reference)) => {
                let identity = registration_id(scope, reference, &spec, None);
                runtime.register_tracked_persisted(spec, identity).await?
            }
            None => runtime.register_tracked(spec).await?,
        };
        registered(handle);
        return Ok(AttachOutcome::Disabled(runtime.status(&id).await?));
    }
    if let Some(options) = resolved.oauth_request()? {
        return Ok(AttachOutcome::NeedsAuth(AuthorizationRequest {
            service_id: source.id.clone(),
            enabled: source.enabled,
            options,
        }));
    }
    let can_authorize = !resolved.oauth_disabled;
    let authorization = can_authorize
        .then(|| unauthenticated_oauth_options(&resolved.runtime))
        .flatten();
    let id = resolved.runtime.id.clone();
    let handle = match persisted {
        Some((scope, reference)) => {
            let identity = registration_id(scope, reference, &resolved.runtime, None);
            runtime
                .register_tracked_persisted(resolved.runtime, identity)
                .await?
        }
        None => runtime.register_tracked(resolved.runtime).await?,
    };
    registered(handle);
    match runtime.connect(&id).await {
        Ok(()) => Ok(AttachOutcome::Ready(runtime.status(&id).await?)),
        Err(RuntimeError::AuthorizationRequired) if authorization.is_some() => {
            let mut options = authorization.expect("checked above");
            options.challenge = runtime.authorization_challenge(&id).await?;
            Ok(AttachOutcome::NeedsAuth(AuthorizationRequest {
                service_id: id,
                enabled: true,
                options,
            }))
        }
        Err(error) => Ok(AttachOutcome::Failed {
            status: runtime.status(&id).await?,
            error,
        }),
    }
}

/// Complete the host-managed system-browser OAuth flow. The host must obtain
/// `AuthorizedMcpOAuth` from `oauth::authorize_with_browser` or a credential
/// store, then explicitly pass it here. No browser or credential store is
/// accessed by this function. Only a previous unauthenticated 401 slot may be
/// replaced; a ready/disabled service is never overwritten implicitly.
pub async fn attach_authorized_action(
    runtime: &McpRuntime,
    action: &PlannedAction,
    environment: &BTreeMap<String, String>,
    platform: Platform,
    authorization: Arc<AuthorizedMcpOAuth>,
) -> Result<AttachOutcome, AttachError> {
    attach_authorized_action_inner(runtime, action, environment, platform, authorization, None)
        .await
}

/// The OAuth write ID changes on explicit reauthorization. A refresh may also
/// rotate it; that conservative change can require a new approval on restart.
pub async fn attach_authorized_action_persisted(
    runtime: &McpRuntime,
    action: &PlannedAction,
    environment: &BTreeMap<String, String>,
    platform: Platform,
    authorization: Arc<AuthorizedMcpOAuth>,
    binding: (&ConfigScope, &ServiceReference, &str),
) -> Result<AttachOutcome, AttachError> {
    attach_authorized_action_inner(
        runtime,
        action,
        environment,
        platform,
        authorization,
        Some(binding),
    )
    .await
}

async fn attach_authorized_action_inner(
    runtime: &McpRuntime,
    action: &PlannedAction,
    environment: &BTreeMap<String, String>,
    platform: Platform,
    authorization: Arc<AuthorizedMcpOAuth>,
    persisted: Option<(&ConfigScope, &ServiceReference, &str)>,
) -> Result<AttachOutcome, AttachError> {
    let source = selected_server(action)?;
    let resolved = resolve_server(source, environment, platform)?;
    if resolved.oauth_disabled {
        return Err(AttachError::OAuthDisabled);
    }
    // Even after authorization, reject fields that the SDK could not carry.
    let _ = resolved.oauth_request()?;
    let ServerSpec {
        id,
        transport,
        protocol_mode,
        enabled,
        connect_timeout,
        catalog_timeout,
        call_timeout,
    } = resolved.runtime;
    let TransportSpec::StreamableHttp { url, headers } = transport else {
        return Err(AttachError::UnsupportedOAuthTransport);
    };
    if headers
        .keys()
        .any(|name| name.eq_ignore_ascii_case("authorization"))
    {
        return Err(AttachError::Resolve(ResolveError::HeaderConflict));
    }
    match runtime.status(&id).await {
        Ok(status) if status.state == ConnectionState::AuthorizationRequired => {
            runtime.unregister(&id).await?;
        }
        Ok(_) => return Err(AttachError::Runtime(RuntimeError::AlreadyExists)),
        Err(RuntimeError::NotFound) => {}
        Err(error) => return Err(AttachError::Runtime(error)),
    }
    let spec = ServerSpec {
        id: id.clone(),
        transport: TransportSpec::StreamableHttpOAuth {
            url,
            headers,
            authorization,
        },
        protocol_mode,
        enabled,
        connect_timeout,
        catalog_timeout,
        call_timeout,
    };
    match persisted {
        Some((scope, reference, write_id)) => {
            let identity = registration_id(scope, reference, &spec, Some(write_id));
            runtime.register_tracked_persisted(spec, identity).await?;
        }
        None => runtime.register(spec).await?,
    }
    if !enabled {
        return Ok(AttachOutcome::Disabled(runtime.status(&id).await?));
    }
    match runtime.connect(&id).await {
        Ok(()) => Ok(AttachOutcome::Ready(runtime.status(&id).await?)),
        Err(error) => Ok(AttachOutcome::Failed {
            status: runtime.status(&id).await?,
            error,
        }),
    }
}
