//! Host-driven reconciliation of one committed scope with an exclusive runtime.
//!
//! The trusted host owns the scope, the runtime, the live session allowlists,
//! and every configuration write. This module never discovers paths, OAuth
//! credentials, process environment, or other clients' services.

use crate::{
    activate::{attach_action_persisted, attach_authorized_action_persisted},
    resolve_server,
    store::{ConfigScope, McpConfigStore, RuntimeSnapshot, ServiceReference, StoreError},
    AttachError, AttachOutcome, AuthorizationRequest, RestoredService,
};
use linden_mcp_import::{DecisionKind, ParsedServer, PlanError, PlannedAction, Platform};
use linden_mcp_runtime::{
    oauth::{AuthorizedMcpOAuth, OAuthOptions},
    ConnectionState, McpRuntime, RuntimeError, TransportSpec,
};
use std::{collections::BTreeMap, sync::Arc};

/// A live runtime must be used for exactly one authorized scope. The host must
/// not register, unregister, or grant services behind this controller's back.
/// In particular, it must not be the shared old Linden MCP runtime.
pub struct ScopedMcpRuntime {
    scope: ConfigScope,
    runtime: Arc<McpRuntime>,
    installed: BTreeMap<String, ServiceReference>,
    environment: Option<BTreeMap<String, String>>,
    applied_revision: Option<u64>,
    dirty: bool,
    incomplete: bool,
}

/// Codes contain no URL, command, header, token, or environment value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReconcileError {
    Store(StoreError),
    RevisionChanged,
    /// An OAuth credential changed while connecting; the caller may reload
    /// the current grant and retry before publishing any service grant.
    CredentialChanged,
    AuthorizationRevoked,
    GrantRevocationFailed,
    RuntimeNotExclusive,
    Runtime(RuntimeError),
    Attach(AttachError),
    ServiceNotReady,
}

/// The host may grant only services reported Ready after checking this report.
/// A failed/NeedsAuth service stays ungranted. No grant is published here.
pub struct ReconcileReport {
    pub revision: u64,
    pub services: Vec<RestoredService>,
}

impl ReconcileReport {
    pub fn ready_service_ids(&self) -> Vec<&str> {
        self.services
            .iter()
            .filter_map(|service| match &service.outcome {
                Ok(AttachOutcome::Ready(_)) => Some(service.id.as_str()),
                _ => None,
            })
            .collect()
    }
}

impl ScopedMcpRuntime {
    /// Bind an empty, host-owned runtime. An existing service is a hard error;
    /// this controller cannot prove that it owns or may remove that service.
    pub async fn new(scope: ConfigScope, runtime: Arc<McpRuntime>) -> Result<Self, ReconcileError> {
        if !runtime.statuses().await.is_empty() {
            return Err(ReconcileError::RuntimeNotExclusive);
        }
        Ok(Self {
            scope,
            runtime,
            installed: BTreeMap::new(),
            environment: None,
            applied_revision: None,
            dirty: false,
            incomplete: false,
        })
    }

    /// Return a revision only after a completed reconciliation. A cancelled or
    /// failed operation leaves the controller dirty and all session grants
    /// revoked; the host must retry or discard this entire runtime.
    pub fn applied_revision(&self) -> Option<u64> {
        (!self.dirty).then_some(self.applied_revision).flatten()
    }

    pub fn needs_reconcile(&self) -> bool {
        self.dirty
    }

    /// Complete OAuth only for a service still owned by this scoped runtime.
    /// The caller retains control of browser handoff and credentials; this
    /// method checks the committed identity on both sides of the async attach.
    /// Capture the OAuth write ID before constructing the authorization object.
    /// A failed or stale result is never a grant to publish.
    pub async fn attach_authorized(
        &mut self,
        store: &McpConfigStore,
        service_id: &str,
        binding: (&ServiceReference, &str),
        platform: Platform,
        authorize: impl Fn(&ConfigScope) -> bool,
        authorization: Arc<AuthorizedMcpOAuth>,
    ) -> Result<AttachOutcome, ReconcileError> {
        let (reference, expected_oauth_write_id) = binding;
        if self.dirty {
            return Err(ReconcileError::RevisionChanged);
        }
        let expected_revision = self
            .applied_revision
            .ok_or(ReconcileError::RevisionChanged)?;
        let environment = self
            .environment
            .as_ref()
            .ok_or(ReconcileError::RevisionChanged)?;
        let config_ref = reference.config_ref.as_str();
        let authorization_id = reference.authorization_id.as_str();
        let snapshot = store
            .runtime_snapshot(&self.scope, &authorize)
            .map_err(map_store_error)?;
        if snapshot.revision != expected_revision {
            return Err(ReconcileError::RevisionChanged);
        }
        let Some((server, reference)) = snapshot.services.get(service_id) else {
            return Err(ReconcileError::ServiceNotReady);
        };
        if !server.enabled
            || reference.config_ref != config_ref
            || reference.authorization_id != authorization_id
            || self.installed.get(service_id).is_none_or(|installed| {
                installed.config_ref != config_ref || installed.authorization_id != authorization_id
            })
        {
            return Err(ReconcileError::ServiceNotReady);
        }
        match self.runtime.status(service_id).await {
            Ok(status) if status.state == ConnectionState::AuthorizationRequired => {}
            Err(RuntimeError::NotFound) => {}
            _ => return Err(ReconcileError::ServiceNotReady),
        }
        let action = PlannedAction {
            name: service_id.to_owned(),
            decision: DecisionKind::Create,
            server: Some(server.clone()),
        };
        let oauth_write_id = store
            .oauth_approval_write_id(&self.scope, service_id, authorization_id, &authorize)
            .map_err(map_store_error)?;
        if oauth_write_id.as_deref() != Some(expected_oauth_write_id) {
            // The caller's authorization object may have loaded an older
            // credential. It must reload the current SQLite grant before
            // any persistent approval identity can be assigned.
            return Err(ReconcileError::CredentialChanged);
        }
        let outcome = match attach_authorized_action_persisted(
            &self.runtime,
            &action,
            environment,
            platform,
            authorization,
            (&self.scope, reference, expected_oauth_write_id),
        )
        .await
        {
            Ok(outcome) => outcome,
            Err(error) => {
                self.detach(service_id).await?;
                return Err(ReconcileError::Attach(error));
            }
        };
        if !matches!(outcome, AttachOutcome::Ready(_)) {
            self.detach(service_id).await?;
            return Ok(outcome);
        }
        let latest = match store.runtime_snapshot(&self.scope, &authorize) {
            Ok(latest) => latest,
            Err(error) => {
                self.dirty = true;
                self.detach(service_id).await?;
                return Err(map_store_error(error));
            }
        };
        let current = latest
            .services
            .get(service_id)
            .map(|(_, reference)| reference);
        let current_oauth_write_id = match store.oauth_approval_write_id(
            &self.scope,
            service_id,
            authorization_id,
            &authorize,
        ) {
            Ok(value) => value,
            Err(error) => {
                self.dirty = true;
                self.detach(service_id).await?;
                return Err(map_store_error(error));
            }
        };
        if latest.revision != expected_revision
            || current.is_none_or(|reference| {
                reference.config_ref != config_ref || reference.authorization_id != authorization_id
            })
        {
            self.dirty = true;
            self.detach(service_id).await?;
            return Err(ReconcileError::RevisionChanged);
        }
        if current_oauth_write_id.as_deref() != Some(expected_oauth_write_id) {
            // A token refresh may have saved a new write while connect was in
            // flight. Remove the ungranted slot. A trusted host can now reload
            // the current credential and attach it with the new identity.
            if let Err(error) = self.detach(service_id).await {
                self.dirty = true;
                return Err(error);
            }
            return Err(ReconcileError::CredentialChanged);
        }
        Ok(outcome)
    }

    /// Call synchronously *before* commit/set_enabled/remove for a live scope.
    /// `revoke` must update the actual, already-cloned session allowlist used by
    /// pending approvals and return false if that cannot be guaranteed. It must
    /// not await. The old runtime may remain connected, but no model step or
    /// parked approval may use it after this call succeeds. Do not restore old
    /// grants if a later config commit or reconciliation fails.
    pub fn revoke_before_commit(
        &mut self,
        mut revoke: impl FnMut(&ConfigScope, &str) -> bool,
    ) -> Result<(), ReconcileError> {
        self.dirty = true;
        let mut all_revoked = true;
        for id in self.installed.keys() {
            all_revoked &= revoke(&self.scope, id);
        }
        if all_revoked {
            Ok(())
        } else {
            Err(ReconcileError::GrantRevocationFailed)
        }
    }

    /// Reconcile one committed revision. The host supplies a fresh exact scope
    /// authorization check, the complete environment snapshot, and synchronous
    /// grant revocation. Every managed and incoming service is revoked before
    /// the first await. The host must serialize its own config writes with this
    /// call, and must use `revoke_before_commit` before every live write; a
    /// different process committing just after the final revision check cannot
    /// be detected here. External direct runtime mutation is forbidden.
    ///
    /// Cancellation never regrants a service. The controller remains dirty;
    /// retry with the latest revision to disable and remove any partial slot.
    /// OAuth grants are never loaded or silently converted to plain HTTP:
    /// replaced or environment-changed services report NeedsAuth, while an
    /// unchanged authorized slot retains its transport and can be re-enabled.
    pub async fn reconcile(
        &mut self,
        store: &McpConfigStore,
        expected_revision: u64,
        environment: &BTreeMap<String, String>,
        platform: Platform,
        authorize: impl Fn(&ConfigScope) -> bool,
        mut revoke: impl FnMut(&ConfigScope, &str) -> bool,
    ) -> Result<ReconcileReport, ReconcileError> {
        let must_discard_partial = self.incomplete;
        self.revoke_before_commit(&mut revoke)?;
        let snapshot = store
            .runtime_snapshot(&self.scope, &authorize)
            .map_err(map_store_error)?;
        if snapshot.revision != expected_revision {
            return Err(ReconcileError::RevisionChanged);
        }
        let mut all_revoked = true;
        for id in snapshot.services.keys() {
            all_revoked &= revoke(&self.scope, id);
        }
        if !all_revoked {
            return Err(ReconcileError::GrantRevocationFailed);
        }
        self.incomplete = true;
        let current = self.runtime.statuses().await;
        if current
            .iter()
            .any(|status| !self.installed.contains_key(&status.id))
        {
            return Err(ReconcileError::RuntimeNotExclusive);
        }
        if must_discard_partial {
            self.remove_all().await?;
        }
        let environment_changed = self
            .environment
            .as_ref()
            .is_some_and(|previous| previous != environment);
        self.remove_obsolete(&snapshot, environment_changed).await?;
        let mut services = Vec::with_capacity(snapshot.services.len());
        for (id, (server, reference)) in snapshot.services {
            if !authorize(&self.scope) {
                self.remove_all().await?;
                return Err(ReconcileError::AuthorizationRevoked);
            }
            let outcome = if let Some(previous) = self.installed.get(&id) {
                if previous.config_ref != reference.config_ref
                    || previous.authorization_id != reference.authorization_id
                {
                    // `remove_obsolete` should already have detached this ID.
                    return Err(ReconcileError::RuntimeNotExclusive);
                }
                let result = self
                    .update_existing(&id, &server, &reference, environment, platform)
                    .await;
                self.installed.insert(id.clone(), reference);
                result
            } else {
                // Record ownership *before* the async attach: a cancelled
                // connect may have registered a partial slot.
                self.installed.insert(id.clone(), reference.clone());
                let action = PlannedAction {
                    name: id.clone(),
                    decision: DecisionKind::Create,
                    server: Some(server),
                };
                attach_action_persisted(
                    &self.runtime,
                    &action,
                    environment,
                    platform,
                    &self.scope,
                    &reference,
                )
                .await
            };
            services.push(RestoredService { id, outcome });
        }
        let current = self.runtime.statuses().await;
        if current
            .iter()
            .any(|status| !self.installed.contains_key(&status.id))
        {
            return Err(ReconcileError::RuntimeNotExclusive);
        }
        // Make the authorized SQLite revision check the final operation that
        // can observe outside state. Do not await again before reporting Ready.
        let latest = match store.runtime_snapshot(&self.scope, &authorize) {
            Ok(latest) => latest,
            Err(error) => {
                self.remove_all().await?;
                return Err(map_store_error(error));
            }
        };
        if latest.revision != expected_revision {
            self.remove_all().await?;
            return Err(ReconcileError::RevisionChanged);
        }
        self.environment = Some(environment.clone());
        self.applied_revision = Some(expected_revision);
        self.dirty = false;
        self.incomplete = false;
        Ok(ReconcileReport {
            revision: expected_revision,
            services,
        })
    }

    async fn remove_obsolete(
        &mut self,
        snapshot: &RuntimeSnapshot,
        environment_changed: bool,
    ) -> Result<(), ReconcileError> {
        let obsolete = self
            .installed
            .iter()
            .filter_map(|(id, previous)| {
                let changed = snapshot.services.get(id).is_none_or(|(_, current)| {
                    current.config_ref != previous.config_ref
                        || current.authorization_id != previous.authorization_id
                        || environment_changed
                });
                changed.then_some(id.clone())
            })
            .collect::<Vec<_>>();
        for id in obsolete {
            self.detach(&id).await?;
            self.installed.remove(&id);
        }
        Ok(())
    }

    async fn update_existing(
        &self,
        id: &str,
        server: &ParsedServer,
        reference: &ServiceReference,
        environment: &BTreeMap<String, String>,
        platform: Platform,
    ) -> Result<AttachOutcome, AttachError> {
        let status = match self.runtime.status(id).await {
            Ok(status) => status,
            Err(RuntimeError::NotFound) => {
                let action = PlannedAction {
                    name: id.to_owned(),
                    decision: DecisionKind::Create,
                    server: Some(server.clone()),
                };
                return attach_action_persisted(
                    &self.runtime,
                    &action,
                    environment,
                    platform,
                    &self.scope,
                    reference,
                )
                .await;
            }
            Err(error) => return Err(AttachError::Runtime(error)),
        };
        if (status.state == ConnectionState::Disabled) != !server.enabled {
            match self.runtime.set_enabled(id, server.enabled).await {
                Ok(()) => {}
                Err(RuntimeError::AuthorizationRequired) => {
                    return authorization_outcome(&self.runtime, server, environment, platform)
                        .await;
                }
                Err(error) => {
                    return Ok(AttachOutcome::Failed {
                        status: self.runtime.status(id).await?,
                        error,
                    });
                }
            }
        }
        let status = self.runtime.status(id).await?;
        match status.state {
            ConnectionState::Ready => Ok(AttachOutcome::Ready(status)),
            ConnectionState::Disabled => Ok(AttachOutcome::Disabled(status)),
            ConnectionState::AuthorizationRequired => {
                authorization_outcome(&self.runtime, server, environment, platform).await
            }
            ConnectionState::DiscoveryFailed => Ok(AttachOutcome::Failed {
                status,
                error: RuntimeError::DiscoveryFailed,
            }),
            ConnectionState::Failed => Ok(AttachOutcome::Failed {
                status,
                error: RuntimeError::ConnectionFailed,
            }),
            ConnectionState::Disconnected | ConnectionState::Connecting => {
                Ok(AttachOutcome::Failed {
                    status,
                    error: RuntimeError::NotReady,
                })
            }
        }
    }

    async fn detach(&self, id: &str) -> Result<(), ReconcileError> {
        match self.runtime.status(id).await {
            Ok(_) => {}
            Err(RuntimeError::NotFound) => return Ok(()),
            Err(error) => return Err(ReconcileError::Runtime(error)),
        }
        // Disabling first clears tools and cancels parked calls *before*
        // unregister removes the slot. If the future is cancelled during
        // connection close, the slot stays disabled and grants stay revoked.
        match self.runtime.set_enabled(id, false).await {
            Ok(()) | Err(RuntimeError::NotFound) => {}
            Err(error) => return Err(ReconcileError::Runtime(error)),
        }
        match self.runtime.unregister(id).await {
            Ok(()) | Err(RuntimeError::NotFound) => Ok(()),
            Err(error) => Err(ReconcileError::Runtime(error)),
        }
    }

    async fn remove_all(&mut self) -> Result<(), ReconcileError> {
        let ids = self.installed.keys().cloned().collect::<Vec<_>>();
        for id in ids {
            self.detach(&id).await?;
            self.installed.remove(&id);
        }
        Ok(())
    }
}

fn map_store_error(error: StoreError) -> ReconcileError {
    if error == StoreError::Unauthorized {
        ReconcileError::AuthorizationRevoked
    } else if error == StoreError::Plan(PlanError::RevisionChanged) {
        ReconcileError::RevisionChanged
    } else {
        ReconcileError::Store(error)
    }
}

async fn authorization_outcome(
    runtime: &McpRuntime,
    server: &ParsedServer,
    environment: &BTreeMap<String, String>,
    platform: Platform,
) -> Result<AttachOutcome, AttachError> {
    let resolved = resolve_server(server, environment, platform)?;
    if let Some(options) = resolved.oauth_request()? {
        return Ok(AttachOutcome::NeedsAuth(AuthorizationRequest {
            service_id: server.id.clone(),
            enabled: server.enabled,
            options,
        }));
    }
    let TransportSpec::StreamableHttp { url, headers } = resolved.runtime.transport else {
        return Err(AttachError::UnsupportedOAuthTransport);
    };
    if resolved.oauth_disabled
        || headers
            .keys()
            .any(|name| name.eq_ignore_ascii_case("authorization"))
    {
        return Err(AttachError::OAuthDisabled);
    }
    let mut options = OAuthOptions::new(url);
    options.challenge = runtime.authorization_challenge(&server.id).await?;
    Ok(AttachOutcome::NeedsAuth(AuthorizationRequest {
        service_id: server.id.clone(),
        enabled: server.enabled,
        options,
    }))
}
