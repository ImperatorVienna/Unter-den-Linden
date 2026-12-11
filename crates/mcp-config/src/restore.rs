//! Host-triggered restoration of a committed MCP scope into a fresh runtime.
//!
//! Only a trusted caller supplies the scope, live authorization check, explicit
//! environment snapshot and empty runtime. This module does not discover paths,
//! inspect process environment, open a browser or load OAuth credentials.

use crate::{
    activate::attach_action_tracked, store::ConfigScope, store::McpConfigStore, store::StoreError,
    AttachError, AttachOutcome,
};
use linden_mcp_import::{DecisionKind, PlannedAction, Platform};
use linden_mcp_runtime::{McpRuntime, RegistrationHandle, RuntimeError};
use std::{collections::BTreeMap, sync::Arc};

/// Bounded error categories; no stored declaration or environment value is
/// included. A revocation during restoration removes this call's registrations.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RestoreError {
    Store(StoreError),
    RuntimeNotEmpty,
    AuthorizationRevoked,
    RevisionChanged,
}

/// Sensitive OAuth options are carried inside `AttachOutcome::NeedsAuth` for the
/// trusted host only. This report intentionally has no Debug/Serialize support.
pub struct RestoreReport {
    pub revision: u64,
    pub services: Vec<RestoredService>,
}

pub struct RestoredService {
    pub id: String,
    pub outcome: Result<AttachOutcome, AttachError>,
}

/// The listing callback receives only selected service IDs. The per-service
/// callback receives the sensitive outcome and must never serialize it.
pub struct RestoreCallbacks<L, R, S> {
    pub on_listing: L,
    pub on_ready: R,
    pub on_service: S,
}

/// Retains ownership of every slot before the first await after registration.
/// Dropping an in-flight restore schedules cleanup without touching any later
/// registration that happens to reuse the same service ID.
struct RestoreCleanup {
    runtime: Arc<McpRuntime>,
    registrations: Vec<RegistrationHandle>,
    armed: bool,
}

impl RestoreCleanup {
    fn new(runtime: Arc<McpRuntime>) -> Self {
        Self {
            runtime,
            registrations: Vec::new(),
            armed: true,
        }
    }

    async fn remove_all(&mut self) {
        for registration in &self.registrations {
            // Keep the original handle until this await completes. If this
            // cleanup is cancelled, Drop retries with the same slot identity.
            self.runtime
                .unregister_if_current(registration.clone())
                .await;
        }
        self.armed = false;
    }
}

impl Drop for RestoreCleanup {
    fn drop(&mut self) {
        if !self.armed || self.registrations.is_empty() {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            // There is no executor left to run a cleanup task. The host must
            // discard the runtime along with its stopped executor.
            return;
        };
        let runtime = Arc::clone(&self.runtime);
        let registrations = std::mem::take(&mut self.registrations);
        handle.spawn(async move {
            for registration in registrations {
                runtime.unregister_if_current(registration).await;
            }
        });
    }
}

impl McpConfigStore {
    /// Restore a committed scope without publishing per-service readiness.
    pub async fn restore_into_empty_runtime(
        &self,
        scope: &ConfigScope,
        runtime: &Arc<McpRuntime>,
        environment: &BTreeMap<String, String>,
        platform: Platform,
        authorize: impl Fn(&ConfigScope) -> bool,
    ) -> Result<RestoreReport, RestoreError> {
        self.restore_into_empty_runtime_with_progress(
            scope,
            runtime,
            environment,
            platform,
            authorize,
            |_| {},
        )
        .await
    }

    /// Load one committed scope and attach each declaration to a fresh runtime.
    /// The host must have exclusive ownership of `runtime` for the duration of
    /// this call. Authorization is checked at snapshot read, before each
    /// service, after every asynchronous attachment, and at completion. The
    /// final snapshot must retain the same revision; otherwise all attachments
    /// from this call are removed and the caller should retry. The host must
    /// still serialize its own config writes with restoration because a commit
    /// after the final check cannot be detected here. Dropping this future
    /// schedules identity-bound cleanup of partial registrations; a host that
    /// wants to retry on the same runtime must wait until it is empty. A failed service is
    /// reported independently and does not block other services. Disabled
    /// declarations register as Disabled without connecting. Unauthenticated
    /// OAuth reports NeedsAuth; the host must run authorization separately.
    /// `on_ready` runs only after a ready service passes a fresh scope and
    /// revision check. A caller that grants tools from this callback must revoke
    /// those grants on any error or cancellation, and revoke them before any
    /// concurrent host config commit. The host still owns per-session policy.
    ///
    /// The environment is an explicit snapshot. No process environment or
    /// external configuration directory is read here. This does not persist
    /// OAuth access or refresh tokens and never opens a browser.
    pub async fn restore_into_empty_runtime_with_progress(
        &self,
        scope: &ConfigScope,
        runtime: &Arc<McpRuntime>,
        environment: &BTreeMap<String, String>,
        platform: Platform,
        authorize: impl Fn(&ConfigScope) -> bool,
        on_ready: impl FnMut(&str),
    ) -> Result<RestoreReport, RestoreError> {
        self.restore_into_empty_runtime_with_listing(
            scope,
            runtime,
            environment,
            platform,
            authorize,
            RestoreCallbacks {
                on_listing: |_| {},
                on_ready,
                on_service: |_: &RestoredService| {},
            },
        )
        .await
    }

    /// Publish only the selected snapshot's service IDs before any connection
    /// attempt. The callback receives no declaration, credential, or OAuth
    /// settings. It runs after the empty-runtime check and before the first
    /// await that may connect a service.
    pub async fn restore_into_empty_runtime_with_listing<L, R, S>(
        &self,
        scope: &ConfigScope,
        runtime: &Arc<McpRuntime>,
        environment: &BTreeMap<String, String>,
        platform: Platform,
        authorize: impl Fn(&ConfigScope) -> bool,
        mut callbacks: RestoreCallbacks<L, R, S>,
    ) -> Result<RestoreReport, RestoreError>
    where
        L: FnOnce(Vec<String>),
        R: FnMut(&str),
        S: FnMut(&RestoredService),
    {
        let snapshot = self
            .runtime_snapshot(scope, &authorize)
            .map_err(RestoreError::Store)?;
        if !runtime.statuses().await.is_empty() {
            return Err(RestoreError::RuntimeNotEmpty);
        }
        (callbacks.on_listing)(snapshot.services.keys().cloned().collect());
        let mut cleanup = RestoreCleanup::new(Arc::clone(runtime));
        let mut services = Vec::with_capacity(snapshot.services.len());
        for (id, (server, reference)) in snapshot.services {
            if !authorize(scope) {
                cleanup.remove_all().await;
                return Err(RestoreError::AuthorizationRevoked);
            }
            let outcome = match runtime.status(&id).await {
                Ok(_) => Err(AttachError::Runtime(RuntimeError::AlreadyExists)),
                Err(RuntimeError::NotFound) => {
                    let action = PlannedAction {
                        name: id.clone(),
                        decision: DecisionKind::Create,
                        server: Some(server),
                    };
                    attach_action_tracked(
                        runtime,
                        &action,
                        environment,
                        platform,
                        Some((scope, &reference)),
                        |registration| cleanup.registrations.push(registration),
                    )
                    .await
                }
                Err(error) => Err(AttachError::Runtime(error)),
            };
            if !authorize(scope) {
                cleanup.remove_all().await;
                return Err(RestoreError::AuthorizationRevoked);
            }
            if matches!(outcome, Ok(AttachOutcome::Ready(_))) {
                self.verify_restore_snapshot(scope, &authorize, snapshot.revision, &mut cleanup)
                    .await?;
                (callbacks.on_ready)(&id);
            }
            let service = RestoredService { id, outcome };
            (callbacks.on_service)(&service);
            services.push(service);
        }
        // A different connection can commit while a slow MCP connection is
        // awaiting startup. Never return an old declaration as successfully
        // restored against a newer committed revision. This also rechecks
        // authorization for an empty scope.
        self.verify_restore_snapshot(scope, &authorize, snapshot.revision, &mut cleanup)
            .await?;
        cleanup.armed = false;
        Ok(RestoreReport {
            revision: snapshot.revision,
            services,
        })
    }

    async fn verify_restore_snapshot(
        &self,
        scope: &ConfigScope,
        authorize: &impl Fn(&ConfigScope) -> bool,
        expected_revision: u64,
        cleanup: &mut RestoreCleanup,
    ) -> Result<(), RestoreError> {
        let latest = match self.snapshot(scope, authorize) {
            Ok(latest) => latest,
            Err(error) => {
                cleanup.remove_all().await;
                return Err(if error == StoreError::Unauthorized {
                    RestoreError::AuthorizationRevoked
                } else {
                    RestoreError::Store(error)
                });
            }
        };
        if latest.revision != expected_revision {
            cleanup.remove_all().await;
            return Err(RestoreError::RevisionChanged);
        }
        Ok(())
    }
}
