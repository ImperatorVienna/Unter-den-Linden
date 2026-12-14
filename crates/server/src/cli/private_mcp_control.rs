//! Profile-bound private MCP import on the inherited host-control channel.
//! Source bytes and declarations never cross HTTP or appear in status/logs.

use super::McpPrivateOptions;
use linden_mcp_config::{
    store::{ConfigDestination, ConfigScope, McpConfigStore, ServiceReference},
    AttachOutcome, PersistedOAuthCredentials, ReconcileError, ScopedMcpRuntime,
};
use linden_mcp_import::{
    parse_import, plan_import, preview_import, DecisionKind, Destination, ImportDecision,
    ImportFormat, ImportOrigin, ParsedImport, Platform,
};
use linden_mcp_runtime::oauth::{
    authorize_with_browser_cancellable, restore_authorization, BrowserFuture, BrowserLauncher,
    OAuthError, OAuthOptions, SharedOAuthCredentials,
};
use linden_mcp_tool_bridge::{McpToolBridge, ServiceAllowlist};
use linden_server::{PrivateMcpList, PrivateMcpRevisionGuard};
use rmcp::transport::auth::{CredentialStore, StoredCredentials};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::env;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, RwLock,
};
use std::time::{Duration, Instant};
use tokio::{runtime::Handle, sync::oneshot, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const MAX_IMPORT_BYTES: usize = 1_048_576;
const DRAFT_LIFETIME: Duration = Duration::from_secs(300);
const OAUTH_LIFETIME: Duration = Duration::from_secs(300);
const OAUTH_HANDOFF_WAIT: Duration = Duration::from_secs(15);
const MCP_CALL_DRAIN_WAIT: Duration = Duration::from_secs(5);
const MAX_AUTH_URL: usize = 16 * 1024;

struct UrlHandoff(Mutex<Option<oneshot::Sender<String>>>);

impl BrowserLauncher for UrlHandoff {
    fn open<'a>(&'a self, authorization_url: &'a str) -> BrowserFuture<'a> {
        Box::pin(async move {
            let sender = self
                .0
                .lock()
                .map_err(|_| OAuthError::BrowserOpenFailed)?
                .take();
            sender
                .ok_or(OAuthError::BrowserOpenFailed)?
                .send(authorization_url.to_owned())
                .map_err(|_| OAuthError::BrowserOpenFailed)
        })
    }
}

struct OAuthRequest {
    options: OAuthOptions,
    config_ref: String,
    authorization_id: String,
}

struct OAuthAttempt {
    id: Uuid,
    service_id: String,
    expected_revision: u64,
    config_ref: String,
    authorization_id: String,
    created: Instant,
    cancel: CancellationToken,
    task: Option<JoinHandle<Result<StoredCredentials, OAuthError>>>,
    terminal: Option<(&'static str, Option<&'static str>)>,
}

pub(super) struct Init {
    pub options: McpPrivateOptions,
    pub bridge: McpToolBridge,
    pub grants: Arc<RwLock<ServiceAllowlist>>,
    pub mutation_barrier: Arc<RwLock<()>>,
    pub listing: PrivateMcpList,
    pub guard: Arc<PrivateMcpRevisionGuard>,
    pub handle: Handle,
}

struct Draft {
    id: Uuid,
    created: Instant,
    expected_revision: u64,
    parsed: ParsedImport,
}

pub(super) struct PrivateMcpControl {
    store: McpConfigStore,
    scope: ConfigScope,
    path: std::path::PathBuf,
    environment: BTreeMap<String, String>,
    runtime: ScopedMcpRuntime,
    grants: Arc<RwLock<ServiceAllowlist>>,
    mutation_barrier: Arc<RwLock<()>>,
    listing: PrivateMcpList,
    guard: Arc<PrivateMcpRevisionGuard>,
    handle: Handle,
    draft: Option<Draft>,
    oauth_requests: BTreeMap<String, OAuthRequest>,
    oauth_attempt: Option<OAuthAttempt>,
    oauth_guard: Arc<RwLock<Arc<PrivateMcpRevisionGuard>>>,
    alive: Arc<AtomicBool>,
}

impl PrivateMcpControl {
    pub fn initialize(init: Init) -> Result<Self, &'static str> {
        if !init.options.path.is_file() {
            return Err("private_mcp_unavailable");
        }
        let store =
            McpConfigStore::open(&init.options.path).map_err(|_| "private_mcp_unavailable")?;
        let scope = ConfigScope {
            profile_id: init.options.profile_id.clone(),
            destination: ConfigDestination::Account,
        };
        let mut environment = BTreeMap::new();
        for name in init.options.environment_names {
            let value = env::var(&name).map_err(|_| "private_mcp_unavailable")?;
            environment.insert(name, value);
        }
        let runtime = init
            .handle
            .block_on(ScopedMcpRuntime::new(scope.clone(), init.bridge.runtime()))
            .map_err(|_| "private_mcp_unavailable")?;
        let oauth_guard = Arc::new(RwLock::new(init.guard.clone()));
        let mut control = Self {
            store,
            scope,
            path: init.options.path,
            environment,
            runtime,
            grants: init.grants,
            mutation_barrier: init.mutation_barrier,
            listing: init.listing,
            guard: init.guard,
            handle: init.handle,
            draft: None,
            oauth_requests: BTreeMap::new(),
            oauth_attempt: None,
            oauth_guard,
            alive: Arc::new(AtomicBool::new(true)),
        };
        // The worker starts after the HTTP listener is bound and the readiness
        // line is written, but its first reconcile may overlap the first HTTP
        // accept. It runs off the Tokio worker pool so a slow MCP connection
        // cannot block `/api/linden/info`; failed services do not block the channel.
        if control.guard.arm().is_err() || control.reconcile_current().is_err() {
            control.revoke_all();
        }
        Ok(control)
    }

    fn current_grants(&self) -> ServiceAllowlist {
        self.grants
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn revoke_all(&self) {
        self.current_grants().replace([]);
        self.listing.fail();
    }

    fn reconcile_current(&mut self) -> Result<u64, &'static str> {
        let snapshot = self
            .store
            .snapshot(&self.scope, |scope| scope == &self.scope)
            .map_err(|_| "private_mcp_unavailable")?;
        let revision = snapshot.revision;
        self.listing
            .stage(snapshot.services.keys().cloned().collect());
        let old_grants = self.current_grants();
        old_grants.replace([]);
        let old_for_reconcile = old_grants.clone();
        self.oauth_requests.clear();
        let authorized_scope = self.scope.clone();
        let report = self.handle.block_on(self.runtime.reconcile(
            &self.store,
            revision,
            &self.environment,
            Platform::Desktop,
            move |candidate| candidate == &authorized_scope,
            move |_, _| {
                old_for_reconcile.replace([]);
                true
            },
        ));
        let report = match report {
            Ok(report) => report,
            Err(_) => {
                self.revoke_all();
                return Err("reconcile_failed");
            }
        };
        if !self.guard.is_current() {
            self.revoke_all();
            return Err("revision_changed");
        }
        let mut ready_ids = report
            .ready_service_ids()
            .into_iter()
            .map(str::to_owned)
            .collect::<Vec<_>>();
        for service in &report.services {
            self.listing.record(service);
            if let Ok(AttachOutcome::NeedsAuth(request)) = &service.outcome {
                if let Ok(Some(reference)) =
                    self.store
                        .service_reference(&self.scope, &service.id, |candidate| {
                            candidate == &self.scope
                        })
                {
                    self.oauth_requests.insert(
                        service.id.clone(),
                        OAuthRequest {
                            options: request.options.clone(),
                            config_ref: reference.config_ref,
                            authorization_id: reference.authorization_id,
                        },
                    );
                }
            }
        }
        let recover = self.oauth_requests.keys().cloned().collect::<Vec<_>>();
        for service_id in recover {
            if self.restore_saved(&service_id) {
                ready_ids.push(service_id);
            }
        }
        if !self.guard.is_current() {
            self.revoke_all();
            return Err("revision_changed");
        }
        let guard = self.guard.clone();
        let Some(next) = old_grants.successor(ready_ids) else {
            self.revoke_all();
            return Err("reconcile_failed");
        };
        let next = next.with_live_gate(move || guard.is_current());
        *self
            .grants
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = next;
        self.listing.set_revision_guard(self.guard.clone());
        Ok(revision)
    }

    fn credential_store(
        &self,
        service_id: &str,
    ) -> Result<PersistedOAuthCredentials, &'static str> {
        let store = Arc::new(Mutex::new(
            McpConfigStore::open(&self.path).map_err(|_| "private_mcp_unavailable")?,
        ));
        let scope = self.scope.clone();
        let guard_slot = self.oauth_guard.clone();
        let alive = self.alive.clone();
        PersistedOAuthCredentials::bind(store, self.scope.clone(), service_id, move |candidate| {
            candidate == &scope
                && alive.load(Ordering::Acquire)
                && guard_slot
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .is_current()
        })
        .map_err(|_| "authorization_changed")
    }

    fn restore_saved(&mut self, service_id: &str) -> bool {
        let Some(request) = self.oauth_requests.get(service_id) else {
            return false;
        };
        let resource = request.options.resource_url.clone();
        let config_ref = request.config_ref.clone();
        let authorization_id = request.authorization_id.clone();
        for _ in 0..2 {
            let Ok(Some(expected_write_id)) = self.store.oauth_approval_write_id(
                &self.scope,
                service_id,
                &authorization_id,
                &|candidate| candidate == &self.scope,
            ) else {
                return false;
            };
            let Ok(credentials) = self.credential_store(service_id) else {
                return false;
            };
            let Ok(authorization) = self
                .handle
                .block_on(restore_authorization(&resource, credentials))
            else {
                return false;
            };
            if !self.guard.is_current() {
                return false;
            }
            let scope = self.scope.clone();
            let result = self.handle.block_on(self.runtime.attach_authorized(
                &self.store,
                service_id,
                (
                    &ServiceReference {
                        config_ref: config_ref.clone(),
                        authorization_id: authorization_id.clone(),
                    },
                    &expected_write_id,
                ),
                Platform::Desktop,
                move |candidate| candidate == &scope,
                Arc::new(authorization),
            ));
            match result {
                Ok(AttachOutcome::Ready(_)) if self.guard.is_current() => {
                    self.listing.ready(service_id);
                    self.oauth_requests.remove(service_id);
                    return true;
                }
                Err(ReconcileError::CredentialChanged) if self.guard.is_current() => {
                    // Re-read the current SQLite grant after an in-connect
                    // refresh. Never label the old connection with a new grant.
                }
                _ => return false,
            }
        }
        false
    }

    fn current_oauth_identity(
        &self,
        service_id: &str,
        expected_revision: u64,
        config_ref: &str,
        authorization_id: &str,
    ) -> bool {
        if !self.alive.load(Ordering::Acquire)
            || !self.guard.is_current()
            || self.runtime.applied_revision() != Some(expected_revision)
        {
            return false;
        }
        let Ok(snapshot) = self
            .store
            .snapshot(&self.scope, |candidate| candidate == &self.scope)
        else {
            return false;
        };
        if snapshot.revision != expected_revision
            || !snapshot
                .services
                .get(service_id)
                .is_some_and(|service| service.enabled)
        {
            return false;
        }
        self.store
            .service_reference(&self.scope, service_id, |candidate| {
                candidate == &self.scope
            })
            .is_ok_and(|reference| {
                reference.is_some_and(|reference| {
                    reference.config_ref == config_ref
                        && reference.authorization_id == authorization_id
                })
            })
    }

    /// Start one channel-owned browser handoff. The browser/callback flow continues
    /// in the background; only the URL handoff has a short bounded wait.
    pub fn begin_oauth(
        &mut self,
        service_id: &str,
        expected_revision: u64,
        fd_live: impl Fn() -> bool,
    ) -> Result<Value, &'static str> {
        if self
            .oauth_attempt
            .as_ref()
            .is_some_and(|attempt| attempt.terminal.is_none())
        {
            return Err("oauth_attempt_conflict");
        }
        self.oauth_attempt = None;
        let request = self
            .oauth_requests
            .get(service_id)
            .ok_or("authorization_not_required")?;
        if !fd_live()
            || !self.current_oauth_identity(
                service_id,
                expected_revision,
                &request.config_ref,
                &request.authorization_id,
            )
        {
            return Err("revision_changed");
        }
        let options = request.options.clone();
        let config_ref = request.config_ref.clone();
        let authorization_id = request.authorization_id.clone();
        let (sender, receiver) = oneshot::channel();
        let browser = UrlHandoff(Mutex::new(Some(sender)));
        let temporary = SharedOAuthCredentials::new();
        let cancel = CancellationToken::new();
        let task_cancel = cancel.clone();
        let task = self.handle.spawn(async move {
            let _authorization = authorize_with_browser_cancellable(
                options,
                temporary.clone(),
                &browser,
                task_cancel,
            )
            .await?;
            temporary
                .load()
                .await
                .map_err(|_| OAuthError::CredentialStoreFailed)?
                .ok_or(OAuthError::CredentialStoreFailed)
        });
        let handoff = self
            .handle
            .block_on(tokio::time::timeout(OAUTH_HANDOFF_WAIT, receiver));
        let Ok(Ok(url)) = handoff else {
            cancel.cancel();
            return Err("oauth_start_failed");
        };
        if url.len() > MAX_AUTH_URL
            || !fd_live()
            || !self.current_oauth_identity(
                service_id,
                expected_revision,
                &config_ref,
                &authorization_id,
            )
        {
            cancel.cancel();
            return Err("revision_changed");
        }
        let id = Uuid::new_v4();
        self.oauth_attempt = Some(OAuthAttempt {
            id,
            service_id: service_id.to_owned(),
            expected_revision,
            config_ref,
            authorization_id,
            created: Instant::now(),
            cancel,
            task: Some(task),
            terminal: None,
        });
        Ok(json!({
            "attempt_id": id.to_string(),
            "authorization_url": url,
            "expires_in_seconds": OAUTH_LIFETIME.as_secs(),
        }))
    }

    pub fn oauth_status(
        &mut self,
        attempt_id: &str,
        fd_live: impl Fn() -> bool,
    ) -> Result<Value, &'static str> {
        let id = Uuid::parse_str(attempt_id).map_err(|_| "invalid_attempt")?;
        let mut attempt = self.oauth_attempt.take().ok_or("unknown_attempt")?;
        if attempt.id != id {
            self.oauth_attempt = Some(attempt);
            return Err("unknown_attempt");
        }
        if let Some((state, code)) = attempt.terminal {
            self.oauth_attempt = Some(attempt);
            return Ok(json!({"state":state,"code":code}));
        }
        if attempt.created.elapsed() > OAUTH_LIFETIME {
            attempt.cancel.cancel();
            attempt.task.take();
            attempt.terminal = Some(("expired", None));
            self.oauth_attempt = Some(attempt);
            return Ok(json!({"state":"expired"}));
        }
        if !fd_live()
            || !self.current_oauth_identity(
                &attempt.service_id,
                attempt.expected_revision,
                &attempt.config_ref,
                &attempt.authorization_id,
            )
        {
            attempt.cancel.cancel();
            attempt.task.take();
            attempt.terminal = Some(("failed", Some("revision_changed")));
            self.oauth_attempt = Some(attempt);
            return Ok(json!({"state":"failed","code":"revision_changed"}));
        }
        let Some(task) = attempt.task.as_ref() else {
            self.oauth_attempt = Some(attempt);
            return Err("unknown_attempt");
        };
        if !task.is_finished() {
            self.oauth_attempt = Some(attempt);
            return Ok(json!({"state":"pending"}));
        }
        let task = attempt.task.take().expect("checked above");
        let credentials = self.handle.block_on(task);
        let result = match credentials {
            Ok(Ok(credentials)) => self.finish_oauth(&attempt, credentials, &fd_live),
            Ok(Err(OAuthError::TimedOut)) => Err("oauth_expired"),
            Ok(Err(OAuthError::Cancelled)) => Err("oauth_cancelled"),
            Ok(Err(_)) | Err(_) => Err("oauth_failed"),
        };
        let response = match result {
            Ok(()) => {
                attempt.terminal = Some(("complete", None));
                json!({"state":"complete"})
            }
            Err(code) => {
                attempt.terminal = Some(("failed", Some(code)));
                json!({"state":"failed","code":code})
            }
        };
        self.oauth_attempt = Some(attempt);
        Ok(response)
    }

    fn retire_oauth_attempt(
        &self,
        persisted: &PersistedOAuthCredentials,
    ) -> Result<(), &'static str> {
        persisted
            .retire_and_rollback_for_scope(&self.scope)
            .map(|_| ())
            .map_err(|_| "credential_store_failed")
    }

    fn finish_oauth(
        &mut self,
        attempt: &OAuthAttempt,
        credentials: StoredCredentials,
        fd_live: impl Fn() -> bool,
    ) -> Result<(), &'static str> {
        if !fd_live()
            || !self.current_oauth_identity(
                &attempt.service_id,
                attempt.expected_revision,
                &attempt.config_ref,
                &attempt.authorization_id,
            )
        {
            return Err("revision_changed");
        }
        let request = self
            .oauth_requests
            .get(&attempt.service_id)
            .ok_or("authorization_not_required")?;
        let resource = request.options.resource_url.clone();
        let persisted = self.credential_store(&attempt.service_id)?;
        if !fd_live() {
            return Err("control_disconnected");
        }
        self.handle
            .block_on(persisted.save(credentials))
            .map_err(|_| "credential_store_failed")?;
        let expected_write_id = self
            .store
            .oauth_approval_write_id(
                &self.scope,
                &attempt.service_id,
                &attempt.authorization_id,
                &|candidate| candidate == &self.scope,
            )
            .map_err(|_| "authorization_changed")?
            .ok_or("authorization_changed")?;
        let authorization = match self
            .handle
            .block_on(restore_authorization(&resource, persisted.clone()))
        {
            Ok(authorization) => authorization,
            Err(_) => {
                self.retire_oauth_attempt(&persisted)?;
                return Err("authorization_failed");
            }
        };
        if !fd_live()
            || !self.current_oauth_identity(
                &attempt.service_id,
                attempt.expected_revision,
                &attempt.config_ref,
                &attempt.authorization_id,
            )
        {
            self.retire_oauth_attempt(&persisted)?;
            self.revoke_all();
            return Err("revision_changed");
        }
        let scope = self.scope.clone();
        let outcome = self.handle.block_on(self.runtime.attach_authorized(
            &self.store,
            &attempt.service_id,
            (
                &ServiceReference {
                    config_ref: attempt.config_ref.clone(),
                    authorization_id: attempt.authorization_id.clone(),
                },
                &expected_write_id,
            ),
            Platform::Desktop,
            move |candidate| candidate == &scope,
            Arc::new(authorization),
        ));
        if !fd_live()
            || !self.current_oauth_identity(
                &attempt.service_id,
                attempt.expected_revision,
                &attempt.config_ref,
                &attempt.authorization_id,
            )
        {
            self.retire_oauth_attempt(&persisted)?;
            self.revoke_all();
            return Err("revision_changed");
        }
        match outcome {
            Ok(AttachOutcome::Ready(_)) => {
                let grants = self.current_grants();
                let mut ready = grants.service_ids();
                ready.insert(attempt.service_id.clone());
                grants.replace(ready);
                self.listing.ready(&attempt.service_id);
                self.oauth_requests.remove(&attempt.service_id);
                Ok(())
            }
            _ => {
                self.retire_oauth_attempt(&persisted)?;
                Err("connection_failed")
            }
        }
    }

    pub fn cancel_oauth(&mut self, attempt_id: &str) -> Result<Value, &'static str> {
        let id = Uuid::parse_str(attempt_id).map_err(|_| "invalid_attempt")?;
        let attempt = self.oauth_attempt.as_mut().ok_or("unknown_attempt")?;
        if attempt.id != id {
            return Err("unknown_attempt");
        }
        if attempt.terminal.is_none() {
            attempt.cancel.cancel();
            attempt.task.take();
            attempt.terminal = Some(("cancelled", None));
        }
        Ok(json!({"state":attempt.terminal.expect("set above").0}))
    }

    pub fn preview(&mut self, format: &str, content: &str) -> Result<Value, &'static str> {
        if content.len() > MAX_IMPORT_BYTES {
            return Err("import_too_large");
        }
        let format = match format {
            "opencode-jsonc" => ImportFormat::OpenCodeJsonc,
            "claude-json" => ImportFormat::ClaudeJson,
            "codex-toml" => ImportFormat::CodexToml,
            _ => return Err("invalid_format"),
        };
        let parsed = parse_import(format, content.as_bytes(), ImportOrigin::Pasted)
            .map_err(|_| "invalid_import")?;
        let snapshot = self
            .store
            .snapshot(&self.scope, |scope| scope == &self.scope)
            .map_err(|_| "private_mcp_unavailable")?;
        let destination = Destination::Account {
            profile_id: self.scope.profile_id.clone(),
        };
        let preview = preview_import(&parsed, &snapshot, &destination, Platform::Desktop);
        let draft_id = Uuid::new_v4();
        let entries = preview
            .entries
            .iter()
            .map(|entry| {
                json!({
                    "name":entry.name,
                    "difference":format!("{:?}",entry.difference).to_lowercase(),
                    "blocked":entry.blocked(),
                    "diagnostics":entry.diagnostics.iter().map(|diagnostic| format!("{:?}",diagnostic.code)).collect::<Vec<_>>()
                })
            })
            .collect::<Vec<_>>();
        let response = json!({
            "draft_id":draft_id.to_string(),
            "expected_revision":preview.expected_revision,
            "expires_in_seconds":DRAFT_LIFETIME.as_secs(),
            "entries":entries
        });
        // Leave room for the control envelope and never truncate a preview.
        // A large but valid import gets an explicit error, not a dropped channel.
        if serde_json::to_vec(&response)
            .map_err(|_| "preview_too_large")?
            .len()
            > 60 * 1024
        {
            return Err("preview_too_large");
        }
        self.draft = Some(Draft {
            id: draft_id,
            created: Instant::now(),
            expected_revision: preview.expected_revision,
            parsed,
        });
        Ok(response)
    }

    // Invalidate every cloned allowlist before changing persistent config.
    // A later failure must not revive a parked approval or an old tool handle.
    fn revoke_before_mutation(&mut self, changed_services: &[String]) -> Result<(), &'static str> {
        if let Some(attempt) = self.oauth_attempt.take() {
            attempt.cancel.cancel();
        }
        let old_grants = self.current_grants();
        // The old grant is sealed before waiting. The bridge registers each
        // call under that same grant, so no concurrent invocation can slip
        // between the revoke and the local completion barrier. New grants get
        // a different identity and do not prolong this wait.
        if !old_grants.revoke_all_and_drain(changed_services.iter().cloned(), MCP_CALL_DRAIN_WAIT) {
            self.revoke_all();
            return Err("reconcile_failed");
        }
        if self
            .runtime
            .revoke_before_commit(|_, _| {
                old_grants.replace([]);
                true
            })
            .is_err()
        {
            self.revoke_all();
            return Err("reconcile_failed");
        }
        Ok(())
    }

    fn reconcile_after_mutation(&mut self) -> bool {
        let new_guard = Arc::new(PrivateMcpRevisionGuard::new(
            self.path.clone(),
            self.scope.profile_id.clone(),
        ));
        if new_guard.arm().is_ok() {
            self.guard = new_guard.clone();
            *self
                .oauth_guard
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = new_guard;
            self.reconcile_current().is_ok()
        } else {
            self.revoke_all();
            false
        }
    }

    /// Change only the committed enabled flag for this controller's account.
    /// The host channel is the authority; Basic HTTP and the frame cannot choose a
    /// profile or a storage path. A stale command never revokes a healthy slot.
    pub fn set_enabled(
        &mut self,
        service_id: &str,
        enabled: bool,
        expected_revision: u64,
    ) -> Result<Value, &'static str> {
        let snapshot = self
            .store
            .snapshot(&self.scope, |candidate| candidate == &self.scope)
            .map_err(|_| "private_mcp_unavailable")?;
        if snapshot.revision != expected_revision {
            return Err("invalid_decision_or_revision");
        }
        let Some(service) = snapshot.services.get(service_id) else {
            return Err("service_not_found");
        };
        if !self.guard.is_current() {
            self.revoke_all();
            return Err("revision_changed");
        }
        // A repeated setting does not advance the store revision. Preserve
        // healthy already-cloned grants; a dirty controller needs a separate
        // reconciliation attempt, not a fake successful toggle.
        if service.enabled == enabled {
            return Ok(json!({
                "revision":snapshot.revision,
                "synchronized":!self.runtime.needs_reconcile(),
                "changed":false,
                "service_id":service_id,
                "enabled":enabled
            }));
        }
        let changed_services = if enabled {
            Vec::new()
        } else {
            vec![service_id.to_owned()]
        };
        let mutation_barrier = self.mutation_barrier.clone();
        let _exclusive = mutation_barrier
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.revoke_before_mutation(&changed_services)?;
        let revision = match self.store.set_enabled(
            &self.scope,
            service_id,
            enabled,
            expected_revision,
            |candidate| candidate == &self.scope,
        ) {
            Ok(revision) => revision,
            Err(_) => {
                self.revoke_all();
                return Err("commit_failed");
            }
        };
        let synchronized = self.reconcile_after_mutation();
        Ok(json!({
            "revision":revision,
            "synchronized":synchronized,
            "changed":true,
            "service_id":service_id,
            "enabled":enabled
        }))
    }

    /// Delete a committed service only in the fixed account scope selected at
    /// startup. Old grants are revoked before the SQLite transaction; failed
    /// reconciliation leaves them revoked rather than reviving stale handles.
    pub fn remove(
        &mut self,
        service_id: &str,
        expected_revision: u64,
    ) -> Result<Value, &'static str> {
        let snapshot = self
            .store
            .snapshot(&self.scope, |candidate| candidate == &self.scope)
            .map_err(|_| "private_mcp_unavailable")?;
        if snapshot.revision != expected_revision {
            return Err("invalid_decision_or_revision");
        }
        if !snapshot.services.contains_key(service_id) {
            return Err("service_not_found");
        }
        if !self.guard.is_current() {
            self.revoke_all();
            return Err("revision_changed");
        }
        let mutation_barrier = self.mutation_barrier.clone();
        let _exclusive = mutation_barrier
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.revoke_before_mutation(&[service_id.to_owned()])?;
        let revision =
            match self
                .store
                .remove(&self.scope, service_id, expected_revision, |candidate| {
                    candidate == &self.scope
                }) {
                Ok(revision) => revision,
                Err(_) => {
                    self.revoke_all();
                    return Err("commit_failed");
                }
            };
        let synchronized = self.reconcile_after_mutation();
        Ok(json!({
            "revision":revision,
            "synchronized":synchronized,
            "service_id":service_id
        }))
    }

    pub fn commit(
        &mut self,
        draft_id: &str,
        expected_revision: u64,
        decisions: Vec<ImportDecision>,
    ) -> Result<Value, &'static str> {
        let id = Uuid::parse_str(draft_id).map_err(|_| "invalid_draft")?;
        let draft = self.draft.take().ok_or("invalid_draft")?;
        if draft.id != id
            || draft.created.elapsed() > DRAFT_LIFETIME
            || draft.expected_revision != expected_revision
        {
            return Err("invalid_draft");
        }
        let snapshot = self
            .store
            .snapshot(&self.scope, |scope| scope == &self.scope)
            .map_err(|_| "private_mcp_unavailable")?;
        let destination = Destination::Account {
            profile_id: self.scope.profile_id.clone(),
        };
        plan_import(
            &draft.parsed,
            &decisions,
            expected_revision,
            &snapshot,
            &destination,
            Platform::Desktop,
        )
        .map_err(|_| "invalid_decision_or_revision")?;
        let replaced = decisions
            .iter()
            .filter(|decision| decision.kind == DecisionKind::Replace)
            .map(|decision| decision.name.clone())
            .collect::<Vec<_>>();
        let mutation_barrier = self.mutation_barrier.clone();
        let _exclusive = mutation_barrier
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.revoke_before_mutation(&replaced)?;
        let report = match self.store.commit(
            &self.scope,
            &draft.parsed,
            &decisions,
            expected_revision,
            Platform::Desktop,
            |candidate| candidate == &self.scope,
        ) {
            Ok(report) => report,
            Err(_) => {
                self.revoke_all();
                return Err("commit_failed");
            }
        };
        let synchronized = self.reconcile_after_mutation();
        let entries = report
            .entries
            .iter()
            .map(|entry| {
                json!({
                    "name":entry.name,
                    "disposition":format!("{:?}",entry.disposition).to_lowercase()
                })
            })
            .collect::<Vec<_>>();
        Ok(json!({
            "revision":report.revision,
            "synchronized":synchronized,
            "entries":entries
        }))
    }
}

impl Drop for PrivateMcpControl {
    fn drop(&mut self) {
        self.alive.store(false, Ordering::Release);
        if let Some(attempt) = self.oauth_attempt.take() {
            attempt.cancel.cancel();
        }
        self.revoke_all();
    }
}

pub(super) fn parse_decisions(values: &[Value]) -> Result<Vec<ImportDecision>, &'static str> {
    values
        .iter()
        .map(|value| {
            let name = value
                .get("name")
                .and_then(Value::as_str)
                .filter(|name| !name.is_empty() && name.len() <= 64)
                .ok_or("invalid_decision")?;
            let kind = match value.get("kind").and_then(Value::as_str) {
                Some("create") => DecisionKind::Create,
                Some("replace") => DecisionKind::Replace,
                Some("skip") => DecisionKind::Skip,
                _ => return Err("invalid_decision"),
            };
            if value.as_object().is_none_or(|object| object.len() != 2) {
                return Err("invalid_decision");
            }
            Ok(ImportDecision {
                name: name.to_owned(),
                kind,
            })
        })
        .collect()
}
