//! Read-only projection of one explicitly selected private MCP account scope.
//! Only service IDs and bounded status categories reach the host route.

use crate::ApiError;
use linden_mcp_config::{
    store::{ConfigDestination, ConfigScope, McpConfigStore, ScopeRevision, StoreError},
    AttachOutcome, RestoreReport, RestoredService,
};
use linden_mcp_runtime::{ConnectionState, McpRuntime};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc, Mutex, RwLock,
};

/// The CLI restore is read-only, but another connection can still change its
/// private database. Recheck the exact account scope and database inode at
/// each tool authorization gate. Once changed or unreadable, never revive an
/// old approval merely because a later file has the same revision.
pub struct PrivateMcpRevisionGuard {
    path: PathBuf,
    scope: ConfigScope,
    expected: Mutex<Option<ScopeRevision>>,
    invalid: AtomicBool,
}

impl PrivateMcpRevisionGuard {
    pub fn new(path: PathBuf, profile_id: String) -> Self {
        Self {
            path,
            scope: ConfigScope {
                profile_id,
                destination: ConfigDestination::Account,
            },
            expected: Mutex::new(None),
            invalid: AtomicBool::new(false),
        }
    }

    pub fn arm(&self) -> Result<(), StoreError> {
        let revision = McpConfigStore::revision_at(&self.path, &self.scope)?;
        let mut expected = self.expected.lock().map_err(|_| StoreError::Storage)?;
        if expected.is_some() || self.invalid.load(Ordering::Acquire) {
            return Err(StoreError::StaleAuthorization);
        }
        *expected = Some(revision);
        Ok(())
    }

    pub fn is_current(&self) -> bool {
        if self.invalid.load(Ordering::Acquire) {
            return false;
        }
        let expected = match self.expected.lock() {
            Ok(guard) => *guard,
            Err(_) => None,
        };
        let valid = expected.is_some_and(|expected| {
            McpConfigStore::revision_at(&self.path, &self.scope)
                .is_ok_and(|actual| actual == expected)
        });
        if !valid {
            self.invalid.store(true, Ordering::Release);
        }
        valid
    }
}

#[derive(Clone, Copy)]
enum ServiceState {
    Pending,
    Live,
    Disabled,
    NeedsAuth,
    Failed,
}

#[derive(Clone)]
enum ListingState {
    Loading,
    Services(BTreeMap<String, ServiceState>),
    Failed,
}

/// Host-owned status handle. The selected profile is fixed by the CLI before
/// restoration; callers cannot choose a profile via an HTTP location query.
#[derive(Clone)]
pub struct PrivateMcpList {
    runtime: Arc<McpRuntime>,
    private_chat: PathBuf,
    revision_guard: Option<Arc<RwLock<Arc<PrivateMcpRevisionGuard>>>>,
    state: Arc<Mutex<ListingState>>,
    generation: Arc<AtomicU64>,
}

impl PrivateMcpList {
    pub fn new(runtime: Arc<McpRuntime>, private_chat: PathBuf) -> Self {
        Self {
            runtime,
            private_chat,
            revision_guard: None,
            state: Arc::new(Mutex::new(ListingState::Loading)),
            generation: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn with_revision_guard(mut self, guard: Arc<PrivateMcpRevisionGuard>) -> Self {
        self.revision_guard = Some(Arc::new(RwLock::new(guard)));
        self
    }

    /// A host-controlled commit rotates the current revision identity only
    /// after the committed scope has been reconciled. Clones of this list see
    /// the same live guard; a failed commit leaves the old guard in place.
    pub fn set_revision_guard(&self, guard: Arc<PrivateMcpRevisionGuard>) {
        if let Some(slot) = &self.revision_guard {
            *slot
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = guard;
        }
    }

    /// The restore engine calls this with names from the same authorized
    /// snapshot it is about to attach. No declaration body is retained here.
    pub fn stage(&self, names: Vec<String>) {
        let entries = names
            .into_iter()
            .map(|name| (name, ServiceState::Pending))
            .collect();
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *state = ListingState::Services(entries);
        self.generation.fetch_add(1, Ordering::Release);
    }

    pub fn ready(&self, name: &str) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let ListingState::Services(entries) = &mut *state {
            if let Some(status) = entries.get_mut(name) {
                *status = ServiceState::Live;
                self.generation.fetch_add(1, Ordering::Release);
            }
        }
    }

    pub fn record(&self, service: &RestoredService) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let ListingState::Services(entries) = &mut *state {
            if let Some(status) = entries.get_mut(&service.id) {
                *status = match &service.outcome {
                    Ok(AttachOutcome::Ready(_)) => ServiceState::Live,
                    Ok(AttachOutcome::Disabled(_)) => ServiceState::Disabled,
                    Ok(AttachOutcome::NeedsAuth(_)) => ServiceState::NeedsAuth,
                    Ok(AttachOutcome::Failed { .. }) | Ok(AttachOutcome::Skipped) | Err(_) => {
                        ServiceState::Failed
                    }
                };
                self.generation.fetch_add(1, Ordering::Release);
            }
        }
    }

    pub fn complete(&self, report: &RestoreReport) {
        for service in &report.services {
            self.record(service);
        }
    }

    /// A fatal store, scope, revision, or worker failure has no trustworthy
    /// per-service result. It is reported as an unavailable list, never [].
    pub fn fail(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *state = ListingState::Failed;
        self.generation.fetch_add(1, Ordering::Release);
    }

    pub(crate) async fn list(&self, directory: &Path) -> Result<Vec<Value>, ApiError> {
        // This is the old location-based projection. It has no session mode.
        if directory == self.private_chat
            || std::fs::canonicalize(&self.private_chat).is_ok_and(|chat| chat == directory)
        {
            return Ok(Vec::new());
        }
        self.list_account().await
    }

    /// Account-scoped configuration status for a session-aware projection.
    /// Whether a session can call a service must be checked separately against
    /// its live allowlist; a directory is never proof of that authorization.
    pub(crate) async fn list_account(&self) -> Result<Vec<Value>, ApiError> {
        // Keep the exact guard and listing generation across every runtime await.
        // A successful guard rotation cannot validate a pre-commit list.
        let revision = self.revision_guard.as_ref().map(|slot| {
            slot.read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
        });
        if revision.as_ref().is_some_and(|guard| !guard.is_current()) {
            return Err(ApiError::unavailable_reason(
                "Private MCP service status is unavailable",
            ));
        }
        let (entries, generation) = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let entries = match &*state {
                ListingState::Services(entries) => entries.clone(),
                ListingState::Loading | ListingState::Failed => {
                    return Err(ApiError::unavailable_reason(
                        "Private MCP service status is unavailable",
                    ));
                }
            };
            (entries, self.generation.load(Ordering::Acquire))
        };
        let mut result = Vec::with_capacity(entries.len());
        for (name, state) in entries {
            let status = match state {
                ServiceState::Pending => json!({"status":"pending"}),
                ServiceState::Disabled => json!({"status":"disabled"}),
                ServiceState::NeedsAuth => {
                    json!({"status":"needs_auth","error":"MCP authorization required"})
                }
                ServiceState::Failed => {
                    json!({"status":"failed","error":"MCP service could not be restored"})
                }
                ServiceState::Live => match self.runtime.status(&name).await {
                    Ok(status) => match status.state {
                        ConnectionState::Ready => json!({"status":"connected"}),
                        ConnectionState::Disabled => json!({"status":"disabled"}),
                        ConnectionState::Disconnected | ConnectionState::Connecting => {
                            json!({"status":"pending"})
                        }
                        ConnectionState::AuthorizationRequired => {
                            json!({"status":"needs_auth","error":"MCP authorization required"})
                        }
                        ConnectionState::DiscoveryFailed => {
                            json!({"status":"failed","error":"MCP tool discovery failed"})
                        }
                        ConnectionState::Failed => {
                            json!({"status":"failed","error":"MCP connection failed"})
                        }
                    },
                    Err(_) => json!({"status":"failed","error":"MCP service unavailable"}),
                },
            };
            result.push(json!({"name":name,"status":status}));
        }
        // Runtime status probes are asynchronous. Reject a response built
        // across an external config edit instead of returning a stale list.
        let same_revision = match (&self.revision_guard, &revision) {
            (Some(slot), Some(start)) => {
                let current = slot
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                Arc::ptr_eq(&current, start) && start.is_current()
            }
            (None, None) => true,
            _ => false,
        };
        if !same_revision || self.generation.load(Ordering::Acquire) != generation {
            return Err(ApiError::unavailable_reason(
                "Private MCP service status changed during the request",
            ));
        }
        Ok(result)
    }
}
