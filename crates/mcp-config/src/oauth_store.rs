//! Account-scoped rmcp OAuth credentials in the same private SQLite database as
//! committed MCP declarations. A handle is bound to one current authorization
//! ID; replacing a service invalidates that handle and deletes its old grant.
//! The caller supplies a live authorization predicate.
//!
//! Neither this adapter nor its error messages expose token contents. The host
//! must not pass an untrusted profile/project ID or an authorization predicate
//! based solely on persisted configuration.

use std::sync::{Arc, Mutex, MutexGuard};

use async_trait::async_trait;
use rmcp::transport::auth::{
    AuthError, CredentialRefreshGuard, CredentialStore, StoredCredentials,
};
use tokio::sync::Mutex as AsyncMutex;

use crate::store::{ConfigScope, McpConfigStore, StoreError};

type Authorizer = dyn Fn(&ConfigScope) -> bool + Send + Sync;

#[derive(Default)]
struct AttemptWrites {
    retired: bool,
    last_saved_write_id: Option<String>,
    observed: Option<ObservedCredentials>,
}

struct ObservedCredentials {
    payload_json: String,
    write_id: String,
    ambiguous: bool,
}

impl AttemptWrites {
    fn observe(&mut self, payload_json: String, write_id: String) {
        match &mut self.observed {
            Some(observed) if observed.payload_json == payload_json => {
                if observed.write_id != write_id {
                    // Two distinct writes of identical credentials cannot be
                    // distinguished by rmcp's rejection callback.
                    observed.ambiguous = true;
                }
            }
            _ => {
                self.observed = Some(ObservedCredentials {
                    payload_json,
                    write_id,
                    ambiguous: false,
                });
            }
        }
    }

    fn unambiguous_write_id(&self) -> Option<&str> {
        self.observed
            .as_ref()
            .filter(|observed| !observed.ambiguous)
            .map(|observed| observed.write_id.as_str())
    }
}

/// Handles bound to the same store, scope, service, and authorization share a
/// refresh guard. A separate bind must use the current service identity and
/// cannot access a previous authorization after Replace.
#[derive(Clone)]
pub struct PersistedOAuthCredentials {
    store: Arc<Mutex<McpConfigStore>>,
    scope: ConfigScope,
    service_id: String,
    authorization_id: String,
    authorize: Arc<Authorizer>,
    refresh_gate: Arc<AsyncMutex<()>>,
    attempt_writes: Arc<Mutex<AttemptWrites>>,
}

impl PersistedOAuthCredentials {
    /// Bind only after a trusted host has selected the authenticated account
    /// and authorized project destination. Every later operation repeats that
    /// check and verifies the current service authorization ID in SQLite.
    pub fn bind(
        store: Arc<Mutex<McpConfigStore>>,
        scope: ConfigScope,
        service_id: impl Into<String>,
        authorize: impl Fn(&ConfigScope) -> bool + Send + Sync + 'static,
    ) -> Result<Self, StoreError> {
        let service_id = service_id.into();
        let authorize: Arc<Authorizer> = Arc::new(authorize);
        let (authorization_id, refresh_gate) = store
            .lock()
            .map_err(|_| StoreError::Storage)?
            .oauth_binding(&scope, &service_id, &*authorize)?;
        Ok(Self {
            store,
            scope,
            service_id,
            authorization_id,
            authorize,
            refresh_gate,
            attempt_writes: Arc::new(Mutex::new(AttemptWrites::default())),
        })
    }

    fn with_store<T>(
        &self,
        f: impl FnOnce(&mut McpConfigStore) -> Result<T, StoreError>,
    ) -> Result<T, AuthError> {
        let mut store = self.store.lock().map_err(|_| store_error())?;
        f(&mut store).map_err(|_| store_error())
    }

    fn active_writes(&self) -> Result<MutexGuard<'_, AttemptWrites>, AuthError> {
        let writes = self.attempt_writes.lock().map_err(|_| store_error())?;
        if writes.retired {
            return Err(store_error());
        }
        Ok(writes)
    }

    /// Retire this handle and every clone before rolling back its latest
    /// successful save. The state lock covers credential operations and
    /// rollback, so delayed callbacks cannot access a newer handle's grant.
    /// The write ID prevents rollback from removing even an identical payload
    /// subsequently saved by an independent handle.
    pub fn retire_and_rollback_for_scope(
        &self,
        trusted_scope: &ConfigScope,
    ) -> Result<bool, AuthError> {
        if trusted_scope != &self.scope {
            return Err(store_error());
        }
        let mut writes = self.attempt_writes.lock().map_err(|_| store_error())?;
        writes.retired = true;
        let Some(write_id) = writes.last_saved_write_id.as_deref() else {
            return Ok(false);
        };
        self.with_store(|store| {
            store.oauth_rollback_saved(
                &self.scope,
                &self.service_id,
                &self.authorization_id,
                write_id,
                &|candidate| candidate == trusted_scope,
            )
        })
    }
}

fn store_error() -> AuthError {
    AuthError::CredentialStoreError("MCP OAuth credential store unavailable".into())
}

#[async_trait]
impl CredentialStore for PersistedOAuthCredentials {
    async fn load(&self) -> Result<Option<StoredCredentials>, AuthError> {
        let mut writes = self.active_writes()?;
        let payload = self.with_store(|store| {
            store.oauth_payload(
                &self.scope,
                &self.service_id,
                &self.authorization_id,
                &*self.authorize,
            )
        })?;
        match payload {
            Some((payload_json, write_id)) => {
                let credentials = serde_json::from_str(&payload_json).map_err(|_| store_error())?;
                writes.observe(payload_json, write_id);
                Ok(Some(credentials))
            }
            None => {
                writes.observed = None;
                Ok(None)
            }
        }
    }

    async fn save(&self, credentials: StoredCredentials) -> Result<(), AuthError> {
        let payload = serde_json::to_string(&credentials).map_err(|_| store_error())?;
        let mut writes = self.active_writes()?;
        let write_id = self.with_store(|store| {
            store.oauth_save(
                &self.scope,
                &self.service_id,
                &self.authorization_id,
                &payload,
                &*self.authorize,
            )
        })?;
        writes.last_saved_write_id = Some(write_id.clone());
        writes.observe(payload, write_id);
        Ok(())
    }

    async fn clear(&self) -> Result<(), AuthError> {
        let mut writes = self.active_writes()?;
        self.with_store(|store| {
            store.oauth_clear_if_observed(
                &self.scope,
                &self.service_id,
                &self.authorization_id,
                writes.unambiguous_write_id(),
                &*self.authorize,
            )
        })?;
        writes.observed = None;
        Ok(())
    }

    async fn on_refresh_token_rejected(
        &self,
        presented: &StoredCredentials,
    ) -> Result<(), AuthError> {
        let payload = serde_json::to_string(presented).map_err(|_| store_error())?;
        let mut writes = self.active_writes()?;
        let removed = self.with_store(|store| {
            store.oauth_reject_if_presented(
                &self.scope,
                &self.service_id,
                &self.authorization_id,
                &payload,
                writes.unambiguous_write_id(),
                &*self.authorize,
            )
        })?;
        if removed {
            writes.observed = None;
        }
        Ok(())
    }

    async fn acquire_refresh_guard(&self) -> Result<Option<CredentialRefreshGuard>, AuthError> {
        // Do not hold the attempt or SQLite lock while awaiting another refresh.
        drop(self.active_writes()?);
        let guard = self.refresh_gate.clone().lock_owned().await;
        // Retirement may have happened while waiting for the shared guard.
        drop(self.active_writes()?);
        Ok(Some(CredentialRefreshGuard::new(guard)))
    }
}
