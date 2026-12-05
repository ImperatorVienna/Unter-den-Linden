//! Explicit, account-scoped MCP configuration commits.
//!
//! This store never discovers a configuration path, reads process environment,
//! starts a service, or performs OAuth. A trusted host supplies the exact private
//! database path, account scope, destination authorization check, and parsed input.

use linden_mcp_import::{
    plan_import, CurrentSnapshot, DecisionKind, Destination, ImportDecision, ParsedImport,
    ParsedServer, PlanError, Platform, Source, Transport,
};
#[cfg(unix)]
use rusqlite::OpenFlags;
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::Deserialize;
use serde_json::json;
#[cfg(unix)]
use std::path::PathBuf;
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, OnceLock, Weak,
    },
};
#[cfg(unix)]
use std::{
    fs,
    fs::OpenOptions,
    os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
};
use tokio::sync::Mutex as AsyncMutex;

/// Identifies one host-authorized account or project destination. The caller
/// must bind `profile_id` to the authenticated local account; it is not a grant.
#[derive(Clone, Eq, PartialEq)]
pub struct ConfigScope {
    pub profile_id: String,
    pub destination: ConfigDestination,
}

#[derive(Clone, Eq, PartialEq)]
pub enum ConfigDestination {
    Account,
    Project { project_id: String },
}

impl ConfigScope {
    fn key(&self) -> Result<String, StoreError> {
        if self.profile_id.is_empty()
            || matches!(&self.destination, ConfigDestination::Project { project_id } if project_id.is_empty())
        {
            return Err(StoreError::InvalidScope);
        }
        let (kind, id) = match &self.destination {
            ConfigDestination::Account => ("account", ""),
            ConfigDestination::Project { project_id } => ("project", project_id.as_str()),
        };
        Ok(json!([self.profile_id, kind, id]).to_string())
    }

    fn import_destination(&self) -> Destination {
        match &self.destination {
            ConfigDestination::Account => Destination::Account {
                profile_id: self.profile_id.clone(),
            },
            ConfigDestination::Project { project_id } => Destination::Project {
                project_id: project_id.clone(),
                authorized: true,
            },
        }
    }
}

/// Only stable error categories are exposed; SQLite and parser error prose may
/// contain local paths or imported values and is never returned to a UI/log.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StoreError {
    InvalidScope,
    InsecurePath,
    UnsupportedPlatform,
    Unauthorized,
    Plan(PlanError),
    Storage,
    Corrupt,
    RevisionOverflow,
    StaleAuthorization,
    ServiceNotFound,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CommitDisposition {
    Created,
    Replaced,
    Skipped,
}

/// Safe result in input order. No configuration body or credential is returned.
pub struct CommitReport {
    pub revision: u64,
    pub entries: Vec<CommitEntry>,
}

pub struct CommitEntry {
    pub name: String,
    pub disposition: CommitDisposition,
}

/// Opaque identifiers for materializing a committed declaration and binding
/// future OAuth credentials. Replace always rotates both identifiers, so an
/// OAuth token keyed by the former authorization ID cannot be inherited.
#[derive(Clone)]
pub struct ServiceReference {
    pub config_ref: String,
    pub authorization_id: String,
}

/// A read-only identity for the selected private database and one scope.
/// Comparing the file identity also rejects a replaced database whose scope
/// revision happens to equal the previous value. No declaration is decoded.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ScopeRevision {
    pub revision: u64,
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
}

/// One transactionally consistent view for a host-owned runtime. References
/// are opaque identities, not credentials or serialized configuration.
pub(crate) struct RuntimeSnapshot {
    pub revision: u64,
    pub services: BTreeMap<String, (ParsedServer, ServiceReference)>,
}

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
enum DatabaseIdentity {
    #[cfg(unix)]
    File {
        device: u64,
        inode: u64,
    },
    Memory(u64),
}

type RefreshGateKey = (DatabaseIdentity, String, String, String);

// Multiple store connections to one private database must coordinate refresh
// attempts in this process. Weak entries disappear after the last bound handle.
static REFRESH_GATES: OnceLock<Mutex<BTreeMap<RefreshGateKey, Weak<AsyncMutex<()>>>>> =
    OnceLock::new();
static NEXT_MEMORY_DATABASE_ID: AtomicU64 = AtomicU64::new(0);

pub struct McpConfigStore {
    conn: Connection,
    database_identity: DatabaseIdentity,
}

impl McpConfigStore {
    /// Inspect only the current revision of an existing private store. This
    /// never creates or migrates the database and never reads service secrets.
    /// Call at authorization gates when another connection may edit the store.
    pub fn revision_at(
        path: impl AsRef<Path>,
        scope: &ConfigScope,
    ) -> Result<ScopeRevision, StoreError> {
        let path = path.as_ref();
        if !path.is_absolute() {
            return Err(StoreError::InsecurePath);
        }
        let key = scope.key()?;
        #[cfg(unix)]
        {
            let path = existing_private_path(path)?;
            let before = fs::symlink_metadata(&path).map_err(|_| StoreError::InsecurePath)?;
            let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW;
            let conn =
                Connection::open_with_flags(&path, flags).map_err(|_| StoreError::Storage)?;
            conn.busy_timeout(std::time::Duration::from_millis(50))
                .map_err(|_| StoreError::Storage)?;
            let version: i64 = conn
                .pragma_query_value(None, "user_version", |row| row.get(0))
                .map_err(|_| StoreError::Storage)?;
            if version != 3 {
                return Err(StoreError::Corrupt);
            }
            let revision: Option<i64> = conn
                .query_row(
                    "SELECT revision FROM mcp_config_scope WHERE scope_key=?1",
                    [&key],
                    |row| row.get(0),
                )
                .optional()
                .map_err(|_| StoreError::Storage)?;
            let after = fs::symlink_metadata(&path).map_err(|_| StoreError::InsecurePath)?;
            if before.dev() != after.dev() || before.ino() != after.ino() {
                return Err(StoreError::InsecurePath);
            }
            Ok(ScopeRevision {
                revision: revision
                    .unwrap_or(0)
                    .try_into()
                    .map_err(|_| StoreError::Corrupt)?,
                device: after.dev(),
                inode: after.ino(),
            })
        }
        #[cfg(not(unix))]
        {
            let _ = (path, key);
            Err(StoreError::UnsupportedPlatform)
        }
    }

    /// Opens only the exact, absolute path supplied by a trusted host. On Unix
    /// both its resolved parent directory and database file must be owned by
    /// the current user and inaccessible to group/other users. Other platforms
    /// fail closed until an equivalent private-path ACL check is implemented.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        let path = path.as_ref();
        if !path.is_absolute() {
            return Err(StoreError::InsecurePath);
        }
        #[cfg(unix)]
        {
            let path = prepare_private_path(path)?;
            let flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW;
            let before = fs::symlink_metadata(&path).map_err(|_| StoreError::InsecurePath)?;
            let conn =
                Connection::open_with_flags(&path, flags).map_err(|_| StoreError::Storage)?;
            let after = fs::symlink_metadata(&path).map_err(|_| StoreError::InsecurePath)?;
            if before.dev() != after.dev() || before.ino() != after.ino() {
                return Err(StoreError::InsecurePath);
            }
            Self::initialize(
                conn,
                DatabaseIdentity::File {
                    device: after.dev(),
                    inode: after.ino(),
                },
            )
        }
        #[cfg(not(unix))]
        {
            let _ = path;
            Err(StoreError::UnsupportedPlatform)
        }
    }

    /// In-memory variant for deterministic local tests and ephemeral hosts.
    pub fn in_memory() -> Result<Self, StoreError> {
        let conn = Connection::open_in_memory().map_err(|_| StoreError::Storage)?;
        let id = NEXT_MEMORY_DATABASE_ID
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| StoreError::Storage)?;
        Self::initialize(conn, DatabaseIdentity::Memory(id))
    }

    fn initialize(
        conn: Connection,
        database_identity: DatabaseIdentity,
    ) -> Result<Self, StoreError> {
        conn.busy_timeout(std::time::Duration::from_secs(5))
            .map_err(|_| StoreError::Storage)?;
        conn.execute_batch(
            "PRAGMA foreign_keys=ON; PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL; PRAGMA secure_delete=ON;",
        )
        .map_err(|_| StoreError::Storage)?;
        let version: i64 = conn
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .map_err(|_| StoreError::Storage)?;
        if version == 0 {
            let existing: i64 = conn
                .query_row(
                    "SELECT count(*) FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'",
                    [],
                    |row| row.get(0),
                )
                .map_err(|_| StoreError::Storage)?;
            if existing != 0 {
                return Err(StoreError::Corrupt);
            }
            conn.execute_batch(
                "BEGIN IMMEDIATE;
                 CREATE TABLE mcp_config_scope (
                   scope_key TEXT PRIMARY KEY,
                   revision INTEGER NOT NULL CHECK(revision >= 0)
                 );
                 CREATE TABLE mcp_config_secret (
                   scope_key TEXT NOT NULL REFERENCES mcp_config_scope(scope_key),
                   secret_ref TEXT NOT NULL,
                   payload_json TEXT NOT NULL,
                   PRIMARY KEY(scope_key, secret_ref)
                 );
                 CREATE TABLE mcp_config_service (
                   scope_key TEXT NOT NULL REFERENCES mcp_config_scope(scope_key),
                   service_id TEXT NOT NULL,
                   config_ref TEXT NOT NULL,
                   authorization_id TEXT NOT NULL,
                   PRIMARY KEY(scope_key, service_id),
                   FOREIGN KEY(scope_key, config_ref)
                     REFERENCES mcp_config_secret(scope_key, secret_ref)
                 );
                 CREATE TABLE mcp_oauth_credentials (
                   scope_key TEXT NOT NULL,
                   service_id TEXT NOT NULL,
                   authorization_id TEXT NOT NULL,
                   payload_json TEXT NOT NULL,
                   write_id TEXT NOT NULL,
                   PRIMARY KEY(scope_key, service_id),
                   FOREIGN KEY(scope_key, service_id)
                     REFERENCES mcp_config_service(scope_key, service_id) ON DELETE CASCADE
                 );
                 PRAGMA user_version=3;
                 COMMIT;",
            )
            .map_err(|_| StoreError::Storage)?;
        } else if version == 1 {
            conn.execute_batch(
                "BEGIN IMMEDIATE;
                 CREATE TABLE mcp_oauth_credentials (
                   scope_key TEXT NOT NULL,
                   service_id TEXT NOT NULL,
                   authorization_id TEXT NOT NULL,
                   payload_json TEXT NOT NULL,
                   write_id TEXT NOT NULL,
                   PRIMARY KEY(scope_key, service_id),
                   FOREIGN KEY(scope_key, service_id)
                     REFERENCES mcp_config_service(scope_key, service_id) ON DELETE CASCADE
                 );
                 PRAGMA user_version=3;
                 COMMIT;",
            )
            .map_err(|_| StoreError::Storage)?;
        } else if version == 2 {
            conn.execute_batch(
                "BEGIN IMMEDIATE;
                 ALTER TABLE mcp_oauth_credentials
                   ADD COLUMN write_id TEXT NOT NULL DEFAULT '';
                 PRAGMA user_version=3;
                 COMMIT;",
            )
            .map_err(|_| StoreError::Storage)?;
        } else if version != 3 {
            return Err(StoreError::Corrupt);
        }
        // Schema v2 rows acquired an empty write ID during the v3 column
        // migration. Give each one an opaque generation before it can be used
        // to bind a durable approval. This update is a no-op on later opens.
        conn.execute(
            "UPDATE mcp_oauth_credentials
             SET write_id=lower(hex(randomblob(16))) WHERE write_id=''",
            [],
        )
        .map_err(|_| StoreError::Storage)?;
        Ok(Self {
            conn,
            database_identity,
        })
    }

    /// Returns sensitive declarations only to a trusted, authorized caller.
    /// The checker must verify current account ownership/project access; a
    /// persisted `authorized: true` flag is never accepted as a capability.
    pub fn snapshot(
        &self,
        scope: &ConfigScope,
        authorize: impl Fn(&ConfigScope) -> bool,
    ) -> Result<CurrentSnapshot, StoreError> {
        let key = scope.key()?;
        if !authorize(scope) {
            return Err(StoreError::Unauthorized);
        }
        // Keep the revision and all service/secret rows in one SQLite read
        // snapshot. A concurrent commit must not mix a stale revision with a
        // newer declaration (or make a replaced secret appear missing).
        let tx = self
            .conn
            .unchecked_transaction()
            .map_err(|_| StoreError::Storage)?;
        let snapshot = load_snapshot(&tx, &key)?;
        tx.commit().map_err(|_| StoreError::Storage)?;
        Ok(snapshot)
    }

    /// Read declarations and their opaque identities in one SQLite snapshot.
    /// A separate `snapshot` followed by `service_reference` could pair a new
    /// revision with the former OAuth identity after a concurrent Replace.
    pub(crate) fn runtime_snapshot(
        &self,
        scope: &ConfigScope,
        authorize: &dyn Fn(&ConfigScope) -> bool,
    ) -> Result<RuntimeSnapshot, StoreError> {
        let key = scope.key()?;
        if !authorize(scope) {
            return Err(StoreError::Unauthorized);
        }
        let tx = self
            .conn
            .unchecked_transaction()
            .map_err(|_| StoreError::Storage)?;
        let snapshot = load_snapshot(&tx, &key)?;
        let mut remaining = snapshot.services;
        let mut services = BTreeMap::new();
        {
            let mut statement = tx
                .prepare(
                    "SELECT service_id, config_ref, authorization_id
                     FROM mcp_config_service WHERE scope_key=?1 ORDER BY service_id",
                )
                .map_err(|_| StoreError::Storage)?;
            let rows = statement
                .query_map([&key], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        ServiceReference {
                            config_ref: row.get(1)?,
                            authorization_id: row.get(2)?,
                        },
                    ))
                })
                .map_err(|_| StoreError::Storage)?;
            for row in rows {
                let (id, reference) = row.map_err(|_| StoreError::Storage)?;
                let server = remaining.remove(&id).ok_or(StoreError::Corrupt)?;
                if services.insert(id, (server, reference)).is_some() {
                    return Err(StoreError::Corrupt);
                }
            }
        }
        if !remaining.is_empty() {
            return Err(StoreError::Corrupt);
        }
        tx.commit().map_err(|_| StoreError::Storage)?;
        Ok(RuntimeSnapshot {
            revision: snapshot.revision,
            services,
        })
    }

    /// Rechecks authorization, revision and all decisions after acquiring a
    /// SQLite write transaction. Configs and secret payloads commit together;
    /// connection/authorization is intentionally a later host action.
    pub fn commit(
        &mut self,
        scope: &ConfigScope,
        parsed: &ParsedImport,
        decisions: &[ImportDecision],
        expected_revision: u64,
        platform: Platform,
        authorize: impl Fn(&ConfigScope) -> bool,
    ) -> Result<CommitReport, StoreError> {
        let key = scope.key()?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| StoreError::Storage)?;
        if !authorize(scope) {
            return Err(StoreError::Unauthorized);
        }
        let snapshot = load_snapshot(&tx, &key)?;
        let plan = plan_import(
            parsed,
            decisions,
            expected_revision,
            &snapshot,
            &scope.import_destination(),
            platform,
        )
        .map_err(StoreError::Plan)?;
        let changed = plan
            .actions
            .iter()
            .any(|action| action.decision != DecisionKind::Skip);
        let revision = if changed {
            let next = snapshot
                .revision
                .checked_add(1)
                .filter(|revision| *revision <= i64::MAX as u64)
                .ok_or(StoreError::RevisionOverflow)?;
            if snapshot.revision == 0 {
                tx.execute(
                    "INSERT INTO mcp_config_scope(scope_key, revision) VALUES (?1, ?2)
                     ON CONFLICT(scope_key) DO UPDATE SET revision=excluded.revision",
                    params![key, next as i64],
                )
                .map_err(|_| StoreError::Storage)?;
            } else {
                tx.execute(
                    "UPDATE mcp_config_scope SET revision=?2 WHERE scope_key=?1 AND revision=?3",
                    params![key, next as i64, snapshot.revision as i64],
                )
                .map_err(|_| StoreError::Storage)?;
            }
            next
        } else {
            snapshot.revision
        };
        let mut entries = Vec::with_capacity(plan.actions.len());
        for action in plan.actions {
            let disposition = match action.decision {
                DecisionKind::Skip => CommitDisposition::Skipped,
                DecisionKind::Create | DecisionKind::Replace => {
                    let server = action.server.ok_or(StoreError::Corrupt)?;
                    let payload = encode_server(&server)?;
                    let config_ref = random_id(&tx)?;
                    let authorization_id = random_id(&tx)?;
                    tx.execute(
                        "INSERT INTO mcp_config_secret(scope_key, secret_ref, payload_json)
                         VALUES (?1, ?2, ?3)",
                        params![key, config_ref, payload],
                    )
                    .map_err(|_| StoreError::Storage)?;
                    if action.decision == DecisionKind::Create {
                        tx.execute(
                            "INSERT INTO mcp_config_service
                             (scope_key, service_id, config_ref, authorization_id)
                             VALUES (?1, ?2, ?3, ?4)",
                            params![key, action.name, config_ref, authorization_id],
                        )
                        .map_err(|_| StoreError::Storage)?;
                        CommitDisposition::Created
                    } else {
                        let previous: String = tx
                            .query_row(
                                "SELECT config_ref FROM mcp_config_service
                                 WHERE scope_key=?1 AND service_id=?2",
                                params![key, action.name],
                                |row| row.get(0),
                            )
                            .optional()
                            .map_err(|_| StoreError::Storage)?
                            .ok_or(StoreError::Corrupt)?;
                        // Replace invalidates and removes the old grant in
                        // the same transaction as the service identity change.
                        tx.execute(
                            "DELETE FROM mcp_oauth_credentials
                             WHERE scope_key=?1 AND service_id=?2",
                            params![key, action.name],
                        )
                        .map_err(|_| StoreError::Storage)?;
                        tx.execute(
                            "UPDATE mcp_config_service
                             SET config_ref=?3, authorization_id=?4
                             WHERE scope_key=?1 AND service_id=?2",
                            params![key, action.name, config_ref, authorization_id],
                        )
                        .map_err(|_| StoreError::Storage)?;
                        tx.execute(
                            "DELETE FROM mcp_config_secret WHERE scope_key=?1 AND secret_ref=?2",
                            params![key, previous],
                        )
                        .map_err(|_| StoreError::Storage)?;
                        CommitDisposition::Replaced
                    }
                }
            };
            entries.push(CommitEntry {
                name: action.name,
                disposition,
            });
        }
        tx.commit().map_err(|_| StoreError::Storage)?;
        Ok(CommitReport { revision, entries })
    }

    /// Change one committed declaration's enabled state under the same live
    /// scope and revision checks as import. This changes storage only: the host
    /// must first revoke a disabled service's live grants and then reconcile
    /// its runtime. A no-op leaves the revision unchanged. Existing OAuth
    /// credentials remain bound to the same authorization identity.
    pub fn set_enabled(
        &mut self,
        scope: &ConfigScope,
        service_id: &str,
        enabled: bool,
        expected_revision: u64,
        authorize: impl Fn(&ConfigScope) -> bool,
    ) -> Result<u64, StoreError> {
        let key = scope.key()?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| StoreError::Storage)?;
        if !authorize(scope) {
            return Err(StoreError::Unauthorized);
        }
        let snapshot = load_snapshot(&tx, &key)?;
        if snapshot.revision != expected_revision {
            return Err(StoreError::Plan(PlanError::RevisionChanged));
        }
        let mut server = snapshot
            .services
            .get(service_id)
            .cloned()
            .ok_or(StoreError::ServiceNotFound)?;
        if server.enabled == enabled {
            tx.commit().map_err(|_| StoreError::Storage)?;
            return Ok(snapshot.revision);
        }
        server.enabled = enabled;
        let payload = encode_server(&server)?;
        let updated = tx
            .execute(
                "UPDATE mcp_config_secret SET payload_json=?3
                 WHERE scope_key=?1 AND secret_ref=(
                   SELECT config_ref FROM mcp_config_service
                   WHERE scope_key=?1 AND service_id=?2
                 )",
                params![key, service_id, payload],
            )
            .map_err(|_| StoreError::Storage)?;
        if updated != 1 {
            return Err(StoreError::Corrupt);
        }
        let revision = advance_revision(&tx, &key, snapshot.revision)?;
        tx.commit().map_err(|_| StoreError::Storage)?;
        Ok(revision)
    }

    /// Permanently remove one declaration and its private OAuth grant in a
    /// single transaction. The host must revoke live grants before calling
    /// this method, and unregister the runtime service after it commits.
    pub fn remove(
        &mut self,
        scope: &ConfigScope,
        service_id: &str,
        expected_revision: u64,
        authorize: impl Fn(&ConfigScope) -> bool,
    ) -> Result<u64, StoreError> {
        let key = scope.key()?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| StoreError::Storage)?;
        if !authorize(scope) {
            return Err(StoreError::Unauthorized);
        }
        let snapshot = load_snapshot(&tx, &key)?;
        if snapshot.revision != expected_revision {
            return Err(StoreError::Plan(PlanError::RevisionChanged));
        }
        if !snapshot.services.contains_key(service_id) {
            return Err(StoreError::ServiceNotFound);
        }
        let config_ref: String = tx
            .query_row(
                "SELECT config_ref FROM mcp_config_service
                 WHERE scope_key=?1 AND service_id=?2",
                params![key, service_id],
                |row| row.get(0),
            )
            .map_err(|_| StoreError::Storage)?;
        let removed = tx
            .execute(
                "DELETE FROM mcp_config_service WHERE scope_key=?1 AND service_id=?2",
                params![key, service_id],
            )
            .map_err(|_| StoreError::Storage)?;
        if removed != 1 {
            return Err(StoreError::Corrupt);
        }
        let removed_secret = tx
            .execute(
                "DELETE FROM mcp_config_secret WHERE scope_key=?1 AND secret_ref=?2",
                params![key, config_ref],
            )
            .map_err(|_| StoreError::Storage)?;
        if removed_secret != 1 {
            return Err(StoreError::Corrupt);
        }
        let revision = advance_revision(&tx, &key, snapshot.revision)?;
        tx.commit().map_err(|_| StoreError::Storage)?;
        Ok(revision)
    }

    /// Returns opaque IDs only. The OAuth credential adapter binds its handle
    /// to the current authorization ID, which Replace rotates.
    pub fn service_reference(
        &self,
        scope: &ConfigScope,
        service_id: &str,
        authorize: impl Fn(&ConfigScope) -> bool,
    ) -> Result<Option<ServiceReference>, StoreError> {
        let key = scope.key()?;
        if !authorize(scope) {
            return Err(StoreError::Unauthorized);
        }
        self.conn
            .query_row(
                "SELECT config_ref, authorization_id FROM mcp_config_service
                 WHERE scope_key=?1 AND service_id=?2",
                params![key, service_id],
                |row| {
                    Ok(ServiceReference {
                        config_ref: row.get(0)?,
                        authorization_id: row.get(1)?,
                    })
                },
            )
            .optional()
            .map_err(|_| StoreError::Storage)
    }
    /// Separately bound handles for the same current service and private
    /// database share a process-wide refresh gate, even across store connections.
    /// Include the authorization ID so Replace never inherits an old handle's
    /// in-flight refresh, and drop entries after the handles go away.
    pub(crate) fn oauth_binding(
        &mut self,
        scope: &ConfigScope,
        service_id: &str,
        authorize: &dyn Fn(&ConfigScope) -> bool,
    ) -> Result<(String, Arc<AsyncMutex<()>>), StoreError> {
        let reference = self
            .service_reference(scope, service_id, authorize)?
            .ok_or(StoreError::StaleAuthorization)?;
        let authorization_id = reference.authorization_id;
        let gate_key = (
            self.database_identity.clone(),
            scope.key()?,
            service_id.to_owned(),
            authorization_id.clone(),
        );
        let mut refresh_gates = REFRESH_GATES
            .get_or_init(|| Mutex::new(BTreeMap::new()))
            .lock()
            .map_err(|_| StoreError::Storage)?;
        refresh_gates.retain(|_, gate| gate.strong_count() > 0);
        let gate = if let Some(gate) = refresh_gates.get(&gate_key).and_then(Weak::upgrade) {
            gate
        } else {
            let gate = Arc::new(AsyncMutex::new(()));
            refresh_gates.insert(gate_key, Arc::downgrade(&gate));
            gate
        };
        Ok((authorization_id, gate))
    }

    /// Read a private OAuth grant only when the account/project and exact
    /// service authorization identity are still current.
    pub(crate) fn oauth_payload(
        &self,
        scope: &ConfigScope,
        service_id: &str,
        authorization_id: &str,
        authorize: &dyn Fn(&ConfigScope) -> bool,
    ) -> Result<Option<(String, String)>, StoreError> {
        let key = scope.key()?;
        let tx = self
            .conn
            .unchecked_transaction()
            .map_err(|_| StoreError::Storage)?;
        ensure_oauth_identity(&tx, &key, scope, service_id, authorization_id, authorize)?;
        let payload = tx
            .query_row(
                "SELECT authorization_id, payload_json, write_id FROM mcp_oauth_credentials
                 WHERE scope_key=?1 AND service_id=?2",
                params![key, service_id],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                },
            )
            .optional()
            .map_err(|_| StoreError::Storage)?;
        let result = match payload {
            None => None,
            Some((row_id, payload, write_id)) if row_id == authorization_id => {
                Some((payload, write_id))
            }
            Some(_) => return Err(StoreError::StaleAuthorization),
        };
        tx.commit().map_err(|_| StoreError::Storage)?;
        Ok(result)
    }

    /// Opaque generation of the current OAuth credential write. Hosts may use
    /// it only to bind an approval to the exact grant being attached; it is
    /// neither a token nor authorization by itself. A missing grant cannot
    /// receive a persistent OAuth approval identity.
    pub fn oauth_approval_write_id(
        &self,
        scope: &ConfigScope,
        service_id: &str,
        authorization_id: &str,
        authorize: &dyn Fn(&ConfigScope) -> bool,
    ) -> Result<Option<String>, StoreError> {
        self.oauth_payload(scope, service_id, authorization_id, authorize)
            .map(|row| row.and_then(|(_, write_id)| (!write_id.is_empty()).then_some(write_id)))
    }

    /// Save a grant atomically with a live identity check. A handle created
    /// before Replace cannot repopulate the new service's credential.
    pub(crate) fn oauth_save(
        &mut self,
        scope: &ConfigScope,
        service_id: &str,
        authorization_id: &str,
        payload: &str,
        authorize: &dyn Fn(&ConfigScope) -> bool,
    ) -> Result<String, StoreError> {
        let key = scope.key()?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| StoreError::Storage)?;
        ensure_oauth_identity(&tx, &key, scope, service_id, authorization_id, authorize)?;
        let write_id = random_id(&tx)?;
        tx.execute(
            "INSERT INTO mcp_oauth_credentials
             (scope_key, service_id, authorization_id, payload_json, write_id)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(scope_key, service_id) DO UPDATE
               SET authorization_id=excluded.authorization_id,
                   payload_json=excluded.payload_json,
                   write_id=excluded.write_id",
            params![key, service_id, authorization_id, payload, write_id],
        )
        .map_err(|_| StoreError::Storage)?;
        tx.commit().map_err(|_| StoreError::Storage)?;
        Ok(write_id)
    }

    /// Clear only a write previously observed by this credential handle.
    /// A stale handle cannot clear a newer independent write, even when the
    /// serialized credentials are identical.
    pub(crate) fn oauth_clear_if_observed(
        &mut self,
        scope: &ConfigScope,
        service_id: &str,
        authorization_id: &str,
        observed_write_id: Option<&str>,
        authorize: &dyn Fn(&ConfigScope) -> bool,
    ) -> Result<bool, StoreError> {
        let key = scope.key()?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| StoreError::Storage)?;
        ensure_oauth_identity(&tx, &key, scope, service_id, authorization_id, authorize)?;
        let removed = if let Some(write_id) = observed_write_id {
            tx.execute(
                "DELETE FROM mcp_oauth_credentials
                 WHERE scope_key=?1 AND service_id=?2
                   AND authorization_id=?3 AND write_id=?4",
                params![key, service_id, authorization_id, write_id],
            )
            .map_err(|_| StoreError::Storage)?
        } else {
            0
        };
        tx.commit().map_err(|_| StoreError::Storage)?;
        Ok(removed != 0)
    }

    /// Roll back only the write made by an abandoned OAuth attempt.
    /// This deliberately accepts a trusted account-scope predicate rather than
    /// the attempt's revision guard, which may have become stale after save.
    /// The transaction still checks the current service authorization ID, and
    /// the write-ID comparison preserves any concurrent refresh or new grant,
    /// including one with identical credential JSON.
    pub(crate) fn oauth_rollback_saved(
        &mut self,
        scope: &ConfigScope,
        service_id: &str,
        authorization_id: &str,
        saved_write_id: &str,
        authorize_owner: &dyn Fn(&ConfigScope) -> bool,
    ) -> Result<bool, StoreError> {
        let key = scope.key()?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| StoreError::Storage)?;
        ensure_oauth_identity(
            &tx,
            &key,
            scope,
            service_id,
            authorization_id,
            authorize_owner,
        )?;
        let removed = tx
            .execute(
                "DELETE FROM mcp_oauth_credentials
                 WHERE scope_key=?1 AND service_id=?2
                   AND authorization_id=?3 AND write_id=?4",
                params![key, service_id, authorization_id, saved_write_id],
            )
            .map_err(|_| StoreError::Storage)?;
        tx.commit().map_err(|_| StoreError::Storage)?;
        Ok(removed != 0)
    }

    /// A provider's definitive refresh rejection removes only the exact grant
    /// presented to and observed by this handle. A newer independent write,
    /// even with identical JSON, is never cleared.
    pub(crate) fn oauth_reject_if_presented(
        &mut self,
        scope: &ConfigScope,
        service_id: &str,
        authorization_id: &str,
        presented_json: &str,
        observed_write_id: Option<&str>,
        authorize: &dyn Fn(&ConfigScope) -> bool,
    ) -> Result<bool, StoreError> {
        let key = scope.key()?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| StoreError::Storage)?;
        ensure_oauth_identity(&tx, &key, scope, service_id, authorization_id, authorize)?;
        let row: Option<(String, String, String)> = tx
            .query_row(
                "SELECT authorization_id, payload_json, write_id FROM mcp_oauth_credentials
                 WHERE scope_key=?1 AND service_id=?2",
                params![key, service_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()
            .map_err(|_| StoreError::Storage)?;
        let mut removed = false;
        if let Some((row_id, row_json, row_write_id)) = row {
            if row_id != authorization_id {
                return Err(StoreError::StaleAuthorization);
            }
            if observed_write_id == Some(row_write_id.as_str()) {
                let current: serde_json::Value =
                    serde_json::from_str(&row_json).map_err(|_| StoreError::Corrupt)?;
                let presented: serde_json::Value =
                    serde_json::from_str(presented_json).map_err(|_| StoreError::Corrupt)?;
                if current == presented {
                    removed = tx
                        .execute(
                            "DELETE FROM mcp_oauth_credentials
                             WHERE scope_key=?1 AND service_id=?2
                               AND authorization_id=?3 AND write_id=?4",
                            params![key, service_id, authorization_id, row_write_id],
                        )
                        .map_err(|_| StoreError::Storage)?
                        != 0;
                }
            }
        }
        tx.commit().map_err(|_| StoreError::Storage)?;
        Ok(removed)
    }
}

fn ensure_oauth_identity(
    conn: &Connection,
    key: &str,
    scope: &ConfigScope,
    service_id: &str,
    authorization_id: &str,
    authorize: &dyn Fn(&ConfigScope) -> bool,
) -> Result<(), StoreError> {
    if !authorize(scope) {
        return Err(StoreError::Unauthorized);
    }
    let current: Option<String> = conn
        .query_row(
            "SELECT authorization_id FROM mcp_config_service
             WHERE scope_key=?1 AND service_id=?2",
            params![key, service_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(|_| StoreError::Storage)?;
    if current.as_deref() != Some(authorization_id) {
        return Err(StoreError::StaleAuthorization);
    }
    Ok(())
}

#[cfg(unix)]
fn prepare_private_path(path: &Path) -> Result<PathBuf, StoreError> {
    private_path(path, true)
}

#[cfg(unix)]
fn existing_private_path(path: &Path) -> Result<PathBuf, StoreError> {
    private_path(path, false)
}

#[cfg(unix)]
fn private_path(path: &Path, create_if_missing: bool) -> Result<PathBuf, StoreError> {
    let parent = path.parent().ok_or(StoreError::InsecurePath)?;
    let parent = parent
        .canonicalize()
        .map_err(|_| StoreError::InsecurePath)?;
    let parent_meta = fs::metadata(&parent).map_err(|_| StoreError::InsecurePath)?;
    let current_uid = unsafe { libc::geteuid() };
    if !parent_meta.is_dir()
        || parent_meta.uid() != current_uid
        || parent_meta.permissions().mode() & 0o077 != 0
    {
        return Err(StoreError::InsecurePath);
    }
    // Open via the verified directory, never through a possibly replaced
    // symlink in an ancestor of the caller-supplied path.
    let path = parent.join(path.file_name().ok_or(StoreError::InsecurePath)?);
    match fs::symlink_metadata(&path) {
        Ok(meta) => {
            if !meta.is_file()
                || meta.file_type().is_symlink()
                || meta.uid() != current_uid
                || meta.permissions().mode() & 0o077 != 0
            {
                return Err(StoreError::InsecurePath);
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound && create_if_missing => {
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&path)
                .map_err(|_| StoreError::Storage)?;
        }
        Err(_) => return Err(StoreError::InsecurePath),
    }
    Ok(path)
}

fn load_snapshot(conn: &Connection, key: &str) -> Result<CurrentSnapshot, StoreError> {
    let revision: Option<i64> = conn
        .query_row(
            "SELECT revision FROM mcp_config_scope WHERE scope_key=?1",
            [key],
            |row| row.get(0),
        )
        .optional()
        .map_err(|_| StoreError::Storage)?;
    let revision = revision
        .unwrap_or(0)
        .try_into()
        .map_err(|_| StoreError::Corrupt)?;
    let mut services = BTreeMap::new();
    let mut statement = conn
        .prepare(
            "SELECT service_id, config_ref FROM mcp_config_service
             WHERE scope_key=?1 ORDER BY service_id",
        )
        .map_err(|_| StoreError::Storage)?;
    let rows = statement
        .query_map([key], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(|_| StoreError::Storage)?;
    for row in rows {
        let (id, reference) = row.map_err(|_| StoreError::Storage)?;
        let payload: String = conn
            .query_row(
                "SELECT payload_json FROM mcp_config_secret
                 WHERE scope_key=?1 AND secret_ref=?2",
                params![key, reference],
                |row| row.get(0),
            )
            .optional()
            .map_err(|_| StoreError::Storage)?
            .ok_or(StoreError::Corrupt)?;
        let server = decode_server(&payload)?;
        if server.id != id || services.insert(id, server).is_some() {
            return Err(StoreError::Corrupt);
        }
    }
    Ok(CurrentSnapshot { revision, services })
}

fn advance_revision(conn: &Connection, key: &str, current: u64) -> Result<u64, StoreError> {
    let next = current
        .checked_add(1)
        .filter(|revision| *revision <= i64::MAX as u64)
        .ok_or(StoreError::RevisionOverflow)?;
    let updated = conn
        .execute(
            "UPDATE mcp_config_scope SET revision=?2
             WHERE scope_key=?1 AND revision=?3",
            params![key, next as i64, current as i64],
        )
        .map_err(|_| StoreError::Storage)?;
    if updated != 1 {
        return Err(StoreError::Corrupt);
    }
    Ok(next)
}

fn random_id(conn: &Connection) -> Result<String, StoreError> {
    conn.query_row("SELECT lower(hex(randomblob(16)))", [], |row| row.get(0))
        .map_err(|_| StoreError::Storage)
}

fn source_name(source: Source) -> &'static str {
    match source {
        Source::DirectLocal => "direct_local",
        Source::DirectRemote => "direct_remote",
        Source::ClaudeJson => "claude_json",
        Source::CodexToml => "codex_toml",
        Source::OpenCodeJsonc => "opencode_jsonc",
    }
}

fn transport_name(transport: Transport) -> &'static str {
    match transport {
        Transport::Stdio => "stdio",
        Transport::StreamableHttp => "streamable_http",
        Transport::LegacySse => "legacy_sse",
    }
}

fn encode_server(server: &ParsedServer) -> Result<String, StoreError> {
    let local = server.local.as_ref().map(|value| {
        json!({
            "command": value.command,
            "args": value.args,
            "cwd": value.cwd,
            "environment": value.environment,
            "inherit_environment": value.inherit_environment,
        })
    });
    let remote = server.remote.as_ref().map(|value| {
        let oauth = value.oauth.as_ref().map(|oauth| {
            json!({
                "client_id": oauth.client_id,
                "client_secret": oauth.client_secret,
                "callback_port": oauth.callback_port,
                "callback_url": oauth.callback_url,
                "redirect_uri": oauth.redirect_uri,
                "scope": oauth.scope,
                "auth_server_metadata_url": oauth.auth_server_metadata_url,
                "scopes": oauth.scopes,
            })
        });
        json!({
            "url": value.url,
            "headers": value.headers,
            "environment_headers": value.environment_headers,
            "bearer_token_env_var": value.bearer_token_env_var,
            "oauth": oauth,
            "oauth_disabled": value.oauth_disabled,
        })
    });
    let value = json!({
        "id": server.id,
        "source": source_name(server.source),
        "enabled": server.enabled,
        "transport": transport_name(server.transport),
        "local": local,
        "remote": remote,
        "runtime": {
            "startup_timeout_ms": server.runtime.startup_timeout_ms,
            "tool_timeout_ms": server.runtime.tool_timeout_ms,
            "catalog_timeout_ms": server.runtime.catalog_timeout_ms,
            "timeout_ms": server.runtime.timeout_ms,
            "codemode": server.runtime.codemode,
            "protocol": server.runtime.protocol,
        }
    });
    serde_json::to_string(&value).map_err(|_| StoreError::Storage)
}

#[derive(Deserialize)]
struct SavedServer {
    id: String,
    source: String,
    enabled: bool,
    transport: String,
    local: Option<SavedLocal>,
    remote: Option<SavedRemote>,
    runtime: SavedRuntime,
}

#[derive(Deserialize)]
struct SavedLocal {
    command: String,
    args: Vec<String>,
    cwd: Option<String>,
    environment: BTreeMap<String, String>,
    inherit_environment: Vec<String>,
}

#[derive(Deserialize)]
struct SavedRemote {
    url: String,
    headers: BTreeMap<String, String>,
    environment_headers: BTreeMap<String, String>,
    bearer_token_env_var: Option<String>,
    oauth: Option<SavedOAuth>,
    oauth_disabled: bool,
}

#[derive(Deserialize)]
struct SavedOAuth {
    client_id: Option<String>,
    client_secret: Option<String>,
    callback_port: Option<u16>,
    callback_url: Option<String>,
    redirect_uri: Option<String>,
    scope: Option<String>,
    auth_server_metadata_url: Option<String>,
    scopes: Vec<String>,
}

#[derive(Deserialize)]
struct SavedRuntime {
    startup_timeout_ms: Option<u64>,
    tool_timeout_ms: Option<u64>,
    catalog_timeout_ms: Option<u64>,
    timeout_ms: Option<u64>,
    codemode: Option<bool>,
    protocol: Option<String>,
}

fn decode_server(payload: &str) -> Result<ParsedServer, StoreError> {
    let saved: SavedServer = serde_json::from_str(payload).map_err(|_| StoreError::Corrupt)?;
    let source = match saved.source.as_str() {
        "direct_local" => Source::DirectLocal,
        "direct_remote" => Source::DirectRemote,
        "claude_json" => Source::ClaudeJson,
        "codex_toml" => Source::CodexToml,
        "opencode_jsonc" => Source::OpenCodeJsonc,
        _ => return Err(StoreError::Corrupt),
    };
    let transport = match saved.transport.as_str() {
        "stdio" => Transport::Stdio,
        "streamable_http" => Transport::StreamableHttp,
        "legacy_sse" => Transport::LegacySse,
        _ => return Err(StoreError::Corrupt),
    };
    let local = saved.local.map(|value| linden_mcp_import::LocalConfig {
        command: value.command,
        args: value.args,
        cwd: value.cwd,
        environment: value.environment,
        inherit_environment: value.inherit_environment,
    });
    let remote = saved.remote.map(|value| linden_mcp_import::RemoteConfig {
        url: value.url,
        headers: value.headers,
        environment_headers: value.environment_headers,
        bearer_token_env_var: value.bearer_token_env_var,
        oauth: value.oauth.map(|oauth| linden_mcp_import::OAuthOptions {
            client_id: oauth.client_id,
            client_secret: oauth.client_secret,
            callback_port: oauth.callback_port,
            callback_url: oauth.callback_url,
            redirect_uri: oauth.redirect_uri,
            scope: oauth.scope,
            auth_server_metadata_url: oauth.auth_server_metadata_url,
            scopes: oauth.scopes,
        }),
        oauth_disabled: value.oauth_disabled,
    });
    if (transport.is_local() && (local.is_none() || remote.is_some()))
        || (!transport.is_local() && (remote.is_none() || local.is_some()))
    {
        return Err(StoreError::Corrupt);
    }
    Ok(ParsedServer {
        id: saved.id,
        source,
        enabled: saved.enabled,
        transport,
        local,
        remote,
        runtime: linden_mcp_import::RuntimeOptions {
            startup_timeout_ms: saved.runtime.startup_timeout_ms,
            tool_timeout_ms: saved.runtime.tool_timeout_ms,
            catalog_timeout_ms: saved.runtime.catalog_timeout_ms,
            timeout_ms: saved.runtime.timeout_ms,
            codemode: saved.runtime.codemode,
            protocol: saved.runtime.protocol,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use linden_mcp_import::{parse_import, ImportFormat, ImportOrigin};

    fn account(name: &str) -> ConfigScope {
        ConfigScope {
            profile_id: name.into(),
            destination: ConfigDestination::Account,
        }
    }

    fn imported(header_value: &str) -> ParsedImport {
        let input = json!({
            "mcp": {"servers": {"demo": {
                "type": "remote", "url": "https://example.invalid/mcp?fixture=hidden",
                "headers": {"X-Fixture-Secret": header_value},
                "oauth": {"client_id": "fixture-client"}
            }}}
        });
        parse_import(
            ImportFormat::OpenCodeJsonc,
            input.to_string().as_bytes(),
            ImportOrigin::Pasted,
        )
        .unwrap()
    }

    fn decision(name: &str, kind: DecisionKind) -> Vec<ImportDecision> {
        vec![ImportDecision {
            name: name.into(),
            kind,
        }]
    }

    #[cfg(unix)]
    #[test]
    fn restart_restores_only_the_explicit_account_and_keeps_secrets_out_of_service_rows() {
        let dir = tempfile::tempdir().unwrap();
        #[cfg(unix)]
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let path = dir.path().join("mcp.db");
        let scope = account("fixture-account");
        let parsed = imported("fixture-secret");
        let mut store = McpConfigStore::open(&path).unwrap();
        let report = store
            .commit(
                &scope,
                &parsed,
                &decision("demo", DecisionKind::Create),
                0,
                Platform::Desktop,
                |_| true,
            )
            .unwrap();
        assert_eq!(report.revision, 1);
        assert_eq!(report.entries[0].disposition, CommitDisposition::Created);
        let reference = store
            .service_reference(&scope, "demo", |_| true)
            .unwrap()
            .unwrap();
        assert_eq!(reference.config_ref.len(), 32);
        assert_eq!(reference.authorization_id.len(), 32);
        assert!(!reference.config_ref.contains("fixture-secret"));
        let (service_row, secret_payload): (String, String) = store
            .conn
            .query_row(
                "SELECT s.config_ref, c.payload_json FROM mcp_config_service s
                 JOIN mcp_config_secret c ON c.scope_key=s.scope_key AND c.secret_ref=s.config_ref",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(service_row, reference.config_ref);
        assert!(!service_row.contains("fixture-secret"));
        assert!(secret_payload.contains("fixture-secret"));
        drop(store);
        let store = McpConfigStore::open(&path).unwrap();
        let snapshot = store.snapshot(&scope, |_| true).unwrap();
        assert_eq!(snapshot.revision, 1);
        assert_eq!(
            snapshot.services["demo"].remote.as_ref().unwrap().headers["X-Fixture-Secret"],
            "fixture-secret"
        );
        assert!(store
            .snapshot(&account("other-account"), |_| true)
            .unwrap()
            .services
            .is_empty());
        #[cfg(unix)]
        {
            assert_eq!(fs::metadata(&path).unwrap().permissions().mode() & 0o077, 0);
            assert_eq!(
                fs::metadata(dir.path()).unwrap().permissions().mode() & 0o077,
                0
            );
        }
        let files: Vec<_> = fs::read_dir(dir.path()).unwrap().collect();
        assert_eq!(files.len(), 1);
    }

    #[cfg(unix)]
    #[test]
    fn concurrent_snapshots_keep_revision_and_secret_payload_consistent() {
        use std::sync::{Arc, Barrier};

        let dir = tempfile::tempdir().unwrap();
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let path = dir.path().join("mcp.db");
        let scope = account("fixture-account");
        let mut writer = McpConfigStore::open(&path).unwrap();
        writer
            .commit(
                &scope,
                &imported("1"),
                &decision("demo", DecisionKind::Create),
                0,
                Platform::Desktop,
                |_| true,
            )
            .unwrap();
        let reader = McpConfigStore::open(&path).unwrap();
        let barrier = Arc::new(Barrier::new(2));
        let writer_barrier = barrier.clone();
        let writer_scope = scope.clone();
        let handle = std::thread::spawn(move || {
            writer_barrier.wait();
            for revision in 2..=64 {
                writer
                    .commit(
                        &writer_scope,
                        &imported(&revision.to_string()),
                        &decision("demo", DecisionKind::Replace),
                        revision - 1,
                        Platform::Desktop,
                        |_| true,
                    )
                    .unwrap();
            }
        });
        barrier.wait();
        for _ in 0..256 {
            let snapshot = reader.snapshot(&scope, |_| true).unwrap();
            assert_eq!(
                snapshot.services["demo"].remote.as_ref().unwrap().headers["X-Fixture-Secret"],
                snapshot.revision.to_string()
            );
        }
        handle.join().unwrap();
        let final_snapshot = reader.snapshot(&scope, |_| true).unwrap();
        assert_eq!(final_snapshot.revision, 64);
    }

    #[cfg(unix)]
    #[test]
    fn stale_revision_and_revoked_destination_abort_without_writes() {
        let dir = tempfile::tempdir().unwrap();
        #[cfg(unix)]
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let path = dir.path().join("mcp.db");
        let scope = ConfigScope {
            profile_id: "owner".into(),
            destination: ConfigDestination::Project {
                project_id: "project-a".into(),
            },
        };
        let parsed = imported("fixture-a");
        let mut first = McpConfigStore::open(&path).unwrap();
        let mut second = McpConfigStore::open(&path).unwrap();
        assert_eq!(first.snapshot(&scope, |_| true).unwrap().revision, 0);
        second
            .commit(
                &scope,
                &parsed,
                &decision("demo", DecisionKind::Create),
                0,
                Platform::Desktop,
                |_| true,
            )
            .unwrap();
        assert!(matches!(
            first.commit(
                &scope,
                &imported("fixture-b"),
                &decision("demo", DecisionKind::Replace),
                0,
                Platform::Desktop,
                |_| true,
            ),
            Err(StoreError::Plan(PlanError::RevisionChanged))
        ));
        assert!(matches!(
            first.commit(
                &scope,
                &imported("fixture-b"),
                &decision("demo", DecisionKind::Replace),
                1,
                Platform::Desktop,
                |_| false,
            ),
            Err(StoreError::Unauthorized)
        ));
        let current = first.snapshot(&scope, |_| true).unwrap();
        assert_eq!(current.revision, 1);
        assert_eq!(
            current.services["demo"].remote.as_ref().unwrap().headers["X-Fixture-Secret"],
            "fixture-a"
        );
        assert!(matches!(
            first.snapshot(&scope, |_| false),
            Err(StoreError::Unauthorized)
        ));
    }

    #[test]
    fn replace_is_atomic_and_rotates_credential_and_oauth_identity() {
        let mut store = McpConfigStore::in_memory().unwrap();
        let scope = account("owner");
        store
            .commit(
                &scope,
                &imported("fixture-old"),
                &decision("demo", DecisionKind::Create),
                0,
                Platform::Desktop,
                |_| true,
            )
            .unwrap();
        let before = store
            .service_reference(&scope, "demo", |_| true)
            .unwrap()
            .unwrap();
        store
            .conn
            .execute_batch(
                "CREATE TRIGGER fixture_fail_replace BEFORE UPDATE ON mcp_config_service
                 BEGIN SELECT RAISE(ABORT, 'fixture-failure'); END;",
            )
            .unwrap();
        assert!(matches!(
            store.commit(
                &scope,
                &imported("fixture-new"),
                &decision("demo", DecisionKind::Replace),
                1,
                Platform::Desktop,
                |_| true,
            ),
            Err(StoreError::Storage)
        ));
        let after_failed = store
            .service_reference(&scope, "demo", |_| true)
            .unwrap()
            .unwrap();
        assert_eq!(after_failed.config_ref, before.config_ref);
        assert_eq!(after_failed.authorization_id, before.authorization_id);
        assert_eq!(store.snapshot(&scope, |_| true).unwrap().revision, 1);
        let secret_count: i64 = store
            .conn
            .query_row("SELECT count(*) FROM mcp_config_secret", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(secret_count, 1);
        store
            .conn
            .execute_batch("DROP TRIGGER fixture_fail_replace;")
            .unwrap();
        let report = store
            .commit(
                &scope,
                &imported("fixture-new"),
                &decision("demo", DecisionKind::Replace),
                1,
                Platform::Desktop,
                |_| true,
            )
            .unwrap();
        assert_eq!(report.revision, 2);
        assert_eq!(report.entries[0].disposition, CommitDisposition::Replaced);
        let after = store
            .service_reference(&scope, "demo", |_| true)
            .unwrap()
            .unwrap();
        assert_ne!(after.config_ref, before.config_ref);
        assert_ne!(after.authorization_id, before.authorization_id);
        let old_secret: i64 = store
            .conn
            .query_row(
                "SELECT count(*) FROM mcp_config_secret WHERE secret_ref=?1",
                [before.config_ref],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(old_secret, 0);
        assert_eq!(
            store.snapshot(&scope, |_| true).unwrap().services["demo"]
                .remote
                .as_ref()
                .unwrap()
                .headers["X-Fixture-Secret"],
            "fixture-new"
        );
    }

    #[test]
    fn management_changes_are_scoped_revisioned_and_delete_private_grant() {
        let mut store = McpConfigStore::in_memory().unwrap();
        let owner = account("owner");
        let other = account("other");
        store
            .commit(
                &owner,
                &imported("fixture-secret"),
                &decision("demo", DecisionKind::Create),
                0,
                Platform::Desktop,
                |_| true,
            )
            .unwrap();
        let reference = store
            .service_reference(&owner, "demo", |_| true)
            .unwrap()
            .unwrap();
        store
            .oauth_save(
                &owner,
                "demo",
                &reference.authorization_id,
                r#"{"fixture":"grant"}"#,
                &|_| true,
            )
            .unwrap();
        assert_eq!(
            store
                .set_enabled(&owner, "demo", true, 1, |_| true)
                .unwrap(),
            1
        );
        assert_eq!(
            store
                .set_enabled(&owner, "demo", false, 1, |_| true)
                .unwrap(),
            2
        );
        assert!(!store.snapshot(&owner, |_| true).unwrap().services["demo"].enabled);
        assert!(matches!(
            store.set_enabled(&owner, "demo", true, 1, |_| true),
            Err(StoreError::Plan(PlanError::RevisionChanged))
        ));
        assert!(matches!(
            store.set_enabled(&owner, "demo", true, 2, |_| false),
            Err(StoreError::Unauthorized)
        ));
        assert!(matches!(
            store.remove(&other, "demo", 0, |_| true),
            Err(StoreError::ServiceNotFound)
        ));
        assert_eq!(
            store
                .set_enabled(&owner, "demo", true, 2, |_| true)
                .unwrap(),
            3
        );
        let same_reference = store
            .service_reference(&owner, "demo", |_| true)
            .unwrap()
            .unwrap();
        assert_eq!(same_reference.config_ref, reference.config_ref);
        assert_eq!(same_reference.authorization_id, reference.authorization_id);
        assert!(store
            .oauth_payload(&owner, "demo", &reference.authorization_id, &|_| true)
            .unwrap()
            .is_some());
        assert!(matches!(
            store.remove(&owner, "demo", 2, |_| true),
            Err(StoreError::Plan(PlanError::RevisionChanged))
        ));
        assert_eq!(store.remove(&owner, "demo", 3, |_| true).unwrap(), 4);
        assert!(store
            .snapshot(&owner, |_| true)
            .unwrap()
            .services
            .is_empty());
        assert!(store
            .service_reference(&owner, "demo", |_| true)
            .unwrap()
            .is_none());
        assert!(matches!(
            store.oauth_payload(&owner, "demo", &reference.authorization_id, &|_| true),
            Err(StoreError::StaleAuthorization)
        ));
        for table in [
            "mcp_config_secret",
            "mcp_config_service",
            "mcp_oauth_credentials",
        ] {
            let count: i64 = store
                .conn
                .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                    row.get(0)
                })
                .unwrap();
            assert_eq!(count, 0, "{table} retained deleted service data");
        }
    }

    #[test]
    fn failed_remove_keeps_service_secret_grant_and_revision_together() {
        let mut store = McpConfigStore::in_memory().unwrap();
        let scope = account("owner");
        store
            .commit(
                &scope,
                &imported("fixture-secret"),
                &decision("demo", DecisionKind::Create),
                0,
                Platform::Desktop,
                |_| true,
            )
            .unwrap();
        let reference = store
            .service_reference(&scope, "demo", |_| true)
            .unwrap()
            .unwrap();
        store
            .oauth_save(
                &scope,
                "demo",
                &reference.authorization_id,
                r#"{"fixture":"grant"}"#,
                &|_| true,
            )
            .unwrap();
        store
            .conn
            .execute_batch(
                "CREATE TRIGGER fixture_block_delete BEFORE DELETE ON mcp_config_secret
                 BEGIN SELECT RAISE(ABORT, 'fixture-failure'); END;",
            )
            .unwrap();
        assert!(matches!(
            store.remove(&scope, "demo", 1, |_| true),
            Err(StoreError::Storage)
        ));
        assert_eq!(store.snapshot(&scope, |_| true).unwrap().revision, 1);
        assert!(store
            .snapshot(&scope, |_| true)
            .unwrap()
            .services
            .contains_key("demo"));
        assert!(store
            .oauth_payload(&scope, "demo", &reference.authorization_id, &|_| true)
            .unwrap()
            .is_some());
        store
            .conn
            .execute_batch("DROP TRIGGER fixture_block_delete")
            .unwrap();
        assert_eq!(store.remove(&scope, "demo", 1, |_| true).unwrap(), 2);
    }

    #[test]
    fn second_action_failure_rolls_back_entire_batch_and_skip_is_a_noop() {
        let mut store = McpConfigStore::in_memory().unwrap();
        let scope = account("owner");
        let parsed = parse_import(
            ImportFormat::ClaudeJson,
            br#"{"mcpServers":{"alpha":{"command":"fixture-runner"},"beta":{"command":"fixture-runner"}}}"#,
            ImportOrigin::Pasted,
        ).unwrap();
        store
            .conn
            .execute_batch(
                "CREATE TRIGGER fixture_fail_second BEFORE INSERT ON mcp_config_service
             WHEN NEW.service_id='beta' BEGIN SELECT RAISE(ABORT, 'fixture-failure'); END;",
            )
            .unwrap();
        let decisions = vec![
            ImportDecision {
                name: "alpha".into(),
                kind: DecisionKind::Create,
            },
            ImportDecision {
                name: "beta".into(),
                kind: DecisionKind::Create,
            },
        ];
        assert!(matches!(
            store.commit(&scope, &parsed, &decisions, 0, Platform::Desktop, |_| true),
            Err(StoreError::Storage)
        ));
        assert_eq!(store.snapshot(&scope, |_| true).unwrap().revision, 0);
        for table in [
            "mcp_config_scope",
            "mcp_config_secret",
            "mcp_config_service",
        ] {
            let sql = format!("SELECT count(*) FROM {table}");
            let count: i64 = store.conn.query_row(&sql, [], |row| row.get(0)).unwrap();
            assert_eq!(count, 0);
        }
        store
            .conn
            .execute_batch("DROP TRIGGER fixture_fail_second;")
            .unwrap();
        let skipped = vec![
            ImportDecision {
                name: "alpha".into(),
                kind: DecisionKind::Skip,
            },
            ImportDecision {
                name: "beta".into(),
                kind: DecisionKind::Skip,
            },
        ];
        let report = store
            .commit(&scope, &parsed, &skipped, 0, Platform::Desktop, |_| true)
            .unwrap();
        assert_eq!(report.revision, 0);
        assert_eq!(report.entries.len(), 2);
        assert!(report
            .entries
            .iter()
            .all(|entry| entry.disposition == CommitDisposition::Skipped));
    }

    #[cfg(unix)]
    #[test]
    fn read_only_revision_probe_is_scoped_and_detects_replaced_or_missing_store() {
        let dir = tempfile::tempdir().unwrap();
        fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let path = dir.path().join("mcp.db");
        let owner = account("owner");
        let other = account("other");
        assert!(McpConfigStore::revision_at(&path, &owner).is_err());
        assert!(!path.exists());

        let mut store = McpConfigStore::open(&path).unwrap();
        let parsed = imported("fixture-only");
        for scope in [&owner, &other] {
            store
                .commit(
                    scope,
                    &parsed,
                    &decision("demo", DecisionKind::Create),
                    0,
                    Platform::Desktop,
                    |_| true,
                )
                .unwrap();
        }
        let first = McpConfigStore::revision_at(&path, &owner).unwrap();
        assert_eq!(first.revision, 1);
        store
            .set_enabled(&other, "demo", false, 1, |_| true)
            .unwrap();
        assert_eq!(McpConfigStore::revision_at(&path, &owner).unwrap(), first);
        store
            .set_enabled(&owner, "demo", false, 1, |_| true)
            .unwrap();
        assert_ne!(McpConfigStore::revision_at(&path, &owner).unwrap(), first);
        drop(store);

        fs::rename(&path, dir.path().join("old.db")).unwrap();
        let mut replacement = McpConfigStore::open(&path).unwrap();
        replacement
            .commit(
                &owner,
                &parsed,
                &decision("demo", DecisionKind::Create),
                0,
                Platform::Desktop,
                |_| true,
            )
            .unwrap();
        assert_eq!(
            McpConfigStore::revision_at(&path, &owner).unwrap().revision,
            1
        );
        assert_ne!(McpConfigStore::revision_at(&path, &owner).unwrap(), first);
        drop(replacement);
        fs::remove_file(&path).unwrap();
        assert!(McpConfigStore::revision_at(&path, &owner).is_err());
        assert!(!path.exists());
    }

    #[cfg(unix)]
    #[test]
    fn resolved_private_parent_is_stable_after_original_symlink_changes() {
        let dir = tempfile::tempdir().unwrap();
        let private = dir.path().join("private");
        let alternate = dir.path().join("alternate");
        fs::create_dir(&private).unwrap();
        fs::create_dir(&alternate).unwrap();
        fs::set_permissions(&private, fs::Permissions::from_mode(0o700)).unwrap();
        fs::set_permissions(&alternate, fs::Permissions::from_mode(0o700)).unwrap();
        let alias = dir.path().join("alias");
        std::os::unix::fs::symlink(&private, &alias).unwrap();

        let resolved = prepare_private_path(&alias.join("mcp.db")).unwrap();
        assert_eq!(resolved, private.join("mcp.db"));
        fs::remove_file(&alias).unwrap();
        std::os::unix::fs::symlink(&alternate, &alias).unwrap();

        let store = McpConfigStore::open(&resolved).unwrap();
        assert_eq!(
            store
                .snapshot(&account("fixture"), |_| true)
                .unwrap()
                .revision,
            0
        );
        assert!(private.join("mcp.db").exists());
        assert!(!alternate.join("mcp.db").exists());
    }

    #[cfg(unix)]
    #[test]
    fn open_rejects_shared_parent_or_database_and_symlink() {
        let dir = tempfile::tempdir().unwrap();
        let shared = dir.path().join("shared");
        fs::create_dir(&shared).unwrap();
        fs::set_permissions(&shared, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(matches!(
            McpConfigStore::open(shared.join("mcp.db")),
            Err(StoreError::InsecurePath)
        ));
        let db = dir.path().join("mcp.db");
        fs::write(&db, []).unwrap();
        fs::set_permissions(&db, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(matches!(
            McpConfigStore::open(&db),
            Err(StoreError::InsecurePath)
        ));
        fs::set_permissions(&db, fs::Permissions::from_mode(0o600)).unwrap();
        let link = dir.path().join("linked.db");
        std::os::unix::fs::symlink(&db, &link).unwrap();
        assert!(matches!(
            McpConfigStore::open(&link),
            Err(StoreError::InsecurePath)
        ));
    }
}
