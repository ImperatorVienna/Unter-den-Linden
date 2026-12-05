use std::sync::{
    atomic::{AtomicBool, Ordering},
    mpsc, Arc, Mutex,
};

use linden_mcp_config::{
    store::{ConfigDestination, ConfigScope, McpConfigStore, StoreError},
    PersistedOAuthCredentials,
};
use linden_mcp_import::{
    parse_import, DecisionKind, ImportDecision, ImportFormat, ImportOrigin, Platform,
};
use rmcp::transport::auth::{AuthError, CredentialStore, StoredCredentials};
use serde_json::json;

fn account(id: &str) -> ConfigScope {
    ConfigScope {
        profile_id: id.into(),
        destination: ConfigDestination::Account,
    }
}

fn parsed() -> linden_mcp_import::ParsedImport {
    parse_import(
        ImportFormat::ClaudeJson,
        br#"{"mcpServers":{"demo":{"type":"http","url":"http://127.0.0.1:47650/mcp"}}}"#,
        ImportOrigin::Pasted,
    )
    .unwrap()
}

fn commit(store: &mut McpConfigStore, scope: &ConfigScope, decision: DecisionKind, revision: u64) {
    store
        .commit(
            scope,
            &parsed(),
            &[ImportDecision {
                name: "demo".into(),
                kind: decision,
            }],
            revision,
            Platform::Chat,
            |_| true,
        )
        .unwrap();
}

fn credentials(access: &str, refresh: &str, received_at: u64) -> StoredCredentials {
    serde_json::from_value(json!({
        "client_id": "fixture-client",
        "token_response": {
            "access_token": access,
            "token_type": "bearer",
            "refresh_token": refresh
        },
        "granted_scopes": ["fixture-read"],
        "token_received_at": received_at,
        "issuer": "http://127.0.0.1:47650"
    }))
    .unwrap()
}

fn token_json(value: &StoredCredentials) -> serde_json::Value {
    serde_json::to_value(value).unwrap()
}

fn bound(store: Arc<Mutex<McpConfigStore>>, scope: ConfigScope) -> PersistedOAuthCredentials {
    PersistedOAuthCredentials::bind(store, scope, "demo", |_| true).unwrap()
}

fn approval_write_id(store: &Arc<Mutex<McpConfigStore>>, scope: &ConfigScope) -> Option<String> {
    let store = store.lock().unwrap();
    let reference = store.service_reference(scope, "demo", |_| true).unwrap()?;
    store
        .oauth_approval_write_id(scope, "demo", &reference.authorization_id, &|_| true)
        .unwrap()
}

fn failed<T>(result: Result<T, AuthError>) {
    assert!(matches!(result, Err(AuthError::CredentialStoreError(_))));
}

#[cfg(unix)]
#[tokio::test]
async fn credentials_survive_restart_only_for_same_scope_and_private_file() {
    use std::{fs, os::unix::fs::PermissionsExt};

    let dir = tempfile::tempdir().unwrap();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let path = dir.path().join("mcp.db");
    let account_a = account("a");
    let account_b = account("b");
    let mut first = McpConfigStore::open(&path).unwrap();
    commit(&mut first, &account_a, DecisionKind::Create, 0);
    commit(&mut first, &account_b, DecisionKind::Create, 0);
    let first = Arc::new(Mutex::new(first));
    let a = bound(first.clone(), account_a.clone());
    let old = credentials("fixture-access-a", "fixture-refresh-a", 100);
    a.save(old.clone()).await.unwrap();
    let first_write_id = approval_write_id(&first, &account_a).unwrap();
    assert_eq!(
        token_json(&a.load().await.unwrap().unwrap()),
        token_json(&old)
    );
    drop(a);
    drop(first);

    let reopened = Arc::new(Mutex::new(McpConfigStore::open(&path).unwrap()));
    let a = bound(reopened.clone(), account_a.clone());
    let b = bound(reopened.clone(), account_b);
    assert_eq!(
        approval_write_id(&reopened, &account_a),
        Some(first_write_id.clone())
    );
    assert_eq!(
        token_json(&a.load().await.unwrap().unwrap()),
        token_json(&old)
    );
    assert!(b.load().await.unwrap().is_none());
    b.save(credentials("fixture-access-b", "fixture-refresh-b", 200))
        .await
        .unwrap();
    assert_eq!(
        token_json(&a.load().await.unwrap().unwrap()),
        token_json(&old)
    );
    assert_eq!(fs::metadata(&path).unwrap().permissions().mode() & 0o077, 0);
    assert_eq!(
        fs::metadata(dir.path()).unwrap().permissions().mode() & 0o077,
        0
    );
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    // Reauthorization, and conservatively also a token refresh, changes the
    // opaque grant generation used by persisted MCP approvals.
    a.save(credentials(
        "fixture-new-access-a",
        "fixture-new-refresh-a",
        300,
    ))
    .await
    .unwrap();
    assert_ne!(
        approval_write_id(&reopened, &account_a),
        Some(first_write_id)
    );
}

#[tokio::test]
async fn replacement_removes_old_grant_and_old_handle_cannot_read_save_or_clear() {
    let scope = account("owner");
    let mut store = McpConfigStore::in_memory().unwrap();
    commit(&mut store, &scope, DecisionKind::Create, 0);
    let store = Arc::new(Mutex::new(store));
    let old = bound(store.clone(), scope.clone());
    old.save(credentials("fixture-old", "fixture-refresh-old", 1))
        .await
        .unwrap();
    store
        .lock()
        .unwrap()
        .commit(
            &scope,
            &parsed(),
            &[ImportDecision {
                name: "demo".into(),
                kind: DecisionKind::Replace,
            }],
            1,
            Platform::Chat,
            |_| true,
        )
        .unwrap();
    failed(old.load().await);
    failed(
        old.save(credentials("fixture-stale", "fixture-stale-refresh", 2))
            .await,
    );
    failed(old.clear().await);
    let new = bound(store, scope);
    assert!(new.load().await.unwrap().is_none());
    new.save(credentials("fixture-new", "fixture-new-refresh", 3))
        .await
        .unwrap();
    assert_eq!(
        token_json(&new.load().await.unwrap().unwrap()),
        token_json(&credentials("fixture-new", "fixture-new-refresh", 3))
    );
}

#[tokio::test]
async fn definitive_refresh_rejection_is_compare_and_clear() {
    let scope = account("owner");
    let mut store = McpConfigStore::in_memory().unwrap();
    commit(&mut store, &scope, DecisionKind::Create, 0);
    let handle = bound(Arc::new(Mutex::new(store)), scope);
    let presented = credentials("fixture-old", "fixture-refresh-old", 1);
    let newer = credentials("fixture-new", "fixture-refresh-new", 2);
    handle.save(presented.clone()).await.unwrap();
    handle.save(newer.clone()).await.unwrap();
    handle.on_refresh_token_rejected(&presented).await.unwrap();
    assert_eq!(
        token_json(&handle.load().await.unwrap().unwrap()),
        token_json(&newer)
    );
    handle.on_refresh_token_rejected(&newer).await.unwrap();
    assert!(handle.load().await.unwrap().is_none());
}

#[tokio::test]
async fn live_authorization_revocation_blocks_all_credential_operations() {
    let scope = account("owner");
    let mut store = McpConfigStore::in_memory().unwrap();
    commit(&mut store, &scope, DecisionKind::Create, 0);
    let live = Arc::new(AtomicBool::new(true));
    let gate = live.clone();
    let handle = PersistedOAuthCredentials::bind(
        Arc::new(Mutex::new(store)),
        scope.clone(),
        "demo",
        move |candidate| candidate.profile_id == "owner" && gate.load(Ordering::SeqCst),
    )
    .unwrap();
    let fixture = credentials("fixture-access", "fixture-refresh", 1);
    handle.save(fixture.clone()).await.unwrap();
    live.store(false, Ordering::SeqCst);
    failed(handle.load().await);
    failed(handle.save(fixture.clone()).await);
    failed(handle.clear().await);
    failed(handle.on_refresh_token_rejected(&fixture).await);
    assert!(matches!(
        PersistedOAuthCredentials::bind(
            Arc::new(Mutex::new(McpConfigStore::in_memory().unwrap())),
            scope,
            "demo",
            |_| false
        ),
        Err(StoreError::Unauthorized)
    ));
}

#[cfg(unix)]
#[tokio::test]
async fn version_one_configuration_database_migrates_without_losing_services() {
    use std::{fs, os::unix::fs::PermissionsExt};

    let dir = tempfile::tempdir().unwrap();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let path = dir.path().join("mcp.db");
    let scope = account("owner");
    let mut current = McpConfigStore::open(&path).unwrap();
    commit(&mut current, &scope, DecisionKind::Create, 0);
    drop(current);
    let prior = rusqlite::Connection::open(&path).unwrap();
    prior
        .execute_batch("DROP TABLE mcp_oauth_credentials; PRAGMA user_version=1;")
        .unwrap();
    drop(prior);
    let migrated = McpConfigStore::open(&path).unwrap();
    assert_eq!(migrated.snapshot(&scope, |_| true).unwrap().revision, 1);
    let handle = bound(Arc::new(Mutex::new(migrated)), scope);
    handle
        .save(credentials("fixture-access", "fixture-refresh", 7))
        .await
        .unwrap();
    assert!(handle.load().await.unwrap().is_some());
}

#[tokio::test]
async fn project_destination_isolated_within_same_account() {
    let a = ConfigScope {
        profile_id: "owner".into(),
        destination: ConfigDestination::Project {
            project_id: "project-a".into(),
        },
    };
    let b = ConfigScope {
        profile_id: "owner".into(),
        destination: ConfigDestination::Project {
            project_id: "project-b".into(),
        },
    };
    let mut store = McpConfigStore::in_memory().unwrap();
    commit(&mut store, &a, DecisionKind::Create, 0);
    commit(&mut store, &b, DecisionKind::Create, 0);
    let store = Arc::new(Mutex::new(store));
    let handle_a = bound(store.clone(), a);
    let handle_b = bound(store, b);
    handle_a
        .save(credentials("fixture-a", "fixture-refresh-a", 1))
        .await
        .unwrap();
    assert!(handle_b.load().await.unwrap().is_none());
    assert!(matches!(
        PersistedOAuthCredentials::bind(
            Arc::new(Mutex::new(McpConfigStore::in_memory().unwrap())),
            account("unknown"),
            "missing",
            |_| true
        ),
        Err(StoreError::StaleAuthorization)
    ));
}

#[tokio::test]
async fn refresh_guard_coordinates_separate_bindings_without_blocking_other_scopes_or_replacements()
{
    let owner = account("owner");
    let other = account("other");
    let mut store = McpConfigStore::in_memory().unwrap();
    commit(&mut store, &owner, DecisionKind::Create, 0);
    commit(&mut store, &other, DecisionKind::Create, 0);
    let store = Arc::new(Mutex::new(store));
    let first = bound(store.clone(), owner.clone());
    let second = bound(store.clone(), owner.clone());
    let independent = bound(store.clone(), other);

    let guard = first.acquire_refresh_guard().await.unwrap().unwrap();
    tokio::select! {
        biased;
        result = second.acquire_refresh_guard() => {
            drop(result.unwrap().unwrap());
            panic!("separate bindings refreshed the same grant concurrently");
        }
        _ = tokio::task::yield_now() => {}
    }
    tokio::select! {
        biased;
        result = independent.acquire_refresh_guard() => drop(result.unwrap().unwrap()),
        _ = tokio::task::yield_now() => panic!("another scope waited on the owner's refresh"),
    }
    // A provider wait must not hold the SQLite connection lock.
    assert!(first.load().await.unwrap().is_none());
    drop(guard);
    drop(second.acquire_refresh_guard().await.unwrap().unwrap());

    let old_guard = first.acquire_refresh_guard().await.unwrap().unwrap();
    commit(&mut store.lock().unwrap(), &owner, DecisionKind::Replace, 1);
    let replacement = bound(store, owner);
    tokio::select! {
        biased;
        result = replacement.acquire_refresh_guard() => drop(result.unwrap().unwrap()),
        _ = tokio::task::yield_now() => panic!("replacement waited on the old authorization"),
    }
    drop(old_guard);
}

#[cfg(unix)]
#[tokio::test]
async fn refresh_guard_coordinates_connections_to_one_database_but_not_a_copied_database() {
    use std::{fs, os::unix::fs::PermissionsExt};

    let dir = tempfile::tempdir().unwrap();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let path = dir.path().join("mcp.db");
    let copied_path = dir.path().join("mcp-copy.db");
    let scope = account("owner");
    let mut writer = McpConfigStore::open(&path).unwrap();
    commit(&mut writer, &scope, DecisionKind::Create, 0);
    drop(writer);
    // The copied file has the same authorization ID, but is a distinct store.
    fs::copy(&path, &copied_path).unwrap();
    let first = bound(
        Arc::new(Mutex::new(McpConfigStore::open(&path).unwrap())),
        scope.clone(),
    );
    let same_file = bound(
        Arc::new(Mutex::new(McpConfigStore::open(&path).unwrap())),
        scope.clone(),
    );
    let copied_file = bound(
        Arc::new(Mutex::new(McpConfigStore::open(&copied_path).unwrap())),
        scope,
    );

    let guard = first.acquire_refresh_guard().await.unwrap().unwrap();
    tokio::select! {
        biased;
        result = same_file.acquire_refresh_guard() => {
            drop(result.unwrap().unwrap());
            panic!("separate connections refreshed the same grant concurrently");
        }
        _ = tokio::task::yield_now() => {}
    }
    tokio::select! {
        biased;
        result = copied_file.acquire_refresh_guard() => drop(result.unwrap().unwrap()),
        _ = tokio::task::yield_now() => panic!("a distinct database waited on the first grant"),
    }
    // A provider wait does not hold either SQLite connection's mutex.
    assert!(same_file.load().await.unwrap().is_none());
    drop(guard);
    drop(same_file.acquire_refresh_guard().await.unwrap().unwrap());
}

#[tokio::test]
async fn refresh_guard_coordinates_clones_without_locking_database_for_network_wait() {
    let scope = account("owner");
    let mut store = McpConfigStore::in_memory().unwrap();
    commit(&mut store, &scope, DecisionKind::Create, 0);
    let handle = bound(Arc::new(Mutex::new(store)), scope);
    let clone = handle.clone();
    let guard = handle.acquire_refresh_guard().await.unwrap().unwrap();
    let task = tokio::spawn(async move {
        let other_guard = clone.acquire_refresh_guard().await.unwrap().unwrap();
        drop(other_guard);
    });
    tokio::task::yield_now().await;
    assert!(!task.is_finished());
    assert!(handle.load().await.unwrap().is_none());
    drop(guard);
    task.await.unwrap();
}

#[tokio::test]
async fn abandoned_attempt_rolls_back_latest_clone_refresh_and_blocks_late_save() {
    let scope = account("owner");
    let mut store = McpConfigStore::in_memory().unwrap();
    commit(&mut store, &scope, DecisionKind::Create, 0);
    let store = Arc::new(Mutex::new(store));
    let live = Arc::new(AtomicBool::new(true));
    let gate = live.clone();
    let attempt =
        PersistedOAuthCredentials::bind(store.clone(), scope.clone(), "demo", move |candidate| {
            candidate.profile_id == "owner" && gate.load(Ordering::SeqCst)
        })
        .unwrap();
    let refresh = attempt.clone();
    attempt
        .save(credentials("fixture-initial", "fixture-refresh", 1))
        .await
        .unwrap();
    refresh
        .save(credentials("fixture-refreshed", "fixture-refresh-2", 2))
        .await
        .unwrap();
    live.store(false, Ordering::SeqCst);
    assert!(attempt.retire_and_rollback_for_scope(&scope).unwrap());
    failed(
        refresh
            .save(credentials("fixture-late", "fixture-refresh-3", 3))
            .await,
    );
    let fresh = bound(store, scope);
    assert!(fresh.load().await.unwrap().is_none());
    fresh
        .save(credentials("fixture-new-handle", "fixture-new-refresh", 4))
        .await
        .unwrap();
    assert_eq!(
        token_json(&fresh.load().await.unwrap().unwrap()),
        token_json(&credentials("fixture-new-handle", "fixture-new-refresh", 4))
    );
}

#[tokio::test]
async fn abandoned_attempt_preserves_an_independent_newer_payload_and_scope() {
    let owner = account("owner");
    let other = account("other");
    let mut store = McpConfigStore::in_memory().unwrap();
    commit(&mut store, &owner, DecisionKind::Create, 0);
    commit(&mut store, &other, DecisionKind::Create, 0);
    let store = Arc::new(Mutex::new(store));
    let attempt = bound(store.clone(), owner.clone());
    let newer = bound(store.clone(), owner.clone());
    let other_handle = bound(store, other.clone());
    attempt
        .save(credentials("fixture-attempt", "fixture-refresh", 1))
        .await
        .unwrap();
    newer
        .save(credentials("fixture-newer", "fixture-newer-refresh", 2))
        .await
        .unwrap();
    other_handle
        .save(credentials("fixture-other", "fixture-other-refresh", 3))
        .await
        .unwrap();
    assert!(!attempt.retire_and_rollback_for_scope(&owner).unwrap());
    assert_eq!(
        token_json(&newer.load().await.unwrap().unwrap()),
        token_json(&credentials("fixture-newer", "fixture-newer-refresh", 2))
    );
    assert_eq!(
        token_json(&other_handle.load().await.unwrap().unwrap()),
        token_json(&credentials("fixture-other", "fixture-other-refresh", 3))
    );
    assert!(attempt.retire_and_rollback_for_scope(&other).is_err());
}

#[tokio::test]
async fn retired_handle_cannot_touch_a_newer_independent_write_even_with_identical_payload() {
    for identical in [false, true] {
        let scope = account("owner");
        let mut store = McpConfigStore::in_memory().unwrap();
        commit(&mut store, &scope, DecisionKind::Create, 0);
        let store = Arc::new(Mutex::new(store));
        let old = bound(store.clone(), scope.clone());
        let newer = bound(store, scope.clone());
        let previous = credentials("fixture-previous", "fixture-refresh", 1);
        let replacement = if identical {
            previous.clone()
        } else {
            credentials("fixture-newer", "fixture-new-refresh", 2)
        };
        old.save(previous.clone()).await.unwrap();
        newer.save(replacement.clone()).await.unwrap();

        // A payload-only rollback would erase the newer identical write.
        assert!(!old.retire_and_rollback_for_scope(&scope).unwrap());
        failed(old.load().await);
        failed(old.clear().await);
        failed(old.on_refresh_token_rejected(&previous).await);
        failed(old.acquire_refresh_guard().await);
        assert_eq!(
            token_json(&newer.load().await.unwrap().unwrap()),
            token_json(&replacement)
        );

        // The independently bound handle remains fully usable.
        drop(newer.acquire_refresh_guard().await.unwrap().unwrap());
        newer.clear().await.unwrap();
        assert!(newer.load().await.unwrap().is_none());
        newer.save(replacement.clone()).await.unwrap();
        assert_eq!(
            token_json(&newer.load().await.unwrap().unwrap()),
            token_json(&replacement)
        );
        failed(old.clear().await);
        failed(old.on_refresh_token_rejected(&replacement).await);
        assert_eq!(
            token_json(&newer.load().await.unwrap().unwrap()),
            token_json(&replacement)
        );
    }
}

#[tokio::test]
async fn retirement_during_a_pending_refresh_guard_rejects_the_waiter() {
    let scope = account("owner");
    let mut store = McpConfigStore::in_memory().unwrap();
    commit(&mut store, &scope, DecisionKind::Create, 0);
    let store = Arc::new(Mutex::new(store));
    let old = bound(store.clone(), scope.clone());
    let newer = bound(store, scope.clone());
    let held = newer.acquire_refresh_guard().await.unwrap().unwrap();
    let waiting = old.clone();
    let task = tokio::spawn(async move { waiting.acquire_refresh_guard().await });
    tokio::task::yield_now().await;
    assert!(!task.is_finished());
    assert!(!old.retire_and_rollback_for_scope(&scope).unwrap());
    drop(held);
    failed(task.await.unwrap());
    drop(newer.acquire_refresh_guard().await.unwrap().unwrap());
}

#[tokio::test]
async fn retirement_serializes_with_an_in_flight_save() {
    use std::time::Duration;

    let scope = account("owner");
    let mut store = McpConfigStore::in_memory().unwrap();
    commit(&mut store, &scope, DecisionKind::Create, 0);
    let store = Arc::new(Mutex::new(store));
    let pause = Arc::new(AtomicBool::new(false));
    let (entered_tx, entered_rx) = mpsc::channel();
    let (resume_tx, resume_rx) = mpsc::channel();
    let resume_rx = Arc::new(Mutex::new(resume_rx));
    let pause_callback = pause.clone();
    let resume_callback = resume_rx.clone();
    let attempt =
        PersistedOAuthCredentials::bind(store.clone(), scope.clone(), "demo", move |candidate| {
            if pause_callback.swap(false, Ordering::SeqCst) {
                entered_tx.send(()).unwrap();
                resume_callback
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap();
            }
            candidate.profile_id == "owner"
        })
        .unwrap();
    let pending = attempt.clone();
    let fixture = credentials("fixture-in-flight", "fixture-refresh", 1);
    pause.store(true, Ordering::SeqCst);
    let writer = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(pending.save(fixture))
    });
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

    let retiring = attempt.clone();
    let retirement_scope = scope.clone();
    let (started_tx, started_rx) = mpsc::channel();
    let retire = std::thread::spawn(move || {
        started_tx.send(()).unwrap();
        retiring.retire_and_rollback_for_scope(&retirement_scope)
    });
    started_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    resume_tx.send(()).unwrap();
    writer.join().unwrap().unwrap();
    assert!(retire.join().unwrap().unwrap());

    failed(attempt.load().await);
    let fresh = bound(store, scope);
    assert!(fresh.load().await.unwrap().is_none());
    fresh
        .save(credentials("fixture-after-retire", "fixture-refresh-2", 2))
        .await
        .unwrap();
    failed(attempt.clear().await);
    assert_eq!(
        token_json(&fresh.load().await.unwrap().unwrap()),
        token_json(&credentials("fixture-after-retire", "fixture-refresh-2", 2))
    );
}

#[cfg(unix)]
#[tokio::test]
async fn version_two_oauth_credentials_migrate_without_losing_the_grant() {
    use std::{fs, os::unix::fs::PermissionsExt};

    let dir = tempfile::tempdir().unwrap();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let path = dir.path().join("mcp.db");
    let scope = account("owner");
    let mut first = McpConfigStore::open(&path).unwrap();
    commit(&mut first, &scope, DecisionKind::Create, 0);
    let store = Arc::new(Mutex::new(first));
    let handle = bound(store.clone(), scope.clone());
    let original = credentials("fixture-migrated", "fixture-refresh", 1);
    handle.save(original.clone()).await.unwrap();
    drop(handle);
    drop(store);

    let legacy = rusqlite::Connection::open(&path).unwrap();
    legacy
        .execute_batch(
            "BEGIN IMMEDIATE;
             CREATE TABLE mcp_oauth_credentials_v2 (
               scope_key TEXT NOT NULL,
               service_id TEXT NOT NULL,
               authorization_id TEXT NOT NULL,
               payload_json TEXT NOT NULL,
               PRIMARY KEY(scope_key, service_id),
               FOREIGN KEY(scope_key, service_id)
                 REFERENCES mcp_config_service(scope_key, service_id) ON DELETE CASCADE
             );
             INSERT INTO mcp_oauth_credentials_v2
               (scope_key, service_id, authorization_id, payload_json)
               SELECT scope_key, service_id, authorization_id, payload_json
               FROM mcp_oauth_credentials;
             DROP TABLE mcp_oauth_credentials;
             ALTER TABLE mcp_oauth_credentials_v2 RENAME TO mcp_oauth_credentials;
             PRAGMA user_version=2;
             COMMIT;",
        )
        .unwrap();
    drop(legacy);

    let reopened = Arc::new(Mutex::new(McpConfigStore::open(&path).unwrap()));
    let migrated = bound(reopened.clone(), scope.clone());
    let migrated_write_id = approval_write_id(&reopened, &scope).unwrap();
    assert!(!migrated_write_id.is_empty());
    assert_eq!(
        token_json(&migrated.load().await.unwrap().unwrap()),
        token_json(&original)
    );
    migrated.save(original.clone()).await.unwrap();
    assert_ne!(
        approval_write_id(&reopened, &scope),
        Some(migrated_write_id)
    );
    assert_eq!(
        token_json(&migrated.load().await.unwrap().unwrap()),
        token_json(&original)
    );
    let version: i64 = rusqlite::Connection::open(&path)
        .unwrap()
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, 3);
}

#[tokio::test]
async fn active_old_handle_cannot_reject_a_newer_identical_write() {
    let scope = account("owner");
    let mut store = McpConfigStore::in_memory().unwrap();
    commit(&mut store, &scope, DecisionKind::Create, 0);
    let store = Arc::new(Mutex::new(store));
    let old = bound(store.clone(), scope.clone());
    let newer = bound(store, scope);
    let same = credentials("fixture-identical", "fixture-refresh", 1);

    old.save(same.clone()).await.unwrap();
    newer.save(same.clone()).await.unwrap();
    old.on_refresh_token_rejected(&same).await.unwrap();
    assert_eq!(
        token_json(&newer.load().await.unwrap().unwrap()),
        token_json(&same)
    );
    newer.on_refresh_token_rejected(&same).await.unwrap();
    assert!(newer.load().await.unwrap().is_none());
}

#[tokio::test]
async fn active_old_handle_cannot_clear_a_newer_identical_write_after_loading() {
    let scope = account("owner");
    let mut store = McpConfigStore::in_memory().unwrap();
    commit(&mut store, &scope, DecisionKind::Create, 0);
    let store = Arc::new(Mutex::new(store));
    let seed = bound(store.clone(), scope.clone());
    let old = bound(store.clone(), scope.clone());
    let newer = bound(store, scope);
    let same = credentials("fixture-identical", "fixture-refresh", 1);

    seed.save(same.clone()).await.unwrap();
    assert_eq!(
        token_json(&old.load().await.unwrap().unwrap()),
        token_json(&same)
    );
    newer.save(same.clone()).await.unwrap();
    old.clear().await.unwrap();
    assert_eq!(
        token_json(&newer.load().await.unwrap().unwrap()),
        token_json(&same)
    );
    newer.clear().await.unwrap();
    assert!(newer.load().await.unwrap().is_none());
}

#[tokio::test]
async fn unobserved_handle_does_not_clear_an_independent_grant() {
    let scope = account("owner");
    let mut store = McpConfigStore::in_memory().unwrap();
    commit(&mut store, &scope, DecisionKind::Create, 0);
    let store = Arc::new(Mutex::new(store));
    let unobserved = bound(store.clone(), scope.clone());
    let owner = bound(store, scope);
    let fixture = credentials("fixture-independent", "fixture-refresh", 1);

    owner.save(fixture.clone()).await.unwrap();
    unobserved
        .on_refresh_token_rejected(&fixture)
        .await
        .unwrap();
    unobserved.clear().await.unwrap();
    assert_eq!(
        token_json(&owner.load().await.unwrap().unwrap()),
        token_json(&fixture)
    );
}

#[tokio::test]
async fn observing_two_identical_writes_keeps_rejection_and_clear_conservative() {
    let scope = account("owner");
    let mut store = McpConfigStore::in_memory().unwrap();
    commit(&mut store, &scope, DecisionKind::Create, 0);
    let store = Arc::new(Mutex::new(store));
    let old = bound(store.clone(), scope.clone());
    let newer = bound(store, scope);
    let fixture = credentials("fixture-identical", "fixture-refresh", 1);

    old.save(fixture.clone()).await.unwrap();
    newer.save(fixture.clone()).await.unwrap();
    assert_eq!(
        token_json(&old.load().await.unwrap().unwrap()),
        token_json(&fixture)
    );
    old.on_refresh_token_rejected(&fixture).await.unwrap();
    old.clear().await.unwrap();
    assert_eq!(
        token_json(&newer.load().await.unwrap().unwrap()),
        token_json(&fixture)
    );
}
