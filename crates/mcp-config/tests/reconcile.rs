use std::{
    collections::{BTreeMap, HashSet},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
};

use linden_mcp_config::{
    store::{ConfigDestination, ConfigScope, McpConfigStore},
    AttachOutcome, ReconcileError, ScopedMcpRuntime,
};
use linden_mcp_import::{
    parse_import, DecisionKind, ImportDecision, ImportFormat, ImportOrigin, Platform,
};
use linden_mcp_runtime::{ConnectionState, McpRuntime, RuntimeError};
use rmcp::{
    model::{ListToolsResult, ServerCapabilities, ServerConfig, Tool},
    service::{RequestContext, RoleServer},
    transport::streamable_http_server::{
        session::local::LocalSessionManager, StreamableHttpServerConfig, StreamableHttpService,
    },
    ServerHandler,
};
use serde_json::{json, Value};

#[derive(Default)]
struct FixtureGate {
    wait_once: AtomicBool,
    started: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}

#[derive(Clone)]
struct MockServer {
    tool: String,
    gate: Option<Arc<FixtureGate>>,
}

impl ServerHandler for MockServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        _request: Option<rmcp::model::PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        if let Some(gate) = &self.gate {
            if gate.wait_once.swap(false, Ordering::SeqCst) {
                gate.started.notify_one();
                gate.resume.notified().await;
            }
        }
        Ok(ListToolsResult::with_all_items(vec![Tool::new(
            self.tool.clone(),
            "Local fixture",
            Arc::new(Default::default()),
        )]))
    }
}

async fn fixture(
    tool: &str,
    gate: Option<Arc<FixtureGate>>,
) -> (String, tokio::task::JoinHandle<()>) {
    let tool = tool.to_owned();
    let service: StreamableHttpService<MockServer, LocalSessionManager> =
        StreamableHttpService::new(
            move || {
                Ok::<_, std::io::Error>(MockServer {
                    tool: tool.clone(),
                    gate: gate.clone(),
                })
            },
            Default::default(),
            StreamableHttpServerConfig::default()
                .with_legacy_session_mode(true)
                .with_json_response(true)
                .with_sse_keep_alive(None),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        axum::serve(listener, axum::Router::new().nest_service("/mcp", service))
            .await
            .unwrap();
    });
    (format!("http://{address}/mcp"), task)
}

fn scope(profile: &str) -> ConfigScope {
    ConfigScope {
        profile_id: profile.into(),
        destination: ConfigDestination::Account,
    }
}

fn commit(
    store: &mut McpConfigStore,
    scope: &ConfigScope,
    id: &str,
    config: Value,
    kind: DecisionKind,
    revision: u64,
) -> u64 {
    let bytes = json!({"mcp":{"servers":{id:config}}}).to_string();
    let parsed = parse_import(
        ImportFormat::OpenCodeJsonc,
        bytes.as_bytes(),
        ImportOrigin::Pasted,
    )
    .unwrap();
    store
        .commit(
            scope,
            &parsed,
            &[ImportDecision {
                name: id.into(),
                kind,
            }],
            revision,
            Platform::Chat,
            |_| true,
        )
        .unwrap()
        .revision
}

fn remote(url: &str) -> Value {
    json!({"type":"remote","url":url})
}

fn revoke(grants: &Arc<Mutex<HashSet<String>>>, id: &str) -> bool {
    grants.lock().unwrap().remove(id);
    true
}

fn publish(grants: &Arc<Mutex<HashSet<String>>>, ready: Vec<&str>) {
    grants
        .lock()
        .unwrap()
        .extend(ready.into_iter().map(str::to_owned));
}

#[tokio::test]
async fn create_replace_disable_enable_delete_and_other_account_isolation() {
    let (old_url, old_task) = fixture("old_tool", None).await;
    let (new_url, new_task) = fixture("new_tool", None).await;
    let mut store = McpConfigStore::in_memory().unwrap();
    let owner = scope("owner");
    let other = scope("other");
    assert_eq!(
        commit(
            &mut store,
            &owner,
            "demo",
            remote(&old_url),
            DecisionKind::Create,
            0
        ),
        1
    );
    assert_eq!(
        commit(
            &mut store,
            &other,
            "demo",
            remote(&new_url),
            DecisionKind::Create,
            0
        ),
        1
    );
    let runtime = Arc::new(McpRuntime::new());
    let mut scoped = ScopedMcpRuntime::new(owner.clone(), runtime.clone())
        .await
        .unwrap();
    let grants = Arc::new(Mutex::new(HashSet::new()));
    let report = scoped
        .reconcile(
            &store,
            1,
            &BTreeMap::new(),
            Platform::Chat,
            |_| true,
            |_, id| revoke(&grants, id),
        )
        .await
        .unwrap();
    publish(&grants, report.ready_service_ids());
    assert!(grants.lock().unwrap().contains("demo"));
    assert_eq!(
        runtime.tools("demo").await.unwrap().tools[0].name,
        "old_tool"
    );
    assert_eq!(scoped.applied_revision(), Some(1));

    scoped
        .revoke_before_commit(|_, id| revoke(&grants, id))
        .unwrap();
    assert!(!grants.lock().unwrap().contains("demo"));
    assert_eq!(
        commit(
            &mut store,
            &owner,
            "demo",
            remote(&new_url),
            DecisionKind::Replace,
            1
        ),
        2
    );
    let report = scoped
        .reconcile(
            &store,
            2,
            &BTreeMap::new(),
            Platform::Chat,
            |_| true,
            |_, id| revoke(&grants, id),
        )
        .await
        .unwrap();
    publish(&grants, report.ready_service_ids());
    assert_eq!(
        runtime.tools("demo").await.unwrap().tools[0].name,
        "new_tool"
    );

    scoped
        .revoke_before_commit(|_, id| revoke(&grants, id))
        .unwrap();
    assert_eq!(
        store
            .set_enabled(&owner, "demo", false, 2, |_| true)
            .unwrap(),
        3
    );
    let report = scoped
        .reconcile(
            &store,
            3,
            &BTreeMap::new(),
            Platform::Chat,
            |_| true,
            |_, id| revoke(&grants, id),
        )
        .await
        .unwrap();
    assert!(report.ready_service_ids().is_empty());
    assert_eq!(
        runtime.status("demo").await.unwrap().state,
        ConnectionState::Disabled
    );
    assert!(grants.lock().unwrap().is_empty());

    scoped
        .revoke_before_commit(|_, id| revoke(&grants, id))
        .unwrap();
    assert_eq!(
        store
            .set_enabled(&owner, "demo", true, 3, |_| true)
            .unwrap(),
        4
    );
    let report = scoped
        .reconcile(
            &store,
            4,
            &BTreeMap::new(),
            Platform::Chat,
            |_| true,
            |_, id| revoke(&grants, id),
        )
        .await
        .unwrap();
    publish(&grants, report.ready_service_ids());
    assert_eq!(
        runtime.tools("demo").await.unwrap().tools[0].name,
        "new_tool"
    );

    scoped
        .revoke_before_commit(|_, id| revoke(&grants, id))
        .unwrap();
    assert_eq!(store.remove(&owner, "demo", 4, |_| true).unwrap(), 5);
    let report = scoped
        .reconcile(
            &store,
            5,
            &BTreeMap::new(),
            Platform::Chat,
            |_| true,
            |_, id| revoke(&grants, id),
        )
        .await
        .unwrap();
    assert!(report.services.is_empty());
    assert_eq!(
        runtime.status("demo").await.err(),
        Some(RuntimeError::NotFound)
    );
    assert_eq!(store.snapshot(&other, |_| true).unwrap().revision, 1);
    assert_eq!(store.snapshot(&other, |_| true).unwrap().services.len(), 1);
    old_task.abort();
    new_task.abort();
}

#[tokio::test]
async fn stale_revision_and_failed_replacement_never_regrant_old_tool() {
    let (old_url, old_task) = fixture("old_tool", None).await;
    let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bad_url = format!("http://{}/mcp", closed.local_addr().unwrap());
    drop(closed);
    let owner = scope("owner");
    let mut store = McpConfigStore::in_memory().unwrap();
    commit(
        &mut store,
        &owner,
        "demo",
        remote(&old_url),
        DecisionKind::Create,
        0,
    );
    let runtime = Arc::new(McpRuntime::new());
    let mut scoped = ScopedMcpRuntime::new(owner.clone(), runtime.clone())
        .await
        .unwrap();
    let grants = Arc::new(Mutex::new(HashSet::new()));
    let report = scoped
        .reconcile(
            &store,
            1,
            &BTreeMap::new(),
            Platform::Chat,
            |_| true,
            |_, id| revoke(&grants, id),
        )
        .await
        .unwrap();
    publish(&grants, report.ready_service_ids());
    scoped
        .revoke_before_commit(|_, id| revoke(&grants, id))
        .unwrap();
    commit(
        &mut store,
        &owner,
        "demo",
        remote(&bad_url),
        DecisionKind::Replace,
        1,
    );
    assert!(matches!(
        scoped
            .reconcile(
                &store,
                1,
                &BTreeMap::new(),
                Platform::Chat,
                |_| true,
                |_, id| revoke(&grants, id)
            )
            .await,
        Err(ReconcileError::RevisionChanged)
    ));
    assert!(grants.lock().unwrap().is_empty());
    assert!(scoped.needs_reconcile());
    let report = scoped
        .reconcile(
            &store,
            2,
            &BTreeMap::new(),
            Platform::Chat,
            |_| true,
            |_, id| revoke(&grants, id),
        )
        .await
        .unwrap();
    assert!(matches!(
        &report.services[0].outcome,
        Ok(AttachOutcome::Failed { .. })
    ));
    assert!(report.ready_service_ids().is_empty());
    assert!(runtime.tools("demo").await.is_err());
    assert!(grants.lock().unwrap().is_empty());
    old_task.abort();
}

#[tokio::test]
async fn oauth_remains_needs_auth_and_never_falls_back_to_plain_http() {
    let owner = scope("owner");
    let mut store = McpConfigStore::in_memory().unwrap();
    let auth = json!({"type":"remote","url":"http://127.0.0.1:9/mcp","oauth":{"client_id":"fixture-client"}});
    commit(&mut store, &owner, "demo", auth, DecisionKind::Create, 0);
    let runtime = Arc::new(McpRuntime::new());
    let mut scoped = ScopedMcpRuntime::new(owner.clone(), runtime.clone())
        .await
        .unwrap();
    let report = scoped
        .reconcile(
            &store,
            1,
            &BTreeMap::new(),
            Platform::Chat,
            |_| true,
            |_, _| true,
        )
        .await
        .unwrap();
    assert!(matches!(
        &report.services[0].outcome,
        Ok(AttachOutcome::NeedsAuth(_))
    ));
    assert_eq!(
        runtime.status("demo").await.err(),
        Some(RuntimeError::NotFound)
    );
    scoped.revoke_before_commit(|_, _| true).unwrap();
    store
        .set_enabled(&owner, "demo", false, 1, |_| true)
        .unwrap();
    let report = scoped
        .reconcile(
            &store,
            2,
            &BTreeMap::new(),
            Platform::Chat,
            |_| true,
            |_, _| true,
        )
        .await
        .unwrap();
    assert!(matches!(
        &report.services[0].outcome,
        Ok(AttachOutcome::Disabled(_))
    ));
    assert_eq!(
        runtime.status("demo").await.unwrap().state,
        ConnectionState::Disabled
    );
    scoped.revoke_before_commit(|_, _| true).unwrap();
    store
        .set_enabled(&owner, "demo", true, 2, |_| true)
        .unwrap();
    let report = scoped
        .reconcile(
            &store,
            3,
            &BTreeMap::new(),
            Platform::Chat,
            |_| true,
            |_, _| true,
        )
        .await
        .unwrap();
    assert!(matches!(
        &report.services[0].outcome,
        Ok(AttachOutcome::NeedsAuth(_))
    ));
    assert_eq!(
        runtime.status("demo").await.unwrap().state,
        ConnectionState::AuthorizationRequired
    );
}

#[tokio::test]
async fn slow_connection_observes_revision_race_and_cancellation_stays_revoked() {
    let gate = Arc::new(FixtureGate {
        wait_once: AtomicBool::new(true),
        ..Default::default()
    });
    let (url, task) = fixture("old_tool", Some(gate.clone())).await;
    let owner = scope("owner");
    let mut store = McpConfigStore::in_memory().unwrap();
    commit(
        &mut store,
        &owner,
        "demo",
        remote(&url),
        DecisionKind::Create,
        0,
    );
    let runtime = Arc::new(McpRuntime::new());
    let mut scoped = ScopedMcpRuntime::new(owner.clone(), runtime.clone())
        .await
        .unwrap();
    let grants = Arc::new(Mutex::new(HashSet::from(["demo".to_owned()])));
    let environment = BTreeMap::new();
    let mut first = Box::pin(scoped.reconcile(
        &store,
        1,
        &environment,
        Platform::Chat,
        |_| true,
        |_, id| revoke(&grants, id),
    ));
    tokio::select! {
        _ = gate.started.notified() => {}
        result = &mut first => panic!("unexpected early result: {}", result.is_ok()),
    }
    // The revocation happened before the async MCP connection.
    assert!(grants.lock().unwrap().is_empty());
    drop(first);
    assert!(scoped.needs_reconcile());
    gate.resume.notify_one();
    let report = scoped
        .reconcile(
            &store,
            1,
            &BTreeMap::new(),
            Platform::Chat,
            |_| true,
            |_, id| revoke(&grants, id),
        )
        .await
        .unwrap();
    assert_eq!(report.ready_service_ids(), vec!["demo"]);
    assert_eq!(
        runtime.tools("demo").await.unwrap().tools[0].name,
        "old_tool"
    );
    task.abort();
}

#[tokio::test]
async fn runtime_with_foreign_service_is_never_unregistered() {
    let runtime = Arc::new(McpRuntime::new());
    runtime
        .register(linden_mcp_runtime::ServerSpec::new(
            "foreign",
            linden_mcp_runtime::TransportSpec::StreamableHttp {
                url: "http://127.0.0.1:9/mcp".into(),
                headers: BTreeMap::new(),
            },
        ))
        .await
        .unwrap();
    assert!(matches!(
        ScopedMcpRuntime::new(scope("owner"), runtime.clone()).await,
        Err(ReconcileError::RuntimeNotExclusive)
    ));
    assert!(runtime.status("foreign").await.is_ok());
    runtime.unregister("foreign").await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn concurrent_replace_during_connect_discards_old_registration() {
    use std::{fs, os::unix::fs::PermissionsExt};
    let gate = Arc::new(FixtureGate {
        wait_once: AtomicBool::new(true),
        ..Default::default()
    });
    let (old_url, old_task) = fixture("old_tool", Some(gate.clone())).await;
    let (new_url, new_task) = fixture("new_tool", None).await;
    let temp = tempfile::tempdir().unwrap();
    fs::set_permissions(temp.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let path = temp.path().join("mcp.db");
    let owner = scope("owner");
    let mut writer = McpConfigStore::open(&path).unwrap();
    commit(
        &mut writer,
        &owner,
        "demo",
        remote(&old_url),
        DecisionKind::Create,
        0,
    );
    let reader = McpConfigStore::open(&path).unwrap();
    let runtime = Arc::new(McpRuntime::new());
    let mut scoped = ScopedMcpRuntime::new(owner.clone(), runtime.clone())
        .await
        .unwrap();
    let grants = Arc::new(Mutex::new(HashSet::from(["demo".to_owned()])));
    let environment = BTreeMap::new();
    let mut pending = Box::pin(scoped.reconcile(
        &reader,
        1,
        &environment,
        Platform::Chat,
        |_| true,
        |_, id| revoke(&grants, id),
    ));
    tokio::select! {
        _ = gate.started.notified() => {}
        result = &mut pending => panic!("unexpected early result: {}", result.is_ok()),
    }
    assert!(grants.lock().unwrap().is_empty());
    assert_eq!(
        commit(
            &mut writer,
            &owner,
            "demo",
            remote(&new_url),
            DecisionKind::Replace,
            1
        ),
        2
    );
    gate.resume.notify_one();
    assert!(matches!(
        pending.await,
        Err(ReconcileError::RevisionChanged)
    ));
    assert!(runtime.statuses().await.is_empty());
    assert!(grants.lock().unwrap().is_empty());
    let report = scoped
        .reconcile(
            &reader,
            2,
            &environment,
            Platform::Chat,
            |_| true,
            |_, id| revoke(&grants, id),
        )
        .await
        .unwrap();
    assert_eq!(report.ready_service_ids(), vec!["demo"]);
    assert_eq!(
        runtime.tools("demo").await.unwrap().tools[0].name,
        "new_tool"
    );
    old_task.abort();
    new_task.abort();
}

#[tokio::test]
async fn failed_grant_revocation_prevents_runtime_mutation() {
    let (url, task) = fixture("should_not_connect", None).await;
    let owner = scope("owner");
    let mut store = McpConfigStore::in_memory().unwrap();
    commit(
        &mut store,
        &owner,
        "demo",
        remote(&url),
        DecisionKind::Create,
        0,
    );
    let runtime = Arc::new(McpRuntime::new());
    let mut scoped = ScopedMcpRuntime::new(owner, runtime.clone()).await.unwrap();
    assert!(matches!(
        scoped
            .reconcile(
                &store,
                1,
                &BTreeMap::new(),
                Platform::Chat,
                |_| true,
                |_, _| false
            )
            .await,
        Err(ReconcileError::GrantRevocationFailed)
    ));
    assert!(scoped.needs_reconcile());
    assert!(runtime.statuses().await.is_empty());
    task.abort();
}

#[tokio::test]
async fn foreign_slot_added_later_is_left_untouched() {
    let owner = scope("owner");
    let store = McpConfigStore::in_memory().unwrap();
    let runtime = Arc::new(McpRuntime::new());
    let mut scoped = ScopedMcpRuntime::new(owner, runtime.clone()).await.unwrap();
    runtime
        .register(linden_mcp_runtime::ServerSpec::new(
            "foreign",
            linden_mcp_runtime::TransportSpec::StreamableHttp {
                url: "http://127.0.0.1:9/mcp".into(),
                headers: BTreeMap::new(),
            },
        ))
        .await
        .unwrap();
    assert!(matches!(
        scoped
            .reconcile(
                &store,
                0,
                &BTreeMap::new(),
                Platform::Chat,
                |_| true,
                |_, _| true
            )
            .await,
        Err(ReconcileError::RuntimeNotExclusive)
    ));
    assert!(runtime.status("foreign").await.is_ok());
    runtime.unregister("foreign").await.unwrap();
}

#[tokio::test]
async fn authorization_revoked_during_connect_cleans_new_service() {
    let gate = Arc::new(FixtureGate {
        wait_once: AtomicBool::new(true),
        ..Default::default()
    });
    let (url, task) = fixture("not_granted", Some(gate.clone())).await;
    let owner = scope("owner");
    let mut store = McpConfigStore::in_memory().unwrap();
    commit(
        &mut store,
        &owner,
        "demo",
        remote(&url),
        DecisionKind::Create,
        0,
    );
    let runtime = Arc::new(McpRuntime::new());
    let mut scoped = ScopedMcpRuntime::new(owner, runtime.clone()).await.unwrap();
    let allowed = AtomicBool::new(true);
    let environment = BTreeMap::new();
    let mut pending = Box::pin(scoped.reconcile(
        &store,
        1,
        &environment,
        Platform::Chat,
        |_| allowed.load(Ordering::SeqCst),
        |_, _| true,
    ));
    tokio::select! {
        _ = gate.started.notified() => {}
        result = &mut pending => panic!("unexpected early result: {}", result.is_ok()),
    }
    allowed.store(false, Ordering::SeqCst);
    gate.resume.notify_one();
    assert!(matches!(
        pending.await,
        Err(ReconcileError::AuthorizationRevoked)
    ));
    assert!(runtime.statuses().await.is_empty());
    task.abort();
}

#[cfg(feature = "desktop-stdio")]
#[tokio::test]
async fn committed_local_stdio_is_attached_only_on_desktop() {
    let owner = scope("owner");
    let mut store = McpConfigStore::in_memory().unwrap();
    let path = format!(
        "{}/tests/fixtures/simple_stdio.py",
        env!("CARGO_MANIFEST_DIR")
    );
    let config =
        format!(r#"{{"mcpServers":{{"local":{{"command":"python3","args":["-u","{path}"]}}}}}}"#);
    let parsed = parse_import(
        ImportFormat::ClaudeJson,
        config.as_bytes(),
        ImportOrigin::Pasted,
    )
    .unwrap();
    assert_eq!(
        store
            .commit(
                &owner,
                &parsed,
                &[ImportDecision {
                    name: "local".into(),
                    kind: DecisionKind::Create,
                }],
                0,
                Platform::Desktop,
                |_| true,
            )
            .unwrap()
            .revision,
        1
    );
    let runtime = Arc::new(McpRuntime::new());
    let mut scoped = ScopedMcpRuntime::new(owner, runtime.clone()).await.unwrap();
    let report = scoped
        .reconcile(
            &store,
            1,
            &BTreeMap::new(),
            Platform::Desktop,
            |_| true,
            |_, _| true,
        )
        .await
        .unwrap();
    assert_eq!(report.ready_service_ids(), vec!["local"]);
    assert_eq!(
        runtime.tools("local").await.unwrap().tools[0].name,
        "local_echo"
    );
    runtime.unregister("local").await.unwrap();
}

#[tokio::test]
async fn replacing_one_service_preserves_unrelated_live_slot() {
    let (a_url, a_task) = fixture("a_old", None).await;
    let (b_url, b_task) = fixture("b_stays", None).await;
    let (new_url, new_task) = fixture("a_new", None).await;
    let owner = scope("owner");
    let mut store = McpConfigStore::in_memory().unwrap();
    assert_eq!(
        commit(
            &mut store,
            &owner,
            "a",
            remote(&a_url),
            DecisionKind::Create,
            0,
        ),
        1
    );
    assert_eq!(
        commit(
            &mut store,
            &owner,
            "b",
            remote(&b_url),
            DecisionKind::Create,
            1,
        ),
        2
    );
    let runtime = Arc::new(McpRuntime::new());
    let mut scoped = ScopedMcpRuntime::new(owner.clone(), runtime.clone())
        .await
        .unwrap();
    let grants = Arc::new(Mutex::new(HashSet::new()));
    let report = scoped
        .reconcile(
            &store,
            2,
            &BTreeMap::new(),
            Platform::Chat,
            |_| true,
            |_, id| revoke(&grants, id),
        )
        .await
        .unwrap();
    publish(&grants, report.ready_service_ids());
    let b_revision = runtime.status("b").await.unwrap().tool_revision;
    scoped
        .revoke_before_commit(|_, id| revoke(&grants, id))
        .unwrap();
    assert_eq!(
        commit(
            &mut store,
            &owner,
            "a",
            remote(&new_url),
            DecisionKind::Replace,
            2,
        ),
        3
    );
    let report = scoped
        .reconcile(
            &store,
            3,
            &BTreeMap::new(),
            Platform::Chat,
            |_| true,
            |_, id| revoke(&grants, id),
        )
        .await
        .unwrap();
    assert_eq!(report.ready_service_ids(), vec!["a", "b"]);
    assert_eq!(runtime.tools("a").await.unwrap().tools[0].name, "a_new");
    assert_eq!(runtime.tools("b").await.unwrap().tools[0].name, "b_stays");
    assert_eq!(runtime.status("b").await.unwrap().tool_revision, b_revision);
    a_task.abort();
    b_task.abort();
    new_task.abort();
}
