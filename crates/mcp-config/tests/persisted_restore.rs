use std::{collections::BTreeMap, sync::Arc};

use linden_mcp_config::{
    store::{ConfigDestination, ConfigScope, McpConfigStore, StoreError},
    AttachError, AttachOutcome, ResolveError, RestoreError,
};
use linden_mcp_import::{
    parse_import, DecisionKind, ImportDecision, ImportFormat, ImportOrigin, ParsedImport, Platform,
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
use serde_json::{json, Map, Value};

#[derive(Default)]
struct FixtureGate {
    started: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}

#[derive(Clone)]
struct MockServer(String, Option<Arc<FixtureGate>>);

impl ServerHandler for MockServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        _request: Option<rmcp::model::PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        if let Some(gate) = &self.1 {
            gate.started.notify_one();
            gate.resume.notified().await;
        }
        Ok(ListToolsResult::with_all_items(vec![Tool::new(
            self.0.clone(),
            "Local fixture",
            Arc::new(Default::default()),
        )]))
    }
}

async fn fixture(tool: &str) -> (String, tokio::task::JoinHandle<()>) {
    fixture_with_gate(tool, None).await
}

async fn fixture_with_gate(
    tool: &str,
    gate: Option<Arc<FixtureGate>>,
) -> (String, tokio::task::JoinHandle<()>) {
    let name = tool.to_owned();
    let service: StreamableHttpService<MockServer, LocalSessionManager> =
        StreamableHttpService::new(
            move || Ok::<_, std::io::Error>(MockServer(name.clone(), gate.clone())),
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

fn account(id: &str) -> ConfigScope {
    ConfigScope {
        profile_id: id.into(),
        destination: ConfigDestination::Account,
    }
}

fn imported(services: &[(&str, Value)]) -> ParsedImport {
    let mut rows = Map::new();
    for (id, config) in services {
        rows.insert((*id).into(), config.clone());
    }
    let bytes = json!({"mcp":{"servers":rows}}).to_string();
    parse_import(
        ImportFormat::OpenCodeJsonc,
        bytes.as_bytes(),
        ImportOrigin::Pasted,
    )
    .unwrap()
}

fn commit(
    store: &mut McpConfigStore,
    scope: &ConfigScope,
    services: &[(&str, Value)],
    platform: Platform,
) {
    let parsed = imported(services);
    let decisions = services
        .iter()
        .map(|(id, _)| ImportDecision {
            name: (*id).into(),
            kind: DecisionKind::Create,
        })
        .collect::<Vec<_>>();
    store
        .commit(scope, &parsed, &decisions, 0, platform, |_| true)
        .unwrap();
}

fn remote(url: &str) -> Value {
    json!({"type":"remote","url":url})
}

#[cfg(unix)]
#[tokio::test]
async fn committed_http_services_restore_after_restart_in_their_own_accounts() {
    use std::{fs, os::unix::fs::PermissionsExt};
    let (a_url, a_task) = fixture("account_a_tool").await;
    let (b_url, b_task) = fixture("account_b_tool").await;
    let dir = tempfile::tempdir().unwrap();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let path = dir.path().join("mcp.db");
    let a = account("account-a");
    let b = account("account-b");
    let mut store = McpConfigStore::open(&path).unwrap();
    commit(&mut store, &a, &[("demo", remote(&a_url))], Platform::Chat);
    commit(&mut store, &b, &[("demo", remote(&b_url))], Platform::Chat);
    drop(store);

    let store = McpConfigStore::open(&path).unwrap();
    let a_runtime = Arc::new(McpRuntime::new());
    let a_report = store
        .restore_into_empty_runtime(&a, &a_runtime, &BTreeMap::new(), Platform::Chat, |scope| {
            scope.profile_id == "account-a"
        })
        .await
        .unwrap();
    assert_eq!(a_report.revision, 1);
    assert!(matches!(
        &a_report.services[0].outcome,
        Ok(AttachOutcome::Ready(status)) if status.state == ConnectionState::Ready
    ));
    assert_eq!(
        a_runtime.tools("demo").await.unwrap().tools[0].name,
        "account_a_tool"
    );

    let b_runtime = Arc::new(McpRuntime::new());
    let b_report = store
        .restore_into_empty_runtime(&b, &b_runtime, &BTreeMap::new(), Platform::Chat, |scope| {
            scope.profile_id == "account-b"
        })
        .await
        .unwrap();
    assert!(matches!(
        b_report.services[0].outcome,
        Ok(AttachOutcome::Ready(_))
    ));
    assert_eq!(
        b_runtime.tools("demo").await.unwrap().tools[0].name,
        "account_b_tool"
    );

    let denied_runtime = Arc::new(McpRuntime::new());
    assert!(matches!(
        store
            .restore_into_empty_runtime(
                &b,
                &denied_runtime,
                &BTreeMap::new(),
                Platform::Chat,
                |_| false
            )
            .await,
        Err(RestoreError::Store(StoreError::Unauthorized))
    ));
    assert!(denied_runtime.statuses().await.is_empty());
    assert!(matches!(
        store
            .restore_into_empty_runtime(&a, &a_runtime, &BTreeMap::new(), Platform::Chat, |_| true)
            .await,
        Err(RestoreError::RuntimeNotEmpty)
    ));
    assert_eq!(
        a_runtime.tools("demo").await.unwrap().tools[0].name,
        "account_a_tool"
    );
    a_runtime.unregister("demo").await.unwrap();
    b_runtime.unregister("demo").await.unwrap();
    a_task.abort();
    b_task.abort();
}

#[cfg(unix)]
#[tokio::test]
async fn commit_during_slow_restore_cleans_old_registration_and_reports_revision_change() {
    use std::{fs, os::unix::fs::PermissionsExt};

    let gate = Arc::new(FixtureGate::default());
    let (url, task) = fixture_with_gate("old_tool", Some(gate.clone())).await;
    let dir = tempfile::tempdir().unwrap();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let path = dir.path().join("mcp.db");
    let scope = account("owner");
    let mut writer = McpConfigStore::open(&path).unwrap();
    commit(
        &mut writer,
        &scope,
        &[("demo", remote(&url))],
        Platform::Chat,
    );
    let reader = McpConfigStore::open(&path).unwrap();
    let runtime = Arc::new(McpRuntime::new());
    let environment = BTreeMap::new();
    let restore =
        reader.restore_into_empty_runtime(&scope, &runtime, &environment, Platform::Chat, |_| true);
    let replace = async {
        gate.started.notified().await;
        writer
            .commit(
                &scope,
                &imported(&[("demo", remote(&url))]),
                &[ImportDecision {
                    name: "demo".into(),
                    kind: DecisionKind::Replace,
                }],
                1,
                Platform::Chat,
                |_| true,
            )
            .unwrap();
        gate.resume.notify_one();
    };
    let (result, ()) = tokio::join!(restore, replace);
    assert!(matches!(result, Err(RestoreError::RevisionChanged)));
    assert!(runtime.statuses().await.is_empty());
    assert_eq!(reader.snapshot(&scope, |_| true).unwrap().revision, 2);
    task.abort();
}

#[tokio::test]
async fn empty_scope_rechecks_authorization_before_reporting_success() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let store = McpConfigStore::in_memory().unwrap();
    let runtime = Arc::new(McpRuntime::new());
    let scope = account("owner");
    let checks = AtomicUsize::new(0);
    let result = store
        .restore_into_empty_runtime(&scope, &runtime, &BTreeMap::new(), Platform::Chat, |_| {
            checks.fetch_add(1, Ordering::SeqCst) == 0
        })
        .await;
    assert!(matches!(result, Err(RestoreError::AuthorizationRevoked)));
    assert!(runtime.statuses().await.is_empty());
    assert_eq!(checks.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn disabled_oauth_stays_disabled_and_enabled_oauth_needs_host_authorization() {
    let scope = account("owner");
    let mut store = McpConfigStore::in_memory().unwrap();
    commit(
        &mut store,
        &scope,
        &[
            (
                "disabled_auth",
                json!({"type":"remote","url":"http://127.0.0.1:9/mcp","disabled":true,"oauth":{"client_id":"private-client"}}),
            ),
            (
                "needs_auth",
                json!({"type":"remote","url":"http://127.0.0.1:9/mcp","oauth":{"client_id":"private-client"}}),
            ),
        ],
        Platform::Chat,
    );
    let runtime = Arc::new(McpRuntime::new());
    let mut ready = Vec::new();
    let report = store
        .restore_into_empty_runtime_with_progress(
            &scope,
            &runtime,
            &BTreeMap::new(),
            Platform::Chat,
            |_| true,
            |id| ready.push(id.to_owned()),
        )
        .await
        .unwrap();
    assert!(
        ready.is_empty(),
        "disabled and OAuth-pending services do not grant tools"
    );
    assert_eq!(report.services.len(), 2);
    assert!(matches!(
        &report.services[0].outcome,
        Ok(AttachOutcome::Disabled(status)) if status.state == ConnectionState::Disabled
    ));
    assert_eq!(
        runtime.status("disabled_auth").await.unwrap().state,
        ConnectionState::Disabled
    );
    assert!(matches!(
        &report.services[1].outcome,
        Ok(AttachOutcome::NeedsAuth(request)) if request.service_id == "needs_auth"
    ));
    assert_eq!(
        runtime.status("needs_auth").await.err(),
        Some(RuntimeError::NotFound)
    );
    runtime.unregister("disabled_auth").await.unwrap();
}

#[tokio::test]
async fn connection_failure_does_not_hide_a_healthy_committed_service() {
    let (good_url, task) = fixture("still_works").await;
    let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let bad_url = format!("http://{}/mcp", closed.local_addr().unwrap());
    drop(closed);
    let scope = account("owner");
    let mut store = McpConfigStore::in_memory().unwrap();
    commit(
        &mut store,
        &scope,
        &[
            ("a_failed", remote(&bad_url)),
            ("z_ready", remote(&good_url)),
        ],
        Platform::Chat,
    );
    let runtime = Arc::new(McpRuntime::new());
    let report = store
        .restore_into_empty_runtime(&scope, &runtime, &BTreeMap::new(), Platform::Chat, |_| true)
        .await
        .unwrap();
    assert!(matches!(
        &report.services[0].outcome,
        Ok(AttachOutcome::Failed { status, error: RuntimeError::ConnectionFailed })
            if status.state == ConnectionState::Failed
    ));
    assert!(matches!(
        &report.services[1].outcome,
        Ok(AttachOutcome::Ready(_))
    ));
    assert_eq!(
        runtime.tools("z_ready").await.unwrap().tools[0].name,
        "still_works"
    );
    runtime.unregister("a_failed").await.unwrap();
    runtime.unregister("z_ready").await.unwrap();
    task.abort();
}

#[tokio::test]
async fn missing_explicit_environment_has_only_a_bounded_error() {
    let scope = account("owner");
    let mut store = McpConfigStore::in_memory().unwrap();
    let parsed = parse_import(
        ImportFormat::CodexToml,
        b"[mcp_servers.demo]\nurl = \"http://127.0.0.1:9/mcp\"\n[mcp_servers.demo.env_http_headers]\nX-Private = \"SECRET_ENV\"\n",
        ImportOrigin::Pasted,
    )
    .unwrap();
    store
        .commit(
            &scope,
            &parsed,
            &[ImportDecision {
                name: "demo".into(),
                kind: DecisionKind::Create,
            }],
            0,
            Platform::Chat,
            |_| true,
        )
        .unwrap();
    let runtime = Arc::new(McpRuntime::new());
    let report = store
        .restore_into_empty_runtime(&scope, &runtime, &BTreeMap::new(), Platform::Chat, |_| true)
        .await
        .unwrap();
    assert!(matches!(
        report.services[0].outcome,
        Err(AttachError::Resolve(ResolveError::MissingEnvironment))
    ));
    assert_eq!(
        runtime.status("demo").await.err(),
        Some(RuntimeError::NotFound)
    );
    assert!(!format!("{:?}", RestoreError::Store(StoreError::Storage)).contains("SECRET_ENV"));
}

#[tokio::test]
async fn revoked_authorization_during_connect_removes_restored_registration() {
    use std::cell::Cell;
    let (url, task) = fixture("never_visible_after_revoke").await;
    let scope = account("owner");
    let mut store = McpConfigStore::in_memory().unwrap();
    commit(
        &mut store,
        &scope,
        &[("demo", remote(&url))],
        Platform::Chat,
    );
    let checks = Cell::new(0);
    let runtime = Arc::new(McpRuntime::new());
    let result = store
        .restore_into_empty_runtime(&scope, &runtime, &BTreeMap::new(), Platform::Chat, |_| {
            checks.set(checks.get() + 1);
            checks.get() < 3
        })
        .await;
    assert!(matches!(result, Err(RestoreError::AuthorizationRevoked)));
    assert!(runtime.statuses().await.is_empty());
    task.abort();
}

#[cfg(feature = "desktop-stdio")]
#[tokio::test]
async fn desktop_stdio_service_is_restored_from_committed_declaration() {
    let scope = account("owner");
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
    store
        .commit(
            &scope,
            &parsed,
            &[ImportDecision {
                name: "local".into(),
                kind: DecisionKind::Create,
            }],
            0,
            Platform::Desktop,
            |_| true,
        )
        .unwrap();
    let runtime = Arc::new(McpRuntime::new());
    let report = store
        .restore_into_empty_runtime(
            &scope,
            &runtime,
            &BTreeMap::new(),
            Platform::Desktop,
            |_| true,
        )
        .await
        .unwrap();
    assert!(matches!(
        report.services[0].outcome,
        Ok(AttachOutcome::Ready(_))
    ));
    assert_eq!(
        runtime.tools("local").await.unwrap().tools[0].name,
        "local_echo"
    );
    runtime.unregister("local").await.unwrap();
}

#[tokio::test]
async fn cancelling_slow_restore_removes_its_partial_registration() {
    let gate = Arc::new(FixtureGate::default());
    let (url, task) = fixture_with_gate("old_tool", Some(gate.clone())).await;
    let scope = account("owner");
    let mut store = McpConfigStore::in_memory().unwrap();
    commit(
        &mut store,
        &scope,
        &[("demo", remote(&url))],
        Platform::Chat,
    );
    let runtime = Arc::new(McpRuntime::new());
    let environment = BTreeMap::new();
    let ready = std::cell::Cell::new(0);
    let mut restore = Box::pin(store.restore_into_empty_runtime_with_progress(
        &scope,
        &runtime,
        &environment,
        Platform::Chat,
        |_| true,
        |_| ready.set(ready.get() + 1),
    ));
    tokio::select! {
        _ = gate.started.notified() => {}
        result = &mut restore => panic!("restore finished before fixture gate: {}", result.is_ok()),
    }
    assert_eq!(runtime.statuses().await.len(), 1);
    drop(restore);
    assert_eq!(ready.get(), 0, "cancelled connection never became ready");
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if runtime.statuses().await.is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("cancelled restore left a registered service");
    task.abort();
}

#[cfg(unix)]
#[tokio::test]
async fn committed_approval_digest_survives_restart_but_rotates_on_effective_changes() {
    use std::{fs, os::unix::fs::PermissionsExt};

    async fn restored_identity(
        store: &McpConfigStore,
        scope: &ConfigScope,
        environment: &BTreeMap<String, String>,
    ) -> String {
        let runtime = Arc::new(McpRuntime::new());
        let report = store
            .restore_into_empty_runtime(scope, &runtime, environment, Platform::Chat, |_| true)
            .await
            .unwrap();
        assert!(matches!(
            report.services[0].outcome,
            Ok(AttachOutcome::Ready(_))
        ));
        let identity = runtime.status("demo").await.unwrap().approval_identity;
        runtime.unregister("demo").await.unwrap();
        identity
    }

    fn digest(identity: &str) -> &str {
        let prefix = identity.split(':').next().unwrap();
        let (digest, nonce) = prefix.split_once('.').unwrap();
        assert_eq!(digest.len(), 65);
        assert!(digest.starts_with('p'));
        assert!(uuid::Uuid::parse_str(nonce).is_ok());
        digest
    }

    fn commit_one(
        store: &mut McpConfigStore,
        scope: &ConfigScope,
        url: &str,
        header: &str,
        kind: DecisionKind,
        revision: u64,
    ) -> u64 {
        let config = json!({
            "type":"remote",
            "url":url,
            "headers":{"x-auth":header},
        });
        let parsed = imported(&[("demo", config)]);
        store
            .commit(
                scope,
                &parsed,
                &[ImportDecision {
                    name: "demo".into(),
                    kind,
                }],
                revision,
                Platform::Chat,
                |_| true,
            )
            .unwrap()
            .revision
    }

    let (first_url, first_task) = fixture("echo").await;
    let (second_url, second_task) = fixture("echo").await;
    let dir = tempfile::tempdir().unwrap();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let path = dir.path().join("mcp.db");
    let owner = account("owner");
    let another = account("another");
    let mut store = McpConfigStore::open(&path).unwrap();
    assert_eq!(
        commit_one(
            &mut store,
            &owner,
            &first_url,
            "{env:TOKEN}",
            DecisionKind::Create,
            0
        ),
        1
    );
    let mut first_env = BTreeMap::new();
    first_env.insert("TOKEN".into(), "secret-one".into());
    let first = restored_identity(&store, &owner, &first_env).await;
    drop(store);

    // The random registration nonce keeps one-time approval tickets distinct,
    // while the committed configuration digest preserves a saved always rule.
    let mut store = McpConfigStore::open(&path).unwrap();
    let restarted = restored_identity(&store, &owner, &first_env).await;
    assert_ne!(first, restarted);
    assert_eq!(digest(&first), digest(&restarted));
    let mut second_env = first_env.clone();
    second_env.insert("TOKEN".into(), "secret-two".into());
    let changed_header_value = restored_identity(&store, &owner, &second_env).await;
    assert_ne!(digest(&first), digest(&changed_header_value));

    assert_eq!(
        commit_one(
            &mut store,
            &another,
            &first_url,
            "{env:TOKEN}",
            DecisionKind::Create,
            0
        ),
        1
    );
    let other_scope = restored_identity(&store, &another, &first_env).await;
    assert_ne!(digest(&first), digest(&other_scope));

    assert_eq!(
        commit_one(
            &mut store,
            &owner,
            &first_url,
            "static-new",
            DecisionKind::Replace,
            1
        ),
        2
    );
    let changed_declaration = restored_identity(&store, &owner, &first_env).await;
    assert_ne!(digest(&first), digest(&changed_declaration));
    assert_eq!(
        commit_one(
            &mut store,
            &owner,
            &second_url,
            "static-new",
            DecisionKind::Replace,
            2
        ),
        3
    );
    let changed_endpoint = restored_identity(&store, &owner, &first_env).await;
    assert_ne!(digest(&changed_declaration), digest(&changed_endpoint));

    assert_eq!(store.remove(&owner, "demo", 3, |_| true).unwrap(), 4);
    assert_eq!(
        commit_one(
            &mut store,
            &owner,
            &second_url,
            "static-new",
            DecisionKind::Create,
            4
        ),
        5
    );
    let reused_name = restored_identity(&store, &owner, &first_env).await;
    assert_ne!(digest(&changed_endpoint), digest(&reused_name));
    first_task.abort();
    second_task.abort();
}
