#![cfg(unix)]

use axum::body::Body;
use axum::http::{header, HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use linden_mcp_config::store::{ConfigDestination, ConfigScope, McpConfigStore};
use linden_mcp_import::{
    parse_import, DecisionKind, ImportDecision, ImportFormat, ImportOrigin, Platform,
};
use rmcp::{
    model::{ListToolsResult, ServerCapabilities, ServerConfig, Tool},
    service::{RequestContext, RoleServer},
    transport::streamable_http_server::{
        session::local::LocalSessionManager, StreamableHttpServerConfig, StreamableHttpService,
    },
    ServerHandler,
};
use serde_json::{json, Map, Value};
use std::io::{BufRead, BufReader};
use std::os::unix::fs::PermissionsExt;
use std::process::{Child, ChildStderr, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;

struct ChildGuard(Child);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[derive(Default)]
struct FixtureGate {
    started: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}

#[derive(Clone)]
struct FixtureMcp {
    tool: &'static str,
    listed: Arc<AtomicUsize>,
    gate: Option<Arc<FixtureGate>>,
}

impl ServerHandler for FixtureMcp {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        _request: Option<rmcp::model::PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        self.listed.fetch_add(1, Ordering::SeqCst);
        if let Some(gate) = &self.gate {
            gate.started.notify_one();
            gate.resume.notified().await;
        }
        Ok(ListToolsResult::with_all_items(vec![Tool::new(
            self.tool,
            "Local-only fixture",
            Arc::new(Default::default()),
        )]))
    }
}

async fn mcp_server(tool: &'static str) -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    mcp_server_with_gate(tool, None).await
}

async fn mcp_server_with_gate(
    tool: &'static str,
    gate: Option<Arc<FixtureGate>>,
) -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let listed = Arc::new(AtomicUsize::new(0));
    let fixture = FixtureMcp {
        tool,
        listed: listed.clone(),
        gate,
    };
    let service: StreamableHttpService<FixtureMcp, LocalSessionManager> =
        StreamableHttpService::new(
            move || Ok::<_, std::io::Error>(fixture.clone()),
            Default::default(),
            StreamableHttpServerConfig::default()
                .with_legacy_session_mode(true)
                .with_json_response(true)
                .with_sse_keep_alive(None),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(listener, Router::new().nest_service("/mcp", service))
            .await
            .unwrap();
    });
    (url, listed, task)
}

async fn model_server() -> (String, Arc<Mutex<Vec<Value>>>, tokio::task::JoinHandle<()>) {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let recorded = requests.clone();
    let router = Router::new()
        .route(
            "/v1/models",
            get(|headers: HeaderMap| async move {
                assert_eq!(headers[header::AUTHORIZATION], "Bearer fixture-model-bearer");
                Json(json!({"data":[{
                    "id":"fixture-model", "name":"Fixture Model", "category":"text_generation",
                    "provider":"linden", "protocol":"chat_completions",
                    "context_limit":4096, "output_limit":512, "tools":true,
                    "input_modalities":["text"]
                }]}))
            }),
        )
        .route(
            "/v1/chat/completions",
            post(move |headers: HeaderMap, Json(request): Json<Value>| {
                let recorded = recorded.clone();
                async move {
                    assert_eq!(headers[header::AUTHORIZATION], "Bearer fixture-model-bearer");
                    recorded.lock().unwrap().push(request);
                    (
                        [(header::CONTENT_TYPE, "text/event-stream")],
                        Body::from(concat!(
                            "data: {\"choices\":[{\"delta\":{\"content\":\"ready\"},\"finish_reason\":\"stop\"}]}\n\n",
                            "data: [DONE]\n\n"
                        )),
                    )
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (origin, requests, task)
}

fn commit_services(store: &mut McpConfigStore, account: &str, rows: &[(&str, Value)]) {
    let mut servers = Map::new();
    for (id, service) in rows {
        servers.insert((*id).into(), service.clone());
    }
    let input = json!({"mcp":{"servers":servers}}).to_string();
    let parsed = parse_import(
        ImportFormat::OpenCodeJsonc,
        input.as_bytes(),
        ImportOrigin::Pasted,
    )
    .unwrap();
    let decisions = rows
        .iter()
        .map(|(id, _)| ImportDecision {
            name: (*id).into(),
            kind: DecisionKind::Create,
        })
        .collect::<Vec<_>>();
    let scope = ConfigScope {
        profile_id: account.into(),
        destination: ConfigDestination::Account,
    };
    store
        .commit(
            &scope,
            &parsed,
            &decisions,
            0,
            Platform::Desktop,
            |candidate| candidate == &scope,
        )
        .unwrap();
}

async fn launch(
    temp: &TempDir,
    database_name: &str,
    private_db: &std::path::Path,
    profile: Option<&str>,
    model_origin: &str,
) -> (ChildGuard, String, ChildStderr) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_linden-core"));
    command
        .args([
            "serve",
            "--hostname",
            "127.0.0.1",
            "--port",
            "0",
            "--database",
        ])
        .arg(temp.path().join(database_name))
        .args([
            "--model-origin",
            model_origin,
            "--model-id",
            "fixture-model",
            "--model-protocol",
            "chat_completions",
        ]);
    if let Some(profile) = profile {
        command
            .arg("--mcp-private-db")
            .arg(private_db)
            .args(["--mcp-profile-id", profile]);
    }
    let mut child = command
        .current_dir(temp.path())
        .env_clear()
        .env("LINDEN_HTTP_PASSWORD", "fixture-only-password")
        .env("LINDEN_MODEL_BEARER", "fixture-model-bearer")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let stderr = child.stderr.take().unwrap();
    let line = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::task::spawn_blocking(move || {
            let mut line = String::new();
            BufReader::new(stdout).read_line(&mut line).unwrap();
            line
        }),
    )
    .await
    .expect("HTTP readiness deadline")
    .unwrap();
    let base = line
        .trim()
        .strip_prefix("linden-core listening on ")
        .expect("CLI announced HTTP readiness")
        .to_owned();
    (ChildGuard(child), base, stderr)
}

async fn restore_log(stderr: ChildStderr) -> String {
    tokio::time::timeout(
        Duration::from_secs(10),
        tokio::task::spawn_blocking(move || {
            let mut lines = BufReader::new(stderr).lines();
            for _ in 0..32 {
                let line = lines.next().expect("restore log line").unwrap();
                if line.contains("private MCP restoration completed")
                    || line.contains("Private MCP service restoration failed")
                {
                    return line;
                }
            }
            panic!("private MCP restoration produced no bounded completion line")
        }),
    )
    .await
    .expect("private MCP restore deadline")
    .unwrap()
}

async fn ask_model(
    base: &str,
    id: &str,
    work: &std::path::Path,
    requests: &Arc<Mutex<Vec<Value>>>,
) -> Value {
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let start = requests.lock().unwrap().len();
    let create = client
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some("fixture-only-password"))
        .json(&json!({"id":id,"location":{"directory":work.to_string_lossy()}}))
        .send()
        .await
        .unwrap();
    assert_eq!(create.status(), StatusCode::OK);
    let inbox = client
        .post(format!("{base}/api/linden/session/{id}/inbox"))
        .basic_auth("linden", Some("fixture-only-password"))
        .json(&json!({"id":format!("msg_{id}"),"kind":"user","payload":{"text":"hello"},"delivery":"queue"}))
        .send()
        .await
        .unwrap();
    assert_eq!(inbox.status(), StatusCode::OK);
    let turn = client
        .post(format!("{base}/api/linden/session/{id}/turn"))
        .basic_auth("linden", Some("fixture-only-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(turn.status(), StatusCode::ACCEPTED);
    for _ in 0..100 {
        if let Some(request) = requests.lock().unwrap().get(start).cloned() {
            return request;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("local model endpoint did not receive a turn")
}

async fn list_mcp(base: &str, directory: &std::path::Path) -> reqwest::Response {
    let mut url = reqwest::Url::parse(&format!("{base}/api/linden/mcp")).unwrap();
    url.query_pairs_mut()
        .append_pair("location[directory]", &directory.to_string_lossy());
    reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .get(url)
        .basic_auth("linden", Some("fixture-only-password"))
        .send()
        .await
        .unwrap()
}

fn listed_status<'a>(list: &'a Value, name: &str) -> &'a str {
    list["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["name"] == name)
        .unwrap()["status"]["status"]
        .as_str()
        .unwrap()
}

fn names(request: &Value) -> Vec<&str> {
    request["tools"]
        .as_array()
        .expect("tool-capable model request")
        .iter()
        .map(|tool| tool["function"]["name"].as_str().unwrap())
        .collect()
}

// The restored set includes a local (stdio) MCP entry.
#[cfg(feature = "local-mcp")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_mcp_restore_is_opt_in_restartable_and_account_isolated() {
    let temp = TempDir::new().unwrap();
    let private = temp.path().join("private");
    std::fs::create_dir(&private).unwrap();
    std::fs::set_permissions(&private, std::fs::Permissions::from_mode(0o700)).unwrap();
    let private_db = private.join("mcp.sqlite");
    let work = temp.path().join("work");
    std::fs::create_dir(&work).unwrap();
    let chat = temp.path().join("chat-workspace");
    std::fs::create_dir(&chat).unwrap();
    let (a_url, a_listed, a_task) = mcp_server("echo").await;
    let (b_url, b_listed, b_task) = mcp_server("echo").await;
    let (disabled_url, disabled_listed, disabled_task) = mcp_server("echo").await;
    let failing_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let failing_url = format!("http://{}/mcp", failing_listener.local_addr().unwrap());
    let failing_task = tokio::spawn(async move {
        axum::serve(
            failing_listener,
            Router::new().route(
                "/mcp",
                axum::routing::any(|| async { StatusCode::SERVICE_UNAVAILABLE }),
            ),
        )
        .await
        .unwrap();
    });
    let (model_origin, requests, model_task) = model_server().await;
    let mut store = McpConfigStore::open(&private_db).unwrap();
    commit_services(
        &mut store,
        "account-a",
        &[
            (
                "alpha",
                json!({"type":"remote","url":a_url,"codemode":true,"headers":{"X-Fixture-Secret":"never-echo-private-header"}}),
            ),
            ("broken", json!({"type":"remote","url":failing_url})),
            (
                "disabled",
                json!({"type":"remote","url":disabled_url,"disabled":true}),
            ),
            (
                "disabled_local",
                json!({"type":"local","command":["/definitely/not/a/program"],"environment":{"PRIVATE_ENV":"never-echo-private-env"},"disabled":true}),
            ),
        ],
    );
    commit_services(
        &mut store,
        "account-b",
        &[("beta", json!({"type":"remote","url":b_url}))],
    );
    drop(store);

    // No host-control channel means no directory lease and therefore no
    // model MCP tool grant, even though the private store can still be restored
    // and its redacted status listed. Controlled live use is covered separately.
    for (index, db_name) in ["session-a-1.sqlite", "session-a-2.sqlite"]
        .into_iter()
        .enumerate()
    {
        let before = a_listed.load(Ordering::SeqCst);
        let (child, base, stderr) = launch(
            &temp,
            db_name,
            &private_db,
            Some("account-a"),
            &model_origin,
        )
        .await;
        let log = restore_log(stderr).await;
        assert!(log.contains("1 ready, 1 unavailable, 0 require authorization"));
        assert!(a_listed.load(Ordering::SeqCst) > before);
        assert_eq!(b_listed.load(Ordering::SeqCst), 0);
        assert_eq!(disabled_listed.load(Ordering::SeqCst), 0);
        let response = list_mcp(&base, &work).await;
        assert_eq!(response.status(), StatusCode::OK);
        let listed: Value = response.json().await.unwrap();
        assert_eq!(listed["data"].as_array().unwrap().len(), 4);
        assert_eq!(listed_status(&listed, "alpha"), "connected");
        assert_eq!(listed_status(&listed, "broken"), "failed");
        assert_eq!(listed_status(&listed, "disabled"), "disabled");
        assert_eq!(listed_status(&listed, "disabled_local"), "disabled");
        assert!(!listed.to_string().contains("never-echo-private-header"));
        assert!(!listed.to_string().contains("never-echo-private-env"));
        assert!(!listed.to_string().contains("beta"));
        if index == 0 {
            // Restoring a private profile without a host-control channel is
            // read-only. Basic HTTP cannot use the old management route to
            // change its enabled flag or remove a declaration.
            let mut mutation_url =
                reqwest::Url::parse(&format!("{base}/api/linden/mcp/alpha/disconnect")).unwrap();
            mutation_url
                .query_pairs_mut()
                .append_pair("location[directory]", &work.to_string_lossy());
            let mutation = reqwest::Client::builder()
                .no_proxy()
                .build()
                .unwrap()
                .post(mutation_url)
                .basic_auth("linden", Some("fixture-only-password"))
                .send()
                .await
                .unwrap();
            assert_eq!(mutation.status(), StatusCode::SERVICE_UNAVAILABLE);
            let mut delete_url =
                reqwest::Url::parse(&format!("{base}/api/linden/mcp/alpha")).unwrap();
            delete_url
                .query_pairs_mut()
                .append_pair("location[directory]", &work.to_string_lossy());
            let denied_delete = reqwest::Client::builder()
                .no_proxy()
                .build()
                .unwrap()
                .delete(delete_url)
                .basic_auth("linden", Some("fixture-only-password"))
                .send()
                .await
                .unwrap();
            assert_eq!(denied_delete.status(), StatusCode::SERVICE_UNAVAILABLE);
            let unchanged = McpConfigStore::open(&private_db)
                .unwrap()
                .snapshot(
                    &ConfigScope {
                        profile_id: "account-a".into(),
                        destination: ConfigDestination::Account,
                    },
                    |_| true,
                )
                .unwrap();
            assert!(unchanged.services["alpha"].enabled);
            let mut unauthenticated_url =
                reqwest::Url::parse(&format!("{base}/api/linden/mcp")).unwrap();
            unauthenticated_url
                .query_pairs_mut()
                .append_pair("location[directory]", &work.to_string_lossy());
            let unauthenticated = reqwest::Client::builder()
                .no_proxy()
                .build()
                .unwrap()
                .get(unauthenticated_url)
                .send()
                .await
                .unwrap();
            assert_eq!(unauthenticated.status(), StatusCode::UNAUTHORIZED);
        }
        let request = ask_model(&base, &format!("ses_private_a_{index}"), &work, &requests).await;
        let tools = names(&request);
        assert!(!tools.contains(&"alpha_echo"));
        assert!(!tools.contains(&"beta_echo"));
        assert!(!tools.contains(&"disabled_echo"));
        assert!(!tools.contains(&"broken_echo"));
        if index == 0 {
            let chat_request = ask_model(&base, "ses_private_chat", &chat, &requests).await;
            assert!(!names(&chat_request).contains(&"alpha_echo"));
            let chat_alias = temp.path().join("chat-alias");
            std::os::unix::fs::symlink(&chat, &chat_alias).unwrap();
            let response = list_mcp(&base, &chat_alias).await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.json::<Value>().await.unwrap()["data"], json!([]));
        }
        drop(child);
    }

    let (child, base, stderr) = launch(
        &temp,
        "session-b.sqlite",
        &private_db,
        Some("account-b"),
        &model_origin,
    )
    .await;
    assert!(restore_log(stderr).await.contains("1 ready, 0 unavailable"));
    assert!(b_listed.load(Ordering::SeqCst) > 0);
    let response = list_mcp(&base, &work).await;
    assert_eq!(response.status(), StatusCode::OK);
    let listed: Value = response.json().await.unwrap();
    assert_eq!(listed["data"].as_array().unwrap().len(), 1);
    assert_eq!(listed_status(&listed, "beta"), "connected");
    assert!(!listed.to_string().contains("alpha"));
    let request = ask_model(&base, "ses_private_b", &work, &requests).await;
    let tools = names(&request);
    assert!(!tools.contains(&"beta_echo"));
    assert!(!tools.contains(&"alpha_echo"));
    drop(child);

    let a_before = a_listed.load(Ordering::SeqCst);
    let b_before = b_listed.load(Ordering::SeqCst);
    let (child, base, _stderr) = launch(
        &temp,
        "session-no-opt.sqlite",
        &private_db,
        None,
        &model_origin,
    )
    .await;
    let request = ask_model(&base, "ses_private_no_opt", &work, &requests).await;
    let tools = names(&request);
    assert!(!tools.contains(&"alpha_echo"));
    assert!(!tools.contains(&"beta_echo"));
    assert_eq!(a_listed.load(Ordering::SeqCst), a_before);
    assert_eq!(b_listed.load(Ordering::SeqCst), b_before);
    let response = list_mcp(&base, &work).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.json::<Value>().await.unwrap()["data"], json!([]));
    drop(child);

    a_task.abort();
    b_task.abort();
    disabled_task.abort();
    failing_task.abort();
    model_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restore_only_private_status_progresses_without_host_tool_grant() {
    let temp = TempDir::new().unwrap();
    let private = temp.path().join("private");
    std::fs::create_dir(&private).unwrap();
    std::fs::set_permissions(&private, std::fs::Permissions::from_mode(0o700)).unwrap();
    let private_db = private.join("mcp.sqlite");
    let work = temp.path().join("work");
    std::fs::create_dir(&work).unwrap();
    let (ready_url, _, ready_task) = mcp_server("echo").await;
    let (disabled_url, disabled_listed, disabled_task) = mcp_server("echo").await;
    let gate = Arc::new(FixtureGate::default());
    let (slow_url, _, slow_task) = mcp_server_with_gate("echo", Some(gate.clone())).await;
    let (model_origin, requests, model_task) = model_server().await;
    let mut store = McpConfigStore::open(&private_db).unwrap();
    commit_services(
        &mut store,
        "owner",
        &[
            ("alpha", json!({"type":"remote","url":ready_url})),
            (
                "disabled",
                json!({"type":"remote","url":disabled_url,"disabled":true}),
            ),
            (
                "oauth_pending",
                json!({"type":"remote","url":"http://127.0.0.1:9/mcp","oauth":{"client_id":"never-echo-oauth-client"}}),
            ),
            ("zeta", json!({"type":"remote","url":slow_url})),
        ],
    );
    drop(store);
    let (child, base, stderr) = launch(
        &temp,
        "session.sqlite",
        &private_db,
        Some("owner"),
        &model_origin,
    )
    .await;
    tokio::time::timeout(Duration::from_secs(5), gate.started.notified())
        .await
        .expect("later MCP service started connecting");
    let response = list_mcp(&base, &work).await;
    assert_eq!(response.status(), StatusCode::OK);
    let listed: Value = response.json().await.unwrap();
    assert_eq!(listed_status(&listed, "alpha"), "connected");
    assert_eq!(listed_status(&listed, "zeta"), "pending");
    assert_eq!(listed_status(&listed, "disabled"), "disabled");
    assert_eq!(listed_status(&listed, "oauth_pending"), "needs_auth");
    assert!(!listed.to_string().contains("never-echo-oauth-client"));
    let during = ask_model(&base, "ses_private_during", &work, &requests).await;
    assert!(!names(&during).contains(&"alpha_echo"));
    assert!(!names(&during).contains(&"zeta_echo"));
    assert!(!names(&during).contains(&"disabled_echo"));
    assert!(!names(&during).contains(&"oauth_pending_echo"));
    assert_eq!(disabled_listed.load(Ordering::SeqCst), 0);
    gate.resume.notify_one();
    let log = restore_log(stderr).await;
    assert!(
        log.contains("2 ready, 0 unavailable, 1 require authorization"),
        "{log}"
    );
    let response = list_mcp(&base, &work).await;
    assert_eq!(response.status(), StatusCode::OK);
    let listed: Value = response.json().await.unwrap();
    assert_eq!(listed_status(&listed, "alpha"), "connected");
    assert_eq!(listed_status(&listed, "zeta"), "connected");
    assert_eq!(listed_status(&listed, "disabled"), "disabled");
    assert_eq!(listed_status(&listed, "oauth_pending"), "needs_auth");
    let after = ask_model(&base, "ses_private_after", &work, &requests).await;
    assert!(!names(&after).contains(&"alpha_echo"));
    assert!(!names(&after).contains(&"zeta_echo"));
    assert!(!names(&after).contains(&"disabled_echo"));
    assert!(!names(&after).contains(&"oauth_pending_echo"));
    drop(child);
    ready_task.abort();
    disabled_task.abort();
    slow_task.abort();
    model_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn revision_change_invalidates_restore_only_private_mcp_status() {
    let temp = TempDir::new().unwrap();
    let private = temp.path().join("private");
    std::fs::create_dir(&private).unwrap();
    std::fs::set_permissions(&private, std::fs::Permissions::from_mode(0o700)).unwrap();
    let private_db = private.join("mcp.sqlite");
    let work = temp.path().join("work");
    std::fs::create_dir(&work).unwrap();
    let (ready_url, _, ready_task) = mcp_server("echo").await;
    let gate = Arc::new(FixtureGate::default());
    let (slow_url, _, slow_task) = mcp_server_with_gate("echo", Some(gate.clone())).await;
    let (model_origin, requests, model_task) = model_server().await;
    let mut store = McpConfigStore::open(&private_db).unwrap();
    commit_services(
        &mut store,
        "owner",
        &[
            ("alpha", json!({"type":"remote","url":ready_url})),
            ("zeta", json!({"type":"remote","url":slow_url})),
        ],
    );
    drop(store);
    let (child, base, stderr) = launch(
        &temp,
        "session.sqlite",
        &private_db,
        Some("owner"),
        &model_origin,
    )
    .await;
    tokio::time::timeout(Duration::from_secs(5), gate.started.notified())
        .await
        .expect("later MCP service started connecting");
    let during = ask_model(&base, "ses_private_old_revision", &work, &requests).await;
    assert!(!names(&during).contains(&"alpha_echo"));

    let replacement =
        json!({"mcp":{"servers":{"alpha":{"type":"remote","url":ready_url}}}}).to_string();
    let parsed = parse_import(
        ImportFormat::OpenCodeJsonc,
        replacement.as_bytes(),
        ImportOrigin::Pasted,
    )
    .unwrap();
    let mut writer = McpConfigStore::open(&private_db).unwrap();
    let scope = ConfigScope {
        profile_id: "owner".into(),
        destination: ConfigDestination::Account,
    };
    writer
        .commit(
            &scope,
            &parsed,
            &[ImportDecision {
                name: "alpha".into(),
                kind: DecisionKind::Replace,
            }],
            1,
            Platform::Desktop,
            |candidate| candidate == &scope,
        )
        .unwrap();
    gate.resume.notify_one();
    assert!(restore_log(stderr)
        .await
        .contains("Private MCP service restoration failed"));
    let response = list_mcp(&base, &work).await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let after = ask_model(&base, "ses_private_new_revision", &work, &requests).await;
    assert!(!names(&after).contains(&"alpha_echo"));
    assert!(!names(&after).contains(&"zeta_echo"));
    drop(child);
    ready_task.abort();
    slow_task.abort();
    model_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restore_only_private_mcp_remains_denied_after_external_edit_or_store_loss() {
    for change in ["disable", "remove", "replace", "missing"] {
        let temp = TempDir::new().unwrap();
        let private = temp.path().join("private");
        std::fs::create_dir(&private).unwrap();
        std::fs::set_permissions(&private, std::fs::Permissions::from_mode(0o700)).unwrap();
        let private_db = private.join("mcp.sqlite");
        let work = temp.path().join("work");
        std::fs::create_dir(&work).unwrap();
        let (url, _, mcp_task) = mcp_server("echo").await;
        let (model_origin, requests, model_task) = model_server().await;
        let mut store = McpConfigStore::open(&private_db).unwrap();
        commit_services(
            &mut store,
            "owner",
            &[("alpha", json!({"type":"remote","url":url}))],
        );
        commit_services(
            &mut store,
            "other",
            &[(
                "other",
                json!({"type":"local","command":["fixture"],"disabled":true}),
            )],
        );
        drop(store);

        let (child, base, stderr) = launch(
            &temp,
            "session.sqlite",
            &private_db,
            Some("owner"),
            &model_origin,
        )
        .await;
        assert!(
            restore_log(stderr)
                .await
                .contains("1 ready, 0 unavailable, 0 require authorization"),
            "{change}"
        );
        let baseline = ask_model(&base, "ses_private_before_edit", &work, &requests).await;
        assert!(!names(&baseline).contains(&"alpha_echo"), "{change}");

        let owner = ConfigScope {
            profile_id: "owner".into(),
            destination: ConfigDestination::Account,
        };
        let other = ConfigScope {
            profile_id: "other".into(),
            destination: ConfigDestination::Account,
        };
        let mut writer = McpConfigStore::open(&private_db).unwrap();
        writer
            .set_enabled(&other, "other", true, 1, |candidate| candidate == &other)
            .unwrap();
        let unchanged = ask_model(&base, "ses_private_other_edit", &work, &requests).await;
        assert!(!names(&unchanged).contains(&"alpha_echo"), "{change}");

        match change {
            "disable" => {
                writer
                    .set_enabled(&owner, "alpha", false, 1, |candidate| candidate == &owner)
                    .unwrap();
            }
            "remove" => {
                writer
                    .remove(&owner, "alpha", 1, |candidate| candidate == &owner)
                    .unwrap();
            }
            "replace" => {
                let replacement =
                    json!({"mcp":{"servers":{"alpha":{"type":"remote","url":url}}}}).to_string();
                let parsed = parse_import(
                    ImportFormat::OpenCodeJsonc,
                    replacement.as_bytes(),
                    ImportOrigin::Pasted,
                )
                .unwrap();
                writer
                    .commit(
                        &owner,
                        &parsed,
                        &[ImportDecision {
                            name: "alpha".into(),
                            kind: DecisionKind::Replace,
                        }],
                        1,
                        Platform::Desktop,
                        |candidate| candidate == &owner,
                    )
                    .unwrap();
            }
            "missing" => {
                drop(writer);
                std::fs::remove_file(&private_db).unwrap();
            }
            _ => unreachable!(),
        }
        let denied = ask_model(&base, "ses_private_after_edit", &work, &requests).await;
        assert!(!names(&denied).contains(&"alpha_echo"), "{change}");
        assert_eq!(
            list_mcp(&base, &work).await.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "{change}"
        );
        if change == "disable" {
            let mut writer = McpConfigStore::open(&private_db).unwrap();
            writer
                .set_enabled(&owner, "alpha", true, 2, |candidate| candidate == &owner)
                .unwrap();
            let still_denied =
                ask_model(&base, "ses_private_after_reenable", &work, &requests).await;
            assert!(!names(&still_denied).contains(&"alpha_echo"));
        }
        if change == "missing" {
            assert!(!private_db.exists());
        }
        drop(child);
        mcp_task.abort();
        model_task.abort();
    }
}

#[test]
fn private_restore_rejects_conflicting_modes_before_creating_database() {
    let temp = TempDir::new().unwrap();
    let session_db = temp.path().join("session.sqlite");
    let private_db = temp.path().join("private.sqlite");
    let result = Command::new(env!("CARGO_BIN_EXE_linden-core"))
        .args(["serve", "--database"])
        .arg(&session_db)
        .arg("--mcp-private-db")
        .arg(&private_db)
        .args(["--mcp-profile-id", "account-a", "--mcp-config"])
        .arg(temp.path().join("mcp.jsonc"))
        .args(["--mcp-format", "opencode-jsonc"])
        .env_clear()
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("cannot be combined"));
    assert!(!session_db.exists());
    assert!(!private_db.exists());
}

#[test]
fn private_restore_rejects_desktop_host_before_model_or_database_access() {
    let temp = TempDir::new().unwrap();
    let engine_root = temp.path().join("engine/616263");
    std::fs::create_dir_all(&engine_root).unwrap();
    let session_db = temp.path().join("session.sqlite");
    let private_db = temp.path().join("private.sqlite");
    let result = Command::new(env!("CARGO_BIN_EXE_linden-core"))
        .args(["serve", "--database"])
        .arg(&session_db)
        .arg("--mcp-private-db")
        .arg(&private_db)
        .args(["--mcp-profile-id", "account-a", "--desktop-host", "on"])
        .current_dir(&engine_root)
        .env_clear()
        .env("LINDEN_HTTP_PASSWORD", "fixture-only-password")
        .env("XDG_CONFIG_HOME", engine_root.join("config"))
        .env("XDG_DATA_HOME", engine_root.join("data"))
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("--desktop-host"));
    assert!(!session_db.exists());
    assert!(!private_db.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_restore_does_not_create_a_missing_config_database() {
    let temp = TempDir::new().unwrap();
    let private = temp.path().join("private");
    std::fs::create_dir(&private).unwrap();
    std::fs::set_permissions(&private, std::fs::Permissions::from_mode(0o700)).unwrap();
    let private_db = private.join("missing.sqlite");
    let (model_origin, requests, model_task) = model_server().await;
    let (child, base, stderr) = launch(
        &temp,
        "session.sqlite",
        &private_db,
        Some("account-a"),
        &model_origin,
    )
    .await;
    assert!(restore_log(stderr)
        .await
        .contains("Private MCP service restoration failed"));
    assert!(!private_db.exists());
    let work = temp.path().join("work");
    std::fs::create_dir(&work).unwrap();
    let response = list_mcp(&base, &work).await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let request = ask_model(&base, "ses_private_missing", &work, &requests).await;
    assert!(!names(&request).iter().any(|name| name.ends_with("_echo")));
    drop(child);
    model_task.abort();
}
