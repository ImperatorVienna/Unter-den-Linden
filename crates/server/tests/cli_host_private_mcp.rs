// These tests run MCP inside host-granted work folders, a coding feature.
#![cfg(feature = "coding")]
#![cfg(unix)]

#[path = "support/host.rs"]
mod host;

use host::Host;

use axum::body::Body;
use axum::http::header::{AUTHORIZATION, WWW_AUTHENTICATE};
use axum::http::{header, HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{
    extract::{Form, State},
    middleware::{from_fn_with_state, Next},
    response::IntoResponse,
    Json, Router,
};
use linden_mcp_config::{
    store::{ConfigDestination, ConfigScope, McpConfigStore},
    PersistedOAuthCredentials,
};
use linden_mcp_import::{
    parse_import, DecisionKind, ImportDecision, ImportFormat, ImportOrigin, Platform,
};
use rmcp::{
    model::{
        CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, ListToolsResult,
        ServerCapabilities, ServerConfig, Tool,
    },
    service::{RequestContext, RoleServer},
    transport::auth::CredentialStore,
    transport::streamable_http_server::{
        session::local::LocalSessionManager, StreamableHttpServerConfig, StreamableHttpService,
    },
    ServerHandler,
};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::process::{Child, ChildStderr, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use uuid::Uuid;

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
struct FakeMcp {
    listed: Arc<AtomicUsize>,
    called: Option<Arc<AtomicUsize>>,
    initial_gate: Option<Arc<FixtureGate>>,
    call_gate: Option<Arc<CallGate>>,
}

struct CallGate {
    started: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
}

impl Default for CallGate {
    fn default() -> Self {
        Self {
            started: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        }
    }
}
impl ServerHandler for FakeMcp {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        _request: Option<rmcp::model::PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        let prior = self.listed.fetch_add(1, Ordering::SeqCst);
        if prior == 0 {
            if let Some(gate) = &self.initial_gate {
                gate.started.notify_one();
                gate.resume.notified().await;
            }
        }
        Ok(ListToolsResult::with_all_items(vec![Tool::new(
            "echo",
            "Local fixture",
            Arc::new(Default::default()),
        )]))
    }

    async fn call_tool(
        &self,
        _request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, rmcp::ErrorData> {
        if let Some(called) = &self.called {
            called.fetch_add(1, Ordering::SeqCst);
        }
        if let Some(gate) = &self.call_gate {
            gate.started.add_permits(1);
            gate.release.acquire().await.unwrap().forget();
            return Ok(CallToolResult::success(vec![ContentBlock::text("old-generation")]).into());
        }
        Ok(CallToolResult::default().into())
    }
}

fn exchange(stream: &mut Host, request: Value) -> Value {
    let bytes = serde_json::to_vec(&request).unwrap();
    stream
        .write_all(&(bytes.len() as u32).to_be_bytes())
        .unwrap();
    stream.write_all(&bytes).unwrap();
    let mut length = [0; 4];
    stream.read_exact(&mut length).unwrap();
    let mut response = vec![0; u32::from_be_bytes(length) as usize];
    stream.read_exact(&mut response).unwrap();
    serde_json::from_slice(&response).unwrap()
}

fn framed(request: Value) -> Vec<u8> {
    let bytes = serde_json::to_vec(&request).unwrap();
    let mut frame = (bytes.len() as u32).to_be_bytes().to_vec();
    frame.extend(bytes);
    frame
}

fn read_response(stream: &mut Host) -> Value {
    let mut length = [0; 4];
    stream.read_exact(&mut length).unwrap();
    let mut response = vec![0; u32::from_be_bytes(length) as usize];
    stream.read_exact(&mut response).unwrap();
    serde_json::from_slice(&response).unwrap()
}

fn exchange_raw(stream: &mut Host, bytes: &[u8]) -> Value {
    stream
        .write_all(&(bytes.len() as u32).to_be_bytes())
        .unwrap();
    stream.write_all(bytes).unwrap();
    let mut length = [0; 4];
    stream.read_exact(&mut length).unwrap();
    let mut response = vec![0; u32::from_be_bytes(length) as usize];
    stream.read_exact(&mut response).unwrap();
    serde_json::from_slice(&response).unwrap()
}

async fn fake_mcp(
    initial_gate: Option<Arc<FixtureGate>>,
) -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let fixture = FakeMcp {
        listed: calls.clone(),
        called: None,
        initial_gate,
        call_gate: None,
    };
    let service: StreamableHttpService<FakeMcp, LocalSessionManager> = StreamableHttpService::new(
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
    (url, calls, task)
}

async fn fake_mcp_with_call_gate(
    gate: Arc<CallGate>,
) -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let called = Arc::new(AtomicUsize::new(0));
    let fixture = FakeMcp {
        listed: Arc::new(AtomicUsize::new(0)),
        called: Some(called.clone()),
        initial_gate: None,
        call_gate: Some(gate),
    };
    let service: StreamableHttpService<FakeMcp, LocalSessionManager> = StreamableHttpService::new(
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
    (url, called, task)
}

async fn fake_model() -> (String, Arc<Mutex<Vec<Value>>>, tokio::task::JoinHandle<()>) {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let recorded = requests.clone();
    let app = Router::new()
        .route(
            "/v1/models",
            axum::routing::get(|| async {
                Json(json!({"data":[{"id":"fixture-model","name":"Fixture Model","category":"text_generation","provider":"linden","protocol":"chat_completions","context_limit":4096,"output_limit":512,"tools":true,"input_modalities":["text"]}]}))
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
                            "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n",
                            "data: [DONE]\n\n"
                        )),
                    )
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (origin, requests, task)
}

async fn fake_calling_model() -> (String, Arc<Mutex<Vec<Value>>>, tokio::task::JoinHandle<()>) {
    fake_calling_model_for("demo_echo").await
}

async fn fake_calling_model_for(
    tool_name: &str,
) -> (String, Arc<Mutex<Vec<Value>>>, tokio::task::JoinHandle<()>) {
    let tool_name = tool_name.to_owned();
    let first_tool_call = Arc::new(AtomicBool::new(true));
    let requests = Arc::new(Mutex::new(Vec::new()));
    let recorded = requests.clone();
    let app = Router::new()
        .route(
            "/v1/models",
            get(|| async {
                Json(json!({"data":[{
                    "id":"fixture-model","name":"Fixture Model",
                    "category":"text_generation","provider":"linden",
                    "protocol":"chat_completions","context_limit":4096,
                    "output_limit":512,"tools":true,"input_modalities":["text"]
                }]}))
            }),
        )
        .route(
            "/v1/chat/completions",
            post(move |headers: HeaderMap, Json(request): Json<Value>| {
                let recorded = recorded.clone();
                let tool_name = tool_name.clone();
                let first_tool_call = first_tool_call.clone();
                async move {
                    assert_eq!(headers[header::AUTHORIZATION], "Bearer fixture-model-bearer");
                    let answered = request["messages"]
                        .as_array()
                        .is_some_and(|messages| messages.iter().any(|message| message["role"] == "tool"));
                    recorded.lock().unwrap().push(request);
                    let frame = if answered || !first_tool_call.swap(false, Ordering::SeqCst) {
                        json!({"choices":[{"delta":{"content":"tool completed"},"finish_reason":"stop"}]})
                    } else {
                        json!({"choices":[{"delta":{"tool_calls":[{
                            "index":0,
                            "id":"call_private_oauth",
                            "function":{"name":tool_name,"arguments":"{}"}
                        }]},"finish_reason":"tool_calls"}]})
                    };
                    (
                        [(header::CONTENT_TYPE, "text/event-stream")],
                        Body::from(format!("data: {frame}\n\ndata: [DONE]\n\n")),
                    )
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (origin, requests, task)
}

async fn ask_model(
    base: &str,
    session_id: &str,
    work: &std::path::Path,
    requests: &Arc<Mutex<Vec<Value>>>,
) -> Value {
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let before = requests.lock().unwrap().len();
    let created = client
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some("fixture-control-password"))
        .json(&json!({"id":session_id,"folders":[work],"approvalMode":"ask"}))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::OK);
    let selected = client
        .post(format!("{base}/api/linden/session/{session_id}/agent"))
        .basic_auth("linden", Some("fixture-control-password"))
        .json(&json!({"agent":"engineering"}))
        .send()
        .await
        .unwrap();
    if selected.status() == StatusCode::SERVICE_UNAVAILABLE {
        let _ = selected.text().await.unwrap();
        assert_eq!(requests.lock().unwrap().len(), before);
        return Value::Null;
    }
    assert_eq!(selected.status(), StatusCode::NO_CONTENT);
    let inbox = client.post(format!("{base}/api/linden/session/{session_id}/inbox"))
        .basic_auth("linden", Some("fixture-control-password"))
        .json(&json!({"id":format!("msg_{session_id}"),"kind":"user","payload":{"text":"hello"},"delivery":"queue"}))
        .send().await.unwrap();
    assert_eq!(inbox.status(), StatusCode::OK);
    let turn = client
        .post(format!("{base}/api/linden/session/{session_id}/turn"))
        .basic_auth("linden", Some("fixture-control-password"))
        .send()
        .await
        .unwrap();
    if turn.status() == StatusCode::SERVICE_UNAVAILABLE {
        let _ = turn.text().await.unwrap();
        assert_eq!(
            requests.lock().unwrap().len(),
            before,
            "Work without a host lease must not call the model"
        );
        return Value::Null;
    }
    assert_eq!(turn.status(), StatusCode::ACCEPTED);
    for _ in 0..100 {
        if let Some(value) = requests.lock().unwrap().get(before).cloned() {
            return value;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("local fake model did not receive a request")
}

async fn launch_private_cli(
    temp: &TempDir,
    private_db: &std::path::Path,
    model_origin: &str,
) -> (ChildGuard, Host, String, ChildStderr) {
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
        .arg(temp.path().join("sessions.sqlite"))
        .args([
            "--model-origin",
            model_origin,
            "--model-id",
            "fixture-model",
            "--model-protocol",
            "chat_completions",
        ])
        .arg("--mcp-private-db")
        .arg(private_db)
        .args(["--mcp-profile-id", "account-a"])
        .current_dir(temp.path())
        .env_clear()
        .env("XDG_DATA_HOME", temp.path().join("data"))
        .env("npm_config_git", "/usr/bin/git")
        .env("LINDEN_HTTP_PASSWORD", "fixture-control-password")
        .env("LINDEN_MODEL_BEARER", "fixture-model-bearer")
        .env("LINDEN_AGENT_SNAPSHOT", r#"{"agents":{}}"#)
        .stderr(Stdio::piped());
    let (mut child, host, base) = host::spawn(&mut command);
    let stderr = child.stderr.take().unwrap();
    (ChildGuard(child), host, base, stderr)
}

fn tool_names(request: &Value) -> Vec<&str> {
    request["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|tool| tool["function"]["name"].as_str())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_mcp_draft_commit_reconcile_and_host_disconnect_are_live() {
    let temp = TempDir::new().unwrap();
    let private = temp.path().join("private");
    std::fs::create_dir(&private).unwrap();
    std::fs::set_permissions(&private, std::fs::Permissions::from_mode(0o700)).unwrap();
    let private_db = private.join("mcp.sqlite");
    let work = temp.path().join("work");
    std::fs::create_dir(&work).unwrap();
    let gate = Arc::new(FixtureGate::default());
    let (mcp_url, listed, mcp_task) = fake_mcp(Some(gate.clone())).await;
    let scope = ConfigScope {
        profile_id: "account-a".into(),
        destination: ConfigDestination::Account,
    };
    let source = json!({"mcp":{"servers":{"seed":{"type":"remote","url":&mcp_url}}}}).to_string();
    let parsed = parse_import(
        ImportFormat::OpenCodeJsonc,
        source.as_bytes(),
        ImportOrigin::Pasted,
    )
    .unwrap();
    McpConfigStore::open(&private_db)
        .unwrap()
        .commit(
            &scope,
            &parsed,
            &[ImportDecision {
                name: "seed".into(),
                kind: DecisionKind::Create,
            }],
            0,
            Platform::Desktop,
            |candidate| candidate == &scope,
        )
        .unwrap();
    let (model_origin, requests, model_task) = fake_model().await;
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
        .arg(temp.path().join("sessions.sqlite"))
        .args([
            "--model-origin",
            &model_origin,
            "--model-id",
            "fixture-model",
            "--model-protocol",
            "chat_completions",
        ])
        .arg("--mcp-private-db")
        .arg(&private_db)
        .args(["--mcp-profile-id", "account-a"])
        .current_dir(temp.path())
        .env_clear()
        .env("XDG_DATA_HOME", temp.path().join("data"))
        .env("npm_config_git", "/usr/bin/git")
        .env("LINDEN_HTTP_PASSWORD", "fixture-control-password")
        .env("LINDEN_MODEL_BEARER", "fixture-model-bearer")
        .env("LINDEN_AGENT_SNAPSHOT", r#"{"agents":{}}"#)
        .stderr(Stdio::piped());
    let (mut child, mut host, base) = host::spawn(&mut command);
    let mut stderr = child.stderr.take().unwrap();
    let mut _child = ChildGuard(child);
    tokio::time::timeout(Duration::from_secs(5), gate.started.notified())
        .await
        .expect("initial private MCP reconcile reached the slow local fixture");
    let info = tokio::time::timeout(
        Duration::from_secs(2),
        reqwest::Client::new()
            .get(format!("{base}/api/linden/info"))
            .basic_auth("linden", Some("fixture-control-password"))
            .send(),
    )
    .await
    .expect("HTTP should respond while initial MCP reconcile is pending")
    .unwrap();
    assert_eq!(info.status(), StatusCode::OK);
    gate.resume.notify_one();
    let grant_id = Uuid::new_v4().to_string();
    assert_eq!(
        exchange(
            &mut host,
            json!({"v":1,"id":"grant","op":"grant_work_root","lease_id":grant_id,"path":work})
        )["ok"],
        true
    );
    let secret = "fixture-sensitive-header-value";
    // Basic management cannot write the private profile store.
    let mut basic_url = reqwest::Url::parse(&format!("{base}/api/linden/mcp/alpha")).unwrap();
    basic_url
        .query_pairs_mut()
        .append_pair("location[directory]", work.to_str().unwrap());
    let basic_add = reqwest::Client::new()
        .put(basic_url)
        .basic_auth("linden", Some("fixture-control-password"))
        .json(&json!({"config":{"type":"remote","url":&mcp_url,"headers":{"X-Private":secret}}}))
        .send()
        .await
        .unwrap();
    assert_eq!(basic_add.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(!basic_add.text().await.unwrap().contains(secret));
    let malformed_secret = "fixture-malformed-secret";
    let invalid = exchange(
        &mut host,
        json!({"v":1,"id":"invalid-preview","op":"preview_mcp_import","format":"opencode-jsonc","content":malformed_secret}),
    );
    assert_eq!(invalid["code"], "invalid_import");
    assert!(!invalid.to_string().contains(malformed_secret));
    let many = (0..1200)
        .map(|index| {
            (
                format!("bulk_{index}"),
                json!({"type":"remote","url":"http://127.0.0.1:1/mcp","disabled":true}),
            )
        })
        .collect::<serde_json::Map<String, Value>>();
    let oversized = exchange(
        &mut host,
        json!({"v":1,"id":"large-preview","op":"preview_mcp_import","format":"opencode-jsonc","content":json!({"mcp":{"servers":many}}).to_string()}),
    );
    assert_eq!(oversized["code"], "preview_too_large", "{oversized}");
    // The oversized preview is a bounded error, not a dropped host channel.
    let input = json!({"mcp":{"servers":{"alpha":{"type":"remote","url":mcp_url,"headers":{"X-Private":secret}}}}}).to_string();
    let preview = exchange(
        &mut host,
        json!({"v":1,"id":"preview","op":"preview_mcp_import","format":"opencode-jsonc","content":input}),
    );
    assert_eq!(preview["ok"], true, "{preview}");
    assert!(!preview.to_string().contains(secret));
    assert_eq!(preview["data"]["entries"][0]["name"], "alpha");
    let committed = exchange(
        &mut host,
        json!({"v":1,"id":"commit","op":"commit_mcp_import","draft_id":preview["data"]["draft_id"],"expected_revision":preview["data"]["expected_revision"],"decisions":[{"name":"alpha","kind":"create"}]}),
    );
    assert_eq!(committed["ok"], true, "{committed}");
    assert_eq!(committed["data"]["synchronized"], true, "{committed}");
    assert!(!committed.to_string().contains(secret));
    assert!(listed.load(Ordering::SeqCst) > 0);
    let with_lease = ask_model(&base, "ses_with_lease", &work, &requests).await;
    assert!(
        tool_names(&with_lease).contains(&"alpha_echo"),
        "{with_lease}"
    );
    assert_eq!(
        exchange(
            &mut host,
            json!({"v":1,"id":"revoke","op":"revoke_work_root","lease_id":grant_id})
        )["ok"],
        true
    );
    let no_lease = ask_model(&base, "ses_no_lease", &work, &requests).await;
    assert!(!tool_names(&no_lease).contains(&"alpha_echo"));
    let new_lease_id = Uuid::new_v4().to_string();
    assert_eq!(
        exchange(
            &mut host,
            json!({"v":1,"id":"regrant","op":"grant_work_root","lease_id":new_lease_id,"path":work})
        )["ok"],
        true
    );
    let with_new_lease = ask_model(&base, "ses_new_lease", &work, &requests).await;
    assert!(tool_names(&with_new_lease).contains(&"alpha_echo"));
    // Ending the host channel revokes the lease and stops the engine.
    host.close_input();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while _child.0.try_wait().unwrap().is_none() {
        assert!(
            std::time::Instant::now() < deadline,
            "ending the host channel must stop the engine"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    mcp_task.abort();
    model_task.abort();
    drop(_child);
    let mut diagnostic_output = String::new();
    stderr.read_to_string(&mut diagnostic_output).unwrap();
    assert!(!diagnostic_output.contains(secret));
    assert!(!diagnostic_output.contains(malformed_secret));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_mcp_enable_disable_is_revisioned_live_and_persists_restart() {
    let temp = TempDir::new().unwrap();
    let private = temp.path().join("private");
    std::fs::create_dir(&private).unwrap();
    std::fs::set_permissions(&private, std::fs::Permissions::from_mode(0o700)).unwrap();
    let private_db = private.join("mcp.sqlite");
    let work = temp.path().join("work");
    std::fs::create_dir(&work).unwrap();
    let (mcp_url, listed, mcp_task) = fake_mcp(None).await;
    let (model_origin, requests, model_task) = fake_model().await;
    let scope = ConfigScope {
        profile_id: "account-a".into(),
        destination: ConfigDestination::Account,
    };
    let source = json!({"mcp":{"servers":{"alpha":{"type":"remote","url":mcp_url}}}}).to_string();
    let parsed = parse_import(
        ImportFormat::OpenCodeJsonc,
        source.as_bytes(),
        ImportOrigin::Pasted,
    )
    .unwrap();
    let initial = McpConfigStore::open(&private_db)
        .unwrap()
        .commit(
            &scope,
            &parsed,
            &[ImportDecision {
                name: "alpha".into(),
                kind: DecisionKind::Create,
            }],
            0,
            Platform::Desktop,
            |candidate| candidate == &scope,
        )
        .unwrap();
    let first_revision = initial.revision;
    let other_scope = ConfigScope {
        profile_id: "account-b".into(),
        destination: ConfigDestination::Account,
    };
    let other_source = json!({"mcp":{"servers":{
        "beta":{"type":"remote","url":"http://127.0.0.1:9/mcp","disabled":true}
    }}})
    .to_string();
    let other_parsed = parse_import(
        ImportFormat::OpenCodeJsonc,
        other_source.as_bytes(),
        ImportOrigin::Pasted,
    )
    .unwrap();
    McpConfigStore::open(&private_db)
        .unwrap()
        .commit(
            &other_scope,
            &other_parsed,
            &[ImportDecision {
                name: "beta".into(),
                kind: DecisionKind::Create,
            }],
            0,
            Platform::Desktop,
            |candidate| candidate == &other_scope,
        )
        .unwrap();
    let (child, mut host, base, _stderr) =
        launch_private_cli(&temp, &private_db, &model_origin).await;
    let grant_id = Uuid::new_v4().to_string();
    assert_eq!(
        exchange(
            &mut host,
            json!({"v":1,"id":"grant","op":"grant_work_root","lease_id":grant_id,"path":work})
        )["ok"],
        true
    );
    let first = ask_model(&base, "ses_toggle_first", &work, &requests).await;
    assert!(tool_names(&first).contains(&"alpha_echo"));
    let disabled = exchange(
        &mut host,
        json!({"v":1,"id":"disable","op":"set_mcp_enabled","service_id":"alpha","enabled":false,"expected_revision":first_revision}),
    );
    assert_eq!(disabled["ok"], true, "{disabled}");
    assert_eq!(disabled["data"]["changed"], true);
    assert_eq!(disabled["data"]["synchronized"], true);
    assert_eq!(disabled["data"]["enabled"], false);
    let second_revision = disabled["data"]["revision"].as_u64().unwrap();
    assert!(second_revision > first_revision);
    let second = ask_model(&base, "ses_toggle_disabled", &work, &requests).await;
    assert!(!tool_names(&second).contains(&"alpha_echo"));
    let stale = exchange(
        &mut host,
        json!({"v":1,"id":"stale","op":"set_mcp_enabled","service_id":"alpha","enabled":true,"expected_revision":first_revision}),
    );
    assert_eq!(stale["code"], "invalid_decision_or_revision");
    let no_op = exchange(
        &mut host,
        json!({"v":1,"id":"no-op","op":"set_mcp_enabled","service_id":"alpha","enabled":false,"expected_revision":second_revision}),
    );
    assert_eq!(no_op["ok"], true, "{no_op}");
    assert_eq!(no_op["data"]["changed"], false);
    assert_eq!(no_op["data"]["revision"], second_revision);
    assert_eq!(no_op["data"]["synchronized"], true);
    let listed_before_enable = listed.load(Ordering::SeqCst);
    let enabled = exchange(
        &mut host,
        json!({"v":1,"id":"enable","op":"set_mcp_enabled","service_id":"alpha","enabled":true,"expected_revision":second_revision}),
    );
    assert_eq!(enabled["ok"], true, "{enabled}");
    assert_eq!(enabled["data"]["changed"], true);
    assert_eq!(enabled["data"]["synchronized"], true);
    let third_revision = enabled["data"]["revision"].as_u64().unwrap();
    assert!(third_revision > second_revision);
    assert!(listed.load(Ordering::SeqCst) > listed_before_enable);
    let third = ask_model(&base, "ses_toggle_enabled", &work, &requests).await;
    assert!(tool_names(&third).contains(&"alpha_echo"));
    let repeated = exchange(
        &mut host,
        json!({"v":1,"id":"repeat","op":"set_mcp_enabled","service_id":"alpha","enabled":true,"expected_revision":third_revision}),
    );
    assert_eq!(repeated["data"]["changed"], false);
    assert_eq!(repeated["data"]["revision"], third_revision);
    assert_eq!(repeated["data"]["synchronized"], true);
    let after_no_op = ask_model(&base, "ses_toggle_no_op", &work, &requests).await;
    assert!(tool_names(&after_no_op).contains(&"alpha_echo"));
    let unknown = exchange(
        &mut host,
        json!({"v":1,"id":"other-account","op":"set_mcp_enabled","service_id":"beta","enabled":true,"expected_revision":third_revision}),
    );
    assert_eq!(unknown["code"], "service_not_found");
    let other_unchanged = McpConfigStore::open(&private_db)
        .unwrap()
        .snapshot(&other_scope, |candidate| candidate == &other_scope)
        .unwrap();
    assert!(!other_unchanged.services["beta"].enabled);
    let malformed = exchange(
        &mut host,
        json!({"v":1,"id":"malformed","op":"set_mcp_enabled","service_id":"alpha","enabled":false,"expected_revision":third_revision,"profile_id":"another-account"}),
    );
    assert_eq!(malformed["code"], "invalid_request");
    drop(host);
    drop(child);
    let persisted = McpConfigStore::open(&private_db)
        .unwrap()
        .snapshot(&scope, |candidate| candidate == &scope)
        .unwrap();
    assert_eq!(persisted.revision, third_revision);
    assert!(persisted.services["alpha"].enabled);

    let (child, mut host, base, _stderr) =
        launch_private_cli(&temp, &private_db, &model_origin).await;
    let grant_id = Uuid::new_v4().to_string();
    assert_eq!(
        exchange(
            &mut host,
            json!({"v":1,"id":"regrant","op":"grant_work_root","lease_id":grant_id,"path":work})
        )["ok"],
        true
    );
    let after_restart = ask_model(&base, "ses_toggle_restart", &work, &requests).await;
    assert!(tool_names(&after_restart).contains(&"alpha_echo"));
    drop(host);
    drop(child);
    mcp_task.abort();
    model_task.abort();
}

async fn approve_pending_tool(base: &str, session_id: &str) {
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let request_id = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let pending: Value = client
                .get(format!("{base}/api/linden/session/{session_id}/request"))
                .basic_auth("linden", Some("fixture-control-password"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if let Some(id) = pending["data"][0]["id"].as_str() {
                break id.to_owned();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("local tool approval request");
    let reply = client
        .post(format!(
            "{base}/api/linden/session/{session_id}/request/{request_id}/reply"
        ))
        .basic_auth("linden", Some("fixture-control-password"))
        .json(&json!({"response":{"decision":"once"}}))
        .send()
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::OK);
}

async fn wait_for_turn_to_settle(base: &str, session_id: &str) {
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let run: Value = client
                .get(format!("{base}/api/linden/session/{session_id}/run/latest"))
                .basic_auth("linden", Some("fixture-control-password"))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            if run["data"]["finishedAtMs"].as_i64().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("revoked local MCP call settled");
}

async fn private_mcp_inflight_revoke_reclaims_local_call(operation: &str) {
    let remove = operation == "remove";
    let replace = operation == "replace";
    let temp = TempDir::new().unwrap();
    let private = temp.path().join("private");
    std::fs::create_dir(&private).unwrap();
    std::fs::set_permissions(&private, std::fs::Permissions::from_mode(0o700)).unwrap();
    let private_db = private.join("mcp.sqlite");
    let work = temp.path().join("work");
    std::fs::create_dir(&work).unwrap();
    let gate = Arc::new(CallGate::default());
    let (alpha_url, called, alpha_task) = fake_mcp_with_call_gate(gate.clone()).await;
    let (seed_url, _, seed_task) = fake_mcp(None).await;
    let (model_origin, requests, model_task) = fake_calling_model_for("alpha_echo").await;
    let scope = ConfigScope {
        profile_id: "account-a".into(),
        destination: ConfigDestination::Account,
    };
    let source = json!({"mcp":{"servers":{
        "alpha":{"type":"remote","url":alpha_url},
        "seed":{"type":"remote","url":seed_url}
    }}})
    .to_string();
    let parsed = parse_import(
        ImportFormat::OpenCodeJsonc,
        source.as_bytes(),
        ImportOrigin::Pasted,
    )
    .unwrap();
    let revision = McpConfigStore::open(&private_db)
        .unwrap()
        .commit(
            &scope,
            &parsed,
            &[
                ImportDecision {
                    name: "alpha".into(),
                    kind: DecisionKind::Create,
                },
                ImportDecision {
                    name: "seed".into(),
                    kind: DecisionKind::Create,
                },
            ],
            0,
            Platform::Desktop,
            |candidate| candidate == &scope,
        )
        .unwrap()
        .revision;
    let (child, mut host, base, _stderr) =
        launch_private_cli(&temp, &private_db, &model_origin).await;
    assert_eq!(
        exchange(
            &mut host,
            json!({"v":1,"id":"grant","op":"grant_work_root","lease_id":Uuid::new_v4().to_string(),"path":work})
        )["ok"],
        true
    );
    let session_id = match operation {
        "disable" => "ses_disable_inflight",
        "remove" => "ses_remove_inflight",
        "replace" => "ses_replace_inflight",
        _ => panic!("unknown fixture operation"),
    };
    let first = ask_model(&base, session_id, &work, &requests).await;
    assert!(tool_names(&first).contains(&"alpha_echo"));
    assert!(tool_names(&first).contains(&"seed_echo"));
    approve_pending_tool(&base, session_id).await;
    tokio::time::timeout(Duration::from_secs(5), gate.started.acquire())
        .await
        .expect("fake MCP tool call reached the server")
        .unwrap()
        .forget();
    assert_eq!(called.load(Ordering::SeqCst), 1);
    let replacement_url = alpha_url.clone();
    let revoking = tokio::task::spawn_blocking(move || {
        let frame = if remove {
            json!({"v":1,"id":"revoke","op":"remove_mcp_service","service_id":"alpha","expected_revision":revision})
        } else if replace {
            let input =
                json!({"mcp":{"servers":{"alpha":{"type":"remote","url":replacement_url}}}})
                    .to_string();
            let preview = exchange(
                &mut host,
                json!({"v":1,"id":"preview","op":"preview_mcp_import","format":"opencode-jsonc","content":input}),
            );
            assert_eq!(preview["ok"], true, "{preview}");
            json!({"v":1,"id":"revoke","op":"commit_mcp_import","draft_id":preview["data"]["draft_id"],"expected_revision":revision,"decisions":[{"name":"alpha","kind":"replace"}]})
        } else {
            json!({"v":1,"id":"revoke","op":"set_mcp_enabled","service_id":"alpha","enabled":false,"expected_revision":revision})
        };
        let response = exchange(&mut host, frame);
        (host, response)
    });
    let (mut host, revoked) = tokio::time::timeout(Duration::from_secs(5), revoking)
        .await
        .expect("host revoke should cancel its local call, even while the remote handler waits")
        .unwrap();
    assert_eq!(revoked["ok"], true, "{revoked}");
    assert_eq!(revoked["data"]["synchronized"], true, "{revoked}");
    let next_revision = revoked["data"]["revision"].as_u64().unwrap();
    wait_for_turn_to_settle(&base, session_id).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let messages: Value = client
        .get(format!("{base}/api/linden/session/{session_id}/message"))
        .basic_auth("linden", Some("fixture-control-password"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!messages.to_string().contains("old-generation"));
    assert!(requests
        .lock()
        .unwrap()
        .iter()
        .all(|request| !request.to_string().contains("old-generation")));
    let after = ask_model(&base, "ses_after_inflight_revoke", &work, &requests).await;
    assert_eq!(tool_names(&after).contains(&"alpha_echo"), replace);
    assert!(tool_names(&after).contains(&"seed_echo"));
    let restored = if replace {
        None
    } else if remove {
        let input =
            json!({"mcp":{"servers":{"alpha":{"type":"remote","url":alpha_url}}}}).to_string();
        let preview = exchange(
            &mut host,
            json!({"v":1,"id":"preview","op":"preview_mcp_import","format":"opencode-jsonc","content":input}),
        );
        assert_eq!(preview["ok"], true, "{preview}");
        Some(exchange(
            &mut host,
            json!({"v":1,"id":"restore","op":"commit_mcp_import","draft_id":preview["data"]["draft_id"],"expected_revision":next_revision,"decisions":[{"name":"alpha","kind":"create"}]}),
        ))
    } else {
        Some(exchange(
            &mut host,
            json!({"v":1,"id":"restore","op":"set_mcp_enabled","service_id":"alpha","enabled":true,"expected_revision":next_revision}),
        ))
    };
    if let Some(restored) = restored {
        assert_eq!(restored["ok"], true, "{restored}");
        assert_eq!(restored["data"]["synchronized"], true, "{restored}");
        let new_grant = ask_model(&base, "ses_after_same_name_restore", &work, &requests).await;
        assert!(tool_names(&new_grant).contains(&"alpha_echo"));
        assert!(tool_names(&new_grant).contains(&"seed_echo"));
    }
    gate.release.add_permits(1);
    drop(host);
    drop(child);
    alpha_task.abort();
    seed_task.abort();
    model_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_mcp_disable_drains_old_local_tool_call() {
    private_mcp_inflight_revoke_reclaims_local_call("disable").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_mcp_remove_drains_old_local_tool_call() {
    private_mcp_inflight_revoke_reclaims_local_call("remove").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_mcp_replace_drains_old_local_tool_call() {
    private_mcp_inflight_revoke_reclaims_local_call("replace").await;
}

async fn private_mcp_unrelated_mutation_preserves_inflight_result(operation: &'static str) {
    let temp = TempDir::new().unwrap();
    let private = temp.path().join("private");
    std::fs::create_dir(&private).unwrap();
    std::fs::set_permissions(&private, std::fs::Permissions::from_mode(0o700)).unwrap();
    let private_db = private.join("mcp.sqlite");
    let work = temp.path().join("work");
    std::fs::create_dir(&work).unwrap();
    let gate = Arc::new(CallGate::default());
    let (seed_url, called, seed_task) = fake_mcp_with_call_gate(gate.clone()).await;
    let (other_url, _, other_task) = fake_mcp(None).await;
    let (model_origin, requests, model_task) = fake_calling_model_for("seed_echo").await;
    let scope = ConfigScope {
        profile_id: "account-a".into(),
        destination: ConfigDestination::Account,
    };
    let source = if operation == "create" {
        json!({"mcp":{"servers":{"seed":{"type":"remote","url":seed_url}}}})
    } else {
        json!({"mcp":{"servers":{
            "seed":{"type":"remote","url":seed_url},
            "other":{"type":"remote","url":other_url}
        }}})
    }
    .to_string();
    let parsed = parse_import(
        ImportFormat::OpenCodeJsonc,
        source.as_bytes(),
        ImportOrigin::Pasted,
    )
    .unwrap();
    let mut decisions = vec![ImportDecision {
        name: "seed".into(),
        kind: DecisionKind::Create,
    }];
    if operation != "create" {
        decisions.push(ImportDecision {
            name: "other".into(),
            kind: DecisionKind::Create,
        });
    }
    let revision = McpConfigStore::open(&private_db)
        .unwrap()
        .commit(
            &scope,
            &parsed,
            &decisions,
            0,
            Platform::Desktop,
            |candidate| candidate == &scope,
        )
        .unwrap()
        .revision;
    let (child, mut host, base, _stderr) =
        launch_private_cli(&temp, &private_db, &model_origin).await;
    assert_eq!(
        exchange(
            &mut host,
            json!({"v":1,"id":"grant","op":"grant_work_root","lease_id":Uuid::new_v4().to_string(),"path":work})
        )["ok"],
        true
    );
    let session_id = format!("ses_{operation}_unrelated");
    let first = ask_model(&base, &session_id, &work, &requests).await;
    assert!(tool_names(&first).contains(&"seed_echo"));
    approve_pending_tool(&base, &session_id).await;
    tokio::time::timeout(Duration::from_secs(5), gate.started.acquire())
        .await
        .expect("seed call reached local MCP")
        .unwrap()
        .forget();
    assert_eq!(called.load(Ordering::SeqCst), 1);
    let mutating = tokio::task::spawn_blocking(move || {
        let frame = match operation {
            "create" | "skip" | "replace" => {
                let input = json!({"mcp":{"servers":{"other":{"type":"remote","url":other_url}}}})
                    .to_string();
                let preview = exchange(
                    &mut host,
                    json!({"v":1,"id":"preview","op":"preview_mcp_import","format":"opencode-jsonc","content":input}),
                );
                assert_eq!(preview["ok"], true, "{preview}");
                json!({"v":1,"id":"change","op":"commit_mcp_import","draft_id":preview["data"]["draft_id"],"expected_revision":revision,"decisions":[{"name":"other","kind":operation}]})
            }
            "disable" => {
                json!({"v":1,"id":"change","op":"set_mcp_enabled","service_id":"other","enabled":false,"expected_revision":revision})
            }
            "remove" => {
                json!({"v":1,"id":"change","op":"remove_mcp_service","service_id":"other","expected_revision":revision})
            }
            _ => panic!("unknown fixture operation"),
        };
        let changed = exchange(&mut host, frame);
        (host, changed)
    });
    let (host, changed) = tokio::time::timeout(Duration::from_secs(5), mutating)
        .await
        .expect("unrelated mutation completed")
        .unwrap();
    assert_eq!(changed["ok"], true, "{changed}");
    assert_eq!(changed["data"]["synchronized"], true, "{changed}");
    gate.release.add_permits(1);
    wait_for_turn_to_settle(&base, &session_id).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let messages: Value = client
        .get(format!("{base}/api/linden/session/{session_id}/message"))
        .basic_auth("linden", Some("fixture-control-password"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        messages.to_string().contains("old-generation"),
        "{operation}: {messages}"
    );
    assert!(
        requests
            .lock()
            .unwrap()
            .iter()
            .any(|request| request.to_string().contains("old-generation")),
        "{operation}: model did not receive the unchanged service result"
    );
    let after = ask_model(
        &base,
        &format!("ses_after_{operation}_other"),
        &work,
        &requests,
    )
    .await;
    assert!(tool_names(&after).contains(&"seed_echo"));
    drop(host);
    drop(child);
    seed_task.abort();
    other_task.abort();
    model_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_mcp_create_preserves_unrelated_inflight_result() {
    private_mcp_unrelated_mutation_preserves_inflight_result("create").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_mcp_skip_preserves_unrelated_inflight_result() {
    private_mcp_unrelated_mutation_preserves_inflight_result("skip").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_mcp_disable_other_preserves_unrelated_inflight_result() {
    private_mcp_unrelated_mutation_preserves_inflight_result("disable").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_mcp_remove_other_preserves_unrelated_inflight_result() {
    private_mcp_unrelated_mutation_preserves_inflight_result("remove").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_mcp_replace_other_preserves_unrelated_inflight_result() {
    private_mcp_unrelated_mutation_preserves_inflight_result("replace").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_mcp_unrelated_inflight_result_denied_after_exact_lease_revoke() {
    let temp = TempDir::new().unwrap();
    let private = temp.path().join("private");
    std::fs::create_dir(&private).unwrap();
    std::fs::set_permissions(&private, std::fs::Permissions::from_mode(0o700)).unwrap();
    let private_db = private.join("mcp.sqlite");
    let work = temp.path().join("work");
    std::fs::create_dir(&work).unwrap();
    let gate = Arc::new(CallGate::default());
    let (seed_url, _, seed_task) = fake_mcp_with_call_gate(gate.clone()).await;
    let (model_origin, requests, model_task) = fake_calling_model_for("seed_echo").await;
    let scope = ConfigScope {
        profile_id: "account-a".into(),
        destination: ConfigDestination::Account,
    };
    let source = json!({"mcp":{"servers":{"seed":{"type":"remote","url":seed_url}}}}).to_string();
    let parsed = parse_import(
        ImportFormat::OpenCodeJsonc,
        source.as_bytes(),
        ImportOrigin::Pasted,
    )
    .unwrap();
    McpConfigStore::open(&private_db)
        .unwrap()
        .commit(
            &scope,
            &parsed,
            &[ImportDecision {
                name: "seed".into(),
                kind: DecisionKind::Create,
            }],
            0,
            Platform::Desktop,
            |candidate| candidate == &scope,
        )
        .unwrap();
    let (child, mut host, base, _stderr) =
        launch_private_cli(&temp, &private_db, &model_origin).await;
    let lease_id = Uuid::new_v4().to_string();
    assert_eq!(
        exchange(
            &mut host,
            json!({"v":1,"id":"grant","op":"grant_work_root","lease_id":lease_id,"path":work})
        )["ok"],
        true
    );
    let session_id = "ses_exact_lease_revoked_inflight";
    let first = ask_model(&base, session_id, &work, &requests).await;
    assert!(tool_names(&first).contains(&"seed_echo"));
    approve_pending_tool(&base, session_id).await;
    tokio::time::timeout(Duration::from_secs(5), gate.started.acquire())
        .await
        .expect("seed call reached local MCP")
        .unwrap()
        .forget();
    let revoked = exchange(
        &mut host,
        json!({"v":1,"id":"revoke","op":"revoke_work_root","lease_id":lease_id}),
    );
    assert_eq!(revoked["ok"], true, "{revoked}");
    // A new lease for the same path must not revive the old call.
    let regranted = exchange(
        &mut host,
        json!({"v":1,"id":"regrant","op":"grant_work_root","lease_id":Uuid::new_v4().to_string(),"path":work}),
    );
    assert_eq!(regranted["ok"], true, "{regranted}");
    gate.release.add_permits(1);
    wait_for_turn_to_settle(&base, session_id).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let messages: Value = client
        .get(format!("{base}/api/linden/session/{session_id}/message"))
        .basic_auth("linden", Some("fixture-control-password"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        !messages.to_string().contains("old-generation"),
        "{messages}"
    );
    assert!(requests
        .lock()
        .unwrap()
        .iter()
        .all(|request| !request.to_string().contains("old-generation")));
    drop(host);
    drop(child);
    seed_task.abort();
    model_task.abort();
}

async fn wait_account_mcp_connected(base: &str, work: &std::path::Path, name: &str) {
    let mut url = reqwest::Url::parse(&format!("{base}/api/linden/mcp")).unwrap();
    url.query_pairs_mut()
        .append_pair("location[directory]", work.to_str().unwrap());
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let mut last = Value::Null;
    for _ in 0..100 {
        last = client
            .get(url.clone())
            .basic_auth("linden", Some("fixture-control-password"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if last["data"].as_array().is_some_and(|services| {
            services.iter().any(|service| {
                service["name"] == name && service["status"]["status"] == "connected"
            })
        }) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("private MCP service did not become connected: {last}");
}

async fn account_mcp_names(base: &str, work: &std::path::Path) -> Vec<String> {
    let mut url = reqwest::Url::parse(&format!("{base}/api/linden/mcp")).unwrap();
    url.query_pairs_mut()
        .append_pair("location[directory]", work.to_str().unwrap());
    let response = reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .get(url)
        .basic_auth("linden", Some("fixture-control-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let list: Value = response.json().await.unwrap();
    list["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["name"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_mcp_remove_is_scoped_revisioned_live_and_persists_restart() {
    let temp = TempDir::new().unwrap();
    let private = temp.path().join("private");
    std::fs::create_dir(&private).unwrap();
    std::fs::set_permissions(&private, std::fs::Permissions::from_mode(0o700)).unwrap();
    let private_db = private.join("mcp.sqlite");
    let work = temp.path().join("work");
    std::fs::create_dir(&work).unwrap();
    let (mcp_url, _, mcp_task) = fake_mcp(None).await;
    let (model_origin, requests, model_task) = fake_model().await;
    let scope = ConfigScope {
        profile_id: "account-a".into(),
        destination: ConfigDestination::Account,
    };
    let source = json!({"mcp":{"servers":{
        "alpha":{"type":"remote","url":mcp_url},
        "seed":{"type":"remote","url":mcp_url}
    }}})
    .to_string();
    let parsed = parse_import(
        ImportFormat::OpenCodeJsonc,
        source.as_bytes(),
        ImportOrigin::Pasted,
    )
    .unwrap();
    let mut store = McpConfigStore::open(&private_db).unwrap();
    let initial = store
        .commit(
            &scope,
            &parsed,
            &[
                ImportDecision {
                    name: "alpha".into(),
                    kind: DecisionKind::Create,
                },
                ImportDecision {
                    name: "seed".into(),
                    kind: DecisionKind::Create,
                },
            ],
            0,
            Platform::Desktop,
            |candidate| candidate == &scope,
        )
        .unwrap();
    let first_revision = initial.revision;
    let other_scope = ConfigScope {
        profile_id: "account-b".into(),
        destination: ConfigDestination::Account,
    };
    let other_source = json!({"mcp":{"servers":{
        "beta":{"type":"remote","url":"http://127.0.0.1:9/mcp","disabled":true}
    }}})
    .to_string();
    let other_parsed = parse_import(
        ImportFormat::OpenCodeJsonc,
        other_source.as_bytes(),
        ImportOrigin::Pasted,
    )
    .unwrap();
    store
        .commit(
            &other_scope,
            &other_parsed,
            &[ImportDecision {
                name: "beta".into(),
                kind: DecisionKind::Create,
            }],
            0,
            Platform::Desktop,
            |candidate| candidate == &other_scope,
        )
        .unwrap();
    let other_before = store
        .snapshot(&other_scope, |candidate| candidate == &other_scope)
        .unwrap()
        .revision;
    drop(store);

    // A synthetic private grant proves that the service FK cascade removes
    // the credential row in the same transaction as its declaration.
    let synthetic = r#"{"fixture":"synthetic-oauth-record"}"#;
    let db = rusqlite::Connection::open(&private_db).unwrap();
    assert_eq!(
        db.execute(
            "INSERT INTO mcp_oauth_credentials
             (scope_key,service_id,authorization_id,payload_json,write_id)
             SELECT scope_key,service_id,authorization_id,?1,lower(hex(randomblob(16)))
             FROM mcp_config_service WHERE service_id='alpha'",
            [synthetic],
        )
        .unwrap(),
        1
    );
    drop(db);
    let (child, mut host, base, _stderr) =
        launch_private_cli(&temp, &private_db, &model_origin).await;
    let grant_id = Uuid::new_v4().to_string();
    assert_eq!(
        exchange(
            &mut host,
            json!({"v":1,"id":"grant","op":"grant_work_root","lease_id":grant_id,"path":work})
        )["ok"],
        true
    );
    let before = ask_model(&base, "ses_remove_before", &work, &requests).await;
    assert!(tool_names(&before).contains(&"alpha_echo"));
    assert!(tool_names(&before).contains(&"seed_echo"));
    let names = account_mcp_names(&base, &work).await;
    assert!(names.contains(&"alpha".to_owned()));
    assert!(names.contains(&"seed".to_owned()));
    assert!(!names.contains(&"beta".to_owned()));

    let stale = exchange(
        &mut host,
        json!({"v":1,"id":"stale","op":"remove_mcp_service","service_id":"alpha","expected_revision":0}),
    );
    assert_eq!(stale["code"], "invalid_decision_or_revision");
    let cross_account = exchange(
        &mut host,
        json!({"v":1,"id":"cross","op":"remove_mcp_service","service_id":"beta","expected_revision":first_revision}),
    );
    assert_eq!(cross_account["code"], "service_not_found");
    let malformed = exchange(
        &mut host,
        json!({"v":1,"id":"malformed","op":"remove_mcp_service","service_id":"alpha","expected_revision":first_revision,"profile_id":"account-b"}),
    );
    assert_eq!(malformed["code"], "invalid_request");
    let bad_service_id = exchange(
        &mut host,
        json!({"v":1,"id":"bad-service","op":"remove_mcp_service","service_id":"../alpha","expected_revision":first_revision}),
    );
    assert_eq!(bad_service_id["code"], "invalid_request");
    let still_ready = ask_model(&base, "ses_remove_stale", &work, &requests).await;
    assert!(tool_names(&still_ready).contains(&"alpha_echo"));

    let removed = exchange(
        &mut host,
        json!({"v":1,"id":"remove","op":"remove_mcp_service","service_id":"alpha","expected_revision":first_revision}),
    );
    assert_eq!(removed["ok"], true, "{removed}");
    assert_eq!(removed["data"]["synchronized"], true, "{removed}");
    assert_eq!(removed["data"]["service_id"], "alpha");
    let final_revision = removed["data"]["revision"].as_u64().unwrap();
    assert!(final_revision > first_revision);
    let after = ask_model(&base, "ses_remove_after", &work, &requests).await;
    assert!(!tool_names(&after).contains(&"alpha_echo"));
    assert!(tool_names(&after).contains(&"seed_echo"));
    let names = account_mcp_names(&base, &work).await;
    assert!(!names.contains(&"alpha".to_owned()));
    assert!(names.contains(&"seed".to_owned()));
    let repeated = exchange(
        &mut host,
        json!({"v":1,"id":"again","op":"remove_mcp_service","service_id":"alpha","expected_revision":final_revision}),
    );
    assert_eq!(repeated["code"], "service_not_found");
    let snapshot = McpConfigStore::open(&private_db)
        .unwrap()
        .snapshot(&scope, |candidate| candidate == &scope)
        .unwrap();
    assert_eq!(snapshot.revision, final_revision);
    assert!(!snapshot.services.contains_key("alpha"));
    assert!(snapshot.services.contains_key("seed"));
    let other = McpConfigStore::open(&private_db)
        .unwrap()
        .snapshot(&other_scope, |candidate| candidate == &other_scope)
        .unwrap();
    assert_eq!(other.revision, other_before);
    assert!(other.services.contains_key("beta"));
    let db = rusqlite::Connection::open(&private_db).unwrap();
    let credential_count: i64 = db
        .query_row(
            "SELECT count(*) FROM mcp_oauth_credentials WHERE service_id='alpha'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(credential_count, 0);
    drop(db);
    drop(host);
    drop(child);

    let (child, mut host, base, _stderr) =
        launch_private_cli(&temp, &private_db, &model_origin).await;
    let regrant_id = Uuid::new_v4().to_string();
    assert_eq!(
        exchange(
            &mut host,
            json!({"v":1,"id":"regrant","op":"grant_work_root","lease_id":regrant_id,"path":work})
        )["ok"],
        true
    );
    let restarted = ask_model(&base, "ses_remove_restart", &work, &requests).await;
    assert!(!tool_names(&restarted).contains(&"alpha_echo"));
    assert!(tool_names(&restarted).contains(&"seed_echo"));
    let names = account_mcp_names(&base, &work).await;
    assert!(!names.contains(&"alpha".to_owned()));
    drop(host);
    drop(child);
    mcp_task.abort();
    model_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_mcp_toggle_reports_saved_but_unsynchronized_and_revokes_old_grants() {
    let temp = TempDir::new().unwrap();
    let private = temp.path().join("private");
    std::fs::create_dir(&private).unwrap();
    std::fs::set_permissions(&private, std::fs::Permissions::from_mode(0o700)).unwrap();
    let private_db = private.join("mcp.sqlite");
    let work = temp.path().join("work");
    std::fs::create_dir(&work).unwrap();
    let (seed_url, _, seed_task) = fake_mcp(None).await;
    let gate = Arc::new(FixtureGate::default());
    let (alpha_url, _, alpha_task) = fake_mcp(Some(gate.clone())).await;
    let (model_origin, requests, model_task) = fake_model().await;
    let scope = ConfigScope {
        profile_id: "account-a".into(),
        destination: ConfigDestination::Account,
    };
    let source = json!({"mcp":{"servers":{
        "seed":{"type":"remote","url":seed_url},
        "alpha":{"type":"remote","url":alpha_url,"disabled":true}
    }}})
    .to_string();
    let parsed = parse_import(
        ImportFormat::OpenCodeJsonc,
        source.as_bytes(),
        ImportOrigin::Pasted,
    )
    .unwrap();
    McpConfigStore::open(&private_db)
        .unwrap()
        .commit(
            &scope,
            &parsed,
            &[
                ImportDecision {
                    name: "seed".into(),
                    kind: DecisionKind::Create,
                },
                ImportDecision {
                    name: "alpha".into(),
                    kind: DecisionKind::Create,
                },
            ],
            0,
            Platform::Desktop,
            |candidate| candidate == &scope,
        )
        .unwrap();
    let (child, mut host, base, _stderr) =
        launch_private_cli(&temp, &private_db, &model_origin).await;
    let grant_id = Uuid::new_v4().to_string();
    assert_eq!(
        exchange(
            &mut host,
            json!({"v":1,"id":"grant","op":"grant_work_root","lease_id":grant_id,"path":work})
        )["ok"],
        true
    );
    let before = ask_model(&base, "ses_before_race", &work, &requests).await;
    assert!(tool_names(&before).contains(&"seed_echo"));
    assert!(!tool_names(&before).contains(&"alpha_echo"));
    let initial_revision = McpConfigStore::open(&private_db)
        .unwrap()
        .snapshot(&scope, |candidate| candidate == &scope)
        .unwrap()
        .revision;
    let toggling = tokio::task::spawn_blocking(move || {
        let response = exchange(
            &mut host,
            json!({"v":1,"id":"enable","op":"set_mcp_enabled","service_id":"alpha","enabled":true,"expected_revision":initial_revision}),
        );
        (host, response)
    });
    tokio::time::timeout(Duration::from_secs(5), gate.started.notified())
        .await
        .expect("newly enabled local fake MCP reached tools/list");
    let mut external = McpConfigStore::open(&private_db).unwrap();
    let enabled_revision = external
        .snapshot(&scope, |candidate| candidate == &scope)
        .unwrap()
        .revision;
    assert!(enabled_revision > initial_revision);
    let changed_revision = external
        .set_enabled(&scope, "alpha", false, enabled_revision, |candidate| {
            candidate == &scope
        })
        .unwrap();
    assert!(changed_revision > enabled_revision);
    gate.resume.notify_one();
    let (host, response) = toggling.await.unwrap();
    assert_eq!(response["ok"], true, "{response}");
    assert_eq!(response["data"]["revision"], enabled_revision);
    assert_eq!(response["data"]["changed"], true);
    assert_eq!(response["data"]["synchronized"], false);
    let after = ask_model(&base, "ses_after_race", &work, &requests).await;
    assert!(!tool_names(&after).contains(&"seed_echo"));
    assert!(!tool_names(&after).contains(&"alpha_echo"));
    drop(host);
    drop(child);
    seed_task.abort();
    alpha_task.abort();
    model_task.abort();
}

struct OAuthFixture {
    origin: String,
    token_calls: AtomicUsize,
    listed: Arc<AtomicUsize>,
    called: Arc<AtomicUsize>,
    reject_mcp: AtomicBool,
}

async fn oauth_resource(State(data): State<Arc<OAuthFixture>>) -> Json<Value> {
    Json(json!({
        "resource": format!("{}/mcp", data.origin),
        "authorization_servers": [data.origin],
    }))
}

async fn oauth_metadata(State(data): State<Arc<OAuthFixture>>) -> Json<Value> {
    Json(json!({
        "issuer": data.origin,
        "authorization_endpoint": format!("{}/authorize", data.origin),
        "token_endpoint": format!("{}/token", data.origin),
        "response_types_supported": ["code"],
        "code_challenge_methods_supported": ["S256"],
        "scopes_supported": ["mcp:tools"],
        "authorization_response_iss_parameter_supported": true,
    }))
}

async fn oauth_token(
    State(data): State<Arc<OAuthFixture>>,
    Form(form): Form<HashMap<String, String>>,
) -> (StatusCode, Json<Value>) {
    data.token_calls.fetch_add(1, Ordering::SeqCst);
    if form.get("grant_type").map(String::as_str) == Some("refresh_token")
        && form.get("refresh_token").map(String::as_str) == Some("fixture-private-refresh")
    {
        return (
            StatusCode::OK,
            Json(json!({
                "access_token":"fixture-private-token-2",
                "token_type":"Bearer",
                "refresh_token":"fixture-private-refresh-2",
                "expires_in":3600,
            })),
        );
    }
    if form.get("grant_type").map(String::as_str) != Some("authorization_code")
        || form.get("code").map(String::as_str) != Some("accepted")
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"invalid_grant"})),
        );
    }
    (
        StatusCode::OK,
        Json(json!({
            "access_token":"fixture-private-token",
            "token_type":"Bearer",
            "refresh_token":"fixture-private-refresh",
            "expires_in":3600,
        })),
    )
}

async fn fake_oauth_mcp() -> (Arc<OAuthFixture>, tokio::task::JoinHandle<()>) {
    fake_oauth_mcp_with_gate(None).await
}

async fn fake_oauth_mcp_with_gate(
    attach_gate: Option<Arc<FixtureGate>>,
) -> (Arc<OAuthFixture>, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let listed = Arc::new(AtomicUsize::new(0));
    let called = Arc::new(AtomicUsize::new(0));
    let data = Arc::new(OAuthFixture {
        origin,
        token_calls: AtomicUsize::new(0),
        listed: listed.clone(),
        called: called.clone(),
        reject_mcp: AtomicBool::new(false),
    });
    let fixture = FakeMcp {
        listed,
        called: Some(called),
        initial_gate: attach_gate,
        call_gate: None,
    };
    let service: StreamableHttpService<FakeMcp, LocalSessionManager> = StreamableHttpService::new(
        move || Ok::<_, std::io::Error>(fixture.clone()),
        Default::default(),
        StreamableHttpServerConfig::default()
            .with_legacy_session_mode(true)
            .with_json_response(true)
            .with_sse_keep_alive(None),
    );
    let protected =
        Router::new()
            .nest_service("/mcp", service)
            .route_layer(from_fn_with_state(
                data.clone(),
                |State(data): State<Arc<OAuthFixture>>,
                 request: axum::extract::Request,
                 next: Next| async move {
                    let bearer = request
                        .headers()
                        .get(AUTHORIZATION)
                        .and_then(|value| value.to_str().ok());
                    if !data.reject_mcp.load(Ordering::SeqCst)
                        && matches!(
                            bearer,
                            Some("Bearer fixture-private-token" | "Bearer fixture-private-token-2")
                        )
                    {
                        next.run(request).await
                    } else {
                        let challenge = format!(
                        "Bearer resource_metadata=\"{}/.well-known/oauth-protected-resource/mcp\"",
                        data.origin,
                    );
                        (StatusCode::UNAUTHORIZED, [(WWW_AUTHENTICATE, challenge)]).into_response()
                    }
                },
            ));
    let router = protected.merge(
        Router::new()
            .route(
                "/.well-known/oauth-protected-resource/mcp",
                get(oauth_resource),
            )
            .route("/.well-known/oauth-protected-resource", get(oauth_resource))
            .route(
                "/.well-known/oauth-authorization-server",
                get(oauth_metadata),
            )
            .route(
                "/.well-known/oauth-authorization-server/mcp",
                get(oauth_metadata),
            )
            .route("/token", post(oauth_token))
            .with_state(data.clone()),
    );
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (data, task)
}

fn commit_oauth_fixture(path: &std::path::Path, resource: &str) -> u64 {
    let scope = ConfigScope {
        profile_id: "account-a".into(),
        destination: ConfigDestination::Account,
    };
    let source = json!({
        "mcp":{"servers":{"demo":{
            "type":"remote",
            "url":resource,
            "oauth":{"client_id":"fixture-client","scope":"mcp:tools"}
        }}}
    })
    .to_string();
    let parsed = parse_import(
        ImportFormat::OpenCodeJsonc,
        source.as_bytes(),
        ImportOrigin::Pasted,
    )
    .unwrap();
    McpConfigStore::open(path)
        .unwrap()
        .commit(
            &scope,
            &parsed,
            &[ImportDecision {
                name: "demo".into(),
                kind: DecisionKind::Create,
            }],
            0,
            Platform::Desktop,
            |candidate| candidate == &scope,
        )
        .unwrap()
        .revision
}

async fn oauth_callback(url: &str) -> StatusCode {
    let authorization = reqwest::Url::parse(url).unwrap();
    let fields = authorization
        .query_pairs()
        .into_owned()
        .collect::<HashMap<_, _>>();
    let mut callback = reqwest::Url::parse(&fields["redirect_uri"]).unwrap();
    callback
        .query_pairs_mut()
        .append_pair("code", "accepted")
        .append_pair("state", &fields["state"])
        .append_pair("iss", authorization.origin().ascii_serialization().as_str());
    reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .get(callback)
        .send()
        .await
        .unwrap()
        .status()
}

fn oauth_row_count(path: &std::path::Path) -> i64 {
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row("SELECT count(*) FROM mcp_oauth_credentials", [], |row| {
            row.get(0)
        })
        .unwrap()
}

fn oauth_credentials(path: &std::path::Path) -> PersistedOAuthCredentials {
    let scope = ConfigScope {
        profile_id: "account-a".into(),
        destination: ConfigDestination::Account,
    };
    PersistedOAuthCredentials::bind(
        Arc::new(Mutex::new(McpConfigStore::open(path).unwrap())),
        scope,
        "demo",
        |_| true,
    )
    .unwrap()
}

async fn launch_private_without_fd(
    temp: &TempDir,
    private_db: &std::path::Path,
    model_origin: &str,
) -> (ChildGuard, String) {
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
        .arg(temp.path().join("sessions-no-fd.sqlite"))
        .args([
            "--model-origin",
            model_origin,
            "--model-id",
            "fixture-model",
            "--model-protocol",
            "chat_completions",
        ])
        .arg("--mcp-private-db")
        .arg(private_db)
        .args(["--mcp-profile-id", "account-a"])
        .current_dir(temp.path())
        .env_clear()
        .env("XDG_DATA_HOME", temp.path().join("data"))
        .env("npm_config_git", "/usr/bin/git")
        .env("LINDEN_HTTP_PASSWORD", "fixture-control-password")
        .env("LINDEN_MODEL_BEARER", "fixture-model-bearer")
        .env("LINDEN_AGENT_SNAPSHOT", r#"{"agents":{}}"#)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = command.spawn().unwrap();
    let stdout = child.stdout.take().unwrap();
    let base = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::task::spawn_blocking(move || {
            let mut line = String::new();
            BufRead::read_line(&mut BufReader::new(stdout), &mut line).unwrap();
            line.trim()
                .strip_prefix("linden-core listening on ")
                .unwrap()
                .to_owned()
        }),
    )
    .await
    .unwrap()
    .unwrap();
    (ChildGuard(child), base)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_fd_oauth_completes_and_restores_without_browser() {
    let temp = TempDir::new().unwrap();
    let private = temp.path().join("private");
    std::fs::create_dir(&private).unwrap();
    std::fs::set_permissions(&private, std::fs::Permissions::from_mode(0o700)).unwrap();
    let private_db = private.join("mcp.sqlite");
    let work = temp.path().join("work");
    std::fs::create_dir(&work).unwrap();
    let (oauth, oauth_task) = fake_oauth_mcp().await;
    let revision = commit_oauth_fixture(&private_db, &format!("{}/mcp", oauth.origin));
    let (model_origin, requests, model_task) = fake_model().await;
    let (child, mut host, base, _stderr) =
        launch_private_cli(&temp, &private_db, &model_origin).await;
    let lease_id = Uuid::new_v4().to_string();
    assert_eq!(
        exchange(
            &mut host,
            json!({
                "op":"grant_work_root","v":1,"id":"grant","lease_id":lease_id,"path":work
            })
        )["ok"],
        true
    );
    let before = ask_model(&base, "ses_oauth_before", &work, &requests).await;
    assert!(!tool_names(&before).contains(&"demo_echo"));
    let begun = exchange(
        &mut host,
        json!({
            "op":"begin_mcp_oauth","v":1,"id":"begin",
            "service_id":"demo","expected_revision":revision,
        }),
    );
    assert_eq!(begun["ok"], true, "{begun}");
    let url = begun["data"]["authorization_url"].as_str().unwrap();
    let attempt = begun["data"]["attempt_id"].as_str().unwrap();
    assert!(url.starts_with(&oauth.origin));
    assert!(!begun.to_string().contains("fixture-private-token"));
    assert!(!begun.to_string().contains("fixture-private-refresh"));
    assert_eq!(oauth_callback(url).await, StatusCode::OK);
    let mut final_status = Value::Null;
    for _ in 0..100 {
        final_status = exchange(
            &mut host,
            json!({
                "op":"mcp_oauth_status","v":1,"id":"status","attempt_id":attempt,
            }),
        );
        if final_status["data"]["state"] != "pending" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(final_status["data"]["state"], "complete", "{final_status}");
    assert!(!final_status.to_string().contains("fixture-private-token"));
    assert_eq!(oauth_row_count(&private_db), 1);
    let after = ask_model(&base, "ses_oauth_after", &work, &requests).await;
    assert!(tool_names(&after).contains(&"demo_echo"));
    assert!(oauth.listed.load(Ordering::SeqCst) > 0);
    assert_eq!(oauth.token_calls.load(Ordering::SeqCst), 1);
    drop(host);
    drop(child);

    // Force the saved grant to expire so the next CLI must refresh through the
    // local fake token endpoint and persist the rotated access/refresh pair.
    let stored = oauth_credentials(&private_db);
    let mut row = stored.load().await.unwrap().unwrap();
    row.token_received_at = Some(0);
    stored.save(row).await.unwrap();
    drop(stored);

    let (tool_model_origin, tool_requests, tool_model_task) = fake_calling_model().await;
    let (restarted, mut host, base, _stderr) =
        launch_private_cli(&temp, &private_db, &tool_model_origin).await;
    let lease_id = Uuid::new_v4().to_string();
    assert_eq!(
        exchange(
            &mut host,
            json!({
                "op":"grant_work_root","v":1,"id":"grant2","lease_id":lease_id,"path":work
            })
        )["ok"],
        true
    );
    // HTTP readiness precedes background private MCP restoration. Wait for
    // the service's actual connected state before starting the model turn.
    wait_account_mcp_connected(&base, &work, "demo").await;
    let restored = ask_model(&base, "ses_oauth_restored", &work, &tool_requests).await;
    assert!(tool_names(&restored).contains(&"demo_echo"));
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let mut request_id = None;
    for _ in 0..100 {
        let pending: Value = client
            .get(format!(
                "{base}/api/linden/session/ses_oauth_restored/request"
            ))
            .basic_auth("linden", Some("fixture-control-password"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if let Some(id) = pending["data"][0]["id"].as_str() {
            request_id = Some(id.to_owned());
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let request_id = request_id.expect("local MCP tool approval request");
    let reply = client
        .post(format!(
            "{base}/api/linden/session/ses_oauth_restored/request/{request_id}/reply"
        ))
        .basic_auth("linden", Some("fixture-control-password"))
        .json(&json!({"response":{"decision":"once"}}))
        .send()
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::OK);
    for _ in 0..100 {
        if oauth.called.load(Ordering::SeqCst) > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(oauth.called.load(Ordering::SeqCst), 1);
    assert_eq!(oauth.token_calls.load(Ordering::SeqCst), 2);
    let row = oauth_credentials(&private_db)
        .load()
        .await
        .unwrap()
        .unwrap();
    let payload = serde_json::to_value(row).unwrap();
    assert_eq!(
        payload["token_response"]["access_token"],
        "fixture-private-token-2"
    );
    assert_eq!(
        payload["token_response"]["refresh_token"],
        "fixture-private-refresh-2"
    );
    drop(host);
    drop(restarted);

    // A restore-only private host has no host-control channel. It may recover
    // this exact saved grant for status, while it still has no work-root lease.
    let (no_fd, no_fd_base) = launch_private_without_fd(&temp, &private_db, &model_origin).await;
    let mut listed = Value::Null;
    for _ in 0..100 {
        let mut url = reqwest::Url::parse(&format!("{no_fd_base}/api/linden/mcp")).unwrap();
        url.query_pairs_mut()
            .append_pair("location[directory]", work.to_str().unwrap());
        listed = reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .get(url)
            .basic_auth("linden", Some("fixture-control-password"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if listed["data"].as_array().is_some_and(|services| {
            services.iter().any(|service| {
                service["name"] == "demo" && service["status"]["status"] == "connected"
            })
        }) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        listed["data"].as_array().is_some_and(|services| {
            services.iter().any(|service| {
                service["name"] == "demo" && service["status"]["status"] == "connected"
            })
        }),
        "{listed}"
    );
    assert_eq!(oauth.token_calls.load(Ordering::SeqCst), 2);
    let without_lease = ask_model(&no_fd_base, "ses_oauth_nofd", &work, &requests).await;
    assert!(!tool_names(&without_lease).contains(&"demo_echo"));
    drop(no_fd);
    oauth_task.abort();
    model_task.abort();
    tool_model_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_fd_oauth_cancel_and_stale_revision_do_not_save_credentials() {
    let temp = TempDir::new().unwrap();
    let private = temp.path().join("private");
    std::fs::create_dir(&private).unwrap();
    std::fs::set_permissions(&private, std::fs::Permissions::from_mode(0o700)).unwrap();
    let private_db = private.join("mcp.sqlite");
    let (oauth, oauth_task) = fake_oauth_mcp().await;
    let resource = format!("{}/mcp", oauth.origin);
    let revision = commit_oauth_fixture(&private_db, &resource);
    let (model_origin, _requests, model_task) = fake_model().await;
    let (child, mut host, _base, _stderr) =
        launch_private_cli(&temp, &private_db, &model_origin).await;
    let begun = exchange(
        &mut host,
        json!({
            "op":"begin_mcp_oauth","v":1,"id":"begin",
            "service_id":"demo","expected_revision":revision,
        }),
    );
    assert_eq!(begun["ok"], true, "{begun}");
    let attempt = begun["data"]["attempt_id"].as_str().unwrap();
    let cancelled = exchange(
        &mut host,
        json!({
            "op":"cancel_mcp_oauth","v":1,"id":"cancel","attempt_id":attempt,
        }),
    );
    assert_eq!(cancelled["data"]["state"], "cancelled");
    assert_eq!(oauth_row_count(&private_db), 0);
    let begun = exchange(
        &mut host,
        json!({
            "op":"begin_mcp_oauth","v":1,"id":"retry",
            "service_id":"demo","expected_revision":revision,
        }),
    );
    assert_eq!(begun["ok"], true, "{begun}");
    let scope = ConfigScope {
        profile_id: "account-a".into(),
        destination: ConfigDestination::Account,
    };
    let source = json!({"mcp":{"servers":{"demo":{
        "type":"remote","url":resource,"oauth":{"client_id":"fixture-client"}
    }}}})
    .to_string();
    let parsed = parse_import(
        ImportFormat::OpenCodeJsonc,
        source.as_bytes(),
        ImportOrigin::Pasted,
    )
    .unwrap();
    McpConfigStore::open(&private_db)
        .unwrap()
        .commit(
            &scope,
            &parsed,
            &[ImportDecision {
                name: "demo".into(),
                kind: DecisionKind::Replace,
            }],
            revision,
            Platform::Desktop,
            |candidate| candidate == &scope,
        )
        .unwrap();
    assert_eq!(
        oauth_callback(begun["data"]["authorization_url"].as_str().unwrap()).await,
        StatusCode::OK
    );
    let attempt = begun["data"]["attempt_id"].as_str().unwrap();
    let mut final_status = Value::Null;
    for _ in 0..100 {
        final_status = exchange(
            &mut host,
            json!({
                "op":"mcp_oauth_status","v":1,"id":"stale","attempt_id":attempt,
            }),
        );
        if final_status["data"]["state"] != "pending" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(final_status["data"]["state"], "failed", "{final_status}");
    assert_eq!(final_status["data"]["code"], "revision_changed");
    assert_eq!(oauth_row_count(&private_db), 0);
    drop(host);
    drop(child);
    oauth_task.abort();
    model_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_fd_disconnect_cancels_callback_without_persisting_token() {
    let temp = TempDir::new().unwrap();
    let private = temp.path().join("private");
    std::fs::create_dir(&private).unwrap();
    std::fs::set_permissions(&private, std::fs::Permissions::from_mode(0o700)).unwrap();
    let private_db = private.join("mcp.sqlite");
    let (oauth, oauth_task) = fake_oauth_mcp().await;
    let revision = commit_oauth_fixture(&private_db, &format!("{}/mcp", oauth.origin));
    let (model_origin, _requests, model_task) = fake_model().await;
    let (child, mut host, _base, _stderr) =
        launch_private_cli(&temp, &private_db, &model_origin).await;
    let begun = exchange(
        &mut host,
        json!({
            "op":"begin_mcp_oauth","v":1,"id":"begin",
            "service_id":"demo","expected_revision":revision,
        }),
    );
    assert_eq!(begun["ok"], true, "{begun}");
    let authorization =
        reqwest::Url::parse(begun["data"]["authorization_url"].as_str().unwrap()).unwrap();
    let fields = authorization
        .query_pairs()
        .into_owned()
        .collect::<HashMap<_, _>>();
    let callback = reqwest::Url::parse(&fields["redirect_uri"]).unwrap();
    let port = callback.port().unwrap();
    drop(host);
    let mut closed = false;
    for _ in 0..100 {
        if tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_err()
        {
            closed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        closed,
        "Host channel end should close the loopback callback listener"
    );
    assert_eq!(oauth.token_calls.load(Ordering::SeqCst), 0);
    assert_eq!(oauth_row_count(&private_db), 0);
    drop(child);
    oauth_task.abort();
    model_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_fd_oauth_malformed_frames_are_rejected_without_disclosure() {
    let temp = TempDir::new().unwrap();
    let private = temp.path().join("private");
    std::fs::create_dir(&private).unwrap();
    std::fs::set_permissions(&private, std::fs::Permissions::from_mode(0o700)).unwrap();
    let private_db = private.join("mcp.sqlite");
    let (oauth, oauth_task) = fake_oauth_mcp().await;
    let revision = commit_oauth_fixture(&private_db, &format!("{}/mcp", oauth.origin));
    let (model_origin, _requests, model_task) = fake_model().await;
    let (child, mut host, _base, _stderr) =
        launch_private_cli(&temp, &private_db, &model_origin).await;
    assert_eq!(exchange_raw(&mut host, b"{")["code"], "invalid_request");
    let forbidden = exchange(
        &mut host,
        json!({
            "op":"begin_mcp_oauth","v":1,"id":"extra",
            "service_id":"demo","expected_revision":revision,
            "profile_id":"fixture-secret-selector",
        }),
    );
    assert_eq!(forbidden["code"], "invalid_request");
    assert!(!forbidden.to_string().contains("fixture-secret-selector"));
    let wrong_version = exchange(
        &mut host,
        json!({
            "op":"begin_mcp_oauth","v":2,"id":"version",
            "service_id":"demo","expected_revision":revision,
        }),
    );
    assert_eq!(wrong_version["code"], "invalid_request");
    let bad_id = exchange(
        &mut host,
        json!({
            "op":"begin_mcp_oauth","v":1,"id":"bad",
            "service_id":"demo/fixture-secret","expected_revision":revision,
        }),
    );
    assert_eq!(bad_id["code"], "invalid_request");
    assert!(!bad_id.to_string().contains("fixture-secret"));
    let invalid_attempt = exchange(
        &mut host,
        json!({
            "op":"mcp_oauth_status","v":1,"id":"status",
            "attempt_id":"fixture-secret",
        }),
    );
    assert_eq!(invalid_attempt["code"], "invalid_attempt");
    assert!(!invalid_attempt.to_string().contains("fixture-secret"));
    let valid = json!({
        "op":"begin_mcp_oauth","v":1,"id":"oversized",
        "service_id":"demo","expected_revision":revision,
    })
    .to_string();
    let mut oversized = valid.into_bytes();
    oversized.extend(std::iter::repeat_n(b' ', 4097));
    assert_eq!(
        exchange_raw(&mut host, &oversized)["code"],
        "invalid_request"
    );
    assert_eq!(oauth.token_calls.load(Ordering::SeqCst), 0);
    assert_eq!(oauth_row_count(&private_db), 0);
    drop(host);
    drop(child);
    oauth_task.abort();
    model_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_fd_oauth_failed_connection_clears_credentials_and_allows_retry() {
    let temp = TempDir::new().unwrap();
    let private = temp.path().join("private");
    std::fs::create_dir(&private).unwrap();
    std::fs::set_permissions(&private, std::fs::Permissions::from_mode(0o700)).unwrap();
    let private_db = private.join("mcp.sqlite");
    let work = temp.path().join("work");
    std::fs::create_dir(&work).unwrap();
    let (oauth, oauth_task) = fake_oauth_mcp().await;
    let revision = commit_oauth_fixture(&private_db, &format!("{}/mcp", oauth.origin));
    let (model_origin, requests, model_task) = fake_model().await;
    let (child, mut host, base, _stderr) =
        launch_private_cli(&temp, &private_db, &model_origin).await;
    let lease_id = Uuid::new_v4().to_string();
    assert_eq!(
        exchange(
            &mut host,
            json!({
                "op":"grant_work_root","v":1,"id":"grant","lease_id":lease_id,"path":work,
            })
        )["ok"],
        true
    );
    let begun = exchange(
        &mut host,
        json!({
            "op":"begin_mcp_oauth","v":1,"id":"first",
            "service_id":"demo","expected_revision":revision,
        }),
    );
    assert_eq!(begun["ok"], true, "{begun}");
    assert_eq!(
        oauth_callback(begun["data"]["authorization_url"].as_str().unwrap()).await,
        StatusCode::OK
    );
    oauth.reject_mcp.store(true, Ordering::SeqCst);
    let attempt = begun["data"]["attempt_id"].as_str().unwrap();
    let mut failed = Value::Null;
    for _ in 0..100 {
        failed = exchange(
            &mut host,
            json!({
                "op":"mcp_oauth_status","v":1,"id":"status",
                "attempt_id":attempt,
            }),
        );
        if failed["data"]["state"] != "pending" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(failed["data"]["state"], "failed", "{failed}");
    assert_eq!(failed["data"]["code"], "connection_failed");
    assert_eq!(oauth_row_count(&private_db), 0);
    let before_retry = ask_model(&base, "ses_oauth_failed", &work, &requests).await;
    assert!(!tool_names(&before_retry).contains(&"demo_echo"));

    oauth.reject_mcp.store(false, Ordering::SeqCst);
    let retry = exchange(
        &mut host,
        json!({
            "op":"begin_mcp_oauth","v":1,"id":"retry",
            "service_id":"demo","expected_revision":revision,
        }),
    );
    assert_eq!(retry["ok"], true, "{retry}");
    assert_eq!(
        oauth_callback(retry["data"]["authorization_url"].as_str().unwrap()).await,
        StatusCode::OK
    );
    let attempt = retry["data"]["attempt_id"].as_str().unwrap();
    let mut completed = Value::Null;
    for _ in 0..100 {
        completed = exchange(
            &mut host,
            json!({
                "op":"mcp_oauth_status","v":1,"id":"status2",
                "attempt_id":attempt,
            }),
        );
        if completed["data"]["state"] != "pending" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(completed["data"]["state"], "complete", "{completed}");
    assert_eq!(oauth_row_count(&private_db), 1);
    let after_retry = ask_model(&base, "ses_oauth_retried", &work, &requests).await;
    assert!(tool_names(&after_retry).contains(&"demo_echo"));
    drop(host);
    drop(child);
    oauth_task.abort();
    model_task.abort();
}

fn oauth_payload_for(path: &std::path::Path, service_id: &str) -> Option<String> {
    rusqlite::Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT payload_json FROM mcp_oauth_credentials WHERE service_id=?1",
            [service_id],
            |row| row.get(0),
        )
        .ok()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_fd_queued_status_after_half_close_cannot_save_oauth() {
    let temp = TempDir::new().unwrap();
    let private = temp.path().join("private");
    std::fs::create_dir(&private).unwrap();
    std::fs::set_permissions(&private, std::fs::Permissions::from_mode(0o700)).unwrap();
    let private_db = private.join("mcp.sqlite");
    let (oauth, oauth_task) = fake_oauth_mcp().await;
    let revision = commit_oauth_fixture(&private_db, &format!("{}/mcp", oauth.origin));
    let (model_origin, _, model_task) = fake_model().await;
    let (child, mut host, _, _) = launch_private_cli(&temp, &private_db, &model_origin).await;
    let begun = exchange(
        &mut host,
        json!({"op":"begin_mcp_oauth","v":1,"id":"begin","service_id":"demo","expected_revision":revision}),
    );
    assert_eq!(begun["ok"], true, "{begun}");
    assert_eq!(
        oauth_callback(begun["data"]["authorization_url"].as_str().unwrap()).await,
        StatusCode::OK
    );
    // The callback has returned, so the token task can finish before the only
    // status request. Keep a second complete frame queued behind that request.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let attempt = begun["data"]["attempt_id"].as_str().unwrap();
    let mut queued = framed(json!({
        "op":"mcp_oauth_status","v":1,"id":"status","attempt_id":attempt
    }));
    queued.extend(framed(json!({
        "op":"mcp_oauth_status","v":1,"id":"trailing","attempt_id":attempt
    })));
    host.write_all(&queued).unwrap();
    host.close_input();
    let status = read_response(&mut host);
    assert_eq!(status["data"]["state"], "failed", "{status}");
    assert_eq!(oauth_row_count(&private_db), 0);
    drop(host);
    drop(child);
    oauth_task.abort();
    model_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn private_fd_revision_change_after_save_rolls_back_only_its_payload() {
    for newer_payload in [None, Some(r#"{"fixture":"newer-credential"}"#)] {
        let temp = TempDir::new().unwrap();
        let private = temp.path().join("private");
        std::fs::create_dir(&private).unwrap();
        std::fs::set_permissions(&private, std::fs::Permissions::from_mode(0o700)).unwrap();
        let private_db = private.join("mcp.sqlite");
        let gate = Arc::new(FixtureGate::default());
        let (oauth, oauth_task) = fake_oauth_mcp_with_gate(Some(gate.clone())).await;
        let resource = format!("{}/mcp", oauth.origin);
        let first_revision = commit_oauth_fixture(&private_db, &resource);
        let scope = ConfigScope {
            profile_id: "account-a".into(),
            destination: ConfigDestination::Account,
        };
        let source = json!({"mcp":{"servers":{"other":{
            "type":"remote","url":"http://127.0.0.1:9/mcp","disabled":true,
            "oauth":{"client_id":"fixture-client"}
        }}}})
        .to_string();
        let parsed = parse_import(
            ImportFormat::OpenCodeJsonc,
            source.as_bytes(),
            ImportOrigin::Pasted,
        )
        .unwrap();
        let revision = McpConfigStore::open(&private_db)
            .unwrap()
            .commit(
                &scope,
                &parsed,
                &[ImportDecision {
                    name: "other".into(),
                    kind: DecisionKind::Create,
                }],
                first_revision,
                Platform::Desktop,
                |candidate| candidate == &scope,
            )
            .unwrap()
            .revision;
        let other_payload = r#"{"fixture":"other-service"}"#;
        let db = rusqlite::Connection::open(&private_db).unwrap();
        assert_eq!(
            db.execute(
                "INSERT INTO mcp_oauth_credentials
                 (scope_key,service_id,authorization_id,payload_json,write_id)
                 SELECT scope_key,service_id,authorization_id,?1,lower(hex(randomblob(16)))
                 FROM mcp_config_service WHERE service_id='other'",
                [other_payload],
            )
            .unwrap(),
            1
        );
        drop(db);
        let (model_origin, _, model_task) = fake_model().await;
        let (child, mut host, _, _) = launch_private_cli(&temp, &private_db, &model_origin).await;
        let begun = exchange(
            &mut host,
            json!({"op":"begin_mcp_oauth","v":1,"id":"begin","service_id":"demo","expected_revision":revision}),
        );
        assert_eq!(begun["ok"], true, "{begun}");
        assert_eq!(
            oauth_callback(begun["data"]["authorization_url"].as_str().unwrap()).await,
            StatusCode::OK
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        let attempt = begun["data"]["attempt_id"].as_str().unwrap().to_owned();
        let status_task = tokio::task::spawn_blocking(move || {
            let status = exchange(
                &mut host,
                json!({"op":"mcp_oauth_status","v":1,"id":"status","attempt_id":attempt}),
            );
            (host, status)
        });
        tokio::time::timeout(Duration::from_secs(5), gate.started.notified())
            .await
            .expect("authorized MCP attach must reach the local gate after token save");
        assert!(oauth_payload_for(&private_db, "demo").is_some());
        let next = McpConfigStore::open(&private_db)
            .unwrap()
            .set_enabled(&scope, "other", true, revision, |candidate| {
                candidate == &scope
            })
            .unwrap();
        assert!(next > revision);
        if let Some(payload) = newer_payload {
            let db = rusqlite::Connection::open(&private_db).unwrap();
            assert_eq!(
                db.execute(
                    "UPDATE mcp_oauth_credentials SET payload_json=?1, write_id=lower(hex(randomblob(16))) WHERE service_id='demo'",
                    [payload],
                )
                .unwrap(),
                1
            );
        }
        gate.resume.notify_one();
        let (host, status) = status_task.await.unwrap();
        assert_eq!(status["data"]["state"], "failed", "{status}");
        assert_eq!(status["data"]["code"], "revision_changed", "{status}");
        assert_eq!(
            oauth_payload_for(&private_db, "demo").as_deref(),
            newer_payload,
            "only the payload from this attempt may be rolled back"
        );
        assert_eq!(
            oauth_payload_for(&private_db, "other").as_deref(),
            Some(other_payload)
        );
        drop(host);
        drop(child);
        oauth_task.abort();
        model_task.abort();
    }
}
