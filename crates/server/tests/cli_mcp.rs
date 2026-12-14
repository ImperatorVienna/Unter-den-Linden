// Work-session tests need the coding build; their helpers sit idle without it.
#![cfg_attr(not(feature = "coding"), allow(dead_code, unused_imports))]
use axum::body::Body;
use axum::http::{header, HeaderMap, StatusCode};
use axum::routing::{any, get, post};
use axum::{Json, Router};
use rmcp::{
    model::{ListToolsResult, ServerCapabilities, ServerConfig, Tool},
    service::{RequestContext, RoleServer},
    transport::streamable_http_server::{
        session::local::LocalSessionManager, StreamableHttpServerConfig, StreamableHttpService,
    },
    ServerHandler,
};
use serde_json::{json, Value};
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tokio_util::sync::CancellationToken;

struct ChildGuard(Child);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[derive(Clone)]
struct FixtureMcp {
    listed: Arc<AtomicUsize>,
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
        Ok(ListToolsResult::with_all_items(vec![Tool::new(
            "echo",
            "Fixture echo tool",
            Arc::new(Default::default()),
        )]))
    }
}

async fn mcp_server() -> (
    String,
    Arc<AtomicUsize>,
    CancellationToken,
    tokio::task::JoinHandle<()>,
) {
    let listed = Arc::new(AtomicUsize::new(0));
    let fixture = FixtureMcp {
        listed: listed.clone(),
    };
    let shutdown = CancellationToken::new();
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(true)
        .with_json_response(true)
        .with_sse_keep_alive(None)
        .with_cancellation_token(shutdown.clone());
    let service: StreamableHttpService<FixtureMcp, LocalSessionManager> =
        StreamableHttpService::new(
            move || Ok::<_, std::io::Error>(fixture.clone()),
            Default::default(),
            config,
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, Router::new().nest_service("/mcp", service))
            .await
            .unwrap();
    });
    (url, listed, shutdown, server)
}

async fn model_server() -> (String, Arc<Mutex<Vec<Value>>>, tokio::task::JoinHandle<()>) {
    model_server_with_tools(true).await
}

async fn model_server_with_tools(
    tools_supported: bool,
) -> (String, Arc<Mutex<Vec<Value>>>, tokio::task::JoinHandle<()>) {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let recorded = requests.clone();
    let router = Router::new()
        .route(
            "/v1/models",
            get(move |headers: HeaderMap| async move {
                assert_eq!(headers[header::AUTHORIZATION], "Bearer fixture-model-bearer");
                Json(json!({"data":[{
                    "id":"fixture-model", "name":"Fixture Model", "category":"text_generation",
                    "provider":"linden", "protocol":"chat_completions",
                    "context_limit":100, "output_limit":64, "tools":tools_supported,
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
                            "data: {\"choices\":[{\"delta\":{\"content\":\"CLI ready\"},\"finish_reason\":\"stop\"}]}\n\n",
                            "data: [DONE]\n\n"
                        )),
                    )
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (origin, requests, server)
}

async fn next_event(stream: &mut reqwest::Response, buffer: &mut String) -> Value {
    loop {
        if let Some(end) = buffer.find("\n\n") {
            let frame = buffer.drain(..end + 2).collect::<String>();
            if let Some(data) = frame.lines().find_map(|line| line.strip_prefix("data: ")) {
                return serde_json::from_str(data.trim()).unwrap();
            }
        }
        let chunk = tokio::time::timeout(Duration::from_secs(5), stream.chunk())
            .await
            .expect("timely SSE event")
            .unwrap()
            .expect("open SSE stream");
        buffer.push_str(std::str::from_utf8(&chunk).unwrap());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_explicit_config_connects_mcp_and_injects_live_model_context_limit() {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let config_path = temp.path().join("mcp.jsonc");
    let (mcp_url, listed, shutdown, mcp_task) = mcp_server().await;
    let failing_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let failing_url = format!("http://{}/mcp", failing_listener.local_addr().unwrap());
    let failing_task = tokio::spawn(async move {
        axum::serve(
            failing_listener,
            Router::new().route("/mcp", any(|| async { StatusCode::SERVICE_UNAVAILABLE })),
        )
        .await
        .unwrap();
    });
    let (model_origin, requests, model_task) = model_server().await;
    std::fs::write(
        &config_path,
        json!({"mcp":{"servers":{
            "fixture":{"type":"remote","url":mcp_url,"codemode":true},
            "broken":{"type":"remote","url":failing_url,"timeout":{"startup":1000}},
            "oauth":{"type":"remote","url":"https://example.invalid/mcp","oauth":{"client_id":"fixture-client"}}
        }}})
            .to_string(),
    )
    .unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_linden-core"))
        .args([
            "serve",
            "--hostname",
            "127.0.0.1",
            "--port",
            "0",
            "--database",
        ])
        .arg(&database)
        .args(["--mcp-config"])
        .arg(&config_path)
        .args([
            "--mcp-format",
            "opencode-jsonc",
            "--mcp-allow-service",
            "fixture",
            "--mcp-grant-directory",
        ])
        .arg(temp.path())
        .args([
            "--model-origin",
            &model_origin,
            "--model-id",
            "fixture-model",
            "--model-protocol",
            "chat_completions",
            "--model-temperature",
            "0.4",
            "--model-top-p",
            "0.8",
            "--model-stop",
            "HALT",
            "--model-tool-choice",
            "required",
        ])
        .env("LINDEN_HTTP_PASSWORD", "fixture-only-password")
        .env("LINDEN_MODEL_BEARER", "fixture-model-bearer")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let stderr = child.stderr.take().unwrap();
    let child = ChildGuard(child);
    let line = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::task::spawn_blocking(move || {
            let mut line = String::new();
            BufReader::new(stdout).read_line(&mut line).unwrap();
            line
        }),
    )
    .await
    .expect("CLI startup deadline")
    .unwrap();
    let base = line
        .trim()
        .strip_prefix("linden-core listening on ")
        .expect("MCP and model catalog loaded before server announces readiness");
    let warnings = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::task::spawn_blocking(move || {
            let mut stderr = BufReader::new(stderr);
            let mut first = String::new();
            let mut second = String::new();
            stderr.read_line(&mut first).unwrap();
            stderr.read_line(&mut second).unwrap();
            format!("{first}{second}")
        }),
    )
    .await
    .expect("failed and OAuth services must produce safe warnings")
    .unwrap();
    assert!(warnings.contains("broken"));
    assert!(warnings.contains("oauth"));
    assert!(warnings.contains("continuing without its tools"));
    assert!(!warnings.contains("example.invalid"));
    assert!(!warnings.contains("fixture-client"));
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let mut stream = client
        .get(format!("{base}/api/linden/event"))
        .basic_auth("linden", Some("fixture-only-password"))
        .send()
        .await
        .unwrap();
    let mut sse_buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut sse_buffer).await["type"],
        "server.connected"
    );
    let created = client
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some("fixture-only-password"))
        .json(&json!({"id":"ses_cli_mcp","location":{"directory":temp.path().to_string_lossy()}}))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::OK);
    let inbox = client
        .post(format!("{base}/api/linden/session/ses_cli_mcp/inbox"))
        .basic_auth("linden", Some("fixture-only-password"))
        .json(&json!({"id":"msg_cli_input","kind":"user","payload":{"text":"hello"},"delivery":"queue"}))
        .send()
        .await
        .unwrap();
    assert_eq!(inbox.status(), StatusCode::OK);
    let turn = client
        .post(format!("{base}/api/linden/session/ses_cli_mcp/turn"))
        .basic_auth("linden", Some("fixture-only-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(turn.status(), StatusCode::ACCEPTED);
    let mut budget = None;
    let mut finished = None;
    for _ in 0..20 {
        let event = next_event(&mut stream, &mut sse_buffer).await;
        if event["type"] == "session.mcp.definition_budget" {
            budget = Some(event["data"]["budget"].clone());
        }
        if event["type"] == "session.turn.finished" {
            finished = Some(event);
            break;
        }
    }
    assert_eq!(finished.unwrap()["data"]["status"], "completed");
    let budget = budget.expect("live catalog context limit gives a budget report");
    assert_eq!(budget["contextLimit"], 100);
    assert!(
        budget["services"].as_array().unwrap().is_empty(),
        "core Chat may not inherit a legacy directory MCP grant"
    );
    assert!(listed.load(Ordering::SeqCst) >= 1);
    assert!(!budget["exceeded"].as_bool().unwrap());
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let tools = requests[0]["tools"].as_array().unwrap();
    let names = tools
        .iter()
        .map(|tool| tool["function"]["name"].as_str().unwrap())
        .collect::<std::collections::HashSet<_>>();
    // A directory grant cannot authorize MCP tools for core Chat; its file
    // tools work only in the conversation folder, and only builds with the
    // coding feature have file tools at all.
    let mut expected = std::collections::HashSet::from([
        "draw_sketch",
        "show_widget",
        "question",
        "webfetch",
        "linden_memory_lookup",
        "linden_memory_save",
        "linden_memory_update",
        "linden_memory_delete",
        "skill",
    ]);
    if linden_server::CODING {
        expected.extend([
            "read",
            "glob",
            "grep",
            "write",
            "edit",
            "linden_document_read",
            "linden_document_create",
            "linden_document_edit",
            "linden_document_convert",
        ]);
    }
    assert_eq!(names, expected);
    assert_eq!(requests[0]["temperature"], 0.4);
    assert_eq!(requests[0]["top_p"], 0.8);
    assert_eq!(requests[0]["stop"], json!(["HALT"]));
    assert_eq!(requests[0]["tool_choice"], "required");
    assert!(!requests[0].to_string().contains("\"execute\""));
    assert!(!requests[0].to_string().contains("\"search\""));
    drop(requests);
    drop(child);
    shutdown.cancel();
    mcp_task.abort();
    failing_task.abort();
    model_task.abort();
}

// Work sessions need working folders, a coding feature.
#[cfg(feature = "coding")]
#[test]
fn cli_requires_explicit_mcp_format_and_absolute_config_path() {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let missing_format = Command::new(env!("CARGO_BIN_EXE_linden-core"))
        .args(["serve", "--database"])
        .arg(&database)
        .args(["--mcp-config"])
        .arg(temp.path().join("mcp.jsonc"))
        .env("LINDEN_HTTP_PASSWORD", "fixture-only-password")
        .output()
        .unwrap();
    assert!(!missing_format.status.success());
    assert!(String::from_utf8_lossy(&missing_format.stderr).contains("must be supplied together"));
    let relative_path = Command::new(env!("CARGO_BIN_EXE_linden-core"))
        .args(["serve", "--database"])
        .arg(&database)
        .args([
            "--mcp-config",
            "relative.jsonc",
            "--mcp-format",
            "opencode-jsonc",
        ])
        .env("LINDEN_HTTP_PASSWORD", "fixture-only-password")
        .output()
        .unwrap();
    assert!(!relative_path.status.success());
    assert!(String::from_utf8_lossy(&relative_path.stderr).contains("absolute path"));
    assert!(!database.exists());
}

#[test]
fn host_designated_services_must_be_unique_ordinary_ids() {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    for flag in [
        "--chat-mcp-service",
        "--mcp-session-context",
        "--compaction-mcp-service",
    ] {
        for values in [
            &["linden_image"][..],
            &[""][..],
            &["a/b"][..],
            &["image", "image"][..],
        ] {
            let mut command = Command::new(env!("CARGO_BIN_EXE_linden-core"));
            command.args(["serve", "--database"]).arg(&database);
            for value in values {
                command.args([flag, value]);
            }
            let output = command
                .env("LINDEN_HTTP_PASSWORD", "fixture-only-password")
                .output()
                .unwrap();
            assert!(!output.status.success(), "{flag} {values:?}");
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                stderr.contains("unique ordinary MCP service ID")
                    || stderr.contains("one ordinary MCP service ID"),
                "{flag} {values:?}"
            );
        }
    }
    assert!(!database.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_oauth_only_starts_with_safe_warning() {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let config_path = temp.path().join("mcp.jsonc");
    std::fs::write(
        &config_path,
        r#"{"mcp":{"servers":{"fixture":{"type":"remote","url":"https://example.invalid/mcp","oauth":{"client_id":"fixture-client"}}}}}"#,
    )
    .unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_linden-core"))
        .args(["serve", "--database"])
        .arg(&database)
        .args(["--mcp-config"])
        .arg(&config_path)
        .args(["--mcp-format", "opencode-jsonc"])
        .env("LINDEN_HTTP_PASSWORD", "fixture-only-password")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let stderr = child.stderr.take().unwrap();
    let _child = ChildGuard(child);
    let (ready, warning) = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::task::spawn_blocking(move || {
            let mut ready = String::new();
            let mut warning = String::new();
            BufReader::new(stdout).read_line(&mut ready).unwrap();
            BufReader::new(stderr).read_line(&mut warning).unwrap();
            (ready, warning)
        }),
    )
    .await
    .expect("OAuth pending must not delay CLI startup")
    .unwrap();
    assert!(ready.starts_with("linden-core listening on "));
    assert!(warning.contains("requires host-managed OAuth authorization"));
    assert!(!warning.contains("example.invalid"));
    assert!(!warning.contains("fixture-client"));
    assert!(database.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_rejects_model_protocol_that_disagrees_with_live_catalog() {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let (origin, _requests, gateway) = model_server().await;
    let result = tokio::task::spawn_blocking(move || {
        Command::new(env!("CARGO_BIN_EXE_linden-core"))
            .args(["serve", "--database"])
            .arg(&database)
            .args([
                "--model-origin",
                &origin,
                "--model-id",
                "fixture-model",
                "--model-protocol",
                "messages",
            ])
            .env("LINDEN_HTTP_PASSWORD", "fixture-only-password")
            .env("LINDEN_MODEL_BEARER", "fixture-model-bearer")
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("differs from gateway catalog"));
    assert!(!temp.path().join("sessions.sqlite").exists());
    gateway.abort();
}

// Work sessions need working folders, a coding feature.
#[cfg(feature = "coding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_starts_text_only_model_even_when_mcp_tools_are_connected() {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let config_path = temp.path().join("mcp.jsonc");
    let (mcp_url, listed, shutdown, mcp_task) = mcp_server().await;
    let (origin, requests, gateway) = model_server_with_tools(false).await;
    std::fs::write(
        &config_path,
        json!({"mcp":{"servers":{"fixture":{"type":"remote","url":mcp_url}}}}).to_string(),
    )
    .unwrap();
    let grant_directory = temp.path().to_path_buf();
    let mut child = Command::new(env!("CARGO_BIN_EXE_linden-core"))
        .args([
            "serve",
            "--hostname",
            "127.0.0.1",
            "--port",
            "0",
            "--database",
        ])
        .arg(&database)
        .args(["--mcp-config"])
        .arg(&config_path)
        .args([
            "--mcp-format",
            "opencode-jsonc",
            "--mcp-allow-service",
            "fixture",
            "--mcp-grant-directory",
        ])
        .arg(&grant_directory)
        .args([
            "--model-origin",
            &origin,
            "--model-id",
            "fixture-model",
            "--model-protocol",
            "chat_completions",
        ])
        .env("LINDEN_HTTP_PASSWORD", "fixture-only-password")
        .env("LINDEN_MODEL_BEARER", "fixture-model-bearer")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let _child = ChildGuard(child);
    let ready = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::task::spawn_blocking(move || {
            let mut ready = String::new();
            BufReader::new(stdout).read_line(&mut ready).unwrap();
            ready
        }),
    )
    .await
    .expect("text-only model must start despite connected MCP tools")
    .unwrap();
    let base = ready
        .trim()
        .strip_prefix("linden-core listening on ")
        .expect("text-only model and MCP runtime loaded before readiness");
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let created = client
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some("fixture-only-password"))
        .json(&json!({"id":"ses_text_only_mcp","location":{"directory":grant_directory.to_string_lossy()}}))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::OK);
    let inbox = client
        .post(format!("{base}/api/linden/session/ses_text_only_mcp/inbox"))
        .basic_auth("linden", Some("fixture-only-password"))
        .json(&json!({"id":"msg_text_only_mcp","kind":"user","payload":{"text":"hello"},"delivery":"queue"}))
        .send()
        .await
        .unwrap();
    assert_eq!(inbox.status(), StatusCode::OK);
    let turn = client
        .post(format!("{base}/api/linden/session/ses_text_only_mcp/turn"))
        .basic_auth("linden", Some("fixture-only-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(turn.status(), StatusCode::ACCEPTED);
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if !requests.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("text-only model receives a turn while MCP is connected");
    assert_eq!(requests.lock().unwrap()[0].get("tools"), None);
    let unleased_work = client
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some("fixture-only-password"))
        .json(&json!({"id":"ses_text_only_work","folders":[grant_directory.to_string_lossy()]}))
        .send()
        .await
        .unwrap();
    assert_eq!(unleased_work.status(), StatusCode::OK);
    let chat_turn = client
        .post(format!("{base}/api/linden/session/ses_text_only_work/turn"))
        .basic_auth("linden", Some("fixture-only-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(chat_turn.status(), StatusCode::ACCEPTED);
    assert_eq!(
        requests.lock().unwrap().len(),
        1,
        "a folder alone does not switch a conversation away from Chat"
    );
    assert!(listed.load(Ordering::SeqCst) >= 1);
    assert!(temp.path().join("sessions.sqlite").exists());
    shutdown.cancel();
    mcp_task.abort();
    gateway.abort();
}
