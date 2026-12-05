//! Desktop HTTP regression for the retired code-mode switch. The same MCP
//! service must be a direct model tool for every legacy codemode value.

use axum::body::Body;
use axum::http::{header, HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use linden_mcp_import::{
    parse_import, plan_import, preview_import, CurrentSnapshot, DecisionKind, Destination,
    ImportDecision, ImportFormat, ImportOrigin, Platform,
};
use rmcp::{
    model::{
        CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, ListToolsResult,
        ServerCapabilities, ServerConfig, Tool,
    },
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
    invoked: Arc<AtomicUsize>,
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

    async fn call_tool(
        &self,
        _request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, rmcp::ErrorData> {
        self.invoked.fetch_add(1, Ordering::SeqCst);
        Ok(
            CallToolResult::success(vec![ContentBlock::text("must be denied by session policy")])
                .into(),
        )
    }
}

async fn mcp_server() -> (
    String,
    Arc<AtomicUsize>,
    Arc<AtomicUsize>,
    CancellationToken,
    tokio::task::JoinHandle<()>,
) {
    let listed = Arc::new(AtomicUsize::new(0));
    let invoked = Arc::new(AtomicUsize::new(0));
    let fixture = FixtureMcp {
        listed: listed.clone(),
        invoked: invoked.clone(),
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
    let task = tokio::spawn(async move {
        axum::serve(listener, Router::new().nest_service("/mcp", service))
            .await
            .unwrap();
    });
    (url, listed, invoked, shutdown, task)
}

async fn model_server() -> (String, Arc<Mutex<Vec<Value>>>, tokio::task::JoinHandle<()>) {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let recorded = requests.clone();
    let router = Router::new()
        .route(
            "/v1/models",
            get(|headers: HeaderMap| async move {
                assert_eq!(
                    headers[header::AUTHORIZATION],
                    "Bearer fixture-model-bearer"
                );
                Json(json!({"data":[{
                    "id":"fixture-model",
                    "name":"Fixture Model",
                    "category":"text_generation",
                    "provider":"linden",
                    "protocol":"chat_completions",
                    "context_limit":32768,
                    "output_limit":2048,
                    "tools":true,
                    "input_modalities":["text"]
                }]}))
            }),
        )
        .route(
            "/v1/chat/completions",
            post(move |headers: HeaderMap, Json(request): Json<Value>| {
                let recorded = recorded.clone();
                async move {
                    assert_eq!(
                        headers[header::AUTHORIZATION],
                        "Bearer fixture-model-bearer"
                    );
                    let number = {
                        let mut seen = recorded.lock().unwrap();
                        seen.push(request);
                        seen.len()
                    };
                    let frame = if number == 1 {
                        json!({"choices":[{"delta":{"tool_calls":[{
                            "index":0,
                            "id":"call_fixture_echo",
                            "function":{"name":"fixture_echo","arguments":"{}"}
                        }]},"finish_reason":"tool_calls"}]})
                    } else {
                        json!({"choices":[{"delta":{"content":"done"},"finish_reason":"stop"}]})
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
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (origin, requests, task)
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

async fn run_turn(
    client: &reqwest::Client,
    base: &str,
    id: &str,
    stream: &mut reqwest::Response,
    buffer: &mut String,
) {
    let queued = client
        .post(format!("{base}/api/linden/session/{id}/inbox"))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"id":format!("msg_{id}"),"kind":"user","payload":{"text":"hello"},"delivery":"queue"}))
        .send()
        .await
        .unwrap();
    assert_eq!(queued.status(), StatusCode::OK);
    let started = client
        .post(format!("{base}/api/linden/session/{id}/turn"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(started.status(), StatusCode::ACCEPTED);
    for _ in 0..30 {
        let event = next_event(stream, buffer).await;
        if event["type"] == "session.turn.finished" && event["data"]["sessionID"] == id {
            assert_eq!(event["data"]["status"], "completed");
            return;
        }
    }
    panic!("turn did not finish");
}

async fn one_mode(codemode: Option<bool>) {
    let temp = TempDir::new().unwrap();
    let granted = temp.path().join("granted");
    let ungranted = temp.path().join("ungranted");
    std::fs::create_dir(&granted).unwrap();
    std::fs::create_dir(&ungranted).unwrap();
    let (mcp_url, listed, invoked, shutdown, mcp_task) = mcp_server().await;
    let (model_origin, requests, model_task) = model_server().await;
    let mut config = json!({"mcp":{"servers":{
        "fixture":{"type":"remote","url":mcp_url}
    }}});
    if let Some(value) = codemode {
        config["mcp"]["servers"]["fixture"]["codemode"] = json!(value);
    }
    let source = config.to_string();
    let parsed = parse_import(
        ImportFormat::OpenCodeJsonc,
        source.as_bytes(),
        ImportOrigin::SelectedFile,
    )
    .unwrap();
    let destination = Destination::Account {
        profile_id: "fixture-profile".into(),
    };
    let snapshot = CurrentSnapshot::default();
    let preview = preview_import(&parsed, &snapshot, &destination, Platform::Desktop);
    let plan = plan_import(
        &parsed,
        &[ImportDecision {
            name: "fixture".into(),
            kind: DecisionKind::Create,
        }],
        preview.expected_revision,
        &snapshot,
        &destination,
        Platform::Desktop,
    )
    .unwrap();
    assert_eq!(
        plan.actions[0].server.as_ref().unwrap().runtime.codemode,
        codemode
    );

    let config_path = temp.path().join("mcp.jsonc");
    std::fs::write(&config_path, &source).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_linden-core"))
        .args([
            "serve",
            "--hostname",
            "127.0.0.1",
            "--port",
            "0",
            "--database",
        ])
        .arg(temp.path().join("sessions.sqlite"))
        .args(["--mcp-config"])
        .arg(&config_path)
        .args([
            "--mcp-format",
            "opencode-jsonc",
            "--mcp-allow-service",
            "fixture",
            "--mcp-grant-directory",
        ])
        .arg(&granted)
        .args([
            "--model-origin",
            &model_origin,
            "--model-id",
            "fixture-model",
            "--model-protocol",
            "chat_completions",
        ])
        .env_clear()
        .env("LINDEN_HTTP_PASSWORD", "fixture-password")
        .env("LINDEN_MODEL_BEARER", "fixture-model-bearer")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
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
        .expect("MCP and model catalog loaded before readiness");
    assert!(listed.load(Ordering::SeqCst) >= 1);
    assert_eq!(std::fs::read_to_string(&config_path).unwrap(), source);

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let mut stream = client
        .get(format!("{base}/api/linden/event"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );
    for (id, directory) in [
        ("ses_granted", granted.as_path()),
        ("ses_ungranted", ungranted.as_path()),
    ] {
        let created = client
            .post(format!("{base}/api/linden/session"))
            .basic_auth("linden", Some("fixture-password"))
            .json(&json!({"id":id,"location":{"directory":directory.to_string_lossy()}}))
            .send()
            .await
            .unwrap();
        assert_eq!(created.status(), StatusCode::OK);
        run_turn(&client, base, id, &mut stream, &mut buffer).await;
    }
    let sent = requests.lock().unwrap();
    assert_eq!(sent.len(), 3);
    for request in sent.iter().take(2) {
        let names = request["tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|tool| tool["function"]["name"].as_str())
            .collect::<Vec<_>>();
        assert!(
            !names.contains(&"fixture_echo"),
            "core Chat must not borrow an MCP grant from its directory"
        );
        assert!(!names.contains(&"execute"));
        assert!(!names.contains(&"search"));
    }
    let ungranted_names = sent[2]["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|tool| tool["function"]["name"].as_str())
        .collect::<Vec<_>>();
    assert!(!ungranted_names.contains(&"fixture_echo"));
    assert_eq!(
        invoked.load(Ordering::SeqCst),
        0,
        "a chat must never invoke a directory-granted MCP tool"
    );
    drop(sent);
    drop(child);
    shutdown.cancel();
    mcp_task.abort();
    model_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn core_chat_never_borrows_legacy_directory_grant_for_any_codemode() {
    for codemode in [None, Some(true), Some(false)] {
        one_mode(codemode).await;
    }
}
