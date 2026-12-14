//! `--compaction-mcp-service`: the host's summary service writes compaction
//! summaries through `plan` and `summarize`, and no model ever sees its tools.

use axum::body::Body;
use axum::http::{header, HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use rmcp::{
    model::{
        CallToolRequestParams, CallToolResponse, CallToolResult, ListToolsResult,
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

#[derive(Clone)]
struct SummaryService {
    calls: Arc<Mutex<Vec<Value>>>,
}

impl ServerHandler for SummaryService {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        _request: Option<rmcp::model::PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        Ok(ListToolsResult::with_all_items(vec![
            Tool::new("plan", "Plan a summary", Arc::new(Default::default())),
            Tool::new("summarize", "Write a summary", Arc::new(Default::default())),
        ]))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, rmcp::ErrorData> {
        let arguments = Value::Object(request.arguments.clone().unwrap_or_default());
        self.calls
            .lock()
            .unwrap()
            .push(json!({"name": request.name.as_ref(), "arguments": arguments}));
        let content = match request.name.as_ref() {
            "plan" => json!({"inputBudgetTokens": 20_000}),
            _ => json!({"summary": "Summary written by the host service."}),
        };
        Ok(CallToolResult::structured(content).into())
    }
}

async fn summary_server() -> (String, Arc<Mutex<Vec<Value>>>) {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let fixture = SummaryService {
        calls: calls.clone(),
    };
    let config = StreamableHttpServerConfig::default()
        .with_legacy_session_mode(true)
        .with_json_response(true)
        .with_sse_keep_alive(None);
    let service: StreamableHttpService<SummaryService, LocalSessionManager> =
        StreamableHttpService::new(
            move || Ok::<_, std::io::Error>(fixture.clone()),
            Default::default(),
            config,
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/mcp", listener.local_addr().unwrap());
    tokio::spawn(async move {
        axum::serve(listener, Router::new().nest_service("/mcp", service))
            .await
            .unwrap();
    });
    (url, calls)
}

async fn model_server() -> (String, Arc<Mutex<Vec<Value>>>) {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let recorded = requests.clone();
    let router = Router::new()
        .route(
            "/v1/models",
            get(|| async {
                Json(json!({"data":[{
                    "id":"fixture-model", "name":"Fixture Model", "category":"text_generation",
                    "provider":"linden", "protocol":"chat_completions",
                    "context_limit":100, "output_limit":64, "tools":true,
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
                            "data: {\"choices\":[{\"delta\":{\"content\":\"Model answer\"},\"finish_reason\":\"stop\"}]}\n\n",
                            "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":30,\"completion_tokens\":2}}\n\n",
                            "data: [DONE]\n\n"
                        )),
                    )
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (origin, requests)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn designated_service_writes_summaries_and_stays_hidden_from_models() {
    let temp = TempDir::new().unwrap();
    let account_id = "616263";
    let engine_root = temp.path().join("engine").join(account_id);
    let account_chat = temp
        .path()
        .join("accounts")
        .join(account_id)
        .join("chat-workspace");
    std::fs::create_dir_all(engine_root.join("config/linden")).unwrap();
    std::fs::create_dir_all(engine_root.join("data")).unwrap();
    std::fs::create_dir_all(&account_chat).unwrap();
    let (service_url, calls) = summary_server().await;
    let (model_origin, requests) = model_server().await;
    let mcp_config = engine_root.join("config/linden/linden.jsonc");
    std::fs::write(
        &mcp_config,
        format!(
            r#"{{"mcp": {{"servers": {{
                "host_summary": {{"type":"remote","url":"{service_url}"}}
            }}}}}}"#
        ),
    )
    .unwrap();
    let database = engine_root.join("data/unter-den-linden/sessions.sqlite");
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
        .arg("--mcp-config")
        .arg(&mcp_config)
        .args([
            "--mcp-format",
            "opencode-jsonc",
            "--mcp-allow-service",
            "host_summary",
        ])
        .arg("--mcp-grant-directory")
        .arg(&account_chat)
        .args([
            "--model-origin",
            &model_origin,
            "--model-id",
            "fixture-model",
            "--model-protocol",
            "chat_completions",
            // Even a chat-designated service stays hidden once it is the
            // compaction service.
            "--chat-mcp-service",
            "host_summary",
            "--compaction-mcp-service",
            "host_summary",
        ])
        .arg("--chat-directory")
        .arg(&account_chat)
        .current_dir(&engine_root)
        .env_clear()
        .env("XDG_CONFIG_HOME", engine_root.join("config"))
        .env("XDG_DATA_HOME", engine_root.join("data"))
        .env("LINDEN_HTTP_PASSWORD", "fixture-only-password")
        .env("LINDEN_MODEL_BEARER", "fixture-model-bearer")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let _child = ChildGuard(child);
    let line = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::task::spawn_blocking(move || {
            let mut line = String::new();
            BufReader::new(stdout).read_line(&mut line).unwrap();
            line
        }),
    )
    .await
    .expect("startup deadline")
    .unwrap();
    let base = line
        .trim()
        .strip_prefix("linden-core listening on ")
        .unwrap()
        .to_owned();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let created = client
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some("fixture-only-password"))
        .json(&json!({"id":"ses_summary","location":{"directory":account_chat.to_string_lossy()}}))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::OK);
    // The fixture model's 100-token window makes the second turn compact.
    for (index, text) in ["first question to summarize", "second question"]
        .iter()
        .enumerate()
    {
        let inbox = client
            .post(format!("{base}/api/linden/session/ses_summary/inbox"))
            .basic_auth("linden", Some("fixture-only-password"))
            .json(&json!({"id":format!("msg_q{index}"),"kind":"user","payload":{"text":text},"delivery":"queue"}))
            .send()
            .await
            .unwrap();
        assert_eq!(inbox.status(), StatusCode::OK);
        let turn = client
            .post(format!("{base}/api/linden/session/ses_summary/turn"))
            .basic_auth("linden", Some("fixture-only-password"))
            .send()
            .await
            .unwrap();
        assert_eq!(turn.status(), StatusCode::ACCEPTED);
        for _ in 0..200 {
            if requests.lock().unwrap().len() > index {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(requests.lock().unwrap().len(), index + 1);
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let calls = calls.lock().unwrap().clone();
    let names = calls
        .iter()
        .map(|call| call["name"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(names, ["plan", "summarize"], "{calls:?}");
    assert_eq!(calls[0]["arguments"]["conversation"], "fixture-model");
    assert!(calls[0]["arguments"]["needed"].as_u64().unwrap() > 0);
    let prompt = calls[1]["arguments"]["prompt"].as_str().unwrap();
    assert!(prompt.contains("first question to summarize"));
    assert!(!prompt.contains("second question"));
    let requests = requests.lock().unwrap().clone();
    for request in &requests {
        let text = request.to_string();
        assert!(!text.contains("You are compacting"), "no model summary");
        assert!(!text.contains("host_summary_"), "service tools stay hidden");
    }
    assert!(requests[1]
        .to_string()
        .contains("Summary written by the host service."));
    // The host bills its own summary: the session's usage stays known and
    // counts only the conversation model's two answers.
    let messages: Value = client
        .get(format!("{base}/api/linden/session/ses_summary/message"))
        .basic_auth("linden", Some("fixture-only-password"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let assistant = messages["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| item["kind"] == "assistant")
        .collect::<Vec<_>>();
    assert_eq!(assistant.len(), 2, "{messages}");
    assert_eq!(
        assistant
            .iter()
            .map(|item| item["body"]["usage"]["input_tokens"].as_u64().unwrap())
            .sum::<u64>(),
        60,
        "{messages}"
    );
    assert_eq!(
        assistant
            .iter()
            .map(|item| item["body"]["usage"]["output_tokens"].as_u64().unwrap())
            .sum::<u64>(),
        4,
        "{messages}"
    );
}
