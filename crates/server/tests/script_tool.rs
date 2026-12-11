//! The Engineering mode's script tool over HTTP with a fake gateway: the
//! model sees only the script's result, the user approves the whole script
//! once (the fixture tools ask every time, like the real shell), and the
//! script is offered only in the Engineering mode.
#![cfg(feature = "code-mode")]

use axum::body::Body;
use axum::http::{header, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use linden_model_adapter::ModelSettings;
use linden_protocol::{TextProtocol, ToolDefinition};
use linden_server::{
    router, ModelRuntimeConfig, PreSessionWorkGrant, PreSessionWorkGrants, ServerState, ToolRuntime,
};
use linden_session_store::SessionStore;
use linden_tool_api::Cancellation;
use linden_tool_router::{
    BackendFailure, InvocationTicket, LocalBackend, McpBackend, ToolRouter, WorkspaceAccess,
};
use serde_json::{json, Map, Value};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tokio::net::TcpListener;

const SESSION: &str = "ses_script";
const PASSWORD: &str = "fixture-password";
/// Every line of the fixture command's output carries this marker.
const RAW: &str = "RAW_BUILD_LINE";

/// A shell that prints about 1 MiB (the command `wait` instead waits, up to
/// 10 s, until it is cancelled), and a read that returns a fixed text.
struct FixtureTools(Arc<AtomicUsize>, Arc<AtomicBool>);

impl LocalBackend for FixtureTools {
    fn invoke(
        &mut self,
        tool_id: &str,
        input: &Map<String, Value>,
        _authorized_path: Option<&Path>,
        cancel: &dyn Cancellation,
    ) -> Result<Value, BackendFailure> {
        self.0.fetch_add(1, Ordering::SeqCst);
        match tool_id {
            "shell" if input.get("command").and_then(Value::as_str) == Some("wait") => {
                let started = std::time::Instant::now();
                while started.elapsed() < Duration::from_secs(10) {
                    if cancel.is_cancelled() {
                        self.1.store(true, Ordering::SeqCst);
                        return Err(BackendFailure::Cancelled);
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                Ok(json!({"output": "", "exit": 0, "signal": null, "timeout": false, "truncated": false}))
            }
            "shell" => {
                let mut output = String::new();
                for line in 0..20_000 {
                    output.push_str(&format!("{RAW} {line:05} ok ................\n"));
                }
                output.push_str("error: 3 tests failed\n");
                Ok(
                    json!({"output": output, "exit": 1, "signal": null, "timeout": false,
                    "truncated": false, "command": input.get("command")}),
                )
            }
            _ => Ok(json!({"content": "fixture file"})),
        }
    }
}

struct NoMcp;

impl McpBackend for NoMcp {
    fn invoke(
        &mut self,
        _server_id: &str,
        _tool_name: &str,
        _input: &Map<String, Value>,
        _ticket: &InvocationTicket,
        _cancel: &dyn Cancellation,
    ) -> Result<Value, BackendFailure> {
        panic!("MCP backend must not run")
    }
}

/// Every turn: first the configured tool call, then a text answer.
async fn fake_gateway(
    tool: Arc<Mutex<(String, Value)>>,
    requests: Arc<Mutex<Vec<Value>>>,
) -> String {
    let gateway = Router::new().route(
        "/v1/chat/completions",
        post(move |Json(request): Json<Value>| {
            let tool = tool.clone();
            let requests = requests.clone();
            async move {
                let call = {
                    let mut requests = requests.lock().unwrap();
                    requests.push(request);
                    requests.len() - 1
                };
                let (name, arguments) = tool.lock().unwrap().clone();
                let frames = if call.is_multiple_of(2) {
                    vec![
                        json!({"choices":[{"delta":{"tool_calls":[{"index":0,"id":format!("call_{call}"),"function":{"name":name,"arguments":arguments.to_string()}}]}}]}),
                        json!({"choices":[{"delta":{},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":5,"completion_tokens":1}}),
                    ]
                } else {
                    vec![json!({"choices":[{"delta":{"content":"done"},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":1}})]
                };
                let frames = frames
                    .into_iter()
                    .map(|frame| format!("data: {frame}\n\n"))
                    .collect::<String>();
                (
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    Body::from(format!("{frames}data: [DONE]\n\n")),
                )
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, gateway).await.unwrap() });
    origin
}

struct Fixture {
    _temp: TempDir,
    base: String,
    client: reqwest::Client,
    invoked: Arc<AtomicUsize>,
    /// Set when the waiting fixture command saw its cancellation.
    cancelled: Arc<AtomicBool>,
    tool: Arc<Mutex<(String, Value)>>,
    requests: Arc<Mutex<Vec<Value>>>,
    _grants: Vec<PreSessionWorkGrant>,
}

impl Fixture {
    async fn new(agent: &str, approval: &str) -> Self {
        let temp = TempDir::new().unwrap();
        std::fs::create_dir_all(temp.path().join("chat")).unwrap();
        std::fs::create_dir_all(temp.path().join("a")).unwrap();
        let tool = Arc::new(Mutex::new(("script".to_owned(), json!({}))));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let origin = fake_gateway(tool.clone(), requests.clone()).await;
        let invoked = Arc::new(AtomicUsize::new(0));
        let cancelled = Arc::new(AtomicBool::new(false));
        let settings = ModelSettings {
            protocol: TextProtocol::ChatCompletions,
            model_id: "test-model".into(),
            system: Vec::new(),
            tools: Vec::new(),
            max_output_tokens: Some(64),
        };
        let work = temp.path().join("a").canonicalize().unwrap();
        let grants = PreSessionWorkGrants::default();
        let held = vec![grants.grant(&work).unwrap()];
        let state = ServerState::new(
            SessionStore::open(temp.path().join("sessions.sqlite")).unwrap(),
            PASSWORD.into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap()
        .with_agent_snapshot("{\"agents\":{}}")
        .unwrap()
        .with_model(ModelRuntimeConfig::new(origin, "fixture-bearer", settings).unwrap())
        .with_folderless_chat_directory(temp.path().join("chat").canonicalize().unwrap())
        .with_pre_session_work_grants(grants)
        .with_prompt_attachment_roots(|session| vec![std::path::PathBuf::from(&session.directory)])
        .with_tool_factory({
            let invoked = invoked.clone();
            let cancelled = cancelled.clone();
            move |_session, _places| {
                // The default policy asks for every call, like the shell.
                let mut router =
                    ToolRouter::new(FixtureTools(invoked.clone(), cancelled.clone()), NoMcp);
                let mut definitions = Vec::new();
                for name in ["shell", "read"] {
                    router
                        .register_local(name, name, name, WorkspaceAccess::None)
                        .map_err(|error| format!("{error:?}"))?;
                    definitions.push(ToolDefinition {
                        name: name.into(),
                        description: format!("fixture {name}"),
                        input_schema: json!({"type":"object"}),
                    });
                }
                ToolRuntime::from_router(router, definitions).map_err(str::to_owned)
            }
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router(state)).await.unwrap() });
        let fixture = Self {
            _temp: temp,
            base,
            client: reqwest::Client::new(),
            invoked,
            cancelled,
            tool,
            requests,
            _grants: held,
        };
        let directory = work.to_string_lossy().into_owned();
        let created = fixture
            .send(
                reqwest::Method::POST,
                "/api/linden/session",
                Some(json!({"id": SESSION, "location": {"directory": directory}})),
            )
            .await;
        assert_eq!(
            created.status(),
            StatusCode::OK,
            "{}",
            created.text().await.unwrap()
        );
        let settings = fixture
            .send(
                reqwest::Method::PUT,
                &format!("/api/linden/session/{SESSION}/workspace"),
                Some(json!({"folders": [&directory], "current": &directory, "approvalMode": approval})),
            )
            .await;
        assert_eq!(
            settings.status(),
            StatusCode::OK,
            "{}",
            settings.text().await.unwrap()
        );
        let selected = fixture
            .send(
                reqwest::Method::POST,
                &format!("/api/linden/session/{SESSION}/model"),
                Some(json!({"id":"test-model","providerID":"linden"})),
            )
            .await;
        assert_eq!(selected.status(), StatusCode::OK);
        let selected = fixture
            .send(
                reqwest::Method::POST,
                &format!("/api/linden/session/{SESSION}/agent"),
                Some(json!({ "agent": agent })),
            )
            .await;
        assert_eq!(selected.status(), StatusCode::NO_CONTENT);
        fixture
    }

    async fn send(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<Value>,
    ) -> reqwest::Response {
        let request = self
            .client
            .request(method, format!("{}{path}", self.base))
            .basic_auth("linden", Some(PASSWORD));
        match body {
            Some(body) => request.json(&body),
            None => request,
        }
        .send()
        .await
        .unwrap()
    }

    /// Runs one turn in which the model calls `script` with `code` and then
    /// answers; returns the stored script result record.
    /// Starts a turn in which the model calls `script` with `code`.
    async fn start_script(&self, code: &str, id: &str) {
        *self.tool.lock().unwrap() = ("script".into(), json!({"code": code, "timeout": 10000}));
        let queued = self
            .send(
                reqwest::Method::POST,
                &format!("/api/linden/session/{SESSION}/inbox"),
                Some(json!({"id":id,"kind":"user","payload":{"text":"run it"},"delivery":"queue"})),
            )
            .await;
        assert_eq!(queued.status(), StatusCode::OK);
        let started = self
            .send(
                reqwest::Method::POST,
                &format!("/api/linden/session/{SESSION}/turn"),
                None,
            )
            .await;
        let status = started.status();
        assert_eq!(
            status,
            StatusCode::ACCEPTED,
            "{}",
            started.text().await.unwrap()
        );
    }

    /// Waits until the model has been asked `count` times; returns the
    /// latest tool record.
    async fn finish(&self, count: usize) -> Value {
        for _ in 0..400 {
            if self.requests.lock().unwrap().len() >= count {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(
            self.requests.lock().unwrap().len(),
            count,
            "the turn did not finish"
        );
        // The last answer is recorded and the session released before the
        // next turn may start.
        for _ in 0..400 {
            let active = self
                .send(reqwest::Method::GET, "/api/linden/session?active=1", None)
                .await
                .json::<Value>()
                .await
                .unwrap();
            if !active["data"]
                .as_array()
                .is_some_and(|sessions| sessions.iter().any(|session| session["id"] == SESSION))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let messages = self
            .send(
                reqwest::Method::GET,
                &format!("/api/linden/session/{SESSION}/message"),
                None,
            )
            .await
            .json::<Value>()
            .await
            .unwrap();
        messages["data"]
            .as_array()
            .unwrap()
            .iter()
            .rev()
            .find(|message| message["kind"] == "tool")
            .map(|message| message["body"].clone())
            .expect("a tool record")
    }

    /// Runs one turn in which the model calls `script` with `code` and then
    /// answers; returns the stored script result record.
    async fn run_script(&self, code: &str, id: &str) -> Value {
        let before = self.requests.lock().unwrap().len();
        self.start_script(code, id).await;
        self.finish(before + 2).await
    }

    async fn pending(&self) -> Vec<Value> {
        let response = self
            .send(
                reqwest::Method::GET,
                &format!("/api/linden/session/{SESSION}/request"),
                None,
            )
            .await
            .json::<Value>()
            .await
            .unwrap();
        response["data"].as_array().cloned().unwrap_or_default()
    }

    async fn wait_pending(&self) -> Value {
        for _ in 0..400 {
            if let Some(request) = self.pending().await.into_iter().next() {
                return request;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("no pending request");
    }

    async fn reply(&self, id: &str, decision: &str) -> StatusCode {
        self.send(
            reqwest::Method::POST,
            &format!("/api/linden/session/{SESSION}/request/{id}/reply"),
            Some(json!({"response": {"decision": decision}})),
        )
        .await
        .status()
    }

    fn request(&self, index: usize) -> Value {
        self.requests.lock().unwrap()[index].clone()
    }
}

fn tool_names(request: &Value) -> Vec<String> {
    request["tools"]
        .as_array()
        .map(|tools| {
            tools
                .iter()
                .filter_map(|tool| tool["function"]["name"].as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

#[tokio::test]
async fn the_model_sees_only_what_the_script_returns() {
    let fixture = Fixture::new("engineering", "always").await;
    let record = fixture
        .run_script(
            "const run = await tools.shell({command: 'cargo test', timeout: 60000});\n\
             const lines = run.output.split('\\n');\n\
             return {exit: run.exit, lines: lines.length, errors: lines.filter(l => l.startsWith('error')) };",
            "msg_first",
        )
        .await;
    assert!(
        tool_names(&fixture.request(0)).contains(&"script".to_owned()),
        "{:?}",
        tool_names(&fixture.request(0))
    );
    assert_eq!(record["is_error"], false);
    assert_eq!(
        record["result"],
        json!({"exit": 1, "lines": 20_002, "errors": ["error: 3 tests failed"]})
    );
    // The steps keep the command, its exit code and the ends of its output.
    let step = &record["detail"]["steps"][0];
    assert_eq!(step["tool"], "shell");
    assert_eq!(step["input"]["command"], "cargo test");
    assert_eq!(step["exit"], 1);
    assert!(step["bytes"].as_u64().unwrap() > 800_000);
    assert!(step["output"].as_str().unwrap().len() < 8 * 1024);
    // The next model request carries the result, not the output or the steps.
    let next = fixture.request(1).to_string();
    assert!(next.contains("3 tests failed"));
    assert!(!next.contains(RAW));
    assert!(
        next.len() < 64 * 1024,
        "next request is {} bytes",
        next.len()
    );
    assert_eq!(fixture.invoked.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn in_auto_mode_the_user_approves_the_whole_script_once() {
    let fixture = Fixture::new("engineering", "auto").await;
    let code = "const run = await tools.shell({command: 'make', timeout: 1000});\n\
                const file = await tools.read({path: 'notes.txt'});\n\
                return {exit: run.exit, file: file.content};";
    fixture.start_script(code, "msg_first").await;
    let request = fixture.wait_pending().await;
    let card = &request["payload"]["request"];
    assert_eq!(card["action"], "script");
    assert_eq!(card["scriptCode"], code);
    assert_eq!(card["scriptTimeoutMs"], 10000);
    assert_eq!(card["onceOnly"], true);
    // Nothing ran before the approval, and it cannot be remembered.
    assert_eq!(fixture.invoked.load(Ordering::SeqCst), 0);
    let id = request["id"].as_str().unwrap();
    assert_eq!(fixture.reply(id, "always").await, StatusCode::BAD_REQUEST);
    assert_eq!(fixture.reply(id, "once").await, StatusCode::OK);
    // Both calls would ask on their own; the script's approval covers them.
    let record = fixture.finish(2).await;
    assert_eq!(record["is_error"], false, "{record}");
    assert_eq!(record["result"], json!({"exit": 1, "file": "fixture file"}));
    assert_eq!(fixture.invoked.load(Ordering::SeqCst), 2);
    assert!(fixture.pending().await.is_empty());
}

#[tokio::test]
async fn a_rejected_script_runs_nothing() {
    let fixture = Fixture::new("engineering", "ask").await;
    fixture
        .start_script(
            "return await tools.shell({command: 'make', timeout: 1000});",
            "msg_first",
        )
        .await;
    let request = fixture.wait_pending().await;
    assert_eq!(
        fixture
            .reply(request["id"].as_str().unwrap(), "reject")
            .await,
        StatusCode::OK
    );
    let record = fixture.finish(2).await;
    assert_eq!(record["is_error"], true);
    assert_eq!(record["result"]["error"], "permission denied");
    assert_eq!(fixture.invoked.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn failures_are_reported_plainly() {
    let fixture = Fixture::new("engineering", "always").await;
    let large = fixture
        .run_script("return 'x'.repeat(20000);", "msg_large")
        .await;
    assert_eq!(large["is_error"], true);
    assert_eq!(
        large["result"]["error"],
        "script result is 20002 bytes, over the 16384-byte limit; return less"
    );
    let thrown = fixture
        .run_script("throw new Error('no test target');", "msg_thrown")
        .await;
    assert_eq!(thrown["result"]["error"], "script failed: no test target");
    let background = fixture
        .run_script(
            "try { await tools.shell({command: 'serve', timeout: 1000, background: true}); }\n\
             catch (e) { return e.message; }",
            "msg_background",
        )
        .await;
    assert_eq!(
        background["result"],
        "background commands are not available in a script"
    );
    let missing = fixture
        .run_script("return typeof tools.write;", "msg_missing")
        .await;
    assert_eq!(missing["result"], "undefined");
    assert_eq!(fixture.invoked.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn other_modes_have_no_script() {
    for agent in ["chat", "office", "ask"] {
        let fixture = Fixture::new(agent, "always").await;
        *fixture.tool.lock().unwrap() = ("read".into(), json!({}));
        let queued = fixture
            .send(
                reqwest::Method::POST,
                &format!("/api/linden/session/{SESSION}/inbox"),
                Some(json!({"id":"msg_first","kind":"user","payload":{"text":"hi"},"delivery":"queue"})),
            )
            .await;
        assert_eq!(queued.status(), StatusCode::OK);
        fixture
            .send(
                reqwest::Method::POST,
                &format!("/api/linden/session/{SESSION}/turn"),
                None,
            )
            .await;
        for _ in 0..200 {
            if !fixture.requests.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            !tool_names(&fixture.request(0)).contains(&"script".to_owned()),
            "{agent} offers script"
        );
    }
}

#[tokio::test]
async fn stopping_the_turn_cancels_the_command_a_script_is_running() {
    let fixture = Fixture::new("engineering", "always").await;
    fixture
        .start_script(
            "await tools.shell({command: 'wait', timeout: 60000});\nreturn 'finished';",
            "msg_first",
        )
        .await;
    for _ in 0..400 {
        if fixture.invoked.load(Ordering::SeqCst) == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(fixture.invoked.load(Ordering::SeqCst), 1, "the command did not start");
    let stopped = std::time::Instant::now();
    let response = fixture
        .send(
            reqwest::Method::POST,
            &format!("/api/linden/session/{SESSION}/interrupt"),
            None,
        )
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    for _ in 0..200 {
        if fixture.cancelled.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        fixture.cancelled.load(Ordering::SeqCst),
        "the command was not cancelled within {:?}",
        stopped.elapsed()
    );
    // The model is not asked again: the turn ended with the stop.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(fixture.requests.lock().unwrap().len(), 1);
    // The next message does not run the stopped script again.
    let queued = fixture
        .send(
            reqwest::Method::POST,
            &format!("/api/linden/session/{SESSION}/inbox"),
            Some(json!({"id":"msg_next","kind":"user","payload":{"text":"go on"},"delivery":"queue"})),
        )
        .await;
    assert_eq!(queued.status(), StatusCode::OK);
    let started = fixture
        .send(
            reqwest::Method::POST,
            &format!("/api/linden/session/{SESSION}/turn"),
            None,
        )
        .await;
    assert_eq!(started.status(), StatusCode::ACCEPTED, "{}", started.text().await.unwrap());
    for _ in 0..400 {
        if fixture.requests.lock().unwrap().len() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(fixture.invoked.load(Ordering::SeqCst), 1, "the stopped script ran again");
    // The stopped call carries a result saying so, which the model reads.
    let record = fixture.finish(2).await;
    assert_eq!(record["is_error"], true);
    assert_eq!(
        record["result"]["error"],
        "stopped by the user before it finished; it may have partly taken effect"
    );
    // One model request carries both the stopped result and the new
    // message: the stopped step does not continue on its own first.
    let next = fixture.request(1).to_string();
    assert!(next.contains("stopped by the user"), "{next}");
    assert!(next.contains("go on"), "{next}");
    assert_eq!(fixture.requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn a_stopped_direct_command_is_settled_and_the_conversation_goes_on() {
    let fixture = Fixture::new("engineering", "always").await;
    *fixture.tool.lock().unwrap() = ("shell".into(), json!({"command": "wait"}));
    let queued = fixture
        .send(
            reqwest::Method::POST,
            &format!("/api/linden/session/{SESSION}/inbox"),
            Some(json!({"id":"msg_first","kind":"user","payload":{"text":"run it"},"delivery":"queue"})),
        )
        .await;
    assert_eq!(queued.status(), StatusCode::OK);
    for message in ["msg_first", "msg_next"] {
        if message == "msg_next" {
            let queued = fixture
                .send(
                    reqwest::Method::POST,
                    &format!("/api/linden/session/{SESSION}/inbox"),
                    Some(json!({"id":message,"kind":"user","payload":{"text":"go on"},"delivery":"queue"})),
                )
                .await;
            assert_eq!(queued.status(), StatusCode::OK);
        }
        let started = fixture
            .send(reqwest::Method::POST, &format!("/api/linden/session/{SESSION}/turn"), None)
            .await;
        assert_eq!(started.status(), StatusCode::ACCEPTED, "{}", started.text().await.unwrap());
        if message == "msg_first" {
            for _ in 0..400 {
                if fixture.invoked.load(Ordering::SeqCst) == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let response = fixture
                .send(reqwest::Method::POST, &format!("/api/linden/session/{SESSION}/interrupt"), None)
                .await;
            assert_eq!(response.status(), StatusCode::OK);
            for _ in 0..200 {
                if fixture.cancelled.load(Ordering::SeqCst) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert!(fixture.cancelled.load(Ordering::SeqCst));
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
    // The next message is answered (the model is asked again), and the
    // stopped command neither runs again nor blocks the conversation.
    let record = fixture.finish(2).await;
    assert_eq!(
        record["result"]["error"],
        "stopped by the user before it finished; it may have partly taken effect"
    );
    assert_eq!(fixture.invoked.load(Ordering::SeqCst), 1);
}
