//! Workspace settings over HTTP: the rules the core derives from the approval
//! mode and folders, remembering a grant, the always mode approving by itself,
//! and folders that disappear.
#![cfg(feature = "coding")]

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
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tokio::net::TcpListener;

const SESSION: &str = "ses_workspace";
const PASSWORD: &str = "fixture-password";

struct CountingLocal(Arc<AtomicUsize>);

impl LocalBackend for CountingLocal {
    fn invoke(
        &mut self,
        _tool_id: &str,
        _input: &Map<String, Value>,
        _authorized_path: Option<&Path>,
        _cancel: &dyn Cancellation,
    ) -> Result<Value, BackendFailure> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(json!({"result":"fixture result"}))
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

/// Every model call: first a fixture tool call, then a text answer, again
/// for each later turn.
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
    temp: TempDir,
    base: String,
    client: reqwest::Client,
    invoked: Arc<AtomicUsize>,
    /// The tool call the model makes at the start of each turn.
    tool: Arc<Mutex<(String, Value)>>,
    requests: Arc<Mutex<Vec<Value>>>,
    _grants: Vec<PreSessionWorkGrant>,
}

impl Fixture {
    async fn new() -> Self {
        Self::new_in("a").await
    }

    /// A conversation whose session starts in the folder `start`.
    async fn new_in(start: &str) -> Self {
        Self::build(start, false).await
    }

    /// A conversation in `a`, which is a Git repository with one commit.
    async fn with_repository() -> Self {
        Self::build("a", true).await
    }

    async fn build(start: &str, repository: bool) -> Self {
        let temp = TempDir::new().unwrap();
        std::fs::create_dir_all(temp.path().join("chat")).unwrap();
        std::fs::create_dir_all(temp.path().join("a")).unwrap();
        std::fs::create_dir_all(temp.path().join("b")).unwrap();
        if repository {
            let a = temp.path().join("a");
            git(&a, &["init", "-q", "-b", "main"]);
            std::fs::write(a.join("note.txt"), "first\n").unwrap();
            git(&a, &["add", "note.txt"]);
            git(&a, &["commit", "-q", "-m", "initial"]);
        }
        let tool = Arc::new(Mutex::new((
            "fixture_tool".to_owned(),
            json!({"value": "sample"}),
        )));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let origin = fake_gateway(tool.clone(), requests.clone()).await;
        let invoked = Arc::new(AtomicUsize::new(0));
        let settings = ModelSettings {
            protocol: TextProtocol::ChatCompletions,
            model_id: "test-model".into(),
            system: Vec::new(),
            tools: Vec::new(),
            max_output_tokens: Some(64),
        };
        // Work folders require host leases before a model step can run.
        let grants = PreSessionWorkGrants::default();
        let held_grants = ["a", "b"]
            .into_iter()
            .map(|name| {
                grants
                    .grant(&temp.path().join(name).canonicalize().unwrap())
                    .unwrap()
            })
            .collect();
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
        .with_prompt_attachment_roots(|session| {
            vec![std::path::PathBuf::from(&session.directory)]
        })
        .with_ask_actions(vec!["fixture.submit".into()])
        .with_folder_requests()
        .with_tool_factory({
            let invoked = invoked.clone();
            move |_session, _| {
                let mut router = ToolRouter::new(CountingLocal(invoked.clone()), NoMcp);
                router
                    .register_local(
                        "fixture_tool",
                        "fixture_tool",
                        "fixture.invoke",
                        WorkspaceAccess::None,
                    )
                    .map_err(|error| format!("{error:?}"))?;
                ToolRuntime::from_router(
                    router,
                    vec![ToolDefinition {
                        name: "fixture_tool".into(),
                        description: "A local test tool".into(),
                        input_schema: json!({"type":"object","properties":{"value":{"type":"string"}}}),
                    }],
                )
                .map_err(str::to_owned)
            }
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router(state)).await.unwrap() });
        let fixture = Self {
            base,
            client: reqwest::Client::new(),
            invoked,
            tool,
            requests,
            _grants: held_grants,
            temp,
        };
        let directory = fixture.folder(start);
        let response = fixture
            .send(
                reqwest::Method::POST,
                "/api/linden/session",
                Some(json!({
                    "id": SESSION,
                    "location": {"directory": directory}
                })),
            )
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        let selected = fixture
            .send(
                reqwest::Method::POST,
                &format!("/api/linden/session/{SESSION}/model"),
                Some(json!({"id":"test-model","providerID":"linden"})),
            )
            .await;
        assert_eq!(selected.status(), StatusCode::OK);
        if start != "chat" {
            let selected = fixture
                .send(
                    reqwest::Method::POST,
                    &format!("/api/linden/session/{SESSION}/agent"),
                    Some(json!({"agent":"engineering"})),
                )
                .await;
            assert_eq!(selected.status(), StatusCode::NO_CONTENT);
        }
        fixture
    }

    fn folder(&self, name: &str) -> String {
        self.temp
            .path()
            .join(name)
            .canonicalize()
            .unwrap()
            .to_string_lossy()
            .into_owned()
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

    async fn put(&self, body: Value) -> reqwest::Response {
        self.send(
            reqwest::Method::PUT,
            &format!("/api/linden/session/{SESSION}/workspace"),
            Some(body),
        )
        .await
    }

    async fn workspace(&self, check: bool) -> Value {
        let path = format!(
            "/api/linden/session/{SESSION}/workspace{}",
            if check { "?check=1" } else { "" }
        );
        let response = self.send(reqwest::Method::GET, &path, None).await;
        let status = response.status();
        if status != StatusCode::OK {
            panic!(
                "workspace read {status}: {}",
                response.text().await.unwrap()
            );
        }
        response.json::<Value>().await.unwrap()["data"].clone()
    }

    async fn permissions(&self) -> Value {
        let response = self
            .send(
                reqwest::Method::GET,
                &format!("/api/linden/session/{SESSION}"),
                None,
            )
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        response.json::<Value>().await.unwrap()["data"]["permissions"].clone()
    }

    async fn start_turn(&self, text: &str, id: &str) {
        let response = self
            .send(
                reqwest::Method::POST,
                &format!("/api/linden/session/{SESSION}/inbox"),
                Some(json!({"id":id,"kind":"user","payload":{"text":text},"delivery":"queue"})),
            )
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        let response = self
            .send(
                reqwest::Method::POST,
                &format!("/api/linden/session/{SESSION}/turn"),
                None,
            )
            .await;
        assert_eq!(response.status(), StatusCode::ACCEPTED);
    }

    async fn pending(&self) -> Vec<Value> {
        let response = self
            .send(
                reqwest::Method::GET,
                &format!("/api/linden/session/{SESSION}/request"),
                None,
            )
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        response.json::<Value>().await.unwrap()["data"]
            .as_array()
            .cloned()
            .unwrap_or_default()
    }

    async fn wait_for(&self, mut done: impl FnMut(&Self) -> bool) {
        for _ in 0..200 {
            if done(self) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("condition never held");
    }

    async fn wait_pending(&self) -> Value {
        for _ in 0..200 {
            if let Some(request) = self.pending().await.into_iter().next() {
                return request;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("no pending request");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_core_derives_rules_from_the_mode_and_folders() {
    let fixture = Fixture::new().await;
    let (a, b) = (fixture.folder("a"), fixture.folder("b"));
    // Without settings: automatic approvals, no folders.
    let initial = fixture.workspace(false).await;
    assert_eq!(initial["approvalMode"], "auto");
    assert_eq!(initial["folders"], json!([]));

    let response = fixture
        .put(json!({"folders": [a, b], "current": a, "approvalMode": "auto"}))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let set = response.json::<Value>().await.unwrap()["data"].clone();
    assert_eq!(set["folders"], json!([a, b]));
    assert_eq!(set["current"], a);
    assert_eq!(
        fixture.permissions().await,
        json!([
            {"action":"*","resource":"*","effect":"allow"},
            {"action":"external_directory","resource":"*","effect":"ask"},
            {"action":"external_directory","resource":format!("{a}/*"),"effect":"allow"},
            {"action":"external_directory","resource":format!("{b}/*"),"effect":"allow"},
            {"action":"fixture.submit","resource":"*","effect":"ask"},
            {"action":"request_folder","resource":"*","effect":"ask"},
        ])
    );
    assert_eq!(
        fixture.put(json!({"approvalMode": "ask"})).await.status(),
        StatusCode::OK
    );
    assert_eq!(
        fixture.permissions().await,
        json!([{"action":"*","resource":"*","effect":"ask"}])
    );

    // Invalid settings change nothing.
    let chat = fixture.folder("chat");
    for body in [
        json!({"approvalMode": "sometimes"}),
        json!({"folders": [a]}),
        json!({"folders": [a, a], "current": a}),
        json!({"folders": ["relative"], "current": "relative"}),
        json!({"folders": [a], "current": b}),
        json!({"folders": [chat], "current": chat}),
        json!({"folders": [], "current": a}),
        json!({"removed": ["/never/removed"]}),
        json!({"grants": [{"action":"x","resource":"*","effect":"deny"}]}),
        json!({"extra": true}),
    ] {
        let response = fixture.put(body.clone()).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{body}");
    }
    assert_eq!(fixture.workspace(false).await["folders"], json!([a, b]));
}

#[tokio::test(flavor = "multi_thread")]
async fn remembering_a_grant_keeps_it_in_the_settings_and_ask_mode_refuses() {
    let fixture = Fixture::new().await;
    let a = fixture.folder("a");
    fixture
        .put(json!({"folders": [a], "current": a, "approvalMode": "ask"}))
        .await;
    fixture.start_turn("call the tool", "msg_user_1").await;
    let request = fixture.wait_pending().await;
    let id = request["id"].as_str().unwrap().to_owned();
    let reply = |decision: &str| json!({"response": {"decision": decision}});
    let refused = fixture
        .send(
            reqwest::Method::POST,
            &format!("/api/linden/session/{SESSION}/request/{id}/reply"),
            Some(reply("always")),
        )
        .await;
    assert_eq!(refused.status(), StatusCode::BAD_REQUEST);

    fixture.put(json!({"approvalMode": "auto"})).await;
    let remembered = fixture
        .send(
            reqwest::Method::POST,
            &format!("/api/linden/session/{SESSION}/request/{id}/reply"),
            Some(reply("always")),
        )
        .await;
    assert_eq!(remembered.status(), StatusCode::OK);
    let rules = fixture.permissions().await;
    let rules = rules.as_array().unwrap();
    assert!(
        rules
            .iter()
            .any(|rule| rule["action"] == "fixture.invoke" && rule["effect"] == "allow"),
        "{rules:?}"
    );
    // Grants stay before the folder request rule and survive a mode change.
    assert_eq!(rules.last().unwrap()["action"], "request_folder");
    fixture.put(json!({"approvalMode": "always"})).await;
    let rules = fixture.permissions().await;
    assert!(rules
        .as_array()
        .unwrap()
        .iter()
        .any(|rule| rule["action"] == "fixture.invoke"));
    fixture
        .wait_for(|fixture| fixture.invoked.load(Ordering::SeqCst) == 1)
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_always_mode_approves_waiting_and_new_requests() {
    let fixture = Fixture::new().await;
    let a = fixture.folder("a");
    fixture.put(json!({"folders": [a], "current": a})).await;
    fixture.start_turn("call the tool", "msg_user_1").await;
    fixture.wait_pending().await;
    assert_eq!(fixture.invoked.load(Ordering::SeqCst), 0);

    // Switching to always approves what already waits.
    assert_eq!(
        fixture
            .put(json!({"approvalMode": "always"}))
            .await
            .status(),
        StatusCode::OK
    );
    fixture
        .wait_for(|fixture| fixture.invoked.load(Ordering::SeqCst) == 1)
        .await;

    // A new request in always mode never waits for the user.
    tokio::time::sleep(Duration::from_millis(300)).await;
    fixture.start_turn("again", "msg_user_2").await;
    fixture
        .wait_for(|fixture| fixture.invoked.load(Ordering::SeqCst) == 2)
        .await;
    fixture
        .wait_for(|fixture| fixture.requests.lock().unwrap().len() == 4)
        .await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let latest = fixture
            .send(
                reqwest::Method::GET,
                &format!("/api/linden/session/{SESSION}/run/latest"),
                None,
            )
            .await;
        assert_eq!(latest.status(), StatusCode::OK);
        let latest: Value = latest.json().await.unwrap();
        if latest["data"]["status"] == "completed" {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "{latest}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(fixture.pending().await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn folders_that_disappear_are_kept_as_removed() {
    let fixture = Fixture::new().await;
    let (a, b) = (fixture.folder("a"), fixture.folder("b"));
    fixture.put(json!({"folders": [a, b], "current": a})).await;
    std::fs::remove_dir(fixture.temp.path().join("b")).unwrap();
    // Reading without the check leaves the list alone.
    assert_eq!(fixture.workspace(false).await["folders"], json!([a, b]));
    let checked = fixture.workspace(true).await;
    assert_eq!(checked["folders"], json!([a]));
    assert_eq!(checked["removed"], json!([b]));
    let rules = fixture.permissions().await;
    assert!(!rules.to_string().contains(&format!("{b}/*")));

    // A folder added back leaves the removed list; the list only shrinks.
    std::fs::create_dir(fixture.temp.path().join("b")).unwrap();
    let b = fixture.folder("b");
    let back = fixture.put(json!({"folders": [a, b], "current": a})).await;
    assert_eq!(
        back.json::<Value>().await.unwrap()["data"]["removed"],
        json!([])
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_subagent_follows_its_root_and_cannot_change_the_settings() {
    let fixture = Fixture::new().await;
    let a = fixture.folder("a");
    let child = fixture
        .send(
            reqwest::Method::POST,
            "/api/linden/session",
            Some(json!({
                "id": "ses_workspace_child",
                "parentId": SESSION
            })),
        )
        .await;
    assert_eq!(child.status(), StatusCode::OK);
    fixture
        .put(json!({"folders": [a], "current": a, "approvalMode": "ask"}))
        .await;
    let path = "/api/linden/session/ses_workspace_child/workspace";
    let settings = fixture.send(reqwest::Method::GET, path, None).await;
    assert_eq!(
        settings.json::<Value>().await.unwrap()["data"]["approvalMode"],
        "ask"
    );
    let refused = fixture
        .send(
            reqwest::Method::PUT,
            path,
            Some(json!({"approvalMode": "auto"})),
        )
        .await;
    assert_eq!(refused.status(), StatusCode::BAD_REQUEST);
}

impl Fixture {
    fn script_tool(&self, name: &str, arguments: Value) {
        *self.tool.lock().unwrap() = (name.to_owned(), arguments);
    }

    fn request(&self, index: usize) -> Option<String> {
        self.requests
            .lock()
            .unwrap()
            .get(index)
            .map(Value::to_string)
    }

    async fn wait_request(&self, index: usize) -> String {
        for _ in 0..200 {
            if let Some(request) = self.request(index) {
                return request;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("model call {index} never came");
    }

    async fn reply(&self, id: &str, response: Value) -> reqwest::Response {
        self.send(
            reqwest::Method::POST,
            &format!("/api/linden/session/{SESSION}/request/{id}/reply"),
            Some(json!({ "response": response })),
        )
        .await
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn approving_a_folder_request_adds_the_folder_and_moves_a_folderless_chat() {
    let fixture = Fixture::new_in("chat").await;
    let b = fixture.folder("b");
    fixture.script_tool(
        "request_folder",
        json!({"reason": "Read the project", "path": b}),
    );
    fixture.start_turn("look at my project", "msg_user_1").await;
    let request = fixture.wait_pending().await;
    assert_eq!(request["payload"]["request"]["action"], "request_folder");
    assert_eq!(request["payload"]["request"]["reason"], "Read the project");
    let id = request["id"].as_str().unwrap().to_owned();
    // Approving needs the chosen folder.
    let missing = fixture.reply(&id, json!({"decision": "once"})).await;
    assert_eq!(missing.status(), StatusCode::BAD_REQUEST);
    let approved = fixture
        .reply(&id, json!({"decision": "once", "directory": b}))
        .await;
    assert_eq!(approved.status(), StatusCode::OK);
    let result = fixture.wait_request(1).await;
    assert!(
        result.contains(&format!("The user granted access to {b}")),
        "{result}"
    );
    assert_eq!(fixture.workspace(false).await["folders"], json!([b]));
    // The conversation moved into the folder it was given.
    for _ in 0..200 {
        if fixture.workspace(false).await["current"] == b {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(fixture.workspace(false).await["current"], b);
    let rules = fixture.permissions().await.to_string();
    assert!(rules.contains(&format!("{b}/*")), "{rules}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_folder_request_inside_a_working_folder_needs_no_decision() {
    let fixture = Fixture::new().await;
    let a = fixture.folder("a");
    std::fs::create_dir(fixture.temp.path().join("a").join("sub")).unwrap();
    fixture
        .put(json!({"folders": [a], "current": a, "approvalMode": "ask"}))
        .await;
    fixture.script_tool(
        "request_folder",
        json!({"reason": "Read it", "path": format!("{a}/sub")}),
    );
    fixture.start_turn("read sub", "msg_user_1").await;
    let result = fixture.wait_request(1).await;
    assert!(
        result.contains(&format!("{a}/sub is already inside the working folder {a}")),
        "{result}"
    );
    assert!(fixture.pending().await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn the_always_mode_grants_the_named_folder_and_the_user_can_refuse() {
    let fixture = Fixture::new().await;
    let (a, b) = (fixture.folder("a"), fixture.folder("b"));
    fixture
        .put(json!({"folders": [a], "current": a, "approvalMode": "always"}))
        .await;
    fixture.script_tool("request_folder", json!({"reason": "Need b", "path": b}));
    fixture.start_turn("use b", "msg_user_1").await;
    let result = fixture.wait_request(1).await;
    assert!(
        result.contains(&format!("The user granted access to {b}")),
        "{result}"
    );
    assert_eq!(fixture.workspace(false).await["folders"], json!([a, b]));

    // Without a path the user chooses, even in the always mode; a refusal
    // is an ordinary denial.
    tokio::time::sleep(Duration::from_millis(300)).await;
    fixture.script_tool("request_folder", json!({"reason": "Need another"}));
    fixture.start_turn("use another", "msg_user_2").await;
    let request = fixture.wait_pending().await;
    let id = request["id"].as_str().unwrap().to_owned();
    let wrong = fixture
        .reply(&id, json!({"decision": "reject", "directory": b}))
        .await;
    assert_eq!(wrong.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        fixture
            .reply(&id, json!({"decision": "reject"}))
            .await
            .status(),
        StatusCode::OK
    );
    let result = fixture.wait_request(3).await;
    let messages = serde_json::from_str::<Value>(&result).unwrap()["messages"].to_string();
    assert!(messages.contains("permission denied"), "{messages}");
}

#[tokio::test(flavor = "multi_thread")]
async fn remembering_access_outside_the_folders_adds_that_folder() {
    let fixture = Fixture::new().await;
    let (a, b) = (fixture.folder("a"), fixture.folder("b"));
    fixture.put(json!({"folders": [a], "current": a})).await;
    let recorded = fixture
        .send(
            reqwest::Method::POST,
            &format!("/api/linden/session/{SESSION}/request"),
            Some(json!({
                "kind": "permission",
                "payload": {"action": "external_directory", "resources": [format!("{b}/*")]}
            })),
        )
        .await;
    assert_eq!(recorded.status(), StatusCode::OK);
    let id = recorded.json::<Value>().await.unwrap()["data"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let remembered = fixture.reply(&id, json!({"decision": "always"})).await;
    assert_eq!(remembered.status(), StatusCode::OK);
    let settings = fixture.workspace(false).await;
    assert_eq!(settings["folders"], json!([a, b]));
    // A folder rule, not a separate grant as well.
    let rules = fixture.permissions().await.to_string();
    assert_eq!(rules.matches(&format!("{b}/*")).count(), 1, "{rules}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_conversation_without_a_folder_is_the_chat_agent() {
    let fixture = Fixture::new().await;
    let a = fixture.folder("a");
    let chat = fixture.folder("chat");
    let private = format!("{chat}/ses_workspace_folderless");
    let refused = fixture
        .send(
            reqwest::Method::POST,
            "/api/linden/session",
            Some(json!({
                "id": "ses_workspace_folderless",
                "agent": "engineering",
                "model": {"id": "test-model", "providerID": "linden"}
            })),
        )
        .await;
    assert_eq!(refused.status(), StatusCode::BAD_REQUEST);
    let created = fixture
        .send(
            reqwest::Method::POST,
            "/api/linden/session",
            Some(json!({
                "id": "ses_workspace_folderless",
                "title": "private conversation"
            })),
        )
        .await;
    let created = created.json::<Value>().await.unwrap()["data"].clone();
    assert_eq!(created["agent"], "chat");
    assert_eq!(created["directory"], private);
    let other = fixture
        .send(
            reqwest::Method::POST,
            "/api/linden/session",
            Some(json!({"id": "ses_workspace_other_private"})),
        )
        .await
        .json::<Value>()
        .await
        .unwrap()["data"]
        .clone();
    assert_eq!(
        other["directory"],
        format!("{chat}/ses_workspace_other_private")
    );
    assert_ne!(created["directory"], other["directory"]);

    // This session started in chat mode; changing folders keeps its selected agent.
    fixture.put(json!({"folders": [a], "current": a})).await;
    fixture.put(json!({"folders": [], "current": ""})).await;
    // The move applies before the next step.
    fixture.start_turn("hello", "msg_user_1").await;
    let mut session = Value::Null;
    for _ in 0..200 {
        let read = fixture
            .send(
                reqwest::Method::GET,
                &format!("/api/linden/session/{SESSION}"),
                None,
            )
            .await;
        if read.status() == StatusCode::OK {
            session = read.json::<Value>().await.unwrap()["data"].clone();
            if session["directory"] == format!("{chat}/{SESSION}") {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(session["directory"], format!("{chat}/{SESSION}"));
    assert_eq!(session["agent"], "engineering");
}

fn git(directory: &Path, args: &[&str]) -> String {
    let output = std::process::Command::new("git")
        .args(args)
        .current_dir(directory)
        .env("GIT_AUTHOR_NAME", "fixture")
        .env("GIT_AUTHOR_EMAIL", "fixture@example.invalid")
        .env("GIT_COMMITTER_NAME", "fixture")
        .env("GIT_COMMITTER_EMAIL", "fixture@example.invalid")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

#[tokio::test(flavor = "multi_thread")]
async fn an_independent_copy_is_shared_and_removed_by_its_last_conversation() {
    let fixture = Fixture::with_repository().await;
    let a_path = fixture.temp.path().join("a");
    let (a, b) = (fixture.folder("a"), fixture.folder("b"));

    let made = fixture
        .put(json!({
            "folders": [a, b],
            "current": a,
            "worktree": {"from": a, "title": "Fix the bug!"}
        }))
        .await;
    let status = made.status();
    let made = made.json::<Value>().await.unwrap();
    assert_eq!(status, StatusCode::OK, "{made}");
    let copy = format!("{a}.worktrees/Fix-the-bug-worksp");
    assert_eq!(made["data"]["folders"], json!([copy, b]));
    assert_eq!(
        made["data"]["worktree"]["branch"],
        "linden/Fix-the-bug-worksp"
    );
    assert_eq!(made["data"]["worktree"]["root"], a);
    assert_eq!(
        git(Path::new(&copy), &["branch", "--show-current"]),
        "linden/Fix-the-bug-worksp"
    );
    // The conversation moves into the copy.
    for _ in 0..200 {
        if fixture.workspace(false).await["current"] == copy {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(fixture.workspace(false).await["current"], copy);
    let again = fixture
        .put(json!({"folders": [a], "current": a, "worktree": {"from": a, "title": "x"}}))
        .await;
    assert_eq!(again.status(), StatusCode::BAD_REQUEST);
    let info = fixture
        .send(
            reqwest::Method::GET,
            &format!("/api/linden/session/{SESSION}/workspace/worktree"),
            None,
        )
        .await;
    assert_eq!(
        info.json::<Value>().await.unwrap()["data"],
        json!({"users": 0, "orphaned": false})
    );

    // Another conversation working in the copy keeps it.
    let other = fixture
        .send(
            reqwest::Method::POST,
            "/api/linden/session",
            Some(json!({
                "id": "ses_workspace_other",
                "location": {"directory": b}
            })),
        )
        .await;
    assert_eq!(other.status(), StatusCode::OK);
    let shared = fixture
        .send(
            reqwest::Method::PUT,
            "/api/linden/session/ses_workspace_other/workspace",
            Some(json!({"folders": [copy], "current": copy})),
        )
        .await;
    assert_eq!(shared.status(), StatusCode::OK);
    let delete = |worktree: &'static str| {
        let fixture = &fixture;
        async move {
            fixture
                .send(
                    reqwest::Method::DELETE,
                    &format!("/api/linden/session/{SESSION}?worktree={worktree}"),
                    None,
                )
                .await
                .status()
        }
    };
    assert_eq!(delete("remove").await, StatusCode::CONFLICT);
    let removed_other = fixture
        .send(
            reqwest::Method::DELETE,
            "/api/linden/session/ses_workspace_other",
            None,
        )
        .await;
    assert_eq!(removed_other.status(), StatusCode::NO_CONTENT);

    // Uncommitted changes keep the copy and the conversation.
    std::fs::write(Path::new(&copy).join("draft.txt"), "draft\n").unwrap();
    assert_eq!(delete("remove").await, StatusCode::CONFLICT);
    assert!(Path::new(&copy).exists());
    std::fs::remove_file(Path::new(&copy).join("draft.txt")).unwrap();
    assert_eq!(delete("remove").await, StatusCode::NO_CONTENT);
    assert!(!Path::new(&copy).exists());
    // The branch and its commits stay.
    assert!(git(&a_path, &["branch", "--list", "linden/*"]).contains("linden/Fix-the-bug-worksp"));
}
