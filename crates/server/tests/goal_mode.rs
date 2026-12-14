//! Goal mode end to end over HTTP with a scripted model: the core continues
//! the session across turns, pauses when a continuation makes no progress,
//! stops at the budget, and ends when the model reports the goal done.

use axum::body::Body;
use axum::http::{header, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use linden_model_adapter::ModelSettings;
use linden_protocol::TextProtocol;
use linden_server::{router, ModelRuntimeConfig, ServerState};
use linden_session_store::SessionStore;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tokio::net::TcpListener;

const SESSION: &str = "ses_goal_mode";
const PASSWORD: &str = "fixture-password";

fn text(content: &str) -> Vec<Value> {
    vec![json!({"choices":[{"delta":{"content":content},"finish_reason":"stop"}]})]
}

fn tool(id: &str, name: &str, arguments: &str) -> Vec<Value> {
    vec![
        json!({"choices":[{"delta":{"tool_calls":[{"index":0,"id":id,"function":{"name":name,"arguments":arguments}}]}}]}),
        json!({"choices":[{"delta":{},"finish_reason":"tool_calls"}]}),
    ]
}

/// Answers model calls from `script` in order; calls past the end get a
/// plain text answer, so the test can see that they happened. A leading
/// `{"delayMs": n}` frame delays that answer.
async fn fake_gateway(script: Vec<Vec<Value>>, requests: Arc<Mutex<Vec<Value>>>) -> String {
    let script = Arc::new(script);
    let gateway = Router::new().route(
        "/v1/chat/completions",
        post(move |Json(request): Json<Value>| {
            let requests = requests.clone();
            let script = script.clone();
            async move {
                let call = {
                    let mut requests = requests.lock().unwrap();
                    requests.push(request);
                    requests.len()
                };
                let mut frames = script
                    .get(call - 1)
                    .cloned()
                    .unwrap_or_else(|| text("unscripted"));
                if let Some(delay) = frames.first().and_then(|frame| frame["delayMs"].as_u64()) {
                    frames.remove(0);
                    tokio::time::sleep(Duration::from_millis(delay)).await;
                }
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
    requests: Arc<Mutex<Vec<Value>>>,
}

impl Fixture {
    async fn new(script: Vec<Vec<Value>>) -> Self {
        let temp = TempDir::new().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let origin = fake_gateway(script, requests.clone()).await;
        let settings = ModelSettings {
            protocol: TextProtocol::ChatCompletions,
            model_id: "test-model".into(),
            system: Vec::new(),
            tools: Vec::new(),
            max_output_tokens: Some(64),
        };
        let state = ServerState::new(
            SessionStore::open(temp.path().join("sessions.sqlite")).unwrap(),
            PASSWORD.into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap()
        .with_model(ModelRuntimeConfig::new(origin, "fixture-bearer", settings).unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router(state)).await.unwrap() });
        let fixture = Self {
            base,
            client: reqwest::Client::new(),
            requests,
            _temp: temp,
        };
        let directory = fixture._temp.path().to_string_lossy().into_owned();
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
        let request = match body {
            Some(body) => request.json(&body),
            None => request,
        };
        request.send().await.unwrap()
    }

    async fn goal(&self) -> Value {
        let response = self
            .send(
                reqwest::Method::GET,
                &format!("/api/linden/session/{SESSION}/goal"),
                None,
            )
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        response.json::<Value>().await.unwrap()["data"].clone()
    }

    async fn set_goal(&self, body: Value) -> Value {
        let response = self
            .send(
                reqwest::Method::PUT,
                &format!("/api/linden/session/{SESSION}/goal"),
                Some(body),
            )
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        response.json::<Value>().await.unwrap()["data"].clone()
    }

    /// Waits until the goal has `status`, then a little longer so that a
    /// wrongly queued extra turn would show up in the model call count.
    async fn settle(&self, status: &str) -> Value {
        for _ in 0..200 {
            let goal = self.goal().await;
            if goal["status"] == status {
                tokio::time::sleep(Duration::from_millis(500)).await;
                return self.goal().await;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("goal never became {status}: {}", self.goal().await)
    }

    fn calls(&self) -> usize {
        self.requests.lock().unwrap().len()
    }

    fn request(&self, index: usize) -> String {
        self.requests.lock().unwrap()[index].to_string()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_core_continues_until_the_model_reports_the_goal_done() {
    let fixture = Fixture::new(vec![
        text("Looked at the task."),
        tool("call_get", "goal_get", "{}"),
        text("Read the goal."),
        tool(
            "call_done",
            "goal_complete",
            r#"{"evidence":"fixture check passed"}"#,
        ),
        text("Done."),
    ])
    .await;
    let set = fixture
        .set_goal(json!({"objective": "ship the fixture", "tokenBudget": 100000}))
        .await;
    assert_eq!(set["status"], "active");
    assert_eq!(set["objective"], "ship the fixture");

    let done = fixture.settle("complete").await;
    assert_eq!(done["evidence"], "fixture check passed");
    // Start turn, then two continuations; nothing after completion.
    assert_eq!(fixture.calls(), 5);
    assert_eq!(done["continuations"], 2);

    let first = fixture.request(0);
    assert!(first.contains("ship the fixture"), "{first}");
    assert!(first.contains("goal_complete"), "{first}");
    assert!(fixture
        .request(1)
        .contains("Continue working toward the goal"));
    // The completed goal reaches the model's context when it next runs.
    assert!(fixture.request(4).contains("complete"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_continuation_without_tools_pauses_and_resume_goes_on() {
    let fixture = Fixture::new(vec![
        text("First look."),
        text("Nothing to do."),
        tool("call_get", "goal_get", "{}"),
        text("Back on it."),
    ])
    .await;
    fixture.set_goal(json!({"objective": "keep going"})).await;
    let paused = fixture.settle("paused").await;
    assert!(
        paused["reason"]
            .as_str()
            .unwrap()
            .contains("called no tools"),
        "{paused}"
    );
    assert_eq!(fixture.calls(), 2);

    let response = fixture
        .send(
            reqwest::Method::POST,
            &format!("/api/linden/session/{SESSION}/goal/resume"),
            None,
        )
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    // The resumed turn calls a tool (progress); the next continuation does
    // not, and the goal pauses again.
    fixture.settle("active").await;
    for _ in 0..200 {
        if fixture.calls() >= 5 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let paused = fixture.settle("paused").await;
    assert_eq!(fixture.calls(), 5);
    assert_eq!(paused["continuations"], 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_spent_budget_gets_one_summary_turn() {
    let fixture = Fixture::new(vec![tool("call_get", "goal_get", "{}"), text("Worked.")]).await;
    fixture
        .set_goal(json!({"objective": "bounded work", "timeBudgetMs": 1}))
        .await;
    let limited = fixture.settle("budget_limited").await;
    assert_eq!(limited["reason"], "The budget is used up.");
    // The working turn, then exactly one summary turn.
    assert_eq!(fixture.calls(), 3);
    assert!(fixture.request(2).contains("budget is used up"));
}

#[tokio::test(flavor = "multi_thread")]
async fn only_the_user_sets_pauses_and_clears_the_goal() {
    let mut slow = text("Still thinking.");
    slow.insert(0, json!({"delayMs": 1000}));
    let fixture = Fixture::new(vec![slow]).await;
    let goal = format!("/api/linden/session/{SESSION}/goal");
    assert_eq!(fixture.goal().await, Value::Null);
    for body in [
        json!({"objective": ""}),
        json!({"objective": "x", "tokenBudget": 0}),
        json!({"objective": "x", "extra": true}),
    ] {
        let response = fixture.send(reqwest::Method::PUT, &goal, Some(body)).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
    let missing = fixture
        .send(
            reqwest::Method::GET,
            "/api/linden/session/ses_missing/goal",
            None,
        )
        .await;
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    let resume = fixture
        .send(reqwest::Method::POST, &format!("{goal}/resume"), None)
        .await;
    assert_eq!(resume.status(), StatusCode::BAD_REQUEST);

    fixture.set_goal(json!({"objective": "user goal"})).await;
    let pause = fixture
        .send(reqwest::Method::POST, &format!("{goal}/pause"), None)
        .await;
    assert_eq!(pause.status(), StatusCode::OK);
    // Paused during the start turn: no continuation follows it.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let paused = fixture.settle("paused").await;
    assert_eq!(paused["reason"], "Paused by the user.");
    assert_eq!(fixture.calls(), 1);
    let again = fixture
        .send(reqwest::Method::POST, &format!("{goal}/pause"), None)
        .await;
    assert_eq!(again.status(), StatusCode::BAD_REQUEST);
    let clear = fixture.send(reqwest::Method::DELETE, &goal, None).await;
    assert_eq!(clear.status(), StatusCode::NO_CONTENT);
    assert_eq!(fixture.goal().await, Value::Null);
}
