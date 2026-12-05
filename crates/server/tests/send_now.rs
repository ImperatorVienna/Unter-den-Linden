//! "Send now" over HTTP: the chosen waiting message interrupts the current
//! step and goes alone into the next one; other steered input follows a step
//! later; an idle session starts a step for it.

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

const SESSION: &str = "ses_send_now";
const PASSWORD: &str = "fixture-password";

/// The first model call answers after `first_delay_ms`; later calls at once.
async fn fake_gateway(first_delay_ms: u64, requests: Arc<Mutex<Vec<Value>>>) -> String {
    let gateway = Router::new().route(
        "/v1/chat/completions",
        post(move |Json(request): Json<Value>| {
            let requests = requests.clone();
            async move {
                let call = {
                    let mut requests = requests.lock().unwrap();
                    requests.push(request);
                    requests.len()
                };
                if call == 1 {
                    tokio::time::sleep(Duration::from_millis(first_delay_ms)).await;
                }
                let frame = json!({"choices":[{"delta":{"content":format!("answer {call}")},"finish_reason":"stop"}]});
                (
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    Body::from(format!("data: {frame}\n\ndata: [DONE]\n\n")),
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
    async fn new(first_delay_ms: u64) -> Self {
        let temp = TempDir::new().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let origin = fake_gateway(first_delay_ms, requests.clone()).await;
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
        match body {
            Some(body) => request.json(&body),
            None => request,
        }
        .send()
        .await
        .unwrap()
    }

    async fn admit(&self, id: &str, text: &str, delivery: &str) {
        let response = self
            .send(
                reqwest::Method::POST,
                &format!("/api/linden/session/{SESSION}/inbox"),
                Some(json!({"id":id,"kind":"user","payload":{"text":text},"delivery":delivery})),
            )
            .await;
        assert_eq!(response.status(), StatusCode::OK);
    }

    async fn send_now(&self, id: &str) -> StatusCode {
        self.send(
            reqwest::Method::POST,
            &format!("/api/linden/session/{SESSION}/inbox/{id}/send-now"),
            None,
        )
        .await
        .status()
    }

    async fn inbox_len(&self) -> usize {
        let response = self
            .send(
                reqwest::Method::GET,
                &format!("/api/linden/session/{SESSION}/inbox"),
                None,
            )
            .await;
        response.json::<Value>().await.unwrap()["data"]
            .as_array()
            .map_or(0, Vec::len)
    }

    fn calls(&self) -> usize {
        self.requests.lock().unwrap().len()
    }

    fn request(&self, index: usize) -> String {
        self.requests.lock().unwrap()[index].to_string()
    }

    async fn wait_calls(&self, count: usize) {
        for _ in 0..400 {
            if self.calls() >= count {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("only {} model calls, expected {count}", self.calls());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_message_sent_now_goes_alone_into_the_next_step() {
    let fixture = Fixture::new(5000).await;
    fixture
        .admit("msg_user_first", "COUNT_SLOWLY", "queue")
        .await;
    let started = fixture
        .send(
            reqwest::Method::POST,
            &format!("/api/linden/session/{SESSION}/turn"),
            None,
        )
        .await;
    assert_eq!(started.status(), StatusCode::ACCEPTED);
    fixture.wait_calls(1).await;
    fixture
        .admit("msg_user_later", "ANSWER_LATER", "steer")
        .await;
    fixture.admit("msg_user_now", "ANSWER_NOW", "queue").await;

    assert_eq!(
        fixture.send_now("msg_user_missing").await,
        StatusCode::CONFLICT
    );
    let sent = std::time::Instant::now();
    assert_eq!(fixture.send_now("msg_user_now").await, StatusCode::OK);
    fixture.wait_calls(3).await;
    // The slow step was dropped rather than awaited.
    assert!(sent.elapsed() < Duration::from_secs(4));
    let now = fixture.request(1);
    assert!(now.contains("ANSWER_NOW"), "{now}");
    assert!(!now.contains("ANSWER_LATER"), "{now}");
    let later = fixture.request(2);
    assert!(later.contains("ANSWER_LATER"), "{later}");
    let order = (later.find("ANSWER_NOW"), later.find("ANSWER_LATER"));
    assert!(matches!(order, (Some(a), Some(b)) if a < b), "{later}");
    assert_eq!(fixture.inbox_len().await, 0);
    // Delivered already: nothing left to send now.
    assert_eq!(fixture.send_now("msg_user_now").await, StatusCode::CONFLICT);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_idle_session_starts_a_step_for_the_message_sent_now() {
    let fixture = Fixture::new(0).await;
    fixture
        .admit("msg_user_waiting", "WAITING_TEXT", "queue")
        .await;
    assert_eq!(fixture.send_now("msg_user_waiting").await, StatusCode::OK);
    fixture.wait_calls(1).await;
    assert!(fixture.request(0).contains("WAITING_TEXT"));
}
