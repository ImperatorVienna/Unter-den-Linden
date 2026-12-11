//! A conversation exported as Markdown, and the memory routes: add, change,
//! split pasted text, import all at once, export, remove, account sync.

use axum::body::Body;
use axum::http::{header, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use linden_model_adapter::ModelSettings;
use linden_protocol::TextProtocol;
use linden_server::{router, ModelRuntimeConfig, ServerState};
use linden_session_store::SessionStore;
use serde_json::{json, Value};
use std::time::Duration;
use tempfile::TempDir;
use tokio::net::TcpListener;

const SESSION: &str = "ses_export";
const PASSWORD: &str = "fixture-password";

async fn fake_gateway() -> String {
    let gateway = Router::new().route(
        "/v1/chat/completions",
        post(|Json(_request): Json<Value>| async {
            let frame = json!({"choices":[{"delta":{"content":"The answer."},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":2}});
            (
                [(header::CONTENT_TYPE, "text/event-stream")],
                Body::from(format!("data: {frame}\n\ndata: [DONE]\n\n")),
            )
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
}

impl Fixture {
    async fn new() -> Self {
        let temp = TempDir::new().unwrap();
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
        .with_model(
            ModelRuntimeConfig::new(fake_gateway().await, "fixture-bearer", settings).unwrap(),
        )
        .with_memory_directory(temp.path().join("memory"));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router(state)).await.unwrap() });
        Self {
            temp,
            base,
            client: reqwest::Client::new(),
        }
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

    async fn memory(&self, body: Value) -> (StatusCode, Value) {
        let response = self
            .send(reqwest::Method::POST, "/api/linden/memory", Some(body))
            .await;
        (response.status(), response.json().await.unwrap())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_conversation_exports_as_markdown_in_the_chosen_language() {
    let fixture = Fixture::new().await;
    let directory = fixture.temp.path().to_string_lossy().into_owned();
    let created = fixture
        .send(
            reqwest::Method::POST,
            "/api/linden/session",
            Some(json!({
                "id": SESSION,
                "title": "Trip plan",
                "location": {"directory": directory}
            })),
        )
        .await;
    assert_eq!(created.status(), StatusCode::OK);
    let selected = fixture
        .send(
            reqwest::Method::POST,
            &format!("/api/linden/session/{SESSION}/model"),
            Some(json!({"id":"test-model","providerID":"linden"})),
        )
        .await;
    assert_eq!(selected.status(), StatusCode::OK);
    let prompted = fixture
        .send(
            reqwest::Method::POST,
            &format!("/api/linden/session/{SESSION}/prompt"),
            Some(json!({"id": "msg_user_1", "text": "Where to go?"})),
        )
        .await;
    assert_eq!(prompted.status(), StatusCode::OK);
    let mut markdown = String::new();
    for _ in 0..200 {
        let response = fixture
            .send(
                reqwest::Method::GET,
                &format!("/api/linden/session/{SESSION}/markdown?language=zh"),
                None,
            )
            .await;
        let status = response.status();
        markdown = response.text().await.unwrap();
        if status == StatusCode::OK && markdown.contains("The answer.") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        markdown.starts_with("# Trip plan\n\n导出时间: "),
        "{markdown}"
    );
    assert!(markdown.contains("## 你 · "), "{markdown}");
    assert!(markdown.contains("Where to go?"), "{markdown}");
    assert!(markdown.contains("## test-model · "), "{markdown}");
    assert!(markdown.contains("The answer."), "{markdown}");
    for (language, label) in [("de", "Exportiert"), ("ja", "エクスポート日時")] {
        let response = fixture
            .send(
                reqwest::Method::GET,
                &format!("/api/linden/session/{SESSION}/markdown?language={language}"),
                None,
            )
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(response
            .text()
            .await
            .unwrap()
            .starts_with(&format!("# Trip plan\n\n{label}: ")));
    }
    let unknown = fixture
        .send(
            reqwest::Method::GET,
            &format!("/api/linden/session/{SESSION}/markdown?language=fr"),
            None,
        )
        .await;
    assert_eq!(unknown.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test(flavor = "multi_thread")]
async fn memories_are_managed_imported_and_exported_through_the_core() {
    let fixture = Fixture::new().await;
    let (status, added) = fixture
        .memory(json!({"action":"add","title":"Editor","text":"Uses Helix."}))
        .await;
    assert_eq!(status, StatusCode::OK, "{added}");
    let id = added["data"][0]["id"].as_str().unwrap().to_owned();
    let (status, _) = fixture
        .memory(json!({"action":"update","id":id,"text":"Uses Helix and Vim."}))
        .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = fixture
        .memory(json!({"action":"add","title":"x","text":""}))
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let preview = fixture
        .send(
            reqwest::Method::POST,
            "/api/linden/memory/import-preview",
            Some(json!({"text": "- Pets: Has a cat.\n- Coffee: Black, no sugar."})),
        )
        .await;
    let preview = preview.json::<Value>().await.unwrap();
    assert_eq!(preview["items"].as_array().unwrap().len(), 2, "{preview}");
    // Nothing saved by the preview.
    let listed = fixture
        .send(reqwest::Method::GET, "/api/linden/memory", None)
        .await
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(listed["data"].as_array().unwrap().len(), 1);
    // One invalid item imports nothing.
    let (status, _) = fixture
        .memory(
            json!({"action":"import","items":[{"title":"a","text":"ok"},{"title":"b","text":""}]}),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, imported) = fixture
        .memory(json!({"action":"import","items":preview["items"]}))
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(imported["data"].as_array().unwrap().len(), 3);

    let exported = fixture
        .send(reqwest::Method::GET, "/api/linden/memory/export", None)
        .await
        .text()
        .await
        .unwrap();
    assert!(
        exported.starts_with("# Unter den Linden memories"),
        "{exported}"
    );
    assert!(exported.contains("Uses Helix and Vim."), "{exported}");
    assert!(exported.contains("Black, no sugar."), "{exported}");

    let (status, removed) = fixture.memory(json!({"action":"remove","id":id})).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(removed["data"].as_array().unwrap().len(), 2);
    let synced = fixture
        .send(
            reqwest::Method::POST,
            "/api/linden/memory/sync",
            Some(json!({"id": id, "entry": {"id": id, "title": "Editor", "text": "Back.", "created": 1, "updated": 2}})),
        )
        .await
        .json::<Value>()
        .await
        .unwrap();
    assert!(synced["data"].to_string().contains("Back."), "{synced}");
}
