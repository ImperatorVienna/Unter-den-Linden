use axum::{body::Body, routing::post, Json, Router};
use linden_executor::{ModelClient, ModelContext, ModelFailure, NeverCancel};
use linden_model_adapter::{HttpModelAdapter, ModelGenerationOptions, ModelSettings};
use linden_protocol::{TextProtocol, ToolChoice, ToolDefinition};
use linden_session_store::{MessageRecord, SessionInfo};
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use tokio::net::TcpListener;

fn settings(protocol: TextProtocol) -> ModelSettings {
    ModelSettings {
        protocol,
        model_id: "test-model".into(),
        system: vec!["Be useful".into()],
        tools: vec![ToolDefinition {
            name: "lookup".into(),
            description: "Look up a test item".into(),
            input_schema: json!({"type":"object"}),
        }],
        max_output_tokens: Some(100),
    }
}

fn session() -> SessionInfo {
    SessionInfo {
        mode: linden_session_store::SessionMode::Unclassified,
        id: "ses_options".into(),
        parent_id: None,
        directory: "/tmp/linden-options-test".into(),
        title: None,
        permissions: None,
        metadata: None,
        created_at_ms: 1,
        updated_at_ms: 1,
        staged_revert: false,
    }
}

fn history() -> Vec<MessageRecord> {
    vec![MessageRecord {
        id: "msg_options".into(),
        session_id: "ses_options".into(),
        kind: "user".into(),
        body: json!({"text":"hello"}),
        seq: 1,
        created_at_ms: 1,
    }]
}

async fn serve(router: Router) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    origin
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_generation_options_reach_the_chat_gateway() {
    let router = Router::new().route(
        "/v1/chat/completions",
        post(|Json(body): Json<Value>| async move {
            assert_eq!(body["model"], "test-model");
            assert_eq!(body["temperature"], 0.4);
            assert_eq!(body["top_p"], 0.8);
            assert_eq!(body["stop"], json!(["END"]));
            assert_eq!(body["tool_choice"]["function"]["name"], "lookup");
            (
                [("content-type", "text/event-stream")],
                Body::from(concat!(
                    "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n",
                    "data: [DONE]\n\n"
                )),
            )
        }),
    );
    let origin = serve(router).await;
    let result = tokio::task::spawn_blocking(move || {
        let mut adapter = HttpModelAdapter::new(
            &origin,
            "fake-token",
            settings(TextProtocol::ChatCompletions),
        )
        .unwrap()
        .with_generation_options(ModelGenerationOptions {
            tool_choice: Some(ToolChoice::Named("lookup".into())),
            temperature: Some(0.4),
            top_p: Some(0.8),
            stop: vec!["END".into()],
        });
        let history = history();
        let session = session();
        adapter.step(
            ModelContext {
                session: &session,
                history: &history,
            },
            &NeverCancel,
        )
    })
    .await
    .unwrap();
    assert_eq!(result.unwrap().finish_reason.as_deref(), Some("stop"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unsupported_responses_stop_is_rejected_before_a_gateway_request() {
    let contacted = Arc::new(AtomicBool::new(false));
    let contacted_by_route = contacted.clone();
    let router = Router::new().route(
        "/v1/responses",
        post(move || {
            contacted_by_route.store(true, Ordering::SeqCst);
            async { ([("content-type", "text/event-stream")], Body::empty()) }
        }),
    );
    let origin = serve(router).await;
    let result = tokio::task::spawn_blocking(move || {
        let mut adapter =
            HttpModelAdapter::new(&origin, "fake-token", settings(TextProtocol::Responses))
                .unwrap()
                .with_generation_options(ModelGenerationOptions {
                    stop: vec!["END".into()],
                    ..ModelGenerationOptions::default()
                });
        let history = history();
        let session = session();
        adapter.step(
            ModelContext {
                session: &session,
                history: &history,
            },
            &NeverCancel,
        )
    })
    .await
    .unwrap();
    assert!(matches!(result, Err(ModelFailure::Failed(_))));
    assert!(!contacted.load(Ordering::SeqCst));
}
