use axum::{
    body::Body,
    http::{HeaderMap, StatusCode},
    routing::post,
    Json, Router,
};
use linden_executor::{
    compaction::{GeneratedSummary, SummaryGenerator},
    ModelFailure, NeverCancel,
};
use linden_model_adapter::{HttpModelAdapter, ModelSettings};
use linden_model_http::RetryPolicy;
use linden_protocol::{TextProtocol, ToolDefinition};
use serde_json::{json, Value};
use tokio::net::TcpListener;

fn settings() -> ModelSettings {
    ModelSettings {
        protocol: TextProtocol::ChatCompletions,
        model_id: "selected-conversation-model".into(),
        system: vec!["Keep summaries factual.".into()],
        tools: vec![ToolDefinition {
            name: "filesystem_read".into(),
            description: "Read a file".into(),
            input_schema: json!({
                "type": "object",
                "properties": {"path": {"type": "string"}}
            }),
        }],
        max_output_tokens: Some(256),
    }
}

async fn summarize_with_mock_gateway(
    status: StatusCode,
    stream: String,
) -> Result<GeneratedSummary, ModelFailure> {
    let router = Router::new().route(
        "/v1/chat/completions",
        post(move |headers: HeaderMap, Json(body): Json<Value>| {
            let stream = stream.clone();
            async move {
                assert_eq!(headers["authorization"], "Bearer fake-token");
                assert_eq!(body["model"], "selected-conversation-model");
                assert_eq!(
                    body["messages"],
                    json!([
                        {"role": "system", "content": "Keep summaries factual."},
                        {"role": "user", "content": "Summarize earlier turns."}
                    ])
                );
                assert_eq!(body["max_tokens"], 256);
                assert!(
                    body.get("tools").is_none(),
                    "summary exposed registered tools"
                );
                assert!(
                    body.get("tool_choice").is_none(),
                    "summary set a tool choice"
                );
                (
                    status,
                    [("content-type", "text/event-stream")],
                    Body::from(stream),
                )
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    tokio::task::spawn_blocking(move || {
        let mut model = HttpModelAdapter::new(&origin, "fake-token", settings())
            .unwrap()
            .with_retry_policy(RetryPolicy::disabled());
        model.summarize("Summarize earlier turns.", &NeverCancel)
    })
    .await
    .unwrap()
}

fn chat_stream(content: &str, reason: &str) -> String {
    format!(
        "data: {}\n\ndata: [DONE]\n\n",
        json!({"choices":[{"delta":{"content":content},"finish_reason":reason}]})
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn summary_uses_selected_model_without_tools_and_returns_completed_text() {
    let stream = concat!(
        "data: {\"choices\":[{\"delta\":{\"content\":\"First \"},\"finish_reason\":null}]}\n\n",
        "data: {\"choices\":[{\"delta\":{\"content\":\"second.\"},\"finish_reason\":\"stop\"}]}\n\n",
        "data: [DONE]\n\n"
    );
    let summary = summarize_with_mock_gateway(StatusCode::OK, stream.into())
        .await
        .unwrap();
    assert_eq!(summary.text, "First second.");
    // No usage report: the summary's usage stays unknown, never zero.
    assert_eq!(summary.usage, Some(Default::default()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn summary_keeps_the_reported_usage() {
    let stream = concat!(
        "data: {\"choices\":[{\"delta\":{\"content\":\"Done.\"},\"finish_reason\":\"stop\"}]}\n\n",
        "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":120,\"completion_tokens\":7}}\n\n",
        "data: [DONE]\n\n"
    );
    let summary = summarize_with_mock_gateway(StatusCode::OK, stream.into())
        .await
        .unwrap();
    let usage = summary.usage.unwrap();
    assert_eq!(
        (usage.input_tokens, usage.output_tokens),
        (Some(120), Some(7))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn summary_rejects_length_truncation_even_if_text_was_received() {
    let result =
        summarize_with_mock_gateway(StatusCode::OK, chat_stream("Partial summary", "length")).await;
    assert!(matches!(result, Err(ModelFailure::Failed(_))), "{result:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn summary_rejects_provider_stream_error() {
    let stream = concat!(
        "data: {\"choices\":[{\"delta\":{\"content\":\"Partial summary\"},\"finish_reason\":null}]}\n\n",
        "data: {\"error\":{\"message\":\"mock provider failure\"}}\n\n"
    );
    let result = summarize_with_mock_gateway(StatusCode::OK, stream.into()).await;
    assert!(matches!(result, Err(ModelFailure::Failed(_))), "{result:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn summary_rejects_gateway_http_failure() {
    let result =
        summarize_with_mock_gateway(StatusCode::SERVICE_UNAVAILABLE, "mock failure".into()).await;
    assert!(
        matches!(
            result,
            Err(ModelFailure::Provider(
                linden_executor::ProviderFailure::Transport
            ))
        ),
        "{result:?}"
    );
}
