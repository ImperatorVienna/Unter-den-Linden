use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use base64::Engine;
use linden_model_adapter::{ModelGenerationOptions, ModelSettings};
use linden_protocol::{TextProtocol, ToolChoice};
use linden_server::{router, ModelRuntimeConfig, ServerState};
use linden_session_store::SessionStore;
use serde_json::{json, Value};
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tower::ServiceExt;

const CHAT_STREAM: &str = concat!(
    "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n",
    "data: [DONE]\n\n"
);
const RESPONSES_STREAM: &str = concat!(
    "data: {\"type\":\"response.output_text.delta\",\"item_id\":\"m1\",\"delta\":\"ok\"}\n\n",
    "data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n"
);
const MESSAGES_STREAM: &str = concat!(
    "data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":1}}}\n\n",
    "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"ok\"}}\n\n",
    "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
    "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":1}}\n\n",
    "data: {\"type\":\"message_stop\"}\n\n"
);

fn request(method: Method, path: &str, body: Option<Value>) -> Request<Body> {
    let credential = base64::engine::general_purpose::STANDARD.encode("linden:test-password");
    let payload = body.map(|body| body.to_string()).unwrap_or_default();
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Basic {credential}"));
    if !payload.is_empty() {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
    }
    builder.body(Body::from(payload)).unwrap()
}

async fn send(app: &Router, request: Request<Body>) -> (StatusCode, Value) {
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 128 * 1024).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

async fn run_step(
    protocol: TextProtocol,
    generation: Option<ModelGenerationOptions>,
) -> (Value, Vec<Value>) {
    let captured = Arc::new(Mutex::new(Vec::new()));
    let recorded = captured.clone();
    let stream = match protocol {
        TextProtocol::ChatCompletions => CHAT_STREAM,
        TextProtocol::Responses => RESPONSES_STREAM,
        TextProtocol::Messages => MESSAGES_STREAM,
    };
    let gateway = Router::new().route(
        protocol.gateway_path(),
        post(move |Json(body): Json<Value>| {
            let recorded = recorded.clone();
            async move {
                recorded.lock().unwrap().push(body);
                (
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    Body::from(stream),
                )
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, gateway).await.unwrap() });

    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let config = ModelRuntimeConfig::new(
        origin,
        "fake-only-token",
        ModelSettings {
            protocol,
            model_id: "fixture-model".into(),
            system: Vec::new(),
            tools: Vec::new(),
            max_output_tokens: Some(64),
        },
    )
    .unwrap();
    let config = match generation {
        Some(options) => config.with_generation_options(options),
        None => config,
    };
    let app = router(
        ServerState::new(
            SessionStore::open(database).unwrap(),
            "test-password".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap()
        .with_model(config),
    );
    let (status, _) = send(
        &app,
        request(
            Method::POST,
            "/api/linden/session",
            Some(
                json!({"id":"ses_options","location":{"directory":temp.path().to_string_lossy()}}),
            ),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send(
        &app,
        request(
            Method::POST,
            "/api/linden/session/ses_options/inbox",
            Some(json!({"id":"msg_options","kind":"user","payload":{"text":"hello"},"delivery":"queue"})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, accepted) = send(
        &app,
        request(Method::POST, "/api/linden/session/ses_options/turn", None),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let run_path = format!(
        "/api/linden/session/ses_options/run/{}",
        accepted["runID"].as_str().unwrap()
    );
    let result = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let (status, response) = send(&app, request(Method::GET, &run_path, None)).await;
            assert_eq!(status, StatusCode::OK);
            let state = response["data"]["status"].as_str().unwrap();
            if state == "completed" || state == "failed" {
                break response["data"].clone();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("model turn reaches a terminal state");
    let bodies = captured.lock().unwrap().clone();
    (result, bodies)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trusted_options_reach_all_three_gateway_protocols() {
    for protocol in [
        TextProtocol::ChatCompletions,
        TextProtocol::Responses,
        TextProtocol::Messages,
    ] {
        let stop = if protocol == TextProtocol::Responses {
            Vec::new()
        } else {
            vec!["HALT".into()]
        };
        let (run, bodies) = run_step(
            protocol,
            Some(ModelGenerationOptions {
                temperature: Some(0.4),
                top_p: Some(0.8),
                stop,
                ..ModelGenerationOptions::default()
            }),
        )
        .await;
        assert_eq!(run["status"], "completed", "{protocol:?}: {run}");
        assert_eq!(bodies.len(), 1, "{protocol:?}");
        assert_eq!(bodies[0]["temperature"], 0.4);
        assert_eq!(bodies[0]["top_p"], 0.8);
        match protocol {
            TextProtocol::ChatCompletions => assert_eq!(bodies[0]["stop"], json!(["HALT"])),
            TextProtocol::Responses => assert!(bodies[0].get("stop").is_none()),
            TextProtocol::Messages => {
                assert_eq!(bodies[0]["stop_sequences"], json!(["HALT"]))
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn omitted_options_preserve_default_request_shape() {
    let (run, bodies) = run_step(TextProtocol::ChatCompletions, None).await;
    assert_eq!(run["status"], "completed", "{run}");
    assert_eq!(bodies.len(), 1);
    for field in ["temperature", "top_p", "stop", "tool_choice"] {
        assert!(bodies[0].get(field).is_none(), "{field}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unsupported_options_fail_before_any_model_request() {
    let (run, bodies) = run_step(
        TextProtocol::Responses,
        Some(ModelGenerationOptions {
            stop: vec!["HALT".into()],
            ..ModelGenerationOptions::default()
        }),
    )
    .await;
    assert_eq!(run["status"], "failed", "{run}");
    assert!(bodies.is_empty());

    let (run, bodies) = run_step(
        TextProtocol::ChatCompletions,
        Some(ModelGenerationOptions {
            tool_choice: Some(ToolChoice::Named("missing-tool".into())),
            ..ModelGenerationOptions::default()
        }),
    )
    .await;
    assert_eq!(run["status"], "failed", "{run}");
    assert!(bodies.is_empty());
}

#[test]
fn cli_rejects_responses_stop_before_catalog_access_or_database_creation() {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let output = Command::new(env!("CARGO_BIN_EXE_linden-core"))
        .args([
            "serve",
            "--database",
            database.to_str().unwrap(),
            "--model-origin",
            "http://127.0.0.1:1/",
            "--model-id",
            "fixture-model",
            "--model-protocol",
            "responses",
            "--model-stop",
            "HALT",
        ])
        .env("LINDEN_HTTP_PASSWORD", "fixture-only-password")
        .env("LINDEN_MODEL_BEARER", "fixture-only-token")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr)
        .contains("--model-stop is unsupported with responses"));
    assert!(!database.exists());
}
