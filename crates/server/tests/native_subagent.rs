use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use base64::Engine;
use linden_model_adapter::ModelSettings;
use linden_protocol::TextProtocol;
use linden_server::{router, ModelRuntimeConfig, ServerState};
use linden_session_store::SessionStore;
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use tower::ServiceExt;

fn request(method: Method, path: &str, body: Option<Value>) -> Request<Body> {
    let credential = base64::engine::general_purpose::STANDARD.encode("linden:fixture-only");
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Basic {credential}"));
    if body.is_some() {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
    }
    builder
        .body(Body::from(
            body.map(|value| value.to_string()).unwrap_or_default(),
        ))
        .unwrap()
}
async fn send(app: &Router, req: Request<Body>) -> (StatusCode, Value) {
    let response = app.clone().oneshot(req).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, body)
}
async fn gateway(seen: Arc<Mutex<Vec<Value>>>) -> String {
    let app = Router::new().route("/v1/chat/completions", post(move |Json(body): Json<Value>| {
        let seen = seen.clone();
        async move {
            seen.lock().unwrap().push(body.clone());
            let last = body["messages"].as_array().and_then(|messages| messages.last()).cloned().unwrap_or(Value::Null);
            let text = last.to_string();
            let (delta, reason) = if text.contains("SUBAGENT_TEST") && last["role"] == "user" {
                (json!({"tool_calls":[{"index":0,"id":"child-call","type":"function",
                    "function":{"name":"subagent","arguments":r#"{"agent":"general","description":"Child","prompt":"CHILD_WAIT","background":false}"#}
                }]}), "tool_calls")
            } else if text.contains("CHILD_WAIT") {
                (json!({"content":"CHILD_DONE"}), "stop")
            } else {
                (json!({"content":"parent finished"}), "stop")
            };
            let first = json!({"choices":[{"index":0,"delta":delta,"finish_reason":null}]});
            let final_frame = json!({"choices":[{"index":0,"delta":{},"finish_reason":reason}],
                "usage":{"prompt_tokens":5,"completion_tokens":5}});
            ([(header::CONTENT_TYPE, "text/event-stream")],
                Body::from(format!("data: {first}\n\ndata: {final_frame}\n\ndata: [DONE]\n\n")))
        }
    }));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    origin
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn foreground_child_is_real_hidden_session_and_returns_output() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let origin = gateway(seen.clone()).await;
    let temp = tempfile::tempdir().unwrap();
    let directory = temp.path().join("work");
    std::fs::create_dir(&directory).unwrap();
    let store = SessionStore::open(temp.path().join("store.sqlite")).unwrap();
    let settings = ModelSettings {
        protocol: TextProtocol::ChatCompletions,
        model_id: "fixture-model".into(),
        system: Vec::new(),
        tools: Vec::new(),
        max_output_tokens: Some(64),
    };
    let state = ServerState::new(store, "fixture-only".into(), "http://127.0.0.1:0".into())
        .unwrap()
        .with_agent_snapshot(r#"{"agents":{}}"#)
        .unwrap()
        .with_model(
            ModelRuntimeConfig::new(origin, "fake-only-token", settings)
                .unwrap()
                .with_timeout(Duration::from_secs(10))
                .unwrap(),
        );
    let app = router(state);
    let (status, created) = send(
        &app,
        request(
            Method::POST,
            "/api/linden/session",
            Some(json!({
                "id":"ses_parent", "location":{"directory":directory}
            })),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let (status, selected) = send(
        &app,
        request(
            Method::POST,
            "/api/linden/session/ses_parent/model",
            Some(json!({"id":"fixture-model","providerID":"linden"})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{selected}");
    let (status, selected_agent) = send(
        &app,
        request(
            Method::POST,
            "/api/linden/session/ses_parent/agent",
            Some(json!({"agent":"engineering"})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{selected_agent}");
    let (status, prompt) = send(
        &app,
        request(
            Method::POST,
            "/api/linden/session/ses_parent/prompt",
            Some(json!({"id":"msg_root","text":"SUBAGENT_TEST"})),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{prompt}");
    let mut children = Vec::new();
    let mut parent = Vec::new();
    for _ in 0..400 {
        children = send(&app, request(Method::GET, "/api/linden/session", None))
            .await
            .1["data"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .filter(|item| item["parent_id"] == "ses_parent")
            .collect();
        parent = send(
            &app,
            request(Method::GET, "/api/linden/session/ses_parent/message", None),
        )
        .await
        .1["data"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        if !children.is_empty()
            && parent
                .iter()
                .any(|item| item["body"].to_string().contains("parent finished"))
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(
        children.len(),
        1,
        "seen={:?} parent={parent:?}",
        seen.lock().unwrap().len()
    );
    let child_id = children[0]["id"].as_str().unwrap();
    let (status, root_list) = send(&app, request(Method::GET, "/api/linden/session", None)).await;
    assert_eq!(status, StatusCode::OK, "{root_list}");
    assert!(root_list["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| item["parent_id"].is_null())
        .all(|item| item["id"] != child_id));
    let (status, child_messages) = send(
        &app,
        request(
            Method::GET,
            &format!("/api/linden/session/{child_id}/message"),
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{child_messages}");
    assert!(
        child_messages.to_string().contains("CHILD_DONE"),
        "{child_messages}"
    );
    assert!(
        serde_json::to_string(&parent)
            .unwrap()
            .contains("CHILD_DONE"),
        "{parent:?}"
    );
    assert!(seen
        .lock()
        .unwrap()
        .iter()
        .any(|body| body["tools"].to_string().contains("subagent")));
}
