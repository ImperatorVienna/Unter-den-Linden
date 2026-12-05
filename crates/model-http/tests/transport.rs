use axum::{
    body::Body,
    http::{HeaderMap, StatusCode},
    routing::{get, post},
    Json, Router,
};
use linden_model_http::{GatewayModelClient, RetryPolicy, TransportError};
use linden_protocol::{
    ContentPart, Message, OutputEvent, OutputPart, Role, TextProtocol, TurnRequest,
};
use serde_json::Value;
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

fn input() -> TurnRequest {
    let mut request = TurnRequest::new("test-model");
    request.messages.push(Message {
        role: Role::User,
        content: vec![ContentPart::Text("hello".into())],
    });
    request
}

async fn serve(router: Router) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    origin
}

#[tokio::test]
async fn chat_stream_sends_bearer_and_projects_events() {
    let router = Router::new().route(
        "/v1/chat/completions",
        post(|headers: HeaderMap, Json(body): Json<Value>| async move {
            assert_eq!(headers["authorization"], "Bearer local-test-token");
            assert_eq!(headers["accept"], "text/event-stream");
            assert_eq!(body["model"], "test-model");
            assert_eq!(body["stream"], true);
            assert_eq!(body["messages"][0]["content"], "hello");
            (
                [("content-type", "text/event-stream")],
                Body::from(concat!(
            "data: {\"choices\":[{\"delta\":{\"content\":\"hel\"}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"content\":\"lo\"},\"finish_reason\":\"stop\"}]}\n\n",
            "data: [DONE]\n\n"
        )),
            )
        }),
    );
    let origin = serve(router).await;
    let client = GatewayModelClient::new(&origin, "local-test-token").unwrap();
    let mut events = Vec::new();
    let output = client
        .stream_step(
            TextProtocol::ChatCompletions,
            &input(),
            &CancellationToken::new(),
            |event| events.push(event),
        )
        .await
        .unwrap();
    assert!(events
        .iter()
        .any(|event| matches!(event, OutputEvent::TextDelta { text, .. } if text == "hel")));
    assert_eq!(
        output.parts,
        vec![OutputPart::Text {
            id: "text-0".into(),
            text: "hello".into()
        }]
    );
    assert_eq!(output.finish_reason.as_deref(), Some("stop"));
}

#[tokio::test]
async fn responses_and_messages_use_their_own_gateway_paths() {
    let router = Router::new()
        .route("/v1/responses", post(|headers: HeaderMap, Json(body): Json<Value>| async move {
            assert_eq!(headers["authorization"], "Bearer a");
            assert_eq!(body["model"], "test-model");
            ([("content-type", "text/event-stream")], Body::from(concat!(
                "data: {\"type\":\"response.output_text.delta\",\"item_id\":\"m1\",\"delta\":\"response\"}\n\n",
                "data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n"
            )))
        }))
        .route("/v1/messages", post(|headers: HeaderMap, Json(body): Json<Value>| async move {
            assert_eq!(headers["authorization"], "Bearer a");
            assert_eq!(headers["anthropic-version"], "2023-06-01");
            assert!(headers.get("x-api-key").is_none());
            assert_eq!(body["model"], "test-model");
            ([("content-type", "text/event-stream")], Body::from(concat!(
                "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"message\"}}\n\n",
                "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
                "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":1}}\n\n",
                "data: {\"type\":\"message_stop\"}\n\n"
            )))
        }));
    let origin = serve(router).await;
    let client = GatewayModelClient::new(&origin, "a").unwrap();
    for (protocol, expected) in [
        (TextProtocol::Responses, "response"),
        (TextProtocol::Messages, "message"),
    ] {
        let output = client
            .stream_step(protocol, &input(), &CancellationToken::new(), |_| {})
            .await
            .unwrap();
        assert!(output
            .parts
            .iter()
            .any(|part| matches!(part, OutputPart::Text { text, .. } if text == expected)));
    }
}

#[tokio::test]
async fn responses_recovers_completed_tool_call_from_local_gateway() {
    let router = Router::new().route(
        "/v1/responses",
        post(|| async {
            (
                [("content-type", "text/event-stream")],
                Body::from(concat!(
                    r#"data: {"type":"response.output_item.added","output_index":0,"item":{"type":"function_call","id":"","call_id":"call_1","name":"lookup"}}"#,
                    "\n\n",
                    r#"data: {"type":"response.function_call_arguments.delta","output_index":0,"item_id":"","delta":"{\"query\":\"partial"}"#,
                    "\n\n",
                    r#"data: {"type":"response.completed","response":{"status":"completed","output":[{"type":"function_call","id":"","call_id":"call_1","name":"lookup","arguments":"{\"query\":\"complete\"}"}]}}"#,
                    "\n\n",
                )),
            )
        }),
    );
    let origin = serve(router).await;
    let client = GatewayModelClient::new(&origin, "local-test-token").unwrap();
    let mut events = Vec::new();
    let output = client
        .stream_step(
            TextProtocol::Responses,
            &input(),
            &CancellationToken::new(),
            |event| events.push(event),
        )
        .await
        .unwrap();
    assert_eq!(
        output.parts,
        vec![OutputPart::ToolCall {
            id: "call_1".into(),
            name: "lookup".into(),
            input: serde_json::json!({"query":"complete"}),
        }]
    );
    assert_eq!(output.finish_reason.as_deref(), Some("tool-calls"));
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, OutputEvent::ToolCall { .. }))
            .count(),
        1
    );
}

#[tokio::test]
async fn local_gateway_forwards_provisional_tool_input_for_all_protocols() {
    fn frame(value: serde_json::Value) -> String {
        format!("data: {value}\n\n")
    }

    let chat = format!(
        "{}{}{}",
        frame(serde_json::json!({"choices":[{"delta":{"tool_calls":[
            {"index":0,"id":"call_1","function":{"name":"lookup","arguments":"{\"query\":"}}
        ]}}]})),
        frame(serde_json::json!({"choices":[{"delta":{"tool_calls":[
            {"index":0,"function":{"arguments":"\"value\"}"}}
        ]},"finish_reason":"tool_calls"}]})),
        "data: [DONE]\n\n"
    );
    let responses = format!(
        "{}{}{}",
        frame(
            serde_json::json!({"type":"response.output_item.added","output_index":0,
            "item":{"type":"function_call","id":"item_1","call_id":"call_1","name":"lookup"}})
        ),
        frame(
            serde_json::json!({"type":"response.function_call_arguments.delta",
            "output_index":0,"item_id":"item_1","delta":"{\"query\":"})
        ),
        frame(
            serde_json::json!({"type":"response.completed","response":{"status":"completed","output":[
                {"type":"function_call","status":"completed","id":"item_1","call_id":"call_1",
                 "name":"lookup","arguments":"{\"query\":\"value\"}"}
            ]}})
        )
    );
    let messages = format!(
        "{}{}{}{}{}{}",
        frame(serde_json::json!({"type":"content_block_start","index":0,
            "content_block":{"type":"tool_use","id":"call_1","name":"lookup","input":{}}})),
        frame(serde_json::json!({"type":"content_block_delta","index":0,
            "delta":{"type":"input_json_delta","partial_json":"{\"query\":"}})),
        frame(serde_json::json!({"type":"content_block_delta","index":0,
            "delta":{"type":"input_json_delta","partial_json":"\"value\"}"}})),
        frame(serde_json::json!({"type":"content_block_stop","index":0})),
        frame(serde_json::json!({"type":"message_delta","delta":{"stop_reason":"tool_use"}})),
        frame(serde_json::json!({"type":"message_stop"}))
    );

    for (protocol, path, body) in [
        (TextProtocol::ChatCompletions, "/v1/chat/completions", chat),
        (TextProtocol::Responses, "/v1/responses", responses),
        (TextProtocol::Messages, "/v1/messages", messages),
    ] {
        let router = Router::new().route(
            path,
            post(move || {
                let body = body.clone();
                async move { ([("content-type", "text/event-stream")], Body::from(body)) }
            }),
        );
        let origin = serve(router).await;
        let client = GatewayModelClient::new(&origin, "fake-token").unwrap();
        let mut events = Vec::new();
        let output = client
            .stream_step(protocol, &input(), &CancellationToken::new(), |event| {
                events.push(event)
            })
            .await
            .unwrap();
        let start = events
            .iter()
            .position(|event| {
                matches!(event,
            OutputEvent::ToolInputStart { id, name } if id == "call_1" && name == "lookup")
            })
            .unwrap();
        let delta = events
            .iter()
            .position(|event| {
                matches!(event,
            OutputEvent::ToolInputDelta { id, text } if id == "call_1" && text == "{\"query\":")
            })
            .unwrap();
        let end = events.iter().position(|event| matches!(event,
            OutputEvent::ToolInputEnd { id, text } if id == "call_1" && text.as_deref() == Some("{\"query\":\"value\"}"))).unwrap();
        let call = events
            .iter()
            .position(|event| {
                matches!(event,
            OutputEvent::ToolCall { id, name, input } if id == "call_1" && name == "lookup"
                && input == &serde_json::json!({"query":"value"}))
            })
            .unwrap();
        assert!(
            start < delta && delta < end && end < call,
            "{protocol:?}: {events:?}"
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, OutputEvent::ToolCall { .. }))
                .count(),
            1
        );
        assert_eq!(
            output.parts,
            vec![OutputPart::ToolCall {
                id: "call_1".into(),
                name: "lookup".into(),
                input: serde_json::json!({"query":"value"})
            }]
        );
    }
}

#[tokio::test]
async fn refuses_redirect_without_replaying_bearer() {
    let hits = Arc::new(AtomicUsize::new(0));
    let capture_hits = hits.clone();
    let router = Router::new()
        .route(
            "/v1/chat/completions",
            post(|| async { (StatusCode::TEMPORARY_REDIRECT, [("location", "/capture")]) }),
        )
        .route(
            "/capture",
            post(move || {
                let hits = capture_hits.clone();
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    StatusCode::OK
                }
            }),
        );
    let origin = serve(router).await;
    let client = GatewayModelClient::new(&origin, "sensitive-token").unwrap();
    let error = client
        .stream_step(
            TextProtocol::ChatCompletions,
            &input(),
            &CancellationToken::new(),
            |_| {},
        )
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        TransportError::HttpStatus(StatusCode::TEMPORARY_REDIRECT)
    ));
    assert_eq!(hits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn cancellation_interrupts_in_flight_request() {
    let router = Router::new().route(
        "/v1/chat/completions",
        post(|| async {
            tokio::time::sleep(Duration::from_secs(3)).await;
            ([("content-type", "text/event-stream")], "data: [DONE]\n\n")
        }),
    );
    let origin = serve(router).await;
    let client = GatewayModelClient::new(&origin, "a").unwrap();
    let cancel = CancellationToken::new();
    let trigger = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        trigger.cancel();
    });
    let result = tokio::time::timeout(
        Duration::from_secs(1),
        client.stream_step(TextProtocol::ChatCompletions, &input(), &cancel, |_| {}),
    )
    .await
    .unwrap();
    assert!(matches!(result, Err(TransportError::Cancelled)));
}

#[test]
fn rejects_credential_in_origin_and_missing_token() {
    assert!(matches!(
        GatewayModelClient::new("https://name:secret@example.com/", "a"),
        Err(TransportError::InvalidOrigin)
    ));
    assert!(matches!(
        GatewayModelClient::new("https://example.com/a", "a"),
        Err(TransportError::InvalidOrigin)
    ));
    assert!(matches!(
        GatewayModelClient::new("https://example.com/", ""),
        Err(TransportError::MissingCredential)
    ));
    assert!(matches!(
        GatewayModelClient::new("http://example.com/", "a"),
        Err(TransportError::InvalidOrigin)
    ));
}

#[tokio::test]
async fn fetch_catalog_authenticates_and_uses_advertised_protocol() {
    let router = Router::new().route(
        "/v1/models",
        get(|headers: HeaderMap, uri: axum::http::Uri| async move {
            assert_eq!(uri.query(), Some("category=all"));
            assert_eq!(headers["authorization"], "Bearer catalog-test-token");
            Json(serde_json::json!({"data":[{
                "id":"DeepSeek.V4_1-Flash",
                "name":"DeepSeek V4.1 Flash",
                "category":"text_generation",
                "provider":"deepseek",
                "protocol":"chat_completions",
                "context_limit":65536,
                "output_limit":8192,
                "tools":true
            }]}))
        }),
    );
    let origin = serve(router).await;
    let client = GatewayModelClient::new(&origin, "catalog-test-token").unwrap();
    let catalog = client
        .fetch_catalog(&CancellationToken::new())
        .await
        .unwrap();
    let route = catalog.gateway_route("DeepSeek.V4_1-Flash").unwrap();
    assert_eq!(route.model_id, "DeepSeek.V4_1-Flash");
    assert_eq!(route.protocol, TextProtocol::ChatCompletions);
    assert_eq!(route.path, "/v1/chat/completions");
    assert!(catalog.gateway_route("deepseek.v4_1-flash").is_err());
}

#[tokio::test]
async fn fetch_catalog_rejects_malformed_and_oversized_responses() {
    let malformed = serve(Router::new().route("/v1/models", get(|| async { "not json" }))).await;
    let client = GatewayModelClient::new(&malformed, "a").unwrap();
    assert!(matches!(
        client.fetch_catalog(&CancellationToken::new()).await,
        Err(TransportError::InvalidCatalog)
    ));

    let oversized = serve(Router::new().route(
        "/v1/models",
        get(|| async { "x".repeat(4 * 1024 * 1024 + 1) }),
    ))
    .await;
    let client = GatewayModelClient::new(&oversized, "a").unwrap();
    assert!(matches!(
        client.fetch_catalog(&CancellationToken::new()).await,
        Err(TransportError::CatalogTooLarge)
    ));
}

#[tokio::test]
async fn provider_quota_is_classified_without_exposing_response_text() {
    let router = Router::new().route(
        "/v1/chat/completions",
        post(|| async {
            (
                StatusCode::TOO_MANY_REQUESTS,
                Json(serde_json::json!({
                    "error": {
                        "message": "private provider diagnostic",
                        "code": "insufficient_quota"
                    }
                })),
            )
        }),
    );
    let origin = serve(router).await;
    let client = GatewayModelClient::new(&origin, "test-token").unwrap();
    let error = client
        .stream_step(
            TextProtocol::ChatCompletions,
            &input(),
            &CancellationToken::new(),
            |_| {},
        )
        .await
        .unwrap_err();
    assert!(matches!(error, TransportError::ProviderQuota));
    assert!(!error.to_string().contains("private provider diagnostic"));
}

#[tokio::test]
async fn stream_quota_is_classified_before_publish_without_retrying() {
    let cases = [
        (
            TextProtocol::ChatCompletions,
            "/v1/chat/completions",
            "data: {\"error\":{\"code\":\"insufficient_quota\",\"message\":\"private provider diagnostic\"}}\n\n",
        ),
        (
            TextProtocol::Responses,
            "/v1/responses",
            "data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"code\":\"insufficient_quota\",\"message\":\"private provider diagnostic\"}}}\n\n",
        ),
        (
            TextProtocol::Messages,
            "/v1/messages",
            "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"insufficient_quota\",\"message\":\"private provider diagnostic\"}}\n\n",
        ),
    ];
    for (protocol, path, body) in cases {
        let hits = Arc::new(AtomicUsize::new(0));
        let counted = hits.clone();
        let router = Router::new().route(
            path,
            post(move || {
                let counted = counted.clone();
                async move {
                    counted.fetch_add(1, Ordering::SeqCst);
                    ([("content-type", "text/event-stream")], Body::from(body))
                }
            }),
        );
        let origin = serve(router).await;
        let client = GatewayModelClient::new(&origin, "test-token")
            .unwrap()
            .with_retry_policy(RetryPolicy::new(2, Duration::ZERO, Duration::ZERO));
        let mut events = Vec::new();
        let error = client
            .stream_step(protocol, &input(), &CancellationToken::new(), |event| {
                events.push(event)
            })
            .await
            .unwrap_err();
        assert!(
            matches!(error, TransportError::ProviderQuota),
            "{protocol:?}: {error:?}"
        );
        assert!(!error.to_string().contains("private provider diagnostic"));
        assert!(events.is_empty(), "{protocol:?}: {events:?}");
        assert_eq!(hits.load(Ordering::SeqCst), 1, "{protocol:?}");
    }
}

#[tokio::test]
async fn generic_rate_limit_is_not_misclassified_as_quota() {
    let router = Router::new().route(
        "/v1/chat/completions",
        post(|| async {
            (
                StatusCode::TOO_MANY_REQUESTS,
                Json(serde_json::json!({
                    "error": {"code": "rate_limit_exceeded"}
                })),
            )
        }),
    );
    let origin = serve(router).await;
    let client = GatewayModelClient::new(&origin, "test-token")
        .unwrap()
        .with_retry_policy(RetryPolicy::disabled());
    let error = client
        .stream_step(
            TextProtocol::ChatCompletions,
            &input(),
            &CancellationToken::new(),
            |_| {},
        )
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        TransportError::HttpStatus(StatusCode::TOO_MANY_REQUESTS)
    ));
}

#[tokio::test]
async fn context_overflow_http_is_classified_for_openai_anthropic_and_google_shapes() {
    let cases = [
        (
            TextProtocol::ChatCompletions,
            "/v1/chat/completions",
            serde_json::json!({"error":{"code":"context_length_exceeded","message":"private OpenAI diagnostic"}}),
        ),
        (
            TextProtocol::Messages,
            "/v1/messages",
            serde_json::json!({"error":{"type":"invalid_request_error","message":"prompt is too long: 99999 tokens"}}),
        ),
        (
            TextProtocol::Responses,
            "/v1/responses",
            serde_json::json!({"error":{"code":400,"status":"INVALID_ARGUMENT","message":"The input token count exceeds the maximum number of tokens allowed."}}),
        ),
    ];
    for (protocol, path, body) in cases {
        let router = Router::new().route(
            path,
            post(move || {
                let body = body.clone();
                async move { (StatusCode::BAD_REQUEST, Json(body)) }
            }),
        );
        let origin = serve(router).await;
        let client = GatewayModelClient::new(&origin, "test-token").unwrap();
        let error = client
            .stream_step(protocol, &input(), &CancellationToken::new(), |_| {})
            .await
            .unwrap_err();
        assert!(
            matches!(error, TransportError::ContextOverflow),
            "{error:?}"
        );
        assert_eq!(error.to_string(), "model context window exceeded");
    }
}

#[tokio::test]
async fn context_overflow_stream_is_classified_only_before_model_output() {
    let router = Router::new()
        .route(
            "/v1/chat/completions",
            post(|| async {
                (
                    [("content-type", "text/event-stream")],
                    "data: {\"error\":{\"code\":\"context_length_exceeded\",\"message\":\"private diagnostic\"}}\n\n",
                )
            }),
        )
        .route(
            "/v1/messages",
            post(|| async {
                (
                    [("content-type", "text/event-stream")],
                    "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"invalid_request_error\",\"message\":\"prompt is too long: private diagnostic\"}}\n\n",
                )
            }),
        )
        .route(
            "/v1/responses",
            post(|| async {
                (
                    [("content-type", "text/event-stream")],
                    "data: {\"type\":\"response.failed\",\"response\":{\"error\":{\"code\":\"context_length_exceeded\",\"message\":\"private diagnostic\"}}}\n\n",
                )
            }),
        );
    let origin = serve(router).await;
    let client = GatewayModelClient::new(&origin, "test-token").unwrap();
    for protocol in [
        TextProtocol::ChatCompletions,
        TextProtocol::Messages,
        TextProtocol::Responses,
    ] {
        let mut seen = Vec::new();
        let error = client
            .stream_step(protocol, &input(), &CancellationToken::new(), |event| {
                seen.push(event)
            })
            .await
            .unwrap_err();
        assert!(
            matches!(error, TransportError::ContextOverflow),
            "{error:?}"
        );
        assert!(
            seen.is_empty(),
            "an uncommitted failing step emitted events"
        );
    }
}

#[tokio::test]
async fn responses_error_events_preserve_provider_failure() {
    for kind in ["error", "response.error"] {
        let body = format!(
            "event: {kind}\ndata: {{\"type\":\"{kind}\",\"error\":{{\"message\":\"synthetic provider failure\"}}}}\n\n"
        );
        let router = Router::new().route(
            "/v1/responses",
            post(move || {
                let body = body.clone();
                async move { ([("content-type", "text/event-stream")], Body::from(body)) }
            }),
        );
        let origin = serve(router).await;
        let client = GatewayModelClient::new(&origin, "local-test-token").unwrap();
        let mut events = Vec::new();
        let output = client
            .stream_step(
                TextProtocol::Responses,
                &input(),
                &CancellationToken::new(),
                |event| events.push(event),
            )
            .await
            .unwrap();
        assert_eq!(
            output.provider_error.as_deref(),
            Some("synthetic provider failure"),
            "{kind}"
        );
        assert_eq!(output.finish_reason.as_deref(), Some("error"), "{kind}");
        assert!(
            matches!(
                events.as_slice(),
                [
                    OutputEvent::ProviderError { message },
                    OutputEvent::Finish { reason, .. }
                ] if message == "synthetic provider failure" && reason == "error"
            ),
            "{kind}: {events:?}"
        );
    }
}

#[tokio::test]
async fn responses_context_overflow_error_event_is_classified_before_publish() {
    let router = Router::new().route(
        "/v1/responses",
        post(|| async {
            (
                [("content-type", "text/event-stream")],
                "event: error\ndata: {\"type\":\"error\",\"error\":{\"code\":\"context_length_exceeded\",\"message\":\"synthetic failure\"}}\n\n",
            )
        }),
    );
    let origin = serve(router).await;
    let client = GatewayModelClient::new(&origin, "local-test-token").unwrap();
    let mut events = Vec::new();
    let error = client
        .stream_step(
            TextProtocol::Responses,
            &input(),
            &CancellationToken::new(),
            |event| events.push(event),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, TransportError::ContextOverflow),
        "{error:?}"
    );
    assert!(
        events.is_empty(),
        "uncommitted error emitted events: {events:?}"
    );
}

#[tokio::test]
async fn stream_error_after_text_is_not_recoverable_context_overflow() {
    let router = Router::new().route(
        "/v1/chat/completions",
        post(|| async {
            (
                [("content-type", "text/event-stream")],
                concat!(
                    "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n",
                    "data: {\"error\":{\"code\":\"context_length_exceeded\",\"message\":\"prompt too long\"}}\n\n"
                ),
            )
        }),
    );
    let origin = serve(router).await;
    let client = GatewayModelClient::new(&origin, "test-token").unwrap();
    let mut events = Vec::new();
    let output = client
        .stream_step(
            TextProtocol::ChatCompletions,
            &input(),
            &CancellationToken::new(),
            |event| events.push(event),
        )
        .await
        .unwrap();
    assert_eq!(output.provider_error.as_deref(), Some("prompt too long"));
    assert!(events
        .iter()
        .any(|event| matches!(event, OutputEvent::TextDelta { text, .. } if text == "partial")));
}

#[tokio::test]
async fn unrelated_bad_request_is_not_context_overflow() {
    let router = Router::new().route(
        "/v1/chat/completions",
        post(|| async {
            (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({"error":{"code":"authentication_error","message":"The user wrote prompt too long"}})),
            )
        }),
    );
    let origin = serve(router).await;
    let client = GatewayModelClient::new(&origin, "test-token").unwrap();
    let error = client
        .stream_step(
            TextProtocol::ChatCompletions,
            &input(),
            &CancellationToken::new(),
            |_| {},
        )
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        TransportError::HttpStatus(StatusCode::BAD_REQUEST)
    ));
}

#[tokio::test]
async fn google_style_stream_error_is_classified_before_any_output() {
    let router = Router::new().route(
        "/v1/chat/completions",
        post(|| async {
            (
                [("content-type", "text/event-stream")],
                "data: {\"error\":{\"code\":400,\"status\":\"INVALID_ARGUMENT\",\"message\":\"The input token count exceeds the maximum number of tokens allowed.\"}}\n\n",
            )
        }),
    );
    let origin = serve(router).await;
    let client = GatewayModelClient::new(&origin, "test-token").unwrap();
    let error = client
        .stream_step(
            TextProtocol::ChatCompletions,
            &input(),
            &CancellationToken::new(),
            |_| panic!("recoverable context overflow must not publish a step event"),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, TransportError::ContextOverflow));
}

#[tokio::test]
async fn transient_http_statuses_retry_only_until_a_completed_step() {
    for failure in [
        StatusCode::TOO_MANY_REQUESTS,
        StatusCode::SERVICE_UNAVAILABLE,
    ] {
        let hits = Arc::new(AtomicUsize::new(0));
        let counted = hits.clone();
        let router = Router::new().route(
            "/v1/chat/completions",
            post(move || {
                let counted = counted.clone();
                async move {
                    if counted.fetch_add(1, Ordering::SeqCst) == 0 {
                        (
                            failure,
                            [("retry-after-ms", "40"), ("content-type", "application/json")],
                            Body::from("{\"error\":{\"code\":\"rate_limit_exceeded\"}}"),
                        )
                    } else {
                        (
                            StatusCode::OK,
                            [("retry-after-ms", "0"), ("content-type", "text/event-stream")],
                            Body::from("data: {\"choices\":[{\"delta\":{\"content\":\"recovered\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"),
                        )
                    }
                }
            }),
        );
        let origin = serve(router).await;
        let client = GatewayModelClient::new(&origin, "test-token")
            .unwrap()
            .with_retry_policy(RetryPolicy::new(1, Duration::ZERO, Duration::ZERO));
        let started = std::time::Instant::now();
        let mut events = Vec::new();
        let output = client
            .stream_step(
                TextProtocol::ChatCompletions,
                &input(),
                &CancellationToken::new(),
                |event| events.push(event),
            )
            .await
            .unwrap();
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        assert!(started.elapsed() >= Duration::from_millis(30));
        assert_eq!(
            output.parts,
            vec![OutputPart::Text {
                id: "text-0".into(),
                text: "recovered".into()
            }]
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, OutputEvent::TextDelta { .. }))
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn retry_after_wait_is_interruptible_without_reissuing_the_request() {
    let hits = Arc::new(AtomicUsize::new(0));
    let counted = hits.clone();
    let router = Router::new().route(
        "/v1/chat/completions",
        post(move || {
            let counted = counted.clone();
            async move {
                counted.fetch_add(1, Ordering::SeqCst);
                (
                    StatusCode::TOO_MANY_REQUESTS,
                    [("retry-after", "5")],
                    Json(serde_json::json!({"error":{"code":"rate_limit_exceeded"}})),
                )
            }
        }),
    );
    let origin = serve(router).await;
    let client = GatewayModelClient::new(&origin, "test-token")
        .unwrap()
        .with_retry_policy(RetryPolicy::new(3, Duration::ZERO, Duration::ZERO));
    let cancel = CancellationToken::new();
    let trigger = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(40)).await;
        trigger.cancel();
    });
    let result = tokio::time::timeout(
        Duration::from_secs(1),
        client.stream_step(TextProtocol::ChatCompletions, &input(), &cancel, |_| {}),
    )
    .await
    .unwrap();
    assert!(matches!(result, Err(TransportError::Cancelled)));
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn broken_body_after_text_never_replays_a_model_step() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    let hits = Arc::new(AtomicUsize::new(0));
    let counted = hits.clone();
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        counted.fetch_add(1, Ordering::SeqCst);
        let mut request = [0_u8; 8192];
        let _ = socket.read(&mut request).await.unwrap();
        let event = "data: {\"choices\":[{\"delta\":{\"content\":\"visible\"}}]}\n\n";
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:X}\r\n{}\r\n",
            event.len(), event
        );
        socket.write_all(response.as_bytes()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        socket.shutdown().await.unwrap();
        if tokio::time::timeout(Duration::from_millis(200), listener.accept())
            .await
            .is_ok()
        {
            counted.fetch_add(1, Ordering::SeqCst);
        }
    });
    let client = GatewayModelClient::new(&origin, "test-token")
        .unwrap()
        .with_retry_policy(RetryPolicy::new(2, Duration::ZERO, Duration::ZERO));
    let mut events = Vec::new();
    let error = client
        .stream_step(
            TextProtocol::ChatCompletions,
            &input(),
            &CancellationToken::new(),
            |event| events.push(event),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, TransportError::Network));
    assert!(events
        .iter()
        .any(|event| matches!(event, OutputEvent::TextDelta { text, .. } if text == "visible")));
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn broken_body_after_provisional_tool_input_never_replays_or_executes() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    let hits = Arc::new(AtomicUsize::new(0));
    let counted = hits.clone();
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        counted.fetch_add(1, Ordering::SeqCst);
        let mut request = [0_u8; 8192];
        let _ = socket.read(&mut request).await.unwrap();
        let event = format!(
            "data: {}\n\n",
            serde_json::json!({"choices":[{"delta":{"tool_calls":[
                {"index":0,"id":"call_1","function":{"name":"lookup","arguments":"{\"query\":"}}
            ]}}]})
        );
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:X}\r\n{}\r\n",
            event.len(), event
        );
        socket.write_all(response.as_bytes()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        socket.shutdown().await.unwrap();
        if tokio::time::timeout(Duration::from_millis(200), listener.accept())
            .await
            .is_ok()
        {
            counted.fetch_add(1, Ordering::SeqCst);
        }
    });
    let client = GatewayModelClient::new(&origin, "test-token")
        .unwrap()
        .with_retry_policy(RetryPolicy::new(2, Duration::ZERO, Duration::ZERO));
    let mut events = Vec::new();
    let error = client
        .stream_step(
            TextProtocol::ChatCompletions,
            &input(),
            &CancellationToken::new(),
            |event| events.push(event),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, TransportError::Network));
    assert!(matches!(&events[..], [
        OutputEvent::ToolInputStart { id, name },
        OutputEvent::ToolInputDelta { id: delta_id, text }
    ] if id == "call_1" && name == "lookup" && delta_id == "call_1" && text == "{\"query\":"));
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn repeated_transient_status_respects_the_retry_count() {
    let hits = Arc::new(AtomicUsize::new(0));
    let counted = hits.clone();
    let router = Router::new().route(
        "/v1/chat/completions",
        post(move || {
            let counted = counted.clone();
            async move {
                counted.fetch_add(1, Ordering::SeqCst);
                StatusCode::SERVICE_UNAVAILABLE
            }
        }),
    );
    let origin = serve(router).await;
    let client = GatewayModelClient::new(&origin, "test-token")
        .unwrap()
        .with_retry_policy(RetryPolicy::new(2, Duration::ZERO, Duration::ZERO));
    let error = client
        .stream_step(
            TextProtocol::ChatCompletions,
            &input(),
            &CancellationToken::new(),
            |_| {},
        )
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        TransportError::HttpStatus(StatusCode::SERVICE_UNAVAILABLE)
    ));
    assert_eq!(hits.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn oversized_rate_limit_body_is_not_replayed_when_quota_cannot_be_ruled_out() {
    let hits = Arc::new(AtomicUsize::new(0));
    let counted = hits.clone();
    let router = Router::new().route(
        "/v1/chat/completions",
        post(move || {
            let counted = counted.clone();
            async move {
                counted.fetch_add(1, Ordering::SeqCst);
                (StatusCode::TOO_MANY_REQUESTS, "x".repeat(16 * 1024 + 1))
            }
        }),
    );
    let origin = serve(router).await;
    let client = GatewayModelClient::new(&origin, "test-token")
        .unwrap()
        .with_retry_policy(RetryPolicy::new(2, Duration::ZERO, Duration::ZERO));
    let error = client
        .stream_step(
            TextProtocol::ChatCompletions,
            &input(),
            &CancellationToken::new(),
            |_| {},
        )
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        TransportError::HttpStatus(StatusCode::TOO_MANY_REQUESTS)
    ));
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn trusted_local_service_uses_only_fixed_loopback_routes_and_ready_text_models() {
    let router = Router::new()
        .route("/local/v1/models", get(|headers: HeaderMap| async move {
            assert_eq!(headers["authorization"], "Bearer local-only-test");
            Json(serde_json::json!({"data":[
                {"id":"qwen3-1.7b-q8","name":"Qwen Local","category":"text_generation",
                 "provider":"local","protocol":"chat_completions","context_limit":16384,
                 "output_limit":4096,"tools":true,"input_modalities":["text"],"component_ready":true},
                {"id":"not-ready","name":"Not Ready","category":"text_generation",
                 "provider":"local","protocol":"chat_completions","context_limit":16384,
                 "output_limit":4096,"tools":true,"input_modalities":["text"],"component_ready":false}
            ]}))
        }))
        .route("/local/v1/chat/completions", post(|headers: HeaderMap, Json(body): Json<Value>| async move {
            assert_eq!(headers["authorization"], "Bearer local-only-test");
            assert_eq!(body["model"], "qwen3-1.7b-q8");
            ([("content-type", "text/event-stream")], Body::from(concat!(
                "data: {\"choices\":[{\"delta\":{\"content\":\"local reply\"},\"finish_reason\":\"stop\"}]}\n\n",
                "data: [DONE]\n\n"
            )))
        }));
    let origin = serve(router).await;
    let client = GatewayModelClient::new_local(&origin, "local-only-test").unwrap();
    let catalog = client
        .fetch_catalog(&CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(catalog.models().len(), 1);
    assert_eq!(
        catalog.text_model("qwen3-1.7b-q8").unwrap().provider,
        "local"
    );
    let mut request = input();
    request.model = "qwen3-1.7b-q8".into();
    let output = client
        .stream_step(
            TextProtocol::ChatCompletions,
            &request,
            &CancellationToken::new(),
            |_| {},
        )
        .await
        .unwrap();
    assert!(output
        .parts
        .iter()
        .any(|part| matches!(part, OutputPart::Text { text, .. } if text == "local reply")));
    assert!(GatewayModelClient::new_local("https://127.0.0.1/", "x").is_err());
    assert!(GatewayModelClient::new_local("http://example.test/", "x").is_err());
}

#[tokio::test]
async fn local_transport_fails_fast_when_the_service_is_disconnected() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    drop(listener);
    let client = GatewayModelClient::new_local(&origin, "local-only-test").unwrap();
    let failed = tokio::time::timeout(
        Duration::from_secs(2),
        client.stream_step(
            TextProtocol::ChatCompletions,
            &input(),
            &CancellationToken::new(),
            |_| {},
        ),
    )
    .await
    .expect("disconnected local service fails without gateway retry window");
    assert!(matches!(failed, Err(TransportError::Network)));
}

#[tokio::test]
async fn direct_local_service_respects_no_retry_header() {
    let hits = Arc::new(AtomicUsize::new(0));
    let router = Router::new().route(
        "/v1/chat/completions",
        post({
            let hits = hits.clone();
            move || {
                let hits = hits.clone();
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    (
                        StatusCode::BAD_GATEWAY,
                        [("x-should-retry", "false")],
                        Json(serde_json::json!({"error":{"type":"local_engine_failed"}})),
                    )
                }
            }
        }),
    );
    let origin = serve(router).await;
    let direct = format!("{origin}v1");
    let client = GatewayModelClient::new_local(&direct, "local-only-test").unwrap();
    let failed = client
        .stream_step(
            TextProtocol::ChatCompletions,
            &input(),
            &CancellationToken::new(),
            |_| {},
        )
        .await;
    assert!(matches!(
        failed,
        Err(TransportError::HttpStatus(StatusCode::BAD_GATEWAY))
    ));
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn broken_body_after_hosted_provider_start_never_replays_model_step() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    let hits = Arc::new(AtomicUsize::new(0));
    let counted = hits.clone();
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        counted.fetch_add(1, Ordering::SeqCst);
        let mut request = [0_u8; 8192];
        let _ = socket.read(&mut request).await.unwrap();
        let event = format!(
            "data: {}\n\n",
            serde_json::json!({
                "type":"content_block_start","index":0,"content_block":{
                    "type":"server_tool_use","id":"srv_1","name":"web_search","input":{}
                }
            })
        );
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:X}\r\n{}\r\n",
            event.len(), event
        );
        socket.write_all(response.as_bytes()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        socket.shutdown().await.unwrap();
        if tokio::time::timeout(Duration::from_millis(200), listener.accept())
            .await
            .is_ok()
        {
            counted.fetch_add(1, Ordering::SeqCst);
        }
    });
    let client = GatewayModelClient::new(&origin, "test-token")
        .unwrap()
        .with_retry_policy(RetryPolicy::new(2, Duration::ZERO, Duration::ZERO));
    let mut events = Vec::new();
    let error = client
        .stream_step(
            TextProtocol::Messages,
            &input(),
            &CancellationToken::new(),
            |event| events.push(event),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, TransportError::Network));
    assert!(matches!(&events[..], [OutputEvent::ProviderActivity]));
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn cancellation_interrupts_hosted_provider_stream_after_activity() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = [0_u8; 8192];
        let _ = socket.read(&mut request).await.unwrap();
        let event = format!(
            "data: {}\n\n",
            serde_json::json!({
                "type":"content_block_start","index":0,"content_block":{
                    "type":"server_tool_use","id":"srv_1","name":"web_search","input":{}
                }
            })
        );
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:X}\r\n{}\r\n",
            event.len(), event
        );
        socket.write_all(response.as_bytes()).await.unwrap();
        tokio::time::sleep(Duration::from_secs(3)).await;
    });
    let client = GatewayModelClient::new(&origin, "test-token").unwrap();
    let cancel = CancellationToken::new();
    let trigger = cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        trigger.cancel();
    });
    let result = tokio::time::timeout(
        Duration::from_secs(1),
        client.stream_step(TextProtocol::Messages, &input(), &cancel, |_| {}),
    )
    .await
    .unwrap();
    assert!(matches!(result, Err(TransportError::Cancelled)));
}

static REJECTIONS: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

fn record_rejection(line: &str) {
    REJECTIONS.lock().unwrap().push(line.to_owned());
}

#[tokio::test]
async fn a_rejected_request_logs_only_type_and_short_message_locally() {
    linden_model_http::set_provider_rejection_log(record_rejection);
    let long = format!("tools.3.input_schema: marker-7f3a {}", "x".repeat(400));
    let body =
        serde_json::json!({"type":"error","error":{"type":"invalid_request_error","message":long}});
    let router = Router::new().route(
        "/v1/chat/completions",
        post(move || {
            let body = body.clone();
            async move { (StatusCode::BAD_REQUEST, Json(body)) }
        }),
    );
    let origin = serve(router).await;
    let client = GatewayModelClient::new(&origin, "test-token").unwrap();
    let error = client
        .stream_step(
            TextProtocol::ChatCompletions,
            &input(),
            &CancellationToken::new(),
            |_| {},
        )
        .await
        .unwrap_err();
    // The caller still sees only the status; the provider text stays out of errors.
    assert!(matches!(
        error,
        TransportError::HttpStatus(StatusCode::BAD_REQUEST)
    ));
    assert!(!format!("{error} {error:?}").contains("marker-7f3a"));
    let lines = REJECTIONS.lock().unwrap().clone();
    let line = lines
        .iter()
        .find(|line| line.contains("marker-7f3a"))
        .expect("rejection logged");
    assert!(line.starts_with(
        "provider rejected request: status 400, type invalid_request_error, message: tools.3.input_schema: marker-7f3a "
    ));
    assert!(line.ends_with('…'));
    assert!(line.chars().count() < 420);
}
