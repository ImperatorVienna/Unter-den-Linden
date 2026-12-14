use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::Router;
use base64::Engine;
use linden_mcp_tool_bridge::McpToolBridge;
use linden_model_adapter::{ModelGenerationOptions, ModelSettings};
use linden_protocol::{encode_request, ContentPart, Message, Role, TextProtocol, TurnRequest};
use linden_server::{router, ModelRuntimeConfig, ServerState};
use linden_session_store::{
    AdmitInbox, CreateSession, Delivery, InboxKind, NewMessage, SessionStore,
};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::PathBuf;
use tempfile::TempDir;
use tower::ServiceExt;

const SESSION: &str = "ses_budget_fixture";

fn request(path: &str) -> Request<Body> {
    let credential = base64::engine::general_purpose::STANDARD.encode("linden:test-password");
    Request::builder()
        .method(Method::GET)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Basic {credential}"))
        .body(Body::empty())
        .unwrap()
}

async fn get_json(app: Router, path: &str) -> (StatusCode, Value) {
    let response = app.oneshot(request(path)).await.unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 128 * 1024).await.unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

fn database(temp: &TempDir) -> PathBuf {
    temp.path().join("sessions.sqlite")
}

fn store(temp: &TempDir) -> SessionStore {
    let mut store = SessionStore::open(database(temp)).unwrap();
    store
        .create_core_session(
            CreateSession {
                id: SESSION.into(),
                parent_id: None,
                directory: Some(temp.path().to_string_lossy().into_owned()),
                title: Some("Budget fixture".into()),
                permissions: None,
                metadata: None,
                now_ms: 1,
            },
            Some((
                &linden_session_store::SessionWorkspace::default(),
                &serde_json::json!([]),
            )),
        )
        .unwrap();
    store
}

fn add(store: &mut SessionStore, id: &str, kind: &str, body: Value) {
    store
        .record_message(
            NewMessage {
                id: id.into(),
                session_id: SESSION.into(),
                kind: kind.into(),
                body,
                created_at_ms: 2,
            },
            2,
        )
        .unwrap();
}

fn model(protocol: TextProtocol, context_limit: Option<u32>) -> ModelRuntimeConfig {
    let config = ModelRuntimeConfig::new(
        "http://127.0.0.1:1",
        "local-fixture-token",
        ModelSettings {
            protocol,
            model_id: "selected-fixture-model".into(),
            system: vec!["Follow system rules.".into()],
            tools: Vec::new(),
            max_output_tokens: Some(512),
        },
    )
    .unwrap();
    if let Some(limit) = context_limit {
        config.with_context_limit(limit).unwrap()
    } else {
        config
    }
}

fn app(store: SessionStore, model: Option<ModelRuntimeConfig>) -> Router {
    let state =
        ServerState::new(store, "test-password".into(), "http://127.0.0.1:0".into()).unwrap();
    let state = if let Some(model) = model {
        state.with_model(model)
    } else {
        state
    };
    router(state)
}

#[tokio::test]
async fn budget_uses_compacted_next_request_and_is_read_only() {
    let temp = TempDir::new().unwrap();
    let mut db = store(&temp);
    add(
        &mut db,
        "msg_old_user",
        "user",
        json!({"text":"old question"}),
    );
    add(
        &mut db,
        "msg_old_answer",
        "assistant",
        json!({
            "executor":{"version":1},
            "parts":[{"type":"text","id":"old","text":"old answer"}],
            "finish_reason":"stop"
        }),
    );
    add(
        &mut db,
        "msg_latest_user",
        "user",
        json!({"text":"latest question"}),
    );
    add(
        &mut db,
        "msg_summary",
        "compaction",
        json!({
            "text":"Earlier question was answered.",
            "checkpoint":{"version":1,"through_seq":2,"source_last_seq":3},
            "resume_pending":true,
            "time":{"completed":3}
        }),
    );
    let before = db.messages(SESSION).unwrap();
    let app = app(db, Some(model(TextProtocol::ChatCompletions, Some(8_192))));
    let path = format!("/api/linden/session/{SESSION}/budget");
    let (status, budget) = get_json(app.clone(), &path).await;
    assert_eq!(status, StatusCode::OK, "{budget}");
    assert_eq!(budget["data"]["window"], 8_192);
    assert_eq!(budget["data"]["ceiling"], 6_964);

    let mut request = TurnRequest::new("selected-fixture-model");
    request.system = vec!["Follow system rules.".into()];
    request.max_output_tokens = Some(512);
    request.messages = vec![
        Message {
            role: Role::User,
            content: vec![ContentPart::Text("Earlier question was answered.".into())],
        },
        Message {
            role: Role::User,
            content: vec![ContentPart::Text("latest question".into())],
        },
    ];
    let body = encode_request(TextProtocol::ChatCompletions, &request)
        .unwrap()
        .body;
    let expected = serde_json::to_vec(&body).unwrap().len().div_ceil(3);
    assert_eq!(budget["data"]["used"], expected);
    assert_eq!(
        get_json(app, &format!("/api/linden/session/{SESSION}/budget")).await,
        (status, budget)
    );
    assert_eq!(
        SessionStore::open(database(&temp))
            .unwrap()
            .messages(SESSION)
            .unwrap(),
        before
    );
}

#[tokio::test]
async fn budget_counts_trusted_generation_options_in_the_next_request() {
    let temp = TempDir::new().unwrap();
    let mut db = store(&temp);
    add(&mut db, "msg_question", "user", json!({"text":"hello"}));
    drop(db);

    let base = app(
        SessionStore::open(database(&temp)).unwrap(),
        Some(model(TextProtocol::ChatCompletions, Some(8_192))),
    );
    let (_, without_options) =
        get_json(base, &format!("/api/linden/session/{SESSION}/budget")).await;

    let configured = app(
        SessionStore::open(database(&temp)).unwrap(),
        Some(
            model(TextProtocol::ChatCompletions, Some(8_192)).with_generation_options(
                ModelGenerationOptions {
                    temperature: Some(0.4),
                    stop: vec!["a deliberately long stop sequence for the budget fixture".into()],
                    ..ModelGenerationOptions::default()
                },
            ),
        ),
    );
    let (status, with_options) =
        get_json(configured, &format!("/api/linden/session/{SESSION}/budget")).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        with_options["data"]["used"].as_u64().unwrap()
            > without_options["data"]["used"].as_u64().unwrap()
    );
}

#[tokio::test]
async fn host_buffer_changes_ceiling_and_out_of_range_uses_default() {
    let temp = TempDir::new().unwrap();
    let _ = store(&temp);
    let path = format!("/api/linden/session/{SESSION}/budget");
    for (buffer, expected) in [(2_048, 6_144), (8_192, 6_964), (16_384, 6_964)] {
        let app = app(
            SessionStore::open(database(&temp)).unwrap(),
            Some(model(TextProtocol::ChatCompletions, Some(8_192)).with_compaction_buffer(buffer)),
        );
        let (status, budget) = get_json(app, &path).await;
        assert_eq!(status, StatusCode::OK, "{budget}");
        assert_eq!(budget["data"]["window"], 8_192);
        assert_eq!(budget["data"]["ceiling"], expected, "buffer={buffer}");
    }
}

#[tokio::test]
async fn budget_omits_ceiling_when_automatic_compaction_is_disabled() {
    let temp = TempDir::new().unwrap();
    let app = app(
        store(&temp),
        Some(
            model(TextProtocol::ChatCompletions, Some(8_192))
                .with_compaction_buffer(2_048)
                .with_auto_compaction(false),
        ),
    );
    let (status, budget) = get_json(app, &format!("/api/linden/session/{SESSION}/budget")).await;
    assert_eq!(status, StatusCode::OK, "{budget}");
    assert_eq!(budget["data"]["window"], 8_192);
    assert!(budget["data"]["used"].is_u64());
    assert!(budget["data"].get("ceiling").is_none());
}

#[tokio::test]
async fn budget_reports_unknown_window_without_ceiling_but_requires_stable_request() {
    let temp = TempDir::new().unwrap();
    let db = store(&temp);
    let path = format!("/api/linden/session/{SESSION}/budget");
    let (status, _) = get_json(app(db, None), &path).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);

    let db = SessionStore::open(database(&temp)).unwrap();
    let (status, budget) =
        get_json(app(db, Some(model(TextProtocol::Responses, None))), &path).await;
    assert_eq!(status, StatusCode::OK, "{budget}");
    assert!(budget["data"]["used"].as_u64().unwrap() > 0);
    assert_eq!(budget["data"]["window"], 0);
    assert!(budget["data"].get("ceiling").is_none());

    let mut db = SessionStore::open(database(&temp)).unwrap();
    db.admit_inbox(AdmitInbox {
        id: "msg_pending".into(),
        session_id: SESSION.into(),
        kind: InboxKind::User,
        payload: json!({"text":"not yet delivered"}),
        delivery: Delivery::Steer,
        now_ms: 3,
    })
    .unwrap();
    let (status, _) = get_json(
        app(db, Some(model(TextProtocol::Responses, Some(16_384)))),
        &path,
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn media_and_dynamic_tools_are_not_misreported_as_small_context() {
    let temp = TempDir::new().unwrap();
    let mut db = store(&temp);
    add(
        &mut db,
        "msg_with_image",
        "user",
        json!({
            "executor":{"version":1},
            "text":"See image",
            "parts":[
                {"type":"text","text":"See image"},
                {"type":"media","kind":"image","mime_type":"image/png","location":"https://example.invalid/large.png"}
            ]
        }),
    );
    let path = format!("/api/linden/session/{SESSION}/budget");
    let (status, body) = get_json(
        app(db, Some(model(TextProtocol::Messages, Some(16_384)))),
        &path,
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");

    let db = SessionStore::open(database(&temp)).unwrap();
    let state = ServerState::new(db, "test-password".into(), "http://127.0.0.1:0".into())
        .unwrap()
        .with_model(model(TextProtocol::Messages, Some(16_384)))
        .with_tool_factory(|_, _| Err("must not invoke factory for a read-only budget".into()));
    let (status, _) = get_json(router(state), &path).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn settled_media_budget_uses_provider_usage_until_history_changes() {
    let temp = TempDir::new().unwrap();
    let mut db = store(&temp);
    add(
        &mut db,
        "msg_media_user",
        "user",
        json!({
            "executor":{"version":1},
            "text":"Describe this image",
            "parts":[
                {"type":"text","text":"Describe this image"},
                {"type":"media","kind":"image","mime_type":"image/png","location":"https://example.invalid/unknown-size.png"}
            ]
        }),
    );
    add(
        &mut db,
        "msg_media_answer",
        "assistant",
        json!({
            "executor":{"version":1,"model_id":"selected-fixture-model"},
            "parts":[{"type":"text","id":"part_answer","text":"A fixture."}],
            "finish_reason":"stop",
            "usage":{"input_tokens":120,"output_tokens":7,"total_tokens":127},
            "time":{"completed":3}
        }),
    );
    let path = format!("/api/linden/session/{SESSION}/budget");
    let (status, budget) = get_json(
        app(db, Some(model(TextProtocol::Messages, Some(16_384)))),
        &path,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{budget}");
    assert_eq!(budget["data"]["used"], 127);
    assert_eq!(budget["data"]["window"], 16_384);

    let db = SessionStore::open(database(&temp)).unwrap();
    let (status, unknown_window) =
        get_json(app(db, Some(model(TextProtocol::Messages, None))), &path).await;
    assert_eq!(status, StatusCode::OK, "{unknown_window}");
    assert_eq!(unknown_window["data"]["used"], 127);
    assert_eq!(unknown_window["data"]["window"], 0);
    assert!(unknown_window["data"].get("ceiling").is_none());

    let different_model = ModelRuntimeConfig::new(
        "http://127.0.0.1:1",
        "local-fixture-token",
        ModelSettings {
            protocol: TextProtocol::Messages,
            model_id: "different-fixture-model".into(),
            system: vec!["Follow system rules.".into()],
            tools: Vec::new(),
            max_output_tokens: Some(512),
        },
    )
    .unwrap()
    .with_context_limit(16_384)
    .unwrap();
    let db = SessionStore::open(database(&temp)).unwrap();
    let (status, body) = get_json(app(db, Some(different_model)), &path).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");

    let mut db = SessionStore::open(database(&temp)).unwrap();
    add(&mut db, "msg_new_user", "user", json!({"text":"And now?"}));
    let (status, body) = get_json(
        app(db, Some(model(TextProtocol::Messages, Some(16_384)))),
        &path,
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
}

#[tokio::test]
async fn observed_media_budget_rejects_inconsistent_provider_total() {
    let temp = TempDir::new().unwrap();
    let mut db = store(&temp);
    add(
        &mut db,
        "msg_media_user",
        "user",
        json!({
            "executor":{"version":1},
            "parts":[{"type":"media","kind":"image","mime_type":"image/png","location":"https://example.invalid/image.png"}]
        }),
    );
    add(
        &mut db,
        "msg_bad_usage",
        "assistant",
        json!({
            "executor":{"version":1,"model_id":"selected-fixture-model"},
            "parts":[{"type":"text","id":"part_answer","text":"Done."}],
            "finish_reason":"stop",
            "usage":{"input_tokens":120,"output_tokens":7,"total_tokens":1}
        }),
    );
    let (status, body) = get_json(
        app(db, Some(model(TextProtocol::Messages, Some(16_384)))),
        &format!("/api/linden/session/{SESSION}/budget"),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
}

#[tokio::test]
async fn dynamic_budget_uses_settled_provider_usage_without_running_tool_factory() {
    let temp = TempDir::new().unwrap();
    let mut db = store(&temp);
    add(&mut db, "msg_user", "user", json!({"text":"hello"}));
    add(
        &mut db,
        "msg_assistant",
        "assistant",
        json!({
            "executor":{"version":1,"model_id":"selected-fixture-model"},
            "parts":[{"type":"text","id":"part_1","text":"hello"}],
            "finish_reason":"stop",
            "usage":{"input_tokens":80,"output_tokens":3,"total_tokens":83},
            "time":{"completed":3}
        }),
    );
    let state = ServerState::new(db, "test-password".into(), "http://127.0.0.1:0".into())
        .unwrap()
        .with_model(model(TextProtocol::ChatCompletions, Some(32_768)))
        .with_tool_factory(|_, _| Err("budget GET must not invoke factory".into()));
    let path = format!("/api/linden/session/{SESSION}/budget");
    let (status, body) = get_json(router(state), &path).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["used"], 83);
    assert_eq!(body["data"]["window"], 32_768);
    assert_eq!(body["data"]["ceiling"], 16_768);
}

#[tokio::test]
async fn no_tool_model_budget_ignores_installed_factory_and_mcp_bridge_on_first_query() {
    let temp = TempDir::new().unwrap();
    let path = format!("/api/linden/session/{SESSION}/budget");
    let expected = get_json(
        app(
            store(&temp),
            Some(model(TextProtocol::Responses, Some(16_384)).with_tool_support(false)),
        ),
        &path,
    )
    .await;
    assert_eq!(expected.0, StatusCode::OK, "{}", expected.1);

    let state = ServerState::new(
        SessionStore::open(database(&temp)).unwrap(),
        "test-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_model(model(TextProtocol::Responses, Some(16_384)).with_tool_support(false))
    .with_tool_factory(|_, _| Err("budget GET must not invoke local tools".into()))
    .with_mcp_bridge(
        McpToolBridge::new(tokio::runtime::Handle::current()),
        tokio::runtime::Handle::current(),
    );
    assert_eq!(get_json(router(state), &path).await, expected);
}

#[tokio::test]
async fn budget_uses_selected_no_tool_model_after_legacy_switch() {
    let temp = TempDir::new().unwrap();
    let configured = |id: &str, protocol: TextProtocol, supports_tools: bool| {
        ModelRuntimeConfig::new(
            "http://127.0.0.1:1",
            "local-fixture-token",
            ModelSettings {
                protocol,
                model_id: id.into(),
                system: vec!["Follow system rules.".into()],
                tools: Vec::new(),
                max_output_tokens: Some(512),
            },
        )
        .unwrap()
        .with_context_limit(16_384)
        .unwrap()
        .with_tool_support(supports_tools)
    };
    let catalog = BTreeMap::from([
        (
            "tool-fixture-model".into(),
            configured("tool-fixture-model", TextProtocol::ChatCompletions, true),
        ),
        (
            "text-fixture-model".into(),
            configured("text-fixture-model", TextProtocol::Responses, false),
        ),
    ]);
    let state = ServerState::new(
        SessionStore::open(database(&temp)).unwrap(),
        "test-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_cloud_model_catalog("tool-fixture-model", catalog)
    .unwrap()
    .with_tool_factory(|_, _| Err("budget GET must not invoke local tools".into()))
    .with_mcp_bridge(
        McpToolBridge::new(tokio::runtime::Handle::current()),
        tokio::runtime::Handle::current(),
    );
    let app = router(state);
    let auth = format!(
        "Basic {}",
        base64::engine::general_purpose::STANDARD.encode("linden:test-password")
    );
    let post = |path: &str, body: Value| {
        Request::builder()
            .method(Method::POST)
            .uri(path)
            .header(header::AUTHORIZATION, &auth)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap()
    };
    let create = app
        .clone()
        .oneshot(post(
            "/api/linden/session",
            json!({
                "id": SESSION,
                "location": {"directory": temp.path().to_string_lossy()}
            }),
        ))
        .await
        .unwrap();
    assert_eq!(create.status(), StatusCode::OK);
    let selected = app
        .clone()
        .oneshot(post(
            &format!("/api/linden/session/{SESSION}/model"),
            json!({"id":"tool-fixture-model","providerID":"linden"}),
        ))
        .await
        .unwrap();
    assert_eq!(selected.status(), StatusCode::OK);

    let path = format!("/api/linden/session/{SESSION}/budget");
    let (status, _) = get_json(app.clone(), &path).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let switched = app
        .clone()
        .oneshot(post(
            &format!("/api/linden/session/{SESSION}/model"),
            json!({"id": "text-fixture-model", "providerID": "linden"}),
        ))
        .await
        .unwrap();
    assert_eq!(switched.status(), StatusCode::OK);

    let (status, budget) = get_json(app, &path).await;
    assert_eq!(status, StatusCode::OK, "{budget}");
    assert_eq!(budget["data"]["window"], 16_384);
    let mut request = TurnRequest::new("text-fixture-model");
    request.system = vec!["Follow system rules.".into()];
    request.max_output_tokens = Some(512);
    let body = encode_request(TextProtocol::Responses, &request)
        .unwrap()
        .body;
    let expected = serde_json::to_vec(&body).unwrap().len().div_ceil(3);
    assert_eq!(budget["data"]["used"], expected);
}

#[tokio::test]
async fn budget_respects_authentication_and_missing_session() {
    let temp = TempDir::new().unwrap();
    let app = app(
        store(&temp),
        Some(model(TextProtocol::ChatCompletions, Some(8_192))),
    );
    let (status, body) = get_json(app.clone(), "/api/linden/session/ses_missing/budget").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["_tag"], "SessionNotFoundError");
    let response = app
        .oneshot(
            Request::builder()
                .uri(format!("/api/linden/session/{SESSION}/budget"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}
