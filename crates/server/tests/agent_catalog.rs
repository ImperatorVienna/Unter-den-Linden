use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use base64::Engine;
use linden_model_adapter::ModelSettings;
use linden_protocol::TextProtocol;
use linden_server::{router, ModelRuntimeConfig, ServerState};
use linden_session_store::SessionStore;
use serde_json::{json, Value};
use tempfile::TempDir;
use tower::ServiceExt;

async fn get(app: axum::Router, path: &str) -> (StatusCode, Value) {
    let credential = base64::engine::general_purpose::STANDARD.encode("linden:fixture-password");
    let response = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(path)
                .header(header::AUTHORIZATION, format!("Basic {credential}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

#[tokio::test]
async fn agent_discovery_does_not_advertise_unenforced_agent_permissions() {
    let temp = TempDir::new().unwrap();
    let app = router(
        ServerState::new(
            SessionStore::open(temp.path().join("sessions.sqlite")).unwrap(),
            "fixture-password".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap(),
    );
    for path in [
        "/api/linden/agent",
        "/api/linden/agent?location%5Bdirectory%5D=%2Ftmp%2Ffake-chat",
        "/api/linden/agent/chat",
        "/api/linden/agent/engineering",
    ] {
        let (status, body) = get(app.clone(), path).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{path}: {body}");
        assert_eq!(body["_tag"], "ServiceUnavailableError");
        assert_eq!(
            body["message"],
            "Agent discovery requires a configured model runtime"
        );
        assert!(body.get("data").is_none());
    }
}

#[tokio::test]
async fn validated_agent_catalog_lists_enforced_ask_build_chat_and_office() {
    let temp = TempDir::new().unwrap();
    let snapshot = json!({"agents":{"chat":{
        "description":"No local file access",
        "system":"Chat system prompt",
        "mode":"primary",
        "permissions":[
            {"action":"question","resource":"*","effect":"allow"},
            {"action":"read","resource":"*","effect":"deny"},
            {"action":"glob","resource":"*","effect":"deny"},
            {"action":"grep","resource":"*","effect":"deny"},
            {"action":"edit","resource":"*","effect":"deny"},
            {"action":"shell","resource":"*","effect":"deny"},
            {"action":"external_directory","resource":"*","effect":"deny"}
        ]
    }},
    "providers":{"linden":{"settings":{"apiKey":"fake-secret-never-exposed"}}}});
    let state = ServerState::new(
        SessionStore::open(temp.path().join("sessions.sqlite")).unwrap(),
        "fixture-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_agent_snapshot(&snapshot.to_string())
    .unwrap()
    .with_model(
        ModelRuntimeConfig::new(
            "http://127.0.0.1:0",
            "fake-local-only",
            ModelSettings {
                protocol: TextProtocol::ChatCompletions,
                model_id: "fixture".into(),
                system: Vec::new(),
                tools: Vec::new(),
                max_output_tokens: Some(64),
            },
        )
        .unwrap(),
    );
    let app = router(state);
    let (status, list) = get(
        app.clone(),
        "/api/linden/agent?location%5Bdirectory%5D=%2Ftmp%2Fagent-fixture",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{list}");
    assert_eq!(list["location"]["directory"], "/tmp/agent-fixture");
    let agents = list["data"].as_array().unwrap();
    assert_eq!(agents.len(), 6);
    let named = |id: &str| agents.iter().find(|agent| agent["id"] == id).unwrap();
    assert_eq!(named("ask")["mode"], "primary");
    assert_eq!(named("engineering")["mode"], "primary");
    assert_eq!(named("chat")["system"], "Chat system prompt");
    assert_eq!(named("chat")["permissions"].as_array().unwrap().len(), 7);
    assert!(agents.iter().all(|agent| agent["id"] != "plan"));
    assert_eq!(named("office")["mode"], "primary");
    assert_eq!(named("general")["mode"], "subagent");
    assert_eq!(named("explore")["mode"], "subagent");
    assert!(!list.to_string().contains("fake-secret-never-exposed"));
    let (status, chat) = get(app.clone(), "/api/linden/agent/chat").await;
    assert_eq!(status, StatusCode::OK, "{chat}");
    assert_eq!(&chat["data"], named("chat"));
    let (status, office) = get(app.clone(), "/api/linden/agent/office").await;
    assert_eq!(status, StatusCode::OK, "{office}");
    assert_eq!(&office["data"], named("office"));
    assert!(office["data"]["system"]
        .as_str()
        .unwrap()
        .contains("Office mode"));
    let (status, _) = get(app.clone(), "/api/linden/agent/plan").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, invalid) = get(app, "/api/linden/agent?location%5Bdirectory%5D=relative").await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{invalid}");
}

#[tokio::test]
async fn explicit_agent_document_is_projected_without_unrelated_credentials() {
    let temp = TempDir::new().unwrap();
    let directory = temp.path().join("config").join("linden");
    std::fs::create_dir_all(&directory).unwrap();
    let path = directory.join("linden.jsonc");
    std::fs::write(&path, r##"{
      // host keeps its own comments
      "experimental": {"subagent_depth": 0, "private": "synthetic-secret"},
      "agents": {"general": {"system": "native-ok", "mode": "subagent", "request": {"headers": {"Authorization": "synthetic-secret"}}}},
      "providers": {"linden": {"apiKey": "synthetic-secret"}}
    }"##).unwrap();
    let state = ServerState::new(
        SessionStore::open(temp.path().join("sessions.sqlite")).unwrap(),
        "fixture-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_agent_snapshot("{}")
    .unwrap()
    .with_agent_config_directory(directory)
    .unwrap()
    .with_model(
        ModelRuntimeConfig::new(
            "http://127.0.0.1:0",
            "fake-local-only",
            ModelSettings {
                protocol: TextProtocol::ChatCompletions,
                model_id: "fixture".into(),
                system: Vec::new(),
                tools: Vec::new(),
                max_output_tokens: Some(64),
            },
        )
        .unwrap(),
    );
    let app = router(state);
    let (status, config) = get(app.clone(), "/api/linden/config").await;
    assert_eq!(status, StatusCode::OK, "{config}");
    assert_eq!(config[0]["type"], "document");
    assert_eq!(config[0]["path"], path.to_str().unwrap());
    assert_eq!(config[0]["info"]["experimental"]["subagent_depth"], 0);
    assert_eq!(
        config[0]["info"]["agents"]["general"]["system"],
        "native-ok"
    );
    assert!(!config.to_string().contains("synthetic-secret"));
    let (status, general) = get(app, "/api/linden/agent/general").await;
    assert_eq!(status, StatusCode::OK, "{general}");
    assert_eq!(general["data"]["system"], "native-ok");
}
