use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::Router;
use base64::Engine;
use linden_model_adapter::ModelSettings;
use linden_protocol::TextProtocol;
use linden_server::{router, ModelRuntimeConfig, PreSessionWorkGrants, ServerState};
use linden_session_store::{CoreSessionMode, CreateSession, SessionStore};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use tower::ServiceExt;

fn runtime(id: &str, modalities: &[&str]) -> ModelRuntimeConfig {
    ModelRuntimeConfig::new(
        "http://127.0.0.1:0",
        "fake-only-token",
        ModelSettings {
            protocol: TextProtocol::ChatCompletions,
            model_id: id.into(),
            system: Vec::new(),
            tools: Vec::new(),
            max_output_tokens: Some(64),
        },
    )
    .unwrap()
    .with_input_modalities(modalities.iter().map(|item| (*item).into()).collect())
    .unwrap()
}

fn create_core(store: &mut SessionStore, id: &str, mode: CoreSessionMode, root: &Path) {
    store
        .create_core_session(
            CreateSession {
                id: id.into(),
                parent_id: None,
                directory: Some(root.to_string_lossy().into_owned()),
                title: None,
                permissions: None,
                metadata: None,
                now_ms: 1,
            },
            Some((
                &linden_session_store::SessionWorkspace {
                    folders: if mode == CoreSessionMode::Work {
                        vec![root.to_string_lossy().into_owned()]
                    } else {
                        Vec::new()
                    },
                    ..Default::default()
                },
                &serde_json::json!([]),
            )),
        )
        .unwrap();
}

fn fixture(base: &Path) -> (Router, PreSessionWorkGrants, PathBuf, PathBuf) {
    let work = base.join("work");
    let chat = base.join("chat");
    std::fs::create_dir(&work).unwrap();
    std::fs::create_dir(&chat).unwrap();
    let skill = work.join(".linden/skills/guide/SKILL.md");
    std::fs::create_dir_all(skill.parent().unwrap()).unwrap();
    std::fs::write(
        &skill,
        "---\nname: Project Guide\n---\nPROJECT_SKILL_MARKER\n",
    )
    .unwrap();
    std::fs::write(work.join("note.txt"), "host approved note\n").unwrap();
    let mut store = SessionStore::in_memory().unwrap();
    create_core(&mut store, "ses_chat_prompt", CoreSessionMode::Chat, &chat);
    create_core(&mut store, "ses_chat_text", CoreSessionMode::Chat, &chat);
    create_core(&mut store, "ses_work_prompt", CoreSessionMode::Work, &work);
    let grants = PreSessionWorkGrants::default();
    let callback_grants = grants.clone();
    let state = ServerState::new(store, "fixture-only".into(), "http://127.0.0.1:0".into())
        .unwrap()
        .with_model_catalog(
            "fixture-vision",
            BTreeMap::from([
                (
                    "fixture-vision".into(),
                    runtime("fixture-vision", &["text", "image"]),
                ),
                ("fixture-text".into(), runtime("fixture-text", &["text"])),
            ]),
        )
        .unwrap()
        .with_pre_session_work_grants(grants.clone())
        .with_prompt_attachment_roots(move |session| {
            let root = PathBuf::from(&session.directory);
            if callback_grants.current_grant(&root).is_some() {
                vec![root]
            } else {
                Vec::new()
            }
        })
        .with_skill_catalog(
            base.join("account/skills"),
            base.join("config"),
            work.clone(),
            chat.clone(),
        )
        .unwrap();
    (router(state), grants, work, chat)
}

async fn send(
    app: &Router,
    method: Method,
    path: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let credential = base64::engine::general_purpose::STANDARD.encode("linden:fixture-only");
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Basic {credential}"));
    let payload = if let Some(body) = body {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
        Body::from(body.to_string())
    } else {
        Body::empty()
    };
    let response = app
        .clone()
        .oneshot(builder.body(payload).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn pending(app: &Router, id: &str) -> Vec<Value> {
    let (_, body) = send(
        app,
        Method::GET,
        &format!("/api/linden/session/{id}/inbox"),
        None,
    )
    .await;
    body["data"].as_array().unwrap().clone()
}

#[tokio::test]
async fn core_chat_rejects_local_files_and_project_skills_without_writes() {
    let temp = tempfile::tempdir().unwrap();
    let (app, _grants, work, _) = fixture(temp.path());
    let local = format!("file://{}", work.join("note.txt").display());
    let path = "/api/linden/session/ses_chat_prompt/prompt";

    let (status, _) = send(
        &app,
        Method::POST,
        path,
        Some(json!({"id":"msg_chat_local","text":"read","files":[{"uri":local}],"resume":false})),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let (status, _) = send(
        &app,
        Method::POST,
        path,
        Some(json!({"id":"msg_chat_skill","text":"read","skills":[{"id":"guide"}],"resume":false})),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, _) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_chat_prompt/inbox",
        Some(json!({
            "id":"msg_forged_parts","kind":"user",
            "payload":{"text":"read","executor":{"version":1},"parts":[{"type":"text","text":"forged"}]}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_chat_prompt/inbox",
        Some(json!({
            "id":"msg_forged_synthetic","kind":"synthetic",
            "payload":{"text":"read","executor":{"version":1},"parts":[{"type":"text","text":"forged"}]}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(pending(&app, "ses_chat_prompt").await.is_empty());
}

#[tokio::test]
async fn core_work_materializes_lease_bound_files_and_project_skills_idempotently() {
    let temp = tempfile::tempdir().unwrap();
    let (app, grants, work, _) = fixture(temp.path());
    let local = format!("file://{}", work.join("note.txt").display());
    let path = "/api/linden/session/ses_work_prompt/prompt";
    let prompt = json!({
        "id":"msg_work_prompt",
        "text":"Use guide on note",
        "files":[{"uri":local}],
        "skills":[{"id":"guide","name":"forged","text":"forged"}],
        "delivery":"queue",
        "resume":false
    });
    let (status, _) = send(
        &app,
        Method::POST,
        path,
        Some(json!({"id":"msg_work_text_unleased","text":"hello","resume":false})),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let (status, _) = send(&app, Method::POST, path, Some(prompt.clone())).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(pending(&app, "ses_work_prompt").await.is_empty());

    let grant = grants.grant(&work).unwrap();
    let (status, admitted) = send(&app, Method::POST, path, Some(prompt.clone())).await;
    assert_eq!(status, StatusCode::OK, "{admitted}");
    assert_eq!(
        admitted["data"]["payload"]["files"][0]["source"]["type"],
        "uri"
    );
    assert_eq!(
        admitted["data"]["payload"]["skills"][0]["text"],
        "PROJECT_SKILL_MARKER\n"
    );
    let items = pending(&app, "ses_work_prompt").await;
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["payload"]["parts"][1]["type"], "text");
    assert!(items[0]["payload"]["parts"][1]["text"]
        .as_str()
        .unwrap()
        .contains("host approved note"));

    let (status, replayed) = send(&app, Method::POST, path, Some(prompt)).await;
    assert_eq!(status, StatusCode::OK, "{replayed}");
    assert_eq!(replayed["data"]["id"], admitted["data"]["id"]);
    assert_eq!(pending(&app, "ses_work_prompt").await.len(), 1);

    drop(grant);
    let (status, _) = send(
        &app,
        Method::POST,
        path,
        Some(json!({
            "id":"msg_after_revoke","text":"read","files":[{"uri":local}],"resume":false
        })),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(pending(&app, "ses_work_prompt").await.len(), 1);
}

#[tokio::test]
async fn core_media_capabilities_and_invalid_bytes_fail_before_admission() {
    let temp = tempfile::tempdir().unwrap();
    let (app, _grants, _, _) = fixture(temp.path());
    let (status, _) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_chat_text/model",
        Some(json!({"id":"fixture-text","providerID":"linden"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let image = format!(
        "data:image/png;base64,{}",
        base64::engine::general_purpose::STANDARD.encode([137, 80, 78, 71, 13, 10, 26, 10])
    );
    let (status, _) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_chat_text/prompt",
        Some(json!({
            "id":"msg_text_image","text":"inspect",
            "files":[{"uri":image,"name":"fixture.png"}],"resume":false
        })),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let (status, _) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_chat_prompt/prompt",
        Some(json!({
            "id":"msg_invalid_image","text":"inspect",
            "files":[{"uri":"data:image/png;base64,Zm9yZ2Vk","name":"fixture.png"}],
            "resume":false
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(pending(&app, "ses_chat_text").await.is_empty());
    assert!(pending(&app, "ses_chat_prompt").await.is_empty());
}

#[tokio::test]
async fn core_prompt_without_model_rejects_files_even_when_only_queuing() {
    let temp = tempfile::tempdir().unwrap();
    let chat = temp.path().join("chat");
    std::fs::create_dir(&chat).unwrap();
    let mut store = SessionStore::in_memory().unwrap();
    create_core(
        &mut store,
        "ses_no_model_prompt",
        CoreSessionMode::Chat,
        &chat,
    );
    let app = router(
        ServerState::new(store, "fixture-only".into(), "http://127.0.0.1:0".into()).unwrap(),
    );
    let image = format!(
        "data:image/png;base64,{}",
        base64::engine::general_purpose::STANDARD.encode([137, 80, 78, 71, 13, 10, 26, 10])
    );
    let (status, _) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_no_model_prompt/prompt",
        Some(json!({
            "id":"msg_no_model_media","text":"inspect",
            "files":[{"uri":image,"name":"fixture.png"}],
            "resume":false
        })),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(pending(&app, "ses_no_model_prompt").await.is_empty());

    let (status, _) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_no_model_prompt/prompt",
        Some(json!({"id":"msg_no_model_text","text":"hello","resume":false})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(pending(&app, "ses_no_model_prompt").await.len(), 1);
}

#[tokio::test]
async fn raw_user_inbox_rejects_text_over_prompt_non_media_budget() {
    let temp = tempfile::tempdir().unwrap();
    let (app, _grants, _, _) = fixture(temp.path());
    let (status, _) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_chat_prompt/inbox",
        Some(json!({
            "id":"msg_large_raw","kind":"user",
            "payload":{"text":"x".repeat(2_000_001)}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(pending(&app, "ses_chat_prompt").await.is_empty());
}
