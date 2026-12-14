//! Local-only recovery fixture: no provider request or real account is used.

use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use base64::Engine;
use linden_model_adapter::ModelSettings;
use linden_protocol::TextProtocol;
use linden_server::{router, ModelRuntimeConfig, ServerState};
use linden_session_store::{CreateSession, ExclusiveDatabaseOwner, SessionStore};
use serde_json::{json, Value};
use std::{collections::BTreeMap, io, path::Path};
use tokio::sync::oneshot;
use tower::ServiceExt;

const SESSION: &str = "ses_missing_model_claim";
const OLD_MODEL: &str = "fixture-removed";
const NEW_MODEL: &str = "fixture-replacement";

fn seed_claim(path: &Path) {
    let mut owner = ExclusiveDatabaseOwner::open(path).unwrap();
    let owner_id = owner.register_new_run_owner().unwrap();
    let store = owner.store_mut();
    store
        .create_core_session(
            CreateSession {
                id: SESSION.into(),
                parent_id: None,
                directory: Some(path.parent().unwrap().to_string_lossy().into_owned()),
                title: None,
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
        .switch_core_model_when_idle(SESSION, OLD_MODEL, 2)
        .unwrap();
    store
        .accept_run_with_core_model_selection(
            SESSION,
            "run_old",
            &owner_id,
            3,
            Some(OLD_MODEL),
            None,
        )
        .unwrap();
    store.claim_execution(SESSION, 4).unwrap();
}

fn with_model(state: ServerState) -> ServerState {
    let config = ModelRuntimeConfig::new(
        "http://127.0.0.1:1",
        "fixture-only",
        ModelSettings {
            protocol: TextProtocol::ChatCompletions,
            model_id: NEW_MODEL.into(),
            system: Vec::new(),
            tools: Vec::new(),
            max_output_tokens: Some(64),
        },
    )
    .unwrap();
    state
        .with_model_catalog(NEW_MODEL, BTreeMap::from([(NEW_MODEL.into(), config)]))
        .unwrap()
}

async fn send(
    app: &axum::Router,
    method: Method,
    path: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let credential = base64::engine::general_purpose::STANDARD.encode("linden:test-password");
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Basic {credential}"));
    if body.is_some() {
        request = request.header(header::CONTENT_TYPE, "application/json");
    }
    let response = app
        .clone()
        .oneshot(
            request
                .body(Body::from(
                    body.map(|value| value.to_string()).unwrap_or_default(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 128 * 1024).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

#[tokio::test]
async fn only_cli_owned_state_can_abandon_exact_missing_model_run() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("sessions.sqlite");
    seed_claim(&database);
    let recovery_path = format!("/api/linden/session/{SESSION}/model/recovery");
    let model_path = format!("/api/linden/session/{SESSION}/model");

    let ordinary = router(with_model(
        ServerState::new(
            SessionStore::open(&database).unwrap(),
            "test-password".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap(),
    ));
    assert_eq!(
        send(&ordinary, Method::GET, &recovery_path, None).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        send(
            &ordinary,
            Method::POST,
            &model_path,
            Some(json!({"id": NEW_MODEL, "providerID": "linden"}))
        )
        .await
        .0,
        StatusCode::CONFLICT
    );
    drop(ordinary);

    let owner = ExclusiveDatabaseOwner::open(&database).unwrap();
    let state = with_model(
        ServerState::new_with_exclusive_database_owner(
            owner,
            "test-password".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap(),
    );
    let app = router(state);
    let (status, candidate) = send(&app, Method::GET, &recovery_path, None).await;
    assert_eq!(status, StatusCode::OK, "{candidate}");
    assert_eq!(candidate["data"]["modelID"], OLD_MODEL);
    assert_eq!(candidate["data"]["runID"], "run_old");
    let token = candidate["data"].clone();
    let mut stale_token = token.clone();
    stale_token["claimedAtMs"] = json!(5);
    assert_eq!(
        send(&app, Method::POST, &recovery_path, Some(stale_token))
            .await
            .0,
        StatusCode::CONFLICT
    );
    let (status, abandoned) = send(&app, Method::POST, &recovery_path, Some(token.clone())).await;
    assert_eq!(status, StatusCode::OK, "{abandoned}");
    assert_eq!(abandoned["data"]["failureCode"], "internal");
    assert_eq!(
        SessionStore::open(&database)
            .unwrap()
            .core_model_id(SESSION)
            .unwrap()
            .as_deref(),
        Some(OLD_MODEL)
    );
    assert_eq!(
        send(&app, Method::POST, &recovery_path, Some(token))
            .await
            .0,
        StatusCode::CONFLICT
    );
    assert_eq!(
        send(
            &app,
            Method::POST,
            &model_path,
            Some(json!({"id": NEW_MODEL, "providerID": "linden"}))
        )
        .await
        .0,
        StatusCode::OK
    );
    let store = SessionStore::open(&database).unwrap();
    assert_eq!(
        store.run(SESSION, "run_old").unwrap().unwrap().status,
        "failed"
    );
    assert_eq!(
        store.core_model_id(SESSION).unwrap().as_deref(),
        Some(format!(r#"{{"id":"{NEW_MODEL}","providerID":"linden"}}"#).as_str())
    );
    assert!(!store.has_execution_claim(SESSION).unwrap());
}

#[tokio::test]
async fn state_clone_and_spawned_task_keep_lock_until_last_worker_exits() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let owner = ExclusiveDatabaseOwner::open(&database).unwrap();
    let state = ServerState::new_with_exclusive_database_owner(
        owner,
        "test-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap();
    let clone = state.clone();
    drop(state);
    assert_eq!(
        ExclusiveDatabaseOwner::open(&database)
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::WouldBlock
    );
    let (started_tx, started_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel();
    let task = tokio::spawn(async move {
        let _worker_state = clone;
        started_tx.send(()).unwrap();
        release_rx.await.unwrap();
    });
    started_rx.await.unwrap();
    assert_eq!(
        ExclusiveDatabaseOwner::open(&database)
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::WouldBlock
    );
    release_tx.send(()).unwrap();
    task.await.unwrap();
    let _new_owner = ExclusiveDatabaseOwner::open(&database).unwrap();
}
