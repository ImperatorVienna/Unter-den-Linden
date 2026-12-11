// Work folders, files, Git, terminals and moves are coding features.
#![cfg(feature = "coding")]
use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::Router;
use base64::Engine;
use linden_server::{router, ServerState};
use linden_session_store::{AdmitInbox, CreateSession, Delivery, InboxKind, SessionStore};
use serde_json::{json, Value};
use std::path::Path;
use tower::ServiceExt;

fn make_app(path: &Path) -> Router {
    router(
        ServerState::new(
            SessionStore::open(path).unwrap(),
            "move-password".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap(),
    )
}

async fn send(
    app: &Router,
    method: Method,
    path: &str,
    body: Option<Value>,
    authenticated: bool,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(path);
    if authenticated {
        let credential = base64::engine::general_purpose::STANDARD.encode("linden:move-password");
        builder = builder.header(header::AUTHORIZATION, format!("Basic {credential}"));
    }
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

fn create(store: &mut SessionStore, id: &str, source: &Path, parent: Option<&str>) {
    let workspace = linden_session_store::SessionWorkspace::default();
    let rules = json!([{"action":"read","effect":"ask"}]);
    store
        .create_core_session(
            CreateSession {
                id: id.into(),
                parent_id: parent.map(str::to_owned),
                directory: Some(source.to_str().unwrap().into()),
                title: Some("Keep".into()),
                permissions: None,
                metadata: Some(json!({"tag":"keep"})),
                now_ms: 1,
            },
            parent.is_none().then_some((&workspace, &rules)),
        )
        .unwrap();
}

fn folders(target: &std::path::Path) -> Value {
    let target = target.canonicalize().unwrap();
    json!({"folders":[target.to_str().unwrap()],"current":target.to_str().unwrap()})
}

// A core conversation moves only by changing its working folders; the raw
// inbox move control and a separate move route do not exist for it.
#[tokio::test]
async fn core_conversation_moves_with_its_folders_and_gains_no_file_authority() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("source");
    let target = temp.path().join("target");
    std::fs::create_dir(&source).unwrap();
    std::fs::create_dir(&target).unwrap();
    std::fs::write(target.join("secret.txt"), "must remain private").unwrap();
    let database = temp.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&database).unwrap();
    create(&mut store, "ses_move", &source, None);
    create(&mut store, "ses_move_child", &source, Some("ses_move"));
    store
        .switch_core_model_when_idle("ses_move", "fixture-model", 2)
        .unwrap();
    drop(store);
    let app = make_app(&database);
    let raw_move = json!({
        "id":"msg_raw_move", "kind":"move",
        "payload":{"location":{"directory":target.to_str().unwrap()}},
        "delivery":"steer"
    });
    let (status, response) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_move/inbox",
        Some(raw_move),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{response}");
    let (status, _) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_move/move",
        Some(json!({"location":{"directory":target.to_str().unwrap()}})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let endpoint = "/api/linden/session/ses_move/workspace";
    let (status, _) = send(&app, Method::PUT, endpoint, Some(folders(&target)), false).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    for invalid in [
        json!({"folders":["relative"],"current":"relative"}),
        json!({"folders":[temp.path().join("missing")],"current":temp.path().join("missing")}),
        json!({"folders":[target.join("secret.txt")],"current":target.join("secret.txt")}),
    ] {
        let (status, response) = send(&app, Method::PUT, endpoint, Some(invalid), true).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{response}");
    }
    let (status, settings) = send(&app, Method::PUT, endpoint, Some(folders(&target)), true).await;
    assert_eq!(status, StatusCode::OK, "{settings}");
    let canonical = target.canonicalize().unwrap();
    for id in ["ses_move", "ses_move_child"] {
        let (status, moved) = send(
            &app,
            Method::GET,
            &format!("/api/linden/session/{id}"),
            None,
            true,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{moved}");
        assert_eq!(
            moved["data"]["directory"],
            canonical.to_str().unwrap(),
            "{id}"
        );
        assert_eq!(moved["data"]["mode"], "work", "{id}");
        assert_eq!(moved["data"]["title"], "Keep");
        assert_eq!(moved["data"]["metadata"], json!({"tag":"keep"}));
    }

    // A saved location and Basic password cannot replace a host work-root lease.
    let mut query = url::form_urlencoded::Serializer::new(String::new());
    query.append_pair("location[directory]", target.to_str().unwrap());
    let path = format!("/api/linden/fs/read/secret.txt?{}", query.finish());
    let (status, denied) = send(&app, Method::GET, &path, None, true).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{denied}");
    assert!(!denied.to_string().contains("must remain private"));
    drop(app);

    let app = make_app(&database);
    let (status, reread) = send(
        &app,
        Method::GET,
        "/api/linden/session/ses_move",
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{reread}");
    assert_eq!(reread["data"]["directory"], canonical.to_str().unwrap());
    let store = SessionStore::open(&database).unwrap();
    assert_eq!(
        store.core_model_id("ses_move").unwrap().as_deref(),
        Some("fixture-model")
    );
}

#[tokio::test]
async fn busy_core_conversation_keeps_its_folders_and_location() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("source");
    let target = temp.path().join("target");
    std::fs::create_dir(&source).unwrap();
    std::fs::create_dir(&target).unwrap();
    let database = temp.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&database).unwrap();
    create(&mut store, "ses_pending", &source, None);
    create(&mut store, "ses_tool", &source, None);
    store
        .begin_tool_attempt("ses_tool", "call_started", None)
        .unwrap();
    store
        .admit_inbox(AdmitInbox {
            id: "msg_pending".into(),
            session_id: "ses_pending".into(),
            kind: InboxKind::User,
            payload: json!({"text":"wait"}),
            delivery: Delivery::Steer,
            now_ms: 2,
        })
        .unwrap();
    drop(store);
    let app = make_app(&database);
    // Without a model runtime a busy conversation cannot queue the move.
    for (id, expected) in [
        ("ses_pending", StatusCode::CONFLICT),
        ("ses_tool", StatusCode::SERVICE_UNAVAILABLE),
        ("ses_absent", StatusCode::NOT_FOUND),
    ] {
        let (status, response) = send(
            &app,
            Method::PUT,
            &format!("/api/linden/session/{id}/workspace"),
            Some(folders(&target)),
            true,
        )
        .await;
        assert_eq!(status, expected, "{id}: {response}");
    }
    let store = SessionStore::open(&database).unwrap();
    for id in ["ses_pending", "ses_tool"] {
        let session = store.get_session(id).unwrap().unwrap();
        assert_eq!(session.directory, source.to_str().unwrap(), "{id}");
        assert_eq!(
            session.mode,
            linden_session_store::SessionMode::Chat,
            "{id}"
        );
        assert!(store
            .session_workspace(id)
            .unwrap()
            .is_some_and(|workspace| workspace.folders.is_empty()));
    }
}
