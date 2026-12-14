use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::Router;
use base64::Engine;
use linden_server::{router, ServerState};
use linden_session_store::{
    CreateSession, ExecutionEnd, NewMessage, SessionStore, SessionWorkspace,
};
use serde_json::{json, Value};
use std::path::Path;
use tower::ServiceExt;

fn make_app(path: &Path) -> Router {
    router(
        ServerState::new(
            SessionStore::open(path).unwrap(),
            "lifecycle-password".into(),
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
    let mut request = Request::builder().method(method).uri(path);
    if authenticated {
        let credential =
            base64::engine::general_purpose::STANDARD.encode("linden:lifecycle-password");
        request = request.header(header::AUTHORIZATION, format!("Basic {credential}"));
    }
    let payload = if let Some(body) = body {
        request = request.header(header::CONTENT_TYPE, "application/json");
        Body::from(body.to_string())
    } else {
        Body::empty()
    };
    let response = app
        .clone()
        .oneshot(request.body(payload).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    let data = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, data)
}

#[tokio::test]
async fn modern_patch_archive_and_delete_are_authenticated_and_durable() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let app = make_app(&database);
    let path = "/api/linden/session/ses_new";
    let (status, rejected) = send(
        &app,
        Method::POST,
        "/api/linden/session",
        Some(
            json!({"id":"ses_folders_and_location","folders":[temp.path().to_string_lossy()],"location":{"directory":temp.path().to_string_lossy()}}),
        ),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{rejected}");
    let (status, created) = send(
        &app,
        Method::POST,
        "/api/linden/session",
        Some(json!({
            "id":"ses_new",
            "title":"original",
            "location":{"directory":temp.path().to_string_lossy()}
        })),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    assert_eq!(created["data"]["mode"], "chat");
    assert!(created["data"]["archived_at_ms"].is_null());

    let (status, _) = send(
        &app,
        Method::PATCH,
        path,
        Some(json!({"title":"denied"})),
        false,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _) = send(
        &app,
        Method::PATCH,
        path,
        Some(json!({"permissions":[]})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = send(
        &app,
        Method::PATCH,
        path,
        Some(json!({"metadata":[]})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, patched) = send(
        &app,
        Method::PATCH,
        path,
        Some(json!({"title":"reviewed","metadata":{"kind":"test"},"archived":true})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{patched}");
    assert_eq!(patched["data"]["title"], "reviewed");
    assert_eq!(patched["data"]["metadata"], json!({"kind":"test"}));
    assert!(patched["data"]["archived_at_ms"].as_i64().is_some());
    let (status, blocked) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_new/inbox",
        Some(json!({"id":"msg_archived","kind":"user","payload":{"text":"blocked"}})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{blocked}");
    let (_, listing) = send(&app, Method::GET, "/api/linden/session", None, true).await;
    let row = listing["data"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["id"] == "ses_new")
        .unwrap();
    assert_eq!(row["archived_at_ms"], patched["data"]["archived_at_ms"]);
    drop(app);

    let app = make_app(&database);
    let (_, reread) = send(&app, Method::GET, path, None, true).await;
    assert_eq!(reread["data"]["title"], "reviewed");
    assert_eq!(
        reread["data"]["archived_at_ms"],
        patched["data"]["archived_at_ms"]
    );
    let (status, _) = send(
        &app,
        Method::PATCH,
        path,
        Some(json!({"archived":false})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send(
        &app,
        Method::POST,
        "/api/linden/session",
        Some(json!({"id":"ses_child","parentId":"ses_new"})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, child) = send(
        &app,
        Method::GET,
        "/api/linden/session/ses_child",
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(child["data"]["mode"], "chat");
    let (status, conflict) = send(
        &app,
        Method::POST,
        "/api/linden/session",
        Some(json!({"id":"ses_conflicting_child","parentId":"ses_new","folders":["/tmp"]})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{conflict}");
    let (status, _) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_new/inbox",
        Some(json!({"id":"msg_pending","kind":"user","payload":{"text":"pending"}})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    // Deleting a conversation that is not running removes its subagents and waiting input with it.
    let (status, _) = send(&app, Method::DELETE, path, None, true).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    for gone in [path, "/api/linden/session/ses_child"] {
        let (status, _) = send(&app, Method::GET, gone, None, true).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{gone}");
    }
}

// Working folders are a coding feature.
#[cfg(feature = "coding")]
#[tokio::test]
async fn mode_follows_the_working_folders() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let chat = temp.path().join("chat");
    let work = temp.path().join("work");
    std::fs::create_dir(&chat).unwrap();
    std::fs::create_dir(&work).unwrap();
    let work = work.canonicalize().unwrap();
    let app = make_app(&database);
    let (status, created) = send(
        &app,
        Method::POST,
        "/api/linden/session",
        Some(json!({"id":"ses_grows","location":{"directory":chat.to_string_lossy()}})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    assert_eq!(created["data"]["mode"], "chat");
    let (status, child) = send(
        &app,
        Method::POST,
        "/api/linden/session",
        Some(json!({"id":"ses_grows_child","parentId":"ses_grows"})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{child}");
    assert_eq!(child["data"]["mode"], "chat");
    // Giving the conversation a folder makes it and its subagent work there.
    let (status, settings) = send(
        &app,
        Method::PUT,
        "/api/linden/session/ses_grows/workspace",
        Some(json!({"folders":[work.to_string_lossy()],"current":work.to_string_lossy()})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{settings}");
    for id in ["ses_grows", "ses_grows_child"] {
        let (_, session) = send(
            &app,
            Method::GET,
            &format!("/api/linden/session/{id}"),
            None,
            true,
        )
        .await;
        assert_eq!(session["data"]["mode"], "work", "{session}");
    }
    let (_, root) = send(
        &app,
        Method::GET,
        "/api/linden/session/ses_grows",
        None,
        true,
    )
    .await;
    assert_eq!(root["data"]["directory"], work.to_string_lossy().as_ref());
    // A conversation created with folders works in the first one.
    let (status, working) = send(
        &app,
        Method::POST,
        "/api/linden/session",
        Some(json!({"id":"ses_starts_working","folders":[work.to_string_lossy()]})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{working}");
    assert_eq!(working["data"]["mode"], "work");
    assert_eq!(
        working["data"]["directory"],
        work.to_string_lossy().as_ref()
    );
    let (status, _) = send(
        &app,
        Method::POST,
        "/api/linden/session",
        Some(json!({"id":"ses_child_folders","parentId":"ses_grows","folders":[]})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn viewing_is_recorded_and_shown_with_the_last_outcome() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let app = make_app(&database);
    let (status, created) = send(
        &app,
        Method::POST,
        "/api/linden/session",
        Some(json!({"id":"ses_seen","location":{"directory":temp.path().to_string_lossy()}})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    // A conversation without folders always runs the chat agent.
    assert_eq!(created["data"]["agent"], "chat");
    for field in ["idle_outcome", "idle_at_ms", "viewed_at_ms"] {
        assert_eq!(created["data"][field], Value::Null, "{field}");
    }
    let path = "/api/linden/session/ses_seen";
    let (status, _) = send(
        &app,
        Method::PATCH,
        path,
        Some(json!({"viewed":false})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, viewed) = send(
        &app,
        Method::PATCH,
        path,
        Some(json!({"viewed":true})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{viewed}");
    assert!(viewed["data"]["viewed_at_ms"].is_i64(), "{viewed}");
    let (_, listed) = send(&app, Method::GET, "/api/linden/session", None, true).await;
    assert_eq!(
        listed["data"][0]["viewed_at_ms"],
        viewed["data"]["viewed_at_ms"]
    );
}

fn core_session(store: &mut SessionStore, id: &str, parent: Option<&str>, directory: &Path) {
    store
        .create_core_session(
            CreateSession {
                id: id.into(),
                parent_id: parent.map(Into::into),
                directory: parent.is_none().then(|| directory.to_str().unwrap().into()),
                title: None,
                permissions: None,
                metadata: None,
                now_ms: 1,
            },
            parent
                .is_none()
                .then_some((&SessionWorkspace::default(), &json!([]))),
        )
        .unwrap();
}

#[tokio::test]
async fn a_running_conversation_or_subagent_keeps_its_whole_tree_from_deletion() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&database).unwrap();
    core_session(&mut store, "ses_root", None, temp.path());
    core_session(&mut store, "ses_sub", Some("ses_root"), temp.path());
    let app = make_app(&database);
    let path = "/api/linden/session/ses_root";

    for running in ["ses_root", "ses_sub"] {
        store.claim_execution(running, 2).unwrap();
        let (status, body) = send(&app, Method::DELETE, path, None, true).await;
        assert_eq!(status, StatusCode::CONFLICT, "{running}: {body}");
        for kept in [path, "/api/linden/session/ses_sub"] {
            let (status, _) = send(&app, Method::GET, kept, None, true).await;
            assert_eq!(status, StatusCode::OK, "{running}: {kept}");
        }
        store
            .end_execution(running, ExecutionEnd::Completed)
            .unwrap();
    }
    let (status, _) = send(&app, Method::DELETE, path, None, true).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn message_reads_keep_what_only_the_provider_can_use_private() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&database).unwrap();
    core_session(&mut store, "ses_read", None, temp.path());
    for (id, kind, body) in [
        (
            "msg_u",
            "user",
            json!({"id":"msg_u","type":"user","text":"hi","files":[],"agents":[],"skills":[],
                "time":{"created":2},"metadata":{"lindenText":"hi"}}),
        ),
        (
            "msg_a",
            "assistant",
            json!({"executor":{"version":1,"model_id":"fixture-model","provider_id":"linden",
                    "reasoning_binding":"b".repeat(64)},
                "parts":[
                    {"type":"reasoning","id":"r-0","text":"thinking",
                     "continuation":{"type":"responses","item":{"encrypted_content":"OPAQUE"}}},
                    {"type":"redacted_thinking","id":"x-0","data":"OPAQUE"},
                    {"type":"provider_block","id":"p-0","block":{"data":"OPAQUE"}},
                    {"type":"text","id":"text-0","text":"hello"}],
                "finish_reason":"stop","usage":null,"cost":0.0,"time":{"completed":3}}),
        ),
    ] {
        store
            .record_message(
                NewMessage {
                    id: id.into(),
                    session_id: "ses_read".into(),
                    kind: kind.into(),
                    body,
                    created_at_ms: 2,
                },
                2,
            )
            .unwrap();
    }
    let app = make_app(&database);

    let (status, listed) = send(
        &app,
        Method::GET,
        "/api/linden/session/ses_read/message",
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    let (status, single) = send(
        &app,
        Method::GET,
        "/api/linden/session/ses_read/message/msg_a",
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{single}");
    for step in [&listed["data"][1], &single["data"]] {
        assert!(!step.to_string().contains("OPAQUE"), "{step}");
        assert!(step["body"]["executor"].get("reasoning_binding").is_none());
        let parts = &step["body"]["parts"];
        assert_eq!(parts.as_array().unwrap().len(), 2, "{parts}");
        assert_eq!(parts[0]["text"], "thinking");
        assert_eq!(parts[1]["text"], "hello");
    }
    assert_eq!(listed["data"][0]["body"]["text"], "hi");
    // The provider's data stays in the store for the next request.
    let stored = SessionStore::open(&database)
        .unwrap()
        .messages("ses_read")
        .unwrap();
    assert!(stored[1].body.to_string().contains("OPAQUE"));
    let (status, _) = send(
        &app,
        Method::GET,
        "/api/linden/session/ses_missing/message",
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}
