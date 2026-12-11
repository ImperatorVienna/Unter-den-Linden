#![cfg(unix)]

use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use base64::Engine;
use linden_server::{router, PreSessionWorkGrants, ServerState};
use linden_session_store::{CreateSession, SessionStore, SessionWorkspace};
use serde_json::{json, Value};
use std::path::Path;
use tower::ServiceExt;

fn request(method: Method, path: &str, body: Option<Value>) -> Request<Body> {
    let credentials = base64::engine::general_purpose::STANDARD.encode("linden:fixture-only");
    Request::builder()
        .method(method)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Basic {credentials}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            body.map(|value| value.to_string()).unwrap_or_default(),
        ))
        .unwrap()
}

async fn send(app: &axum::Router, request: Request<Body>) -> (StatusCode, Value) {
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, body)
}

fn write_skill(root: &Path, name: &str, marker: &str) {
    let directory = root.join(name);
    std::fs::create_dir_all(&directory).unwrap();
    std::fs::write(
        directory.join("SKILL.md"),
        format!("---\nname: {name}\n---\n{marker}\n"),
    )
    .unwrap();
}

fn names(body: &Value) -> Vec<String> {
    body["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|skill| skill["name"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn core_skill_list_and_activation_follow_host_folder_lease() {
    let temporary = tempfile::tempdir().unwrap();
    let project = temporary.path().join("project");
    let startup = temporary.path().join("startup");
    let chat = temporary.path().join("chat");
    let account = temporary.path().join("account/skills");
    for directory in [&project, &startup, &chat, &account] {
        std::fs::create_dir_all(directory).unwrap();
    }
    write_skill(
        &project.join(".linden/skills"),
        "project-only",
        "PROJECT_MARKER",
    );
    write_skill(&account, "account-only", "ACCOUNT_MARKER");
    write_skill(&startup.join(".linden/skills"), "cwd-only", "CWD_MARKER");
    let outside_skill = temporary.path().join("outside/escaped");
    write_skill(
        &temporary.path().join("outside"),
        "escaped",
        "OUTSIDE_MARKER",
    );
    std::os::unix::fs::symlink(&outside_skill, project.join(".linden/skills/escaped")).unwrap();

    let mut store = SessionStore::in_memory().unwrap();
    for (id, directory, folders) in [
        (
            "ses_skill_work",
            &project,
            vec![project.to_str().unwrap().to_owned()],
        ),
        ("ses_skill_chat", &chat, Vec::new()),
    ] {
        store
            .create_core_session(
                CreateSession {
                    id: id.into(),
                    parent_id: None,
                    directory: Some(directory.to_str().unwrap().into()),
                    title: None,
                    permissions: None,
                    metadata: None,
                    now_ms: 1,
                },
                Some((
                    &SessionWorkspace {
                        folders,
                        ..Default::default()
                    },
                    &json!([]),
                )),
            )
            .unwrap();
    }
    let grants = PreSessionWorkGrants::default();
    let app = router(
        ServerState::new(store, "fixture-only".into(), "http://127.0.0.1:0".into())
            .unwrap()
            .with_pre_session_work_grants(grants.clone())
            .with_skill_catalog(account, temporary.path().join("config"), startup, chat)
            .unwrap(),
    );
    let list = |session: &str| format!("/api/linden/session/{session}/skill");
    let activate = |session: &str, skill: &str| {
        request(
            Method::POST,
            &list(session),
            Some(json!({"id":skill,"resume":false})),
        )
    };

    let (status, unleased) = send(&app, request(Method::GET, &list("ses_skill_work"), None)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(names(&unleased), ["account-only"]);
    assert_eq!(
        send(&app, activate("ses_skill_work", "project-only"))
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    let (status, global) = send(&app, request(Method::GET, "/api/linden/skill", None)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(names(&global), ["account-only"]);

    let lease = grants.grant(&project).unwrap();
    let (status, leased) = send(&app, request(Method::GET, &list("ses_skill_work"), None)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(names(&leased), ["account-only", "project-only"]);
    assert_eq!(
        send(&app, activate("ses_skill_work", "project-only"))
            .await
            .0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        send(&app, activate("ses_skill_work", "escaped")).await.0,
        StatusCode::NOT_FOUND
    );
    let (status, chat_skills) =
        send(&app, request(Method::GET, &list("ses_skill_chat"), None)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(names(&chat_skills), ["account-only"]);
    assert_eq!(
        send(&app, activate("ses_skill_chat", "project-only"))
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    drop(lease);

    let (status, revoked) = send(&app, request(Method::GET, &list("ses_skill_work"), None)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(names(&revoked), ["account-only"]);
    assert_eq!(
        send(&app, activate("ses_skill_work", "project-only"))
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        send(&app, activate("ses_skill_work", "account-only"))
            .await
            .0,
        StatusCode::NO_CONTENT
    );
}
