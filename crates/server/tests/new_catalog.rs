//! Engine-wide routes of the new API: skills per conversation, MCP status,
//! agents and the other catalogs, and browser sockets that connect with a
//! ticket instead of Basic auth.
#![cfg_attr(not(feature = "coding"), allow(dead_code, unused_imports))]

use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::Router;
use base64::Engine;
use linden_server::{router, PreSessionWorkGrants, ServerState};
use linden_session_store::SessionStore;
use serde_json::{json, Value};
use std::path::Path;
use tower::ServiceExt;

async fn send(
    app: &Router,
    method: Method,
    path: &str,
    body: Option<Value>,
    authenticated: bool,
) -> (StatusCode, Value) {
    let mut request = Request::builder().method(method).uri(path);
    if authenticated {
        let credential = base64::engine::general_purpose::STANDARD.encode("linden:fixture-only");
        request = request.header(header::AUTHORIZATION, format!("Basic {credential}"));
    }
    let payload = match body {
        Some(body) => {
            request = request.header(header::CONTENT_TYPE, "application/json");
            Body::from(body.to_string())
        }
        None => Body::empty(),
    };
    let response = app
        .clone()
        .oneshot(request.body(payload).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn write_skill(base: &Path, name: &str) {
    let directory = base.join(name);
    std::fs::create_dir_all(&directory).unwrap();
    std::fs::write(
        directory.join("SKILL.md"),
        format!("---\nname: {name}\ndescription: fixture\n---\nUse {name}."),
    )
    .unwrap();
}

fn ids(listed: &Value) -> Vec<String> {
    let mut ids = listed["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|skill| skill["id"].as_str().unwrap().to_owned())
        .collect::<Vec<_>>();
    ids.sort();
    ids
}

// Working folders are a coding feature.
#[cfg(feature = "coding")]
#[tokio::test]
async fn a_conversation_sees_the_skills_of_every_leased_folder() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let (account, alpha, beta, chat) = (
        root.join("account"),
        root.join("alpha"),
        root.join("beta"),
        root.join("chat"),
    );
    for directory in [&account, &alpha, &beta, &chat] {
        std::fs::create_dir_all(directory).unwrap();
    }
    write_skill(&account, "global-skill");
    write_skill(&alpha.join(".linden/skills"), "alpha-skill");
    write_skill(&beta.join(".linden/skills"), "beta-skill");
    let grants = PreSessionWorkGrants::default();
    let app = router(
        ServerState::new(
            SessionStore::open(root.join("sessions.sqlite")).unwrap(),
            "fixture-only".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap()
        .with_pre_session_work_grants(grants.clone())
        .with_skill_catalog(
            account.clone(),
            root.join("config"),
            root.clone(),
            chat.clone(),
        )
        .unwrap(),
    );
    for body in [
        json!({"id":"ses_folders","folders":[alpha.to_string_lossy(), beta.to_string_lossy()]}),
        json!({"id":"ses_chat","location":{"directory":chat.to_string_lossy()}}),
    ] {
        let (status, created) =
            send(&app, Method::POST, "/api/linden/session", Some(body), true).await;
        assert_eq!(status, StatusCode::OK, "{created}");
    }
    let path = "/api/linden/session/ses_folders/skill";
    let (_, listed) = send(&app, Method::GET, path, None, true).await;
    assert_eq!(ids(&listed), ["global-skill"], "no lease, no folder skills");
    let _alpha_lease = grants.grant(&alpha).unwrap();
    let beta_lease = grants.grant(&beta).unwrap();
    let (status, listed) = send(&app, Method::GET, path, None, true).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(ids(&listed), ["alpha-skill", "beta-skill", "global-skill"]);
    let (_, global) = send(&app, Method::GET, "/api/linden/skill", None, true).await;
    assert_eq!(ids(&global), ["global-skill"]);
    let (_, chat_skills) = send(
        &app,
        Method::GET,
        "/api/linden/session/ses_chat/skill",
        None,
        true,
    )
    .await;
    assert_eq!(ids(&chat_skills), ["global-skill"]);

    // A skill from the second folder activates like any other.
    let (status, body) = send(
        &app,
        Method::POST,
        path,
        Some(json!({"id":"beta-skill","resume":false})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    let (_, history) = send(
        &app,
        Method::GET,
        "/api/linden/session/ses_folders/message",
        None,
        true,
    )
    .await;
    let last = history["data"].as_array().unwrap().last().unwrap().clone();
    assert_eq!(last["kind"], "skill");
    assert_eq!(last["body"]["skill"], "beta-skill");

    // Once the host releases a folder its skills are gone.
    drop(beta_lease);
    let (_, listed) = send(&app, Method::GET, path, None, true).await;
    assert_eq!(ids(&listed), ["alpha-skill", "global-skill"]);
    let (status, _) = send(
        &app,
        Method::POST,
        path,
        Some(json!({"id":"beta-skill","resume":false})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_chat/skill",
        Some(json!({"id":"alpha-skill","resume":false})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn native_catalogs_require_auth_and_mcp_is_host_managed() {
    let temp = tempfile::tempdir().unwrap();
    let app = router(
        ServerState::new(
            SessionStore::open(temp.path().join("sessions.sqlite")).unwrap(),
            "fixture-only".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap(),
    );
    for (path, expected) in [
        ("/api/linden/agent", StatusCode::SERVICE_UNAVAILABLE),
        ("/api/linden/config", StatusCode::SERVICE_UNAVAILABLE),
        ("/api/linden/model", StatusCode::OK),
        ("/api/linden/info", StatusCode::OK),
        ("/api/linden/form", StatusCode::OK),
    ] {
        let (status, _) = send(&app, Method::GET, path, None, true).await;
        assert_eq!(status, expected, "{path}");
        let (status, _) = send(&app, Method::GET, path, None, false).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{path}");
    }
    // A conversation's questions read the same on the new path.
    let (status, created) = send(
        &app,
        Method::POST,
        "/api/linden/session",
        Some(json!({"id":"ses_forms","location":{"directory":temp.path().to_string_lossy()}})),
        true,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let before = send(
        &app,
        Method::GET,
        "/api/linden/session/ses_forms/form",
        None,
        true,
    )
    .await;
    let after = send(
        &app,
        Method::GET,
        "/api/linden/session/ses_forms/form",
        None,
        true,
    )
    .await;
    assert_eq!(before.0, StatusCode::OK, "{}", before.1);
    assert_eq!(before, after);
    // Without the host's private MCP store there is nothing to list.
    let mut query = url::form_urlencoded::Serializer::new(String::new());
    query.append_pair("location[directory]", &temp.path().to_string_lossy());
    let (status, _) = send(
        &app,
        Method::GET,
        &format!("/api/linden/mcp?{}", query.finish()),
        None,
        true,
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let (status, _) = send(&app, Method::GET, "/api/linden/skill", None, true).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn browser_sockets_with_a_ticket_skip_basic_auth_on_the_new_paths() {
    let temp = tempfile::tempdir().unwrap();
    let app = router(
        ServerState::new(
            SessionStore::open(temp.path().join("sessions.sqlite")).unwrap(),
            "fixture-only".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap(),
    );
    let directory = temp.path().to_string_lossy().into_owned();
    let mut query = url::form_urlencoded::Serializer::new(String::new());
    query.append_pair("directory", &directory);
    query.append_pair("ticket", "not-a-real-ticket");
    let query = query.finish();
    // Reaching the handler means the middleware let the ticket through; the
    // handler itself then refuses the bogus ticket or the missing upgrade.
    for path in [
        format!("/api/linden/client-mcp?{query}&name=linden-browser"),
        format!("/api/linden/terminal/pty_x/connect?{query}"),
    ] {
        let (status, _) = send(&app, Method::GET, &path, None, false).await;
        assert_ne!(status, StatusCode::UNAUTHORIZED, "{path}");
    }
    // Without a ticket, or on another path, Basic auth is still required.
    for path in [
        format!("/api/linden/terminal/pty_x/connect?directory={directory}"),
        format!("/api/linden/terminal/pty_x/other?{query}"),
        format!("/api/linden/terminal/a/b/connect?{query}"),
    ] {
        let (status, _) = send(&app, Method::GET, &path, None, false).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{path}");
    }
}
