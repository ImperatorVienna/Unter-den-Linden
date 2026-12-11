// Files, Git and terminals on the new API: only a current host lease on the
// folder or a parent opens them. Work folders are a coding feature.
#![cfg(all(unix, feature = "coding"))]

use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::Router;
use base64::Engine;
use linden_server::{router, PreSessionWorkGrants, ServerState};
use linden_session_store::SessionStore;
use serde_json::{json, Value};
use std::path::Path;
use std::process::Command;
use tower::ServiceExt;

const ENV: &str = r#"{"PATH":"/usr/bin:/bin","HOME":"/tmp","SHELL":"/bin/sh"}"#;

fn git(directory: &Path, args: &[&str]) {
    let output = Command::new("git")
        .current_dir(directory)
        .env("LC_ALL", "C")
        .args([
            "-c",
            "user.name=Linden",
            "-c",
            "user.email=linden@example.invalid",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(output.status.success(), "git {args:?}");
}

async fn send(
    app: &Router,
    method: Method,
    path: &str,
    body: Option<Value>,
) -> (StatusCode, Vec<u8>) {
    let credential = base64::engine::general_purpose::STANDARD.encode("linden:fixture-only");
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Basic {credential}"));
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
    (
        status,
        to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap()
            .to_vec(),
    )
}

async fn json_of(
    app: &Router,
    method: Method,
    path: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let (status, bytes) = send(app, method, path, body).await;
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn at(path: &str, directory: &Path, extra: &[(&str, &str)]) -> String {
    let mut query = url::form_urlencoded::Serializer::new(String::new());
    query.append_pair("directory", directory.to_str().unwrap());
    for (key, value) in extra {
        query.append_pair(key, value);
    }
    format!("{path}?{}", query.finish())
}

/// Every folder route, as (method, path) for `work`.
fn folder_routes(work: &Path) -> Vec<String> {
    vec![
        at("/api/linden/location", work, &[]),
        at("/api/linden/fs/list", work, &[]),
        at("/api/linden/fs/find", work, &[("query", "note")]),
        at("/api/linden/fs/read/note.txt", work, &[]),
        at("/api/linden/git", work, &[]),
        at("/api/linden/git/status", work, &[]),
        at("/api/linden/git/diff", work, &[("mode", "working")]),
        at("/api/linden/git/branch", work, &[]),
        at("/api/linden/git/base", work, &[]),
        at("/api/linden/terminal", work, &[]),
    ]
}

#[tokio::test]
async fn only_a_current_host_lease_opens_files_git_and_terminals() {
    let temp = tempfile::tempdir().unwrap();
    let work = temp.path().canonicalize().unwrap().join("work");
    std::fs::create_dir(&work).unwrap();
    git(&work, &["init", "-q", "-b", "main"]);
    std::fs::write(work.join("note.txt"), "first\n").unwrap();
    std::fs::create_dir(work.join("sub")).unwrap();
    std::fs::write(work.join("sub/inner.txt"), "inner\n").unwrap();
    git(&work, &["add", "."]);
    git(&work, &["commit", "-q", "-m", "initial"]);
    std::fs::write(work.join("note.txt"), "changed\n").unwrap();
    let grants = PreSessionWorkGrants::default();
    let app = router(
        ServerState::new(
            SessionStore::open(temp.path().join("sessions.sqlite")).unwrap(),
            "fixture-only".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap()
        .with_pre_session_work_grants(grants.clone())
        .with_terminal_registry(ENV)
        .unwrap(),
    );

    // No lease: nothing opens.
    for path in folder_routes(&work) {
        let (status, _) = send(&app, Method::GET, &path, None).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{path}");
    }

    let lease = grants.grant(&work).unwrap();
    for path in folder_routes(&work) {
        let (status, body) = send(&app, Method::GET, &path, None).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "{path}: {}",
            String::from_utf8_lossy(&body)
        );
    }
    let (_, read) = send(
        &app,
        Method::GET,
        &at("/api/linden/fs/read/note.txt", &work, &[]),
        None,
    )
    .await;
    assert_eq!(read, b"changed\n");
    // A folder inside the leased one opens through the parent's lease.
    let sub = work.join("sub");
    let (status, listed) = json_of(
        &app,
        Method::GET,
        &at("/api/linden/fs/list", &sub, &[]),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["data"], json!([{"path":"inner.txt","type":"file"}]));
    let (_, status_list) = json_of(
        &app,
        Method::GET,
        &at("/api/linden/git/status", &work, &[]),
        None,
    )
    .await;
    assert!(
        status_list["data"].to_string().contains("note.txt"),
        "{status_list}"
    );
    // A terminal lives on the lease that opened it.
    let (status, created) = json_of(
        &app,
        Method::POST,
        &at("/api/linden/terminal", &work, &[]),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let terminal = created["data"]["id"].as_str().unwrap().to_owned();
    let (_, listed) = json_of(
        &app,
        Method::GET,
        &at("/api/linden/terminal", &work, &[]),
        None,
    )
    .await;
    assert_eq!(listed["data"][0]["id"], terminal.as_str());
    // A terminal opens only on the leased folder itself.
    let (status, _) = send(
        &app,
        Method::POST,
        &at("/api/linden/terminal", &sub, &[]),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);

    // Revoked: nothing opens, and a new lease on the same folder does not
    // bring back the old terminal.
    drop(lease);
    for path in folder_routes(&work) {
        let (status, _) = send(&app, Method::GET, &path, None).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{path}");
    }
    let _renewed = grants.grant(&work).unwrap();
    let terminal_path = at(&format!("/api/linden/terminal/{terminal}"), &work, &[]);
    let (status, _) = send(&app, Method::GET, &terminal_path, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = send(
        &app,
        Method::GET,
        &at("/api/linden/fs/list", &work, &[]),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
}
