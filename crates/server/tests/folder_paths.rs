// Paths on the new folder routes: a lease opens its folder and what is
// inside it, never a link out, a parent or a sibling. Work folders are a
// coding feature.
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

fn committed(work: &Path) {
    std::fs::create_dir_all(work).unwrap();
    git(work, &["init", "-q", "-b", "main"]);
    std::fs::write(work.join("note.txt"), "first\n").unwrap();
    git(work, &["add", "."]);
    git(work, &["commit", "-q", "-m", "initial"]);
}

fn app(temp: &Path, grants: &PreSessionWorkGrants) -> Router {
    router(
        ServerState::new(
            SessionStore::open(temp.join("sessions.sqlite")).unwrap(),
            "fixture-only".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap()
        .with_pre_session_work_grants(grants.clone())
        .with_terminal_registry(ENV)
        .unwrap(),
    )
}

#[tokio::test]
async fn paths_inside_a_leased_folder_never_reach_outside_it() {
    use std::os::unix::fs::symlink;
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let work = root.join("work");
    committed(&work);
    // A sibling whose name starts with the leased folder's name.
    let sibling = root.join("work-other");
    std::fs::create_dir(&sibling).unwrap();
    std::fs::write(sibling.join("secret.txt"), "secret").unwrap();
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(outside.path().join("private.txt"), "secret").unwrap();
    symlink(outside.path(), work.join("link")).unwrap();
    let grants = PreSessionWorkGrants::default();
    let app = app(&root, &grants);
    let _lease = grants.grant(&work).unwrap();

    // Reading: a link out, `..` and an escaped `..` stay closed.
    for file in [
        "link/private.txt",
        "../work-other/secret.txt",
        "%2e%2e/work-other/secret.txt",
    ] {
        let path = at(&format!("/api/linden/fs/read/{file}"), &work, &[]);
        let (status, bytes) = send(&app, Method::GET, &path, None).await;
        assert_ne!(status, StatusCode::OK, "{path}");
        assert!(
            !bytes.windows(6).any(|window| window == b"secret"),
            "{path}"
        );
    }
    // The sibling folder is not opened by the lease on `work`.
    for path in [
        at("/api/linden/fs/list", &sibling, &[]),
        at("/api/linden/fs/read/secret.txt", &sibling, &[]),
        at("/api/linden/git", &sibling, &[]),
        at("/api/linden/terminal", &sibling, &[]),
    ] {
        let (status, _) = send(&app, Method::GET, &path, None).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{path}");
    }
    // A file too large to read is refused, not cut short.
    std::fs::File::create(work.join("oversized.bin"))
        .unwrap()
        .set_len(20 * 1024 * 1024 + 1)
        .unwrap();
    let (status, _) = send(
        &app,
        Method::GET,
        &at("/api/linden/fs/read/oversized.bin", &work, &[]),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let (status, _) = send(&app, Method::GET, "/api/linden/fs/read/note.txt", None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Listing: `..` is malformed, a link out and another folder stay closed.
    let (status, _) = send(
        &app,
        Method::GET,
        &at("/api/linden/fs/list", &work, &[("path", "../work-other")]),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    for inner in ["link", sibling.to_str().unwrap()] {
        let (status, _) = send(
            &app,
            Method::GET,
            &at("/api/linden/fs/list", &work, &[("path", inner)]),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{inner}");
    }

    // Finding does not follow the link out.
    let (status, found) = json_of(
        &app,
        Method::GET,
        &at("/api/linden/fs/find", &work, &[("query", "private")]),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{found}");
    assert_eq!(found["data"], json!([]));
}

#[tokio::test]
async fn malformed_and_oversized_folder_queries_are_refused() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let work = root.join("work");
    committed(&work);
    let many = work.join("many");
    std::fs::create_dir(&many).unwrap();
    for index in 0..4097 {
        std::fs::write(many.join(format!("item-{index:04}")), b"").unwrap();
    }
    let grants = PreSessionWorkGrants::default();
    let app = app(&root, &grants);
    let _lease = grants.grant(&work).unwrap();

    let long = "q".repeat(513);
    for extra in [
        vec![("query", ""), ("type", "other")],
        vec![("query", ""), ("limit", "0")],
        vec![("query", ""), ("limit", "201")],
        vec![("query", long.as_str())],
    ] {
        let path = at("/api/linden/fs/find", &work, &extra);
        let (status, _) = send(&app, Method::GET, &path, None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");
    }
    // A directory over the listing budget is refused, not partly listed.
    let (status, _) = send(
        &app,
        Method::GET,
        &at("/api/linden/fs/list", &work, &[("path", "many")]),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    // Review options that would reach Git as flags or ranges are refused.
    for extra in [
        vec![("mode", "other")],
        vec![("mode", "branch"), ("context", "10001")],
        vec![("mode", "branch"), ("base", "--help")],
        vec![("mode", "branch"), ("base", "main~1")],
    ] {
        let path = at("/api/linden/git/diff", &work, &extra);
        let (status, body) = send(&app, Method::GET, &path, None).await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "{path}: {}",
            String::from_utf8_lossy(&body)
        );
    }
}
