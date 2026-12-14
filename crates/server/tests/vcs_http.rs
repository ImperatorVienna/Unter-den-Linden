// Work folders, files, Git, terminals and moves are coding features.
#![cfg(feature = "coding")]
use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::Router;
use base64::Engine;
use linden_server::{router, PreSessionWorkGrant, PreSessionWorkGrants, ServerState};
use linden_session_store::{CreateSession, SessionStore, SessionWorkspace};
use serde_json::{json, Value};
use sha1::{Digest, Sha1};
use std::ops::Deref;
use std::path::Path;
use std::process::Command;
use tower::ServiceExt;

fn git(directory: &Path, args: &[&str]) -> String {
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
    assert!(
        output.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

fn committed_repository(root: &Path) -> String {
    std::fs::create_dir(root).unwrap();
    git(root, &["init", "-q", "-b", "main"]);
    std::fs::write(root.join("note.txt"), "first\n").unwrap();
    git(root, &["add", "note.txt"]);
    git(root, &["commit", "-q", "-m", "initial"]);
    git(root, &["rev-parse", "HEAD"])
}

struct TestApp {
    app: Router,
    _grant: PreSessionWorkGrant,
}

impl Deref for TestApp {
    type Target = Router;

    fn deref(&self) -> &Self::Target {
        &self.app
    }
}

fn app_with_work_root(root: &Path) -> TestApp {
    let mut store = SessionStore::in_memory().unwrap();
    store
        .create_core_session(
            CreateSession {
                id: "ses_work".into(),
                parent_id: None,
                directory: Some(root.to_str().unwrap().into()),
                title: None,
                permissions: None,
                metadata: None,
                now_ms: 1,
            },
            Some((
                &SessionWorkspace {
                    folders: vec![root.to_str().unwrap().into()],
                    ..SessionWorkspace::default()
                },
                &json!([]),
            )),
        )
        .unwrap();
    let trusted = root.to_path_buf();
    let grants = PreSessionWorkGrants::default();
    let grant = grants.grant(root).unwrap();
    let app = router(
        ServerState::new(
            store,
            "vcs-test-password".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap()
        .with_pre_session_work_grants(grants)
        .with_prompt_attachment_roots(move |_| vec![trusted.clone()]),
    );
    TestApp { app, _grant: grant }
}

fn app_without_work_root() -> Router {
    router(
        ServerState::new(
            SessionStore::in_memory().unwrap(),
            "vcs-test-password".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap(),
    )
}

fn location(directory: &Path) -> String {
    let mut query = url::form_urlencoded::Serializer::new(String::new());
    query.append_pair("location[directory]", directory.to_str().unwrap());
    format!("/api/linden/location?{}", query.finish())
}

fn vcs(directory: &Path, suffix: &str, params: &[(&str, &str)]) -> String {
    let mut query = url::form_urlencoded::Serializer::new(String::new());
    query.append_pair("location[directory]", directory.to_str().unwrap());
    for (key, value) in params {
        query.append_pair(key, value);
    }
    format!("/api/linden/git{suffix}?{}", query.finish())
}

async fn request(
    app: &Router,
    method: Method,
    path: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let credential = base64::engine::general_purpose::STANDARD.encode("linden:vcs-test-password");
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Basic {credential}"));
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
    let bytes = to_bytes(response.into_body(), 12 * 1024 * 1024)
        .await
        .unwrap();
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, body)
}

async fn get(app: &Router, path: &str) -> (StatusCode, Value) {
    request(app, Method::GET, path, None).await
}

#[tokio::test]
async fn ordinary_repository_restores_location_status_branch_and_diff() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("source");
    let first = committed_repository(&root);
    let app = app_with_work_root(&root);
    let (status, info) = get(&app, &location(&root)).await;
    assert_eq!(status, StatusCode::OK, "{info}");
    assert_eq!(info["project"]["id"], first);
    assert_eq!(info["project"]["directory"], root.to_str().unwrap());
    let (status, info) = get(&app, &vcs(&root, "", &[])).await;
    assert_eq!(status, StatusCode::OK, "{info}");
    assert_eq!(info["data"]["provider"], "git");
    assert_eq!(info["data"]["branch"]["current"], "main");

    git(&root, &["switch", "-q", "-c", "feature"]);
    std::fs::write(root.join("note.txt"), "first\nsecond\n").unwrap();
    git(&root, &["commit", "-q", "-am", "feature"]);
    std::fs::write(root.join("note.txt"), "first\nsecond\nthird\n").unwrap();
    let (status, branches) = get(
        &app,
        &vcs(&root, "/branch", &[("search", "FEAT"), ("limit", "1")]),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{branches}");
    assert_eq!(branches["data"], json!(["feature"]));
    let (status, files) = get(&app, &vcs(&root, "/status", &[])).await;
    assert_eq!(status, StatusCode::OK, "{files}");
    assert_eq!(files["data"][0]["file"], "note.txt");
    let (status, working) = get(&app, &vcs(&root, "/diff", &[("mode", "working")])).await;
    assert_eq!(status, StatusCode::OK, "{working}");
    assert_eq!(working["data"][0]["file"], "note.txt");
    assert!(working["data"][0]["patch"]
        .as_str()
        .unwrap()
        .contains("+third"));
    let (status, committed) = get(
        &app,
        &vcs(&root, "/diff", &[("mode", "committed"), ("base", "main")]),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{committed}");
    assert!(committed["data"][0]["patch"]
        .as_str()
        .unwrap()
        .contains("+second"));
}

#[tokio::test]
async fn subdirectory_is_a_work_folder_in_its_parent_git_project() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("source");
    let first = committed_repository(&root);
    let docs = root.join("docs");
    std::fs::create_dir(&docs).unwrap();
    let app = app_with_work_root(&docs);
    let (status, info) = get(&app, &location(&docs)).await;
    assert_eq!(status, StatusCode::OK, "{info}");
    assert_eq!(info["project"]["id"], first);
    assert_eq!(info["project"]["directory"], root.to_str().unwrap());
    std::fs::write(docs.join("new.md"), "hello\n").unwrap();
    let (status, files) = get(&app, &vcs(&docs, "/status", &[])).await;
    assert_eq!(status, StatusCode::OK, "{files}");
    assert_eq!(files["data"][0]["file"], "docs/new.md");
    let (status, branch) = get(&app, &vcs(&docs, "", &[])).await;
    assert_eq!(status, StatusCode::OK, "{branch}");
    assert_eq!(branch["data"]["branch"]["current"], "main");
}

#[tokio::test]
async fn plain_folder_has_stable_project_id_and_empty_vcs() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("plain");
    std::fs::create_dir(&root).unwrap();
    let app = app_with_work_root(&root);
    let (status, info) = get(&app, &location(&root)).await;
    assert_eq!(status, StatusCode::OK, "{info}");
    assert_eq!(
        info["project"]["id"],
        format!(
            "{:x}",
            Sha1::digest(format!("directory:{}", root.display()).as_bytes())
        )
    );
    assert_eq!(info["project"]["directory"], root.to_str().unwrap());
    for path in [
        vcs(&root, "/status", &[]),
        vcs(&root, "/branch", &[]),
        vcs(&root, "/diff", &[("mode", "working")]),
    ] {
        let (status, body) = get(&app, &path).await;
        assert_eq!(status, StatusCode::OK, "{path}: {body}");
        assert_eq!(body["data"], json!([]));
    }
}

#[tokio::test]
async fn vcs_requires_a_live_host_workspace_grant() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("source");
    committed_repository(&source);
    let no_grant = app_without_work_root();
    for path in [
        location(&source),
        vcs(&source, "", &[]),
        vcs(&source, "/status", &[]),
    ] {
        assert_eq!(
            get(&no_grant, &path).await.0,
            StatusCode::SERVICE_UNAVAILABLE
        );
    }
    let grants = PreSessionWorkGrants::default();
    let app = router(
        ServerState::new(
            SessionStore::in_memory().unwrap(),
            "vcs-test-password".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap()
        .with_pre_session_work_grants(grants.clone()),
    );
    assert_eq!(
        get(&app, &location(&source)).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    let guard = grants.grant(&source).unwrap();
    assert_eq!(get(&app, &location(&source)).await.0, StatusCode::OK);
    drop(guard);
    assert_eq!(
        get(&app, &location(&source)).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
}

#[tokio::test]
async fn invalid_review_queries_are_rejected() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("source");
    committed_repository(&source);
    let app = app_with_work_root(&source);
    for params in [
        vec![("mode", "other")],
        vec![("mode", "branch"), ("context", "10001")],
        vec![("mode", "branch"), ("base", "--help")],
        vec![("mode", "branch"), ("base", "main~1")],
    ] {
        let (status, body) = get(&app, &vcs(&source, "/diff", &params)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    }
}
