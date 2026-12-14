// Work folders, files, Git, terminals and moves are coding features.
#![cfg(feature = "coding")]
use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::Router;
use base64::Engine;
use linden_server::{router, PreSessionWorkGrant, PreSessionWorkGrants, ServerState};
use linden_session_store::SessionStore;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use tempfile::TempDir;
use tower::ServiceExt;

struct Fixture {
    _temp: TempDir,
    app: Router,
    directory: PathBuf,
    extra: PathBuf,
    sibling: PathBuf,
    chat: PathBuf,
    work_grant: Option<PreSessionWorkGrant>,
    extra_grant: Option<PreSessionWorkGrant>,
}

fn fixture() -> Fixture {
    let temp = tempfile::tempdir().unwrap();
    let directory = temp.path().join("work");
    let extra = temp.path().join("extra");
    let sibling = temp.path().join("sibling");
    let chat = temp.path().join("chat");
    for path in [&directory, &extra, &sibling, &chat] {
        std::fs::create_dir(path).unwrap();
    }
    std::fs::create_dir(directory.join("folder")).unwrap();
    std::fs::write(directory.join("notes.txt"), b"abc").unwrap();
    std::fs::write(extra.join("second.txt"), b"second").unwrap();
    std::fs::write(sibling.join("not-granted.txt"), b"secret").unwrap();
    std::fs::write(chat.join("chat.txt"), b"private").unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(&sibling, directory.join("linked")).unwrap();
    let leases = PreSessionWorkGrants::default();
    let work_grant = leases.grant(&directory).unwrap();
    let extra_grant = leases.grant(&extra).unwrap();
    let state = ServerState::new(
        SessionStore::in_memory().unwrap(),
        "fixture-only".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_pre_session_work_grants(leases);
    Fixture {
        _temp: temp,
        app: router(state),
        directory,
        extra,
        sibling,
        chat,
        work_grant: Some(work_grant),
        extra_grant: Some(extra_grant),
    }
}

fn endpoint(directory: &Path, path: Option<&str>) -> String {
    let mut params = url::form_urlencoded::Serializer::new(String::new());
    params.append_pair("location[directory]", directory.to_str().unwrap());
    if let Some(path) = path {
        params.append_pair("path", path);
    }
    format!("/api/linden/fs/list?{}", params.finish())
}

async fn get(app: &Router, path: &str) -> (StatusCode, Value) {
    let credential = base64::engine::general_purpose::STANDARD.encode("linden:fixture-only");
    let response = app
        .clone()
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
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

#[tokio::test]
async fn lists_only_direct_children_of_authorized_work_and_extra_roots() {
    let fixture = fixture();
    let (status, value) = get(&fixture.app, &endpoint(&fixture.directory, None)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["location"], json!({"directory": fixture.directory}));
    assert_eq!(
        value["data"],
        json!([
            {"path": "folder", "type": "directory"},
            {"path": "notes.txt", "type": "file"}
        ])
    );
    let (status, value) = get(&fixture.app, &endpoint(&fixture.extra, None)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["data"], json!([{"path":"second.txt","type":"file"}]));
    let (status, value) = get(&fixture.app, &endpoint(&fixture.directory, Some("folder"))).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value["data"], json!([]));
}

#[tokio::test]
async fn rejects_ungranted_parent_sibling_chat_symlink_and_revoked_root() {
    let mut fixture = fixture();
    let (status, _) = get(
        &fixture.app,
        &endpoint(&fixture.directory, Some(fixture.sibling.to_str().unwrap())),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let (status, _) = get(
        &fixture.app,
        &endpoint(&fixture.directory, Some("../extra")),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = get(&fixture.app, &endpoint(&fixture.chat, None)).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    #[cfg(unix)]
    {
        let (status, _) = get(&fixture.app, &endpoint(&fixture.directory, Some("linked"))).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    }
    fixture.extra_grant.take();
    let (status, _) = get(&fixture.app, &endpoint(&fixture.extra, None)).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    fixture.work_grant.take();
    let (status, _) = get(&fixture.app, &endpoint(&fixture.directory, None)).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn refuses_over_budget_directory_instead_of_returning_partial_success() {
    let fixture = fixture();
    let many = fixture.directory.join("many");
    std::fs::create_dir(&many).unwrap();
    for index in 0..4097 {
        std::fs::write(many.join(format!("item-{index:04}")), b"").unwrap();
    }
    let (status, _) = get(&fixture.app, &endpoint(&fixture.directory, Some("many"))).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
}
