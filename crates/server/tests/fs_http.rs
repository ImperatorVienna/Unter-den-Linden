// Work folders, files, Git, terminals and moves are coding features.
#![cfg(feature = "coding")]
use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::Router;
use base64::Engine;
use linden_server::{router, PreSessionWorkGrant, PreSessionWorkGrants, ServerState};
use linden_session_store::{CreateSession, SessionStore, SessionWorkspace};
use serde_json::json;
use serde_json::Value;
use tempfile::TempDir;
use tower::ServiceExt;

fn endpoint(directory: &str, query: &str, kind: Option<&str>, limit: Option<&str>) -> String {
    let mut params = url::form_urlencoded::Serializer::new(String::new());
    params.append_pair("location[directory]", directory);
    params.append_pair("query", query);
    if let Some(kind) = kind {
        params.append_pair("type", kind);
    }
    if let Some(limit) = limit {
        params.append_pair("limit", limit);
    }
    format!("/api/linden/fs/find?{}", params.finish())
}

async fn get(app: &Router, path: &str) -> (StatusCode, Value) {
    let credential = base64::engine::general_purpose::STANDARD.encode("linden:fixture-only");
    let request = Request::builder()
        .method(Method::GET)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Basic {credential}"))
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 128 * 1024).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn create_session(store: &mut SessionStore, id: &str, directory: &std::path::Path) {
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
                    folders: vec![directory.to_str().unwrap().into()],
                    ..SessionWorkspace::default()
                },
                &json!([]),
            )),
        )
        .unwrap();
}

fn fixture() -> (TempDir, Router, PreSessionWorkGrant) {
    let temp = tempfile::tempdir().unwrap();
    std::fs::create_dir(temp.path().join("src")).unwrap();
    std::fs::write(temp.path().join("src/apple.rs"), "apple").unwrap();
    std::fs::write(temp.path().join("src/maple.rs"), "maple").unwrap();
    std::fs::write(temp.path().join("notes.txt"), "notes").unwrap();
    std::fs::write(temp.path().join(".hidden"), "hidden").unwrap();
    let mut store = SessionStore::in_memory().unwrap();
    create_session(&mut store, "ses_work", temp.path());
    let root = temp.path().to_path_buf();
    let leases = PreSessionWorkGrants::default();
    let grant = leases.grant(temp.path()).unwrap();
    let app = router(
        ServerState::new(store, "fixture-only".into(), "http://127.0.0.1:0".into())
            .unwrap()
            .with_pre_session_work_grants(leases)
            .with_prompt_attachment_roots(move |session| {
                if session.directory == root.to_string_lossy() {
                    vec![root.clone()]
                } else {
                    Vec::new()
                }
            }),
    );
    (temp, app, grant)
}

#[tokio::test]
async fn fs_find_returns_bounded_location_scoped_entries() {
    let (temp, app, _grant) = fixture();
    let directory = temp.path().to_str().unwrap();
    let (status, result) = get(&app, &endpoint(directory, "ap", Some("file"), Some("20"))).await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(result["location"]["directory"], directory);
    assert_eq!(result["data"][0]["path"], "src/apple.rs");
    assert_eq!(result["data"][0]["type"], "file");
    assert_eq!(result["data"][1]["path"], "src/maple.rs");
    let (status, result) = get(&app, &endpoint(directory, "src", Some("directory"), None)).await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(result["data"].as_array().unwrap().len(), 1);
    assert_eq!(result["data"][0]["path"], "src/");
    let (status, result) = get(&app, &endpoint(directory, "", None, Some("2"))).await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert_eq!(result["data"].as_array().unwrap().len(), 2);
    assert!(!result["data"].to_string().contains(".hidden"));
}

#[cfg(unix)]
#[tokio::test]
async fn fs_find_does_not_follow_symlinks_outside_location() {
    use std::os::unix::fs::symlink;
    let (temp, app, _grant) = fixture();
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(outside.path().join("private.txt"), "private").unwrap();
    symlink(outside.path(), temp.path().join("linked")).unwrap();
    let (status, result) = get(
        &app,
        &endpoint(temp.path().to_str().unwrap(), "private", None, None),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{result}");
    assert!(result["data"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn fs_find_rejects_invalid_type_and_limits() {
    let (temp, app, _grant) = fixture();
    let directory = temp.path().to_str().unwrap();
    for path in [
        endpoint(directory, "", Some("other"), None),
        endpoint(directory, "", None, Some("0")),
        endpoint(directory, "", None, Some("201")),
        endpoint(directory, &"q".repeat(513), None, None),
    ] {
        let (status, _) = get(&app, &path).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");
    }
}

#[tokio::test]
async fn fs_find_rejects_ungranted_location() {
    let (_work, app, _grant) = fixture();
    let private = tempfile::tempdir().unwrap();
    std::fs::write(
        private.path().join("private.txt"),
        "synthetic-private-marker",
    )
    .unwrap();
    let (status, result) = get(
        &app,
        &endpoint(private.path().to_str().unwrap(), "private", None, None),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{result}");
    assert!(!result.to_string().contains("synthetic-private-marker"));
}

#[tokio::test]
async fn fs_find_rejects_chat_location_and_missing_location() {
    let work = tempfile::tempdir().unwrap();
    let chat = tempfile::tempdir().unwrap();
    std::fs::write(
        chat.path().join("chat-private.txt"),
        "synthetic-chat-marker",
    )
    .unwrap();
    let mut store = SessionStore::in_memory().unwrap();
    create_session(&mut store, "ses_work", work.path());
    create_session(&mut store, "ses_chat", chat.path());
    let work_root = work.path().to_path_buf();
    let app = router(
        ServerState::new(store, "fixture-only".into(), "http://127.0.0.1:0".into())
            .unwrap()
            .with_prompt_attachment_roots(move |session| {
                if session.directory == work_root.to_string_lossy() {
                    vec![work_root.clone()]
                } else {
                    Vec::new()
                }
            }),
    );
    let (status, result) = get(
        &app,
        &endpoint(chat.path().to_str().unwrap(), "chat-private", None, None),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{result}");
    assert!(!result.to_string().contains("synthetic-chat-marker"));
    let (status, _) = get(&app, "/api/linden/fs/find?query=chat-private").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}
