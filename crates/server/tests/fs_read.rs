// Work folders, files, Git, terminals and moves are coding features.
#![cfg(feature = "coding")]
use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::Router;
use base64::Engine;
use linden_server::{router, PreSessionWorkGrant, PreSessionWorkGrants, ServerState};
use linden_session_store::SessionStore;
use std::path::{Path, PathBuf};
use tempfile::TempDir;
use tower::ServiceExt;

struct Fixture {
    _temp: TempDir,
    app: Router,
    directory: PathBuf,
    extra: PathBuf,
    chat: PathBuf,
    work_grant: Option<PreSessionWorkGrant>,
    extra_grant: Option<PreSessionWorkGrant>,
}

fn fixture() -> Fixture {
    let temp = tempfile::tempdir().unwrap();
    let directory = temp.path().join("work");
    let extra = temp.path().join("extra");
    let chat = temp.path().join("chat");
    std::fs::create_dir(&directory).unwrap();
    std::fs::create_dir(&extra).unwrap();
    std::fs::create_dir(&chat).unwrap();
    std::fs::write(directory.join("notes.txt"), b"abcdef").unwrap();
    std::fs::write(extra.join("second.txt"), b"second").unwrap();
    std::fs::write(chat.join("chat.txt"), b"private").unwrap();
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
        chat,
        work_grant: Some(work_grant),
        extra_grant: Some(extra_grant),
    }
}

fn endpoint(directory: &Path, path: &str) -> String {
    let mut params = url::form_urlencoded::Serializer::new(String::new());
    params.append_pair("location[directory]", directory.to_str().unwrap());
    format!("/api/linden/fs/read/{path}?{}", params.finish())
}

async fn get(
    app: &Router,
    path: &str,
    extra_headers: &[(&str, &str)],
) -> (StatusCode, axum::http::HeaderMap, Vec<u8>) {
    let credential = base64::engine::general_purpose::STANDARD.encode("linden:fixture-only");
    let mut request = Request::builder()
        .method(Method::GET)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Basic {credential}"));
    for (name, value) in extra_headers {
        request = request.header(*name, *value);
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = to_bytes(response.into_body(), 21 * 1024 * 1024)
        .await
        .unwrap()
        .to_vec();
    (status, headers, bytes)
}

#[tokio::test]
async fn read_requires_a_trusted_work_root_and_returns_binary_conditional_ranges() {
    let fixture = fixture();
    let path = endpoint(&fixture.directory, "notes.txt");
    let (status, headers, bytes) = get(&fixture.app, &path, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bytes, b"abcdef");
    assert_eq!(headers[header::ACCEPT_RANGES], "bytes");
    let etag = headers[header::ETAG].to_str().unwrap();
    let last_modified = headers[header::LAST_MODIFIED].to_str().unwrap();
    let (status, _, bytes) =
        get(&fixture.app, &path, &[("if-modified-since", last_modified)]).await;
    assert_eq!(status, StatusCode::NOT_MODIFIED);
    assert!(bytes.is_empty());

    let (status, headers, bytes) = get(&fixture.app, &path, &[("range", "bytes=2-4")]).await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(headers[header::CONTENT_RANGE], "bytes 2-4/6");
    assert_eq!(bytes, b"cde");
    let (status, _, bytes) = get(&fixture.app, &path, &[("range", "bytes=-2")]).await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(bytes, b"ef");
    let (status, headers, bytes) = get(&fixture.app, &path, &[("range", "bytes=99-")]).await;
    assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(headers[header::CONTENT_RANGE], "bytes */6");
    assert!(bytes.is_empty());
    let (status, _, bytes) = get(&fixture.app, &path, &[("range", "bytes=0-1,3-4")]).await;
    assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE);
    assert!(bytes.is_empty());
    let (status, _, bytes) = get(&fixture.app, &path, &[("if-none-match", etag)]).await;
    assert_eq!(status, StatusCode::NOT_MODIFIED);
    assert!(bytes.is_empty());
    let (status, _, bytes) = get(
        &fixture.app,
        &path,
        &[("if-range", "\"not-current\""), ("range", "bytes=0-1")],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bytes, b"abcdef");

    // A same-size rewrite must not be treated as unchanged merely because
    // the caller presents the previous Last-Modified value.
    std::fs::write(fixture.directory.join("notes.txt"), b"uvwxyz").unwrap();
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(fixture.directory.join("notes.txt"))
        .unwrap();
    let old = httpdate::parse_http_date(last_modified).unwrap();
    file.set_times(std::fs::FileTimes::new().set_modified(old + std::time::Duration::from_secs(2)))
        .unwrap();
    let (status, _, bytes) =
        get(&fixture.app, &path, &[("if-modified-since", last_modified)]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bytes, b"uvwxyz");
}

#[tokio::test]
async fn extra_root_revocation_and_chat_fail_closed() {
    let mut fixture = fixture();
    let path = endpoint(&fixture.extra, "second.txt");
    let (status, _, bytes) = get(&fixture.app, &path, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bytes, b"second");
    fixture.extra_grant.take();
    let (status, _, _) = get(&fixture.app, &path, &[]).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);

    let chat = endpoint(&fixture.chat, "chat.txt");
    let (status, _, _) = get(&fixture.app, &chat, &[]).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);

    fixture.work_grant.take();
    let old = endpoint(&fixture.directory, "notes.txt");
    let (status, _, _) = get(&fixture.app, &old, &[]).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
}

#[cfg(unix)]
#[tokio::test]
async fn traversal_and_symlink_paths_do_not_escape_pinned_root() {
    use std::os::unix::fs::symlink;
    let fixture = fixture();
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(outside.path().join("private.txt"), b"secret").unwrap();
    symlink(outside.path(), fixture.directory.join("link")).unwrap();
    for path in [
        endpoint(&fixture.directory, "link/private.txt"),
        endpoint(&fixture.directory, "../extra/second.txt"),
        endpoint(&fixture.directory, "%2e%2e/extra/second.txt"),
    ] {
        let (status, _, bytes) = get(&fixture.app, &path, &[]).await;
        assert_ne!(status, StatusCode::OK, "{path}");
        assert!(!bytes.windows(6).any(|window| window == b"secret"));
    }
    let oversized = fixture.directory.join("oversized.bin");
    std::fs::File::create(&oversized)
        .unwrap()
        .set_len(20 * 1024 * 1024 + 1)
        .unwrap();
    let (status, _, _) = get(
        &fixture.app,
        &endpoint(&fixture.directory, "oversized.bin"),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let path = endpoint(&fixture.directory, "notes.txt");
    let path_without_location = path.split('?').next().unwrap();
    let (status, _, _) = get(&fixture.app, path_without_location, &[]).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}
