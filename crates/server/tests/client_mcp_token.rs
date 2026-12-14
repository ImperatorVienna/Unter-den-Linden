//! Synthetic localhost checks for the old browser client-MCP ticket contract.

use axum::http::{header, StatusCode};
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use linden_server::{router, ServerState};
use linden_session_store::SessionStore;
use reqwest::Url;
use serde_json::Value;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const PASSWORD: &str = "fixture-password";

fn url(base: &str, path: &str, directory: &std::path::Path, name: &str) -> Url {
    let mut url = Url::parse(&format!("{base}{path}")).unwrap();
    url.query_pairs_mut()
        .append_pair("location[directory]", directory.to_str().unwrap())
        .append_pair("name", name);
    url
}

async fn websocket_status(url: &Url, basic: bool, origin: Option<&str>) -> StatusCode {
    let authority = format!("{}:{}", url.host_str().unwrap(), url.port().unwrap());
    let mut stream = TcpStream::connect(&authority).await.unwrap();
    let auth = if basic {
        format!(
            "Authorization: Basic {}\r\n",
            STANDARD.encode(format!("linden:{PASSWORD}"))
        )
    } else {
        String::new()
    };
    let origin = origin
        .map(|value| format!("Origin: {value}\r\n"))
        .unwrap_or_default();
    stream
        .write_all(
            format!(
                "GET {}?{} HTTP/1.1\r\nHost: {authority}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n{auth}{origin}\r\n",
                url.path(),
                url.query().unwrap()
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        head.push(stream.read_u8().await.unwrap());
        assert!(head.len() < 8192);
    }
    let head = String::from_utf8(head).unwrap();
    StatusCode::from_u16(head.split_whitespace().nth(1).unwrap().parse().unwrap()).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn token_requires_basic_preflight_header_and_allowed_origin() {
    let tmp = TempDir::new().unwrap();
    let directory = tmp.path().join("work");
    std::fs::create_dir(&directory).unwrap();
    let state = ServerState::new(
        SessionStore::open(tmp.path().join("db.sqlite")).unwrap(),
        PASSWORD.into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_client_mcp(None);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router(state)).await.unwrap() });
    let client = reqwest::Client::new();
    let token_url = url(
        &base,
        "/api/linden/client-mcp/token",
        &directory,
        "linden_browser",
    );

    assert_eq!(
        client
            .post(token_url.clone())
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        client
            .post(token_url.clone())
            .basic_auth("linden", Some(PASSWORD))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        client
            .post(token_url.clone())
            .basic_auth("linden", Some(PASSWORD))
            .header("x-linden-ticket", "1")
            .header(header::ORIGIN, "https://evil.example")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    let preflight = client
        .request(reqwest::Method::OPTIONS, token_url.clone())
        .header(header::ORIGIN, "http://127.0.0.1:1425")
        .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
        .header(
            header::ACCESS_CONTROL_REQUEST_HEADERS,
            "authorization,x-linden-ticket",
        )
        .send()
        .await
        .unwrap();
    assert_eq!(preflight.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        preflight
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .unwrap(),
        "http://127.0.0.1:1425"
    );
    assert_eq!(
        client
            .request(reqwest::Method::OPTIONS, token_url.clone())
            .header(header::ORIGIN, "https://evil.example")
            .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    let response = client
        .post(token_url)
        .basic_auth("linden", Some(PASSWORD))
        .header("x-linden-ticket", "1")
        .header(header::ORIGIN, "http://127.0.0.1:1425")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .unwrap(),
        "http://127.0.0.1:1425"
    );
    let body: Value = response.json().await.unwrap();
    assert_eq!(body["location"]["directory"], directory.to_str().unwrap());
    assert_eq!(body["data"]["expires_in"], 60);
    assert!(body["data"]["ticket"].as_str().unwrap().len() >= 32);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn token_is_scoped_one_use_and_basic_websocket_remains_valid() {
    let tmp = TempDir::new().unwrap();
    let first = tmp.path().join("first");
    let second = tmp.path().join("second");
    std::fs::create_dir(&first).unwrap();
    std::fs::create_dir(&second).unwrap();
    let log = tmp.path().join("client-mcp.log");
    let state = ServerState::new(
        SessionStore::open(tmp.path().join("db.sqlite")).unwrap(),
        PASSWORD.into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_client_mcp(Some(log.clone()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router(state)).await.unwrap() });
    let client = reqwest::Client::new();
    let mint = || {
        client
            .post(url(
                &base,
                "/api/linden/client-mcp/token",
                &first,
                "linden_browser",
            ))
            .basic_auth("linden", Some(PASSWORD))
            .header("x-linden-ticket", "1")
    };
    let body: Value = mint().send().await.unwrap().json().await.unwrap();
    let ticket = body["data"]["ticket"].as_str().unwrap();
    let mut other_dir = url(&base, "/api/linden/client-mcp", &second, "linden_browser");
    other_dir.query_pairs_mut().append_pair("ticket", ticket);
    assert_eq!(
        websocket_status(&other_dir, false, None).await,
        StatusCode::FORBIDDEN
    );

    let mut correct = url(&base, "/api/linden/client-mcp", &first, "linden_browser");
    correct.query_pairs_mut().append_pair("ticket", ticket);
    assert_eq!(
        websocket_status(&correct, false, Some("https://evil.example")).await,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        websocket_status(&correct, false, None).await,
        StatusCode::SWITCHING_PROTOCOLS
    );
    assert_eq!(
        websocket_status(&correct, false, None).await,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        websocket_status(
            &url(&base, "/api/linden/client-mcp", &first, "linden_browser"),
            false,
            None
        )
        .await,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        websocket_status(
            &url(&base, "/api/linden/client-mcp", &first, "linden_browser"),
            true,
            None
        )
        .await,
        StatusCode::SWITCHING_PROTOCOLS
    );
    assert!(!std::fs::read_to_string(log).unwrap().contains(ticket));
    server.abort();
}
