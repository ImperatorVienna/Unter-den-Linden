#![cfg(feature = "coding")]
//! Loopback-only verification of the old Linden host's terminal HTTP/WS path.
//! No public service, account, real workspace or provider credential is used.

#![cfg(unix)]

use axum::Router;
use linden_server::{router, PreSessionWorkGrant, PreSessionWorkGrants, ServerState};
use linden_session_store::SessionStore;
use reqwest::{Client, StatusCode, Url};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const PASSWORD: &str = "fixture-only";
const ENV: &str = r#"{"PATH":"/usr/bin:/bin","HOME":"/tmp","SHELL":"/bin/sh"}"#;

struct Fixture {
    _temp: TempDir,
    url: String,
    client: Client,
    work: PathBuf,
    chat: PathBuf,
    leases: PreSessionWorkGrants,
    work_grant: Option<PreSessionWorkGrant>,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn fixture() -> Fixture {
    let temp = tempfile::tempdir().unwrap();
    let work = temp.path().join("work");
    let chat = temp.path().join("chat");
    std::fs::create_dir_all(&work).unwrap();
    std::fs::create_dir_all(&chat).unwrap();
    let store = SessionStore::open(temp.path().join("session.sqlite")).unwrap();
    let leases = PreSessionWorkGrants::default();
    let work_grant = leases.grant(&work).unwrap();
    let state = ServerState::new(store, PASSWORD.into(), "http://127.0.0.1:0".into())
        .unwrap()
        .with_pre_session_work_grants(leases.clone())
        .with_terminal_registry(ENV)
        .unwrap();
    let app: Router = router(state);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    Fixture {
        _temp: temp,
        url,
        client: Client::new(),
        work,
        chat,
        leases,
        work_grant: Some(work_grant),
        server,
    }
}

fn endpoint(fixture: &Fixture, path: &str, directory: &Path) -> Url {
    let mut url = Url::parse(&format!("{}{}", fixture.url, path)).unwrap();
    url.query_pairs_mut()
        .append_pair("location[directory]", &directory.to_string_lossy());
    url
}

async fn create(fixture: &Fixture, directory: &Path, body: Value) -> (StatusCode, Value) {
    let response = fixture
        .client
        .post(endpoint(fixture, "/api/linden/terminal", directory))
        .basic_auth("linden", Some(PASSWORD))
        .json(&body)
        .send()
        .await
        .unwrap();
    let status = response.status();
    let value = response.json().await.unwrap();
    (status, value)
}

async fn get(fixture: &Fixture, id: &str, directory: &Path) -> (StatusCode, Value) {
    let response = fixture
        .client
        .get(endpoint(
            fixture,
            &format!("/api/linden/terminal/{id}"),
            directory,
        ))
        .basic_auth("linden", Some(PASSWORD))
        .send()
        .await
        .unwrap();
    let status = response.status();
    let value = response.json().await.unwrap();
    (status, value)
}

async fn token(fixture: &Fixture, id: &str, directory: &Path) -> (StatusCode, Value) {
    let response = fixture
        .client
        .post(endpoint(
            fixture,
            &format!("/api/linden/terminal/{id}/connect-token"),
            directory,
        ))
        .header("x-linden-ticket", "1")
        .basic_auth("linden", Some(PASSWORD))
        .send()
        .await
        .unwrap();
    let status = response.status();
    let value = response.json().await.unwrap();
    (status, value)
}

async fn websocket(
    fixture: &Fixture,
    id: &str,
    directory: &Path,
    ticket: &str,
) -> (u16, TcpStream) {
    let mut url = endpoint(
        fixture,
        &format!("/api/linden/terminal/{id}/connect"),
        directory,
    );
    url.query_pairs_mut().append_pair("ticket", ticket);
    let mut stream = TcpStream::connect((url.host_str().unwrap(), url.port().unwrap()))
        .await
        .unwrap();
    let request = format!(
        "GET {}?{} HTTP/1.1\r\nHost: {}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nOrigin: http://127.0.0.1:{}\r\n\r\n",
        url.path(), url.query().unwrap(), url.host_str().unwrap(), url.port().unwrap()
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut headers = Vec::new();
    while !headers.ends_with(b"\r\n\r\n") {
        headers.push(stream.read_u8().await.unwrap());
        assert!(headers.len() < 8192);
    }
    let response = String::from_utf8(headers).unwrap();
    let status = response.split_whitespace().nth(1).unwrap().parse().unwrap();
    (status, stream)
}

async fn read_frame(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut first = [0u8; 2];
    stream.read_exact(&mut first).await.unwrap();
    let length = match first[1] & 127 {
        small @ 0..=125 => small as usize,
        126 => {
            let mut bytes = [0; 2];
            stream.read_exact(&mut bytes).await.unwrap();
            u16::from_be_bytes(bytes) as usize
        }
        127 => {
            let mut bytes = [0; 8];
            stream.read_exact(&mut bytes).await.unwrap();
            u64::from_be_bytes(bytes) as usize
        }
        _ => unreachable!(),
    };
    assert!(length <= 1024 * 1024);
    let mut data = vec![0; length];
    stream.read_exact(&mut data).await.unwrap();
    (first[0] & 15, data)
}

async fn send_frame(stream: &mut TcpStream, opcode: u8, bytes: &[u8]) {
    // Commands carry temporary paths, whose length depends on the machine: use the 16-bit length when needed.
    let length = u16::try_from(bytes.len()).expect("test frame fits a 16-bit length");
    let mut frame = vec![0x80 | opcode];
    if length < 126 {
        frame.push(0x80 | length as u8);
    } else {
        frame.push(0x80 | 126);
        frame.extend_from_slice(&length.to_be_bytes());
    }
    let mask = [1u8, 2, 3, 4];
    frame.extend_from_slice(&mask);
    frame.extend(bytes.iter().enumerate().map(|(i, b)| b ^ mask[i % 4]));
    stream.write_all(&frame).await.unwrap();
}

#[tokio::test]
async fn terminal_round_trip_is_session_scoped_and_uses_one_use_ticket() {
    let fixture = fixture().await;
    let work = fixture.work.clone();
    let chat = fixture.chat.clone();
    let (status, _) = create(
        &fixture,
        &chat,
        json!({"cwd":chat,"env":serde_json::from_str::<Value>(ENV).unwrap()}),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let (status, _) = create(&fixture, &work, json!({"cwd":work,"env":{"PATH":"/other"}})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = create(&fixture, &work, json!({"cwd":work,"command":"/bin/sh"})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let sibling = fixture._temp.path().join("outside");
    std::fs::create_dir(&sibling).unwrap();
    let (status, _) = create(&fixture, &work, json!({"cwd":sibling})).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let response = fixture
        .client
        .post(endpoint(&fixture, "/api/linden/terminal", &work))
        .json(&json!({"cwd":work}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let (status, created) = create(
        &fixture,
        &work,
        json!({"cwd":work,"env":serde_json::from_str::<Value>(ENV).unwrap()}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    assert_eq!(created["location"], json!({"directory":work}));
    assert_eq!(created["data"]["status"], "running");
    let id = created["data"]["id"].as_str().unwrap();
    let response = fixture
        .client
        .put(endpoint(
            &fixture,
            &format!("/api/linden/terminal/{id}"),
            &work,
        ))
        .basic_auth("linden", Some(PASSWORD))
        .json(&json!({"size":{"cols":100,"rows":30}}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let (status, info) = get(&fixture, id, &work).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(info["data"]["cwd"], json!(work));
    let no_header = fixture
        .client
        .post(endpoint(
            &fixture,
            &format!("/api/linden/terminal/{id}/connect-token"),
            &work,
        ))
        .basic_auth("linden", Some(PASSWORD))
        .send()
        .await
        .unwrap();
    assert_eq!(no_header.status(), StatusCode::FORBIDDEN);
    let bad_origin = fixture
        .client
        .post(endpoint(
            &fixture,
            &format!("/api/linden/terminal/{id}/connect-token"),
            &work,
        ))
        .basic_auth("linden", Some(PASSWORD))
        .header("x-linden-ticket", "1")
        .header("origin", "https://evil.example")
        .send()
        .await
        .unwrap();
    assert_eq!(bad_origin.status(), StatusCode::FORBIDDEN);
    let (status, issued) = token(&fixture, id, &work).await;
    assert_eq!(status, StatusCode::OK, "{issued}");
    assert_eq!(issued["data"]["expires_in"], 60);
    let ticket = issued["data"]["ticket"].as_str().unwrap();
    let (status, _) = websocket(&fixture, id, &chat, ticket).await;
    assert_eq!(status, 503);
    let (status, mut stream) = websocket(&fixture, id, &work, ticket).await;
    assert_eq!(status, 101);
    let (status, _) = websocket(&fixture, id, &work, ticket).await;
    assert_eq!(status, 403);
    let marker = b"printf PTY_ROUND_TRIP\\n\n";
    send_frame(&mut stream, 1, marker).await;
    let mut seen = String::new();
    let mut meta = false;
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            let (opcode, bytes) = read_frame(&mut stream).await;
            match opcode {
                1 => {
                    seen.push_str(&String::from_utf8_lossy(&bytes));
                    if seen.contains("PTY_ROUND_TRIP") && meta {
                        break;
                    }
                }
                2 => {
                    assert_eq!(bytes[0], 0);
                    assert!(
                        serde_json::from_slice::<Value>(&bytes[1..]).unwrap()["cursor"].is_number()
                    );
                    meta = true;
                }
                9 => send_frame(&mut stream, 10, &bytes).await,
                other => panic!("unexpected opcode {other}"),
            }
        }
    })
    .await
    .expect("PTY writes output through WS");
    assert!(meta);
    let deleted = fixture
        .client
        .delete(endpoint(
            &fixture,
            &format!("/api/linden/terminal/{id}"),
            &work,
        ))
        .basic_auth("linden", Some(PASSWORD))
        .send()
        .await
        .unwrap();
    assert_eq!(deleted.status(), StatusCode::NO_CONTENT);
    let (status, _) = get(&fixture, id, &work).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn exited_terminal_keeps_status_until_explicit_remove() {
    let fixture = fixture().await;
    let work = fixture.work.clone();
    let (status, created) = create(&fixture, &work, json!({"cwd":work})).await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let id = created["data"]["id"].as_str().unwrap().to_owned();
    let (_, issued) = token(&fixture, &id, &work).await;
    let (status, mut stream) = websocket(
        &fixture,
        &id,
        &work,
        issued["data"]["ticket"].as_str().unwrap(),
    )
    .await;
    assert_eq!(status, 101);
    send_frame(&mut stream, 1, b"exit\n").await;
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            let (status, info) = get(&fixture, &id, &work).await;
            assert_eq!(status, StatusCode::OK);
            if info["data"]["status"] == "exited" {
                assert_eq!(info["data"]["exitCode"], 0);
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("shell exit retained for GET");
    let (token_status, issued_again) = token(&fixture, &id, &work).await;
    assert_eq!(token_status, StatusCode::NOT_FOUND);
    assert_eq!(issued_again["_tag"], "PtyNotFoundError");
    let deleted = fixture
        .client
        .delete(endpoint(
            &fixture,
            &format!("/api/linden/terminal/{id}"),
            &work,
        ))
        .basic_auth("linden", Some(PASSWORD))
        .send()
        .await
        .unwrap();
    assert_eq!(deleted.status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn revoked_work_grant_terminates_existing_shell() {
    let mut fixture = fixture().await;
    let work = fixture.work.clone();
    let (status, created) = create(&fixture, &work, json!({"cwd":work})).await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let id = created["data"]["id"].as_str().unwrap().to_owned();
    let (_, issued) = token(&fixture, &id, &work).await;
    let (status, mut stream) = websocket(
        &fixture,
        &id,
        &work,
        issued["data"]["ticket"].as_str().unwrap(),
    )
    .await;
    assert_eq!(status, 101);
    let forbidden_marker = fixture._temp.path().join("revoked-command-ran");
    fixture.work_grant.take();
    let (status, _) = get(&fixture, &id, &work).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let (status, _) = token(&fixture, &id, &work).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let input = format!("touch {}\n", forbidden_marker.display());
    send_frame(&mut stream, 1, input.as_bytes()).await;
    tokio::time::sleep(Duration::from_millis(450)).await;
    assert!(!forbidden_marker.exists(), "revoked WS input must not run");
    fixture.work_grant = Some(fixture.leases.grant(&work).unwrap());
    let (status, info) = get(&fixture, &id, &work).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{info}");
    let deleted = fixture
        .client
        .delete(endpoint(
            &fixture,
            &format!("/api/linden/terminal/{id}"),
            &work,
        ))
        .basic_auth("linden", Some(PASSWORD))
        .send()
        .await
        .unwrap();
    assert_eq!(deleted.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn exited_terminals_are_bounded_and_oldest_is_pruned() {
    let fixture = fixture().await;
    let work = fixture.work.clone();
    let mut first = None;
    let mut latest = String::new();
    for _ in 0..26 {
        let (status, created) = create(&fixture, &work, json!({"cwd":work})).await;
        assert_eq!(status, StatusCode::OK, "{created}");
        let id = created["data"]["id"].as_str().unwrap().to_owned();
        first.get_or_insert_with(|| id.clone());
        latest = id.clone();
        let (status, issued) = token(&fixture, &id, &work).await;
        assert_eq!(status, StatusCode::OK, "{issued}");
        let (status, mut stream) = websocket(
            &fixture,
            &id,
            &work,
            issued["data"]["ticket"].as_str().unwrap(),
        )
        .await;
        assert_eq!(status, 101);
        send_frame(&mut stream, 1, b"exit\n").await;
        tokio::time::timeout(Duration::from_secs(4), async {
            loop {
                let (status, info) = get(&fixture, &id, &work).await;
                assert_eq!(status, StatusCode::OK, "{info}");
                if info["data"]["status"] == "exited" {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("each shell exits");
        drop(stream);
    }
    let (status, _) = get(&fixture, first.as_deref().unwrap(), &work).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, info) = get(&fixture, &latest, &work).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(info["data"]["status"], "exited");
    let response = fixture
        .client
        .get(endpoint(&fixture, "/api/linden/terminal", &work))
        .basic_auth("linden", Some(PASSWORD))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let list: Value = response.json().await.unwrap();
    assert_eq!(list["data"].as_array().unwrap().len(), 25);
}
