// Terminals on the new API: a connect ticket works once, only for the leased
// folder, and a revoked lease stops the shell before any more input runs.
// Work folders are a coding feature.
#![cfg(all(unix, feature = "coding"))]

use axum::Router;
use linden_server::{router, PreSessionWorkGrants, ServerState};
use linden_session_store::SessionStore;
use reqwest::{Client, StatusCode, Url};
use serde_json::{json, Value};
use std::path::Path;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const PASSWORD: &str = "fixture-only";
const ENV: &str = r#"{"PATH":"/usr/bin:/bin","HOME":"/tmp","SHELL":"/bin/sh"}"#;

struct Host {
    url: String,
    client: Client,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for Host {
    fn drop(&mut self) {
        self.server.abort();
    }
}

async fn host(database: &Path, grants: &PreSessionWorkGrants) -> Host {
    let state = ServerState::new(
        SessionStore::open(database).unwrap(),
        PASSWORD.into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_pre_session_work_grants(grants.clone())
    .with_terminal_registry(ENV)
    .unwrap();
    let app: Router = router(state);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    Host {
        url,
        client: Client::new(),
        server,
    }
}

impl Host {
    fn url(&self, path: &str, directory: &Path) -> Url {
        let mut url = Url::parse(&format!("{}{}", self.url, path)).unwrap();
        url.query_pairs_mut()
            .append_pair("directory", &directory.to_string_lossy());
        url
    }

    async fn call(
        &self,
        method: reqwest::Method,
        path: &str,
        directory: &Path,
        headers: &[(&str, &str)],
    ) -> (StatusCode, Value) {
        let mut request = self
            .client
            .request(method, self.url(path, directory))
            .basic_auth("linden", Some(PASSWORD));
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let response = request.json(&json!({})).send().await.unwrap();
        let status = response.status();
        (status, response.json().await.unwrap_or(Value::Null))
    }

    async fn ticket(&self, id: &str, directory: &Path) -> (StatusCode, Value) {
        self.call(
            reqwest::Method::POST,
            &format!("/api/linden/terminal/{id}/connect-token"),
            directory,
            &[("x-linden-ticket", "1")],
        )
        .await
    }

    async fn connect(&self, id: &str, directory: &Path, ticket: &str) -> (u16, TcpStream) {
        let mut url = self.url(&format!("/api/linden/terminal/{id}/connect"), directory);
        url.query_pairs_mut().append_pair("ticket", ticket);
        let port = url.port().unwrap();
        let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let request = format!(
            "GET {}?{} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nOrigin: http://127.0.0.1:{port}\r\n\r\n",
            url.path(),
            url.query().unwrap(),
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

/// Reads output frames until `marker` appears.
async fn wait_for(stream: &mut TcpStream, marker: &str) {
    let mut seen = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let (opcode, bytes) = read_frame(stream).await;
            assert_ne!(opcode, 8, "closed before {marker}");
            seen.extend_from_slice(&bytes);
            if String::from_utf8_lossy(&seen).contains(marker) {
                return;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no {marker} in {}", String::from_utf8_lossy(&seen)));
}

#[tokio::test]
async fn a_terminal_ticket_works_once_and_a_revoked_lease_stops_the_shell() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let work = root.join("work");
    let other = root.join("work-other");
    std::fs::create_dir(&work).unwrap();
    std::fs::create_dir(&other).unwrap();
    let grants = PreSessionWorkGrants::default();
    let host = host(&root.join("sessions.sqlite"), &grants).await;
    let lease = grants.grant(&work).unwrap();

    let (status, created) = host
        .call(reqwest::Method::POST, "/api/linden/terminal", &work, &[])
        .await;
    assert_eq!(status, StatusCode::OK, "{created}");
    let id = created["data"]["id"].as_str().unwrap().to_owned();

    // A ticket needs the ticket header and a local origin.
    let (status, _) = host
        .call(
            reqwest::Method::POST,
            &format!("/api/linden/terminal/{id}/connect-token"),
            &work,
            &[],
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = host
        .call(
            reqwest::Method::POST,
            &format!("/api/linden/terminal/{id}/connect-token"),
            &work,
            &[("x-linden-ticket", "1"), ("origin", "https://evil.example")],
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, issued) = host.ticket(&id, &work).await;
    assert_eq!(status, StatusCode::OK, "{issued}");
    let ticket = issued["data"]["ticket"].as_str().unwrap().to_owned();

    // The ticket opens only the leased folder, and only once.
    let (status, _) = host.connect(&id, &other, &ticket).await;
    assert_eq!(status, 503);
    let (status, mut stream) = host.connect(&id, &work, &ticket).await;
    assert_eq!(status, 101);
    let (status, _) = host.connect(&id, &work, &ticket).await;
    assert_eq!(status, 403);
    send_frame(&mut stream, 1, b"echo ready-$((40+2))\n").await;
    wait_for(&mut stream, "ready-42").await;

    // Revoked: the terminal closes, no ticket is issued and input no longer runs.
    let marker = root.join("revoked-command-ran");
    drop(lease);
    let (status, _) = host.ticket(&id, &work).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let input = format!("touch {}\n", marker.display());
    send_frame(&mut stream, 1, input.as_bytes()).await;
    tokio::time::sleep(Duration::from_millis(450)).await;
    assert!(!marker.exists(), "input after revoke must not run");
    // A new lease on the same folder does not bring the shell back.
    let _renewed = grants.grant(&work).unwrap();
    let (status, _) = host
        .call(
            reqwest::Method::GET,
            &format!("/api/linden/terminal/{id}"),
            &work,
            &[],
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = host.ticket(&id, &work).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(!marker.exists(), "input after revoke must not run");
}
