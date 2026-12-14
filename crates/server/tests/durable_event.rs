use axum::body::{Body, Bytes};
use axum::http::{header, Method, Request, StatusCode};
use base64::Engine;
use futures_util::{Stream, StreamExt};
use linden_model_adapter::ModelSettings;
use linden_protocol::TextProtocol;
use linden_server::{router, ModelRuntimeConfig, ServerState};
use linden_session_store::{CreateSession, NewRequest, SessionStore};
use linden_tool_api::RequestKind;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use tower::ServiceExt;

fn auth_request(path: &str, cursor: Option<&str>) -> Request<Body> {
    let credential = base64::engine::general_purpose::STANDARD.encode("linden:test-password");
    let mut request = Request::builder()
        .method(Method::GET)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Basic {credential}"));
    if let Some(cursor) = cursor {
        request = request.header("last-event-id", cursor);
    }
    request.body(Body::empty()).unwrap()
}

fn state(path: &std::path::Path) -> ServerState {
    ServerState::new(
        SessionStore::open(path).unwrap(),
        "test-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
}

fn model_state(path: &std::path::Path) -> ServerState {
    let mut catalog = BTreeMap::new();
    for id in ["fixture-first", "fixture-second"] {
        catalog.insert(
            id.into(),
            ModelRuntimeConfig::new(
                "http://127.0.0.1:1/",
                "fake-only-token",
                ModelSettings {
                    protocol: TextProtocol::ChatCompletions,
                    model_id: id.into(),
                    system: Vec::new(),
                    tools: Vec::new(),
                    max_output_tokens: Some(64),
                },
            )
            .unwrap(),
        );
    }
    state(path)
        .with_model_catalog("fixture-first", catalog)
        .unwrap()
}

fn model_post(id: &str) -> Request<Body> {
    let credential = base64::engine::general_purpose::STANDARD.encode("linden:test-password");
    Request::builder()
        .method(Method::POST)
        .uri("/api/linden/session/ses_sse/model")
        .header(header::AUTHORIZATION, format!("Basic {credential}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            json!({"id": id, "providerID": "linden"}).to_string(),
        ))
        .unwrap()
}

fn seed(store: &mut SessionStore) {
    store
        .create_session(CreateSession {
            id: "ses_sse".into(),
            parent_id: None,
            directory: Some("/tmp/durable-sse".into()),
            title: None,
            permissions: None,
            metadata: None,
            now_ms: 10,
        })
        .unwrap();
}

async fn next_frame<S>(stream: &mut S) -> String
where
    S: Stream<Item = Result<Bytes, axum::Error>> + Unpin,
{
    let chunk = tokio::time::timeout(std::time::Duration::from_secs(2), stream.next())
        .await
        .expect("SSE frame timeout")
        .expect("stream closed")
        .expect("SSE transport failed");
    String::from_utf8(chunk.to_vec()).unwrap()
}

fn data(frame: &str) -> Value {
    let line = frame
        .lines()
        .find(|line| line.starts_with("data: "))
        .unwrap();
    serde_json::from_str(line.strip_prefix("data: ").unwrap()).unwrap()
}

#[tokio::test]
async fn durable_stream_replays_committed_state_across_server_restart() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("server.sqlite");
    let mut store = SessionStore::open(&path).unwrap();
    seed(&mut store);
    let response = router(state(&path))
        .oneshot(auth_request("/api/linden/event", None))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.into_body().into_data_stream();
    let connected = next_frame(&mut stream).await;
    assert_eq!(data(&connected)["type"], "server.connected");
    assert_eq!(data(&connected)["data"]["snapshotRequired"], true);
    let cursor = connected
        .lines()
        .find_map(|line| line.strip_prefix("id: "))
        .unwrap()
        .to_owned();
    drop(stream); // no client is listening when the durable transition commits

    store
        .record_request(NewRequest {
            id: "req_after_disconnect".into(),
            session_id: "ses_sse".into(),
            kind: RequestKind::Question,
            payload: json!({"requestState":"secret-state", "prompt":"private-question"}),
            now_ms: 20,
        })
        .unwrap();
    drop(store);
    let response = router(state(&path))
        .oneshot(auth_request("/api/linden/event", Some(&cursor)))
        .await
        .unwrap();
    let mut replay = response.into_body().into_data_stream();
    let barrier = next_frame(&mut replay).await;
    assert_eq!(data(&barrier)["type"], "server.connected");
    assert!(!barrier.contains("id: ")); // avoid skipping older replay IDs
    let event = next_frame(&mut replay).await;
    assert_eq!(data(&event)["type"], "session.state_invalidated");
    assert_eq!(data(&event)["data"]["recordType"], "request");
    assert_eq!(data(&event)["data"]["recordID"], "req_after_disconnect");
    assert!(!event.contains("secret-state"));
    assert!(!event.contains("private-question"));
}

#[tokio::test]
async fn model_change_invalidates_live_sse_and_replays_after_restart() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("model-sse.sqlite");
    let mut store = SessionStore::open(&path).unwrap();
    seed(&mut store);
    drop(store);

    let app = router(model_state(&path));
    let response = app
        .clone()
        .oneshot(auth_request("/api/linden/event", None))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut stream = response.into_body().into_data_stream();
    let connected = next_frame(&mut stream).await;
    assert_eq!(data(&connected)["type"], "server.connected");

    let switched = app
        .clone()
        .oneshot(model_post("fixture-second"))
        .await
        .unwrap();
    assert_eq!(switched.status(), StatusCode::OK);
    let live = next_frame(&mut stream).await;
    assert_eq!(data(&live)["type"], "session.state_invalidated");
    assert_eq!(data(&live)["data"]["sessionID"], "ses_sse");
    assert_eq!(data(&live)["data"]["recordType"], "model");
    assert_eq!(data(&live)["data"]["recordID"], "ses_sse");
    assert!(!live.contains("fixture-second"));
    let cursor = live
        .lines()
        .find_map(|line| line.strip_prefix("id: "))
        .unwrap()
        .to_owned();
    drop(stream);
    drop(app);

    // The second switch commits while no client is listening. A new server
    // instance must replay it from the last delivered cursor.
    let app = router(model_state(&path));
    let switched = app
        .clone()
        .oneshot(model_post("fixture-first"))
        .await
        .unwrap();
    assert_eq!(switched.status(), StatusCode::OK);
    drop(app);
    let response = router(model_state(&path))
        .oneshot(auth_request("/api/linden/event", Some(&cursor)))
        .await
        .unwrap();
    let mut replay = response.into_body().into_data_stream();
    let barrier = next_frame(&mut replay).await;
    assert_eq!(data(&barrier)["type"], "server.connected");
    assert!(!barrier.contains("id: "));
    let replayed = next_frame(&mut replay).await;
    assert_eq!(data(&replayed)["type"], "session.state_invalidated");
    assert_eq!(data(&replayed)["data"]["recordType"], "model");
    assert_eq!(data(&replayed)["data"]["recordID"], "ses_sse");
    assert_ne!(replayed, live);
}

#[tokio::test]
async fn foreign_cursor_requests_resync() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("server.sqlite");
    let state = state(&path);
    let response = router(state)
        .oneshot(auth_request(
            "/api/linden/event",
            Some("00000000000000000000000000000000:8"),
        ))
        .await
        .unwrap();
    let mut stream = response.into_body().into_data_stream();
    let barrier = next_frame(&mut stream).await;
    assert_eq!(data(&barrier)["type"], "server.connected");
    let resync = next_frame(&mut stream).await;
    assert_eq!(data(&resync)["type"], "server.resync_required");
    assert_eq!(data(&resync)["data"]["reason"], "cursor_unavailable");
    assert!(resync.contains("id: "));
}

struct ChildGuard(std::process::Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn launch_cli(
    database: &std::path::Path,
    directory: &std::path::Path,
) -> (ChildGuard, String) {
    use std::io::{BufRead, BufReader};
    use std::process::{Command, Stdio};
    let mut child = Command::new(env!("CARGO_BIN_EXE_linden-core"))
        .args([
            "serve",
            "--hostname",
            "127.0.0.1",
            "--port",
            "0",
            "--database",
        ])
        .arg(database)
        .current_dir(directory)
        .env_clear()
        .env("XDG_CONFIG_HOME", directory.join("config"))
        .env("XDG_DATA_HOME", directory.join("data"))
        .env("LINDEN_HTTP_PASSWORD", "test-password")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let line = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        tokio::task::spawn_blocking(move || {
            let mut line = String::new();
            BufReader::new(stdout).read_line(&mut line).unwrap();
            line
        }),
    )
    .await
    .expect("CLI readiness deadline")
    .unwrap();
    let base = line
        .trim()
        .strip_prefix("linden-core listening on ")
        .expect("CLI readiness line")
        .to_owned();
    (ChildGuard(child), base)
}

async fn next_network_frame(response: &mut reqwest::Response, buffer: &mut String) -> String {
    loop {
        if let Some(end) = buffer.find("\n\n") {
            return buffer.drain(..end + 2).collect::<String>();
        }
        let chunk = tokio::time::timeout(std::time::Duration::from_secs(5), response.chunk())
            .await
            .expect("timely network SSE frame")
            .unwrap()
            .expect("open network SSE stream");
        buffer.push_str(std::str::from_utf8(&chunk).unwrap());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_restart_replays_commit_without_an_in_memory_broadcast() {
    let temp = tempfile::tempdir().unwrap();
    let project = temp.path().join("project");
    std::fs::create_dir_all(project.join("config")).unwrap();
    std::fs::create_dir_all(project.join("data")).unwrap();
    let database = temp.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&database).unwrap();
    seed(&mut store);
    let (first, first_base) = launch_cli(&database, &project).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let mut initial = client
        .get(format!("{first_base}/api/linden/event"))
        .basic_auth("linden", Some("test-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(initial.status(), StatusCode::OK);
    let mut buffer = String::new();
    let connected = next_network_frame(&mut initial, &mut buffer).await;
    let cursor = connected
        .lines()
        .find_map(|line| line.strip_prefix("id: "))
        .unwrap()
        .to_owned();
    // Write through a second connection. No ServerState::publish call occurs.
    store
        .record_request(NewRequest {
            id: "req_durable_restart".into(),
            session_id: "ses_sse".into(),
            kind: RequestKind::Question,
            payload: json!({"requestState":"never-in-journal"}),
            now_ms: 30,
        })
        .unwrap();
    drop(initial);
    drop(first);
    drop(store);
    let (_second, second_base) = launch_cli(&database, &project).await;
    let mut resumed = client
        .get(format!("{second_base}/api/linden/event"))
        .header("last-event-id", cursor)
        .basic_auth("linden", Some("test-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(resumed.status(), StatusCode::OK);
    let mut buffer = String::new();
    let barrier = next_network_frame(&mut resumed, &mut buffer).await;
    assert_eq!(data(&barrier)["type"], "server.connected");
    let event = next_network_frame(&mut resumed, &mut buffer).await;
    assert_eq!(data(&event)["type"], "session.state_invalidated");
    assert_eq!(data(&event)["data"]["recordID"], "req_durable_restart");
    assert!(!event.contains("never-in-journal"));
}

#[tokio::test]
async fn stale_and_future_http_cursors_both_require_resync() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("server.sqlite");
    let mut store = SessionStore::open(&path).unwrap();
    seed(&mut store);
    let start = store.journal_since(None, 1).unwrap().cursor;
    for index in 0..=linden_session_store::JOURNAL_CAPACITY {
        store
            .admit_inbox(linden_session_store::AdmitInbox {
                id: format!("msg_{index}"),
                session_id: "ses_sse".into(),
                kind: linden_session_store::InboxKind::User,
                payload: json!({}),
                delivery: linden_session_store::Delivery::Queue,
                now_ms: 20,
            })
            .unwrap();
    }
    let head = store.journal_since(None, 1).unwrap().cursor;
    let (database_id, number) = head.split_once(':').unwrap();
    let future = format!("{database_id}:{}", number.parse::<i64>().unwrap() + 1);
    for cursor in [&start, &future] {
        let response = router(state(&path))
            .oneshot(auth_request("/api/linden/event", Some(cursor)))
            .await
            .unwrap();
        let mut stream = response.into_body().into_data_stream();
        let barrier = next_frame(&mut stream).await;
        assert_eq!(data(&barrier)["type"], "server.connected");
        let resync = next_frame(&mut stream).await;
        assert_eq!(data(&resync)["type"], "server.resync_required");
        assert_eq!(data(&resync)["data"]["reason"], "cursor_unavailable");
        assert!(resync.contains(&format!("id: {head}")));
    }
}

#[tokio::test]
async fn durable_stream_requires_basic_auth_and_replays_every_page_in_order() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("server.sqlite");
    let mut store = SessionStore::open(&path).unwrap();
    seed(&mut store);
    let start = store.journal_since(None, 1).unwrap().cursor;
    for index in 0..260 {
        store
            .admit_inbox(linden_session_store::AdmitInbox {
                id: format!("msg_page_{index}"),
                session_id: "ses_sse".into(),
                kind: linden_session_store::InboxKind::User,
                payload: json!({}),
                delivery: linden_session_store::Delivery::Queue,
                now_ms: 20,
            })
            .unwrap();
    }
    let app = router(state(&path));
    let unauthorized = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/api/linden/event")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);
    let response = app
        .oneshot(auth_request("/api/linden/event", Some(&start)))
        .await
        .unwrap();
    let mut stream = response.into_body().into_data_stream();
    let barrier = next_frame(&mut stream).await;
    assert_eq!(data(&barrier)["type"], "server.connected");
    assert_eq!(data(&barrier)["data"]["snapshotRequired"], true);
    let mut previous = 0;
    for index in 0..260 {
        let frame = next_frame(&mut stream).await;
        let event = data(&frame);
        assert_eq!(event["data"]["recordID"], format!("msg_page_{index}"));
        let cursor = frame
            .lines()
            .find_map(|line| line.strip_prefix("id: "))
            .unwrap();
        let sequence = cursor.split_once(':').unwrap().1.parse::<i64>().unwrap();
        assert_eq!(sequence, previous + 1);
        previous = sequence;
    }
}
