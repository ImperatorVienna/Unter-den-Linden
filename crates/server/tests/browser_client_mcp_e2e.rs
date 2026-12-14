//! A localhost-only end-to-end fixture for the desktop host's browser MCP.
//! It exercises the public HTTP/WebSocket boundary, model catalog, approval,
//! session-scoped JSON-RPC call and persisted tool result without a real browser.

use axum::body::Body;
use axum::http::{header, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use linden_mcp_tool_bridge::McpToolBridge;
use linden_model_adapter::ModelSettings;
use linden_protocol::TextProtocol;
#[cfg(feature = "coding")]
use linden_server::PreSessionWorkGrants;
use linden_server::{router, ModelRuntimeConfig, ServerState};
use linden_session_store::SessionStore;
use reqwest::Url;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const SESSION: &str = "ses_browser_connected";
const OTHER_SESSION: &str = "ses_browser_unbound";
#[cfg(feature = "coding")]
const MOVED_ROOT: &str = "ses_browser_moved_root";
#[cfg(feature = "coding")]
const ORIGINAL_CHILD: &str = "ses_browser_original_child";
const PASSWORD: &str = "fixture-password";

// Browser MCP does not need Git. Select a temp parent without a project
// marker so Basic-only session creation does not inspect repository metadata.
fn isolated_temp() -> TempDir {
    let parents = [std::env::temp_dir(), std::path::PathBuf::from("/var/tmp")];
    let parent = parents
        .into_iter()
        .find(|parent| {
            parent.is_dir()
                && parent.ancestors().all(|ancestor| {
                    [".git", ".hg"]
                        .iter()
                        .all(|name| ancestor.join(name).symlink_metadata().is_err())
                })
        })
        .expect("test needs a temp parent outside Git and Mercurial projects");
    static DATA_HOME: std::sync::OnceLock<TempDir> = std::sync::OnceLock::new();
    DATA_HOME.get_or_init(|| {
        let data = TempDir::new_in(&parent).unwrap();
        std::env::set_var("XDG_DATA_HOME", data.path());
        data
    });
    TempDir::new_in(parent).unwrap()
}

async fn read_ws_text(stream: &mut TcpStream) -> Value {
    loop {
        let mut head = [0u8; 2];
        stream.read_exact(&mut head).await.unwrap();
        let len = match head[1] & 0x7f {
            short @ 0..=125 => u64::from(short),
            126 => {
                let mut bytes = [0u8; 2];
                stream.read_exact(&mut bytes).await.unwrap();
                u64::from(u16::from_be_bytes(bytes))
            }
            127 => {
                let mut bytes = [0u8; 8];
                stream.read_exact(&mut bytes).await.unwrap();
                u64::from_be_bytes(bytes)
            }
            _ => unreachable!(),
        };
        assert_eq!(head[1] & 0x80, 0, "server frames must be unmasked");
        assert!(len < 1_048_576);
        let mut payload = vec![0; len as usize];
        stream.read_exact(&mut payload).await.unwrap();
        match head[0] & 0x0f {
            1 => return serde_json::from_slice(&payload).unwrap(),
            9 => send_ws_frame(stream, 10, &payload).await,
            opcode => panic!("unexpected WebSocket opcode {opcode}"),
        }
    }
}

async fn send_ws_frame(stream: &mut TcpStream, opcode: u8, payload: &[u8]) {
    let mut frame = vec![0x80 | opcode];
    match payload.len() {
        0..=125 => frame.push(0x80 | payload.len() as u8),
        126..=65535 => {
            frame.push(0x80 | 126);
            frame.extend_from_slice(&(payload.len() as u16).to_be_bytes());
        }
        _ => {
            frame.push(0x80 | 127);
            frame.extend_from_slice(&(payload.len() as u64).to_be_bytes());
        }
    }
    let mask = [1u8, 2, 3, 4];
    frame.extend_from_slice(&mask);
    frame.extend(
        payload
            .iter()
            .enumerate()
            .map(|(index, byte)| byte ^ mask[index % 4]),
    );
    stream.write_all(&frame).await.unwrap();
}

async fn send_ws_json(stream: &mut TcpStream, response: Value) {
    send_ws_frame(stream, 1, response.to_string().as_bytes()).await;
}

async fn fake_browser_host(base: String, directory: &Path, calls: Arc<Mutex<Vec<Value>>>) {
    let mut url = Url::parse(&format!("{base}/api/linden/client-mcp")).unwrap();
    url.query_pairs_mut()
        .append_pair("location[directory]", &directory.to_string_lossy())
        .append_pair("name", "linden_browser");
    let address = format!("{}:{}", url.host_str().unwrap(), url.port().unwrap());
    let mut stream = TcpStream::connect(address).await.unwrap();
    let authorization = STANDARD.encode(format!("linden:{PASSWORD}"));
    let request = format!(
        "GET {}?{} HTTP/1.1\r\nHost: {}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nAuthorization: Basic {authorization}\r\n\r\n",
        url.path(),
        url.query().unwrap(),
        url.host_str().unwrap(),
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut headers = Vec::new();
    while !headers.ends_with(b"\r\n\r\n") {
        headers.push(stream.read_u8().await.unwrap());
        assert!(headers.len() < 8192);
    }
    assert!(
        String::from_utf8(headers)
            .unwrap()
            .starts_with("HTTP/1.1 101"),
        "browser host WebSocket upgrade failed"
    );
    loop {
        let message = read_ws_text(&mut stream).await;
        let Some(method) = message.get("method").and_then(Value::as_str) else {
            continue;
        };
        match method {
            "initialize" => {
                send_ws_json(&mut stream, json!({
                    "jsonrpc":"2.0", "id":message["id"],
                    "result":{"protocolVersion":"2025-11-25","capabilities":{"tools":{}},"serverInfo":{"name":"fake-browser","version":"0.1.0"}}
                })).await;
            }
            "notifications/initialized" => {}
            "tools/list" => {
                send_ws_json(
                    &mut stream,
                    json!({
                        "jsonrpc":"2.0", "id":message["id"],
                        "result":{"tools":[
                            {"name":"operate","inputSchema":{"type":"object"}},
                            {"name":"open_local","inputSchema":{"type":"object"}},
                            {"name":"submit","inputSchema":{"type":"object"}}
                        ]}
                    }),
                )
                .await;
            }
            "tools/call" => {
                calls.lock().unwrap().push(message.clone());
                send_ws_json(&mut stream, json!({
                    "jsonrpc":"2.0", "id":message["id"],
                    "result":{"content":[{"type":"text","text":"fixture browser: page title"}],"isError":false}
                })).await;
            }
            other => panic!("unexpected browser MCP method {other}"),
        }
    }
}

async fn fake_model(requests: Arc<Mutex<Vec<Value>>>) -> String {
    let app = Router::new().route(
        "/v1/chat/completions",
        post(move |Json(request): Json<Value>| {
            let requests = requests.clone();
            async move {
                let has_browser = request["tools"]
                    .as_array()
                    .is_some_and(|tools| tools.iter().any(|tool| {
                        tool["function"]["name"] == "linden_browser_operate"
                    }));
                let user_count = request["messages"]
                    .as_array()
                    .map(|messages| messages.iter().filter(|message| message["role"] == "user").count())
                    .unwrap_or(0);
                let call_id = if user_count > 1 {
                    "call_browser_2"
                } else {
                    "call_browser_1"
                };
                let has_browser_result = request["messages"].as_array().is_some_and(|messages| {
                    messages
                        .iter()
                        .rev()
                        .take_while(|message| message["role"] != "user")
                        .any(|message| {
                            message["role"] == "tool"
                                && message["tool_call_id"] == call_id
                        })
                });
                requests.lock().unwrap().push(request);
                let frame = if !has_browser {
                    json!({"choices":[{"delta":{"content":"unbound session"},"finish_reason":"stop"}]})
                } else if has_browser_result {
                    json!({"choices":[{"delta":{"content":"browser done"},"finish_reason":"stop"}]})
                } else {
                    json!({"choices":[{"delta":{"tool_calls":[{"index":0,"id":call_id,"function":{"name":"linden_browser_operate","arguments":r#"{"action":"read"}"#}}]},"finish_reason":"tool_calls"}]})
                };
                (
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    Body::from(format!("data: {frame}\n\ndata: [DONE]\n\n")),
                )
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    origin
}

async fn next_event(stream: &mut reqwest::Response, buffer: &mut String) -> Value {
    loop {
        if let Some(end) = buffer.find("\n\n") {
            let frame = buffer.drain(..end + 2).collect::<String>();
            if let Some(data) = frame.lines().find_map(|line| line.strip_prefix("data: ")) {
                return serde_json::from_str(data.trim()).unwrap();
            }
        }
        let chunk = tokio::time::timeout(Duration::from_secs(5), stream.chunk())
            .await
            .expect("timely SSE event")
            .unwrap()
            .expect("open SSE stream");
        buffer.push_str(std::str::from_utf8(&chunk).unwrap());
    }
}

async fn expect_event(stream: &mut reqwest::Response, buffer: &mut String, kind: &str) -> Value {
    for _ in 0..40 {
        let event = next_event(stream, buffer).await;
        assert_ne!(event["type"], "session.turn.failed", "{event}");
        if event["type"] == kind {
            return event;
        }
    }
    panic!("missing {kind} event")
}

async fn create_session(client: &reqwest::Client, base: &str, id: &str, directory: &Path) {
    let response = client
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some(PASSWORD))
        .json(&json!({
            "id":id,
            "location":{"directory":directory.to_string_lossy()}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let selected = client
        .post(format!("{base}/api/linden/session/{id}/model"))
        .basic_auth("linden", Some(PASSWORD))
        .json(&json!({"id":"fixture-model","providerID":"linden"}))
        .send()
        .await
        .unwrap();
    assert_eq!(selected.status(), StatusCode::OK);
    let response = client
        .post(format!("{base}/api/linden/session/{id}/inbox"))
        .basic_auth("linden", Some(PASSWORD))
        .json(&json!({"id":format!("msg_user_{id}"),"kind":"user","payload":{"text":"read the browser"},"delivery":"queue"}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

async fn start_turn(client: &reqwest::Client, base: &str, id: &str) {
    let response = client
        .post(format!("{base}/api/linden/session/{id}/turn"))
        .basic_auth("linden", Some(PASSWORD))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn authenticated_browser_host_is_directory_scoped_and_tool_result_resumes_model() {
    let temp = isolated_temp();
    let connected = temp.path().join("connected");
    let unbound = temp.path().join("unbound");
    std::fs::create_dir_all(&connected).unwrap();
    std::fs::create_dir_all(&unbound).unwrap();
    let log = temp.path().join("engine.log");
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = fake_model(requests.clone()).await;
    let store = SessionStore::open(temp.path().join("sessions.sqlite")).unwrap();
    let model = ModelRuntimeConfig::new(
        origin,
        "fixture-bearer",
        ModelSettings {
            protocol: TextProtocol::ChatCompletions,
            model_id: "fixture-model".into(),
            system: Vec::new(),
            tools: Vec::new(),
            max_output_tokens: Some(64),
        },
    )
    .unwrap();
    let state = ServerState::new(store, PASSWORD.into(), "http://127.0.0.1:0".into())
        .unwrap()
        .with_model(model)
        .with_mcp_bridge(
            McpToolBridge::new(tokio::runtime::Handle::current()),
            tokio::runtime::Handle::current(),
        )
        .with_client_mcp(Some(log.clone()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router(state)).await.unwrap() });
    let client = reqwest::Client::new();

    // The route is not reachable without host credentials, even before upgrade.
    let unauthorized = client
        .get(format!(
            "{base}/api/linden/client-mcp?name=linden_browser&location%5Bdirectory%5D={}",
            connected.display()
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);

    let calls = Arc::new(Mutex::new(Vec::new()));
    let browser_directory = connected.clone();
    let browser_base = base.clone();
    let browser_calls = calls.clone();
    let browser = tokio::spawn(async move {
        fake_browser_host(browser_base, &browser_directory, browser_calls).await;
    });
    tokio::time::timeout(Duration::from_secs(3), async {
        while !std::fs::read_to_string(&log)
            .unwrap_or_default()
            .contains("mcp client attached")
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("browser MCP catalog ready");

    create_session(&client, &base, OTHER_SESSION, &unbound).await;
    create_session(&client, &base, SESSION, &connected).await;
    let mut events = client
        .get(format!("{base}/api/linden/event"))
        .basic_auth("linden", Some(PASSWORD))
        .send()
        .await
        .unwrap();
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut events, &mut buffer).await["type"],
        "server.connected"
    );

    start_turn(&client, &base, OTHER_SESSION).await;
    let finished = expect_event(&mut events, &mut buffer, "session.turn.finished").await;
    assert_eq!(finished["data"]["status"], "completed");
    assert_eq!(calls.lock().unwrap().len(), 0);

    start_turn(&client, &base, SESSION).await;
    let pending = expect_event(&mut events, &mut buffer, "session.request.pending").await;
    assert_eq!(
        pending["data"]["request"]["payload"]["request"]["action"],
        "linden_browser_operate"
    );
    assert_eq!(
        calls.lock().unwrap().len(),
        0,
        "approval precedes browser call"
    );
    let request_id = pending["data"]["request"]["id"].as_str().unwrap();
    let finished = expect_event(&mut events, &mut buffer, "session.turn.finished").await;
    assert_eq!(finished["data"]["status"], "awaiting_request");

    let reply = client
        .post(format!(
            "{base}/api/linden/session/{SESSION}/request/{request_id}/reply"
        ))
        .basic_auth("linden", Some(PASSWORD))
        .json(&json!({"response":{"decision":"once"}}))
        .send()
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::OK);
    let finished = expect_event(&mut events, &mut buffer, "session.turn.finished").await;
    assert_eq!(finished["data"]["status"], "completed");

    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0]["method"], "tools/call");
    assert_eq!(calls[0]["params"]["name"], "operate");
    assert_eq!(calls[0]["params"]["arguments"], json!({"action":"read"}));
    assert_eq!(calls[0]["params"]["_meta"]["ai.linden/sessionID"], SESSION);
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    let unbound_names: Vec<_> = requests[0]["tools"]
        .as_array()
        .into_iter()
        .flat_map(|tools| tools.iter())
        .filter_map(|tool| tool["function"]["name"].as_str())
        .collect();
    assert!(
        unbound_names
            .iter()
            .all(|name| !name.starts_with("linden_browser_")),
        "unbound session unexpectedly exposed browser tools: {unbound_names:?}"
    );
    let definitions = requests[1]["tools"].as_array().unwrap();
    let names: Vec<_> = definitions
        .iter()
        .filter_map(|tool| tool["function"]["name"].as_str())
        .filter(|name| name.starts_with("linden_browser_"))
        .collect();
    assert_eq!(
        names,
        [
            "linden_browser_open_local",
            "linden_browser_operate",
            "linden_browser_submit"
        ]
    );
    assert!(requests[2]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|message| {
            message["role"] == "tool"
                && message["content"]
                    .as_str()
                    .is_some_and(|text| text.contains("fixture browser: page title"))
        }));
    browser.abort();
    server.abort();
}

// Moving a conversation between folders is a coding feature.
#[cfg(feature = "coding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn moved_root_and_child_follow_new_browser_directory() {
    let temp = isolated_temp();
    let original = temp.path().join("original");
    let moved = temp.path().join("moved");
    std::fs::create_dir_all(&original).unwrap();
    std::fs::create_dir_all(&moved).unwrap();
    let grants = PreSessionWorkGrants::default();
    let _original_grant = grants.grant(&original).unwrap();
    let _moved_grant = grants.grant(&moved).unwrap();
    let roots = vec![original.clone(), moved.clone()];
    let log = temp.path().join("engine.log");
    let database = temp.path().join("sessions.sqlite");
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = fake_model(requests.clone()).await;
    let model = ModelRuntimeConfig::new(
        origin,
        "fixture-bearer",
        ModelSettings {
            protocol: TextProtocol::ChatCompletions,
            model_id: "fixture-model".into(),
            system: Vec::new(),
            tools: Vec::new(),
            max_output_tokens: Some(64),
        },
    )
    .unwrap();
    let state = ServerState::new(
        SessionStore::open(&database).unwrap(),
        PASSWORD.into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_model(model)
    .with_mcp_bridge(
        McpToolBridge::new(tokio::runtime::Handle::current()),
        tokio::runtime::Handle::current(),
    )
    .with_client_mcp(Some(log.clone()))
    .with_pre_session_work_grants(grants)
    .with_prompt_attachment_roots(move |_| roots.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router(state)).await.unwrap() });
    let client = reqwest::Client::new();

    let calls = Arc::new(Mutex::new(Vec::new()));
    let browser = tokio::spawn({
        let base = base.clone();
        let original = original.clone();
        let calls = calls.clone();
        async move { fake_browser_host(base, &original, calls).await }
    });
    tokio::time::timeout(Duration::from_secs(3), async {
        while !std::fs::read_to_string(&log)
            .unwrap_or_default()
            .contains("mcp client attached")
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("browser MCP catalog ready");

    let root = client
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some(PASSWORD))
        .json(&json!({
            "id":MOVED_ROOT,
            "location":{"directory":original.to_string_lossy()}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(root.status(), StatusCode::OK);
    let selected = client
        .post(format!("{base}/api/linden/session/{MOVED_ROOT}/model"))
        .basic_auth("linden", Some(PASSWORD))
        .json(&json!({"id":"fixture-model","providerID":"linden"}))
        .send()
        .await
        .unwrap();
    assert_eq!(selected.status(), StatusCode::OK);
    let child = client
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some(PASSWORD))
        .json(&json!({"id":ORIGINAL_CHILD,"parentId":MOVED_ROOT}))
        .send()
        .await
        .unwrap();
    assert_eq!(child.status(), StatusCode::OK);
    let moved_root = client
        .put(format!("{base}/api/linden/session/{MOVED_ROOT}/workspace"))
        .basic_auth("linden", Some(PASSWORD))
        .json(&json!({"folders":[original.to_string_lossy(),moved.to_string_lossy()],"current":moved.to_string_lossy()}))
        .send()
        .await
        .unwrap();
    assert_eq!(moved_root.status(), StatusCode::OK);
    // Native workspace updates apply the new current folder to the tree.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if SessionStore::open(&database)
                .unwrap()
                .get_session(MOVED_ROOT)
                .unwrap()
                .unwrap()
                .directory
                == moved.to_str().unwrap()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("queued move must finish");
    let store = SessionStore::open(&database).unwrap();
    assert_eq!(
        store.get_session(MOVED_ROOT).unwrap().unwrap().directory,
        moved.to_str().unwrap()
    );
    assert_eq!(
        store
            .get_session(ORIGINAL_CHILD)
            .unwrap()
            .unwrap()
            .directory,
        moved.to_str().unwrap()
    );

    let mut events = client
        .get(format!("{base}/api/linden/event"))
        .basic_auth("linden", Some(PASSWORD))
        .send()
        .await
        .unwrap();
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut events, &mut buffer).await["type"],
        "server.connected"
    );
    for id in [ORIGINAL_CHILD, MOVED_ROOT] {
        let queued = client
            .post(format!("{base}/api/linden/session/{id}/inbox"))
            .basic_auth("linden", Some(PASSWORD))
            .json(&json!({
                "id":format!("msg_user_{id}"),
                "kind":"user",
                "payload":{"text":"read the browser"},
                "delivery":"queue"
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(queued.status(), StatusCode::OK);
    }

    for id in [ORIGINAL_CHILD, MOVED_ROOT] {
        start_turn(&client, &base, id).await;
        let finished = expect_event(&mut events, &mut buffer, "session.turn.finished").await;
        assert_eq!(finished["data"]["status"], "completed");
    }
    assert!(calls.lock().unwrap().is_empty());
    let initial = requests.lock().unwrap().clone();
    assert_eq!(initial.len(), 2);
    for request in &initial {
        assert!(request["tools"]
            .as_array()
            .is_none_or(|tools| tools.iter().all(|tool| {
                !tool["function"]["name"]
                    .as_str()
                    .is_some_and(|name| name.starts_with("linden_browser_"))
            })));
    }

    // The host opens a browser client for the tree's new folder.
    let moved_calls = Arc::new(Mutex::new(Vec::new()));
    let moved_browser = tokio::spawn({
        let base = base.clone();
        let moved = moved.clone();
        let calls = moved_calls.clone();
        async move { fake_browser_host(base, &moved, calls).await }
    });
    tokio::time::timeout(Duration::from_secs(3), async {
        while std::fs::read_to_string(&log)
            .unwrap_or_default()
            .matches("mcp client attached")
            .count()
            < 2
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("moved root browser MCP catalog ready");

    let queued = client
        .post(format!("{base}/api/linden/session/{MOVED_ROOT}/inbox"))
        .basic_auth("linden", Some(PASSWORD))
        .json(&json!({
            "id":"msg_moved_root_after_reconnect",
            "kind":"user",
            "payload":{"text":"read the browser again"},
            "delivery":"queue"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(queued.status(), StatusCode::OK);
    start_turn(&client, &base, MOVED_ROOT).await;
    let pending = expect_event(&mut events, &mut buffer, "session.request.pending").await;
    assert_eq!(pending["data"]["sessionID"], MOVED_ROOT);
    assert_eq!(
        pending["data"]["request"]["payload"]["request"]["action"],
        "linden_browser_operate"
    );
    assert!(moved_calls.lock().unwrap().is_empty());
    let request_id = pending["data"]["request"]["id"].as_str().unwrap();
    let finished = expect_event(&mut events, &mut buffer, "session.turn.finished").await;
    assert_eq!(finished["data"]["status"], "awaiting_request");
    let reply = client
        .post(format!(
            "{base}/api/linden/session/{MOVED_ROOT}/request/{request_id}/reply"
        ))
        .basic_auth("linden", Some(PASSWORD))
        .json(&json!({"response":{"decision":"once"}}))
        .send()
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::OK);
    let finished = expect_event(&mut events, &mut buffer, "session.turn.finished").await;
    assert_eq!(finished["data"]["status"], "completed");

    // The child uses the same new browser client as its parent.
    let queued = client
        .post(format!("{base}/api/linden/session/{ORIGINAL_CHILD}/inbox"))
        .basic_auth("linden", Some(PASSWORD))
        .json(&json!({
            "id":"msg_original_child_after_reconnect",
            "kind":"user",
            "payload":{"text":"read the moved browser again"},
            "delivery":"queue"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(queued.status(), StatusCode::OK);
    start_turn(&client, &base, ORIGINAL_CHILD).await;
    let pending = expect_event(&mut events, &mut buffer, "session.request.pending").await;
    assert_eq!(pending["data"]["sessionID"], ORIGINAL_CHILD);
    assert_eq!(
        pending["data"]["request"]["payload"]["request"]["action"],
        "linden_browser_operate"
    );
    let request_id = pending["data"]["request"]["id"].as_str().unwrap();
    let finished = expect_event(&mut events, &mut buffer, "session.turn.finished").await;
    assert_eq!(finished["data"]["status"], "awaiting_request");
    let reply = client
        .post(format!(
            "{base}/api/linden/session/{ORIGINAL_CHILD}/request/{request_id}/reply"
        ))
        .basic_auth("linden", Some(PASSWORD))
        .json(&json!({"response":{"decision":"once"}}))
        .send()
        .await
        .unwrap();
    assert_eq!(reply.status(), StatusCode::OK);
    let finished = expect_event(&mut events, &mut buffer, "session.turn.finished").await;
    assert_eq!(finished["data"]["status"], "completed");

    assert!(calls.lock().unwrap().is_empty());
    let moved_calls = moved_calls.lock().unwrap();
    assert_eq!(moved_calls.len(), 2);
    assert_eq!(
        moved_calls[0]["params"]["_meta"]["ai.linden/sessionID"],
        MOVED_ROOT
    );
    assert_eq!(
        moved_calls[1]["params"]["_meta"]["ai.linden/sessionID"],
        ORIGINAL_CHILD
    );
    assert!(moved_calls
        .iter()
        .all(|call| call["params"]["name"] == "operate"));
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 6);
    for request in &requests[2..] {
        assert!(request["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| { tool["function"]["name"] == "linden_browser_operate" }));
    }
    assert!(requests[3]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|message| {
            message["role"] == "tool"
                && message["content"]
                    .as_str()
                    .is_some_and(|text| text.contains("fixture browser: page title"))
        }));
    moved_browser.abort();
    browser.abort();
    server.abort();
}
