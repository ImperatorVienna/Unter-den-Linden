//! A real CLI boundary test: Basic session metadata cannot expose local file
//! tools, while the trusted host-control channel can grant and revoke that ability.
// Work folders, files, Git, terminals and moves are coding features.
#![cfg(feature = "coding")]
#![cfg(unix)]

#[path = "support/host.rs"]
mod host;

use host::Host;

use axum::body::Body;
use axum::http::{header, HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{json, Value};
use std::io::{Read, Write};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tokio::sync::Notify;
use uuid::Uuid;

const PASSWORD: &str = "fixture-control-password";
const BEARER: &str = "fixture-model-bearer";
const SESSION: &str = "ses_host_model_files";

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn exchange(stream: &mut Host, request: Value) -> Value {
    let data = serde_json::to_vec(&request).unwrap();
    stream
        .write_all(&(data.len() as u32).to_be_bytes())
        .unwrap();
    stream.write_all(&data).unwrap();
    let mut length = [0u8; 4];
    stream.read_exact(&mut length).unwrap();
    let mut response = vec![0u8; u32::from_be_bytes(length) as usize];
    stream.read_exact(&mut response).unwrap();
    serde_json::from_slice(&response).unwrap()
}

#[derive(Default)]
struct ModelGate {
    started: Notify,
    release: Notify,
}

async fn fake_model() -> (
    String,
    Arc<Mutex<Vec<Value>>>,
    Arc<ModelGate>,
    tokio::task::JoinHandle<()>,
) {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let recorded = requests.clone();
    let gate = Arc::new(ModelGate::default());
    let model_gate = gate.clone();
    let app = Router::new()
        .route(
            "/v1/models",
            get(|| async {
                Json(json!({"data":[{
                    "id":"fixture-model",
                    "name":"Fixture Model",
                    "category":"text_generation",
                    "provider":"linden",
                    "protocol":"chat_completions",
                    "context_limit":32768,
                    "output_limit":2048,
                    "tools":true,
                    "input_modalities":["text"]
                }]}))
            }),
        )
        .route(
            "/v1/chat/completions",
            post(move |headers: HeaderMap, Json(request): Json<Value>| {
                let recorded = recorded.clone();
                let gate = model_gate.clone();
                async move {
                    assert_eq!(headers[header::AUTHORIZATION], format!("Bearer {BEARER}"));
                    let number = {
                        let mut seen = recorded.lock().unwrap();
                        seen.push(request);
                        seen.len()
                    };
                    if number == 4 {
                        gate.started.notify_one();
                        gate.release.notified().await;
                    }
                    let frame = match number {
                        1 => json!({"choices":[{"delta":{"content":"before grant"},"finish_reason":"stop"}]}),
                        2 => json!({"choices":[{"delta":{"tool_calls":[
                            {"index":0,"id":"call_read","function":{"name":"read","arguments":r#"{"path":"note.txt"}"#}},
                            {"index":1,"id":"call_write","function":{"name":"write","arguments":r#"{"path":"created.txt","content":"LEASE_WRITE_CONTENT"}"#}}
                        ]},"finish_reason":"tool_calls"}]}),
                        3 => json!({"choices":[{"delta":{"content":"after file tools"},"finish_reason":"stop"}]}),
                        4 => json!({"choices":[{"delta":{"tool_calls":[
                            {"index":0,"id":"call_after_regrant","function":{"name":"read","arguments":r#"{"path":"note.txt"}"#}}
                        ]},"finish_reason":"tool_calls"}]}),
                        _ => panic!("unexpected fake model request {number}"),
                    };
                    (
                        [(header::CONTENT_TYPE, "text/event-stream")],
                        Body::from(format!("data: {frame}\n\ndata: [DONE]\n\n")),
                    )
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (origin, requests, gate, task)
}

async fn run_turn(client: &reqwest::Client, base: &str, index: usize) {
    let queued = client
        .post(format!("{base}/api/linden/session/{SESSION}/inbox"))
        .basic_auth("linden", Some(PASSWORD))
        .json(&json!({
            "id":format!("msg_input_{index}"),
            "kind":"user",
            "payload":{"text":format!("fixture turn {index}")},
            "delivery":"queue"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(queued.status(), StatusCode::OK);
    let started = client
        .post(format!("{base}/api/linden/session/{SESSION}/turn"))
        .basic_auth("linden", Some(PASSWORD))
        .send()
        .await
        .unwrap();
    assert_eq!(started.status(), StatusCode::ACCEPTED);
    let accepted: Value = started.json().await.unwrap();
    let run_id = accepted["runID"].as_str().unwrap();
    let url = format!("{base}/api/linden/session/{SESSION}/run/{run_id}");
    for _ in 0..300 {
        let response = client
            .get(&url)
            .basic_auth("linden", Some(PASSWORD))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let record: Value = response.json().await.unwrap();
        match record["data"]["status"].as_str() {
            Some("completed") => return,
            Some("failed" | "indeterminate" | "awaiting_request" | "awaiting_control") => {
                panic!("fixture turn did not complete: {record}")
            }
            _ => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    }
    panic!("fixture turn completion timed out");
}

fn has_tool(request: &Value, name: &str) -> bool {
    request["tools"]
        .as_array()
        .is_some_and(|tools| tools.iter().any(|tool| tool["function"]["name"] == name))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_channel_grant_enables_model_read_write_then_revokes_both() {
    let temp = TempDir::new().unwrap();
    let work = temp.path().join("work");
    std::fs::create_dir(&work).unwrap();
    std::fs::write(work.join("note.txt"), "initial content").unwrap();
    for args in [
        vec!["init", "-q", "-b", "main"],
        vec!["add", "note.txt"],
        vec![
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "commit",
            "-qm",
            "initial",
        ],
    ] {
        let output = Command::new("git")
            .current_dir(&work)
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    std::fs::write(work.join("note.txt"), "LEASE_READ_CONTENT").unwrap();
    let (model_origin, requests, model_gate, model_task) = fake_model().await;
    let mut command = Command::new(env!("CARGO_BIN_EXE_linden-core"));
    command
        .args([
            "serve",
            "--hostname",
            "127.0.0.1",
            "--port",
            "0",
            "--database",
        ])
        .arg(temp.path().join("sessions.sqlite"))
        .args([
            "--model-origin",
            &model_origin,
            "--model-id",
            "fixture-model",
            "--model-protocol",
            "chat_completions",
        ])
        .current_dir(temp.path())
        .env_clear()
        .env("XDG_DATA_HOME", temp.path().join("data"))
        .env("npm_config_git", "/usr/bin/git")
        .env("LINDEN_HTTP_PASSWORD", PASSWORD)
        .env("LINDEN_MODEL_BEARER", BEARER)
        .env("LINDEN_AGENT_SNAPSHOT", r#"{"agents":{}}"#)
        .stderr(Stdio::piped());
    let (child, mut host, base) = host::spawn(&mut command);
    let _child = ChildGuard(child);
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let created = client
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some(PASSWORD))
        .json(&json!({
            "id":SESSION,
            "folders":[work]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::OK);
    let selected = client
        .post(format!("{base}/api/linden/session/{SESSION}/agent"))
        .basic_auth("linden", Some(PASSWORD))
        .json(&json!({"agent":"office"}))
        .send()
        .await
        .unwrap();
    assert_eq!(selected.status(), StatusCode::NO_CONTENT);

    let rejected = client
        .post(format!("{base}/api/linden/session/{SESSION}/turn"))
        .basic_auth("linden", Some(PASSWORD))
        .send()
        .await
        .unwrap();
    assert_eq!(rejected.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(requests.lock().unwrap().is_empty());
    assert!(!work.join("created.txt").exists());

    let lease = Uuid::new_v4().to_string();
    assert_eq!(
        exchange(
            &mut host,
            json!({"v":1,"id":"grant","op":"grant_work_root","lease_id":lease,"path":work})
        )["ok"],
        true
    );
    run_turn(&client, &base, 1).await;
    {
        let seen = requests.lock().unwrap();
        assert_eq!(seen.len(), 1);
        assert!(has_tool(&seen[0], "read"));
        assert!(has_tool(&seen[0], "write"));
    }
    run_turn(&client, &base, 2).await;
    {
        let seen = requests.lock().unwrap();
        assert_eq!(seen.len(), 3);
        assert!(has_tool(&seen[1], "read"));
        assert!(has_tool(&seen[1], "write"));
        assert!(!has_tool(&seen[1], "git_status"));
        assert!(!has_tool(&seen[1], "git_diff"));
        let followup = seen[2].to_string();
        assert!(
            followup.contains("LEASE_READ_CONTENT"),
            "model received actual read result"
        );
        assert!(
            followup.contains("call_write"),
            "model received write tool result"
        );
    }
    assert_eq!(
        std::fs::read_to_string(work.join("created.txt")).unwrap(),
        "LEASE_WRITE_CONTENT"
    );

    // The first model step is already in flight. Revoke and regrant the same
    // directory before its tool-call response arrives; the segment must keep
    // the original UUID and must not make a fifth model request.
    let queued = client
        .post(format!("{base}/api/linden/session/{SESSION}/inbox"))
        .basic_auth("linden", Some(PASSWORD))
        .json(&json!({"id":"msg_input_3","kind":"user","payload":{"text":"regrant race"},"delivery":"queue"}))
        .send()
        .await
        .unwrap();
    assert_eq!(queued.status(), StatusCode::OK);
    let started = client
        .post(format!("{base}/api/linden/session/{SESSION}/turn"))
        .basic_auth("linden", Some(PASSWORD))
        .send()
        .await
        .unwrap();
    assert_eq!(started.status(), StatusCode::ACCEPTED);
    let accepted: Value = started.json().await.unwrap();
    let run_id = accepted["runID"].as_str().unwrap();
    tokio::time::timeout(Duration::from_secs(5), model_gate.started.notified())
        .await
        .expect("fourth model request reached fake server");
    assert_eq!(
        exchange(
            &mut host,
            json!({"v":1,"id":"revoke","op":"revoke_work_root","lease_id":lease})
        )["ok"],
        true
    );
    let replacement = Uuid::new_v4().to_string();
    assert_eq!(
        exchange(
            &mut host,
            json!({"v":1,"id":"regrant","op":"grant_work_root","lease_id":replacement,"path":work})
        )["ok"],
        true
    );
    model_gate.release.notify_one();
    let mut failed = false;
    for _ in 0..300 {
        let record: Value = client
            .get(format!("{base}/api/linden/session/{SESSION}/run/{run_id}"))
            .basic_auth("linden", Some(PASSWORD))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if record["data"]["status"] == "failed" {
            failed = true;
            break;
        }
        assert_ne!(record["data"]["status"], "completed", "{record}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        failed,
        "revoked Work segment must fail instead of continuing"
    );
    assert_eq!(
        requests.lock().unwrap().len(),
        4,
        "stale lease must block the next model step"
    );
    assert_eq!(
        std::fs::read_to_string(work.join("created.txt")).unwrap(),
        "LEASE_WRITE_CONTENT"
    );
    model_task.abort();
}
