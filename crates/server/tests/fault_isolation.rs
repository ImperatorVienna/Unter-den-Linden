//! Optional parts fail alone (docs/architecture.zh-CN.md, "Fault isolation"):
//! the engine starts even when the model gateway is unreachable and the
//! host's agent snapshot and terminal environment are unusable.

use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};
use std::time::Duration;
use tempfile::TempDir;

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn engine_starts_without_gateway_agent_snapshot_or_terminal_environment() {
    let temp = TempDir::new().unwrap();
    // A port nothing listens on: the catalogue request is refused at once.
    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let origin = format!("http://{}/", closed.local_addr().unwrap());
    drop(closed);
    let mut child = Command::new(env!("CARGO_BIN_EXE_linden-core"))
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
            &origin,
            "--model-id",
            "fixture-model",
            "--model-protocol",
            "messages",
        ])
        .env("LINDEN_HTTP_PASSWORD", "fixture-only-password")
        .env("LINDEN_MODEL_BEARER", "fixture-model-bearer")
        .env("LINDEN_AGENT_SNAPSHOT", "not json")
        .env("LINDEN_TERMINAL_ENVIRONMENT", "not json")
        .env("XDG_CONFIG_HOME", temp.path().join("config"))
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let _child = ChildGuard(child);
    let line = tokio::time::timeout(
        Duration::from_secs(10),
        tokio::task::spawn_blocking(move || {
            let mut line = String::new();
            BufReader::new(stdout).read_line(&mut line).unwrap();
            line
        }),
    )
    .await
    .expect("engine starts within ten seconds")
    .unwrap();
    let base = line
        .trim()
        .strip_prefix("linden-core listening on ")
        .expect("engine announces its address")
        .to_owned();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let agents = client
        .get(format!("{base}/api/linden/agent"))
        .basic_auth("linden", Some("fixture-only-password"))
        .send()
        .await
        .unwrap();
    // The built-in agents stand in for the unusable snapshot.
    let status = agents.status();
    let body: serde_json::Value = agents.json().await.unwrap_or_default();
    assert!(status.is_success(), "{status} {body}");
    let text = body.to_string();
    assert!(
        text.contains("\"chat\"") && text.contains("\"office\""),
        "{text}"
    );
}
