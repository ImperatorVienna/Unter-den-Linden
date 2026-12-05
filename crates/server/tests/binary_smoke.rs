use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use axum::http::StatusCode;
use serde_json::{json, Value};
use tempfile::TempDir;

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn linden_core_cli_rejects_invalid_invocations_without_credentials() {
    let binary = env!("CARGO_BIN_EXE_linden-core");
    let help = Command::new(binary).arg("--help").output().unwrap();
    assert!(help.status.success());
    assert!(String::from_utf8_lossy(&help.stdout).contains("Usage: linden-core serve"));

    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let missing_password = Command::new(binary)
        .args([
            "serve",
            "--hostname",
            "127.0.0.1",
            "--port",
            "0",
            "--database",
        ])
        .arg(&database)
        .env_remove("LINDEN_HTTP_PASSWORD")
        .output()
        .unwrap();
    assert!(!missing_password.status.success());
    assert!(String::from_utf8_lossy(&missing_password.stderr).contains("LINDEN_HTTP_PASSWORD"));
    assert!(!database.exists());

    let invalid_port = Command::new(binary)
        .args(["serve", "--hostname", "127.0.0.1", "--port", "invalid"])
        .env("LINDEN_HTTP_PASSWORD", "fixture-only-password")
        .output()
        .unwrap();
    assert!(!invalid_port.status.success());
    assert!(String::from_utf8_lossy(&invalid_port.stderr).contains("--port must be 0..65535"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn linden_core_process_starts_and_serves_basic_and_active_sessions() {
    let temp = TempDir::new().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let mut child = Command::new(env!("CARGO_BIN_EXE_linden-core"))
        .args([
            "serve",
            "--hostname",
            "127.0.0.1",
            "--port",
            "0",
            "--database",
        ])
        .arg(&database)
        .env("LINDEN_HTTP_PASSWORD", "fixture-only-password")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let child = ChildGuard(child);
    let line = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::task::spawn_blocking(move || {
            let mut line = String::new();
            BufReader::new(stdout).read_line(&mut line).unwrap();
            line
        }),
    )
    .await
    .expect("server start line within five seconds")
    .unwrap();
    let base = line
        .trim()
        .strip_prefix("linden-core listening on ")
        .expect("named linden-core binary announces its bound URL");
    assert!(base.starts_with("http://127.0.0.1:"));
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let mut reachable = false;
    for _ in 0..50 {
        if client
            .get(format!("{base}/api/linden/info"))
            .send()
            .await
            .is_ok()
        {
            reachable = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(reachable, "linden-core must accept loopback connections");

    let unauthenticated = client
        .get(format!("{base}/api/linden/session?active=1"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauthenticated.status(), StatusCode::UNAUTHORIZED);
    let active = client
        .get(format!("{base}/api/linden/session?active=1"))
        .basic_auth("linden", Some("fixture-only-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(active.status(), StatusCode::OK);
    let body: Value = active.json().await.unwrap();
    assert_eq!(body, json!({"data":[]}));
    let ordinary = temp.path().join("ordinary");
    std::fs::create_dir(&ordinary).unwrap();
    let created = client
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some("fixture-only-password"))
        .json(&json!({
            "id":"ses_process",
            "location":{"directory":ordinary.to_string_lossy()}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::OK);
    let created: Value = created.json().await.unwrap();
    assert_eq!(
        created["data"]["directory"],
        ordinary.to_string_lossy().as_ref()
    );
    assert_eq!(created["data"]["id"], "ses_process");
    let fetched = client
        .get(format!("{base}/api/linden/session/ses_process"))
        .basic_auth("linden", Some("fixture-only-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(fetched.status(), StatusCode::OK);
    let fetched: Value = fetched.json().await.unwrap();
    assert_eq!(fetched, created);
    let listed = client
        .get(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some("fixture-only-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(listed.status(), StatusCode::OK);
    let listed: Value = listed.json().await.unwrap();
    assert_eq!(listed["data"][0], created["data"]);
    assert!(database.exists());
    drop(child);
}
