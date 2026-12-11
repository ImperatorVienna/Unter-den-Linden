//! Real CLI and PTY regression with only loopback sockets and temporary work.
// Work folders, files, Git, terminals and moves are coding features.
#![cfg(feature = "coding")]
#![cfg(unix)]

#[path = "support/host.rs"]
mod host;

use host::Host;

use serde_json::{json, Value};
use std::io::{Read, Write};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;
use tempfile::TempDir;
use uuid::Uuid;

const PASSWORD: &str = "fixture-pty-revoke-password";

struct EngineGuard(Child);

impl Drop for EngineGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct PtyGuard(u32);

impl Drop for PtyGuard {
    fn drop(&mut self) {
        if self.0 > 0 && self.0 <= i32::MAX as u32 && process_exists(self.0) {
            unsafe { libc::kill(-(self.0 as i32), libc::SIGKILL) };
        }
    }
}

fn process_exists(pid: u32) -> bool {
    (unsafe { libc::kill(pid as i32, 0) }) == 0
}

fn exchange(stream: &mut Host, request: &Value) -> Value {
    let bytes = serde_json::to_vec(request).unwrap();
    stream
        .write_all(&(bytes.len() as u32).to_be_bytes())
        .unwrap();
    stream.write_all(&bytes).unwrap();
    let mut length = [0u8; 4];
    stream.read_exact(&mut length).unwrap();
    let mut response = vec![0u8; u32::from_be_bytes(length) as usize];
    stream.read_exact(&mut response).unwrap();
    serde_json::from_slice(&response).unwrap()
}

fn pty_url(base: &str, work: &Path, id: Option<&str>) -> reqwest::Url {
    let suffix = id
        .map(|id| format!("/api/linden/terminal/{id}"))
        .unwrap_or_else(|| "/api/linden/terminal".into());
    let mut url = reqwest::Url::parse(&format!("{base}{suffix}")).unwrap();
    url.query_pairs_mut()
        .append_pair("location[directory]", work.to_str().unwrap());
    url
}

async fn create_pty(client: &reqwest::Client, base: &str, work: &Path) -> (String, PtyGuard) {
    let response = client
        .post(pty_url(base, work, None))
        .basic_auth("linden", Some(PASSWORD))
        .json(&json!({"cwd":work}))
        .send()
        .await
        .unwrap();
    assert!(response.status().is_success(), "PTY create: {response:?}");
    let body: Value = response.json().await.unwrap();
    let id = body["data"]["id"].as_str().unwrap().to_owned();
    let pid = body["data"]["pid"].as_u64().unwrap() as u32;
    assert!(process_exists(pid), "new PTY shell must be alive");
    (id, PtyGuard(pid))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn revoke_reply_waits_for_running_pty_and_same_path_regrant_does_not_revive_it() {
    let temp = TempDir::new().unwrap();
    let work = temp.path().join("work");
    std::fs::create_dir(&work).unwrap();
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
        .current_dir(temp.path())
        .env_clear()
        .env("LINDEN_HTTP_PASSWORD", PASSWORD)
        .env(
            "LINDEN_TERMINAL_ENVIRONMENT",
            json!({"PATH":"/usr/bin:/bin","HOME":temp.path(),"SHELL":"/bin/sh"}).to_string(),
        )
        .stderr(Stdio::piped());
    let (child, mut host, base) = host::spawn(&mut command);
    let _engine = EngineGuard(child);
    let client = reqwest::Client::new();
    let first_lease = Uuid::new_v4().to_string();
    let grant =
        json!({"v":1,"id":"grant-first","op":"grant_work_root","lease_id":first_lease,"path":work});
    assert_eq!(exchange(&mut host, &grant)["ok"], true);
    let (old_id, old_pty) = create_pty(&client, &base, &work).await;

    let revoke = json!({"v":1,"id":"revoke-first","op":"revoke_work_root","lease_id":first_lease});
    assert_eq!(exchange(&mut host, &revoke)["ok"], true);
    assert!(
        !process_exists(old_pty.0),
        "successful revoke reply must follow PTY child exit and reaping"
    );

    let second_lease = Uuid::new_v4().to_string();
    let again = json!({"v":1,"id":"grant-second","op":"grant_work_root","lease_id":second_lease,"path":work});
    assert_eq!(exchange(&mut host, &again)["ok"], true);
    let old = client
        .get(pty_url(&base, &work, Some(&old_id)))
        .basic_auth("linden", Some(PASSWORD))
        .send()
        .await
        .unwrap();
    if old.status().is_success() {
        let body: Value = old.json().await.unwrap();
        assert_eq!(body["data"]["status"], "exited");
    } else {
        assert_eq!(old.status(), reqwest::StatusCode::NOT_FOUND);
    }
    assert!(
        !process_exists(old_pty.0),
        "old PTY must stay stopped after renewal"
    );

    // DELETE and host revoke may overlap. The terminal must stay in the active
    // lifecycle registry until its worker has confirmed exit.
    let (second_id, second_pty) = create_pty(&client, &base, &work).await;
    let delete_client = client.clone();
    let delete_url = pty_url(&base, &work, Some(&second_id));
    let deletion = tokio::spawn(async move {
        delete_client
            .delete(delete_url)
            .basic_auth("linden", Some(PASSWORD))
            .send()
            .await
            .unwrap()
            .status()
    });
    tokio::task::yield_now().await;
    let revoke_second =
        json!({"v":1,"id":"revoke-second","op":"revoke_work_root","lease_id":second_lease});
    assert_eq!(exchange(&mut host, &revoke_second)["ok"], true);
    assert!(
        !process_exists(second_pty.0),
        "revoke must drain a concurrent DELETE"
    );
    assert!(matches!(
        deletion.await.unwrap(),
        reqwest::StatusCode::NO_CONTENT
            | reqwest::StatusCode::SERVICE_UNAVAILABLE
            | reqwest::StatusCode::NOT_FOUND
    ));

    // A create request that was authorized before revoke must either fail or
    // have its child reaped before the revoke response is delivered.
    let third_lease = Uuid::new_v4().to_string();
    let third =
        json!({"v":1,"id":"grant-third","op":"grant_work_root","lease_id":third_lease,"path":work});
    assert_eq!(exchange(&mut host, &third)["ok"], true);
    let create_client = client.clone();
    let create_url = pty_url(&base, &work, None);
    let create_work = work.clone();
    let creation = tokio::spawn(async move {
        let response = create_client
            .post(create_url)
            .basic_auth("linden", Some(PASSWORD))
            .json(&json!({"cwd":create_work}))
            .send()
            .await
            .unwrap();
        let status = response.status();
        let body: Value = response.json().await.unwrap();
        (status, body)
    });
    tokio::task::yield_now().await;
    let revoke_third =
        json!({"v":1,"id":"revoke-third","op":"revoke_work_root","lease_id":third_lease});
    assert_eq!(exchange(&mut host, &revoke_third)["ok"], true);
    let (status, body) = creation.await.unwrap();
    if status.is_success() {
        let pid = body["data"]["pid"].as_u64().unwrap() as u32;
        let _cleanup = PtyGuard(pid);
        assert!(
            !process_exists(pid),
            "revoke must drain a concurrent create"
        );
    } else {
        assert_eq!(status, reqwest::StatusCode::SERVICE_UNAVAILABLE);
    }

    // Ending the sole host channel has no reply, but it must revoke every
    // remaining lease and actively stop its already-running shell.
    let fourth_lease = Uuid::new_v4().to_string();
    let fourth = json!({"v":1,"id":"grant-fourth","op":"grant_work_root","lease_id":fourth_lease,"path":work});
    assert_eq!(exchange(&mut host, &fourth)["ok"], true);
    let (_, fourth_pty) = create_pty(&client, &base, &work).await;
    host.close_input();
    tokio::time::timeout(Duration::from_secs(3), async {
        while process_exists(fourth_pty.0) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("ending the host channel must stop and reap the PTY shell");
}
