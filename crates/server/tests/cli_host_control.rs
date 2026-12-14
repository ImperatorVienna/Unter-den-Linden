// Work-root grants and the Git routes they open are coding features.
#![cfg(feature = "coding")]

#[path = "support/host.rs"]
mod host;

use host::Host;
use serde_json::{json, Value};
use std::process::{Child, Command, Stdio};
use std::time::Duration;
use tempfile::TempDir;
use uuid::Uuid;

struct ChildGuard(Child);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn exchange(host: &mut Host, request: &Value) -> Value {
    host.exchange(request)
}

async fn vcs(base: &str, path: &std::path::Path) -> reqwest::StatusCode {
    let mut url = reqwest::Url::parse(&format!("{base}/api/linden/git")).unwrap();
    url.query_pairs_mut()
        .append_pair("location[directory]", path.to_str().unwrap());
    reqwest::Client::new()
        .get(url)
        .basic_auth("linden", Some("fixture-control-password"))
        .send()
        .await
        .unwrap()
        .status()
}

#[tokio::test]
async fn host_channel_grants_and_revokes_exact_work_root_and_its_end_stops_engine() {
    let temp = TempDir::new().unwrap();
    let work = temp.path().join("work");
    std::fs::create_dir(&work).unwrap();
    let ungranted = temp.path().join("ungranted");
    std::fs::create_dir(&ungranted).unwrap();
    let record = temp.path().join("record");
    std::fs::create_dir(&record).unwrap();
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
        .env("npm_config_git", "/usr/bin/git")
        .env("LINDEN_HTTP_PASSWORD", "fixture-control-password")
        .stderr(Stdio::piped());
    let (child, mut host, base) = host::spawn(&mut command);
    let child_guard = ChildGuard(child);
    // Basic may create a chat session but cannot confer workspace authority.
    let created = reqwest::Client::new()
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some("fixture-control-password"))
        .json(&json!({"id":"ses_no_authority","location":{"directory":record},"title":"untrusted record"}))
        .send()
        .await
        .unwrap();
    assert!(
        created.status().is_success(),
        "session.create remains available"
    );
    assert_eq!(
        vcs(&base, &ungranted).await,
        reqwest::StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        vcs(&base, &work).await,
        reqwest::StatusCode::SERVICE_UNAVAILABLE
    );
    let lease = Uuid::new_v4().to_string();
    let grant = json!({"v":1,"id":"grant-1","op":"grant_work_root","lease_id":lease,"path":work});
    assert_eq!(exchange(&mut host, &grant)["ok"], true);
    assert_eq!(vcs(&base, &work).await, reqwest::StatusCode::OK);
    let denied = reqwest::Client::new()
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some("fixture-control-password"))
        .json(&json!({"id":"ses_ungranted","folders":[ungranted]}))
        .send()
        .await
        .unwrap();
    assert_eq!(denied.status(), reqwest::StatusCode::OK);
    assert_eq!(
        vcs(&base, &ungranted).await,
        reqwest::StatusCode::SERVICE_UNAVAILABLE
    );
    let work_session = reqwest::Client::new()
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some("fixture-control-password"))
        .json(&json!({"id":"ses_work","folders":[work]}))
        .send()
        .await
        .unwrap();
    assert_eq!(work_session.status(), reqwest::StatusCode::OK);
    let moved = reqwest::Client::new()
        .put(format!("{base}/api/linden/session/ses_work/workspace"))
        .basic_auth("linden", Some("fixture-control-password"))
        .json(&json!({"folders":[work,ungranted],"current":ungranted}))
        .send()
        .await
        .unwrap();
    assert_eq!(moved.status(), reqwest::StatusCode::OK);
    assert_eq!(
        vcs(&base, &ungranted).await,
        reqwest::StatusCode::SERVICE_UNAVAILABLE
    );
    let revoke = json!({"v":1,"id":"revoke-1","op":"revoke_work_root","lease_id":lease});
    assert_eq!(exchange(&mut host, &revoke)["ok"], true);
    assert_eq!(
        vcs(&base, &work).await,
        reqwest::StatusCode::SERVICE_UNAVAILABLE
    );
    let grant_again = json!({"v":1,"id":"grant-2","op":"grant_work_root","lease_id":Uuid::new_v4().to_string(),"path":work});
    assert_eq!(exchange(&mut host, &grant_again)["ok"], true);
    assert_eq!(vcs(&base, &work).await, reqwest::StatusCode::OK);
    // Ending the sole host channel revokes every lease, then the engine
    // exits: it has no host left to serve.
    host.close_input();
    let mut child = child_guard;
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let status = loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            break status;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "closing the sole host channel must stop the engine"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert!(status.success());
}
