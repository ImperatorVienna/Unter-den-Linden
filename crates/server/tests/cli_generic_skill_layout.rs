//! Generic clients may place XDG config/data directly under their current
//! directory. That alone must not activate the old desktop account layout.

use axum::http::StatusCode;
use serde_json::{json, Value};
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
async fn generic_xdg_layout_keeps_account_skill_but_cwd_needs_host_grant() {
    let temp = TempDir::new().unwrap();
    let root = temp.path();
    let skill = root.join("library/example-skill");
    let account_skill = root.join("config/linden/skills/account-skill");
    std::fs::create_dir_all(&skill).unwrap();
    std::fs::create_dir_all(&account_skill).unwrap();
    std::fs::create_dir_all(root.join("config/linden")).unwrap();
    std::fs::write(
        account_skill.join("SKILL.md"),
        "---\nname: account-skill\n---\nACCOUNT_SKILL_LOADED\n",
    )
    .unwrap();
    std::fs::create_dir_all(root.join("data")).unwrap();
    std::fs::write(
        skill.join("SKILL.md"),
        "---\nname: example-skill\ndescription: Fixture skill\n---\nLINDEN_SKILL_LOADED\n",
    )
    .unwrap();
    std::fs::write(
        root.join("config/linden/linden.jsonc"),
        json!({"skills":[skill]}).to_string(),
    )
    .unwrap();

    let mut child = Command::new(env!("CARGO_BIN_EXE_linden-core"))
        .args(["serve", "--hostname", "127.0.0.1", "--port", "0"])
        .current_dir(root)
        .env_clear()
        .env("XDG_CONFIG_HOME", root.join("config"))
        .env("XDG_DATA_HOME", root.join("data"))
        .env("LINDEN_HTTP_PASSWORD", "fixture-password")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let _child = ChildGuard(child);
    let line = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::task::spawn_blocking(move || {
            let mut line = String::new();
            BufReader::new(stdout).read_line(&mut line).unwrap();
            line
        }),
    )
    .await
    .expect("generic XDG client must start")
    .unwrap();
    let base = line
        .trim()
        .strip_prefix("linden-core listening on ")
        .expect("engine readiness line");
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let info = client
        .get(format!("{base}/api/linden/info"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(info.status(), StatusCode::OK);
    let catalog = client
        .get(format!("{base}/api/linden/skill"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(catalog.status(), StatusCode::OK);
    let body: Value = catalog.json().await.unwrap();
    let skills = body["data"].as_array().unwrap();
    assert!(skills.iter().any(|item| item["name"] == "account-skill"
        && item["content"]
            .as_str()
            .is_some_and(|text| text.contains("ACCOUNT_SKILL_LOADED"))));
    assert!(!skills.iter().any(|item| item["name"] == "example-skill"));
}
