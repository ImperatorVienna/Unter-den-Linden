// Work folders, files, Git, terminals and moves are coding features.
#![cfg(feature = "coding")]
#![cfg(unix)]

use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use base64::Engine;
use linden_server::{router, PreSessionWorkGrants, ServerState};
use linden_session_store::{CoreSessionMode, CreateSession, NewMessage, SessionStore};
use serde_json::{json, Value};
use std::io::Write;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::process::{Command, Stdio};
use tower::ServiceExt;

fn git(storage: &Path, args: &[&str], input: Option<&[u8]>) -> String {
    let mut child = Command::new("/usr/bin/git")
        .arg(format!("--git-dir={}", storage.display()))
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    if let Some(input) = input {
        child.stdin.take().unwrap().write_all(input).unwrap();
    }
    let output = child.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

fn pinned_snapshot(storage: &Path, work: &Path, message: &str, phase: &str, text: &str) -> Value {
    let blob = git(
        storage,
        &["hash-object", "-w", "--stdin"],
        Some(text.as_bytes()),
    );
    let entry = format!("100644 blob {blob}\tnote.txt\n");
    let tree = git(storage, &["mktree"], Some(entry.as_bytes()));
    let reference = format!("refs/linden/snapshots/ses_core_diff/{message}/{phase}");
    git(storage, &["update-ref", &reference, &tree], None);
    let metadata = std::fs::metadata(work).unwrap();
    json!({
        "root":work.to_str().unwrap(),
        "scope":work.to_str().unwrap(),
        "tree":tree,
        "files":[{"path":"note.txt","mode":33188,"oid":blob}],
        "identity":{
            "root_dev":metadata.dev(),"root_ino":metadata.ino(),
            "scope_dev":metadata.dev(),"scope_ino":metadata.ino()
        },
        "storage":storage.to_str().unwrap(),
        "source_git":false
    })
}

async fn send(app: &axum::Router, path: &str, auth: bool) -> (StatusCode, Value) {
    let mut request = Request::builder().method(Method::GET).uri(path);
    if auth {
        let encoded = base64::engine::general_purpose::STANDARD.encode("linden:fixture-password");
        request = request.header(header::AUTHORIZATION, format!("Basic {encoded}"));
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

#[tokio::test]
async fn work_diff_uses_host_lease_and_engine_snapshot_without_user_git() {
    // This integration binary has one test, so its process environment is not
    // shared with another test in this binary. The core must use this host path.
    std::env::set_var("npm_config_git", "/usr/bin/git");
    let temp = tempfile::tempdir().unwrap();
    let work = temp.path().join("plain-folder");
    std::fs::create_dir(&work).unwrap();
    assert!(!work.join(".git").exists());
    let storage = temp.path().join("engine-snapshots.git");
    let init = Command::new("/usr/bin/git")
        .args(["init", "--bare", "-q"])
        .arg(&storage)
        .output()
        .unwrap();
    assert!(init.status.success());
    let database = temp.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&database).unwrap();
    let directory = work.to_str().unwrap().to_owned();
    for (id, mode) in [
        ("ses_core_diff", CoreSessionMode::Work),
        ("ses_chat_diff", CoreSessionMode::Chat),
    ] {
        store
            .create_core_session(
                CreateSession {
                    id: id.into(),
                    parent_id: None,
                    directory: Some(directory.clone()),
                    title: None,
                    permissions: None,
                    metadata: None,
                    now_ms: 1,
                },
                Some((
                    &linden_session_store::SessionWorkspace {
                        folders: if mode == CoreSessionMode::Work {
                            vec![directory.clone()]
                        } else {
                            Vec::new()
                        },
                        ..Default::default()
                    },
                    &serde_json::json!([]),
                )),
            )
            .unwrap();
    }
    let grants = PreSessionWorkGrants::default();
    let root = work.clone();
    let app = router(
        ServerState::new(
            store,
            "fixture-password".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap()
        .with_pre_session_work_grants(grants.clone())
        .with_prompt_attachment_roots(move |session| {
            if session.id == "ses_core_diff" {
                vec![root.clone()]
            } else {
                Vec::new()
            }
        }),
    );
    let route = "/api/linden/session/ses_core_diff/diff";
    assert_eq!(send(&app, route, false).await.0, StatusCode::UNAUTHORIZED);
    assert_eq!(
        send(&app, route, true).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    let lease = grants.grant(&work).unwrap();
    assert_eq!(
        send(&app, route, true).await,
        (StatusCode::OK, json!({"data":[]}))
    );
    assert_eq!(
        send(&app, "/api/linden/session/ses_chat_diff/diff", true)
            .await
            .0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    let before = pinned_snapshot(&storage, &work, "msg_one", "before", "old\n");
    let after = pinned_snapshot(&storage, &work, "msg_one", "after", "new\n");
    let mut writer = SessionStore::open(&database).unwrap();
    writer
        .record_message(
            NewMessage {
                id: "msg_one".into(),
                session_id: "ses_core_diff".into(),
                kind: "user".into(),
                body: json!({"id":"msg_one","type":"user","text":"edit"}),
                created_at_ms: 2,
            },
            2,
        )
        .unwrap();
    writer
        .git_snapshot_before("ses_core_diff", "msg_one", &directory, &before)
        .unwrap();
    writer
        .git_snapshot_after("ses_core_diff", "msg_one", &after)
        .unwrap();
    let (status, body) = send(&app, &format!("{route}?context=0"), true).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"][0]["file"], "note.txt");
    assert_eq!(body["data"][0]["status"], "modified");
    assert_eq!(body["data"][0]["additions"], 1);
    assert_eq!(body["data"][0]["deletions"], 1);
    assert!(body["data"][0]["patch"].as_str().unwrap().contains("+new"));
    assert!(!work.join(".git").exists());
    assert_eq!(
        send(&app, &format!("{route}?from=msg_unknown"), true)
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    drop(lease);
    assert_eq!(
        send(&app, route, true).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
}
