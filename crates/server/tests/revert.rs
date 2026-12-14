use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::Router;
use base64::Engine;
use linden_server::{router, ServerState};
use linden_session_store::{CoreSessionMode, CreateSession, NewMessage, SessionStore};
use serde_json::{json, Value};
use std::path::Path;
use tower::ServiceExt;

fn app(database: &Path) -> Router {
    router(
        ServerState::new(
            SessionStore::open(database).unwrap(),
            "revert-password".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap(),
    )
}

fn request(method: Method, path: &str, body: Option<Value>) -> Request<Body> {
    let credential = base64::engine::general_purpose::STANDARD.encode("linden:revert-password");
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Basic {credential}"));
    let payload = if let Some(body) = body {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
        Body::from(body.to_string())
    } else {
        Body::empty()
    };
    builder.body(payload).unwrap()
}

async fn send(
    app: &Router,
    method: Method,
    path: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(request(method, path, body))
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 2 * 1024 * 1024)
        .await
        .unwrap();
    (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
}

fn create(store: &mut SessionStore, id: &str, directory: &Path, mode: CoreSessionMode) {
    store
        .create_core_session(
            CreateSession {
                id: id.into(),
                parent_id: None,
                directory: Some(directory.to_str().unwrap().into()),
                title: None,
                permissions: None,
                metadata: None,
                now_ms: 1,
            },
            Some((
                &linden_session_store::SessionWorkspace {
                    folders: if mode == CoreSessionMode::Work {
                        vec![directory.to_str().unwrap().to_owned()]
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

fn record(store: &mut SessionStore, session: &str, id: &str, kind: &str, body: Value) {
    store
        .record_message(
            NewMessage {
                id: id.into(),
                session_id: session.into(),
                kind: kind.into(),
                body,
                created_at_ms: 3,
            },
            3,
        )
        .unwrap();
}

#[tokio::test]
async fn core_history_rewind_requires_explicit_no_files_and_persists_commit() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&database).unwrap();
    create(&mut store, "ses_rewind", temp.path(), CoreSessionMode::Chat);
    record(
        &mut store,
        "ses_rewind",
        "msg_first",
        "user",
        json!({"text":"first"}),
    );
    record(
        &mut store,
        "ses_rewind",
        "msg_second",
        "user",
        json!({"text":"second"}),
    );
    drop(store);
    let server = app(&database);
    let stage = "/api/linden/session/ses_rewind/revert/stage";
    let clear = "/api/linden/session/ses_rewind/revert";
    let commit = "/api/linden/session/ses_rewind/revert/commit";

    for body in [
        json!({"messageID":"msg_second"}),
        json!({"messageID":"msg_second","files":true}),
    ] {
        let (status, _) = send(&server, Method::POST, stage, Some(body)).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    }
    let (status, staged) = send(
        &server,
        Method::POST,
        stage,
        Some(json!({"messageID":"msg_second","files":false})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{staged}");
    assert_eq!(staged["data"], json!({"messageID":"msg_second","files":[]}));
    let (status, reloaded) = send(&app(&database), Method::GET, clear, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(reloaded["data"], staged["data"]);
    assert_eq!(
        SessionStore::open(&database)
            .unwrap()
            .core_revert_boundary("ses_rewind")
            .unwrap()
            .as_deref(),
        Some("msg_second")
    );

    let (status, _) = send(&server, Method::DELETE, clear, None).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(
        SessionStore::open(&database)
            .unwrap()
            .core_revert_boundary("ses_rewind")
            .unwrap(),
        None
    );
    let (status, cleared) = send(&server, Method::GET, clear, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cleared["data"], Value::Null);
    let (status, _) = send(
        &server,
        Method::POST,
        stage,
        Some(json!({"messageID":"msg_second","files":false})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send(&server, Method::POST, commit, None).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let store = SessionStore::open(&database).unwrap();
    assert_eq!(
        store
            .messages("ses_rewind")
            .unwrap()
            .iter()
            .map(|item| item.id.as_str())
            .collect::<Vec<_>>(),
        vec!["msg_first"]
    );
    assert_eq!(store.core_revert_boundary("ses_rewind").unwrap(), None);
}

#[tokio::test]
async fn core_history_rewind_rejects_file_changes_and_tool_history() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&database).unwrap();
    create(
        &mut store,
        "ses_changed",
        temp.path(),
        CoreSessionMode::Work,
    );
    record(
        &mut store,
        "ses_changed",
        "msg_user",
        "user",
        json!({"text":"work"}),
    );
    store
        .git_snapshot_before(
            "ses_changed",
            "msg_user",
            temp.path().to_str().unwrap(),
            &json!({"head":"before"}),
        )
        .unwrap();
    store
        .git_snapshot_after("ses_changed", "msg_user", &json!({"head":"after"}))
        .unwrap();
    create(&mut store, "ses_tool", temp.path(), CoreSessionMode::Chat);
    record(
        &mut store,
        "ses_tool",
        "msg_user_tool",
        "user",
        json!({"text":"tool"}),
    );
    record(
        &mut store,
        "ses_tool",
        "msg_tool",
        "tool",
        json!({"name":"shell","result":"ok"}),
    );
    drop(store);
    let server = app(&database);
    for (session, message) in [("ses_changed", "msg_user"), ("ses_tool", "msg_user_tool")] {
        let path = format!("/api/linden/session/{session}/revert/stage");
        let (status, _) = send(
            &server,
            Method::POST,
            &path,
            Some(json!({"messageID":message,"files":false})),
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{session}");
        assert_eq!(
            SessionStore::open(&database)
                .unwrap()
                .core_revert_boundary(session)
                .unwrap(),
            None
        );
    }
}

// Restoring files with a rewind is a coding feature.
#[cfg(all(unix, feature = "coding"))]
mod file_rewind {
    use super::*;
    use linden_server::PreSessionWorkGrants;
    use linden_session_store::CoreFileRevertState;
    use sha1::{Digest, Sha1};
    use std::io::Write;
    use std::os::unix::fs::MetadataExt;
    use std::process::{Command, Stdio};

    static TEST_ENV: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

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
        String::from_utf8(output.stdout).unwrap().trim().into()
    }

    fn pinned(
        storage: &Path,
        work: &Path,
        phase: &str,
        files: &[(&str, &str)],
        source_git: bool,
    ) -> Value {
        let mut entries = Vec::new();
        let mut manifest = Vec::new();
        for (path, text) in files {
            let oid = git(
                storage,
                &["hash-object", "-w", "--stdin"],
                Some(text.as_bytes()),
            );
            entries.push(format!("100644 blob {oid}\t{path}\n"));
            manifest.push(json!({"path":path,"mode":33188,"oid":oid}));
        }
        let tree = git(storage, &["mktree"], Some(entries.concat().as_bytes()));
        git(
            storage,
            &[
                "update-ref",
                &format!("refs/linden/snapshots/ses_file_rewind/msg_work/{phase}"),
                &tree,
            ],
            None,
        );
        let meta = std::fs::metadata(work).unwrap();
        json!({
            "root":work.to_str().unwrap(),"scope":work.to_str().unwrap(),
            "tree":tree,"files":manifest,
            "identity":{
                "root_dev":meta.dev(),"root_ino":meta.ino(),
                "scope_dev":meta.dev(),"scope_ino":meta.ino()
            },
            "storage":storage.to_str().unwrap(),"source_git":source_git
        })
    }

    fn setup_work(
        temp: &tempfile::TempDir,
        source_git: bool,
    ) -> (
        std::path::PathBuf,
        std::path::PathBuf,
        Value,
        Value,
        Router,
        PreSessionWorkGrants,
    ) {
        let work = temp.path().join("work");
        std::fs::create_dir(&work).unwrap();
        if source_git {
            assert!(Command::new("/usr/bin/git")
                .args(["init", "-q"])
                .arg(&work)
                .status()
                .unwrap()
                .success());
        }
        let data_root = temp.path().join("data");
        std::fs::create_dir(&data_root).unwrap();
        // This integration binary contains no other file-capture tests; the
        // environment supplies only a local Git executable and isolated data.
        std::env::set_var("npm_config_git", "/usr/bin/git");
        std::env::set_var("XDG_DATA_HOME", &data_root);
        let digest = Sha1::digest(work.to_str().unwrap().as_bytes());
        let storage = data_root
            .join("unter-den-linden/snapshot")
            .join(format!("{digest:x}-sha1"));
        std::fs::create_dir_all(storage.parent().unwrap()).unwrap();
        assert!(Command::new("/usr/bin/git")
            .args(["init", "--bare", "-q"])
            .arg(&storage)
            .status()
            .unwrap()
            .success());
        let before = pinned(
            &storage,
            &work,
            "before",
            &[("one.txt", "old one\n"), ("two.txt", "old two\n")],
            source_git,
        );
        let after = pinned(
            &storage,
            &work,
            "after",
            &[("one.txt", "new one\n"), ("two.txt", "new two\n")],
            source_git,
        );
        std::fs::write(work.join("one.txt"), "new one\n").unwrap();
        std::fs::write(work.join("two.txt"), "new two\n").unwrap();
        let database = temp.path().join("sessions.sqlite");
        let mut store = SessionStore::open(&database).unwrap();
        create(&mut store, "ses_file_rewind", &work, CoreSessionMode::Work);
        record(
            &mut store,
            "ses_file_rewind",
            "msg_work",
            "user",
            json!({"text":"edit both files"}),
        );
        store
            .git_snapshot_before(
                "ses_file_rewind",
                "msg_work",
                work.to_str().unwrap(),
                &before,
            )
            .unwrap();
        store
            .git_snapshot_after("ses_file_rewind", "msg_work", &after)
            .unwrap();
        let grants = PreSessionWorkGrants::default();
        let callback_root = work.clone();
        let server = router(
            ServerState::new(store, "revert-password".into(), "http://127.0.0.1:0".into())
                .unwrap()
                .with_pre_session_work_grants(grants.clone())
                .with_prompt_attachment_roots(move |_| vec![callback_root.clone()]),
        );
        (database, work, before, after, server, grants)
    }

    #[tokio::test]
    async fn files_true_restores_and_cancels_or_commits_in_plain_and_git_folders() {
        let _env = TEST_ENV.lock().await;
        for source_git in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            let (database, work, _before, _after, server, grants) = setup_work(&temp, source_git);
            let stage = "/api/linden/session/ses_file_rewind/revert/stage";
            let status = send(
                &server,
                Method::POST,
                stage,
                Some(json!({"messageID":"msg_work","files":true})),
            )
            .await
            .0;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert!(
                !SessionStore::open(&database)
                    .unwrap()
                    .get_session("ses_file_rewind")
                    .unwrap()
                    .unwrap()
                    .staged_revert
            );
            let _lease = grants.grant(&work).unwrap();
            let (status, staged) = send(
                &server,
                Method::POST,
                stage,
                Some(json!({"messageID":"msg_work","files":true})),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{staged}");
            assert_eq!(staged["data"]["files"].as_array().unwrap().len(), 2);
            assert_eq!(std::fs::read(work.join("one.txt")).unwrap(), b"old one\n");
            assert_eq!(std::fs::read(work.join("two.txt")).unwrap(), b"old two\n");
            let (status, got) = send(
                &app(&database),
                Method::GET,
                "/api/linden/session/ses_file_rewind/revert",
                None,
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{got}");
            assert_eq!(got["data"], staged["data"]);
            let (status, clear) = send(
                &server,
                Method::DELETE,
                "/api/linden/session/ses_file_rewind/revert",
                None,
            )
            .await;
            assert_eq!(status, StatusCode::NO_CONTENT, "{clear}");
            assert_eq!(std::fs::read(work.join("one.txt")).unwrap(), b"new one\n");
            assert_eq!(std::fs::read(work.join("two.txt")).unwrap(), b"new two\n");
            assert_eq!(
                SessionStore::open(&database)
                    .unwrap()
                    .messages("ses_file_rewind")
                    .unwrap()
                    .len(),
                1
            );
            let (status, body) = send(
                &server,
                Method::POST,
                stage,
                Some(json!({"messageID":"msg_work","files":true})),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{body}");
            let (status, body) = send(
                &server,
                Method::POST,
                "/api/linden/session/ses_file_rewind/revert/commit",
                None,
            )
            .await;
            assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
            assert_eq!(std::fs::read(work.join("one.txt")).unwrap(), b"old one\n");
            assert_eq!(std::fs::read(work.join("two.txt")).unwrap(), b"old two\n");
            assert!(SessionStore::open(&database)
                .unwrap()
                .messages("ses_file_rewind")
                .unwrap()
                .is_empty());
        }
    }

    #[tokio::test]
    async fn partial_crash_state_recovers_both_directions_and_rejects_unrelated_edits() {
        let _env = TEST_ENV.lock().await;
        let temp = tempfile::tempdir().unwrap();
        let (database, work, before, after, server, grants) = setup_work(&temp, false);
        let _lease = grants.grant(&work).unwrap();
        let staged = CoreFileRevertState {
            message_id: "msg_work".into(),
            files: vec!["one.txt".into(), "two.txt".into()],
            clear: after.clone(),
            target: before.clone(),
        };
        SessionStore::open(&database)
            .unwrap()
            .stage_core_file_revert("ses_file_rewind", &staged, 5)
            .unwrap();
        std::fs::write(work.join("one.txt"), "old one\n").unwrap();
        let (status, body) = send(
            &server,
            Method::DELETE,
            "/api/linden/session/ses_file_rewind/revert",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
        assert_eq!(std::fs::read(work.join("one.txt")).unwrap(), b"new one\n");
        assert_eq!(std::fs::read(work.join("two.txt")).unwrap(), b"new two\n");

        SessionStore::open(&database)
            .unwrap()
            .stage_core_file_revert("ses_file_rewind", &staged, 6)
            .unwrap();
        std::fs::write(work.join("one.txt"), "old one\n").unwrap();
        std::fs::write(work.join("two.txt"), "third-party edit\n").unwrap();
        let (status, _) = send(
            &server,
            Method::POST,
            "/api/linden/session/ses_file_rewind/revert/commit",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(SessionStore::open(&database)
            .unwrap()
            .core_file_revert_state("ses_file_rewind")
            .unwrap()
            .is_some());
        std::fs::write(work.join("two.txt"), "new two\n").unwrap();
        let (status, body) = send(
            &server,
            Method::POST,
            "/api/linden/session/ses_file_rewind/revert/commit",
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
        assert_eq!(std::fs::read(work.join("one.txt")).unwrap(), b"old one\n");
        assert_eq!(std::fs::read(work.join("two.txt")).unwrap(), b"old two\n");
        assert!(SessionStore::open(&database)
            .unwrap()
            .messages("ses_file_rewind")
            .unwrap()
            .is_empty());
    }
    #[tokio::test]
    async fn approved_shell_turn_can_restore_files_and_remove_its_request() {
        use linden_tool_api::RequestKind;

        let _env = TEST_ENV.lock().await;
        for source_git in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            let (database, work, _before, _after, server, grants) = setup_work(&temp, source_git);
            let mut store = SessionStore::open(&database).unwrap();
            record(
                &mut store,
                "ses_file_rewind",
                "msg_call",
                "assistant",
                json!({
                    "executor":{"version":1},
                    "parts":[{"type":"tool_call","id":"call_1","name":"shell",
                        "input":{"command":"write fixture files"}}],
                    "finish_reason":"tool_calls","usage":null,"cost":0.0,
                    "time":{"completed":3}
                }),
            );
            let attempt_id = "req:msg_call:call_1";
            store
                .begin_tool_attempt("ses_file_rewind", attempt_id, None)
                .unwrap();
            let approval = store
                .record_tool_pause(
                    "ses_file_rewind",
                    attempt_id,
                    RequestKind::Permission,
                    json!({"tool_call":{"id":"call_1","name":"shell",
                        "input":{"command":"write fixture files"}}}),
                    4,
                )
                .unwrap();
            store
                .resolve_request(
                    "ses_file_rewind",
                    &approval.id,
                    json!({"decision":"once"}),
                    5,
                )
                .unwrap();
            store
                .begin_tool_attempt("ses_file_rewind", attempt_id, Some(&approval.id))
                .unwrap();
            store
                .record_message(
                    NewMessage {
                        id: "msg_result".into(),
                        session_id: "ses_file_rewind".into(),
                        kind: "tool".into(),
                        body: json!({
                            "executor":{"version":1},"tool_call_id":"call_1","name":"shell",
                            "result":{"output":"ok"},"is_error":false,
                            "time":{"completed":6}
                        }),
                        created_at_ms: 6,
                    },
                    6,
                )
                .unwrap();
            drop(store);
            let _lease = grants.grant(&work).unwrap();
            let (status, body) = send(
                &server,
                Method::POST,
                "/api/linden/session/ses_file_rewind/revert/stage",
                Some(json!({"messageID":"msg_work","files":true})),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{body}");
            assert_eq!(std::fs::read(work.join("one.txt")).unwrap(), b"old one\n");
            let (status, body) = send(
                &server,
                Method::POST,
                "/api/linden/session/ses_file_rewind/revert/commit",
                None,
            )
            .await;
            assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
            let store = SessionStore::open(&database).unwrap();
            assert!(store.messages("ses_file_rewind").unwrap().is_empty());
            assert!(store
                .request("ses_file_rewind", &approval.id)
                .unwrap()
                .is_none());
            assert!(store
                .tool_attempt("ses_file_rewind", attempt_id)
                .unwrap()
                .is_none());
            assert_eq!(std::fs::read(work.join("two.txt")).unwrap(), b"old two\n");
        }
    }
}
