use linden_session_store::{
    AdmitInbox, CoreSessionMode, CreateSession, Delivery, ForkCoreSession, InboxKind, NewMessage,
    NewRequest, RequestKind, SessionStore, SessionWorkspace, StoreError,
};
use serde_json::{json, Value};
use std::path::Path;

fn create(store: &mut SessionStore, id: &str, directory: &Path, mode: CoreSessionMode) {
    let workspace = SessionWorkspace {
        folders: if mode == CoreSessionMode::Work {
            vec![directory.to_str().unwrap().into()]
        } else {
            Vec::new()
        },
        ..SessionWorkspace::default()
    };
    store
        .create_core_session(
            CreateSession {
                id: id.into(),
                parent_id: None,
                directory: Some(directory.to_str().unwrap().into()),
                title: Some("Retained title".into()),
                permissions: None,
                metadata: Some(json!({"owner":"retained"})),
                now_ms: 1,
            },
            Some((&workspace, &json!([{"action":"read","effect":"ask"}]))),
        )
        .unwrap();
}

fn record(store: &mut SessionStore, session: &str, id: &str, kind: &str, body: Value, at: i64) {
    store
        .record_message(
            NewMessage {
                id: id.into(),
                session_id: session.into(),
                kind: kind.into(),
                body,
                created_at_ms: at,
            },
            at,
        )
        .unwrap();
}

fn user(store: &mut SessionStore, session: &str, id: &str, at: i64) {
    record(store, session, id, "user", json!({"text":id}), at);
}

fn assistant(store: &mut SessionStore, session: &str, id: &str, at: i64) {
    record(
        store,
        session,
        id,
        "assistant",
        json!({
            "executor":{"version":1},
            "parts":[{"type":"text","id":null,"text":"answer"}],
            "finish_reason":"stop",
            "usage":null,
            "cost":0.0,
            "time":{"completed":at}
        }),
        at,
    );
}

fn ids(store: &SessionStore, session: &str) -> Vec<String> {
    store
        .messages(session)
        .unwrap()
        .into_iter()
        .map(|message| message.id)
        .collect()
}

fn unchanged_snapshot(store: &mut SessionStore, session: &str, message: &str, dir: &Path) {
    let state = json!({
        "root":dir.to_str().unwrap(),
        "scope":dir.to_str().unwrap(),
        "tree":"0123456789abcdef",
        "files":[]
    });
    store
        .git_snapshot_before(session, message, dir.to_str().unwrap(), &state)
        .unwrap();
    store.git_snapshot_after(session, message, &state).unwrap();
}

#[test]
fn stage_clear_commit_survive_restart_and_remove_only_suffix_snapshots() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("rewind.sqlite");
    let mut store = SessionStore::open(&database).unwrap();
    create(&mut store, "ses_work", temp.path(), CoreSessionMode::Work);
    store
        .switch_core_model_when_idle("ses_work", "chosen-model", 1)
        .unwrap();
    user(&mut store, "ses_work", "msg_one", 2);
    assistant(&mut store, "ses_work", "msg_two", 3);
    user(&mut store, "ses_work", "msg_three", 4);
    assistant(&mut store, "ses_work", "msg_four", 5);
    unchanged_snapshot(&mut store, "ses_work", "msg_one", temp.path());
    unchanged_snapshot(&mut store, "ses_work", "msg_three", temp.path());
    let cursor = store.journal_since(None, 8).unwrap().cursor;

    store
        .stage_core_revert("ses_work", "msg_three", 10)
        .unwrap();
    assert!(
        store
            .get_session("ses_work")
            .unwrap()
            .unwrap()
            .staged_revert
    );
    assert_eq!(
        store.core_revert_boundary("ses_work").unwrap().as_deref(),
        Some("msg_three")
    );
    drop(store);

    let mut store = SessionStore::open(&database).unwrap();
    assert_eq!(
        store.core_revert_boundary("ses_work").unwrap().as_deref(),
        Some("msg_three")
    );
    assert_eq!(ids(&store, "ses_work").len(), 4);
    assert!(store.clear_core_revert("ses_work", 11).unwrap());
    assert!(
        !store
            .get_session("ses_work")
            .unwrap()
            .unwrap()
            .staged_revert
    );
    assert!(store
        .git_snapshot("ses_work", "msg_three")
        .unwrap()
        .is_some());
    assert_eq!(ids(&store, "ses_work").len(), 4);

    store
        .stage_core_revert("ses_work", "msg_three", 12)
        .unwrap();
    assert_eq!(
        store.commit_core_revert("ses_work", 13).unwrap(),
        Some("msg_three".into())
    );
    assert_eq!(ids(&store, "ses_work"), ["msg_one", "msg_two"]);
    assert!(store.git_snapshot("ses_work", "msg_one").unwrap().is_some());
    assert!(store
        .git_snapshot("ses_work", "msg_three")
        .unwrap()
        .is_none());
    assert!(store.core_revert_boundary("ses_work").unwrap().is_none());
    let info = store.get_session("ses_work").unwrap().unwrap();
    assert!(!info.staged_revert);
    assert_eq!(info.updated_at_ms, 13);
    assert_eq!(info.title.as_deref(), Some("Retained title"));
    assert_eq!(info.metadata, Some(json!({"owner":"retained"})));
    assert_eq!(
        store.core_model_id("ses_work").unwrap().as_deref(),
        Some("chosen-model")
    );
    let events = store.journal_since(Some(&cursor), 8).unwrap().events;
    assert_eq!(events.len(), 4);
    assert!(events
        .iter()
        .all(|event| event.kind == "session" && event.session_id == "ses_work"));
    drop(store);

    let mut reopened = SessionStore::open(&database).unwrap();
    assert_eq!(ids(&reopened, "ses_work"), ["msg_one", "msg_two"]);
    assert!(reopened
        .git_snapshot("ses_work", "msg_three")
        .unwrap()
        .is_none());
    assert_eq!(
        reopened.journal_since(Some(&cursor), 8).unwrap().events,
        events
    );
}

#[test]
fn absent_stage_is_noop_and_invalid_boundary_is_atomic() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_chat", temp.path(), CoreSessionMode::Chat);
    user(&mut store, "ses_chat", "msg_one", 2);
    let before = store.get_session("ses_chat").unwrap().unwrap();
    let cursor = store.journal_since(None, 8).unwrap().cursor;
    assert!(!store.clear_core_revert("ses_chat", 3).unwrap());
    assert_eq!(store.commit_core_revert("ses_chat", 4).unwrap(), None);
    assert!(matches!(
        store.stage_core_revert("ses_chat", "msg_missing", 5),
        Err(StoreError::Invalid(_))
    ));
    assert!(matches!(
        store.stage_core_revert("ses_chat", "bad_id", 5),
        Err(StoreError::Invalid(_))
    ));
    assert_eq!(store.get_session("ses_chat").unwrap().unwrap(), before);
    assert_eq!(ids(&store, "ses_chat"), ["msg_one"]);
    assert!(store
        .journal_since(Some(&cursor), 8)
        .unwrap()
        .events
        .is_empty());
}

#[test]
fn claimed_pending_and_inbox_sessions_reject_stage_clear_and_commit() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_claim", temp.path(), CoreSessionMode::Chat);
    user(&mut store, "ses_claim", "msg_claim", 2);
    store.claim_execution("ses_claim", 3).unwrap();
    assert!(matches!(
        store.stage_core_revert("ses_claim", "msg_claim", 4),
        Err(StoreError::Busy(_))
    ));

    create(
        &mut store,
        "ses_request",
        temp.path(),
        CoreSessionMode::Chat,
    );
    user(&mut store, "ses_request", "msg_request", 2);
    store
        .record_request(NewRequest {
            id: "req_pending".into(),
            session_id: "ses_request".into(),
            kind: RequestKind::Question,
            payload: json!({"question":"continue?"}),
            now_ms: 3,
        })
        .unwrap();
    assert!(matches!(
        store.stage_core_revert("ses_request", "msg_request", 4),
        Err(StoreError::Busy(_))
    ));

    create(&mut store, "ses_inbox", temp.path(), CoreSessionMode::Chat);
    user(&mut store, "ses_inbox", "msg_inbox", 2);
    store
        .admit_inbox(AdmitInbox {
            id: "msg_queued".into(),
            session_id: "ses_inbox".into(),
            kind: InboxKind::User,
            payload: json!({"text":"queued"}),
            delivery: Delivery::Queue,
            now_ms: 3,
        })
        .unwrap();
    assert!(matches!(
        store.stage_core_revert("ses_inbox", "msg_inbox", 4),
        Err(StoreError::Busy(_))
    ));

    create(&mut store, "ses_staged", temp.path(), CoreSessionMode::Chat);
    user(&mut store, "ses_staged", "msg_staged", 2);
    store
        .stage_core_revert("ses_staged", "msg_staged", 3)
        .unwrap();
    store.claim_execution("ses_staged", 4).unwrap();
    assert!(matches!(
        store.clear_core_revert("ses_staged", 5),
        Err(StoreError::Busy(_))
    ));
    assert!(matches!(
        store.commit_core_revert("ses_staged", 5),
        Err(StoreError::Busy(_))
    ));
    assert_eq!(
        store.core_revert_boundary("ses_staged").unwrap().as_deref(),
        Some("msg_staged")
    );
}

#[test]
fn unsupported_suffix_cannot_be_hidden_by_boundary_or_committed_after_stage() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = SessionStore::in_memory().unwrap();
    for (session, kind, body) in [
        ("ses_tool", "tool", json!({"result":{"ok":true}})),
        (
            "ses_media",
            "user",
            json!({"text":"image","files":[{"type":"image","url":"data:image/png;base64,AA=="}]}),
        ),
    ] {
        create(&mut store, session, temp.path(), CoreSessionMode::Chat);
        user(&mut store, session, &format!("msg_{session}_first"), 2);
        record(
            &mut store,
            session,
            &format!("msg_{session}_unsupported"),
            kind,
            body,
            3,
        );
        let before = ids(&store, session);
        assert!(
            matches!(
                store.stage_core_revert(session, &before[0], 4),
                Err(StoreError::Unavailable(_))
            ),
            "{session}"
        );
        assert_eq!(ids(&store, session), before);
        assert!(!store.get_session(session).unwrap().unwrap().staged_revert);
    }

    // Native record history can safely discard a settled reasoning message;
    // only the old lossy text export required excluding it.
    create(
        &mut store,
        "ses_reasoning",
        temp.path(),
        CoreSessionMode::Chat,
    );
    user(&mut store, "ses_reasoning", "msg_reasoning_first", 2);
    record(
        &mut store,
        "ses_reasoning",
        "msg_reasoning_tail",
        "assistant",
        json!({
            "executor":{"version":1},
            "parts":[{"type":"reasoning","id":null,"text":"private"}],
            "finish_reason":"stop","usage":null,"cost":0.0,
            "time":{"completed":3}
        }),
        3,
    );
    store
        .stage_core_revert("ses_reasoning", "msg_reasoning_tail", 4)
        .unwrap();
    store.commit_core_revert("ses_reasoning", 5).unwrap();
    assert_eq!(ids(&store, "ses_reasoning"), ["msg_reasoning_first"]);

    create(&mut store, "ses_late", temp.path(), CoreSessionMode::Chat);
    user(&mut store, "ses_late", "msg_late_keep", 2);
    user(&mut store, "ses_late", "msg_late_drop", 3);
    store
        .stage_core_revert("ses_late", "msg_late_drop", 4)
        .unwrap();
    let cursor = store.journal_since(None, 8).unwrap().cursor;
    record(
        &mut store,
        "ses_late",
        "msg_late_bad",
        "assistant",
        json!({
            "executor":{"version":1},
            "parts":[{"type":"tool_call","id":"call_late","name":"shell","input":{}}],
            "finish_reason":"tool_calls","usage":null,"cost":0.0,
            "time":{"completed":5}
        }),
        5,
    );
    let before = ids(&store, "ses_late");
    assert!(matches!(
        store.commit_core_revert("ses_late", 6),
        Err(StoreError::Unavailable(_))
    ));
    assert_eq!(ids(&store, "ses_late"), before);
    assert_eq!(
        store.core_revert_boundary("ses_late").unwrap().as_deref(),
        Some("msg_late_drop")
    );
    assert!(store
        .journal_since(Some(&cursor), 8)
        .unwrap()
        .events
        .is_empty());
    assert!(store.clear_core_revert("ses_late", 7).unwrap());
}

#[test]
fn changed_or_incomplete_snapshots_reject_without_partial_writes() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_file", temp.path(), CoreSessionMode::Work);
    user(&mut store, "ses_file", "msg_file", 2);
    let before = json!({"root":"/fixture","scope":"/fixture","tree":"before","files":[]});
    let after = json!({"root":"/fixture","scope":"/fixture","tree":"after","files":[]});
    store
        .git_snapshot_before(
            "ses_file",
            "msg_file",
            temp.path().to_str().unwrap(),
            &before,
        )
        .unwrap();
    assert!(matches!(
        store.stage_core_revert("ses_file", "msg_file", 3),
        Err(StoreError::Busy(_))
    ));
    store
        .git_snapshot_after("ses_file", "msg_file", &after)
        .unwrap();
    assert!(matches!(
        store.stage_core_revert("ses_file", "msg_file", 3),
        Err(StoreError::Unavailable(_))
    ));
    assert!(
        !store
            .get_session("ses_file")
            .unwrap()
            .unwrap()
            .staged_revert
    );
    assert_eq!(ids(&store, "ses_file"), ["msg_file"]);
    assert!(store
        .git_snapshot("ses_file", "msg_file")
        .unwrap()
        .is_some());

    create(
        &mut store,
        "ses_late_file",
        temp.path(),
        CoreSessionMode::Work,
    );
    user(&mut store, "ses_late_file", "msg_late_file", 2);
    store
        .stage_core_revert("ses_late_file", "msg_late_file", 3)
        .unwrap();
    store
        .git_snapshot_before(
            "ses_late_file",
            "msg_late_file",
            temp.path().to_str().unwrap(),
            &before,
        )
        .unwrap();
    store
        .git_snapshot_after("ses_late_file", "msg_late_file", &after)
        .unwrap();
    let cursor = store.journal_since(None, 8).unwrap().cursor;
    assert!(matches!(
        store.commit_core_revert("ses_late_file", 4),
        Err(StoreError::Unavailable(_))
    ));
    assert_eq!(ids(&store, "ses_late_file"), ["msg_late_file"]);
    assert!(store
        .git_snapshot("ses_late_file", "msg_late_file")
        .unwrap()
        .is_some());
    assert!(
        store
            .get_session("ses_late_file")
            .unwrap()
            .unwrap()
            .staged_revert
    );
    assert!(store
        .journal_since(Some(&cursor), 8)
        .unwrap()
        .events
        .is_empty());
}

#[test]
fn child_and_unclassified_sessions_cannot_stage_core_rewind() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_parent", temp.path(), CoreSessionMode::Chat);
    user(&mut store, "ses_parent", "msg_parent", 2);
    store
        .create_core_session(
            CreateSession {
                id: "ses_child".into(),
                parent_id: Some("ses_parent".into()),
                directory: None,
                title: None,
                permissions: None,
                metadata: None,
                now_ms: 3,
            },
            None,
        )
        .unwrap();
    user(&mut store, "ses_child", "msg_child", 4);
    assert!(matches!(
        store.stage_core_revert("ses_parent", "msg_parent", 5),
        Err(StoreError::Unavailable(_))
    ));
    assert!(matches!(
        store.stage_core_revert("ses_child", "msg_child", 5),
        Err(StoreError::Unavailable(_))
    ));

    create(
        &mut store,
        "ses_fork_source",
        temp.path(),
        CoreSessionMode::Chat,
    );
    user(&mut store, "ses_fork_source", "msg_fork_source", 2);
    store
        .fork_core_session(ForkCoreSession {
            source_id: "ses_fork_source".into(),
            target_id: "ses_fork_target".into(),
            before: None,
            turn: false,
            now_ms: 3,
        })
        .unwrap();
    // A fork only records where it was taken: the source and the copy
    // rewind on their own, and the copy keeps its history.
    let copied = ids(&store, "ses_fork_target");
    store
        .stage_core_revert("ses_fork_source", "msg_fork_source", 5)
        .unwrap();
    store
        .stage_core_revert("ses_fork_target", &copied[0], 5)
        .unwrap();
    store.clear_core_revert("ses_fork_target", 6).unwrap();
    store.commit_core_revert("ses_fork_source", 6).unwrap();
    assert!(ids(&store, "ses_fork_source").is_empty());
    assert_eq!(ids(&store, "ses_fork_target"), copied);

    store
        .create_session(CreateSession {
            id: "ses_unclassified".into(),
            parent_id: None,
            directory: Some(temp.path().to_str().unwrap().into()),
            title: None,
            permissions: None,
            metadata: None,
            now_ms: 1,
        })
        .unwrap();
    user(&mut store, "ses_unclassified", "msg_unclassified", 2);
    assert!(matches!(
        store.stage_core_revert("ses_unclassified", "msg_unclassified", 5),
        Err(StoreError::Unavailable(_))
    ));
}

#[test]
fn rewind_keeps_completed_tool_and_changed_file_prefix_but_checks_suffix() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_prefix", temp.path(), CoreSessionMode::Work);
    user(&mut store, "ses_prefix", "msg_open", 2);
    record(
        &mut store,
        "ses_prefix",
        "msg_tool_call",
        "assistant",
        json!({
            "executor":{"version":1},
            "parts":[{"type":"tool_call","id":"call_1","name":"example","input":{}}],
            "finish_reason":"tool_calls","usage":null,"cost":0.0,
            "time":{"completed":3}
        }),
        3,
    );
    record(
        &mut store,
        "ses_prefix",
        "msg_tool_result",
        "tool",
        json!({
            "executor":{"version":1},
            "tool_call_id":"call_1","name":"example",
            "result":{"ok":true},"is_error":false,
            "time":{"completed":4}
        }),
        4,
    );
    user(&mut store, "ses_prefix", "msg_changed_prefix", 5);
    user(&mut store, "ses_prefix", "msg_boundary", 6);
    assistant(&mut store, "ses_prefix", "msg_suffix_reply", 7);
    let before = json!({"root":"/fixture","scope":"/fixture","tree":"before","files":[]});
    let after = json!({"root":"/fixture","scope":"/fixture","tree":"after","files":[]});
    store
        .git_snapshot_before(
            "ses_prefix",
            "msg_changed_prefix",
            temp.path().to_str().unwrap(),
            &before,
        )
        .unwrap();
    store
        .git_snapshot_after("ses_prefix", "msg_changed_prefix", &after)
        .unwrap();
    unchanged_snapshot(&mut store, "ses_prefix", "msg_boundary", temp.path());

    store
        .stage_core_revert("ses_prefix", "msg_boundary", 8)
        .unwrap();
    assert_eq!(
        store.commit_core_revert("ses_prefix", 9).unwrap(),
        Some("msg_boundary".into())
    );
    assert_eq!(
        ids(&store, "ses_prefix"),
        [
            "msg_open",
            "msg_tool_call",
            "msg_tool_result",
            "msg_changed_prefix"
        ]
    );
    assert!(store
        .git_snapshot("ses_prefix", "msg_changed_prefix")
        .unwrap()
        .is_some());
    assert!(store
        .git_snapshot("ses_prefix", "msg_boundary")
        .unwrap()
        .is_none());

    create(
        &mut store,
        "ses_bad_prefix",
        temp.path(),
        CoreSessionMode::Chat,
    );
    user(&mut store, "ses_bad_prefix", "msg_bad_open", 2);
    record(
        &mut store,
        "ses_bad_prefix",
        "msg_unpaired_call",
        "assistant",
        json!({
            "executor":{"version":1},
            "parts":[{"type":"tool_call","id":"call_2","name":"example","input":{}}],
            "finish_reason":"tool_calls","usage":null,"cost":0.0,
            "time":{"completed":3}
        }),
        3,
    );
    user(&mut store, "ses_bad_prefix", "msg_bad_boundary", 4);
    let before = ids(&store, "ses_bad_prefix");
    assert!(matches!(
        store.stage_core_revert("ses_bad_prefix", "msg_bad_boundary", 5),
        Err(StoreError::Unavailable(_))
    ));
    assert_eq!(ids(&store, "ses_bad_prefix"), before);
    assert!(
        !store
            .get_session("ses_bad_prefix")
            .unwrap()
            .unwrap()
            .staged_revert
    );
    create(
        &mut store,
        "ses_unknown_prefix",
        temp.path(),
        CoreSessionMode::Chat,
    );
    record(
        &mut store,
        "ses_unknown_prefix",
        "msg_unknown",
        "system",
        json!({"text":"unknown core history"}),
        2,
    );
    user(&mut store, "ses_unknown_prefix", "msg_known_boundary", 3);
    assert!(matches!(
        store.stage_core_revert("ses_unknown_prefix", "msg_known_boundary", 4),
        Err(StoreError::Unavailable(_))
    ));
    assert_eq!(
        ids(&store, "ses_unknown_prefix"),
        ["msg_unknown", "msg_known_boundary"]
    );
}

#[test]
fn reopened_worker_claim_blocks_stale_commit_without_erasing_stage() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("claim.sqlite");
    let mut store = SessionStore::open(&database).unwrap();
    create(
        &mut store,
        "ses_claim_reopen",
        temp.path(),
        CoreSessionMode::Chat,
    );
    user(&mut store, "ses_claim_reopen", "msg_keep", 2);
    user(&mut store, "ses_claim_reopen", "msg_drop", 3);
    store
        .stage_core_revert("ses_claim_reopen", "msg_drop", 4)
        .unwrap();
    let mut worker = store.reopen_for_worker().unwrap().unwrap();
    worker.claim_execution("ses_claim_reopen", 5).unwrap();
    assert!(matches!(
        store.commit_core_revert("ses_claim_reopen", 6),
        Err(StoreError::Busy(_))
    ));
    assert_eq!(ids(&store, "ses_claim_reopen"), ["msg_keep", "msg_drop"]);
    assert_eq!(
        store
            .core_revert_boundary("ses_claim_reopen")
            .unwrap()
            .as_deref(),
        Some("msg_drop")
    );
    drop(store);
    let reopened = SessionStore::open(&database).unwrap();
    assert!(reopened.has_execution_claim("ses_claim_reopen").unwrap());
    assert_eq!(ids(&reopened, "ses_claim_reopen"), ["msg_keep", "msg_drop"]);
}

#[test]
fn failed_final_update_rolls_back_message_and_snapshot_deletes() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("rollback.sqlite");
    let mut store = SessionStore::open(&database).unwrap();
    create(
        &mut store,
        "ses_rollback",
        temp.path(),
        CoreSessionMode::Work,
    );
    user(&mut store, "ses_rollback", "msg_keep", 2);
    user(&mut store, "ses_rollback", "msg_drop", 3);
    unchanged_snapshot(&mut store, "ses_rollback", "msg_drop", temp.path());
    store
        .stage_core_revert("ses_rollback", "msg_drop", 4)
        .unwrap();
    let cursor = store.journal_since(None, 8).unwrap().cursor;
    let external = rusqlite::Connection::open(&database).unwrap();
    external
        .execute_batch(
            "CREATE TRIGGER fixture_fail_revert BEFORE UPDATE OF staged_revert ON linden_session
             WHEN OLD.staged_revert=1 AND NEW.staged_revert=0
             BEGIN SELECT RAISE(ABORT,'fixture rollback'); END;",
        )
        .unwrap();
    assert!(matches!(
        store.commit_core_revert("ses_rollback", 5),
        Err(StoreError::Database(_))
    ));
    assert_eq!(ids(&store, "ses_rollback"), ["msg_keep", "msg_drop"]);
    assert!(store
        .git_snapshot("ses_rollback", "msg_drop")
        .unwrap()
        .is_some());
    assert_eq!(
        store
            .core_revert_boundary("ses_rollback")
            .unwrap()
            .as_deref(),
        Some("msg_drop")
    );
    assert_eq!(
        store
            .get_session("ses_rollback")
            .unwrap()
            .unwrap()
            .updated_at_ms,
        4
    );
    assert!(store
        .journal_since(Some(&cursor), 8)
        .unwrap()
        .events
        .is_empty());
    external
        .execute_batch("DROP TRIGGER fixture_fail_revert;")
        .unwrap();
    assert_eq!(
        store.commit_core_revert("ses_rollback", 6).unwrap(),
        Some("msg_drop".into())
    );
    assert_eq!(ids(&store, "ses_rollback"), ["msg_keep"]);
    assert!(store
        .git_snapshot("ses_rollback", "msg_drop")
        .unwrap()
        .is_none());
}

#[test]
fn file_rewind_commits_completed_tool_suffix_and_its_attempt_atomically() {
    use linden_session_store::CoreFileRevertState;

    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("file-tool.sqlite");
    let mut store = SessionStore::open(&database).unwrap();
    create(
        &mut store,
        "ses_file_tool",
        temp.path(),
        CoreSessionMode::Work,
    );
    user(&mut store, "ses_file_tool", "msg_keep", 2);
    user(&mut store, "ses_file_tool", "msg_work", 3);
    record(
        &mut store,
        "ses_file_tool",
        "msg_call",
        "assistant",
        json!({
            "executor":{"version":1},
            "parts":[{"type":"tool_call","id":"call_1","name":"shell","input":{"command":"echo test"}}],
            "finish_reason":"tool_calls","usage":null,"cost":0.0,
            "time":{"completed":4}
        }),
        4,
    );
    record(
        &mut store,
        "ses_file_tool",
        "msg_result",
        "tool",
        json!({
            "executor":{"version":1},
            "tool_call_id":"call_1","name":"shell","result":{"output":"test"},
            "is_error":false,"time":{"completed":5}
        }),
        5,
    );
    store
        .begin_tool_attempt("ses_file_tool", "req:msg_call:call_1", None)
        .unwrap();
    let before = json!({"fixture":"before"});
    let after = json!({"fixture":"after"});
    store
        .git_snapshot_before(
            "ses_file_tool",
            "msg_work",
            temp.path().to_str().unwrap(),
            &before,
        )
        .unwrap();
    store
        .git_snapshot_after("ses_file_tool", "msg_work", &after)
        .unwrap();
    let stage = CoreFileRevertState {
        message_id: "msg_work".into(),
        files: vec!["file.txt".into()],
        clear: after,
        target: before,
    };
    store
        .stage_core_file_revert("ses_file_tool", &stage, 6)
        .unwrap();
    assert_eq!(
        store.core_file_revert_state("ses_file_tool").unwrap(),
        Some(stage)
    );
    let mut reopened = SessionStore::open(&database).unwrap();
    assert_eq!(
        reopened
            .commit_core_file_revert("ses_file_tool", 7)
            .unwrap(),
        Some("msg_work".into())
    );
    assert_eq!(ids(&reopened, "ses_file_tool"), ["msg_keep"]);
    assert!(reopened
        .tool_attempt("ses_file_tool", "req:msg_call:call_1")
        .unwrap()
        .is_none());
    assert!(reopened
        .git_snapshot("ses_file_tool", "msg_work")
        .unwrap()
        .is_none());
    assert!(reopened
        .core_file_revert_state("ses_file_tool")
        .unwrap()
        .is_none());
}

#[test]
fn file_rewind_commit_database_failure_keeps_stage_messages_attempts_and_snapshots() {
    use linden_session_store::CoreFileRevertState;

    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("file-rollback.sqlite");
    let mut store = SessionStore::open(&database).unwrap();
    create(
        &mut store,
        "ses_file_atomic",
        temp.path(),
        CoreSessionMode::Work,
    );
    user(&mut store, "ses_file_atomic", "msg_work", 2);
    record(
        &mut store,
        "ses_file_atomic",
        "msg_call",
        "assistant",
        json!({
            "executor":{"version":1},
            "parts":[{"type":"tool_call","id":"call_1","name":"shell","input":{}}],
            "finish_reason":"tool_calls","usage":null,"cost":0.0,
            "time":{"completed":3}
        }),
        3,
    );
    record(
        &mut store,
        "ses_file_atomic",
        "msg_result",
        "tool",
        json!({
            "executor":{"version":1},"tool_call_id":"call_1","name":"shell",
            "result":{"ok":true},"is_error":false,"time":{"completed":4}
        }),
        4,
    );
    store
        .begin_tool_attempt("ses_file_atomic", "req:msg_call:call_1", None)
        .unwrap();
    let before = json!({"fixture":"before"});
    let after = json!({"fixture":"after"});
    store
        .git_snapshot_before(
            "ses_file_atomic",
            "msg_work",
            temp.path().to_str().unwrap(),
            &before,
        )
        .unwrap();
    store
        .git_snapshot_after("ses_file_atomic", "msg_work", &after)
        .unwrap();
    let stage = CoreFileRevertState {
        message_id: "msg_work".into(),
        files: vec!["file.txt".into()],
        clear: after,
        target: before,
    };
    store
        .stage_core_file_revert("ses_file_atomic", &stage, 5)
        .unwrap();
    let external = rusqlite::Connection::open(&database).unwrap();
    external
        .execute_batch(
            "CREATE TRIGGER fixture_fail_core_file_revert
             BEFORE UPDATE OF staged_revert ON linden_session
             WHEN OLD.staged_revert=1 AND NEW.staged_revert=0
             BEGIN SELECT RAISE(ABORT,'fixture rollback'); END;",
        )
        .unwrap();
    assert!(matches!(
        store.commit_core_file_revert("ses_file_atomic", 6),
        Err(StoreError::Database(_))
    ));
    assert_eq!(
        ids(&store, "ses_file_atomic"),
        ["msg_work", "msg_call", "msg_result"]
    );
    assert_eq!(
        store.core_file_revert_state("ses_file_atomic").unwrap(),
        Some(stage)
    );
    assert!(store
        .tool_attempt("ses_file_atomic", "req:msg_call:call_1")
        .unwrap()
        .is_some());
    assert!(store
        .git_snapshot("ses_file_atomic", "msg_work")
        .unwrap()
        .is_some());
}

#[test]
fn file_rewind_deletes_only_resolved_approval_rounds_owned_by_removed_tool_calls() {
    use linden_session_store::CoreFileRevertState;

    let temp = tempfile::tempdir().unwrap();
    let mut store = SessionStore::in_memory().unwrap();
    let session = "ses_file_approved";
    create(&mut store, session, temp.path(), CoreSessionMode::Work);
    user(&mut store, session, "msg_keep", 2);
    let call = |id: &str, at: i64| {
        json!({
            "executor":{"version":1},
            "parts":[{"type":"tool_call","id":id,"name":"shell","input":{"command":"echo test"}}],
            "finish_reason":"tool_calls","usage":null,"cost":0.0,
            "time":{"completed":at}
        })
    };
    let result = |id: &str, at: i64| {
        json!({
            "executor":{"version":1},"tool_call_id":id,"name":"shell",
            "result":{"output":"test"},"is_error":false,"time":{"completed":at}
        })
    };
    let payload =
        |id: &str| json!({"tool_call":{"id":id,"name":"shell","input":{"command":"echo test"}}});
    record(
        &mut store,
        session,
        "msg_keep_call",
        "assistant",
        call("call_keep", 3),
        3,
    );
    let keep_attempt = "req:msg_keep_call:call_keep";
    store
        .begin_tool_attempt(session, keep_attempt, None)
        .unwrap();
    let keep_request = store
        .record_tool_pause(
            session,
            keep_attempt,
            RequestKind::Permission,
            payload("call_keep"),
            4,
        )
        .unwrap();
    store
        .resolve_request(session, &keep_request.id, json!({"decision":"once"}), 5)
        .unwrap();
    store
        .begin_tool_attempt(session, keep_attempt, Some(&keep_request.id))
        .unwrap();
    record(
        &mut store,
        session,
        "msg_keep_result",
        "tool",
        result("call_keep", 6),
        6,
    );
    unchanged_snapshot(&mut store, session, "msg_keep", temp.path());

    user(&mut store, session, "msg_work", 7);
    record(
        &mut store,
        session,
        "msg_drop_call",
        "assistant",
        call("call_drop", 8),
        8,
    );
    let drop_attempt = "req:msg_drop_call:call_drop";
    store
        .begin_tool_attempt(session, drop_attempt, None)
        .unwrap();
    let first = store
        .record_tool_pause(
            session,
            drop_attempt,
            RequestKind::Permission,
            payload("call_drop"),
            9,
        )
        .unwrap();
    store
        .resolve_request(session, &first.id, json!({"decision":"once"}), 10)
        .unwrap();
    store
        .begin_tool_attempt(session, drop_attempt, Some(&first.id))
        .unwrap();
    let second = store
        .record_tool_pause(
            session,
            drop_attempt,
            RequestKind::Question,
            payload("call_drop"),
            11,
        )
        .unwrap();
    store
        .resolve_request(session, &second.id, json!({"answers":["yes"]}), 12)
        .unwrap();
    store
        .begin_tool_attempt(session, drop_attempt, Some(&second.id))
        .unwrap();
    record(
        &mut store,
        session,
        "msg_drop_result",
        "tool",
        result("call_drop", 13),
        13,
    );
    let before = json!({"fixture":"before"});
    let after = json!({"fixture":"after"});
    store
        .git_snapshot_before(session, "msg_work", temp.path().to_str().unwrap(), &before)
        .unwrap();
    store
        .git_snapshot_after(session, "msg_work", &after)
        .unwrap();
    let stage = CoreFileRevertState {
        message_id: "msg_work".into(),
        files: vec!["file.txt".into()],
        clear: after,
        target: before,
    };
    store.stage_core_file_revert(session, &stage, 14).unwrap();
    assert_eq!(
        store.commit_core_file_revert(session, 15).unwrap(),
        Some("msg_work".into())
    );
    assert_eq!(
        ids(&store, session),
        ["msg_keep", "msg_keep_call", "msg_keep_result"]
    );
    assert!(store.request(session, &keep_request.id).unwrap().is_some());
    assert!(store.tool_attempt(session, keep_attempt).unwrap().is_some());
    assert!(store.request(session, &first.id).unwrap().is_none());
    assert!(store.request(session, &second.id).unwrap().is_none());
    assert!(store.tool_attempt(session, drop_attempt).unwrap().is_none());
    assert!(store.git_snapshot(session, "msg_keep").unwrap().is_some());
    assert!(store.git_snapshot(session, "msg_work").unwrap().is_none());
}

#[test]
fn file_rewind_rejects_unrelated_resolved_request_without_mutation() {
    use linden_session_store::CoreFileRevertState;

    let temp = tempfile::tempdir().unwrap();
    let mut store = SessionStore::in_memory().unwrap();
    let session = "ses_file_unrelated_request";
    create(&mut store, session, temp.path(), CoreSessionMode::Work);
    user(&mut store, session, "msg_work", 2);
    let before = json!({"fixture":"before"});
    let after = json!({"fixture":"after"});
    store
        .git_snapshot_before(session, "msg_work", temp.path().to_str().unwrap(), &before)
        .unwrap();
    store
        .git_snapshot_after(session, "msg_work", &after)
        .unwrap();
    store
        .record_request(NewRequest {
            id: "req_unrelated".into(),
            session_id: session.into(),
            kind: RequestKind::Question,
            payload: json!({"question":"unrelated"}),
            now_ms: 3,
        })
        .unwrap();
    store
        .resolve_request(session, "req_unrelated", json!({"answers":["yes"]}), 4)
        .unwrap();
    let stage = CoreFileRevertState {
        message_id: "msg_work".into(),
        files: vec!["file.txt".into()],
        clear: after,
        target: before,
    };
    assert!(matches!(
        store.stage_core_file_revert(session, &stage, 5),
        Err(StoreError::Unavailable(_))
    ));
    assert!(store.core_file_revert_state(session).unwrap().is_none());
    assert!(store.request(session, "req_unrelated").unwrap().is_some());
    assert_eq!(ids(&store, session), ["msg_work"]);
}
