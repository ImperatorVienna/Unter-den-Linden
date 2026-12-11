use linden_session_store::{
    AdmitInbox, CreateSession, Delivery, InboxKind, NewMessage, NewRequest, RequestKind,
    SessionStore, SessionWorkspace, StoreError,
};
use serde_json::{json, Value};
use std::path::Path;

fn create(store: &mut SessionStore, id: &str, directory: &Path, parent: Option<&str>) {
    let rules = json!([{"action":"read","effect":"ask"}]);
    store
        .create_core_session(
            CreateSession {
                id: id.into(),
                parent_id: parent.map(str::to_owned),
                directory: Some(directory.to_str().unwrap().into()),
                title: Some("Keep title".into()),
                permissions: None,
                metadata: Some(json!({"label":"keep"})),
                now_ms: 1,
            },
            parent
                .is_none()
                .then_some((&SessionWorkspace::default(), &rules)),
        )
        .unwrap();
}

#[test]
fn core_move_persists_exact_location_once_and_replays_session_invalidation() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("source");
    let target = temp.path().join("target");
    std::fs::create_dir(&source).unwrap();
    std::fs::create_dir(&target).unwrap();
    let database = temp.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&database).unwrap();
    create(&mut store, "ses_move", &source, None);
    store
        .switch_core_model_when_idle("ses_move", "fixture-model", 2)
        .unwrap();
    let cursor = store.journal_since(None, 8).unwrap().cursor;
    let moved = store
        .move_core_conversation_when_idle("ses_move", target.to_str().unwrap(), 3, |_| false)
        .unwrap();
    assert!(moved.changed);
    assert_eq!(moved.info.directory, target.to_str().unwrap());
    assert_eq!(moved.info.title.as_deref(), Some("Keep title"));
    assert_eq!(moved.info.metadata, Some(json!({"label":"keep"})));
    assert_eq!(
        moved.info.permissions,
        Some(json!([{"action":"read","effect":"ask"}]))
    );
    assert_eq!(moved.info.parent_id, None);
    assert_eq!(moved.info.updated_at_ms, 3);
    assert_eq!(
        store.core_model_id("ses_move").unwrap().as_deref(),
        Some("fixture-model")
    );
    let events = store.journal_since(Some(&cursor), 8).unwrap().events;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].kind, "session");
    assert_eq!(events[0].record_id, "ses_move");
    let unchanged = store
        .move_core_conversation_when_idle("ses_move", target.to_str().unwrap(), 4, |_| false)
        .unwrap();
    assert!(!unchanged.changed);
    assert_eq!(unchanged.info.updated_at_ms, 3);
    assert!(store
        .journal_since(Some(&events[0].cursor), 8)
        .unwrap()
        .events
        .is_empty());
    drop(store);
    let mut reopened = SessionStore::open(&database).unwrap();
    assert_eq!(
        reopened.get_session("ses_move").unwrap().unwrap().directory,
        target.to_str().unwrap()
    );
    assert_eq!(
        reopened.journal_since(Some(&cursor), 8).unwrap().events,
        events
    );
}

#[test]
fn core_move_rejects_child_moves_and_unsettled_work_atomically() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("source");
    let target = temp.path().join("target");
    std::fs::create_dir(&source).unwrap();
    std::fs::create_dir(&target).unwrap();
    let target = target.to_str().unwrap();
    let mut store = SessionStore::in_memory().unwrap();
    for id in [
        "ses_child_parent",
        "ses_claim",
        "ses_inbox",
        "ses_request",
        "ses_snapshot",
        "ses_tool",
        "ses_active",
    ] {
        create(&mut store, id, &source, None);
    }
    create(&mut store, "ses_child", &source, Some("ses_child_parent"));
    store.claim_execution("ses_claim", 2).unwrap();
    store
        .admit_inbox(AdmitInbox {
            id: "msg_pending".into(),
            session_id: "ses_inbox".into(),
            kind: InboxKind::User,
            payload: json!({"text":"waiting"}),
            delivery: Delivery::Steer,
            now_ms: 2,
        })
        .unwrap();
    store
        .record_request(NewRequest {
            id: "req_pending".into(),
            session_id: "ses_request".into(),
            kind: RequestKind::Question,
            payload: json!({}),
            now_ms: 2,
        })
        .unwrap();
    store
        .git_snapshot_before(
            "ses_snapshot",
            "msg_snapshot",
            source.to_str().unwrap(),
            &json!({}),
        )
        .unwrap();
    store
        .begin_tool_attempt("ses_tool", "call_started", None)
        .unwrap();
    let cursor = store.journal_since(None, 8).unwrap().cursor;
    // A busy subagent holds its whole conversation.
    assert!(matches!(
        store.move_core_conversation_when_idle("ses_child_parent", target, 3, |candidate| {
            candidate == "ses_child"
        }),
        Err(StoreError::Busy(_))
    ));
    for id in [
        "ses_claim",
        "ses_inbox",
        "ses_request",
        "ses_snapshot",
        "ses_active",
    ] {
        assert!(
            matches!(
                store.move_core_conversation_when_idle(id, target, 3, |candidate| candidate
                    == "ses_active"),
                Err(StoreError::Busy(_))
            ),
            "{id}"
        );
        assert_eq!(
            store.get_session(id).unwrap().unwrap().directory,
            source.to_str().unwrap(),
            "{id}"
        );
    }
    assert!(matches!(
        store.move_core_conversation_when_idle("ses_tool", target, 3, |_| false),
        Err(StoreError::Unavailable(_))
    ));
    assert_eq!(
        store.get_session("ses_tool").unwrap().unwrap().directory,
        source.to_str().unwrap()
    );
    assert!(matches!(
        store.move_core_conversation_when_idle("ses_absent", target, 3, |_| false),
        Err(StoreError::NotFound(_))
    ));
    assert!(matches!(
        store.move_core_conversation_when_idle("ses_child", "relative", 3, |_| false),
        Err(StoreError::Invalid(_))
    ));
    assert!(store
        .journal_since(Some(&cursor), 32)
        .unwrap()
        .events
        .is_empty());
    // A subagent follows its conversation; an idle conversation moves with
    // the subagents that share its location.
    assert!(matches!(
        store.move_core_conversation_when_idle("ses_child", target, 3, |_| false),
        Err(StoreError::Invalid(_))
    ));
    let moved = store
        .move_core_conversation_when_idle("ses_child_parent", target, 4, |_| false)
        .unwrap();
    assert!(moved.changed);
    for id in ["ses_child_parent", "ses_child"] {
        assert_eq!(
            store.get_session(id).unwrap().unwrap().directory,
            target,
            "{id}"
        );
    }
}

fn assistant_calls(
    store: &mut SessionStore,
    session_id: &str,
    message_id: &str,
    calls: &[(&str, &str)],
    at_ms: i64,
    finish_reason: &str,
) {
    let parts = calls
        .iter()
        .map(|(id, name)| json!({"type":"tool_call","id":id,"name":name,"input":{}}))
        .collect::<Vec<_>>();
    store
        .record_message(
            NewMessage {
                id: message_id.into(),
                session_id: session_id.into(),
                kind: "assistant".into(),
                body: json!({
                    "executor":{"version":1},
                    "parts":parts,
                    "finish_reason":finish_reason,
                    "usage":null,
                    "cost":0.0,
                    "time":{"completed":at_ms}
                }),
                created_at_ms: at_ms,
            },
            at_ms,
        )
        .unwrap();
}

fn tool_result(
    store: &mut SessionStore,
    session_id: &str,
    message_id: &str,
    body: Value,
    at_ms: i64,
) {
    store
        .record_message(
            NewMessage {
                id: message_id.into(),
                session_id: session_id.into(),
                kind: "tool".into(),
                body,
                created_at_ms: at_ms,
            },
            at_ms,
        )
        .unwrap();
}

fn result_body(call_id: &str, name: &str, at_ms: i64) -> Value {
    json!({
        "executor":{"version":1},
        "tool_call_id":call_id,
        "name":name,
        "result":{"ok":true},
        "is_error":false,
        "time":{"completed":at_ms}
    })
}

#[test]
fn core_move_accepts_persisted_completed_executor_tool_group() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("source");
    let target = temp.path().join("target");
    std::fs::create_dir(&source).unwrap();
    std::fs::create_dir(&target).unwrap();
    let database = temp.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&database).unwrap();
    create(&mut store, "ses_completed_tools", &source, None);
    assistant_calls(
        &mut store,
        "ses_completed_tools",
        "msg_calls",
        &[
            ("call_read", "read"),
            ("call_write", "write"),
            ("call_denied", "write"),
        ],
        10,
        "tool_calls",
    );
    // The executor persists guarded invocation intents under the assistant
    // message ID, while a rejected permission gets a result without an attempt.
    for id in ["call_read", "call_write"] {
        store
            .begin_tool_attempt("ses_completed_tools", &format!("req:msg_calls:{id}"), None)
            .unwrap();
    }
    store
        .record_request(NewRequest {
            id: "req:msg_calls:call_denied".into(),
            session_id: "ses_completed_tools".into(),
            kind: RequestKind::Permission,
            payload: json!({"tool_call":{"id":"call_denied","name":"write","input":{}},"request":{}}),
            now_ms: 10,
        })
        .unwrap();
    store
        .resolve_request(
            "ses_completed_tools",
            "req:msg_calls:call_denied",
            json!({"decision":"deny"}),
            11,
        )
        .unwrap();
    let mut denied = result_body("call_denied", "write", 11);
    denied["result"] = json!({"error":"permission denied"});
    denied["is_error"] = json!(true);
    tool_result(&mut store, "ses_completed_tools", "msg_denied", denied, 11);
    tool_result(
        &mut store,
        "ses_completed_tools",
        "msg_write",
        result_body("call_write", "write", 12),
        12,
    );
    tool_result(
        &mut store,
        "ses_completed_tools",
        "msg_read",
        result_body("call_read", "read", 13),
        13,
    );
    // Reusing a model call ID in a later assistant step has a distinct durable
    // attempt ID because the assistant message ID is part of the key.
    assistant_calls(
        &mut store,
        "ses_completed_tools",
        "msg_calls_again",
        &[("call_read", "read")],
        14,
        "tool_calls",
    );
    store
        .begin_tool_attempt("ses_completed_tools", "req:msg_calls_again:call_read", None)
        .unwrap();
    tool_result(
        &mut store,
        "ses_completed_tools",
        "msg_read_again",
        result_body("call_read", "read", 15),
        15,
    );
    assert!(store
        .tool_attempt("ses_completed_tools", "req:msg_calls:call_read")
        .unwrap()
        .is_some());
    assert!(store
        .tool_attempt("ses_completed_tools", "req:msg_calls_again:call_read")
        .unwrap()
        .is_some());
    assert!(store
        .tool_attempt("ses_completed_tools", "req:msg_calls:call_denied")
        .unwrap()
        .is_none());
    drop(store);

    let mut reopened = SessionStore::open(&database).unwrap();
    let cursor = reopened.journal_since(None, 32).unwrap().cursor;
    let moved = reopened
        .move_core_conversation_when_idle(
            "ses_completed_tools",
            target.to_str().unwrap(),
            16,
            |_| false,
        )
        .unwrap();
    assert!(moved.changed);
    assert_eq!(moved.info.directory, target.to_str().unwrap());
    let events = reopened.journal_since(Some(&cursor), 32).unwrap().events;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].kind, "session");
    assert_eq!(events[0].record_id, "ses_completed_tools");
}

#[test]
fn core_move_rejects_unproven_tool_groups_without_partial_update() {
    for case in [
        "missing_result",
        "missing_result_without_attempt",
        "wrong_call",
        "wrong_name",
        "wrong_executor",
        "missing_payload",
        "missing_completion",
        "early_completion",
        "duplicate_result",
        "residual_attempt",
        "wrong_attempt_identity",
        "wrong_assistant_identity",
        "unsettled_assistant",
        "paused_call",
        "interleaved_message",
    ] {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("source");
        let target = temp.path().join("target");
        std::fs::create_dir(&source).unwrap();
        std::fs::create_dir(&target).unwrap();
        let mut store = SessionStore::in_memory().unwrap();
        create(&mut store, "ses_unproven", &source, None);
        assistant_calls(
            &mut store,
            "ses_unproven",
            "msg_calls",
            &[("call_read", "read")],
            10,
            if case == "paused_call" {
                "pause"
            } else {
                "tool_calls"
            },
        );
        if case != "missing_result_without_attempt" {
            let attempt_id = match case {
                "wrong_attempt_identity" => "call_read",
                "wrong_assistant_identity" => "req:msg_other:call_read",
                _ => "req:msg_calls:call_read",
            };
            store
                .begin_tool_attempt("ses_unproven", attempt_id, None)
                .unwrap();
        }
        if case == "unsettled_assistant" {
            store
                .record_message(
                    NewMessage {
                        id: "msg_unsettled".into(),
                        session_id: "ses_unproven".into(),
                        kind: "assistant".into(),
                        body: json!({"executor":{"version":1},"parts":[{"type":"text","text":"waiting"}]}),
                        created_at_ms: 11,
                    },
                    11,
                )
                .unwrap();
        } else if case == "interleaved_message" {
            store
                .record_message(
                    NewMessage {
                        id: "msg_interleaved".into(),
                        session_id: "ses_unproven".into(),
                        kind: "user".into(),
                        body: json!({"text":"next"}),
                        created_at_ms: 11,
                    },
                    11,
                )
                .unwrap();
        }
        if !matches!(
            case,
            "missing_result" | "missing_result_without_attempt" | "unsettled_assistant"
        ) {
            let mut body = result_body("call_read", "read", 12);
            match case {
                "wrong_call" => body["tool_call_id"] = json!("call_other"),
                "wrong_name" => body["name"] = json!("write"),
                "wrong_executor" => body["executor"]["version"] = json!(2),
                "missing_payload" => {
                    body.as_object_mut().unwrap().remove("result");
                }
                "missing_completion" => {
                    body["time"].as_object_mut().unwrap().remove("completed");
                }
                "early_completion" => body["time"]["completed"] = json!(9),
                _ => {}
            }
            tool_result(&mut store, "ses_unproven", "msg_result", body.clone(), 12);
            if case == "duplicate_result" {
                body["time"]["completed"] = json!(13);
                tool_result(&mut store, "ses_unproven", "msg_duplicate", body, 13);
            }
        }
        if case == "residual_attempt" {
            store
                .begin_tool_attempt("ses_unproven", "req:msg_calls:call_unmatched", None)
                .unwrap();
        }
        let before = store.get_session("ses_unproven").unwrap().unwrap();
        let cursor = store.journal_since(None, 32).unwrap().cursor;
        assert!(
            matches!(
                store.move_core_conversation_when_idle(
                    "ses_unproven",
                    target.to_str().unwrap(),
                    20,
                    |_| false
                ),
                Err(StoreError::Unavailable(_))
            ),
            "{case}"
        );
        assert_eq!(
            store.get_session("ses_unproven").unwrap().unwrap(),
            before,
            "{case}"
        );
        assert!(
            store
                .journal_since(Some(&cursor), 32)
                .unwrap()
                .events
                .is_empty(),
            "{case}"
        );
    }
}
