#[path = "support/office.rs"]
mod office;

use linden_session_store::{
    AdmitInbox, CreateSession, Delivery, ForkCoreSession, InboxKind, NewMessage, NewRequest,
    RequestKind, SessionStore, SessionWorkspace, StoreError,
};
use serde_json::{json, Value};

fn create(store: &mut SessionStore, id: &str, parent_id: Option<&str>) {
    let rules = json!([{"action":"read","effect":"ask"}]);
    store
        .create_core_session(
            CreateSession {
                id: id.into(),
                parent_id: parent_id.map(str::to_owned),
                directory: Some("/tmp/linden-core-fork-fixture".into()),
                title: Some("Plan".into()),
                permissions: None,
                metadata: Some(json!({"label":"fixture"})),
                now_ms: 1,
            },
            parent_id
                .is_none()
                .then_some((&SessionWorkspace::default(), &rules)),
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
                created_at_ms: 4,
            },
            4,
        )
        .unwrap();
}

fn record_at(
    store: &mut SessionStore,
    session: &str,
    id: &str,
    kind: &str,
    body: Value,
    at_ms: i64,
) {
    store
        .record_message(
            NewMessage {
                id: id.into(),
                session_id: session.into(),
                kind: kind.into(),
                body,
                created_at_ms: at_ms,
            },
            at_ms,
        )
        .unwrap();
}

fn tool_calls(calls: &[(&str, &str)], at_ms: i64) -> Value {
    json!({
        "executor":{"version":1,"model_id":"fixture-model"},
        "parts": calls.iter().map(|(id, name)| {
            json!({"type":"tool_call","id":id,"name":name,"input":{}})
        }).collect::<Vec<_>>(),
        "finish_reason":"tool_calls",
        "usage":null,
        "cost":0.0,
        "time":{"completed":at_ms}
    })
}

fn tool_result(id: &str, name: &str, is_error: bool, at_ms: i64) -> Value {
    json!({
        "executor":{"version":1},
        "tool_call_id":id,
        "name":name,
        "result":if is_error { json!({"error":"denied"}) } else { json!({"ok":true}) },
        "is_error":is_error,
        "time":{"completed":at_ms}
    })
}

fn assistant() -> Value {
    json!({
        "executor":{"version":1,"model_id":"fixture-model"},
        "parts":[{"type":"text","id":null,"text":"answer"}],
        "finish_reason":"stop","usage":null,"cost":0.0,
        "time":{"completed":5}
    })
}

fn fork(
    store: &mut SessionStore,
    source: &str,
    target: &str,
    before: Option<&str>,
) -> linden_session_store::Result<(
    linden_session_store::SessionInfo,
    linden_session_store::CoreFork,
)> {
    store.fork_core_session(ForkCoreSession {
        source_id: source.into(),
        target_id: target.into(),
        before: before.map(str::to_owned),
        turn: false,
        now_ms: 9,
    })
}

#[test]
fn core_fork_preserves_inherited_settings_and_provenance_across_reopen_and_source_delete() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&path).unwrap();
    create(&mut store, "ses_parent", None);
    create(&mut store, "ses_source", Some("ses_parent"));
    store
        .switch_core_model_when_idle("ses_source", "fixture-model", 3)
        .unwrap();
    record(
        &mut store,
        "ses_source",
        "msg_prompt",
        "user",
        json!({"text":"hello"}),
    );
    record(
        &mut store,
        "ses_source",
        "msg_reply",
        "assistant",
        assistant(),
    );

    let (all, origin) = fork(&mut store, "ses_source", "ses_copy", None).unwrap();
    assert_eq!(all.parent_id, None);
    assert_eq!(
        store
            .get_session("ses_source")
            .unwrap()
            .unwrap()
            .parent_id
            .as_deref(),
        Some("ses_parent")
    );
    assert_eq!(all.directory, "/tmp/linden-core-fork-fixture");
    assert_eq!(all.title.as_deref(), Some("Plan (fork #1)"));
    assert_eq!(
        all.permissions,
        Some(json!([{"action":"read","effect":"ask"}]))
    );
    assert_eq!(all.metadata, Some(json!({"label":"fixture"})));
    assert_eq!(
        store.core_model_id("ses_copy").unwrap().as_deref(),
        Some("fixture-model")
    );
    assert_eq!(origin.session_id, "ses_source");
    assert_eq!(origin.boundary_type, "through");
    assert_eq!(origin.message_id, "msg_reply");
    let source = store.messages("ses_source").unwrap();
    let copy = store.messages("ses_copy").unwrap();
    assert_eq!(copy.len(), 2);
    for (old, new) in source.iter().zip(&copy) {
        assert_ne!(old.id, new.id);
        assert_eq!(old.seq, new.seq);
        assert_eq!(old.kind, new.kind);
        assert_eq!(old.body, new.body);
    }
    let (before, boundary) = fork(&mut store, "ses_copy", "ses_before", Some(&copy[1].id)).unwrap();
    assert_eq!(before.title.as_deref(), Some("Plan (fork #2)"));
    assert_eq!(boundary.boundary_type, "before");
    assert_eq!(store.messages("ses_before").unwrap().len(), 1);

    store.delete_core_session("ses_source", |_| false).unwrap();
    drop(store);
    let reopened = SessionStore::open(&path).unwrap();
    assert!(reopened.get_session("ses_source").unwrap().is_none());
    assert_eq!(reopened.get_core_fork("ses_copy").unwrap(), Some(origin));
    assert_eq!(reopened.messages("ses_copy").unwrap(), copy);
}

#[test]
fn core_fork_turn_keeps_only_the_last_question_and_its_answer() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = SessionStore::open(temp.path().join("sessions.sqlite")).unwrap();
    create(&mut store, "ses_source", None);
    record(
        &mut store,
        "ses_source",
        "msg_q1",
        "user",
        json!({"text":"first"}),
    );
    record(&mut store, "ses_source", "msg_a1", "assistant", assistant());
    record(
        &mut store,
        "ses_source",
        "msg_q2",
        "user",
        json!({"text":"second"}),
    );
    record_at(
        &mut store,
        "ses_source",
        "msg_call",
        "assistant",
        tool_calls(&[("call_1", "webfetch")], 5),
        5,
    );
    record_at(
        &mut store,
        "ses_source",
        "msg_result",
        "tool",
        tool_result("call_1", "webfetch", false, 6),
        6,
    );
    record(&mut store, "ses_source", "msg_a2", "assistant", assistant());
    record(
        &mut store,
        "ses_source",
        "msg_q3",
        "user",
        json!({"text":"third"}),
    );
    record(&mut store, "ses_source", "msg_a3", "assistant", assistant());

    let turn = |store: &mut SessionStore, target: &str, before: Option<&str>| {
        store.fork_core_session(ForkCoreSession {
            source_id: "ses_source".into(),
            target_id: target.into(),
            before: before.map(str::to_owned),
            turn: true,
            now_ms: 9,
        })
    };
    // Through the second answer: its question, tool group and answer only.
    let (_, origin) = turn(&mut store, "ses_turn", Some("msg_q3")).unwrap();
    assert_eq!(origin.boundary_type, "before");
    let source = store.messages("ses_source").unwrap();
    let copy = store.messages("ses_turn").unwrap();
    assert_eq!(copy.len(), 4);
    for (old, new) in source[2..6].iter().zip(&copy) {
        assert_eq!(
            (old.seq, &old.kind, &old.body),
            (new.seq, &new.kind, &new.body)
        );
    }
    // The whole history: the last turn.
    turn(&mut store, "ses_last", None).unwrap();
    let last = store.messages("ses_last").unwrap();
    assert_eq!(last.len(), 2);
    assert_eq!(last[0].body, json!({"text":"third"}));

    // A history without a user message has no turn to keep.
    create(&mut store, "ses_answers", None);
    record(
        &mut store,
        "ses_answers",
        "msg_only",
        "assistant",
        assistant(),
    );
    let err = store
        .fork_core_session(ForkCoreSession {
            source_id: "ses_answers".into(),
            target_id: "ses_none".into(),
            before: None,
            turn: true,
            now_ms: 9,
        })
        .unwrap_err();
    assert!(matches!(err, StoreError::Invalid(_)), "{err:?}");
    assert!(store.get_session("ses_none").unwrap().is_none());
}

#[test]
fn core_fork_rejects_conflicts_unsettled_and_unsupported_history_without_writes() {
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_source", None);
    assert!(matches!(
        fork(&mut store, "ses_source", "ses_empty", None),
        Err(StoreError::Invalid(_))
    ));
    record(
        &mut store,
        "ses_source",
        "msg_prompt",
        "user",
        json!({"text":"hello"}),
    );
    assert!(matches!(
        fork(&mut store, "ses_source", "ses_source", None),
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        fork(&mut store, "ses_source", "ses_missing", Some("msg_missing")),
        Err(StoreError::Invalid(_))
    ));
    assert!(matches!(
        fork(&mut store, "ses_source", "ses_first", Some("msg_prompt")),
        Err(StoreError::Invalid(_))
    ));
    record(
        &mut store,
        "ses_source",
        "msg_unsettled",
        "assistant",
        json!({"executor":{"version":1},"parts":[],"finish_reason":"stop","usage":null,"cost":0.0,"time":{}}),
    );
    assert!(matches!(
        fork(
            &mut store,
            "ses_source",
            "ses_unsettled",
            Some("msg_unsettled")
        ),
        Err(StoreError::Unsettled(_))
    ));
    assert!(store.get_session("ses_unsettled").unwrap().is_none());
    assert!(store.get_core_fork("ses_unsettled").unwrap().is_none());

    create(&mut store, "ses_media", None);
    record(
        &mut store,
        "ses_media",
        "msg_media",
        "user",
        json!({"text":"look","files":[{"source":{"type":"uri","uri":"file:///outside"}}]}),
    );
    assert!(matches!(
        fork(&mut store, "ses_media", "ses_media_copy", None),
        Err(StoreError::Unavailable(_))
    ));
    assert!(store.get_session("ses_media_copy").unwrap().is_none());

    create(&mut store, "ses_tool", None);
    record(
        &mut store,
        "ses_tool",
        "msg_tool",
        "tool",
        json!({"result":"done"}),
    );
    assert!(matches!(
        fork(&mut store, "ses_tool", "ses_tool_copy", None),
        Err(StoreError::Unavailable(_))
    ));
    assert!(store.get_session("ses_tool_copy").unwrap().is_none());

    create(&mut store, "ses_compaction", None);
    record(
        &mut store,
        "ses_compaction",
        "msg_before_summary",
        "user",
        json!({"text":"old context"}),
    );
    record(
        &mut store,
        "ses_compaction",
        "msg_summary",
        "compaction",
        json!({
            "reason":"manual", "text":"summary", "resume_pending":false,
            "checkpoint":{"version":1,"through_seq":99,"source_last_seq":1},
            "time":{"completed":5}
        }),
    );
    assert!(matches!(
        fork(&mut store, "ses_compaction", "ses_compaction_copy", None),
        Err(StoreError::Unavailable(_))
    ));
    assert!(store.get_session("ses_compaction_copy").unwrap().is_none());
}

#[test]
fn core_fork_rejects_pending_work_and_copy_id_collisions_atomically() {
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_source", None);
    record(
        &mut store,
        "ses_source",
        "msg_prompt",
        "user",
        json!({"text":"hello"}),
    );
    store
        .admit_inbox(AdmitInbox {
            id: "msg_pending".into(),
            session_id: "ses_source".into(),
            kind: InboxKind::User,
            payload: json!({"text":"later"}),
            delivery: Delivery::Steer,
            now_ms: 6,
        })
        .unwrap();
    assert!(matches!(
        fork(&mut store, "ses_source", "ses_busy", None),
        Err(StoreError::Busy(_))
    ));
    assert!(store.get_session("ses_busy").unwrap().is_none());
    store.cancel_inbox("ses_source", "msg_pending").unwrap();
    store.claim_execution("ses_source", 7).unwrap();
    assert!(matches!(
        fork(&mut store, "ses_source", "ses_claimed", None),
        Err(StoreError::Busy(_))
    ));
    store
        .end_execution("ses_source", linden_session_store::ExecutionEnd::Completed)
        .unwrap();

    create(&mut store, "ses_other", None);
    store
        .admit_inbox(AdmitInbox {
            id: "msg_fork_collision_1".into(),
            session_id: "ses_other".into(),
            kind: InboxKind::User,
            payload: json!({"text":"reserved"}),
            delivery: Delivery::Steer,
            now_ms: 8,
        })
        .unwrap();
    assert!(matches!(
        fork(&mut store, "ses_source", "ses_collision", None),
        Err(StoreError::Conflict(_))
    ));
    assert!(store.get_session("ses_collision").unwrap().is_none());
    assert!(store.get_core_fork("ses_collision").unwrap().is_none());
}

#[test]
fn core_fork_rejects_pending_and_settled_forms_and_requests_without_writes() {
    let mut store = SessionStore::in_memory().unwrap();
    for id in [
        "ses_pending_form",
        "ses_settled_form",
        "ses_pending_request",
        "ses_settled_request",
    ] {
        create(&mut store, id, None);
        record(
            &mut store,
            id,
            &format!("msg_{id}"),
            "user",
            json!({"text":"visible"}),
        );
    }
    for (session, form_id) in [
        ("ses_pending_form", "frm_pending"),
        ("ses_settled_form", "frm_settled"),
    ] {
        store
            .create_form(
                session,
                json!({"id":form_id,"sessionID":session,"title":"Question","fields":[{"key":"q","type":"string"}]}),
                4,
            )
            .unwrap();
    }
    store
        .settle_form(
            "ses_settled_form",
            "frm_settled",
            json!({"status":"cancelled"}),
            5,
        )
        .unwrap();
    for (session, request_id) in [
        ("ses_pending_request", "req_pending"),
        ("ses_settled_request", "req_settled"),
    ] {
        store
            .record_request(NewRequest {
                id: request_id.into(),
                session_id: session.into(),
                kind: RequestKind::Question,
                payload: json!({"request":{"questions":[]}}),
                now_ms: 4,
            })
            .unwrap();
    }
    store
        .resolve_request(
            "ses_settled_request",
            "req_settled",
            json!({"answers":[]}),
            5,
        )
        .unwrap();

    // A settled form stays with the source; the fork copies the history.
    fork(
        &mut store,
        "ses_settled_form",
        "ses_settled_form_copy",
        None,
    )
    .unwrap();
    assert_eq!(store.messages("ses_settled_form_copy").unwrap().len(), 1);
    for (source, target, busy) in [
        ("ses_pending_form", "ses_pending_form_copy", true),
        ("ses_pending_request", "ses_pending_request_copy", true),
        ("ses_settled_request", "ses_settled_request_copy", false),
    ] {
        let result = fork(&mut store, source, target, None);
        if busy {
            assert!(matches!(result, Err(StoreError::Busy(_))), "{source}");
        } else {
            assert!(
                matches!(result, Err(StoreError::Unavailable(_))),
                "{source}"
            );
        }
        assert!(store.get_session(target).unwrap().is_none());
        assert!(store.get_core_fork(target).unwrap().is_none());
        assert_eq!(store.messages(source).unwrap().len(), 1);
    }
}

#[test]
fn core_fork_leaves_subagents_behind_and_rejects_residual_revert_state() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&path).unwrap();
    create(&mut store, "ses_parent_with_child", None);
    record(
        &mut store,
        "ses_parent_with_child",
        "msg_parent",
        "user",
        json!({"text":"visible"}),
    );
    create(&mut store, "ses_child", Some("ses_parent_with_child"));
    fork(&mut store, "ses_parent_with_child", "ses_parent_copy", None).unwrap();
    // The subagent stays with its conversation.
    assert_eq!(
        store
            .get_session("ses_child")
            .unwrap()
            .unwrap()
            .parent_id
            .as_deref(),
        Some("ses_parent_with_child")
    );
    assert!(store
        .list_sessions()
        .unwrap()
        .iter()
        .all(|session| session.parent_id.as_deref() != Some("ses_parent_copy")));

    create(&mut store, "ses_residual_revert", None);
    record(
        &mut store,
        "ses_residual_revert",
        "msg_revert",
        "user",
        json!({"text":"visible"}),
    );
    // A residual row with a clear staged flag must still fail closed.
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute(
            "INSERT INTO linden_session_revert(session_id,message_id,staged_at_ms)
             VALUES (?1,?2,?3)",
            rusqlite::params!["ses_residual_revert", "msg_revert", 6],
        )
        .unwrap();
    assert!(matches!(
        fork(&mut store, "ses_residual_revert", "ses_revert_copy", None),
        Err(StoreError::Unavailable(_))
    ));
    assert!(store.get_session("ses_revert_copy").unwrap().is_none());
    assert!(store.get_core_fork("ses_revert_copy").unwrap().is_none());
}

#[test]
fn core_fork_copies_completed_tool_history_without_runtime_attempts_or_requests() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&path).unwrap();
    create(&mut store, "ses_tools", None);
    record_at(
        &mut store,
        "ses_tools",
        "msg_user",
        "user",
        json!({"text":"inspect and write"}),
        3,
    );
    record_at(
        &mut store,
        "ses_tools",
        "msg_calls",
        "assistant",
        tool_calls(
            &[
                ("call_read", "read"),
                ("call_denied", "write"),
                ("call_write", "write"),
            ],
            10,
        ),
        10,
    );
    store
        .begin_tool_attempt("ses_tools", "req:msg_calls:call_read", None)
        .unwrap();
    store
        .begin_tool_attempt("ses_tools", "req:msg_calls:call_write", None)
        .unwrap();
    store
        .record_tool_pause(
            "ses_tools",
            "req:msg_calls:call_write",
            RequestKind::Permission,
            json!({
                "tool_call":{"id":"call_write","name":"write","input":{}},
                "request":{"action":"write"}
            }),
            10,
        )
        .unwrap();
    store
        .resolve_request(
            "ses_tools",
            "req:msg_calls:call_write",
            json!({"decision":"once"}),
            11,
        )
        .unwrap();
    store
        .begin_tool_attempt(
            "ses_tools",
            "req:msg_calls:call_write",
            Some("req:msg_calls:call_write"),
        )
        .unwrap();
    store
        .record_request(NewRequest {
            id: "req:msg_calls:call_denied".into(),
            session_id: "ses_tools".into(),
            kind: RequestKind::Permission,
            payload: json!({
                "tool_call":{"id":"call_denied","name":"write","input":{}},
                "request":{"action":"write"}
            }),
            now_ms: 10,
        })
        .unwrap();
    store
        .resolve_request(
            "ses_tools",
            "req:msg_calls:call_denied",
            json!({"decision":"deny"}),
            11,
        )
        .unwrap();
    record_at(
        &mut store,
        "ses_tools",
        "msg_denied",
        "tool",
        tool_result("call_denied", "write", true, 11),
        11,
    );
    record_at(
        &mut store,
        "ses_tools",
        "msg_read",
        "tool",
        tool_result("call_read", "read", false, 12),
        12,
    );
    record_at(
        &mut store,
        "ses_tools",
        "msg_write",
        "tool",
        tool_result("call_write", "write", false, 13),
        13,
    );
    record_at(
        &mut store,
        "ses_tools",
        "msg_final",
        "assistant",
        json!({
            "executor":{"version":1,"model_id":"fixture-model"},
            "parts":[{"type":"text","id":null,"text":"finished"}],
            "finish_reason":"stop","usage":null,"cost":0.0,
            "time":{"completed":15}
        }),
        14,
    );
    let source = store.messages("ses_tools").unwrap();
    let (copy, _) = fork(&mut store, "ses_tools", "ses_tool_copy", None).unwrap();
    assert_eq!(copy.id, "ses_tool_copy");
    let copied = store.messages("ses_tool_copy").unwrap();
    assert_eq!(copied.len(), source.len());
    for (old, new) in source.iter().zip(&copied) {
        assert_ne!(old.id, new.id);
        assert_eq!(old.kind, new.kind);
        assert_eq!(old.body, new.body);
    }
    assert_eq!(
        store
            .export_core_records("ses_tool_copy", |_| false)
            .unwrap()
            .version,
        3
    );
    let before_final = fork(
        &mut store,
        "ses_tools",
        "ses_tool_prefix",
        Some("msg_final"),
    )
    .unwrap();
    assert_eq!(before_final.1.boundary_type, "before");
    assert_eq!(store.messages("ses_tool_prefix").unwrap().len(), 5);
    assert!(matches!(
        fork(
            &mut store,
            "ses_tools",
            "ses_partial_tool",
            Some("msg_write")
        ),
        Err(StoreError::Unavailable(_))
    ));
    assert!(store.get_session("ses_partial_tool").unwrap().is_none());
    let (second_copy, _) = fork(&mut store, "ses_tool_copy", "ses_tool_second_copy", None).unwrap();
    assert_eq!(second_copy.id, "ses_tool_second_copy");
    drop(store);
    let connection = rusqlite::Connection::open(&path).unwrap();
    for target in ["ses_tool_copy", "ses_tool_prefix", "ses_tool_second_copy"] {
        let attempts: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM linden_tool_attempt WHERE session_id=?1",
                [target],
                |row| row.get(0),
            )
            .unwrap();
        let requests: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM linden_request WHERE session_id=?1",
                [target],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!((attempts, requests), (0, 0), "{target}");
    }
}

#[test]
fn core_fork_rejects_unproven_tool_history_and_unrelated_requests_atomically() {
    for case in [
        "missing_result",
        "wrong_name",
        "residual_attempt",
        "wrong_attempt_identity",
        "unrelated_request",
        "pending_request",
        "awaiting_attempt",
        "wrong_request_payload",
        "reasoning_continuation",
        "redacted_thinking",
        "provider_block",
        "split_group",
    ] {
        let mut store = SessionStore::in_memory().unwrap();
        create(&mut store, "ses_source", None);
        let mut calls_body = tool_calls(&[("call_read", "read")], 10);
        if case == "reasoning_continuation" {
            calls_body["parts"].as_array_mut().unwrap().insert(
                0,
                json!({
                    "type":"reasoning","id":null,"text":"thought","continuation":{"opaque":true}
                }),
            );
        }
        if case == "redacted_thinking" {
            calls_body["parts"].as_array_mut().unwrap().insert(
                0,
                json!({
                    "type":"redacted_thinking","data":"opaque"
                }),
            );
        }
        if case == "provider_block" {
            calls_body["parts"]
                .as_array_mut()
                .unwrap()
                .insert(0, json!({
                    "type":"provider_block","protocol":"messages","block":{"type":"text","text":"opaque"}
                }));
        }
        record_at(
            &mut store,
            "ses_source",
            "msg_calls",
            "assistant",
            calls_body,
            10,
        );
        let attempt_id = match case {
            "wrong_attempt_identity" => "req:msg_other:call_read",
            _ => "req:msg_calls:call_read",
        };
        store
            .begin_tool_attempt("ses_source", attempt_id, None)
            .unwrap();
        if case == "residual_attempt" {
            store
                .begin_tool_attempt("ses_source", "req:msg_calls:orphan", None)
                .unwrap();
        }
        if matches!(
            case,
            "unrelated_request" | "pending_request" | "wrong_request_payload"
        ) {
            let id = if case == "wrong_request_payload" {
                "req:msg_calls:call_read"
            } else {
                "req_unrelated"
            };
            store
                .record_request(NewRequest {
                    id: id.into(),
                    session_id: "ses_source".into(),
                    kind: RequestKind::Question,
                    payload: if case == "wrong_request_payload" {
                        json!({
                            "tool_call":{"id":"call_read","name":"write","input":{}},
                            "request":{"questions":[]}
                        })
                    } else {
                        json!({"request":{"questions":[]}})
                    },
                    now_ms: 10,
                })
                .unwrap();
            if case != "pending_request" {
                store
                    .resolve_request("ses_source", id, json!({"answers":[]}), 11)
                    .unwrap();
            }
        }
        if case == "awaiting_attempt" {
            store
                .record_tool_pause(
                    "ses_source",
                    attempt_id,
                    RequestKind::Permission,
                    json!({
                        "tool_call":{"id":"call_read","name":"read","input":{}},
                        "request":{"action":"read"}
                    }),
                    10,
                )
                .unwrap();
            store
                .resolve_request("ses_source", attempt_id, json!({"decision":"once"}), 11)
                .unwrap();
        }
        if case != "missing_result" {
            record_at(
                &mut store,
                "ses_source",
                "msg_result",
                "tool",
                tool_result(
                    "call_read",
                    if case == "wrong_name" {
                        "write"
                    } else {
                        "read"
                    },
                    false,
                    11,
                ),
                11,
            );
        }
        let before = store.get_session("ses_source").unwrap();
        let result = fork(
            &mut store,
            "ses_source",
            &format!("ses_copy_{case}"),
            if case == "split_group" {
                Some("msg_result")
            } else {
                None
            },
        );
        if case == "pending_request" {
            assert!(matches!(result, Err(StoreError::Busy(_))), "{case}");
        } else {
            assert!(matches!(result, Err(StoreError::Unavailable(_))), "{case}");
        }
        assert_eq!(store.get_session("ses_source").unwrap(), before, "{case}");
        assert!(
            store
                .get_session(&format!("ses_copy_{case}"))
                .unwrap()
                .is_none(),
            "{case}"
        );
    }
}

#[test]
fn core_fork_rejects_request_time_and_attempt_link_mismatches() {
    for case in ["late_resolution", "wrong_attempt_request"] {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("sessions.sqlite");
        let mut store = SessionStore::open(&path).unwrap();
        create(&mut store, "ses_source", None);
        let calls = if case == "late_resolution" {
            vec![("call_read", "read")]
        } else {
            vec![("call_read", "read"), ("call_write", "write")]
        };
        record_at(
            &mut store,
            "ses_source",
            "msg_calls",
            "assistant",
            tool_calls(&calls, 10),
            10,
        );
        for (id, name) in &calls {
            let request_id = format!("req:msg_calls:{id}");
            store
                .begin_tool_attempt("ses_source", &request_id, None)
                .unwrap();
            store
                .record_tool_pause(
                    "ses_source",
                    &request_id,
                    RequestKind::Permission,
                    json!({
                        "tool_call":{"id":id,"name":name,"input":{}},
                        "request":{"action":name}
                    }),
                    10,
                )
                .unwrap();
            let resolved_at = if case == "late_resolution" { 14 } else { 11 };
            store
                .resolve_request(
                    "ses_source",
                    &request_id,
                    json!({"decision":"once"}),
                    resolved_at,
                )
                .unwrap();
            store
                .begin_tool_attempt("ses_source", &request_id, Some(&request_id))
                .unwrap();
            record_at(
                &mut store,
                "ses_source",
                &format!("msg_result_{id}"),
                "tool",
                tool_result(id, name, false, 12),
                12,
            );
        }
        if case == "wrong_attempt_request" {
            let connection = rusqlite::Connection::open(&path).unwrap();
            connection
                .execute(
                    "UPDATE linden_tool_attempt SET request_id=?1 WHERE id=?2",
                    ["req:msg_calls:call_write", "req:msg_calls:call_read"],
                )
                .unwrap();
        }
        assert!(
            matches!(
                fork(&mut store, "ses_source", "ses_copy", None),
                Err(StoreError::Unavailable(_))
            ),
            "{case}"
        );
        assert!(store.get_session("ses_copy").unwrap().is_none(), "{case}");
    }
}

#[test]
fn core_fork_copies_self_contained_media_reasoning_and_compaction_checkpoint() {
    const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGP4z8DwHwAFAAH/iZk9HQAAAABJRU5ErkJggg==";
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_rich_source", None);
    record_at(
        &mut store,
        "ses_rich_source",
        "msg_rich_media",
        "user",
        json!({
            "id":"msg_rich_media","type":"user","text":"inspect",
            "files":[{"data":PNG,"mime":"image/png","source":{"type":"inline"},"name":"pixel.png"}],
            "agents":[],"skills":[],"time":{"created":4},
            "executor":{"version":1},
            "parts":[
                {"type":"text","text":"inspect"},
                {"type":"media","kind":"image","mime_type":"image/png",
                 "location":format!("data:image/png;base64,{PNG}"),"filename":"pixel.png"}
            ]
        }),
        4,
    );
    record_at(
        &mut store,
        "ses_rich_source",
        "msg_rich_answer",
        "assistant",
        assistant(),
        5,
    );
    record_at(
        &mut store,
        "ses_rich_source",
        "msg_rich_compaction",
        "compaction",
        json!({
            "text":"pixel discussed","reason":"manual",
            "checkpoint":{"version":1,"through_seq":1,"source_last_seq":2},
            "usage":{"source":"host"},
            "resume_pending":false,"time":{"completed":6}
        }),
        6,
    );
    record_at(
        &mut store,
        "ses_rich_source",
        "msg_rich_followup",
        "user",
        json!({"text":"continue"}),
        7,
    );
    record_at(
        &mut store,
        "ses_rich_source",
        "msg_rich_reasoned",
        "assistant",
        json!({
            "executor":{"version":1,"model_id":"fixture-model"},
            "parts":[{"type":"reasoning","id":null,"text":"brief thought","continuation":null},
                     {"type":"text","id":null,"text":"done"}],
            "finish_reason":"stop","usage":null,"cost":0.0,
            "time":{"completed":8}
        }),
        8,
    );

    fork(&mut store, "ses_rich_source", "ses_rich_copy", None).unwrap();
    let source = store.messages("ses_rich_source").unwrap();
    let copy = store.messages("ses_rich_copy").unwrap();
    assert_eq!(copy.len(), source.len());
    assert_eq!(
        copy[0].body["parts"][1]["location"],
        source[0].body["parts"][1]["location"]
    );
    assert_eq!(copy[2].body["checkpoint"], source[2].body["checkpoint"]);
    assert_eq!(copy[4].body["parts"], source[4].body["parts"]);
    assert_ne!(copy[0].id, source[0].id);
    assert_eq!(copy[0].body["id"], copy[0].id);

    // The copied checkpoint still points to source sequence numbers, which
    // deliberately remain stable across a fork. A second fork must verify it.
    fork(&mut store, "ses_rich_copy", "ses_rich_copy_again", None).unwrap();
    assert_eq!(store.messages("ses_rich_copy_again").unwrap().len(), 5);
    fork(
        &mut store,
        "ses_rich_copy",
        "ses_rich_before_followup",
        Some(&copy[3].id),
    )
    .unwrap();
    assert_eq!(store.messages("ses_rich_before_followup").unwrap().len(), 3);
}

#[test]
fn core_fork_rejects_unbound_media_and_invalid_compaction_atomically() {
    const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGP4z8DwHwAFAAH/iZk9HQAAAABJRU5ErkJggg==";
    for (case, file_source, location, through) in [
        (
            "uri",
            json!({"type":"uri","uri":"file://remote/tmp/old.png"}),
            format!("data:image/png;base64,{PNG}"),
            1,
        ),
        (
            "mismatch",
            json!({"type":"inline"}),
            "data:image/png;base64,Zm9yZ2Vk".to_owned(),
            1,
        ),
        (
            "checkpoint",
            json!({"type":"inline"}),
            format!("data:image/png;base64,{PNG}"),
            99,
        ),
    ] {
        let mut store = SessionStore::in_memory().unwrap();
        create(&mut store, "ses_rich_source", None);
        record_at(
            &mut store,
            "ses_rich_source",
            "msg_rich_media",
            "user",
            json!({
                "id":"msg_rich_media","type":"user","text":"inspect",
                "files":[{"data":PNG,"mime":"image/png","source":file_source,"name":"pixel.png"}],
                "agents":[],"skills":[],"time":{"created":4},
                "executor":{"version":1},
                "parts":[{"type":"text","text":"inspect"},
                         {"type":"media","kind":"image","mime_type":"image/png",
                          "location":location,"filename":"pixel.png"}]
            }),
            4,
        );
        record_at(
            &mut store,
            "ses_rich_source",
            "msg_rich_compaction",
            "compaction",
            json!({
                "text":"pixel discussed","reason":"manual",
                "checkpoint":{"version":1,"through_seq":through,"source_last_seq":1},
                "resume_pending":true,"time":{"completed":5}
            }),
            5,
        );
        let target = format!("ses_rich_{case}");
        assert!(matches!(
            fork(&mut store, "ses_rich_source", &target, None),
            Err(StoreError::Unavailable(_))
        ));
        assert!(store.get_session(&target).unwrap().is_none());
    }
}

#[test]
fn core_fork_keeps_materialized_local_attachment_without_reopening_its_uri() {
    const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGP4z8DwHwAFAAH/iZk9HQAAAABJRU5ErkJggg==";
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_file_source", None);
    record_at(
        &mut store,
        "ses_file_source",
        "msg_file_source",
        "user",
        json!({
            "id":"msg_file_source","type":"user","text":"look",
            "agents":[],"skills":[],"time":{"created":4},
            "files":[{"data":PNG,"mime":"image/png",
                      "source":{"type":"uri","uri":"file:///missing/project/old.png"},
                      "name":"old.png"}],
            "executor":{"version":1},
            "parts":[{"type":"text","text":"look"},
                     {"type":"media","kind":"image","mime_type":"image/png",
                      "location":format!("data:image/png;base64,{PNG}"),"filename":"old.png"}]
        }),
        4,
    );
    fork(&mut store, "ses_file_source", "ses_file_copy", None).unwrap();
    let copy = store.messages("ses_file_copy").unwrap();
    assert_eq!(copy.len(), 1);
    assert_eq!(
        copy[0].body["files"][0]["source"]["uri"],
        "file:///missing/project/old.png"
    );
    assert_eq!(
        copy[0].body["parts"][1]["location"],
        format!("data:image/png;base64,{PNG}")
    );
}

#[test]
fn core_fork_preserves_valid_office_bytes_and_historical_source_without_reopening_uri() {
    use base64::{engine::general_purpose::STANDARD, Engine as _};

    for mime in [office::DOCX, office::XLSX, office::PPTX] {
        let bytes = office::fixture(mime);
        let data = STANDARD.encode(bytes);
        let mut store = SessionStore::in_memory().unwrap();
        create(&mut store, "ses_office_source", None);
        for (id, source) in [
            ("msg_office_inline", json!({"type":"inline"})),
            (
                "msg_office_missing_uri",
                json!({"type":"uri","uri":"file:///missing/office.bin"}),
            ),
        ] {
            record(
                &mut store,
                "ses_office_source",
                id,
                "user",
                json!({
                    "id":id,"type":"user","text":"inspect","time":{"created":4},
                    "executor":{"version":1},"agents":[],"skills":[],
                    "files":[{"data":data,"mime":mime,"source":source,"name":"source.bin"}],
                    "parts":[{"type":"text","text":"inspect"},
                             {"type":"media","kind":"document","mime_type":mime,
                              "location":format!("data:{mime};base64,{data}"),"filename":"source.bin"}]
                }),
            );
        }
        fork(&mut store, "ses_office_source", "ses_office_copy", None).unwrap();
        let source = store.messages("ses_office_source").unwrap();
        let copy = store.messages("ses_office_copy").unwrap();
        assert_eq!(copy.len(), 2);
        for (original, forked) in source.iter().zip(copy.iter()) {
            assert_eq!(
                forked.body["files"][0]["data"],
                original.body["files"][0]["data"]
            );
            assert_eq!(forked.body["files"][0]["mime"], mime);
            assert_eq!(
                forked.body["files"][0]["source"],
                original.body["files"][0]["source"]
            );
            assert_eq!(forked.body["parts"][1], original.body["parts"][1]);
            assert_ne!(forked.id, original.id);
        }
    }
}

#[test]
fn core_fork_rejects_forged_office_even_before_bad_message_atomically() {
    use base64::{engine::general_purpose::STANDARD, Engine as _};

    let bytes = office::fixture(office::DOCX);
    let data = STANDARD.encode(bytes);
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_office_bad_source", None);
    record(
        &mut store,
        "ses_office_bad_source",
        "msg_good",
        "user",
        json!({"text":"before"}),
    );
    record(
        &mut store,
        "ses_office_bad_source",
        "msg_bad",
        "user",
        json!({
            "id":"msg_bad","type":"user","text":"inspect","time":{"created":4},
            "executor":{"version":1},"agents":[],"skills":[],
            "files":[{"data":data,"mime":office::XLSX,
                      "source":{"type":"uri","uri":"file:///missing/forged.xlsx"},
                      "name":"forged.xlsx"}],
            "parts":[{"type":"text","text":"inspect"},
                     {"type":"media","kind":"document","mime_type":office::XLSX,
                      "location":format!("data:{};base64,{data}",office::XLSX),
                      "filename":"forged.xlsx"}]
        }),
    );
    let source = store.messages("ses_office_bad_source").unwrap();
    let cursor = store.journal_since(None, 64).unwrap().cursor;
    for (target, before) in [
        ("ses_office_bad_all", None),
        ("ses_office_bad_prefix", Some("msg_bad")),
    ] {
        assert!(matches!(
            fork(&mut store, "ses_office_bad_source", target, before),
            Err(StoreError::Unavailable(_))
        ));
        assert!(store.get_session(target).unwrap().is_none());
    }
    assert_eq!(store.messages("ses_office_bad_source").unwrap(), source);
    assert!(store
        .journal_since(Some(&cursor), 64)
        .unwrap()
        .events
        .is_empty());
}
