use linden_session_store::*;
use serde_json::{json, Value};
use tempfile::tempdir;

fn root(store: &mut SessionStore, id: &str, at: i64) -> SessionInfo {
    store
        .create_session(CreateSession {
            id: id.into(),
            parent_id: None,
            directory: Some("/tmp/work".into()),
            title: Some("initial".into()),
            permissions: Some(json!({"read": "allow"})),
            metadata: Some(json!({"source": "test"})),
            now_ms: at,
        })
        .unwrap()
}

fn admit(
    store: &mut SessionStore,
    id: &str,
    session_id: &str,
    kind: InboxKind,
    delivery: Delivery,
    payload: Value,
    at: i64,
) -> Admission {
    store
        .admit_inbox(AdmitInbox {
            id: id.into(),
            session_id: session_id.into(),
            kind,
            payload,
            delivery,
            now_ms: at,
        })
        .unwrap()
}

#[test]
fn duplicate_create_keeps_original_and_child_inherits() {
    let mut store = SessionStore::in_memory().unwrap();
    let original = root(&mut store, "ses_parent", 10);
    let duplicate = store
        .create_session(CreateSession {
            id: "ses_parent".into(),
            parent_id: Some("ses_missing".into()),
            directory: Some("/different".into()),
            title: Some("replacement".into()),
            permissions: None,
            metadata: None,
            now_ms: 99,
        })
        .unwrap();
    assert_eq!(duplicate, original);
    let child = store
        .create_session(CreateSession {
            id: "ses_child".into(),
            parent_id: Some("ses_parent".into()),
            directory: None,
            title: None,
            permissions: None,
            metadata: None,
            now_ms: 20,
        })
        .unwrap();
    assert_eq!(child.directory, "/tmp/work");
    assert_eq!(child.permissions, original.permissions);
    assert_eq!(child.metadata, original.metadata);
    assert!(matches!(
        store.create_session(CreateSession {
            id: "ses_orphan".into(),
            parent_id: Some("ses_missing".into()),
            directory: None,
            title: None,
            permissions: None,
            metadata: None,
            now_ms: 1,
        }),
        Err(StoreError::NotFound(_))
    ));
}

#[test]
fn inbox_first_submission_wins_before_and_after_delivery() {
    let mut store = SessionStore::in_memory().unwrap();
    root(&mut store, "ses_one", 1);
    root(&mut store, "ses_two", 1);
    let first = admit(
        &mut store,
        "msg_same",
        "ses_one",
        InboxKind::User,
        Delivery::Queue,
        json!({"text":"first"}),
        2,
    );
    assert!(matches!(first, Admission::Enqueued(_)));
    assert_eq!(
        store.message_id_owner("msg_same").unwrap().as_deref(),
        Some("ses_one")
    );
    assert_eq!(store.message_id_owner("msg_absent").unwrap(), None);
    let retry = admit(
        &mut store,
        "msg_same",
        "ses_one",
        InboxKind::User,
        Delivery::Steer,
        json!({"text":"second"}),
        3,
    );
    match retry {
        Admission::AlreadyPending(item) => {
            assert_eq!(item.payload, json!({"text":"first"}));
            assert_eq!(item.delivery, Delivery::Queue);
        }
        _ => panic!("expected pending retry"),
    }
    assert!(matches!(
        store.admit_inbox(AdmitInbox {
            id: "msg_same".into(),
            session_id: "ses_two".into(),
            kind: InboxKind::User,
            payload: json!({"text":"other"}),
            delivery: Delivery::Queue,
            now_ms: 4,
        }),
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        store.promote("ses_one", PromotionScope::Steer).unwrap(),
        Promotion::Idle
    ));
    let delivered = store.promote("ses_one", PromotionScope::Input).unwrap();
    assert!(
        matches!(delivered, Promotion::Delivered(ref items) if items.len()==1 && items[0].body==json!({"text":"first"}))
    );
    assert!(store.inbox("ses_one").unwrap().is_empty());
    assert_eq!(
        store.message_id_owner("msg_same").unwrap().as_deref(),
        Some("ses_one")
    );
    let retry = admit(
        &mut store,
        "msg_same",
        "ses_one",
        InboxKind::User,
        Delivery::Steer,
        json!({"text":"third"}),
        5,
    );
    assert!(
        matches!(retry, Admission::AlreadyDelivered(ref item) if item.body==json!({"text":"first"}))
    );
    assert_eq!(store.messages("ses_one").unwrap().len(), 1);
}

#[test]
fn pending_id_cannot_be_recorded_as_a_second_message() {
    let mut store = SessionStore::in_memory().unwrap();
    root(&mut store, "ses_one", 1);
    root(&mut store, "ses_two", 1);
    admit(
        &mut store,
        "msg_cross_table",
        "ses_one",
        InboxKind::User,
        Delivery::Queue,
        json!({"text":"first"}),
        2,
    );
    assert!(matches!(
        store.record_message(
            NewMessage {
                id: "msg_cross_table".into(),
                session_id: "ses_two".into(),
                kind: "user".into(),
                body: json!({"text":"second"}),
                created_at_ms: 3,
            },
            3,
        ),
        Err(StoreError::Conflict(id)) if id == "msg_cross_table"
    ));
    assert!(store.messages("ses_two").unwrap().is_empty());
    assert_eq!(store.inbox("ses_one").unwrap().len(), 1);
    assert_eq!(
        store
            .message_id_owner("msg_cross_table")
            .unwrap()
            .as_deref(),
        Some("ses_one")
    );
}

#[test]
fn steer_precedes_queue_and_compaction_stays_before_move() {
    let mut store = SessionStore::in_memory().unwrap();
    root(&mut store, "ses_work", 1);
    admit(
        &mut store,
        "msg_queue",
        "ses_work",
        InboxKind::User,
        Delivery::Queue,
        json!({"text":"queued"}),
        2,
    );
    admit(
        &mut store,
        "msg_steer",
        "ses_work",
        InboxKind::User,
        Delivery::Steer,
        json!({"text":"steer"}),
        3,
    );
    let first = store.promote("ses_work", PromotionScope::Input).unwrap();
    assert!(matches!(first, Promotion::Delivered(ref items) if items[0].id=="msg_steer"));
    assert!(matches!(
        store.promote("ses_work", PromotionScope::Steer).unwrap(),
        Promotion::Idle
    ));
    store
        .change_delivery("ses_work", "msg_queue", Delivery::Steer)
        .unwrap();
    assert!(
        matches!(store.promote("ses_work", PromotionScope::Steer).unwrap(), Promotion::Delivered(ref items) if items[0].id=="msg_queue")
    );
    admit(
        &mut store,
        "msg_before",
        "ses_work",
        InboxKind::User,
        Delivery::Steer,
        json!({"text":"before"}),
        4,
    );
    admit(
        &mut store,
        "msg_move",
        "ses_work",
        InboxKind::Move,
        Delivery::Steer,
        json!({"location":{"directory":"/tmp/other"}}),
        5,
    );
    admit(
        &mut store,
        "msg_compact",
        "ses_work",
        InboxKind::Compaction,
        Delivery::Steer,
        json!({}),
        6,
    );
    assert!(
        matches!(store.promote("ses_work", PromotionScope::Steer).unwrap(), Promotion::Delivered(ref items) if items[0].id=="msg_before")
    );
    assert!(
        matches!(store.promote("ses_work", PromotionScope::Steer).unwrap(), Promotion::NeedsControl(ref item) if item.id=="msg_move")
    );
    store
        .complete_control("ses_work", "msg_move", Some("/tmp/other"), 7)
        .unwrap();
    assert_eq!(
        store.get_session("ses_work").unwrap().unwrap().directory,
        "/tmp/other"
    );
    assert!(
        matches!(store.promote("ses_work", PromotionScope::Steer).unwrap(), Promotion::NeedsControl(ref item) if item.id=="msg_compact")
    );
    store
        .complete_compaction(CompleteCompaction {
            session_id: "ses_work",
            control_id: "msg_compact",
            summary_id: "msg_summary_1",
            summary: "Earlier request summary",
            summarized_through_seq: 2,
            source_last_seq: 3,
            usage: None,
            now_ms: 8,
        })
        .unwrap();
    assert!(store.inbox("ses_work").unwrap().is_empty());
    // When compaction is before the first move, it precedes earlier steer text.
    admit(
        &mut store,
        "msg_text",
        "ses_work",
        InboxKind::User,
        Delivery::Steer,
        json!({"text":"raw"}),
        9,
    );
    admit(
        &mut store,
        "msg_compact2",
        "ses_work",
        InboxKind::Compaction,
        Delivery::Steer,
        json!({}),
        10,
    );
    assert!(
        matches!(store.promote("ses_work", PromotionScope::Steer).unwrap(), Promotion::NeedsControl(ref item) if item.id=="msg_compact2")
    );
}

#[test]
fn interrupted_resume_scope_keeps_queued_messages_parked_but_accepts_first_control() {
    let mut store = SessionStore::in_memory().unwrap();
    root(&mut store, "ses_resume", 1);
    admit(
        &mut store,
        "msg_queued",
        "ses_resume",
        InboxKind::User,
        Delivery::Queue,
        json!({"text":"later"}),
        2,
    );
    admit(
        &mut store,
        "msg_move_behind",
        "ses_resume",
        InboxKind::Move,
        Delivery::Queue,
        json!({"location":{"directory":"/tmp/other"}}),
        3,
    );
    assert!(matches!(
        store
            .promote("ses_resume", PromotionScope::SteerOrControl)
            .unwrap(),
        Promotion::Idle
    ));
    assert_eq!(store.inbox("ses_resume").unwrap().len(), 2);

    store
        .change_delivery("ses_resume", "msg_queued", Delivery::Steer)
        .unwrap();
    assert!(matches!(
        store
            .promote("ses_resume", PromotionScope::SteerOrControl)
            .unwrap(),
        Promotion::Delivered(ref rows) if rows[0].id == "msg_queued"
    ));
    assert!(matches!(
        store
            .promote("ses_resume", PromotionScope::SteerOrControl)
            .unwrap(),
        Promotion::NeedsControl(ref item) if item.id == "msg_move_behind"
    ));
    store
        .complete_control("ses_resume", "msg_move_behind", Some("/tmp/other"), 4)
        .unwrap();
    assert!(store.inbox("ses_resume").unwrap().is_empty());
}

#[test]
fn pending_and_requests_survive_restart_and_first_answer_wins() {
    let dir = tempdir().unwrap();
    let db = dir.path().join("session.sqlite");
    {
        let mut store = SessionStore::open(&db).unwrap();
        root(&mut store, "ses_persist", 1);
        admit(
            &mut store,
            "msg_pending",
            "ses_persist",
            InboxKind::User,
            Delivery::Queue,
            json!({"text":"persist"}),
            2,
        );
        store
            .record_request(NewRequest {
                id: "per_1".into(),
                session_id: "ses_persist".into(),
                kind: RequestKind::Permission,
                payload: json!({"action":"read"}),
                now_ms: 3,
            })
            .unwrap();
        store
            .record_request(NewRequest {
                id: "que_1".into(),
                session_id: "ses_persist".into(),
                kind: RequestKind::Question,
                payload: json!({"questions":["which?"]}),
                now_ms: 4,
            })
            .unwrap();
    }
    {
        let mut store = SessionStore::open(&db).unwrap();
        assert_eq!(store.inbox("ses_persist").unwrap().len(), 1);
        assert_eq!(store.pending_requests("ses_persist").unwrap().len(), 2);
        let answered = store
            .resolve_request("ses_persist", "que_1", json!({"answer":"A"}), 5)
            .unwrap();
        assert_eq!(answered.status, RequestStatus::Resolved);
        let retry = store
            .resolve_request("ses_persist", "que_1", json!({"answer":"B"}), 6)
            .unwrap();
        assert_eq!(retry.response, Some(json!({"answer":"A"})));
        assert_eq!(
            store
                .request("ses_persist", "que_1")
                .unwrap()
                .unwrap()
                .response,
            Some(json!({"answer":"A"}))
        );
        assert!(store.request("ses_persist", "missing").unwrap().is_none());
        assert_eq!(store.pending_requests("ses_persist").unwrap().len(), 1);
    }
}

#[test]
fn claims_survive_crash_and_shutdown_but_terminal_releases() {
    let dir = tempdir().unwrap();
    let db = dir.path().join("claims.sqlite");
    {
        let mut store = SessionStore::open(&db).unwrap();
        root(&mut store, "ses_claim", 1);
        let claim = store.claim_execution("ses_claim", 10).unwrap();
        assert_eq!(claim.claimed_at_ms, 10);
        assert_eq!(
            store
                .claim_execution("ses_claim", 20)
                .unwrap()
                .claimed_at_ms,
            10
        );
        assert_eq!(store.increment_resume_attempts("ses_claim").unwrap(), 1);
        store
            .end_execution("ses_claim", ExecutionEnd::ShutdownInterrupted)
            .unwrap();
    }
    {
        let mut store = SessionStore::open(&db).unwrap();
        assert_eq!(store.recoverable_claims().unwrap()[0].resume_attempts, 1);
        assert_eq!(store.increment_resume_attempts("ses_claim").unwrap(), 2);
        store
            .end_execution("ses_claim", ExecutionEnd::Completed)
            .unwrap();
        assert!(store.recoverable_claims().unwrap().is_empty());
        assert_eq!(
            store
                .claim_execution("ses_claim", 30)
                .unwrap()
                .resume_attempts,
            0
        );
    }
}
