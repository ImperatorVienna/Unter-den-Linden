use linden_session_store::{
    AdmitInbox, CompleteCompaction, CreateSession, Delivery, InboxKind, NewMessage, SessionStore,
    StoreError,
};
use serde_json::json;

const SESSION: &str = "ses_compaction";

fn setup() -> SessionStore {
    let mut store = SessionStore::in_memory().unwrap();
    store
        .create_session(CreateSession {
            id: SESSION.into(),
            parent_id: None,
            directory: Some("/tmp/compaction-test".into()),
            title: None,
            permissions: None,
            metadata: None,
            now_ms: 1,
        })
        .unwrap();
    for (id, text) in [("msg_old", "old"), ("msg_recent", "recent")] {
        store
            .record_message(
                NewMessage {
                    id: id.into(),
                    session_id: SESSION.into(),
                    kind: "user".into(),
                    body: json!({"text":text}),
                    created_at_ms: 2,
                },
                2,
            )
            .unwrap();
    }
    store
        .admit_inbox(AdmitInbox {
            id: "msg_control".into(),
            session_id: SESSION.into(),
            kind: InboxKind::Compaction,
            payload: json!({}),
            delivery: Delivery::Steer,
            now_ms: 3,
        })
        .unwrap();
    store
}

#[test]
fn summary_and_control_commit_atomically_without_deleting_originals() {
    let mut store = setup();
    assert!(matches!(
        store.complete_control(SESSION, "msg_control", None, 4),
        Err(StoreError::Invalid(_))
    ));
    assert!(matches!(
        store.complete_compaction(CompleteCompaction {
            session_id: SESSION,
            control_id: "msg_control",
            summary_id: "msg_summary",
            summary: "",
            summarized_through_seq: 1,
            source_last_seq: 2,
            usage: None,
            now_ms: 4
        }),
        Err(StoreError::Invalid(_))
    ));
    assert!(matches!(
        store.complete_compaction(CompleteCompaction {
            session_id: SESSION,
            control_id: "msg_control",
            summary_id: "msg_summary",
            summary: "summary",
            summarized_through_seq: 1,
            source_last_seq: 1,
            usage: None,
            now_ms: 4
        }),
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(store.inbox(SESSION).unwrap().len(), 1);
    assert_eq!(store.messages(SESSION).unwrap().len(), 2);
    let committed = store
        .complete_compaction(CompleteCompaction {
            session_id: SESSION,
            control_id: "msg_control",
            summary_id: "msg_summary",
            summary: "summary",
            summarized_through_seq: 1,
            source_last_seq: 2,
            usage: None,
            now_ms: 4,
        })
        .unwrap();
    assert_eq!(committed.seq, 3);
    assert_eq!(committed.body["checkpoint"]["through_seq"], 1);
    assert_eq!(committed.body["checkpoint"]["source_last_seq"], 2);
    assert!(store.inbox(SESSION).unwrap().is_empty());
    let history = store.messages(SESSION).unwrap();
    assert_eq!(history.len(), 3);
    assert_eq!(history[0].body["text"], "old");
    assert_eq!(history[1].body["text"], "recent");
}

#[test]
fn concurrent_visible_change_rejects_stale_summary_without_consuming_control() {
    let mut store = setup();
    store
        .record_message(
            NewMessage {
                id: "msg_new".into(),
                session_id: SESSION.into(),
                kind: "user".into(),
                body: json!({"text":"new"}),
                created_at_ms: 4,
            },
            4,
        )
        .unwrap();
    assert!(matches!(
        store.complete_compaction(CompleteCompaction {
            session_id: SESSION,
            control_id: "msg_control",
            summary_id: "msg_summary",
            summary: "stale",
            summarized_through_seq: 1,
            source_last_seq: 2,
            usage: None,
            now_ms: 5
        }),
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(store.messages(SESSION).unwrap().len(), 3);
    assert_eq!(store.inbox(SESSION).unwrap().len(), 1);
}

#[test]
fn compaction_summary_id_cannot_collide_with_other_session_inbox() {
    let mut store = setup();
    store
        .create_session(CreateSession {
            id: "ses_other".into(),
            parent_id: None,
            directory: Some("/tmp/compaction-test-other".into()),
            title: None,
            permissions: None,
            metadata: None,
            now_ms: 3,
        })
        .unwrap();
    store
        .admit_inbox(AdmitInbox {
            id: "msg_summary".into(),
            session_id: "ses_other".into(),
            kind: InboxKind::User,
            payload: json!({"text":"pending elsewhere"}),
            delivery: Delivery::Queue,
            now_ms: 3,
        })
        .unwrap();
    assert!(matches!(
        store.complete_compaction(CompleteCompaction {
            session_id: SESSION,
            control_id: "msg_control",
            summary_id: "msg_summary",
            summary: "summary",
            summarized_through_seq: 1,
            source_last_seq: 2,
            usage: None,
            now_ms: 4,
        }),
        Err(StoreError::Conflict(id)) if id == "msg_summary"
    ));
    assert_eq!(store.messages(SESSION).unwrap().len(), 2);
    assert_eq!(store.inbox(SESSION).unwrap().len(), 1);
    assert_eq!(store.inbox("ses_other").unwrap().len(), 1);
}
