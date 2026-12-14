use linden_session_store::{
    AdmitInbox, CompleteCompaction, CreateSession, Delivery, InboxKind, NewMessage, SessionStore,
    StoreError,
};
use serde_json::json;
use tempfile::TempDir;

const SESSION: &str = "ses_choice";
const CONTROL: &str = "msg_compaction_control";

fn setup(path: &std::path::Path) -> SessionStore {
    let mut store = SessionStore::open(path).unwrap();
    store
        .create_session(CreateSession {
            id: SESSION.into(),
            parent_id: None,
            directory: Some("/tmp/linden-compaction-choice".into()),
            title: None,
            permissions: None,
            metadata: None,
            now_ms: 1,
        })
        .unwrap();
    for (id, text) in [("msg_old", "old"), ("msg_latest", "latest")] {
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
            id: CONTROL.into(),
            session_id: SESSION.into(),
            kind: InboxKind::Compaction,
            payload: json!({}),
            delivery: Delivery::Steer,
            now_ms: 3,
        })
        .unwrap();
    store.claim_execution(SESSION, 3).unwrap();
    store
}

#[test]
fn retry_is_durable_and_allows_original_control_to_complete_after_reopen() {
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("sessions.sqlite");
    let mut store = setup(&path);
    let first = store
        .record_compaction_failure_request(
            SESSION,
            CONTROL,
            "req:compaction:first",
            &json!({"type":"current","model":"fixture"}),
            &json!({"reason":"model"}),
            4,
        )
        .unwrap();
    assert_eq!(first.payload["owner"], "compaction");
    assert_eq!(first.payload["controlID"], CONTROL);
    assert_eq!(
        store.pending_native_request_sessions().unwrap(),
        vec![SESSION]
    );
    assert!(matches!(
        store.cancel_inbox(SESSION, CONTROL),
        Err(StoreError::Busy(_))
    ));
    assert!(matches!(
        store.complete_compaction(CompleteCompaction {
            session_id: SESSION,
            control_id: CONTROL,
            summary_id: "msg_summary",
            summary: "summary",
            summarized_through_seq: 1,
            source_last_seq: 2,
            usage: None,
            now_ms: 5,
        }),
        Err(StoreError::Busy(_))
    ));
    drop(store);

    let mut store = SessionStore::open(&path).unwrap();
    assert_eq!(store.pending_requests(SESSION).unwrap().len(), 1);
    assert!(store.has_execution_claim(SESSION).unwrap());
    assert!(matches!(
        store.resolve_compaction_failure_request(
            SESSION,
            "req:compaction:first",
            json!({"answers":[["Something else"]]}),
            6,
        ),
        Err(StoreError::Invalid(_))
    ));
    assert_eq!(store.pending_requests(SESSION).unwrap().len(), 1);
    let (resolved, retry) = store
        .resolve_compaction_failure_request(
            SESSION,
            "req:compaction:first",
            json!({"answers":[["Retry"]]}),
            7,
        )
        .unwrap();
    assert!(retry);
    assert_eq!(resolved.response.unwrap(), json!({"answers":[["Retry"]]}));
    assert!(store.pending_requests(SESSION).unwrap().is_empty());
    assert_eq!(store.inbox(SESSION).unwrap().len(), 1);
    assert!(store.has_execution_claim(SESSION).unwrap());
    drop(store);

    let mut store = SessionStore::open(&path).unwrap();
    let summary = store
        .complete_compaction(CompleteCompaction {
            session_id: SESSION,
            control_id: CONTROL,
            summary_id: "msg_summary",
            summary: "summary",
            summarized_through_seq: 1,
            source_last_seq: 2,
            usage: None,
            now_ms: 8,
        })
        .unwrap();
    assert_eq!(summary.body["checkpoint"]["through_seq"], 1);
    assert!(store.inbox(SESSION).unwrap().is_empty());
}

#[test]
fn cancel_resolves_question_deletes_control_and_releases_claim_atomically() {
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("sessions.sqlite");
    let mut store = setup(&path);
    store
        .record_compaction_failure_request(
            SESSION,
            CONTROL,
            "req:compaction:one",
            &json!({"type":"current","model":"fixture"}),
            &json!({"reason":"model"}),
            4,
        )
        .unwrap();
    let (resolved, retry) = store
        .resolve_compaction_failure_request(
            SESSION,
            "req:compaction:one",
            json!({"answers":[["Cancel"]]}),
            5,
        )
        .unwrap();
    assert!(!retry);
    assert_eq!(resolved.response.unwrap(), json!({"answers":[["Cancel"]]}));
    drop(store);

    let mut store = SessionStore::open(&path).unwrap();
    assert!(store.inbox(SESSION).unwrap().is_empty());
    assert!(store.pending_requests(SESSION).unwrap().is_empty());
    assert!(!store.has_execution_claim(SESSION).unwrap());
    assert_eq!(store.messages(SESSION).unwrap().len(), 2);
    assert!(matches!(
        store.resolve_compaction_failure_request(
            SESSION,
            "req:compaction:one",
            json!({"answers":[["Retry"]]}),
            6,
        ),
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        store.record_compaction_failure_request(
            SESSION,
            CONTROL,
            "req:compaction:two",
            &json!({"type":"current","model":"fixture"}),
            &json!({"reason":"model"}),
            7
        ),
        Err(StoreError::Conflict(_))
    ));
}

#[test]
fn failed_retry_can_create_new_question_without_reusing_old_answer() {
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("sessions.sqlite");
    let mut store = setup(&path);
    let first = store
        .record_compaction_failure_request(
            SESSION,
            CONTROL,
            "req:compaction:one",
            &json!({"type":"current","model":"fixture"}),
            &json!({"reason":"model"}),
            4,
        )
        .unwrap();
    let same = store
        .record_compaction_failure_request(
            SESSION,
            CONTROL,
            "req:compaction:unused",
            &json!({"type":"current","model":"fixture"}),
            &json!({"reason":"model"}),
            5,
        )
        .unwrap();
    assert_eq!(first.id, same.id);
    store
        .resolve_compaction_failure_request(
            SESSION,
            "req:compaction:one",
            json!({"answers":[["Retry"]]}),
            6,
        )
        .unwrap();
    let next = store
        .record_compaction_failure_request(
            SESSION,
            CONTROL,
            "req:compaction:two",
            &json!({"type":"current","model":"fixture"}),
            &json!({"reason":"model"}),
            7,
        )
        .unwrap();
    assert_eq!(next.id, "req:compaction:two");
    assert_eq!(store.pending_requests(SESSION).unwrap().len(), 1);
}
