use linden_session_store::{AdmitInbox, CreateSession, Delivery, InboxKind, SessionStore};
use serde_json::json;

#[test]
fn file_worker_connection_shares_state_but_memory_has_no_reopen_target() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let mut http = SessionStore::open(&database).unwrap();
    http.create_session(CreateSession {
        id: "ses_shared".into(),
        parent_id: None,
        directory: Some(temp.path().to_string_lossy().into_owned()),
        title: None,
        permissions: None,
        metadata: None,
        now_ms: 1,
    })
    .unwrap();
    let mut worker = http.reopen_for_worker().unwrap().expect("file database");
    worker
        .admit_inbox(AdmitInbox {
            id: "msg_shared".into(),
            session_id: "ses_shared".into(),
            kind: InboxKind::User,
            payload: json!({"text":"from worker"}),
            delivery: Delivery::Queue,
            now_ms: 2,
        })
        .unwrap();
    assert_eq!(http.inbox("ses_shared").unwrap()[0].id, "msg_shared");
    assert!(SessionStore::in_memory()
        .unwrap()
        .reopen_for_worker()
        .unwrap()
        .is_none());
}
