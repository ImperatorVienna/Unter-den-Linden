use linden_session_store::{
    AdmitInbox, CreateSession, Delivery, InboxKind, NewMessage, NewRequest, RequestKind,
    RunTerminalStatus, SessionStore, StoreError, UpdateCoreSession,
};
use serde_json::json;

fn create(store: &mut SessionStore, id: &str, parent: Option<&str>) {
    store
        .create_session(CreateSession {
            id: id.into(),
            parent_id: parent.map(str::to_owned),
            directory: Some("/tmp/linden-core-lifecycle-fixture".into()),
            title: None,
            permissions: None,
            metadata: None,
            now_ms: 1,
        })
        .unwrap();
}

fn update(title: Option<&str>, archived: Option<bool>, at: i64) -> UpdateCoreSession {
    UpdateCoreSession {
        title: title.map(str::to_owned),
        metadata: None,
        archived,
        now_ms: at,
    }
}

#[test]
fn core_fields_archive_guards_and_invalidation_survive_restart() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("sessions.sqlite");
    let mut first = SessionStore::open(&path).unwrap();
    create(&mut first, "ses_core", None);
    let cursor = first.journal_since(None, 8).unwrap().cursor;
    let outcome = first
        .update_core_session(
            "ses_core",
            UpdateCoreSession {
                title: Some("Work".into()),
                metadata: Some(json!({"label":"review"})),
                archived: Some(true),
                now_ms: 2,
            },
            |_| false,
        )
        .unwrap();
    assert!(outcome.title_changed && outcome.metadata_changed && outcome.archive_changed);
    assert_eq!(outcome.archived_at_ms, Some(2));
    assert_eq!(outcome.info.title.as_deref(), Some("Work"));
    assert_eq!(outcome.info.metadata, Some(json!({"label":"review"})));
    assert_eq!(first.session_archive_at_ms("ses_core").unwrap(), Some(2));
    let events = first.journal_since(Some(&cursor), 8).unwrap().events;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].kind, "session");
    assert_eq!(events[0].record_id, "ses_core");
    let after_change = events[0].cursor.clone();
    let unchanged = first
        .update_core_session(
            "ses_core",
            UpdateCoreSession {
                title: Some("Work".into()),
                metadata: Some(json!({"label":"review"})),
                archived: Some(true),
                now_ms: 3,
            },
            |_| false,
        )
        .unwrap();
    assert!(!unchanged.title_changed && !unchanged.metadata_changed && !unchanged.archive_changed);
    assert_eq!(unchanged.info.updated_at_ms, 2);
    assert!(first
        .journal_since(Some(&after_change), 8)
        .unwrap()
        .events
        .is_empty());
    assert!(matches!(
        first.admit_inbox(AdmitInbox {
            id: "msg_archived".into(),
            session_id: "ses_core".into(),
            kind: InboxKind::User,
            payload: json!({"text":"blocked"}),
            delivery: Delivery::Steer,
            now_ms: 4,
        }),
        Err(StoreError::Busy(_))
    ));
    assert!(matches!(
        first.accept_run_with_core_model_selection(
            "ses_core",
            "run_archived",
            "owner",
            4,
            None,
            Some("fixture")
        ),
        Err(StoreError::Busy(_))
    ));
    assert!(matches!(
        first.create_session(CreateSession {
            id: "ses_child_blocked".into(),
            parent_id: Some("ses_core".into()),
            directory: None,
            title: None,
            permissions: None,
            metadata: None,
            now_ms: 4,
        }),
        Err(StoreError::Busy(_))
    ));
    drop(first);
    let mut reopened = SessionStore::open(&path).unwrap();
    assert_eq!(reopened.session_archive_at_ms("ses_core").unwrap(), Some(2));
    assert_eq!(
        reopened
            .journal_since(Some(&cursor), 8)
            .unwrap()
            .events
            .len(),
        1
    );
    let unarchived = reopened
        .update_core_session("ses_core", update(None, Some(false), 5), |_| false)
        .unwrap();
    assert_eq!(unarchived.archived_at_ms, None);
    assert!(unarchived.archive_changed);
}

#[test]
fn core_lifecycle_rejects_pending_work_and_descendants() {
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_root", None);
    create(&mut store, "ses_child", Some("ses_root"));
    assert!(matches!(
        store.update_core_session("ses_root", update(None, Some(true), 2), |_| false),
        Err(StoreError::Busy(_))
    ));
    // A running subagent keeps the whole conversation in place.
    assert!(matches!(
        store.delete_core_session("ses_root", |id| id == "ses_child"),
        Err(StoreError::Busy(_))
    ));
    assert!(matches!(
        store.update_core_session("ses_root", update(Some("rename"), None, 2), |id| id
            == "ses_child"),
        Err(StoreError::Busy(_))
    ));
    store
        .record_request(NewRequest {
            id: "req_child".into(),
            session_id: "ses_child".into(),
            kind: RequestKind::Question,
            payload: json!({}),
            now_ms: 2,
        })
        .unwrap();
    assert!(matches!(
        store.update_core_session("ses_root", update(Some("rename"), None, 2), |_| false),
        Err(StoreError::Busy(_))
    ));
    store
        .resolve_request("ses_child", "req_child", json!({}), 3)
        .unwrap();
    assert_eq!(
        store.delete_core_session("ses_child", |_| false).unwrap(),
        ["ses_child"]
    );
    assert!(matches!(
        store.delete_core_session("ses_root", |id| id == "ses_root"),
        Err(StoreError::Busy(_))
    ));
    store.claim_execution("ses_root", 5).unwrap();
    assert!(matches!(
        store.delete_core_session("ses_root", |_| false),
        Err(StoreError::Busy(_))
    ));
    store
        .end_execution("ses_root", linden_session_store::ExecutionEnd::Completed)
        .unwrap();
}

#[test]
fn deletion_cascades_settled_records_and_retains_durable_tombstone() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&path).unwrap();
    create(&mut store, "ses_deleted", None);
    store
        .record_message(
            NewMessage {
                id: "msg_saved".into(),
                session_id: "ses_deleted".into(),
                kind: "user".into(),
                body: json!({"text":"saved"}),
                created_at_ms: 2,
            },
            2,
        )
        .unwrap();
    store
        .accept_run_with_core_model_selection(
            "ses_deleted",
            "run_saved",
            "owner",
            3,
            None,
            Some("fixture"),
        )
        .unwrap();
    store
        .finish_run(
            "ses_deleted",
            "run_saved",
            "owner",
            RunTerminalStatus::Completed,
            None,
            4,
        )
        .unwrap();
    let cursor = store.journal_since(None, 8).unwrap().cursor;
    store.delete_core_session("ses_deleted", |_| false).unwrap();
    assert!(store.get_session("ses_deleted").unwrap().is_none());
    assert!(matches!(
        store.messages("ses_deleted"),
        Err(StoreError::NotFound(_))
    ));
    let events = store.journal_since(Some(&cursor), 8).unwrap().events;
    assert!(events
        .iter()
        .any(|event| event.kind == "session" && event.record_id == "ses_deleted"));
    drop(store);
    let mut reopened = SessionStore::open(&path).unwrap();
    assert!(reopened.get_session("ses_deleted").unwrap().is_none());
    assert!(reopened
        .journal_since(Some(&cursor), 8)
        .unwrap()
        .events
        .iter()
        .any(|event| event.kind == "session"));
}

#[test]
fn deleting_a_waiting_conversation_removes_its_subagents_and_waiting_work() {
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_root", None);
    create(&mut store, "ses_child", Some("ses_root"));
    create(&mut store, "ses_grandchild", Some("ses_child"));
    store
        .admit_inbox(AdmitInbox {
            id: "msg_waiting".into(),
            session_id: "ses_root".into(),
            kind: InboxKind::User,
            payload: json!({"text":"waiting"}),
            delivery: Delivery::Steer,
            now_ms: 2,
        })
        .unwrap();
    store
        .record_request(NewRequest {
            id: "req_question".into(),
            session_id: "ses_grandchild".into(),
            kind: RequestKind::Question,
            payload: json!({}),
            now_ms: 2,
        })
        .unwrap();
    let removed = store.delete_core_session("ses_root", |_| false).unwrap();
    assert_eq!(removed, ["ses_grandchild", "ses_child", "ses_root"]);
    for id in removed {
        assert!(store.get_session(&id).unwrap().is_none());
    }
}
