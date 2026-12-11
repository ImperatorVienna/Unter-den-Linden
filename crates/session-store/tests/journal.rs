use linden_session_store::{
    AdmitInbox, CreateSession, Delivery, InboxKind, NewRequest, RequestKind, RunTerminalStatus,
    SessionStore, JOURNAL_CAPACITY,
};
use rusqlite::params;
use serde_json::json;

fn seed(store: &mut SessionStore) {
    store
        .create_session(CreateSession {
            id: "ses_journal".into(),
            parent_id: None,
            directory: Some("/tmp/journal-fixture".into()),
            title: None,
            permissions: None,
            metadata: None,
            now_ms: 10,
        })
        .unwrap();
}

#[test]
fn committed_state_replays_across_restart_without_persisting_payload() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("journal.sqlite");
    let mut store = SessionStore::open(&path).unwrap();
    seed(&mut store);
    let start = store.journal_since(None, 128).unwrap().cursor;
    assert!(start.ends_with(":0"));
    store
        .record_request(NewRequest {
            id: "req_journal".into(),
            session_id: "ses_journal".into(),
            kind: RequestKind::Question,
            payload: json!({"requestState":"secret-opaque-state", "body":"sensitive-prompt"}),
            now_ms: 20,
        })
        .unwrap();
    store
        .resolve_request(
            "ses_journal",
            "req_journal",
            json!({"answer":"private-answer"}),
            21,
        )
        .unwrap();
    store
        .admit_inbox(AdmitInbox {
            id: "msg_journal".into(),
            session_id: "ses_journal".into(),
            kind: InboxKind::User,
            payload: json!({"text":"private-user-text"}),
            delivery: Delivery::Queue,
            now_ms: 22,
        })
        .unwrap();
    store
        .change_delivery("ses_journal", "msg_journal", Delivery::Steer)
        .unwrap();
    store
        .accept_run("ses_journal", "run_journal", "owner", 23)
        .unwrap();
    store
        .finish_run(
            "ses_journal",
            "run_journal",
            "owner",
            RunTerminalStatus::Completed,
            None,
            24,
        )
        .unwrap();
    drop(store); // The process may die before any in-memory publish.

    let mut reopened = SessionStore::open(&path).unwrap();
    let replay = reopened.journal_since(Some(&start), 128).unwrap();
    assert!(!replay.resync_required);
    let kinds = replay
        .events
        .iter()
        .map(|event| event.kind.as_str())
        .collect::<Vec<_>>();
    assert_eq!(
        kinds,
        ["request", "request", "inbox", "inbox", "run", "run"]
    );
    assert!(replay
        .events
        .iter()
        .all(|event| event.session_id == "ses_journal"));
    let serialized = format!("{replay:?}");
    for secret in [
        "secret-opaque-state",
        "sensitive-prompt",
        "private-answer",
        "private-user-text",
    ] {
        assert!(!serialized.contains(secret));
    }
    let tail = reopened.journal_since(Some(&replay.cursor), 128).unwrap();
    assert!(tail.events.is_empty());
    assert!(!tail.resync_required);
    let raw = rusqlite::Connection::open(path).unwrap();
    let journal_dump: String = raw
        .query_row(
            "SELECT COALESCE(group_concat(kind || session_id || record_id), '') FROM linden_event_journal",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(!journal_dump.contains("secret-opaque-state"));
}

#[test]
fn rolled_back_source_mutation_cannot_leave_a_replay_event() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("rollback.sqlite");
    let mut store = SessionStore::open(&path).unwrap();
    seed(&mut store);
    let start = store.journal_since(None, 128).unwrap().cursor;
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch("PRAGMA foreign_keys=ON; BEGIN IMMEDIATE;")
        .unwrap();
    conn.execute(
        "INSERT INTO linden_request(id,session_id,kind,payload_json,status,created_at_ms)
         VALUES (?1,?2,'question',?3,'pending',20)",
        params![
            "req_rolled_back",
            "ses_journal",
            "{\"requestState\":\"secret\"}"
        ],
    )
    .unwrap();
    conn.execute_batch("ROLLBACK;").unwrap();
    let after = store.journal_since(Some(&start), 128).unwrap();
    assert!(after.events.is_empty());
    assert_eq!(after.cursor, start);
    assert!(store
        .request("ses_journal", "req_rolled_back")
        .unwrap()
        .is_none());
}

#[test]
fn bounded_history_requires_resync_for_evicted_foreign_and_future_cursors() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("bounded.sqlite");
    let mut store = SessionStore::open(&path).unwrap();
    seed(&mut store);
    let initial = store.journal_since(None, 1).unwrap().cursor;
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch("PRAGMA foreign_keys=ON; BEGIN IMMEDIATE;")
        .unwrap();
    for index in 0..=JOURNAL_CAPACITY {
        conn.execute(
            "INSERT INTO linden_inbox(id,session_id,kind,payload_json,delivery,enqueued_seq,created_at_ms)
             VALUES (?1,'ses_journal','user','{}','queue',?2,20)",
            params![format!("msg_{index}"), index + 1],
        )
        .unwrap();
    }
    conn.execute_batch("COMMIT;").unwrap();
    let count: i64 = conn
        .query_row("SELECT COUNT(*) FROM linden_event_journal", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(count, JOURNAL_CAPACITY);
    let stale = store.journal_since(Some(&initial), 16).unwrap();
    assert!(stale.resync_required);
    assert!(stale.events.is_empty());
    let (_, sequence) = stale.cursor.split_once(':').unwrap();
    let future = format!(
        "{}:{}",
        stale.cursor.split_once(':').unwrap().0,
        sequence.parse::<i64>().unwrap() + 1
    );
    assert!(
        store
            .journal_since(Some(&future), 16)
            .unwrap()
            .resync_required
    );
    let mut foreign_store = SessionStore::open(temp.path().join("other.sqlite")).unwrap();
    let foreign_cursor = foreign_store.journal_since(None, 1).unwrap().cursor;
    assert!(
        store
            .journal_since(Some(&foreign_cursor), 16)
            .unwrap()
            .resync_required
    );
    assert!(
        store
            .journal_since(Some("malformed"), 16)
            .unwrap()
            .resync_required
    );
    let edge = format!("{}:1", stale.cursor.split_once(':').unwrap().0);
    let replay = store.journal_since(Some(&edge), 16).unwrap();
    assert!(!replay.resync_required);
    assert_eq!(replay.events.len(), 16);
    assert_eq!(replay.events[0].record_id, "msg_1");
}

#[test]
fn model_selection_only_journals_committed_changes() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("model-journal.sqlite");
    let mut store = SessionStore::open(&path).unwrap();
    seed(&mut store);
    let start = store.journal_since(None, 8).unwrap().cursor;

    store
        .switch_core_model_when_idle("ses_journal", "chosen", 20)
        .unwrap();
    let changed = store.journal_since(Some(&start), 8).unwrap();
    assert_eq!(changed.events.len(), 1);
    assert_eq!(changed.events[0].kind, "model");
    assert_eq!(changed.events[0].session_id, "ses_journal");
    assert_eq!(changed.events[0].record_id, "ses_journal");

    store
        .switch_core_model_when_idle("ses_journal", "chosen", 21)
        .unwrap();
    assert!(store
        .journal_since(Some(&changed.cursor), 8)
        .unwrap()
        .events
        .is_empty());
    store
        .admit_inbox(AdmitInbox {
            id: "msg_pending_model".into(),
            session_id: "ses_journal".into(),
            kind: InboxKind::User,
            payload: json!({}),
            delivery: Delivery::Queue,
            now_ms: 22,
        })
        .unwrap();
    let before_failed_switch = store.journal_since(None, 8).unwrap().cursor;
    assert!(store
        .switch_core_model_when_idle("ses_journal", "other", 23)
        .is_err());
    assert!(store
        .journal_since(Some(&before_failed_switch), 8)
        .unwrap()
        .events
        .is_empty());
}

#[test]
fn first_turn_default_freeze_emits_model_invalidation_with_run_admission() {
    let mut store = SessionStore::in_memory().unwrap();
    seed(&mut store);
    let start = store.journal_since(None, 8).unwrap().cursor;
    store
        .accept_run_with_core_model_selection(
            "ses_journal",
            "run_default_freeze",
            "owner",
            20,
            None,
            Some("fixture-default"),
        )
        .unwrap();
    let events = store.journal_since(Some(&start), 8).unwrap().events;
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].kind, "model");
    assert_eq!(events[0].record_id, "ses_journal");
    assert_eq!(events[1].kind, "run");
    assert_eq!(events[1].record_id, "run_default_freeze");
}
