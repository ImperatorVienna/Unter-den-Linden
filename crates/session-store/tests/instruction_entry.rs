use linden_session_store::{
    CreateSession, ForkCoreSession, InstructionEntry, NewMessage, SessionStore, SessionWorkspace,
    StoreError, MAX_INSTRUCTION_ENTRY_VALUE_BYTES,
};
use rusqlite::Connection;
use serde_json::{json, Value};

fn session(id: &str) -> CreateSession {
    CreateSession {
        id: id.into(),
        parent_id: None,
        directory: Some("/tmp/linden-instruction-entry-test".into()),
        title: None,
        permissions: None,
        metadata: None,
        now_ms: 1,
    }
}

fn create_core(store: &mut SessionStore, id: &str) {
    store
        .create_core_session(
            session(id),
            Some((&SessionWorkspace::default(), &json!([]))),
        )
        .unwrap();
}

#[test]
fn entries_order_null_and_noop_timestamps_survive_reopen() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&path).unwrap();
    create_core(&mut store, "ses_entries");
    assert!(store
        .put_instruction_entry("ses_entries", "z", &json!({"b": 2, "a": 1}), 10)
        .unwrap());
    assert!(store
        .put_instruction_entry("ses_entries", "a", &Value::Null, 11)
        .unwrap());
    assert_eq!(
        store.list_instruction_entries("ses_entries").unwrap(),
        vec![
            InstructionEntry {
                key: "a".into(),
                value: Value::Null
            },
            InstructionEntry {
                key: "z".into(),
                value: json!({"a": 1, "b": 2})
            }
        ]
    );
    assert_eq!(
        store
            .load_active_instruction_entry_sources("ses_entries")
            .unwrap(),
        vec![
            ("api/a".into(), Value::Null),
            ("api/z".into(), json!({"a": 1, "b": 2}))
        ]
    );
    assert!(!store
        .put_instruction_entry("ses_entries", "z", &json!({"a": 1, "b": 2}), 20)
        .unwrap());
    let db = Connection::open(&path).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT created_at_ms,updated_at_ms FROM linden_instruction_entry
              WHERE session_id='ses_entries' AND key='z'",
            [],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
        )
        .unwrap(),
        (10, 10)
    );
    assert!(store
        .remove_instruction_entry("ses_entries", "a", 21)
        .unwrap());
    assert!(!store
        .remove_instruction_entry("ses_entries", "a", 22)
        .unwrap());
    assert!(!store
        .remove_instruction_entry("ses_entries", "absent", 22)
        .unwrap());
    assert_eq!(
        db.query_row(
            "SELECT value_json,removed,updated_at_ms FROM linden_instruction_entry
              WHERE session_id='ses_entries' AND key='a'",
            [],
            |row| {
                Ok((
                    row.get::<_, Option<String>>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            }
        )
        .unwrap(),
        (None, 1, 21)
    );
    assert_eq!(
        store
            .load_active_instruction_entry_sources("ses_entries")
            .unwrap(),
        vec![("api/z".into(), json!({"a": 1, "b": 2}))]
    );
    drop(store);
    let mut reopened = SessionStore::open(&path).unwrap();
    assert_eq!(
        reopened
            .list_instruction_entries("ses_entries")
            .unwrap()
            .len(),
        1
    );
    assert!(reopened
        .put_instruction_entry("ses_entries", "a", &Value::Null, 23)
        .unwrap());
    assert_eq!(
        reopened.list_instruction_entries("ses_entries").unwrap()[0].value,
        Value::Null
    );
}

#[test]
fn key_and_serialized_value_limits_are_enforced() {
    let mut store = SessionStore::in_memory().unwrap();
    create_core(&mut store, "ses_limits");
    for key in ["", "Upper", "-bad", "has/slash", "has space", "é"] {
        assert!(matches!(
            store.put_instruction_entry("ses_limits", key, &json!(1), 2),
            Err(StoreError::Invalid(_))
        ));
        assert!(matches!(
            store.remove_instruction_entry("ses_limits", key, 2),
            Err(StoreError::Invalid(_))
        ));
    }
    assert!(store
        .put_instruction_entry("ses_limits", "fraction", &json!({"rate": 1.5}), 2)
        .unwrap());
    assert!(store
        .put_instruction_entry(
            "ses_limits",
            "a.1_-",
            &Value::String("x".repeat(MAX_INSTRUCTION_ENTRY_VALUE_BYTES - 2)),
            2
        )
        .unwrap());
    assert!(matches!(
        store.put_instruction_entry(
            "ses_limits",
            "too-big",
            &Value::String("x".repeat(MAX_INSTRUCTION_ENTRY_VALUE_BYTES - 1)),
            3
        ),
        Err(StoreError::InstructionEntryValueTooLarge {
            actual_bytes,
            max_bytes
        }) if actual_bytes == MAX_INSTRUCTION_ENTRY_VALUE_BYTES + 1
            && max_bytes == MAX_INSTRUCTION_ENTRY_VALUE_BYTES
    ));
    assert_eq!(
        store.list_instruction_entries("ses_limits").unwrap().len(),
        2
    );
}

#[test]
fn only_classified_core_sessions_can_use_entries() {
    let mut store = SessionStore::in_memory().unwrap();
    store.create_session(session("ses_unclassified")).unwrap();
    let id = "ses_unclassified";
    assert!(matches!(
        store.list_instruction_entries(id),
        Err(StoreError::Unavailable(_))
    ));
    assert!(matches!(
        store.put_instruction_entry(id, "policy", &json!("one"), 2),
        Err(StoreError::Unavailable(_))
    ));
    assert!(matches!(
        store.remove_instruction_entry(id, "policy", 2),
        Err(StoreError::Unavailable(_))
    ));
    assert!(matches!(
        store.list_instruction_entries("ses_missing"),
        Err(StoreError::NotFound(_))
    ));
}

#[test]
fn core_fork_copies_active_entries_and_tombstones() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&path).unwrap();
    create_core(&mut store, "ses_source");
    store
        .record_message(
            NewMessage {
                id: "msg_user".into(),
                session_id: "ses_source".into(),
                kind: "user".into(),
                body: json!({"text": "hello"}),
                created_at_ms: 2,
            },
            2,
        )
        .unwrap();
    store
        .put_instruction_entry("ses_source", "active", &json!("keep"), 3)
        .unwrap();
    store
        .put_instruction_entry("ses_source", "gone", &json!("retired"), 4)
        .unwrap();
    store
        .remove_instruction_entry("ses_source", "gone", 5)
        .unwrap();
    store
        .fork_core_session(ForkCoreSession {
            source_id: "ses_source".into(),
            target_id: "ses_fork".into(),
            before: None,
            turn: false,
            now_ms: 9,
        })
        .unwrap();
    assert_eq!(
        store.list_instruction_entries("ses_fork").unwrap(),
        vec![InstructionEntry {
            key: "active".into(),
            value: json!("keep")
        }]
    );
    let db = Connection::open(&path).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT value_json,removed,created_at_ms,updated_at_ms
               FROM linden_instruction_entry
              WHERE session_id='ses_fork' AND key='gone'",
            [],
            |row| {
                Ok((
                    row.get::<_, Option<String>>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                ))
            }
        )
        .unwrap(),
        (None, 1, 9, 9)
    );
    drop(store);
    let mut reopened = SessionStore::open(&path).unwrap();
    assert!(reopened
        .put_instruction_entry("ses_fork", "gone", &Value::Null, 10)
        .unwrap());
    assert_eq!(
        reopened
            .load_active_instruction_entry_sources("ses_fork")
            .unwrap(),
        vec![
            ("api/active".into(), json!("keep")),
            ("api/gone".into(), Value::Null)
        ]
    );
}
