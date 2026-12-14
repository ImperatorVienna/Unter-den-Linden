use linden_session_store::{CreateSession, RunTerminalStatus, SessionStore, StoreError};

fn create(store: &mut SessionStore, id: &str, parent_id: Option<&str>) {
    store
        .create_session(CreateSession {
            id: id.into(),
            parent_id: parent_id.map(str::to_owned),
            directory: Some("/tmp/core-model-test".into()),
            title: None,
            permissions: None,
            metadata: None,
            now_ms: 1,
        })
        .unwrap();
}

#[test]
fn model_switch_and_run_admission_share_a_durable_idle_gate() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("sessions.sqlite");
    let mut first = SessionStore::open(&path).unwrap();
    create(&mut first, "ses_root", None);
    assert_eq!(first.core_model_id("ses_root").unwrap(), None);
    let mut second = SessionStore::open(&path).unwrap();
    second
        .switch_core_model_when_idle("ses_root", "second", 2)
        .unwrap();
    assert!(matches!(
        first.accept_run_with_core_model_selection(
            "ses_root",
            "run_stale",
            "owner",
            3,
            None,
            Some("first")
        ),
        Err(StoreError::Conflict(_))
    ));
    assert!(first.run("ses_root", "run_stale").unwrap().is_none());
    first
        .accept_run_with_core_model_selection(
            "ses_root",
            "run_selected",
            "owner",
            4,
            Some("second"),
            None,
        )
        .unwrap();
    assert!(matches!(
        second.switch_core_model_when_idle("ses_root", "first", 5),
        Err(StoreError::Busy(_))
    ));
    first
        .finish_run(
            "ses_root",
            "run_selected",
            "owner",
            RunTerminalStatus::Completed,
            None,
            6,
        )
        .unwrap();
    second
        .switch_core_model_when_idle("ses_root", "first", 7)
        .unwrap();
    create(&mut second, "ses_child", Some("ses_root"));
    assert_eq!(
        second.core_model_id("ses_child").unwrap().as_deref(),
        Some("first")
    );
    drop(first);
    drop(second);
    let reopened = SessionStore::open(&path).unwrap();
    assert_eq!(
        reopened.core_model_id("ses_root").unwrap().as_deref(),
        Some("first")
    );
}

#[test]
fn first_admitted_turn_freezes_default() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&path).unwrap();
    create(&mut store, "ses_default", None);
    store
        .accept_run_with_core_model_selection(
            "ses_default",
            "run_default",
            "owner",
            2,
            None,
            Some("first"),
        )
        .unwrap();
    assert_eq!(
        store.core_model_id("ses_default").unwrap().as_deref(),
        Some("first")
    );
}
