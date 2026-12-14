use linden_session_store::{
    CoreRecord, CoreRecordTranscript, CreateSession, ForkCoreSession, NewMessage, SessionMode,
    SessionStore, SessionWorkspace, StoreError,
};
use serde_json::json;

fn input(id: &str, parent_id: Option<&str>, directory: Option<&str>) -> CreateSession {
    CreateSession {
        id: id.into(),
        parent_id: parent_id.map(str::to_owned),
        directory: directory.map(str::to_owned),
        title: None,
        permissions: None,
        metadata: None,
        now_ms: 1,
    }
}

fn folders(paths: &[&str]) -> SessionWorkspace {
    SessionWorkspace {
        folders: paths.iter().map(|path| (*path).to_owned()).collect(),
        ..SessionWorkspace::default()
    }
}

#[test]
fn mode_follows_the_root_folders_for_the_whole_tree() {
    let mut store = SessionStore::in_memory().unwrap();
    let path = "/tmp/linden-mode-same-directory";
    let rules = json!([]);
    assert!(matches!(
        store.create_core_session(input("ses_missing", None, Some(path)), None),
        Err(StoreError::Invalid(_))
    ));
    assert!(matches!(
        store.create_core_session(
            input("ses_elsewhere", None, Some("/tmp/linden-mode-elsewhere")),
            Some((&folders(&[path]), &rules)),
        ),
        Err(StoreError::Invalid(_))
    ));
    let work = store
        .create_core_session(
            input("ses_work", None, Some(path)),
            Some((&folders(&[path]), &rules)),
        )
        .unwrap();
    assert_eq!(work.mode, SessionMode::Work);
    let chat = store
        .create_core_session(
            input("ses_chat", None, Some(path)),
            Some((&folders(&[]), &rules)),
        )
        .unwrap();
    assert_eq!(chat.mode, SessionMode::Chat);
    let child = store
        .create_core_session(input("ses_child", Some("ses_work"), None), None)
        .unwrap();
    assert_eq!(child.mode, SessionMode::Work);
    assert!(matches!(
        store.create_core_session(
            input("ses_settings_child", Some("ses_work"), None),
            Some((&folders(&[]), &rules)),
        ),
        Err(StoreError::Invalid(_))
    ));
    // Removing the last folder makes the conversation and its subagents chat;
    // adding one makes them work again.
    store
        .put_session_workspace("ses_work", &folders(&[]), &rules, 2)
        .unwrap();
    assert_eq!(
        store.get_session("ses_work").unwrap().unwrap().mode,
        SessionMode::Chat
    );
    assert_eq!(
        store.get_session("ses_child").unwrap().unwrap().mode,
        SessionMode::Chat
    );
    store
        .put_session_workspace("ses_chat", &folders(&[path]), &rules, 3)
        .unwrap();
    assert_eq!(
        store.get_session("ses_chat").unwrap().unwrap().mode,
        SessionMode::Work
    );
}

#[test]
fn fork_and_text_import_retain_explicit_mode_after_reopen() {
    let temporary = tempfile::tempdir().unwrap();
    let path = temporary.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&path).unwrap();
    let work = store
        .create_core_session(
            input("ses_source", None, Some(temporary.path().to_str().unwrap())),
            Some((&folders(&[temporary.path().to_str().unwrap()]), &json!([]))),
        )
        .unwrap();
    store
        .record_message(
            NewMessage {
                id: "msg_source".into(),
                session_id: work.id,
                kind: "user".into(),
                body: json!({"text":"hello"}),
                created_at_ms: 2,
            },
            2,
        )
        .unwrap();
    let (fork, _) = store
        .fork_core_session(ForkCoreSession {
            source_id: "ses_source".into(),
            target_id: "ses_fork".into(),
            before: None,
            turn: false,
            now_ms: 3,
        })
        .unwrap();
    assert_eq!(fork.mode, SessionMode::Work);
    let transcript = CoreRecordTranscript {
        version: 3,
        title: None,
        messages: vec![CoreRecord {
            id: "msg_imported".into(),
            kind: "user".into(),
            created_at_ms: 4,
            body: json!({"id":"msg_imported","type":"user","text":"hi","files":[],"agents":[],"skills":[],"time":{"created":4}}),
        }],
    };
    let imported = store
        .import_core_records(
            "ses_imported",
            temporary.path().to_str().unwrap(),
            &transcript,
            (&SessionWorkspace::default(), &json!([])),
            4,
        )
        .unwrap();
    assert_eq!(imported.mode, SessionMode::Chat);
    drop(store);
    let reopened = SessionStore::open(&path).unwrap();
    assert_eq!(
        reopened.get_session("ses_fork").unwrap().unwrap().mode,
        SessionMode::Work
    );
    assert_eq!(
        reopened.get_session("ses_imported").unwrap().unwrap().mode,
        SessionMode::Chat
    );
}

#[test]
fn every_session_records_agent_outcome_and_viewing() {
    let mut store = SessionStore::in_memory().unwrap();
    let path = "/tmp/linden-state";
    store
        .create_core_session(
            input("ses_core", None, Some(path)),
            Some((&folders(&[]), &json!([]))),
        )
        .unwrap();
    assert_eq!(
        store.session_state("ses_core").unwrap(),
        linden_session_store::SessionState {
            agent: Some("chat".into()),
            ..Default::default()
        }
    );
    store.claim_execution("ses_core", 2).unwrap();
    store
        .end_execution("ses_core", linden_session_store::ExecutionEnd::Completed)
        .unwrap();
    let ended = store.session_state("ses_core").unwrap();
    assert_eq!(ended.idle_outcome.as_deref(), Some("succeeded"));
    assert!(ended.idle_at_ms.is_some());
    assert_eq!(ended.viewed_at_ms, None);
    let viewed = store.mark_session_viewed("ses_core", 5).unwrap();
    assert_eq!(viewed.viewed_at_ms, Some(5));
    // A new execution clears the outcome until it ends.
    store.claim_execution("ses_core", 6).unwrap();
    assert_eq!(store.session_state("ses_core").unwrap().idle_outcome, None);
    assert!(matches!(
        store.mark_session_viewed("ses_absent", 8),
        Err(StoreError::NotFound(_))
    ));
}
