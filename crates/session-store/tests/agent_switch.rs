use linden_session_store::{
    CreateSession, ExecutionEnd, SessionStore, SessionWorkspace, StoreError, TOOLS_KEY,
};
use serde_json::json;

#[test]
fn agent_switch_is_durable_and_rejects_a_running_session() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("agent.sqlite");
    {
        let mut store = SessionStore::open(&path).unwrap();
        store
            .create_core_session(
                CreateSession {
                    id: "ses_agent_switch".into(),
                    parent_id: None,
                    directory: Some("/tmp/agent-project".into()),
                    title: None,
                    permissions: None,
                    metadata: None,
                    now_ms: 10,
                },
                Some((&SessionWorkspace::default(), &json!([]))),
            )
            .unwrap();
        assert_eq!(
            store
                .session_state("ses_agent_switch")
                .unwrap()
                .agent
                .as_deref(),
            Some("chat")
        );
        store.switch_agent("ses_agent_switch", "chat", 10).unwrap();
        store.claim_execution("ses_agent_switch", 11).unwrap();
        assert!(matches!(
            store.switch_agent("ses_agent_switch", "engineering", 12),
            Err(StoreError::Busy(_))
        ));
        assert_eq!(
            store
                .session_state("ses_agent_switch")
                .unwrap()
                .agent
                .as_deref(),
            Some("chat")
        );
        store
            .end_execution("ses_agent_switch", ExecutionEnd::UserInterrupted)
            .unwrap();
        assert_eq!(
            store
                .switch_agent("ses_agent_switch", "engineering", 13)
                .unwrap()
                .as_deref(),
            Some("chat")
        );
        assert_eq!(
            store
                .get_session("ses_agent_switch")
                .unwrap()
                .unwrap()
                .updated_at_ms,
            13
        );
    }
    let store = SessionStore::open(&path).unwrap();
    assert_eq!(
        store
            .session_state("ses_agent_switch")
            .unwrap()
            .agent
            .as_deref(),
        Some("engineering")
    );
}

#[test]
fn changing_folders_keeps_the_selected_agent() {
    let mut store = SessionStore::in_memory().unwrap();
    store
        .create_core_session(
            CreateSession {
                id: "ses_folder_mode".into(),
                parent_id: None,
                directory: Some("/tmp/chat-location".into()),
                title: None,
                permissions: None,
                metadata: None,
                now_ms: 1,
            },
            Some((&SessionWorkspace::default(), &json!([]))),
        )
        .unwrap();
    store.switch_agent("ses_folder_mode", "plan", 2).unwrap();
    let mut workspace = SessionWorkspace {
        folders: vec!["/tmp/work".into()],
        ..Default::default()
    };
    store
        .put_session_workspace("ses_folder_mode", &workspace, &json!([]), 3)
        .unwrap();
    assert_eq!(
        store
            .session_state("ses_folder_mode")
            .unwrap()
            .agent
            .as_deref(),
        Some("plan")
    );
    workspace.folders.clear();
    store
        .put_session_workspace("ses_folder_mode", &workspace, &json!([]), 4)
        .unwrap();
    assert_eq!(
        store
            .session_state("ses_folder_mode")
            .unwrap()
            .agent
            .as_deref(),
        Some("plan")
    );
}

#[test]
fn switching_agent_starts_a_new_append_only_tool_epoch() {
    let mut store = SessionStore::in_memory().unwrap();
    store
        .create_core_session(
            CreateSession {
                id: "ses_tool_epoch".into(),
                parent_id: None,
                directory: Some("/tmp/tool-epoch".into()),
                title: None,
                permissions: None,
                metadata: None,
                now_ms: 1,
            },
            Some((&SessionWorkspace::default(), &json!([]))),
        )
        .unwrap();
    let tool = |name| json!({"name":name,"description":"fixture","input_schema":{"type":"object"}});
    store
        .switch_agent("ses_tool_epoch", "engineering", 2)
        .unwrap();
    store
        .observe_instruction_sources(
            "ses_tool_epoch",
            vec![(TOOLS_KEY.into(), json!([tool("build_shell")]))],
            3,
        )
        .unwrap();
    let added = store
        .observe_instruction_sources(
            "ses_tool_epoch",
            vec![(
                TOOLS_KEY.into(),
                json!([tool("build_shell"), tool("user_mcp")]),
            )],
            4,
        )
        .unwrap();
    assert!(added.notice.is_some());
    store.switch_agent("ses_tool_epoch", "plan", 5).unwrap();
    assert!(store.instruction_state("ses_tool_epoch").unwrap().is_none());
    assert!(store
        .instruction_model_messages("ses_tool_epoch")
        .unwrap()
        .is_empty());
    let plan = store
        .observe_instruction_sources(
            "ses_tool_epoch",
            vec![(TOOLS_KEY.into(), json!([tool("read"), tool("write")]))],
            6,
        )
        .unwrap();
    assert!(plan.notice.is_none());
    assert_eq!(
        store
            .instruction_epoch_initial_values("ses_tool_epoch")
            .unwrap()
            .unwrap()[TOOLS_KEY],
        json!([tool("read"), tool("write")])
    );
}
