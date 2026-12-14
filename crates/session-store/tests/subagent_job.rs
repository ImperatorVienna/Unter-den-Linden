use linden_session_store::{
    CreateSession, CreateSubagentJob, ExecutionEnd, SessionMode, SessionStore, SessionWorkspace,
    StoreError,
};
use serde_json::json;
use tempfile::TempDir;

fn child(parent: &str, id: &str) -> CreateSession {
    CreateSession {
        id: id.into(),
        parent_id: Some(parent.into()),
        directory: Some("/tmp/linden-subagent-job-fixture".into()),
        title: Some("fixture child".into()),
        permissions: Some(json!([])),
        metadata: None,
        now_ms: 3,
    }
}

fn input(parent: &str, child_id: &str, attempt: &str, background: bool) -> CreateSubagentJob {
    let tool_input = json!({
        "agent":"general","description":"fixture child","prompt":"fixture prompt",
        "background":background
    });
    CreateSubagentJob {
        attempt_id: attempt.into(),
        parent_id: parent.into(),
        child: child(parent, child_id),
        agent: "general".into(),
        reuse_existing_child: false,
        input: tool_input,
        background,
        prompt_id: format!("msg_prompt_{child_id}"),
        prompt: json!({"text":"fixture prompt"}),
        notification_id: format!("msg_notify_{child_id}"),
        now_ms: 3,
    }
}

fn seed(store: &mut SessionStore) {
    store
        .create_core_session(
            CreateSession {
                id: "ses_root".into(),
                parent_id: None,
                directory: Some("/tmp/linden-subagent-job-fixture".into()),
                title: None,
                permissions: Some(json!([])),
                metadata: None,
                now_ms: 1,
            },
            Some((
                &SessionWorkspace {
                    folders: vec!["/tmp/linden-subagent-job-fixture".into()],
                    ..SessionWorkspace::default()
                },
                &json!([]),
            )),
        )
        .unwrap();
    store
        .accept_run("ses_root", "run_parent", "owner", 1)
        .unwrap();
    store.claim_execution("ses_root", 2).unwrap();
    store
        .begin_tool_attempt("ses_root", "req:msg_assistant:call_child", None)
        .unwrap();
}

#[test]
fn child_prompt_and_guarded_parent_identity_commit_atomically() {
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("session.sqlite");
    let mut store = SessionStore::open(&path).unwrap();
    seed(&mut store);
    let attempt = "req:msg_assistant:call_child";
    let first = store
        .create_subagent_job(input("ses_root", "ses_child", attempt, true))
        .unwrap();
    assert_eq!(first.child_id, "ses_child");
    assert_eq!(
        store.get_session("ses_child").unwrap().unwrap().mode,
        SessionMode::Work
    );
    assert_eq!(store.inbox("ses_child").unwrap().len(), 1);
    assert_eq!(store.subagent_jobs().unwrap(), vec![first.clone()]);
    drop(store);
    let mut reopened = SessionStore::open(&path).unwrap();
    assert_eq!(reopened.subagent_job(attempt).unwrap(), Some(first.clone()));
    // A retry of the same guarded attempt returns its original child and
    // notification key, even if an outer caller generated a fresh child ID.
    let replay = reopened
        .create_subagent_job(input("ses_root", "ses_unused", attempt, true))
        .unwrap();
    assert_eq!(replay, first);
    assert!(reopened.get_session("ses_unused").unwrap().is_none());
    assert_eq!(reopened.inbox("ses_child").unwrap().len(), 1);
    let mut changed = input("ses_root", "ses_unused", attempt, true);
    changed.input = json!({"agent":"general","prompt":"different"});
    assert!(matches!(
        reopened.create_subagent_job(changed),
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(reopened.subagent_jobs().unwrap().len(), 1);
}

#[test]
fn failed_job_creation_leaves_no_child_or_prompt() {
    let mut store = SessionStore::in_memory().unwrap();
    seed(&mut store);
    let invalid = input("ses_root", "ses_child", "req:missing:call", false);
    assert!(matches!(
        store.create_subagent_job(invalid),
        Err(StoreError::Conflict(_))
    ));
    assert!(store.get_session("ses_child").unwrap().is_none());
    assert!(store.subagent_jobs().unwrap().is_empty());
    let mut wrong_parent = input(
        "ses_other",
        "ses_other_child",
        "req:msg_assistant:call_child",
        false,
    );
    wrong_parent.child.parent_id = Some("ses_other".into());
    assert!(store.create_subagent_job(wrong_parent).is_err());
    assert!(store.get_session("ses_other_child").unwrap().is_none());
}

#[test]
fn only_linked_child_claims_can_be_automatically_recovered() {
    let mut store = SessionStore::in_memory().unwrap();
    seed(&mut store);
    store
        .create_subagent_job(input(
            "ses_root",
            "ses_linked",
            "req:msg_assistant:call_child",
            false,
        ))
        .unwrap();
    store
        .create_core_session(child("ses_root", "ses_unlinked"), None)
        .unwrap();
    store.claim_execution("ses_linked", 5).unwrap();
    store.claim_execution("ses_unlinked", 6).unwrap();
    let claims = store.recoverable_subagent_claims().unwrap();
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0].session_id, "ses_linked");
    assert!(store.has_claimed_descendant("ses_root").unwrap());
}

#[test]
fn one_snapshot_gate_blocks_claimed_and_unclaimed_sibling_jobs_until_both_settle() {
    let temp = TempDir::new().unwrap();
    let path = temp.path().join("session.sqlite");
    let mut store = SessionStore::open(&path).unwrap();
    seed(&mut store);
    store
        .create_subagent_job(input(
            "ses_root",
            "ses_first",
            "req:msg_assistant:call_child",
            false,
        ))
        .unwrap();
    assert!(store.has_unfinished_descendant_work("ses_root").unwrap());
    store.claim_execution("ses_first", 4).unwrap();
    assert!(store.has_unfinished_descendant_work("ses_root").unwrap());
    store
        .end_execution("ses_first", ExecutionEnd::Completed)
        .unwrap();
    assert!(!store.has_unfinished_descendant_work("ses_root").unwrap());

    store
        .begin_tool_attempt("ses_root", "req:msg_assistant:call_sibling", None)
        .unwrap();
    store
        .create_subagent_job(input(
            "ses_root",
            "ses_sibling",
            "req:msg_assistant:call_sibling",
            false,
        ))
        .unwrap();
    store
        .accept_run("ses_sibling", "run_sibling", "fixture-owner", 5)
        .unwrap();
    assert!(!store.has_claimed_descendant("ses_root").unwrap());
    assert!(store
        .has_unscheduled_subagent_descendant("ses_root")
        .unwrap());
    assert!(store.has_unfinished_descendant_work("ses_root").unwrap());
    drop(store);

    let mut reopened = SessionStore::open(&path).unwrap();
    assert!(reopened.has_unfinished_descendant_work("ses_root").unwrap());
    reopened.claim_execution("ses_sibling", 6).unwrap();
    assert!(reopened.has_unfinished_descendant_work("ses_root").unwrap());
    reopened
        .end_execution("ses_sibling", ExecutionEnd::Completed)
        .unwrap();
    assert!(!reopened.has_unfinished_descendant_work("ses_root").unwrap());
}
