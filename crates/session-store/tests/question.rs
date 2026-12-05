use linden_session_store::{
    CreateSession, NewMessage, NewRequest, RequestKind, RequestStatus, SessionStore, StoreError,
};
use serde_json::json;

#[test]
fn native_dismissal_is_atomic_and_never_replays_a_settled_call() {
    let dir = tempfile::tempdir().unwrap();
    let database = dir.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&database).unwrap();
    store
        .create_session(CreateSession {
            id: "ses_question".into(),
            parent_id: None,
            directory: Some(dir.path().to_string_lossy().into_owned()),
            title: None,
            permissions: None,
            metadata: None,
            now_ms: 1,
        })
        .unwrap();
    store
        .record_message(
            NewMessage {
                id: "msg_assistant".into(),
                session_id: "ses_question".into(),
                kind: "assistant".into(),
                body: json!({"executor":{"version":1},"parts":[{
                    "type":"tool_call","id":"call_one","name":"question","input":{}
                }],"time":{"completed":2}}),
                created_at_ms: 2,
            },
            2,
        )
        .unwrap();
    store
        .record_message(
            NewMessage {
                id: "msg_duplicate".into(),
                session_id: "ses_question".into(),
                kind: "synthetic".into(),
                body: json!({"text":"existing"}),
                created_at_ms: 3,
            },
            3,
        )
        .unwrap();
    let request_id = "req:msg_assistant:call_one";
    store.claim_execution("ses_question", 4).unwrap();
    assert_eq!(store.recoverable_claims().unwrap().len(), 1);
    store
        .record_request(NewRequest {
            id: request_id.into(),
            session_id: "ses_question".into(),
            kind: RequestKind::Question,
            payload: json!({"tool_call":{"id":"call_one","name":"question"},"request":{"questions":[]}}),
            now_ms: 4,
        })
        .unwrap();
    assert!(matches!(
        store.dismiss_native_question("ses_question", request_id, "msg_duplicate", 5),
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(
        store
            .request("ses_question", request_id)
            .unwrap()
            .unwrap()
            .status,
        RequestStatus::Pending
    );
    assert_eq!(store.messages("ses_question").unwrap().len(), 2);
    assert_eq!(store.recoverable_claims().unwrap().len(), 1);
    let settled = store
        .dismiss_native_question("ses_question", request_id, "msg_cancelled", 6)
        .unwrap();
    assert_eq!(settled.status, RequestStatus::Resolved);
    assert_eq!(settled.response.unwrap(), json!({"cancelled":true}));
    assert_eq!(store.messages("ses_question").unwrap().len(), 3);
    assert!(store.recoverable_claims().unwrap().is_empty());
    assert!(matches!(
        store.dismiss_native_question("ses_question", request_id, "msg_repeat", 7),
        Err(StoreError::Conflict(_))
    ));
    let reopened = SessionStore::open(&database).unwrap();
    assert_eq!(reopened.messages("ses_question").unwrap().len(), 3);
    assert_eq!(
        reopened
            .request("ses_question", request_id)
            .unwrap()
            .unwrap()
            .status,
        RequestStatus::Resolved
    );
}

#[test]
fn native_dismissal_handles_question_after_permission_without_replaying_call() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = SessionStore::open(dir.path().join("sessions.sqlite")).unwrap();
    store
        .create_session(CreateSession {
            id: "ses_approved_question".into(),
            parent_id: None,
            directory: Some(dir.path().to_string_lossy().into_owned()),
            title: None,
            permissions: None,
            metadata: None,
            now_ms: 1,
        })
        .unwrap();
    store
        .record_message(
            NewMessage {
                id: "msg_approved_assistant".into(),
                session_id: "ses_approved_question".into(),
                kind: "assistant".into(),
                body: json!({"executor":{"version":1},"parts":[{
                    "type":"tool_call","id":"call_approved","name":"question","input":{}
                }],"time":{"completed":2}}),
                created_at_ms: 2,
            },
            2,
        )
        .unwrap();
    store.claim_execution("ses_approved_question", 3).unwrap();
    let first_id = "req:msg_approved_assistant:call_approved";
    store
        .record_request(NewRequest {
            id: first_id.into(),
            session_id: "ses_approved_question".into(),
            kind: RequestKind::Permission,
            payload: json!({"tool_call":{"id":"call_approved","name":"question"},"request":{"action":"question"}}),
            now_ms: 3,
        })
        .unwrap();
    store
        .resolve_request(
            "ses_approved_question",
            first_id,
            json!({"decision":"once"}),
            4,
        )
        .unwrap();
    let form_id = format!("{first_id}:1");
    store
        .record_request(NewRequest {
            id: form_id.clone(),
            session_id: "ses_approved_question".into(),
            kind: RequestKind::Question,
            payload: json!({"tool_call":{"id":"call_approved","name":"question"},"request":{"questions":[]}}),
            now_ms: 5,
        })
        .unwrap();
    let resolved = store
        .dismiss_native_question("ses_approved_question", &form_id, "msg_cancelled", 6)
        .unwrap();
    assert_eq!(resolved.status, RequestStatus::Resolved);
    assert_eq!(store.messages("ses_approved_question").unwrap().len(), 2);
    assert!(store.recoverable_claims().unwrap().is_empty());
    assert!(matches!(
        store.dismiss_native_question("ses_approved_question", &form_id, "msg_repeat", 7),
        Err(StoreError::Conflict(_))
    ));
}
