use linden_model_adapter::{project_history, ProjectionError};
use linden_protocol::{encode_request, ContentPart, Role, TextProtocol, TurnRequest};
use linden_session_store::MessageRecord;
use serde_json::json;

#[test]
fn activated_skill_is_a_user_context_message_on_each_model_protocol() {
    let skill = MessageRecord {
        id: "msg_skill".into(),
        session_id: "ses_skill".into(),
        kind: "skill".into(),
        body: json!({"id":"msg_skill","type":"skill","skill":"example","name":"Example","text":"LINDEN_SKILL_LOADED","time":{"created":1}}),
        seq: 1,
        created_at_ms: 1,
    };
    let history = project_history(std::slice::from_ref(&skill)).unwrap();
    assert_eq!(history[0].role, Role::User);
    assert!(
        matches!(&history[0].content[0], ContentPart::Text(text) if text == "LINDEN_SKILL_LOADED")
    );
    for protocol in [
        TextProtocol::ChatCompletions,
        TextProtocol::Responses,
        TextProtocol::Messages,
    ] {
        let mut request = TurnRequest::new("fixture");
        request.messages = history.clone();
        let wire = encode_request(protocol, &request).unwrap();
        assert!(wire.body.to_string().contains("LINDEN_SKILL_LOADED"));
    }
    let mut broken = skill;
    broken.body["skill"] = json!(null);
    assert_eq!(
        project_history(&[broken]),
        Err(ProjectionError::InvalidBody { index: 0 })
    );
}

#[test]
fn malformed_historical_metadata_is_not_silently_dropped() {
    let malformed = MessageRecord {
        id: "msg_model".into(),
        session_id: "ses_skill".into(),
        kind: "model-switched".into(),
        body: json!({"id":"msg_model","type":"model-switched",
            "model":{"id":"broken"},"time":{"created":2}}),
        seq: 1,
        created_at_ms: 2,
    };
    assert_eq!(
        project_history(&[malformed]),
        Err(ProjectionError::InvalidBody { index: 0 })
    );
    let malformed_shell = MessageRecord {
        id: "msg_shell".into(),
        session_id: "ses_skill".into(),
        kind: "shell".into(),
        body: json!({"id":"msg_shell","type":"shell","shellID":"shell_1",
            "command":"printf fixture","status":"running","time":{"created":3}}),
        seq: 1,
        created_at_ms: 3,
    };
    assert_eq!(
        project_history(&[malformed_shell]),
        Err(ProjectionError::InvalidBody { index: 0 })
    );
}

#[test]
fn verified_prompt_skill_stays_in_one_user_turn_and_unmarked_history_is_not_promoted() {
    let mut record = MessageRecord {
        id: "msg_prompt_skill".into(),
        session_id: "ses_skill".into(),
        kind: "user".into(),
        body: json!({
            "id":"msg_prompt_skill","type":"user","text":"Use guide",
            "files":[],"agents":[],
            "skills":[{"id":"guide","name":"Guide","text":"SKILL_PROMPT_MARKER"}],
            "executor":{"version":1,"trusted_skill_attachments":1},
            "parts":[{"type":"text","text":"Use guide"}],
            "time":{"created":1}
        }),
        seq: 1,
        created_at_ms: 1,
    };
    let projected = project_history(std::slice::from_ref(&record)).unwrap();
    assert_eq!(projected.len(), 1);
    assert_eq!(projected[0].role, Role::User);
    assert_eq!(projected[0].content.len(), 2);
    assert!(
        matches!(&projected[0].content[1], ContentPart::Text(text) if text.contains("SKILL_PROMPT_MARKER"))
    );
    for protocol in [
        TextProtocol::ChatCompletions,
        TextProtocol::Responses,
        TextProtocol::Messages,
    ] {
        let mut request = TurnRequest::new("fixture");
        request.messages = projected.clone();
        let wire = encode_request(protocol, &request).unwrap();
        assert!(wire.body.to_string().contains("SKILL_PROMPT_MARKER"));
    }
    record.body["executor"]
        .as_object_mut()
        .unwrap()
        .remove("trusted_skill_attachments");
    let unmarked = project_history(std::slice::from_ref(&record)).unwrap();
    assert_eq!(unmarked[0].content.len(), 1);
    record.body["executor"]["trusted_skill_attachments"] = json!(1);
    record.body["skills"][0]["id"] = json!("../escape");
    assert_eq!(
        project_history(&[record]),
        Err(ProjectionError::InvalidBody { index: 0 })
    );
}
