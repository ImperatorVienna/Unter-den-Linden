use linden_model_adapter::{project_history, ProjectionError};
use linden_protocol::{encode_request, ContentPart, Role, TextProtocol, TurnRequest};
use linden_session_store::MessageRecord;
use serde_json::{json, Value};

fn record(kind: &str, body: Value, seq: i64) -> MessageRecord {
    MessageRecord {
        id: format!("msg_{seq}"),
        session_id: "ses_fixture".into(),
        kind: kind.into(),
        body,
        seq,
        created_at_ms: seq,
    }
}

fn legacy_execute() -> MessageRecord {
    record(
        "assistant",
        json!({
            "type":"assistant", "id":"msg_2", "model":{"providerID":"fixture","id":"old"},
            "time":{"created":2,"completed":3},
            "content":[
                {"type":"reasoning","text":"Need to inspect","native":{"signature":"provider-only"}},
                {"type":"tool","id":"call.old","name":"execute","time":{"created":2,"completed":3},
                 "state":{"status":"completed","input":{"code":"return await tools.files.read({path:'a'})"},
                  "content":[{"type":"text","text":"file body"},{"type":"file","uri":"file:///fixture/report.txt","mime":"text/plain"}],
                  "metadata":{"internal":"hidden-fixture"} }},
                {"type":"text","text":"The file contains a short report."}
            ]
        }),
        2,
    )
}

fn encoded_historical_text(body: &Value) -> String {
    serde_json::to_string(body).unwrap()
}

#[test]
fn old_assistant_tool_stays_in_store_but_is_only_historical_text_for_all_protocols() {
    let old = legacy_execute();
    let preserved = old.body.clone();
    let messages = project_history(&[
        record("user", json!({"text":"Read the file"}), 1),
        old.clone(),
        record("user", json!({"text":"Continue without rerunning it"}), 3),
    ])
    .unwrap();
    assert_eq!(old.body, preserved);
    assert_eq!(messages[1].role, Role::Assistant);
    assert_eq!(messages[1].content.len(), 3);
    assert!(messages[1]
        .content
        .iter()
        .all(|part| matches!(part, ContentPart::Text(_))));
    let projected_text = messages[1]
        .content
        .iter()
        .filter_map(|part| match part {
            ContentPart::Text(text) => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(projected_text.contains("Historical tool record"));
    assert!(projected_text.contains("execute"));
    assert!(projected_text.contains("file body"));
    assert!(projected_text.contains("file:///fixture/report.txt"));
    assert!(projected_text.contains("return await tools.files.read"));
    assert!(!projected_text.contains("provider-only"));
    assert!(!projected_text.contains("hidden-fixture"));

    let mut request = TurnRequest::new("fixture-model");
    request.messages = messages;
    for protocol in [
        TextProtocol::ChatCompletions,
        TextProtocol::Responses,
        TextProtocol::Messages,
    ] {
        let wire = encode_request(protocol, &request).unwrap().body;
        assert!(wire.get("tools").is_none(), "{protocol:?}: {wire}");
        let raw = encoded_historical_text(&wire);
        assert!(raw.contains("Historical tool record"), "{protocol:?}");
        assert!(raw.contains("file body"), "{protocol:?}");
        assert!(!raw.contains("tool_calls"), "{protocol:?}");
        assert!(!raw.contains("function_call"), "{protocol:?}");
        assert!(!raw.contains("tool_use"), "{protocol:?}");
    }
}

#[test]
fn old_execute_with_empty_completed_result_can_continue_on_all_protocols() {
    let mut old = legacy_execute();
    old.body["content"][1]["state"]["content"] = json!([]);
    let preserved = old.body.clone();
    let messages = project_history(&[
        record("user", json!({"text":"Run the old tool"}), 1),
        old.clone(),
        record("user", json!({"text":"Continue from its empty result"}), 3),
    ])
    .unwrap();
    assert_eq!(old.body, preserved);
    assert!(matches!(&messages[1].content[1], ContentPart::Text(text)
        if text.contains("\"content\":[]") && text.contains("execute")));

    let mut request = TurnRequest::new("fixture-model");
    request.messages = messages;
    for protocol in [
        TextProtocol::ChatCompletions,
        TextProtocol::Responses,
        TextProtocol::Messages,
    ] {
        let wire = encode_request(protocol, &request).unwrap().body;
        assert!(wire.get("tools").is_none(), "{protocol:?}: {wire}");
        let raw = encoded_historical_text(&wire);
        assert!(raw.contains("execute"), "{protocol:?}");
        assert!(!raw.contains("tool_calls"), "{protocol:?}");
        assert!(!raw.contains("function_call"), "{protocol:?}");
        assert!(!raw.contains("tool_use"), "{protocol:?}");
    }
}

#[test]
fn old_failed_tool_is_history_only_on_all_protocols() {
    let mut old = legacy_execute();
    old.body["content"][1]["state"] = json!({
        "status":"error",
        "input":{"code":"return await tools.files.read({path:'a'})"},
        "error":{"name":"SyntheticError","message":"fixture failure"}
    });
    let preserved = old.body.clone();
    let messages = project_history(&[
        record("user", json!({"text":"Run the old tool"}), 1),
        old.clone(),
        record("user", json!({"text":"Continue after its error"}), 3),
    ])
    .unwrap();
    assert_eq!(old.body, preserved);
    assert!(matches!(&messages[1].content[1], ContentPart::Text(text)
        if text.contains("SyntheticError") && text.contains("execute")));

    let mut request = TurnRequest::new("fixture-model");
    request.messages = messages;
    for protocol in [
        TextProtocol::ChatCompletions,
        TextProtocol::Responses,
        TextProtocol::Messages,
    ] {
        let wire = encode_request(protocol, &request).unwrap().body;
        assert!(wire.get("tools").is_none(), "{protocol:?}: {wire}");
        let raw = encoded_historical_text(&wire);
        assert!(raw.contains("SyntheticError"), "{protocol:?}");
        assert!(!raw.contains("tool_calls"), "{protocol:?}");
        assert!(!raw.contains("function_call"), "{protocol:?}");
        assert!(!raw.contains("tool_use"), "{protocol:?}");
    }
}

#[test]
fn versioned_retired_execute_and_search_are_not_provider_tool_calls() {
    let records = vec![
        record(
            "assistant",
            json!({"executor":{"version":1},"parts":[
                {"type":"tool_call","id":"c1","name":"execute","input":{"code":"1+1"}},
                {"type":"tool_call","id":"c2","name":"search","input":{"query":"files"}}
            ]}),
            1,
        ),
        record(
            "tool",
            json!({"executor":{"version":1},"tool_call_id":"c1","name":"execute","result":{"ok":2},"is_error":false}),
            2,
        ),
        record(
            "tool",
            json!({"executor":{"version":1},"tool_call_id":"c2","name":"search","result":"found","is_error":false}),
            3,
        ),
    ];
    let messages = project_history(&records).unwrap();
    assert!(messages
        .iter()
        .all(|message| message.role == Role::Assistant));
    assert!(messages
        .iter()
        .flat_map(|message| &message.content)
        .all(|part| matches!(part, ContentPart::Text(_))));
    let mut request = TurnRequest::new("fixture-model");
    request.messages = messages;
    for protocol in [
        TextProtocol::ChatCompletions,
        TextProtocol::Responses,
        TextProtocol::Messages,
    ] {
        let body = encode_request(protocol, &request).unwrap().body;
        let raw = encoded_historical_text(&body);
        assert!(!raw.contains("function_call"));
        assert!(!raw.contains("tool_use"));
        assert!(!raw.contains("tool_calls"));
        assert!(raw.contains("found"));
        assert!(raw.contains("1+1"));
    }
}

#[test]
fn incomplete_or_unknown_old_parts_fail_instead_of_being_dropped() {
    let mut body = legacy_execute().body;
    body["content"][1]["state"]["status"] = json!("completed");
    body["content"][1]["state"]
        .as_object_mut()
        .unwrap()
        .remove("content");
    assert!(matches!(
        project_history(&[record("assistant", body, 1)]),
        Err(ProjectionError::InvalidBody { .. })
    ));
    let mut body = legacy_execute().body;
    body["content"][1]["type"] = json!("unknown");
    assert!(matches!(
        project_history(&[record("assistant", body, 1)]),
        Err(ProjectionError::UnsupportedPart { .. })
    ));
}

#[test]
fn old_user_attachments_are_not_silently_lost() {
    let old = record(
        "user",
        json!({
            "type":"user", "text":"Look at this", "files":[{
                "data":"YQ==", "mime":"image/png", "source":{"type":"inline"}, "name":"a.png"
            }]
        }),
        1,
    );
    let messages = project_history(&[old]).unwrap();
    assert!(matches!(&messages[0].content[1], ContentPart::Media(media)
        if media.mime_type == "image/png"
        && media.location == "data:image/png;base64,YQ=="));
}
