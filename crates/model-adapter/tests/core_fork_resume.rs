use linden_model_adapter::project_history;
use linden_protocol::{encode_request, ContentPart, Role, TextProtocol, TurnRequest};
use linden_session_store::{CreateSession, ForkCoreSession, NewMessage, SessionStore};
use serde_json::json;

#[test]
fn forked_settled_tool_history_can_be_sent_to_each_text_protocol() {
    let temp = tempfile::tempdir().unwrap();
    let mut store = SessionStore::open(temp.path().join("sessions.sqlite")).unwrap();
    store
        .create_core_session(
            CreateSession {
                id: "ses_source".into(),
                parent_id: None,
                directory: Some(temp.path().to_string_lossy().into_owned()),
                title: None,
                permissions: None,
                metadata: None,
                now_ms: 1,
            },
            Some((
                &linden_session_store::SessionWorkspace::default(),
                &json!([]),
            )),
        )
        .unwrap();
    for (id, kind, body, at_ms) in [
        ("msg_user", "user", json!({"text":"inspect"}), 2),
        (
            "msg_call",
            "assistant",
            json!({
                "executor":{"version":1,"model_id":"fixture-model"},
                "parts":[{"type":"tool_call","id":"call_1","name":"inspect","input":{"path":"file"}}],
                "finish_reason":"tool_calls","usage":null,"cost":0.0,
                "time":{"completed":3}
            }),
            3,
        ),
        (
            "msg_result",
            "tool",
            json!({
                "executor":{"version":1},"tool_call_id":"call_1","name":"inspect",
                "result":{"text":"done"},"is_error":false,"time":{"completed":4}
            }),
            4,
        ),
    ] {
        store
            .record_message(
                NewMessage {
                    id: id.into(),
                    session_id: "ses_source".into(),
                    kind: kind.into(),
                    body,
                    created_at_ms: at_ms,
                },
                at_ms,
            )
            .unwrap();
    }
    store
        .begin_tool_attempt("ses_source", "req:msg_call:call_1", None)
        .unwrap();
    store
        .fork_core_session(ForkCoreSession {
            source_id: "ses_source".into(),
            target_id: "ses_copy".into(),
            before: None,
            turn: false,
            now_ms: 5,
        })
        .unwrap();

    let copied = store.messages("ses_copy").unwrap();
    assert_eq!(copied.len(), 3);
    assert_ne!(copied[1].id, "msg_call");
    let projected = project_history(&copied).unwrap();
    assert!(matches!(
        projected[1].content.as_slice(),
        [ContentPart::ToolCall { id, name, .. }] if id == "call_1" && name == "inspect"
    ));
    assert!(matches!(
        projected[2].content.as_slice(),
        [ContentPart::ToolResult { id, name, .. }] if id == "call_1" && name == "inspect"
    ));
    let mut turn = TurnRequest::new("fixture-model");
    turn.messages = projected;
    turn.messages.push(linden_protocol::Message {
        role: Role::User,
        content: vec![ContentPart::Text("continue".into())],
    });
    for protocol in [
        TextProtocol::ChatCompletions,
        TextProtocol::Responses,
        TextProtocol::Messages,
    ] {
        let request = encode_request(protocol, &turn).unwrap();
        let wire = request.body.to_string();
        assert!(wire.contains("call_1"), "{protocol:?}: {wire}");
        assert!(wire.contains("done"), "{protocol:?}: {wire}");
        assert!(wire.contains("continue"), "{protocol:?}: {wire}");
    }
}
