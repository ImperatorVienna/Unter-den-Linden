use linden_protocol::{
    encode_request, ContentPart, ContextUpdates, Message, Role, TextProtocol, ToolDefinition,
    ToolResult, TurnRequest, INLINE_TOOLS_BETA,
};
use serde_json::json;

fn tool(name: &str) -> ToolDefinition {
    ToolDefinition {
        name: name.into(),
        description: format!("{name} tool"),
        input_schema: json!({"type":"object"}),
    }
}

fn text(role: Role, value: &str) -> Message {
    Message {
        role,
        content: vec![ContentPart::Text(value.into())],
    }
}

fn notice(value: &str, added: &[&str]) -> Message {
    let mut content = vec![ContentPart::Text(value.into())];
    content.extend(
        added
            .iter()
            .map(|name| ContentPart::ToolAddition(tool(name))),
    );
    Message {
        role: Role::System,
        content,
    }
}

fn call() -> Message {
    Message {
        role: Role::Assistant,
        content: vec![ContentPart::ToolCall {
            id: "call_1".into(),
            name: "read".into(),
            input: json!({}),
        }],
    }
}

fn result() -> Message {
    Message {
        role: Role::Tool,
        content: vec![ContentPart::ToolResult {
            id: "call_1".into(),
            name: "read".into(),
            result: ToolResult::Text("done".into()),
            is_error: false,
        }],
    }
}

fn request(messages: Vec<Message>, updates: ContextUpdates) -> TurnRequest {
    let mut request = TurnRequest::new("model");
    request.system = vec!["base".into()];
    request.tools = vec![tool("read")];
    request.messages = messages;
    request.context_updates = updates;
    request
}

const ALL: ContextUpdates = ContextUpdates {
    system_messages: true,
    inline_tools: true,
};

fn tool_names(body: &serde_json::Value, pointer: &str) -> Vec<String> {
    body["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool.pointer(pointer).unwrap().as_str().unwrap().to_owned())
        .collect()
}

#[test]
fn messages_appends_a_system_message_with_tools_by_value_and_keeps_top_level_tools() {
    let encoded = encode_request(
        TextProtocol::Messages,
        &request(
            vec![
                text(Role::User, "hi"),
                call(),
                result(),
                notice("New tools are now available: write.", &["write"]),
                notice("Today's date is now: Sun Nov 22 2026", &[]),
            ],
            ALL,
        ),
    )
    .unwrap();
    assert_eq!(encoded.betas, [INLINE_TOOLS_BETA]);
    assert_eq!(tool_names(&encoded.body, "/name"), ["read"]);
    let messages = encoded.body["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 4, "consecutive notices become one message");
    assert_eq!(messages[3]["role"], "system");
    assert_eq!(
        messages[3]["content"],
        json!([
            {"type":"text","text":"New tools are now available: write."},
            {"type":"tool_addition","tool":{"type":"tool_definition","definition":{
                "name":"write","description":"write tool","input_schema":{"type":"object"}
            }}},
            {"type":"text","text":"Today's date is now: Sun Nov 22 2026"}
        ])
    );
}

#[test]
fn a_notice_that_cannot_stand_as_a_system_message_folds_into_user_text_and_tools() {
    // A notice followed by a user turn (the step after it never ran) is not
    // a valid system message position.
    let encoded = encode_request(
        TextProtocol::Messages,
        &request(
            vec![
                text(Role::User, "hi"),
                notice("New tools are now available: write.", &["write"]),
                text(Role::User, "again"),
            ],
            ALL,
        ),
    )
    .unwrap();
    assert!(encoded.betas.is_empty());
    assert_eq!(tool_names(&encoded.body, "/name"), ["read", "write"]);
    let messages = encoded.body["messages"].as_array().unwrap();
    assert!(messages.iter().all(|message| message["role"] != "system"));
    assert!(messages[0]["content"][1]["text"]
        .as_str()
        .unwrap()
        .starts_with("<system-update>"));
}

#[test]
fn without_inline_tools_an_addition_joins_the_top_level_tools_and_replaces_same_name() {
    let mut changed = tool("read");
    changed.description = "read tool, version 2".into();
    let mut messages = vec![text(Role::User, "hi"), notice("New tools.", &["write"])];
    messages[1].content.push(ContentPart::ToolAddition(changed));
    let encoded = encode_request(
        TextProtocol::Messages,
        &request(
            messages,
            ContextUpdates {
                system_messages: true,
                inline_tools: false,
            },
        ),
    )
    .unwrap();
    assert!(encoded.betas.is_empty());
    assert_eq!(tool_names(&encoded.body, "/name"), ["read", "write"]);
    assert_eq!(
        encoded.body["tools"][0]["description"],
        "read tool, version 2"
    );
    assert_eq!(encoded.body["messages"][1]["role"], "system");
    assert_eq!(
        encoded.body["messages"][1]["content"],
        json!([{"type":"text","text":"New tools."}])
    );
}

#[test]
fn chat_completions_uses_a_mid_conversation_system_message_only_when_enabled() {
    let messages = vec![
        text(Role::User, "hi"),
        call(),
        result(),
        notice("The active agent is now build.", &["write"]),
    ];
    let enabled = encode_request(
        TextProtocol::ChatCompletions,
        &request(
            messages.clone(),
            ContextUpdates {
                system_messages: true,
                inline_tools: true,
            },
        ),
    )
    .unwrap();
    assert!(enabled.betas.is_empty(), "inline tools are Messages-only");
    assert_eq!(
        tool_names(&enabled.body, "/function/name"),
        ["read", "write"]
    );
    let last = enabled.body["messages"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()
        .clone();
    assert_eq!(
        last,
        json!({"role":"system","content":"The active agent is now build."})
    );

    let default = encode_request(
        TextProtocol::ChatCompletions,
        &request(messages, ContextUpdates::default()),
    )
    .unwrap();
    let last = default.body["messages"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()
        .clone();
    assert_eq!(last["role"], "user");
    assert!(last["content"]
        .as_str()
        .unwrap()
        .starts_with("<system-update>"));
    assert_eq!(
        tool_names(&default.body, "/function/name"),
        ["read", "write"]
    );
}

#[test]
fn responses_keeps_developer_messages_and_moves_additions_to_tools() {
    let encoded = encode_request(
        TextProtocol::Responses,
        &request(
            vec![text(Role::User, "hi"), notice("New tools.", &["write"])],
            ContextUpdates::default(),
        ),
    )
    .unwrap();
    assert_eq!(tool_names(&encoded.body, "/name"), ["read", "write"]);
    assert_eq!(encoded.body["input"][1]["role"], "developer");
    assert_eq!(encoded.body["input"][1]["content"], "New tools.");
}
