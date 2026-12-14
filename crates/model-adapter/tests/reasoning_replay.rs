//! Each protocol replays only the reasoning form it can prove; any other
//! reasoning is display-only (docs/spec/model-protocol.zh-CN.md, "思考回传").

use linden_model_adapter::keep_replayable_reasoning;
use linden_protocol::{ContentPart, Message, ReasoningContinuation, Role, TextProtocol};
use serde_json::json;

fn plain() -> ContentPart {
    ContentPart::Reasoning {
        text: "plain".into(),
        continuation: None,
    }
}

fn signed(signature: &str) -> ContentPart {
    ContentPart::Reasoning {
        text: "signed".into(),
        continuation: Some(ReasoningContinuation::Messages {
            signature: signature.into(),
        }),
    }
}

fn encrypted() -> ContentPart {
    ContentPart::Reasoning {
        text: "encrypted".into(),
        continuation: Some(ReasoningContinuation::Responses {
            item: json!({"type":"reasoning","encrypted_content":"opaque"}),
        }),
    }
}

fn redacted() -> ContentPart {
    ContentPart::RedactedThinking {
        data: "opaque".into(),
    }
}

fn assistant(content: Vec<ContentPart>) -> Message {
    Message {
        role: Role::Assistant,
        content,
    }
}

fn user(text: &str) -> Message {
    Message {
        role: Role::User,
        content: vec![ContentPart::Text(text.into())],
    }
}

fn kept(protocol: TextProtocol, parts: Vec<ContentPart>) -> Vec<ContentPart> {
    let mut messages = vec![assistant(
        parts
            .into_iter()
            .chain([ContentPart::Text("answer".into())])
            .collect(),
    )];
    keep_replayable_reasoning(protocol, &mut messages);
    let mut content = messages.remove(0).content;
    assert_eq!(content.pop(), Some(ContentPart::Text("answer".into())));
    content
}

#[test]
fn each_protocol_keeps_only_its_own_reasoning() {
    let all = || vec![plain(), signed("sig"), signed(""), encrypted(), redacted()];
    assert_eq!(
        kept(TextProtocol::Messages, all()),
        vec![signed("sig"), redacted()]
    );
    assert_eq!(kept(TextProtocol::Responses, all()), vec![encrypted()]);
    assert_eq!(kept(TextProtocol::ChatCompletions, all()), vec![plain()]);
}

#[test]
fn an_assistant_step_left_empty_is_dropped_and_nothing_else_is() {
    let call = ContentPart::ToolCall {
        id: "call_1".into(),
        name: "read".into(),
        input: json!({"path":"a"}),
    };
    let mut messages = vec![
        user("first"),
        assistant(vec![plain()]),
        user("second"),
        assistant(vec![plain(), call.clone()]),
        assistant(Vec::new()),
    ];
    keep_replayable_reasoning(TextProtocol::Messages, &mut messages);
    assert_eq!(
        messages,
        vec![
            user("first"),
            user("second"),
            assistant(vec![call]),
            // Already empty before filtering: not this rule's business.
            assistant(Vec::new()),
        ]
    );
}
