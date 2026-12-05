use linden_model_adapter::{project_history, ProjectionError};
use linden_protocol::{encode_request, ContentPart, Role, TextProtocol, TurnRequest};
use linden_session_store::MessageRecord;
use serde_json::{json, Value};

fn record(kind: &str, body: Value, seq: i64) -> MessageRecord {
    MessageRecord {
        id: format!("msg_{seq}"),
        session_id: "ses_compact".into(),
        kind: kind.into(),
        body,
        seq,
        created_at_ms: seq,
    }
}

#[test]
fn checkpoint_preserves_recent_media_and_raw_history() {
    let history = vec![
        record("system", json!({"text":"System instruction"}), 1),
        record(
            "user",
            json!({"parts":[{"type":"text","text":"old request"},{"type":"media","kind":"image","mime_type":"image/png","location":"data:image/png;base64,T0xE"}]}),
            2,
        ),
        record(
            "assistant",
            json!({"executor":{"version":1},"parts":[{"type":"text","id":"t","text":"old answer"}],"finish_reason":"stop"}),
            3,
        ),
        record(
            "user",
            json!({"executor":{"version":1},"text":"new request","parts":[
                {"type":"text","text":"new request"},
                {"type":"media","kind":"image","mime_type":"image/png","location":"data:image/png;base64,aA==","filename":"recent.png"},
                {"type":"media","kind":"video","mime_type":"video/mp4","location":"https://media.example/new.mp4","filename":"recent.mp4"},
                {"type":"media","kind":"document","mime_type":"application/pdf","location":"data:application/pdf;base64,cGRm","filename":"recent.pdf"}
            ]}),
            4,
        ),
        record(
            "compaction",
            json!({"text":"Earlier context summary","checkpoint":{"version":1,"through_seq":3,"source_last_seq":4},"time":{"completed":5}}),
            5,
        ),
    ];
    let original = history.clone();
    let projected = project_history(&history).unwrap();
    assert_eq!(history, original);
    assert_eq!(projected.len(), 3);
    assert_eq!(projected[0].role, Role::System);
    assert_eq!(projected[1].role, Role::User);
    assert_eq!(projected[2].role, Role::User);
    assert!(
        matches!(&projected[1].content[0], ContentPart::Text(text) if text == "Earlier context summary")
    );
    let expected = [
        ("data:image/png;base64,aA==", "image/png", "recent.png"),
        ("https://media.example/new.mp4", "video/mp4", "recent.mp4"),
        (
            "data:application/pdf;base64,cGRm",
            "application/pdf",
            "recent.pdf",
        ),
    ];
    assert_eq!(projected[2].content.len(), 4);
    for (part, (location, mime, filename)) in projected[2].content[1..].iter().zip(expected) {
        assert!(matches!(part, ContentPart::Media(media)
            if media.location == location && media.mime_type == mime
            && media.filename.as_deref() == Some(filename)));
    }
    let mut request = TurnRequest::new("fixture-model");
    request.messages = projected;
    let encoded = encode_request(TextProtocol::ChatCompletions, &request).unwrap();
    let latest = &encoded.body["messages"][2]["content"];
    assert_eq!(latest[1]["image_url"]["url"], "data:image/png;base64,aA==");
    assert_eq!(
        latest[2]["video_url"]["url"],
        "https://media.example/new.mp4"
    );
    assert_eq!(
        latest[3]["file"]["file_data"],
        "data:application/pdf;base64,cGRm"
    );
    assert_eq!(latest[3]["file"]["filename"], "recent.pdf");
    assert!(
        !encoded.body.to_string().contains("T0xE"),
        "old attachment must be covered by checkpoint"
    );
}

#[test]
fn checkpoint_rejects_missing_or_future_boundary() {
    let mut history = vec![
        record("user", json!({"text":"request"}), 1),
        record(
            "compaction",
            json!({"text":"summary","checkpoint":{"version":1,"through_seq":1,"source_last_seq":2},"time":{"completed":2}}),
            2,
        ),
    ];
    assert_eq!(
        project_history(&history),
        Err(ProjectionError::InvalidBody { index: 1 })
    );
    history[1].body["checkpoint"]["source_last_seq"] = json!(1);
    assert!(project_history(&history).is_ok());
}

#[test]
fn earlier_unmarked_compaction_keeps_legacy_projection() {
    let history = vec![
        record("user", json!({"text":"request"}), 1),
        record("compaction", json!({"text":"historical summary"}), 2),
    ];
    assert_eq!(project_history(&history).unwrap().len(), 2);
}

#[test]
fn checkpoint_is_never_a_responses_developer_message() {
    let history = vec![
        record("user", json!({"text":"old user content"}), 1),
        record(
            "assistant",
            json!({"executor":{"version":1},"parts":[{"type":"text","text":"old reply"}]}),
            2,
        ),
        record("user", json!({"text":"current question"}), 3),
        record(
            "compaction",
            json!({"text":"Old user requested a change.","checkpoint":{"version":1,"through_seq":2,"source_last_seq":3},"time":{"completed":4}}),
            4,
        ),
    ];
    let mut request = TurnRequest::new("fixture-model");
    request.messages = project_history(&history).unwrap();
    let encoded = encode_request(TextProtocol::Responses, &request).unwrap();
    let summary = encoded.body["input"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| {
            item["content"].as_array().is_some_and(|parts| {
                parts
                    .iter()
                    .any(|part| part["text"] == "Old user requested a change.")
            })
        })
        .unwrap();
    assert_eq!(summary["role"], "user");
}

#[test]
fn incomplete_checkpoint_cannot_replace_model_history() {
    for checkpoint in [
        json!({"text":"summary","checkpoint":{"version":1,"through_seq":1,"source_last_seq":1}}),
        json!({"text":"summary","checkpoint":{"version":1,"through_seq":1,"source_last_seq":1},
                "time":{"completed":null}}),
        json!({"text":"summary","checkpoint":{"version":1,"through_seq":1,"source_last_seq":1},
                "time":{"completed":"later"}}),
        json!({"text":"summary","checkpoint":{"version":1,"through_seq":1,"source_last_seq":1},
                "time":{"completed":2},"status":"running"}),
        json!({"text":"summary","checkpoint":{"version":1,"through_seq":1,"source_last_seq":1},
                "time":{"completed":2},"status":"unknown"}),
    ] {
        let history = vec![
            record("user", json!({"text":"original request"}), 1),
            record("compaction", checkpoint, 2),
        ];
        assert_eq!(
            project_history(&history),
            Err(ProjectionError::InvalidBody { index: 1 })
        );
    }
}

#[test]
fn explicit_unsettled_compaction_status_is_not_projected() {
    for status in [json!(null), json!("running"), json!("unknown")] {
        let history = vec![record(
            "compaction",
            json!({"text":"summary","status":status}),
            1,
        )];
        assert_eq!(
            project_history(&history),
            Err(ProjectionError::InvalidBody { index: 0 })
        );
    }
    assert_eq!(
        project_history(&[record(
            "compaction",
            json!({"text":"historical summary"}),
            1
        )])
        .unwrap()
        .len(),
        1
    );
}

#[test]
fn old_public_completed_summary_is_user_context_and_failed_summary_is_omitted() {
    let history = vec![
        record("user", json!({"text":"original request"}), 1),
        record(
            "compaction",
            json!({"status":"completed","reason":"auto","summary":"Old public summary"}),
            2,
        ),
        record(
            "compaction",
            json!({"status":"failed","reason":"manual"}),
            3,
        ),
        record("user", json!({"text":"new request"}), 4),
    ];
    let projected = project_history(&history).unwrap();
    assert_eq!(projected.len(), 3);
    assert_eq!(projected[1].role, Role::User);
    assert_eq!(
        projected[1].content,
        vec![ContentPart::Text("Old public summary".into())]
    );
    for protocol in [
        TextProtocol::ChatCompletions,
        TextProtocol::Responses,
        TextProtocol::Messages,
    ] {
        let mut request = TurnRequest::new("fixture-model");
        request.messages = projected.clone();
        let encoded = encode_request(protocol, &request).unwrap();
        let wire = encoded.body.to_string();
        assert!(wire.contains("Old public summary"), "{protocol:?}: {wire}");
        assert!(wire.contains("new request"), "{protocol:?}: {wire}");
        assert!(!wire.contains("failed"), "{protocol:?}: {wire}");
    }
}

#[test]
fn checkpoint_replaces_only_native_instruction_notices_with_epoch_baseline() {
    let history = vec![
        record("system", json!({"text":"ordinary system history"}), 1),
        record("user", json!({"text":"old request"}), 2),
        record(
            "system",
            json!({"text":"old instruction update","linden_instruction_notice":1}),
            3,
        ),
        record("user", json!({"text":"current request"}), 4),
        record(
            "compaction",
            json!({"text":"summary","checkpoint":{"version":1,"through_seq":2,"source_last_seq":4},"time":{"completed":5}}),
            5,
        ),
        record(
            "system",
            json!({"text":"new instruction update","linden_instruction_notice":1}),
            6,
        ),
    ];
    let projected = project_history(&history).unwrap();
    assert_eq!(projected.len(), 4);
    assert_eq!(projected[0].role, Role::System);
    assert_eq!(
        projected[0].content,
        vec![ContentPart::Text("ordinary system history".into())]
    );
    assert_eq!(projected[1].role, Role::User);
    assert_eq!(projected[2].role, Role::User);
    assert_eq!(projected[3].role, Role::System);
    assert_eq!(
        projected[3].content,
        vec![ContentPart::Text("new instruction update".into())]
    );
}
