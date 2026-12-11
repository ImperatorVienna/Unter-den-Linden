use base64::Engine;
use linden_model_adapter::{project_history, ProjectionError};
use linden_protocol::{encode_request, ContentPart, TextProtocol, TurnRequest};
use linden_session_store::MessageRecord;
use serde_json::{json, Value};

fn record(body: Value) -> MessageRecord {
    MessageRecord {
        id: "msg_fixture".into(),
        session_id: "ses_fixture".into(),
        kind: "user".into(),
        body,
        seq: 1,
        created_at_ms: 1,
    }
}

fn body() -> Value {
    let data = base64::engine::general_purpose::STANDARD.encode("fixture text");
    json!({
        "text":"Explain @notes.txt",
        "executor":{"version":1},
        "files":[{
            "data":data,
            "mime":"text/plain",
            "source":{"type":"uri","uri":"file:///tmp/fixture/notes.txt"},
            "name":"notes.txt"
        }],
        "parts":[
            {"type":"text","text":"Explain @notes.txt"},
            {"type":"text","text":"\n\nAttached file: notes.txt\n\nfixture text"}
        ]
    })
}

#[test]
fn work_file_text_is_projected_to_all_model_protocols_without_changing_visible_user_text() {
    let body = body();
    assert_eq!(body["text"], "Explain @notes.txt");
    let messages = project_history(&[record(body)]).unwrap();
    assert_eq!(
        messages[0].content[0],
        ContentPart::Text("Explain @notes.txt".into())
    );
    assert_eq!(
        messages[0].content[1],
        ContentPart::Text("\n\nAttached file: notes.txt\n\nfixture text".into())
    );
    for protocol in [
        TextProtocol::ChatCompletions,
        TextProtocol::Responses,
        TextProtocol::Messages,
    ] {
        let mut request = TurnRequest::new("fixture-model");
        request.messages = messages.clone();
        let wire = encode_request(protocol, &request).unwrap();
        assert!(
            wire.body.to_string().contains("fixture text"),
            "{protocol:?}"
        );
        assert!(
            wire.body.to_string().contains("Explain @notes.txt"),
            "{protocol:?}"
        );
    }
}

#[test]
fn versioned_work_file_text_must_match_its_durable_source() {
    let mut tampered = body();
    tampered["parts"][1]["text"] = json!("\n\nAttached file: notes.txt\n\nother");
    assert_eq!(
        project_history(&[record(tampered)]),
        Err(ProjectionError::InvalidBody { index: 0 })
    );
    let mut tampered = body();
    tampered["files"][0]["data"] = json!("b3RoZXI=");
    assert_eq!(
        project_history(&[record(tampered)]),
        Err(ProjectionError::InvalidBody { index: 0 })
    );
}

#[test]
fn inline_text_upload_is_user_content_in_all_protocols() {
    let mut body = body();
    body["files"][0]["source"] = json!({"type":"inline"});
    body["text"] = json!("Please read the upload");
    body["parts"][0]["text"] = body["text"].clone();
    let projected = project_history(&[record(body.clone())]).unwrap();
    assert_eq!(
        projected[0].content[1],
        ContentPart::Text("\n\nAttached file: notes.txt\n\nfixture text".into())
    );
    for protocol in [
        TextProtocol::ChatCompletions,
        TextProtocol::Responses,
        TextProtocol::Messages,
    ] {
        let mut request = TurnRequest::new("fixture-model");
        request.messages = projected.clone();
        let wire = encode_request(protocol, &request).unwrap();
        assert!(
            wire.body.to_string().contains("fixture text"),
            "{protocol:?}: {}",
            wire.body
        );
        assert!(
            wire.body.to_string().contains("notes.txt"),
            "{protocol:?}: {}",
            wire.body
        );
    }
    for mut invalid in [
        {
            let mut value = body.clone();
            value["parts"][1]["text"] = json!("forged text");
            value
        },
        {
            let mut value = body.clone();
            value["files"][0]["name"] = json!("../notes.txt");
            value
        },
        {
            let mut value = body.clone();
            value["files"][0]["data"] = json!("/w==");
            value
        },
        {
            let mut value = body.clone();
            value["files"][0]["source"]["uri"] = json!("file:///tmp/secret");
            value
        },
    ] {
        assert_eq!(
            project_history(&[record(invalid.take())]),
            Err(ProjectionError::InvalidBody { index: 0 })
        );
    }
}
