use linden_protocol::{
    encode_request, estimate_tool_wire, CodecError, ContentPart, Media, MediaKind, Message,
    OutputEvent, ReasoningContinuation, Role, StreamDecoder, TextProtocol, ToolChoice,
    ToolDefinition, ToolResult, TurnCollector, TurnRequest,
};
use serde_json::json;

fn text(role: Role, value: &str) -> Message {
    Message {
        role,
        content: vec![ContentPart::Text(value.into())],
    }
}

fn base() -> TurnRequest {
    let mut request = TurnRequest::new("exact.Provider_Model-1");
    request.system.push("Stay concise".into());
    request.messages.push(text(Role::User, "Hello"));
    request
}

#[test]
fn chat_video_url_and_inline_video_are_preserved() {
    for location in [
        "https://cdn.example/video.mp4",
        "data:video/mp4;base64,YWJj",
    ] {
        let mut request = base();
        request.messages.push(Message {
            role: Role::User,
            content: vec![
                ContentPart::Text("Summarize".into()),
                ContentPart::Media(Media {
                    kind: MediaKind::Video,
                    mime_type: "video/mp4".into(),
                    location: location.into(),
                    filename: None,
                }),
            ],
        });
        let encoded = encode_request(TextProtocol::ChatCompletions, &request).unwrap();
        assert_eq!(encoded.path, "/v1/chat/completions");
        assert_eq!(encoded.body["model"], "exact.Provider_Model-1");
        assert_eq!(
            encoded.body["messages"][2]["content"][1],
            json!({
                "type":"video_url","video_url":{"url":location}
            })
        );
        assert_eq!(encoded.body["stream_options"]["include_usage"], true);
    }
}

#[test]
fn responses_replays_office_file_as_named_input_file() {
    let mut request = base();
    request.messages.push(Message {
        role: Role::User,
        content: vec![ContentPart::Media(Media {
            kind: MediaKind::Document,
            mime_type: "application/vnd.openxmlformats-officedocument.wordprocessingml.document".into(),
            location: "data:application/vnd.openxmlformats-officedocument.wordprocessingml.document;base64,YWJj".into(),
            filename: Some("notes.docx".into()),
        })],
    });
    let encoded = encode_request(TextProtocol::Responses, &request).unwrap();
    assert_eq!(encoded.path, "/v1/responses");
    assert_eq!(encoded.body["store"], false);
    assert_eq!(encoded.body["input"][1]["content"][0]["type"], "input_file");
    assert_eq!(
        encoded.body["input"][1]["content"][0]["filename"],
        "notes.docx"
    );
    assert_eq!(
        encoded.body["input"][1]["content"][0]["file_data"],
        request.messages[1]
            .content
            .first()
            .and_then(|part| {
                if let ContentPart::Media(media) = part {
                    Some(media.location.as_str())
                } else {
                    None
                }
            })
            .unwrap()
    );
    assert!(encoded.body.get("previous_response_id").is_none());
    assert!(encoded.body.get("conversation").is_none());
}

#[test]
fn tool_history_is_encoded_in_each_protocol() {
    let mut request = base();
    request.tools.push(ToolDefinition {
        name: "read_file".into(),
        description: "Read a file".into(),
        input_schema: json!({"type":"object","properties":{"path":{"type":"string"}}}),
    });
    request.tool_choice = Some(ToolChoice::Named("read_file".into()));
    request.messages.push(Message {
        role: Role::Assistant,
        content: vec![ContentPart::ToolCall {
            id: "call.1".into(),
            name: "read_file".into(),
            input: json!({"path":"a.txt"}),
        }],
    });
    request.messages.push(Message {
        role: Role::Tool,
        content: vec![ContentPart::ToolResult {
            id: "call.1".into(),
            name: "read_file".into(),
            result: ToolResult::Text("body".into()),
            is_error: false,
        }],
    });
    let chat = encode_request(TextProtocol::ChatCompletions, &request)
        .unwrap()
        .body;
    assert_eq!(chat["messages"][2]["tool_calls"][0]["id"], "call.1");
    assert_eq!(chat["messages"][3]["tool_call_id"], "call.1");
    assert_eq!(chat["tool_choice"]["function"]["name"], "read_file");
    let responses = encode_request(TextProtocol::Responses, &request)
        .unwrap()
        .body;
    assert_eq!(responses["input"][2]["type"], "function_call_output");
    assert_eq!(responses["input"][2]["output"], "body");
    assert_eq!(responses["tool_choice"]["name"], "read_file");
    let messages = encode_request(TextProtocol::Messages, &request)
        .unwrap()
        .body;
    assert_eq!(messages["messages"][1]["content"][0]["id"], "call_1");
    assert_eq!(
        messages["messages"][2]["content"][0]["tool_use_id"],
        "call_1"
    );
    assert_eq!(messages["tool_choice"]["name"], "read_file");
    assert_eq!(messages["max_tokens"], 32000);
}

#[test]
fn anthropic_image_pdf_and_signed_thinking_are_native_blocks() {
    let mut request = base();
    request.messages.push(Message {
        role: Role::User,
        content: vec![
            ContentPart::Media(Media {
                kind: MediaKind::Image,
                mime_type: "image/png".into(),
                location: "data:image/png;base64,YWJj".into(),
                filename: None,
            }),
            ContentPart::Media(Media {
                kind: MediaKind::Document,
                mime_type: "application/pdf".into(),
                location: "data:application/pdf;base64,YWJj".into(),
                filename: Some("paper.pdf".into()),
            }),
        ],
    });
    request.messages.push(Message {
        role: Role::Assistant,
        content: vec![ContentPart::Reasoning {
            text: "thinking".into(),
            continuation: Some(ReasoningContinuation::Messages {
                signature: "sig".into(),
            }),
        }],
    });
    let body = encode_request(TextProtocol::Messages, &request)
        .unwrap()
        .body;
    assert_eq!(
        body["messages"][1]["content"][0]["source"]["type"],
        "base64"
    );
    assert_eq!(body["messages"][1]["content"][1]["type"], "document");
    assert_eq!(body["messages"][1]["content"][1]["title"], "paper.pdf");
    assert_eq!(body["messages"][2]["content"][0]["signature"], "sig");
}

#[test]
fn every_protocol_encodes_every_kind_of_media_in_its_own_form() {
    // Which files a model takes is decided by the gateway's file rules; the codecs never drop or refuse a kind.
    let with = |kind, mime: &str, location: &str| {
        let mut request = base();
        request.messages.push(Message {
            role: Role::User,
            content: vec![ContentPart::Media(Media {
                kind,
                mime_type: mime.into(),
                location: location.into(),
                filename: Some("sample".into()),
            })],
        });
        request
    };
    let docx = "application/vnd.openxmlformats-officedocument.wordprocessingml.document";
    let video = with(MediaKind::Video, "video/mp4", "data:video/mp4;base64,AAAA");
    let office = with(
        MediaKind::Document,
        docx,
        &format!("data:{docx};base64,UEsDBA=="),
    );
    let encoded = |protocol, request: &TurnRequest| {
        encode_request(protocol, request).unwrap().body.to_string()
    };
    assert!(encoded(TextProtocol::ChatCompletions, &video).contains("\"video_url\""));
    assert!(encoded(TextProtocol::Responses, &video).contains("\"input_video\""));
    assert!(encoded(TextProtocol::Messages, &video).contains("\"media_type\":\"video/mp4\""));
    assert!(encoded(TextProtocol::ChatCompletions, &office).contains("\"file_data\""));
    assert!(encoded(TextProtocol::Responses, &office).contains("\"input_file\""));
    assert!(encoded(TextProtocol::Messages, &office).contains(docx));
    let audio = with(
        MediaKind::Audio,
        "audio/mpeg",
        "data:audio/mpeg;base64,AAAA",
    );
    let chat = encoded(TextProtocol::ChatCompletions, &audio);
    assert!(chat.contains(r#""data":"AAAA""#) && chat.contains(r#""format":"mp3""#));
    assert!(encoded(TextProtocol::Responses, &audio)
        .contains(r#""audio_url":"data:audio/mpeg;base64,AAAA""#));
    assert!(encoded(TextProtocol::Messages, &audio).contains("\"media_type\":\"audio/mpeg\""));
    let mut bad = base();
    bad.messages.push(Message {
        role: Role::User,
        content: vec![ContentPart::Media(Media {
            kind: MediaKind::Image,
            mime_type: "image/png".into(),
            location: "data:image/png;base64,not-base64!".into(),
            filename: None,
        })],
    });
    assert!(matches!(
        encode_request(TextProtocol::Messages, &bad),
        Err(CodecError::InvalidMedia(_))
    ));
}

fn collect(protocol: TextProtocol, stream: &str, chunk: usize) -> Vec<OutputEvent> {
    let mut decoder = StreamDecoder::new(protocol);
    let mut events = Vec::new();
    for bytes in stream.as_bytes().chunks(chunk) {
        events.extend(decoder.push_chunk(bytes).unwrap());
    }
    events.extend(decoder.finish().unwrap());
    events
}

fn sse(value: serde_json::Value) -> String {
    format!("data: {value}\n\n")
}

fn push_sse(decoder: &mut StreamDecoder, value: serde_json::Value) -> Vec<OutputEvent> {
    decoder.push_chunk(sse(value).as_bytes()).unwrap()
}

#[test]
fn chat_tool_input_is_streamed_with_parallel_call_identity() {
    let mut decoder = StreamDecoder::new(TextProtocol::ChatCompletions);
    let first = push_sse(
        &mut decoder,
        json!({"choices":[{"delta":{"tool_calls":[
            {"index":1,"id":"call_b","function":{"name":"lookup","arguments":"{\"b\":"}},
            {"index":0,"id":"call_a","function":{"name":"read","arguments":"{\"a\":"}}
        ]}}]}),
    );
    assert_eq!(
        first,
        vec![
            OutputEvent::ToolInputStart {
                id: "call_b".into(),
                name: "lookup".into()
            },
            OutputEvent::ToolInputDelta {
                id: "call_b".into(),
                text: "{\"b\":".into()
            },
            OutputEvent::ToolInputStart {
                id: "call_a".into(),
                name: "read".into()
            },
            OutputEvent::ToolInputDelta {
                id: "call_a".into(),
                text: "{\"a\":".into()
            },
        ]
    );
    let second = push_sse(
        &mut decoder,
        json!({"choices":[{"delta":{"tool_calls":[
        {"index":0,"function":{"arguments":"1}"}},
        {"index":1,"function":{"arguments":"2}"}}
    ]},"finish_reason":"tool_calls"}]}),
    );
    assert_eq!(
        second,
        vec![
            OutputEvent::ToolInputDelta {
                id: "call_a".into(),
                text: "1}".into()
            },
            OutputEvent::ToolInputDelta {
                id: "call_b".into(),
                text: "2}".into()
            },
        ]
    );
    let final_events = decoder.push_chunk(b"data: [DONE]\n\n").unwrap();
    assert_eq!(
        final_events[..4],
        [
            OutputEvent::ToolInputEnd {
                id: "call_a".into(),
                text: Some("{\"a\":1}".into())
            },
            OutputEvent::ToolCall {
                id: "call_a".into(),
                name: "read".into(),
                input: json!({"a":1})
            },
            OutputEvent::ToolInputEnd {
                id: "call_b".into(),
                text: Some("{\"b\":2}".into())
            },
            OutputEvent::ToolCall {
                id: "call_b".into(),
                name: "lookup".into(),
                input: json!({"b":2})
            },
        ]
    );
    assert!(
        matches!(&final_events[4], OutputEvent::Finish { reason, .. } if reason == "tool-calls")
    );
    assert!(decoder.finish().unwrap().is_empty());
}

#[test]
fn responses_tool_input_streams_and_final_item_is_authoritative() {
    let mut decoder = StreamDecoder::new(TextProtocol::Responses);
    let b = push_sse(
        &mut decoder,
        json!({"type":"response.output_item.added","output_index":1,
        "item":{"type":"function_call","id":"item_b","call_id":"call_b","name":"lookup"}}),
    );
    let a = push_sse(
        &mut decoder,
        json!({"type":"response.output_item.added","output_index":0,
        "item":{"type":"function_call","id":"item_a","call_id":"call_a","name":"read"}}),
    );
    assert_eq!(
        b,
        vec![OutputEvent::ToolInputStart {
            id: "call_b".into(),
            name: "lookup".into()
        }]
    );
    assert_eq!(
        a,
        vec![OutputEvent::ToolInputStart {
            id: "call_a".into(),
            name: "read".into()
        }]
    );
    let a_delta = push_sse(
        &mut decoder,
        json!({"type":"response.function_call_arguments.delta",
        "output_index":0,"item_id":"item_a","delta":"{\"a\":0}"}),
    );
    let b_delta = push_sse(
        &mut decoder,
        json!({"type":"response.function_call_arguments.delta",
        "output_index":1,"item_id":"item_b","delta":"{\"b\":"}),
    );
    assert_eq!(
        a_delta,
        vec![OutputEvent::ToolInputDelta {
            id: "call_a".into(),
            text: "{\"a\":0}".into()
        }]
    );
    assert_eq!(
        b_delta,
        vec![OutputEvent::ToolInputDelta {
            id: "call_b".into(),
            text: "{\"b\":".into()
        }]
    );
    let a_done = push_sse(
        &mut decoder,
        json!({"type":"response.output_item.done","output_index":0,
        "item":{"type":"function_call","id":"item_a","call_id":"call_a","name":"read","arguments":"{\"a\":1}"}}),
    );
    let b_done = push_sse(
        &mut decoder,
        json!({"type":"response.output_item.done","output_index":1,
        "item":{"type":"function_call","id":"item_b","call_id":"call_b","name":"lookup","arguments":"{\"b\":2}"}}),
    );
    assert_eq!(
        a_done,
        vec![
            OutputEvent::ToolInputEnd {
                id: "call_a".into(),
                text: Some("{\"a\":1}".into())
            },
            OutputEvent::ToolCall {
                id: "call_a".into(),
                name: "read".into(),
                input: json!({"a":1})
            },
        ]
    );
    assert_eq!(
        b_done,
        vec![
            OutputEvent::ToolInputEnd {
                id: "call_b".into(),
                text: Some("{\"b\":2}".into())
            },
            OutputEvent::ToolCall {
                id: "call_b".into(),
                name: "lookup".into(),
                input: json!({"b":2})
            },
        ]
    );
    let completed = push_sse(
        &mut decoder,
        json!({"type":"response.completed","response":{"status":"completed",
        "output":[
            {"type":"function_call","status":"completed","id":"item_a","call_id":"call_a","name":"read","arguments":"{\"a\":1}"},
            {"type":"function_call","status":"completed","id":"item_b","call_id":"call_b","name":"lookup","arguments":"{\"b\":2}"}
        ]}}),
    );
    assert_eq!(
        completed
            .iter()
            .filter(|event| matches!(event, OutputEvent::ToolCall { .. }))
            .count(),
        0
    );
    assert!(
        matches!(completed.last(), Some(OutputEvent::Finish { reason, .. }) if reason == "tool-calls")
    );
    assert!(decoder.finish().unwrap().is_empty());
}

#[test]
fn responses_late_identity_flushes_preview_and_incomplete_done_never_calls_tool() {
    let mut decoder = StreamDecoder::new(TextProtocol::Responses);
    let delta = push_sse(
        &mut decoder,
        json!({"type":"response.function_call_arguments.delta",
        "output_index":0,"item_id":"item_1","delta":"{\"query\":"}),
    );
    assert!(delta.is_empty());
    let added = push_sse(
        &mut decoder,
        json!({"type":"response.output_item.added","output_index":0,
        "item":{"type":"function_call","id":"item_1","call_id":"call_1","name":"lookup"}}),
    );
    assert_eq!(
        added,
        vec![
            OutputEvent::ToolInputStart {
                id: "call_1".into(),
                name: "lookup".into()
            },
            OutputEvent::ToolInputDelta {
                id: "call_1".into(),
                text: "{\"query\":".into()
            },
        ]
    );
    let error = decoder.push_chunk(
        sse(json!({"type":"response.output_item.done","output_index":0,
        "item":{"type":"function_call","id":"item_1","call_id":"call_1","name":"lookup"}}))
        .as_bytes(),
    );
    assert!(matches!(
        error,
        Err(CodecError::InvalidEvent(
            "Responses tool call has no final arguments"
        ))
    ));
}

#[test]
fn responses_duplicate_call_id_in_final_output_cannot_yield_executable_result() {
    let mut decoder = StreamDecoder::new(TextProtocol::Responses);
    let preview = push_sse(
        &mut decoder,
        json!({"type":"response.output_item.added","output_index":0,
        "item":{"type":"function_call","id":"item_1","call_id":"same_id","name":"lookup"}}),
    );
    assert!(
        matches!(preview.as_slice(), [OutputEvent::ToolInputStart { id, .. }] if id == "same_id")
    );
    let error = decoder.push_chunk(sse(json!({"type":"response.completed","response":{"status":"completed","output":[
        {"type":"function_call","status":"completed","id":"item_1","call_id":"same_id","name":"lookup","arguments":"{}"},
        {"type":"function_call","status":"completed","id":"item_2","call_id":"same_id","name":"lookup","arguments":"{}"}
    ]}})).as_bytes());
    assert!(matches!(
        error,
        Err(CodecError::InvalidEvent(
            "ambiguous Responses tool call completion"
        ))
    ));
}

#[test]
fn messages_tool_input_streams_per_block_and_only_complete_calls_execute() {
    let mut decoder = StreamDecoder::new(TextProtocol::Messages);
    let b = push_sse(
        &mut decoder,
        json!({"type":"content_block_start","index":1,
        "content_block":{"type":"tool_use","id":"call_b","name":"lookup","input":{}}}),
    );
    let a = push_sse(
        &mut decoder,
        json!({"type":"content_block_start","index":0,
        "content_block":{"type":"tool_use","id":"call_a","name":"read","input":{}}}),
    );
    assert_eq!(
        b,
        vec![OutputEvent::ToolInputStart {
            id: "call_b".into(),
            name: "lookup".into()
        }]
    );
    assert_eq!(
        a,
        vec![OutputEvent::ToolInputStart {
            id: "call_a".into(),
            name: "read".into()
        }]
    );
    let a_delta = push_sse(
        &mut decoder,
        json!({"type":"content_block_delta","index":0,
        "delta":{"type":"input_json_delta","partial_json":"{\"a\":1}"}}),
    );
    let b_delta = push_sse(
        &mut decoder,
        json!({"type":"content_block_delta","index":1,
        "delta":{"type":"input_json_delta","partial_json":"{\"b\":2}"}}),
    );
    assert_eq!(
        a_delta,
        vec![OutputEvent::ToolInputDelta {
            id: "call_a".into(),
            text: "{\"a\":1}".into()
        }]
    );
    assert_eq!(
        b_delta,
        vec![OutputEvent::ToolInputDelta {
            id: "call_b".into(),
            text: "{\"b\":2}".into()
        }]
    );
    let a_done = push_sse(&mut decoder, json!({"type":"content_block_stop","index":0}));
    let b_done = push_sse(&mut decoder, json!({"type":"content_block_stop","index":1}));
    assert_eq!(
        a_done,
        vec![
            OutputEvent::ToolInputEnd {
                id: "call_a".into(),
                text: Some("{\"a\":1}".into())
            },
            OutputEvent::ToolCall {
                id: "call_a".into(),
                name: "read".into(),
                input: json!({"a":1})
            },
        ]
    );
    assert_eq!(
        b_done,
        vec![
            OutputEvent::ToolInputEnd {
                id: "call_b".into(),
                text: Some("{\"b\":2}".into())
            },
            OutputEvent::ToolCall {
                id: "call_b".into(),
                name: "lookup".into(),
                input: json!({"b":2})
            },
        ]
    );
    let _ = push_sse(
        &mut decoder,
        json!({"type":"message_delta","delta":{"stop_reason":"tool_use"}}),
    );
    let done = push_sse(&mut decoder, json!({"type":"message_stop"}));
    assert!(
        matches!(done.as_slice(), [OutputEvent::Finish { reason, .. }] if reason == "tool-calls")
    );
    assert!(decoder.finish().unwrap().is_empty());
}

#[test]
fn chat_sse_handles_split_utf8_reasoning_tools_and_late_usage() {
    let stream = concat!(
        ": keepalive\r\n\r\n",
        "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"想\",\"content\":\"好\",\"tool_calls\":[{\"index\":0,\"id\":\"c1\",\"function\":{\"name\":\"read\",\"arguments\":\"{\\\"path\\\":\"}}]}}]}\r\n\r\n",
        "data: {\"choices\":[{\"delta\":{\"content\":\"的\",\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"\\\"a\\\"}\"}}]},\"finish_reason\":\"tool_calls\"}]}\r\n\r\n",
        "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":3,\"prompt_tokens_details\":{\"cached_tokens\":4},\"completion_tokens_details\":{\"reasoning_tokens\":1}}}\r\n\r\n",
        "data: [DONE]\r\n\r\n"
    );
    let events = collect(TextProtocol::ChatCompletions, stream, 1);
    let mut collector = TurnCollector::default();
    for event in events {
        collector.push(event);
    }
    let output = collector.into_output();
    assert_eq!(output.parts.len(), 3);
    assert_eq!(
        output.parts[0],
        linden_protocol::OutputPart::Reasoning {
            id: "reasoning-0".into(),
            text: "想".into(),
            continuation: None
        }
    );
    assert_eq!(
        output.parts[1],
        linden_protocol::OutputPart::Text {
            id: "text-0".into(),
            text: "好的".into()
        }
    );
    assert_eq!(
        output.parts[2],
        linden_protocol::OutputPart::ToolCall {
            id: "c1".into(),
            name: "read".into(),
            input: json!({"path":"a"})
        }
    );
    assert_eq!(output.finish_reason.as_deref(), Some("tool-calls"));
    let usage = output.usage.unwrap();
    assert_eq!(usage.input_tokens, Some(10));
    assert_eq!(usage.non_cached_input_tokens, Some(6));
    assert_eq!(usage.reasoning_tokens, Some(1));
}

#[test]
fn responses_reconciles_completed_function_call_without_item_done() {
    let stream = concat!(
        r#"data: {"type":"response.output_item.added","item":{"type":"function_call","id":"","call_id":"call_1","name":"lookup"}}"#,
        "\n\n",
        r#"data: {"type":"response.function_call_arguments.delta","item_id":"","delta":"{\"query\":\"partial"}"#,
        "\n\n",
        r#"data: {"type":"response.completed","response":{"output":[{"type":"function_call","id":"","call_id":"call_1","name":"lookup","arguments":"{\"query\":\"complete\"}"}]}}"#,
        "\n\n",
    );
    let events = collect(TextProtocol::Responses, stream, 5);
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, OutputEvent::ToolCall { .. }))
            .count(),
        1
    );
    assert!(events.contains(&OutputEvent::ToolCall {
        id: "call_1".into(),
        name: "lookup".into(),
        input: json!({"query":"complete"}),
    }));
    assert!(events.contains(&OutputEvent::Finish {
        reason: "tool-calls".into(),
        usage: None,
    }));
}

#[test]
fn responses_completed_tool_recovery_matches_output_index_and_deduplicates_done() {
    let stream = concat!(
        r#"data: {"type":"response.output_item.added","output_index":1,"item":{"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup"}}"#,
        "\n\n",
        r#"data: {"type":"response.function_call_arguments.delta","output_index":1,"item_id":"","delta":"{\"query\":\"par"}"#,
        "\n\n",
        r#"data: {"type":"response.completed","response":{"status":"completed","output":[{"type":"message"},{"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup","arguments":"{\"query\":\"full\"}"}]}}"#,
        "\n\n",
    );
    let events = collect(TextProtocol::Responses, stream, 3);
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, OutputEvent::ToolCall { .. }))
            .count(),
        1
    );
    assert!(events.contains(&OutputEvent::ToolCall {
        id: "call_1".into(),
        name: "lookup".into(),
        input: json!({"query":"full"}),
    }));

    let done_and_completed = concat!(
        r#"data: {"type":"response.output_item.added","output_index":0,"item":{"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup"}}"#,
        "\n\n",
        r#"data: {"type":"response.output_item.done","output_index":0,"item":{"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup","arguments":"{\"query\":\"full\"}"}}"#,
        "\n\n",
        r#"data: {"type":"response.completed","response":{"status":"completed","output":[{"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup","arguments":"{\"query\":\"full\"}"}]}}"#,
        "\n\n",
    );
    let events = collect(TextProtocol::Responses, done_and_completed, 4);
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, OutputEvent::ToolCall { .. }))
            .count(),
        1
    );
    let mismatched_done = done_and_completed.replace(
        r#""output":[{"type":"function_call""#,
        r#""output":[{"type":"message"},{"type":"function_call""#,
    );
    let mut decoder = StreamDecoder::new(TextProtocol::Responses);
    assert!(matches!(
        decoder.push_chunk(mismatched_done.as_bytes()),
        Err(CodecError::InvalidEvent(
            "ambiguous Responses tool call completion"
        ))
    ));
}

#[test]
fn responses_completed_rejects_conflicts_with_already_emitted_tool() {
    let prefix = concat!(
        r#"data: {"type":"response.output_item.added","output_index":0,"item":{"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup"}}"#,
        "\n\n",
        r#"data: {"type":"response.output_item.done","output_index":0,"item":{"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup","arguments":"{\"query\":\"full\"}"}}"#,
        "\n\n",
    );
    for (name, arguments, expected) in [
        (
            "other",
            r#"{"query":"full"}"#,
            "conflicting Responses completed tool call",
        ),
        (
            "lookup",
            r#"{"query":"different"}"#,
            "conflicting Responses completed tool call",
        ),
        ("lookup", "{", "invalid final Responses tool arguments"),
    ] {
        let terminal = json!({
            "type": "response.completed",
            "response": {
                "status": "completed",
                "output": [{
                    "type": "function_call",
                    "id": "fc_1",
                    "call_id": "call_1",
                    "name": name,
                    "arguments": arguments,
                }]
            }
        });
        let stream = format!("{prefix}data: {terminal}\n\n");
        let mut decoder = StreamDecoder::new(TextProtocol::Responses);
        let error = decoder.push_chunk(stream.as_bytes()).unwrap_err();
        assert!(
            error.to_string().contains(expected),
            "{name}/{arguments}: {error:?}"
        );
    }
}

#[test]
fn responses_completed_tool_recovery_rejects_mismatch_or_incomplete_final() {
    let cases = [
        (
            "call_id",
            r#"{"type":"function_call","id":"fc_1","call_id":"other","name":"lookup","arguments":"{}"}"#,
            "unfinished",
        ),
        (
            "output_index",
            r#"{"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup","arguments":"{}"}"#,
            "unfinished",
        ),
        (
            "invalid_json",
            r#"{"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup","arguments":"{"}"#,
            "invalid final",
        ),
        (
            "empty_call_id",
            r#"{"type":"function_call","id":"fc_1","call_id":"","name":"lookup","arguments":"{}"}"#,
            "no ID",
        ),
        (
            "empty_name",
            r#"{"type":"function_call","id":"fc_1","call_id":"call_1","name":"","arguments":"{}"}"#,
            "no name",
        ),
        (
            "item_incomplete",
            r#"{"type":"function_call","id":"fc_1","call_id":"call_1","name":"lookup","arguments":"{}","status":"incomplete"}"#,
            "incomplete final",
        ),
    ];
    for (case, final_item, expected) in cases {
        let final_output = if case == "output_index" {
            format!(r#"{{"type":"message"}},{final_item}"#)
        } else {
            final_item.to_owned()
        };
        let stream = format!(
            "data: {{\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{{\"type\":\"function_call\",\"id\":\"fc_1\",\"call_id\":\"call_1\",\"name\":\"lookup\"}}}}\n\ndata: {{\"type\":\"response.completed\",\"response\":{{\"status\":\"completed\",\"output\":[{final_output}]}}}}\n\n"
        );
        let mut decoder = StreamDecoder::new(TextProtocol::Responses);
        let error = decoder.push_chunk(stream.as_bytes()).unwrap_err();
        assert!(error.to_string().contains(expected), "{case}: {error:?}");
    }
    for terminal in ["response.failed", "response.incomplete"] {
        let stream = format!(
            "data: {{\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{{\"type\":\"function_call\",\"id\":\"fc_1\",\"call_id\":\"call_1\",\"name\":\"lookup\"}}}}\n\ndata: {{\"type\":\"{terminal}\",\"response\":{{\"output\":[{{\"type\":\"function_call\",\"id\":\"fc_1\",\"call_id\":\"call_1\",\"name\":\"lookup\",\"arguments\":\"{{}}\"}}]}}}}\n\n"
        );
        let mut decoder = StreamDecoder::new(TextProtocol::Responses);
        assert!(matches!(
            decoder.push_chunk(stream.as_bytes()),
            Err(CodecError::InvalidEvent("unfinished Responses tool call"))
        ));
    }
}

#[test]
fn responses_sse_handles_text_reasoning_tool_and_completed_usage() {
    let stream = concat!(
        "event: response.reasoning_summary_text.delta\n",
        "data: {\"type\":\"response.reasoning_summary_text.delta\",\"item_id\":\"r1\",\"delta\":\"plan\"}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"reasoning\",\"id\":\"r1\",\"summary\":[{\"type\":\"summary_text\",\"text\":\"plan\"}],\"encrypted_content\":\"fake-encrypted\"}}\n\n",
        "data: {\"type\":\"response.output_text.delta\",\"item_id\":\"m1\",\"delta\":\"hello\"}\n\n",
        "data: {\"type\":\"response.output_text.done\",\"item_id\":\"m1\",\"text\":\"hello!\"}\n\n",
        "data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\",\"id\":\"fc_1\",\"call_id\":\"c1\",\"name\":\"read\"}}\n\n",
        "data: {\"type\":\"response.function_call_arguments.delta\",\"item_id\":\"fc_1\",\"delta\":\"{\\\"path\\\":\\\"a\\\"}\"}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"function_call\",\"id\":\"fc_1\",\"call_id\":\"c1\",\"name\":\"read\",\"arguments\":\"{\\\"path\\\":\\\"a\\\"}\"}}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":8,\"output_tokens\":4,\"input_tokens_details\":{\"cached_tokens\":2}}}}\n\n"
    );
    let events = collect(TextProtocol::Responses, stream, 7);
    let mut collector = TurnCollector::default();
    for event in events {
        collector.push(event);
    }
    let output = collector.into_output();
    assert_eq!(
        output.parts[0],
        linden_protocol::OutputPart::Reasoning {
            id: "r1".into(),
            text: "plan".into(),
            continuation: Some(ReasoningContinuation::Responses {
                item: json!({
                    "type":"reasoning","id":"r1",
                    "summary":[{"type":"summary_text","text":"plan"}],
                    "encrypted_content":"fake-encrypted"
                })
            })
        }
    );
    assert_eq!(
        output.parts[1],
        linden_protocol::OutputPart::Text {
            id: "m1".into(),
            text: "hello!".into()
        }
    );
    assert_eq!(
        output.parts[2],
        linden_protocol::OutputPart::ToolCall {
            id: "c1".into(),
            name: "read".into(),
            input: json!({"path":"a"})
        }
    );
    assert_eq!(output.finish_reason.as_deref(), Some("tool-calls"));
    assert_eq!(output.usage.unwrap().non_cached_input_tokens, Some(6));
}

#[test]
fn messages_sse_merges_usage_and_streams_tool_arguments() {
    let stream = concat!(
        "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":4,\"cache_read_input_tokens\":2}}}\n\n",
        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"thinking\",\"thinking\":\"first \"}}\n\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"step\"}}\n\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"signature_delta\",\"signature\":\"fake-signature\"}}\n\n",
        "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
        "data: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"tool_use\",\"id\":\"c1\",\"name\":\"read\",\"input\":{}}}\n\n",
        "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"path\\\":\\\"a\\\"}\"}}\n\n",
        "data: {\"type\":\"content_block_stop\",\"index\":1}\n\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":3}}\n\n",
        "data: {\"type\":\"message_stop\"}\n\n"
    );
    let events = collect(TextProtocol::Messages, stream, 3);
    let mut collector = TurnCollector::default();
    for event in events {
        collector.push(event);
    }
    let output = collector.into_output();
    assert_eq!(
        output.parts[0],
        linden_protocol::OutputPart::Reasoning {
            id: "reasoning-0".into(),
            text: "first step".into(),
            continuation: Some(ReasoningContinuation::Messages {
                signature: "fake-signature".into()
            })
        }
    );
    assert_eq!(
        output.parts[1],
        linden_protocol::OutputPart::ToolCall {
            id: "c1".into(),
            name: "read".into(),
            input: json!({"path":"a"})
        }
    );
    assert_eq!(output.finish_reason.as_deref(), Some("tool-calls"));
    let usage = output.usage.unwrap();
    assert_eq!(usage.input_tokens, Some(6));
    assert_eq!(usage.output_tokens, Some(3));
}

#[test]
fn malformed_or_truncated_stream_fails_closed() {
    let mut decoder = StreamDecoder::new(TextProtocol::ChatCompletions);
    decoder.push_chunk(b"data: {\"choices\":[]}\n\n").unwrap();
    assert!(matches!(
        decoder.finish(),
        Err(CodecError::IncompleteStream)
    ));
    let mut decoder = StreamDecoder::new(TextProtocol::Responses);
    assert!(matches!(
        decoder.push_chunk(b"data: nope\n\n"),
        Err(CodecError::InvalidJson)
    ));
}

#[test]
fn inline_pdf_and_chronological_system_updates_match_legacy_lowering() {
    let mut request = base();
    request.messages.push(Message {
        role: Role::System,
        content: vec![ContentPart::Text("Use <latest> & verify".into())],
    });
    request.messages.push(Message {
        role: Role::User,
        content: vec![ContentPart::Media(Media {
            kind: MediaKind::Document,
            mime_type: "application/pdf".into(),
            location: "data:application/pdf;base64,YWJj".into(),
            filename: Some("report.pdf".into()),
        })],
    });
    let chat = encode_request(TextProtocol::ChatCompletions, &request)
        .unwrap()
        .body;
    assert_eq!(
        chat["messages"][3]["content"][0],
        json!({"type":"file","file":{
            "filename":"report.pdf","file_data":"data:application/pdf;base64,YWJj"
        }})
    );
    assert_eq!(
        chat["messages"][2]["content"],
        "<system-update>\nUse &lt;latest&gt; &amp; verify\n</system-update>"
    );
    let messages = encode_request(TextProtocol::Messages, &request)
        .unwrap()
        .body;
    assert_eq!(
        messages["messages"][0]["content"][1]["text"],
        "<system-update>\nUse &lt;latest&gt; &amp; verify\n</system-update>"
    );
}

#[test]
fn responses_stop_sequences_are_explicitly_rejected() {
    let mut request = base();
    request.stop.push("END".into());
    assert!(matches!(
        encode_request(TextProtocol::Responses, &request),
        Err(CodecError::Unsupported { .. })
    ));
}

#[test]
fn responses_final_item_without_deltas_still_emits_visible_text() {
    let stream = concat!(
        "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"message\",\"id\":\"m1\",\"content\":[{\"type\":\"output_text\",\"text\":\"one\"},{\"type\":\"output_text\",\"text\":\"two\"}]}}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":1,\"output_tokens\":2}}}\n\n",
    );
    let events = collect(TextProtocol::Responses, stream, 11);
    let mut collector = TurnCollector::default();
    for event in events {
        collector.push(event);
    }
    let output = collector.into_output();
    assert_eq!(output.parts.len(), 2);
    assert_eq!(
        output.parts[0],
        linden_protocol::OutputPart::Text {
            id: "m1".into(),
            text: "one".into()
        }
    );
    assert_eq!(
        output.parts[1],
        linden_protocol::OutputPart::Text {
            id: "m1:1".into(),
            text: "two".into()
        }
    );
}

#[test]
fn responses_completed_recovers_final_message_blocks_without_item_done() {
    let stream = concat!(
        r#"data: {"type":"response.completed","response":{"status":"completed","output":[{"type":"message","id":"m1","status":"completed","content":[{"type":"output_text","text":"one"},{"type":"output_text","text":"two"}]},{"type":"message","id":"m2","status":"completed","content":[{"type":"refusal","refusal":"I cannot help"}]}],"usage":{"input_tokens":1,"output_tokens":3}}}"#,
        "\n\n",
    );
    let events = collect(TextProtocol::Responses, stream, 13);
    let mut collector = TurnCollector::default();
    for event in events {
        collector.push(event);
    }
    let output = collector.into_output();
    assert_eq!(
        output.parts,
        vec![
            linden_protocol::OutputPart::Text {
                id: "m1".into(),
                text: "one".into(),
            },
            linden_protocol::OutputPart::Text {
                id: "m1:1".into(),
                text: "two".into(),
            },
            linden_protocol::OutputPart::Text {
                id: "m2".into(),
                text: "I cannot help".into(),
            },
        ]
    );
    assert_eq!(output.finish_reason.as_deref(), Some("stop"));
    assert_eq!(output.usage.unwrap().output_tokens, Some(3));
}

#[test]
fn responses_rejects_late_delta_after_text_or_refusal_done() {
    for (done, delta) in [
        (
            json!({"type":"response.output_text.done","item_id":"m1",
                "content_index":0,"text":"final"}),
            json!({"type":"response.output_text.delta","item_id":"m1",
                "content_index":0,"delta":"late"}),
        ),
        (
            json!({"type":"response.refusal.done","item_id":"m1",
                "content_index":0,"refusal":"final refusal"}),
            json!({"type":"response.refusal.delta","item_id":"m1",
                "content_index":0,"delta":"late"}),
        ),
    ] {
        let mut decoder = StreamDecoder::new(TextProtocol::Responses);
        let completed = decoder.push_chunk(sse(done).as_bytes()).unwrap();
        assert!(completed
            .iter()
            .any(|event| matches!(event, OutputEvent::TextEnd { .. })));
        assert!(matches!(
            decoder.push_chunk(sse(delta).as_bytes()),
            Err(CodecError::InvalidEvent(
                "Responses text delta after completed content"
            ))
        ));
    }
}

#[test]
fn responses_completed_uses_final_text_to_close_unfinished_delta_without_duplicate() {
    let stream = concat!(
        r#"data: {"type":"response.output_text.delta","item_id":"m1","content_index":0,"delta":"hel"}"#,
        "\n\n",
        r#"data: {"type":"response.completed","response":{"status":"completed","output":[{"type":"message","id":"m1","status":"completed","content":[{"type":"output_text","text":"hello"}]}]}}"#,
        "\n\n",
    );
    let events = collect(TextProtocol::Responses, stream, 7);
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, OutputEvent::TextStart { .. }))
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, OutputEvent::TextEnd { .. }))
            .count(),
        1
    );
    let mut collector = TurnCollector::default();
    for event in events {
        collector.push(event);
    }
    assert_eq!(
        collector.into_output().parts,
        vec![linden_protocol::OutputPart::Text {
            id: "m1:0".into(),
            text: "hello".into(),
        }]
    );
}

#[test]
fn responses_completed_does_not_repeat_already_finished_message() {
    let stream = concat!(
        r#"data: {"type":"response.output_item.done","item":{"type":"message","id":"m1","content":[{"type":"output_text","text":"answer"}]}}"#,
        "\n\n",
        r#"data: {"type":"response.completed","response":{"status":"completed","output":[{"type":"message","id":"m1","status":"completed","content":[{"type":"output_text","text":"answer"}]}]}}"#,
        "\n\n",
    );
    let events = collect(TextProtocol::Responses, stream, 11);
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, OutputEvent::TextStart { .. }))
            .count(),
        1
    );
    let mut collector = TurnCollector::default();
    for event in events {
        collector.push(event);
    }
    assert_eq!(
        collector.into_output().parts,
        vec![linden_protocol::OutputPart::Text {
            id: "m1".into(),
            text: "answer".into(),
        }]
    );
}

#[test]
fn responses_failed_or_incomplete_does_not_promote_final_message() {
    for terminal in ["response.failed", "response.incomplete"] {
        let stream = format!(
            "data: {{\"type\":\"{terminal}\",\"response\":{{\"output\":[{{\"type\":\"message\",\"id\":\"m1\",\"content\":[{{\"type\":\"output_text\",\"text\":\"not complete\"}}]}}]}}}}\n\n"
        );
        let events = collect(TextProtocol::Responses, &stream, 9);
        let mut collector = TurnCollector::default();
        for event in events {
            collector.push(event);
        }
        assert!(collector.into_output().parts.is_empty(), "{terminal}");
    }
}

#[test]
fn responses_refusal_done_uses_final_text_and_deduplicates_item() {
    let stream = concat!(
        r#"data: {"type":"response.refusal.delta","item_id":"m1","content_index":0,"delta":"I ca"}"#,
        "\n\n",
        r#"data: {"type":"response.refusal.done","item_id":"m1","content_index":0,"refusal":"I cannot help"}"#,
        "\n\n",
        r#"data: {"type":"response.output_item.done","item":{"type":"message","id":"m1","content":[{"type":"refusal","refusal":"I cannot help"}]}}"#,
        "\n\n",
        r#"data: {"type":"response.completed","response":{"status":"completed"}}"#,
        "\n\n",
    );
    let events = collect(TextProtocol::Responses, stream, 7);
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(event, OutputEvent::TextStart { .. }))
            .count(),
        1
    );
    let mut collector = TurnCollector::default();
    for event in events {
        collector.push(event);
    }
    let output = collector.into_output();
    assert_eq!(
        output.parts,
        vec![linden_protocol::OutputPart::Text {
            id: "m1:0".into(),
            text: "I cannot help".into(),
        }]
    );
    assert_eq!(output.finish_reason.as_deref(), Some("stop"));
}

#[test]
fn responses_final_refusal_item_without_deltas_is_visible() {
    let stream = concat!(
        r#"data: {"type":"response.output_item.done","item":{"type":"message","id":"m1","content":[{"type":"refusal","refusal":"I cannot help"}]}}"#,
        "\n\n",
        r#"data: {"type":"response.completed","response":{"status":"completed"}}"#,
        "\n\n",
    );
    let events = collect(TextProtocol::Responses, stream, 5);
    let mut collector = TurnCollector::default();
    for event in events {
        collector.push(event);
    }
    let output = collector.into_output();
    assert_eq!(
        output.parts,
        vec![linden_protocol::OutputPart::Text {
            id: "m1".into(),
            text: "I cannot help".into(),
        }]
    );
    assert_eq!(output.finish_reason.as_deref(), Some("stop"));
}

#[test]
fn chat_provider_error_is_terminal_and_preserved() {
    let stream = "data: {\"error\":{\"message\":\"upstream rejected request\"}}\n\n";
    let events = collect(TextProtocol::ChatCompletions, stream, 4);
    assert!(
        matches!(&events[0], OutputEvent::ProviderError { message } if message == "upstream rejected request")
    );
    assert!(matches!(&events[1], OutputEvent::Finish { reason, .. } if reason == "error"));
}

#[test]
fn messages_untyped_error_envelope_is_terminal_and_preserved() {
    for (error, message) in [
        (
            json!({"type":"overloaded_error","message":"Overloaded"}),
            "overloaded_error: Overloaded",
        ),
        (json!("Gateway failed"), "Gateway failed"),
        (json!(42), "42"),
    ] {
        let stream = sse(json!({"error": error}));
        assert_eq!(
            collect(TextProtocol::Messages, &stream, 3),
            vec![
                OutputEvent::ProviderError {
                    message: message.into(),
                },
                OutputEvent::Finish {
                    reason: "error".into(),
                    usage: None,
                },
            ],
            "{stream}"
        );
    }
}

#[test]
fn messages_error_messages_match_old_provider_fixtures() {
    for (frame, message) in [
        (
            r#"{"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}"#,
            "overloaded_error: Overloaded",
        ),
        (
            r#"{"type":"error","error":{"type":"overloaded_error","message":""}}"#,
            "overloaded_error",
        ),
        (r#"{"type":"error"}"#, "Anthropic Messages stream error"),
    ] {
        let stream = format!("data: {frame}\n\n");
        assert_eq!(
            collect(TextProtocol::Messages, &stream, 4),
            vec![
                OutputEvent::ProviderError {
                    message: message.into(),
                },
                OutputEvent::Finish {
                    reason: "error".into(),
                    usage: None,
                },
            ],
            "{frame}"
        );
    }
}

#[test]
fn messages_untyped_keepalive_is_ignored() {
    let stream = concat!(
        "data: {}\n\n",
        r#"data: {"error":null}"#,
        "\n\n",
        r#"data: {"gateway":"keep-alive"}"#,
        "\n\n",
        r#"data: {"type":"message_start","message":{}}"#,
        "\n\n",
        r#"data: {"type":"message_delta","delta":{"stop_reason":"end_turn"}}"#,
        "\n\n",
        r#"data: {"type":"message_stop"}"#,
        "\n\n",
    );
    assert_eq!(
        collect(TextProtocol::Messages, stream, 4),
        vec![OutputEvent::Finish {
            reason: "stop".into(),
            usage: None,
        }]
    );
}

#[test]
fn responses_untyped_error_envelope_is_terminal_and_preserved() {
    for (error, message) in [
        (
            json!({"code":"server_error","message":"Internal error"}),
            "server_error: Internal error",
        ),
        (json!("Gateway failed"), "Gateway failed"),
        (json!(42), r#"{"error":42}"#),
    ] {
        let stream = sse(json!({"error": error}));
        assert_eq!(
            collect(TextProtocol::Responses, &stream, 3),
            vec![
                OutputEvent::ProviderError {
                    message: message.into(),
                },
                OutputEvent::Finish {
                    reason: "error".into(),
                    usage: None,
                },
            ],
            "{stream}"
        );
    }
}

#[test]
fn responses_error_messages_match_old_provider_fixtures() {
    for (frame, message) in [
        (
            r#"{"type":"error","code":"server_shutting_down","message":"Shutting down"}"#,
            "server_shutting_down: Shutting down",
        ),
        (
            r#"{"type":"error","error":{"code":429,"message":"slow down"}}"#,
            "429: slow down",
        ),
        (
            r#"{"type":"error","code":"outer","message":"Outer","error":{"code":"inner","message":"Inner"}}"#,
            "outer: Outer",
        ),
        (
            r#"{"type":"error","code":"outer","error":{"code":"inner","message":"Inner"}}"#,
            "outer: Inner",
        ),
        (
            r#"{"type":"error","code":"internal_error","message":""}"#,
            "internal_error",
        ),
        (
            r#"{"type":"response.failed","response":{"id":"resp_failed_1","error":{"code":"server_error","message":"Upstream model unavailable"}}}"#,
            "server_error: Upstream model unavailable",
        ),
        (
            r#"{"type":"response.failed","response":{"id":"resp_failed","error":"Gateway failed"}}"#,
            "Gateway failed",
        ),
        (
            r#"{ "type":"error", "error":42 }"#,
            r#"{ "type":"error", "error":42 }"#,
        ),
    ] {
        let stream = format!("data: {frame}\n\n");
        assert_eq!(
            collect(TextProtocol::Responses, &stream, 4),
            vec![
                OutputEvent::ProviderError {
                    message: message.into(),
                },
                OutputEvent::Finish {
                    reason: "error".into(),
                    usage: None,
                },
            ],
            "{frame}"
        );
    }
}

#[test]
fn responses_untyped_keepalive_is_ignored() {
    let stream = concat!(
        "data: {}\n\n",
        r#"data: {"error":null}"#,
        "\n\n",
        r#"data: {"gateway":"keep-alive"}"#,
        "\n\n",
        r#"data: {"type":"response.completed","response":{"status":"completed"}}"#,
        "\n\n",
    );
    assert_eq!(
        collect(TextProtocol::Responses, stream, 4),
        vec![OutputEvent::Finish {
            reason: "stop".into(),
            usage: None,
        }]
    );
}

#[test]
fn responses_error_events_are_terminal_and_preserved() {
    for kind in ["error", "response.error"] {
        let frame = format!(
            "event: {kind}\ndata: {{\"type\":\"{kind}\",\"error\":{{\"message\":\"synthetic provider failure\"}}}}\n\n"
        );
        assert_eq!(
            collect(TextProtocol::Responses, &frame, 3),
            vec![
                OutputEvent::ProviderError {
                    message: "synthetic provider failure".into(),
                },
                OutputEvent::Finish {
                    reason: "error".into(),
                    usage: None,
                },
            ],
            "{kind}"
        );
    }
}

#[test]
fn responses_reasoning_replays_completed_item_not_partial_added_item() {
    let completed = json!({
        "type":"reasoning",
        "id":"rs_1",
        "summary":[{"type":"summary_text","text":"visible summary"}],
        "encrypted_content":"complete-fixture",
        "status":"completed"
    });
    let stream = concat!(
        r#"data: {"type":"response.output_item.added","item":{"type":"reasoning","id":"rs_1","encrypted_content":"partial-fixture"}}"#,
        "\n\n",
        r#"data: {"type":"response.reasoning_summary_text.delta","item_id":"rs_1","delta":"visible summary"}"#,
        "\n\n",
        r#"data: {"type":"response.output_item.done","item":{"type":"reasoning","id":"rs_1","summary":[{"type":"summary_text","text":"visible summary"}],"encrypted_content":"complete-fixture","status":"completed"}}"#,
        "\n\n",
        r#"data: {"type":"response.output_item.done","item":{"type":"function_call","id":"fc_1","call_id":"call_1","name":"read","arguments":"{}"}}"#,
        "\n\n",
        r#"data: {"type":"response.completed","response":{}}"#,
        "\n\n",
    );
    let mut collector = TurnCollector::default();
    for event in collect(TextProtocol::Responses, stream, 5) {
        collector.push(event);
    }
    let output = collector.into_output();
    assert_eq!(
        output.parts[0],
        linden_protocol::OutputPart::Reasoning {
            id: "rs_1".into(),
            text: "visible summary".into(),
            continuation: Some(ReasoningContinuation::Responses {
                item: completed.clone(),
            }),
        }
    );
    let mut request = base();
    request.messages.push(Message {
        role: Role::Assistant,
        content: output
            .parts
            .into_iter()
            .map(|part| match part {
                linden_protocol::OutputPart::Reasoning {
                    text, continuation, ..
                } => ContentPart::Reasoning { text, continuation },
                linden_protocol::OutputPart::ToolCall { id, name, input } => {
                    ContentPart::ToolCall { id, name, input }
                }
                other => panic!("unexpected output part: {other:?}"),
            })
            .collect(),
    });
    request.messages.push(Message {
        role: Role::Tool,
        content: vec![ContentPart::ToolResult {
            id: "call_1".into(),
            name: "read".into(),
            result: ToolResult::Text("fixture".into()),
            is_error: false,
        }],
    });
    let encoded = encode_request(TextProtocol::Responses, &request).unwrap();
    assert_eq!(encoded.body["include"][0], "reasoning.encrypted_content");
    assert_eq!(encoded.body["input"][1], completed);
    assert_eq!(encoded.body["input"][2]["type"], "function_call");
    assert_eq!(encoded.body["input"][3]["type"], "function_call_output");
    assert_ne!(
        encoded.body["input"][1]["encrypted_content"],
        "partial-fixture"
    );
}

#[test]
fn missing_responses_completion_or_claude_signature_fails_closed() {
    let missing_done = concat!(
        r#"data: {"type":"response.output_item.added","item":{"type":"reasoning","id":"rs_1"}}"#,
        "\n\n",
        r#"data: {"type":"response.completed","response":{}}"#,
        "\n\n",
    );
    let mut decoder = StreamDecoder::new(TextProtocol::Responses);
    assert!(matches!(
        decoder.push_chunk(missing_done.as_bytes()),
        Err(CodecError::InvalidEvent(
            "unfinished Responses reasoning item"
        ))
    ));
    let unseen_in_completed_response = concat!(
        r#"data: {"type":"response.completed","response":{"output":[{"type":"reasoning","id":"rs_1","encrypted_content":"complete-fixture"}]}}"#,
        "\n\n",
    );
    let mut decoder = StreamDecoder::new(TextProtocol::Responses);
    assert!(matches!(
        decoder.push_chunk(unseen_in_completed_response.as_bytes()),
        Err(CodecError::InvalidEvent(
            "unfinished Responses reasoning item"
        ))
    ));
    let no_ciphertext = concat!(
        r#"data: {"type":"response.output_item.done","item":{"type":"reasoning","id":"rs_1","summary":[]}}"#,
        "\n\n",
        r#"data: {"type":"response.completed","response":{}}"#,
        "\n\n",
    );
    let mut decoder = StreamDecoder::new(TextProtocol::Responses);
    assert!(matches!(
        decoder.push_chunk(no_ciphertext.as_bytes()),
        Err(CodecError::InvalidEvent(
            "Responses reasoning item lacks completed encrypted_content"
        ))
    ));
    let missing_signature = concat!(
        r#"data: {"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":"private"}}"#,
        "\n\n",
        r#"data: {"type":"content_block_stop","index":0}"#,
        "\n\n",
        r#"data: {"type":"message_stop"}"#,
        "\n\n",
    );
    let mut decoder = StreamDecoder::new(TextProtocol::Messages);
    assert!(matches!(
        decoder.push_chunk(missing_signature.as_bytes()),
        Err(CodecError::InvalidEvent(
            "Messages thinking lacks signature"
        ))
    ));
}

#[test]
fn claude_signature_and_redacted_thinking_round_trip_without_cross_protocol_reuse() {
    let stream = concat!(
        r#"data: {"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":"think","signature":""}}"#,
        "\n\n",
        r#"data: {"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"opaque-signature"}}"#,
        "\n\n",
        r#"data: {"type":"content_block_stop","index":0}"#,
        "\n\n",
        r#"data: {"type":"content_block_start","index":1,"content_block":{"type":"redacted_thinking","data":"opaque-redacted"}}"#,
        "\n\n",
        r#"data: {"type":"content_block_stop","index":1}"#,
        "\n\n",
        r#"data: {"type":"content_block_start","index":2,"content_block":{"type":"tool_use","id":"call_1","name":"read","input":{}}}"#,
        "\n\n",
        r#"data: {"type":"content_block_stop","index":2}"#,
        "\n\n",
        r#"data: {"type":"message_delta","delta":{"stop_reason":"tool_use"}}"#,
        "\n\n",
        r#"data: {"type":"message_stop"}"#,
        "\n\n",
    );
    let mut collector = TurnCollector::default();
    for event in collect(TextProtocol::Messages, stream, 4) {
        collector.push(event);
    }
    let output = collector.into_output();
    assert_eq!(
        output.parts[0],
        linden_protocol::OutputPart::Reasoning {
            id: "reasoning-0".into(),
            text: "think".into(),
            continuation: Some(ReasoningContinuation::Messages {
                signature: "opaque-signature".into(),
            }),
        }
    );
    assert_eq!(
        output.parts[1],
        linden_protocol::OutputPart::RedactedThinking {
            data: "opaque-redacted".into()
        }
    );
    let mut request = base();
    request.messages.push(Message {
        role: Role::Assistant,
        content: vec![
            ContentPart::Reasoning {
                text: "think".into(),
                continuation: Some(ReasoningContinuation::Messages {
                    signature: "opaque-signature".into(),
                }),
            },
            ContentPart::RedactedThinking {
                data: "opaque-redacted".into(),
            },
            ContentPart::ToolCall {
                id: "call_1".into(),
                name: "read".into(),
                input: json!({}),
            },
        ],
    });
    let messages = encode_request(TextProtocol::Messages, &request)
        .unwrap()
        .body;
    assert_eq!(
        messages["messages"][1]["content"][0]["signature"],
        "opaque-signature"
    );
    assert_eq!(
        messages["messages"][1]["content"][1],
        json!({"type":"redacted_thinking","data":"opaque-redacted"})
    );
    assert!(matches!(
        encode_request(TextProtocol::Responses, &request),
        Err(CodecError::Unsupported {
            protocol: TextProtocol::Responses,
            ..
        })
    ));
    assert!(matches!(
        encode_request(TextProtocol::ChatCompletions, &request),
        Err(CodecError::Unsupported {
            protocol: TextProtocol::ChatCompletions,
            ..
        })
    ));
    let mut responses_history = base();
    responses_history.messages.push(Message {
        role: Role::Assistant,
        content: vec![ContentPart::Reasoning {
            text: "summary".into(),
            continuation: Some(ReasoningContinuation::Responses {
                item: json!({
                    "type":"reasoning","id":"rs_1",
                    "encrypted_content":"fixture"
                }),
            }),
        }],
    });
    assert!(matches!(
        encode_request(TextProtocol::Messages, &responses_history),
        Err(CodecError::Unsupported {
            protocol: TextProtocol::Messages,
            ..
        })
    ));
}

#[test]
fn tool_budget_measures_each_protocols_actual_wire_definitions() {
    let tools = vec![
        ToolDefinition {
            name: "service_query".into(),
            description: "Query an example service".into(),
            input_schema: json!({"type":"object","properties":{"query":{"type":"string"}}}),
        },
        ToolDefinition {
            name: "service_save".into(),
            description: "Save an example item".into(),
            input_schema: json!({"type":"object","properties":{"value":{"type":"number"}}}),
        },
    ];
    let mut sizes = Vec::new();
    for protocol in [
        TextProtocol::ChatCompletions,
        TextProtocol::Responses,
        TextProtocol::Messages,
    ] {
        let estimate = estimate_tool_wire(protocol, &tools).unwrap();
        let mut request = TurnRequest::new("fixture-model");
        request.tools = tools.clone();
        let encoded = encode_request(protocol, &request).unwrap();
        let wire_tools = encoded.body["tools"].as_array().unwrap();
        assert_eq!(wire_tools.len(), tools.len());
        assert_eq!(
            estimate.serialized_bytes,
            encoded.body["tools"].to_string().len()
        );
        assert_eq!(
            estimate.estimated_tokens,
            estimate.serialized_bytes.div_ceil(3)
        );
        assert!(estimate.serialized_bytes > 0);
        sizes.push(estimate.serialized_bytes);
    }
    // Chat and Responses wrap each tool as a function; Messages uses its own
    // input_schema field. One generic catalogue JSON cannot equal every wire.
    assert_ne!(sizes[0], sizes[1]);
    assert_ne!(sizes[0], sizes[2]);
    assert_ne!(sizes[1], sizes[2]);
    for protocol in [
        TextProtocol::ChatCompletions,
        TextProtocol::Responses,
        TextProtocol::Messages,
    ] {
        assert_eq!(
            estimate_tool_wire(protocol, &[]).unwrap().serialized_bytes,
            0
        );
        assert_eq!(
            estimate_tool_wire(protocol, &[]).unwrap().estimated_tokens,
            0
        );
    }
}

#[test]
fn distinct_tool_ids_remain_distinct_and_paired_across_protocols() {
    let ids = ["call.1", "call_1", "call_1_1"];
    let mut request = TurnRequest::new("fixture-model");
    request.messages.push(Message {
        role: Role::Assistant,
        content: ids
            .iter()
            .map(|id| ContentPart::ToolCall {
                id: (*id).into(),
                name: "lookup".into(),
                input: json!({"id":id}),
            })
            .collect(),
    });
    request.messages.push(Message {
        role: Role::Tool,
        content: ids
            .iter()
            .map(|id| ContentPart::ToolResult {
                id: (*id).into(),
                name: "lookup".into(),
                result: ToolResult::Text((*id).into()),
                is_error: false,
            })
            .collect(),
    });

    for protocol in [
        TextProtocol::ChatCompletions,
        TextProtocol::Responses,
        TextProtocol::Messages,
    ] {
        let body = encode_request(protocol, &request).unwrap().body;
        let (calls, results): (Vec<_>, Vec<_>) = (0..ids.len())
            .map(|index| match protocol {
                TextProtocol::ChatCompletions => (
                    body["messages"][0]["tool_calls"][index]["id"]
                        .as_str()
                        .unwrap()
                        .to_owned(),
                    body["messages"][index + 1]["tool_call_id"]
                        .as_str()
                        .unwrap()
                        .to_owned(),
                ),
                TextProtocol::Responses => (
                    body["input"][index]["call_id"].as_str().unwrap().to_owned(),
                    body["input"][index + ids.len()]["call_id"]
                        .as_str()
                        .unwrap()
                        .to_owned(),
                ),
                TextProtocol::Messages => (
                    body["messages"][0]["content"][index]["id"]
                        .as_str()
                        .unwrap()
                        .to_owned(),
                    body["messages"][1]["content"][index]["tool_use_id"]
                        .as_str()
                        .unwrap()
                        .to_owned(),
                ),
            })
            .unzip();
        assert_eq!(calls, results, "{protocol:?}: {body}");
        assert_eq!(calls.len(), 3);
        assert_ne!(calls[0], calls[1], "{protocol:?}: {body}");
        assert_ne!(calls[0], calls[2], "{protocol:?}: {body}");
        assert_ne!(calls[1], calls[2], "{protocol:?}: {body}");
        if protocol == TextProtocol::Messages {
            assert_eq!(calls[1], "call_1");
            assert_eq!(calls[2], "call_1_1");
        }
    }
}

fn optioned_request() -> TurnRequest {
    let mut request = base();
    request.tools.push(ToolDefinition {
        name: "lookup".into(),
        description: "Look up a test item".into(),
        input_schema: json!({"type":"object","properties":{}}),
    });
    request.tool_choice = Some(ToolChoice::Named("lookup".into()));
    request.temperature = Some(0.4);
    request.top_p = Some(0.8);
    request.stop = vec!["END".into()];
    request
}

#[test]
fn chat_encodes_explicit_generation_options() {
    let body = encode_request(TextProtocol::ChatCompletions, &optioned_request())
        .unwrap()
        .body;
    assert_eq!(body["temperature"], 0.4);
    assert_eq!(body["top_p"], 0.8);
    assert_eq!(body["stop"], json!(["END"]));
    assert_eq!(body["tool_choice"]["function"]["name"], "lookup");
}

#[test]
fn responses_encodes_supported_generation_options() {
    let mut request = optioned_request();
    request.stop.clear();
    let body = encode_request(TextProtocol::Responses, &request)
        .unwrap()
        .body;
    assert_eq!(body["temperature"], 0.4);
    assert_eq!(body["top_p"], 0.8);
    assert_eq!(body["tool_choice"]["name"], "lookup");
    assert!(body.get("stop").is_none());
}

#[test]
fn messages_encodes_explicit_generation_options() {
    let body = encode_request(TextProtocol::Messages, &optioned_request())
        .unwrap()
        .body;
    assert_eq!(body["temperature"], 0.4);
    assert_eq!(body["top_p"], 0.8);
    assert_eq!(body["stop_sequences"], json!(["END"]));
    assert_eq!(body["tool_choice"]["name"], "lookup");
}

#[test]
fn explicit_tool_choice_without_a_matching_tool_is_rejected_for_all_protocols() {
    for protocol in [
        TextProtocol::ChatCompletions,
        TextProtocol::Responses,
        TextProtocol::Messages,
    ] {
        let mut request = base();
        request.tool_choice = Some(ToolChoice::Auto);
        assert!(matches!(
            encode_request(protocol, &request),
            Err(CodecError::InvalidRequest("tool choice requires tools"))
        ));

        request.tools.push(ToolDefinition {
            name: "lookup".into(),
            description: "Look up a test item".into(),
            input_schema: json!({"type":"object"}),
        });
        request.tool_choice = Some(ToolChoice::Named("missing".into()));
        assert!(matches!(
            encode_request(protocol, &request),
            Err(CodecError::InvalidRequest(
                "named tool choice is not in the tool catalog"
            ))
        ));
    }
}

#[test]
fn readable_reasoning_uses_each_protocols_own_field() {
    let mut request = base();
    for protocol in [TextProtocol::Responses, TextProtocol::Messages] {
        let body = encode_request(protocol, &request).unwrap().body;
        assert!(body.get("reasoning").is_none() && body.get("thinking").is_none());
    }

    request.readable_reasoning = true;
    let responses = encode_request(TextProtocol::Responses, &request)
        .unwrap()
        .body;
    assert_eq!(responses["reasoning"], json!({"summary":"auto"}));
    assert_eq!(responses["include"], json!(["reasoning.encrypted_content"]));
    let messages = encode_request(TextProtocol::Messages, &request)
        .unwrap()
        .body;
    assert_eq!(
        messages["thinking"],
        json!({"type":"adaptive","display":"summarized"})
    );
    // Chat Completions providers stream reasoning without being asked.
    let chat = encode_request(TextProtocol::ChatCompletions, &request)
        .unwrap()
        .body;
    assert!(chat.get("reasoning").is_none() && chat.get("thinking").is_none());

    // An effort level joins the readable-thinking request instead of replacing it.
    request.reasoning_params = json!({"output_config": {"effort": "high"}})
        .as_object()
        .unwrap()
        .clone();
    let messages = encode_request(TextProtocol::Messages, &request)
        .unwrap()
        .body;
    assert_eq!(
        messages["thinking"],
        json!({"type":"adaptive","display":"summarized"})
    );
    assert_eq!(messages["output_config"], json!({"effort":"high"}));
}

#[test]
fn messages_pause_turn_preserves_hosted_blocks_for_continuation() {
    let stream = [
        sse(json!({"type":"content_block_start","index":0,"content_block":{
            "type":"server_tool_use","id":"srv_1","name":"web_search","input":{"query":"local fixture"}
        }})),
        sse(json!({"type":"content_block_stop","index":0})),
        sse(json!({"type":"content_block_start","index":1,"content_block":{
            "type":"web_search_tool_result","tool_use_id":"srv_1",
            "content":[{"type":"web_search_result","title":"Fixture"}]
        }})),
        sse(json!({"type":"content_block_stop","index":1})),
        sse(json!({"type":"message_delta","delta":{"stop_reason":"pause_turn"}})),
        sse(json!({"type":"message_stop"})),
    ].concat();
    let mut collector = TurnCollector::default();
    for event in collect(TextProtocol::Messages, &stream, 7) {
        collector.push(event);
    }
    let output = collector.into_output();
    assert_eq!(output.finish_reason.as_deref(), Some("pause"));
    assert_eq!(output.parts.len(), 2);
    assert!(
        matches!(&output.parts[0], linden_protocol::OutputPart::ProviderBlock {
        protocol: TextProtocol::Messages, block
    } if block["type"] == "server_tool_use" && block["id"] == "srv_1")
    );
    assert!(
        matches!(&output.parts[1], linden_protocol::OutputPart::ProviderBlock {
        protocol: TextProtocol::Messages, block
    } if block["type"] == "web_search_tool_result" && block["tool_use_id"] == "srv_1")
    );
    let mut request = base();
    request.messages.push(Message {
        role: Role::Assistant,
        content: output
            .parts
            .into_iter()
            .map(|part| match part {
                linden_protocol::OutputPart::ProviderBlock { protocol, block } => {
                    ContentPart::ProviderBlock { protocol, block }
                }
                _ => panic!("unexpected output part"),
            })
            .collect(),
    });
    let body = encode_request(TextProtocol::Messages, &request)
        .unwrap()
        .body;
    assert_eq!(body["messages"][1]["content"][0]["type"], "server_tool_use");
    assert_eq!(
        body["messages"][1]["content"][1]["type"],
        "web_search_tool_result"
    );
    assert!(matches!(
        encode_request(TextProtocol::Responses, &request),
        Err(CodecError::Unsupported { .. })
    ));
}

#[test]
fn messages_streamed_server_tool_input_is_replayed_as_complete_json() {
    let stream = [
        sse(
            json!({"type":"content_block_start","index":0,"content_block":{
                "type":"server_tool_use","id":"srv_2","name":"web_search","input":{}
            }}),
        ),
        sse(json!({"type":"content_block_delta","index":0,"delta":{
            "type":"input_json_delta","partial_json":"{\"query\":"
        }})),
        sse(json!({"type":"content_block_delta","index":0,"delta":{
            "type":"input_json_delta","partial_json":"\"fixture\"}"
        }})),
        sse(json!({"type":"content_block_stop","index":0})),
        sse(json!({"type":"message_delta","delta":{"stop_reason":"pause_turn"}})),
        sse(json!({"type":"message_stop"})),
    ]
    .concat();
    let mut collector = TurnCollector::default();
    for event in collect(TextProtocol::Messages, &stream, 3) {
        collector.push(event);
    }
    assert!(matches!(&collector.into_output().parts[0],
        linden_protocol::OutputPart::ProviderBlock { block, .. }
        if block["input"] == json!({"query":"fixture"})));
}

#[test]
fn messages_tool_use_rejects_non_json_delta_before_executable_call() {
    let mut decoder = StreamDecoder::new(TextProtocol::Messages);
    let start = sse(json!({
        "type":"content_block_start", "index":0,
        "content_block":{"type":"tool_use","id":"call_1","name":"read","input":{}}
    }));
    assert!(decoder.push_chunk(start.as_bytes()).is_ok());
    let incompatible = sse(json!({
        "type":"content_block_delta", "index":0,
        "delta":{"type":"text_delta","text":"{\"path\":\"secret.txt\"}"}
    }));
    match decoder.push_chunk(incompatible.as_bytes()) {
        Err(CodecError::InvalidEvent("unsupported Messages tool input delta")) => {}
        Ok(_) => {
            let stop = sse(json!({"type":"content_block_stop","index":0}));
            let events = decoder.push_chunk(stop.as_bytes()).unwrap();
            panic!("incompatible delta reached executable event: {events:?}");
        }
        Err(error) => panic!("unexpected error: {error}"),
    }
}

#[test]
fn messages_tool_use_rejects_missing_or_malformed_json_fragment() {
    for delta in [
        json!({"type":"input_json_delta"}),
        json!({"type":"input_json_delta","partial_json":42}),
    ] {
        let mut decoder = StreamDecoder::new(TextProtocol::Messages);
        let start = sse(json!({
            "type":"content_block_start", "index":0,
            "content_block":{"type":"tool_use","id":"call_1","name":"read","input":{}}
        }));
        decoder.push_chunk(start.as_bytes()).unwrap();
        let malformed = sse(json!({
            "type":"content_block_delta", "index":0, "delta":delta
        }));
        assert!(matches!(
            decoder.push_chunk(malformed.as_bytes()),
            Err(CodecError::InvalidEvent(
                "missing Messages tool input fragment"
            ))
        ));
    }
}

#[test]
fn messages_duplicate_open_block_rejects_stream_before_completion() {
    for first_block in [
        json!({"type":"text","text":"first"}),
        json!({"type":"tool_use","id":"call_1","name":"read","input":{}}),
    ] {
        let mut decoder = StreamDecoder::new(TextProtocol::Messages);
        let first = sse(json!({
            "type":"content_block_start","index":0,"content_block":first_block
        }));
        let first_events = decoder.push_chunk(first.as_bytes()).unwrap();
        assert!(!first_events.is_empty());
        let duplicate = sse(json!({
            "type":"content_block_start","index":0,
            "content_block":{"type":"text","text":"replacement"}
        }));
        assert!(matches!(
            decoder.push_chunk(duplicate.as_bytes()),
            Err(CodecError::InvalidEvent(
                "duplicate Messages content block start"
            ))
        ));
    }
}

#[test]
fn messages_unknown_or_invalid_hosted_block_fails_closed() {
    for block in [
        json!({"type":"unknown_provider_block","content":"lost"}),
        json!({"type":"server_tool_use","id":"srv_1","name":"web_search"}),
    ] {
        let mut decoder = StreamDecoder::new(TextProtocol::Messages);
        let start = sse(json!({"type":"content_block_start","index":0,"content_block":block}));
        let initial = decoder.push_chunk(start.as_bytes());
        let result = match initial {
            Err(error) => Err(error),
            Ok(_) => decoder
                .push_chunk(sse(json!({"type":"content_block_stop","index":0})).as_bytes())
                .map(|_| ()),
        };
        assert!(matches!(result, Err(CodecError::InvalidEvent(_))));
    }
}

#[test]
fn reasoning_level_fields_merge_into_each_protocol_body() {
    let mut request = base();
    request.readable_reasoning = true;
    request.reasoning_params = json!({"reasoning": {"effort": "high"}})
        .as_object()
        .unwrap()
        .clone();
    let body = encode_request(TextProtocol::Responses, &request)
        .unwrap()
        .body;
    // The level's effort joins the core's summary instead of replacing it.
    assert_eq!(
        body["reasoning"],
        json!({"summary": "auto", "effort": "high"})
    );

    let mut request = base();
    request.reasoning_params =
        json!({"thinking": {"type": "adaptive"}, "output_config": {"effort": "max"}})
            .as_object()
            .unwrap()
            .clone();
    let body = encode_request(TextProtocol::Messages, &request)
        .unwrap()
        .body;
    assert_eq!(body["thinking"], json!({"type": "adaptive"}));
    assert_eq!(body["output_config"], json!({"effort": "max"}));

    // A level cannot reach fields the core owns.
    request.reasoning_params = json!({"model": "other"}).as_object().unwrap().clone();
    assert!(matches!(
        encode_request(TextProtocol::ChatCompletions, &request),
        Err(CodecError::InvalidRequest(_))
    ));
}

#[test]
fn catalog_refuses_reasoning_levels_that_reach_core_fields() {
    let entry = |levels: serde_json::Value| {
        json!({"data": [{"id": "m", "name": "M", "category": "text_generation", "provider": "p",
            "protocol": "chat_completions", "context_limit": 100, "output_limit": 10, "tools": true,
            "reasoning_levels": levels}]})
        .to_string()
    };
    assert!(linden_protocol::Catalog::from_gateway_json(
        entry(json!([{"id": "high", "params": {"reasoning_effort": "high"}}])).as_bytes()
    )
    .is_ok());
    for bad in [
        json!([{"id": "high", "params": {"messages": []}}]),
        json!([{"id": "default", "params": {"reasoning_effort": "low"}}]),
        json!([{"id": "high", "params": {}}]),
        json!([{"id": "high", "params": {"reasoning_effort": "high"}}, {"id": "high", "params": {"reasoning_effort": "low"}}]),
    ] {
        assert!(linden_protocol::Catalog::from_gateway_json(entry(bad).as_bytes()).is_err());
    }
    // Speed levels set only the speed fields; effort fields are not theirs.
    let speeds = |levels: serde_json::Value| {
        json!({"data": [{"id": "m", "name": "M", "category": "text_generation", "provider": "p",
            "protocol": "responses", "context_limit": 100, "output_limit": 10, "tools": true,
            "speed_levels": levels}]})
        .to_string()
    };
    assert!(linden_protocol::Catalog::from_gateway_json(
        speeds(json!([{"id": "fast", "params": {"service_tier": "fast"}}])).as_bytes()
    )
    .is_ok());
    assert!(linden_protocol::Catalog::from_gateway_json(
        speeds(json!([{"id": "fast", "params": {"reasoning_effort": "high"}}])).as_bytes()
    )
    .is_err());
}
