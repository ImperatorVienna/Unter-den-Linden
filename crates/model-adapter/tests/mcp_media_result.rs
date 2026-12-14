use axum::{body::Body, routing::post, Json, Router};
use base64::Engine as _;
use linden_executor::{
    Cancellation, Executor, MessageIds, ModelClient, ModelContext, ModelFailure, NeverCancel,
    ResolvedRequest, RunOptions, RunOutcome, ToolCall, ToolExecutor, ToolFailure, ToolOutcome,
};
use linden_model_adapter::{project_history, HttpModelAdapter, ModelSettings};
use linden_protocol::{ContentPart, MediaKind, OutputPart, TextProtocol, ToolResult, TurnOutput};
use linden_session_store::{AdmitInbox, CreateSession, Delivery, InboxKind, SessionStore};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use tempfile::TempDir;
use tokio::net::TcpListener;

// Existing decoded 1x1 PNG fixture, kept local and non-sensitive.
const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";
const JPEG: &str = "/9j/4AAQSkZJRgABAQAAAQABAAD/2wBDAP//////////////////////////////////////////////////////////////////////////////////////2wBDAf//////////////////////////////////////////////////////////////////////////////////////wAARCAABAAEDASIAAhEBAxEB/8QAFQABAQAAAAAAAAAAAAAAAAAAAAL/xAAUEAEAAAAAAAAAAAAAAAAAAAAA/8QAFQEBAQAAAAAAAAAAAAAAAAAAAQP/xAAUEQEAAAAAAAAAAAAAAAAAAAAA/9oADAMBAAIRAxEAPwCQAo//2Q==";
const GIF: &str = "R0lGODdhAQABAIEAAP8AAAAAAAAAAAAAACwAAAAAAQABAAAIBAABBAQAOw==";
const WEBP: &str =
    "UklGRjwAAABXRUJQVlA4IDAAAADQAQCdASoBAAEAAUAmJaACdLoB+AADsAD+8ut//NgVzXPv9//S4P0uD9Lg/9KQAAA=";
const SESSION: &str = "ses_mcp_media";

struct FirstModel;
impl ModelClient for FirstModel {
    fn step(
        &mut self,
        _context: ModelContext<'_>,
        _cancel: &dyn Cancellation,
    ) -> Result<TurnOutput, ModelFailure> {
        Ok(TurnOutput {
            parts: vec![OutputPart::ToolCall {
                id: "call_image".into(),
                name: "fixture_image".into(),
                input: json!({}),
            }],
            finish_reason: Some("tool-calls".into()),
            ..Default::default()
        })
    }
}

struct FakeMcp {
    result: Value,
}
impl ToolExecutor for FakeMcp {
    fn execute(
        &mut self,
        call: &ToolCall,
        _response: Option<&ResolvedRequest>,
        _cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        assert_eq!(call.name, "fixture_image");
        Ok(ToolOutcome::Complete(self.result.clone()))
    }
}

#[derive(Default)]
struct Ids(u32);
impl MessageIds for Ids {
    fn next_message_id(&mut self) -> String {
        self.0 += 1;
        format!("msg_mcp_media_{}", self.0)
    }
}

fn result() -> Value {
    json!({
        "content": [
            {"type":"text","text":"one pixel"},
            {"type":"image","data":PNG,"mimeType":"image/png"}
        ],
        "structuredContent": {"caption":"one pixel"},
        "isError": false
    })
}

fn response_stream(protocol: TextProtocol) -> &'static str {
    match protocol {
        TextProtocol::ChatCompletions => concat!(
            "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n",
            "data: [DONE]\n\n"
        ),
        TextProtocol::Responses => concat!(
            "data: {\"type\":\"response.output_text.done\",\"item_id\":\"m1\",\"text\":\"ok\"}\n\n",
            "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[{\"type\":\"message\",\"id\":\"m1\",\"status\":\"completed\",\"content\":[{\"type\":\"output_text\",\"text\":\"ok\"}]}]}}\n\n"
        ),
        TextProtocol::Messages => concat!(
            "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{}}\n\n",
            "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"ok\"}}\n\n",
            "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
            "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n",
            "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
        ),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mcp_image_survives_executor_sqlite_and_next_model_request_in_each_protocol() {
    for protocol in [
        TextProtocol::ChatCompletions,
        TextProtocol::Responses,
        TextProtocol::Messages,
    ] {
        let seen = Arc::new(Mutex::new(Vec::<Value>::new()));
        let captured = seen.clone();
        let router = Router::new().route(
            protocol.gateway_path(),
            post(move |Json(body): Json<Value>| {
                let captured = captured.clone();
                async move {
                    captured.lock().unwrap().push(body);
                    (
                        [("content-type", "text/event-stream")],
                        Body::from(response_stream(protocol)),
                    )
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}/", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let history = tokio::task::spawn_blocking(move || {
            let temp = TempDir::new().unwrap();
            let path = temp.path().join("sessions.sqlite");
            let mut store = SessionStore::open(&path).unwrap();
            store
                .create_session(CreateSession {
                    id: SESSION.into(),
                    parent_id: None,
                    directory: Some(temp.path().to_string_lossy().into_owned()),
                    title: None,
                    permissions: None,
                    metadata: None,
                    now_ms: 1,
                })
                .unwrap();
            store
                .admit_inbox(AdmitInbox {
                    id: "msg_user_1".into(),
                    session_id: SESSION.into(),
                    kind: InboxKind::User,
                    payload: json!({"text":"show me an image"}),
                    delivery: Delivery::Queue,
                    now_ms: 2,
                })
                .unwrap();
            let mut ids = Ids::default();
            let first = Executor {
                store: &mut store,
                model: &mut FirstModel,
                tools: &mut FakeMcp { result: result() },
                ids: &mut ids,
            }
            .run(
                SESSION,
                RunOptions {
                    now_ms: 3,
                    max_steps: 1,
                },
                &NeverCancel,
            )
            .unwrap();
            assert_eq!(first, RunOutcome::StepLimit { steps: 1 });
            drop(store);
            let mut store = SessionStore::open(&path).unwrap();
            let mut model = HttpModelAdapter::new(
                &origin,
                "fixture-token",
                ModelSettings {
                    protocol,
                    model_id: "fixture-model".into(),
                    system: vec![],
                    tools: vec![],
                    max_output_tokens: Some(100),
                },
            )
            .unwrap();
            let second = Executor {
                store: &mut store,
                model: &mut model,
                tools: &mut FakeMcp { result: result() },
                ids: &mut ids,
            }
            .run(
                SESSION,
                RunOptions {
                    now_ms: 4,
                    max_steps: 2,
                },
                &NeverCancel,
            )
            .unwrap();
            assert_eq!(second, RunOutcome::Completed { steps: 1 });
            store.messages(SESSION).unwrap()
        })
        .await
        .unwrap();
        let tool = history
            .iter()
            .find(|message| message.kind == "tool")
            .unwrap();
        assert_eq!(tool.body["result"], result());
        let projected = project_history(&history).unwrap();
        let tool_part = projected
            .iter()
            .find_map(|message| match &message.content[..] {
                [ContentPart::ToolResult {
                    result, is_error, ..
                }] => Some((result, is_error)),
                _ => None,
            })
            .unwrap();
        assert!(!tool_part.1);
        let ToolResult::Content(parts) = tool_part.0 else {
            panic!("MCP result was flattened to text")
        };
        assert!(parts
            .iter()
            .any(|part| matches!(part, ContentPart::Media(media)
            if media.kind == MediaKind::Image && media.mime_type == "image/png"
            && media.location == format!("data:image/png;base64,{PNG}"))));
        assert!(parts
            .iter()
            .any(|part| matches!(part, ContentPart::Text(text)
            if text.contains("caption") && !text.contains(PNG))));
        let requests = seen.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let body = &requests[0];
        match protocol {
            TextProtocol::ChatCompletions => {
                let tool_index = body["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .position(|item| item["role"] == "tool")
                    .unwrap();
                assert!(body["messages"][tool_index]["content"]
                    .as_str()
                    .unwrap()
                    .contains("caption"));
                assert_eq!(
                    body["messages"][tool_index + 1]["content"][0]["image_url"]["url"],
                    format!("data:image/png;base64,{PNG}")
                );
            }
            TextProtocol::Responses => {
                let output = body["input"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|item| item["type"] == "function_call_output")
                    .unwrap();
                assert!(output["output"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|part| part["type"] == "input_image"
                        && part["image_url"] == format!("data:image/png;base64,{PNG}")));
            }
            TextProtocol::Messages => {
                let tool = body["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .flat_map(|message| message["content"].as_array().unwrap())
                    .find(|part| part["type"] == "tool_result")
                    .unwrap();
                assert!(tool["content"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|part| part["type"] == "image" && part["source"]["data"] == PNG));
            }
        }
    }
}

fn stored_mcp_tool(result: Value) -> Vec<linden_session_store::MessageRecord> {
    vec![
        linden_session_store::MessageRecord {
            id: "msg_assistant".into(),
            session_id: SESSION.into(),
            kind: "assistant".into(),
            body: json!({"executor":{"version":1},"parts":[
                {"type":"tool_call","id":"call_image","name":"fixture_image","input":{}}
            ]}),
            seq: 1,
            created_at_ms: 1,
        },
        linden_session_store::MessageRecord {
            id: "msg_tool".into(),
            session_id: SESSION.into(),
            kind: "tool".into(),
            body: json!({"executor":{"version":1},"tool_call_id":"call_image",
                "name":"fixture_image","result":result,"is_error":false}),
            seq: 2,
            created_at_ms: 2,
        },
    ]
}

#[test]
fn mcp_declared_error_and_structured_content_reach_model_without_textual_image_copy() {
    let mut mcp = result();
    mcp["isError"] = json!(true);
    let projected = project_history(&stored_mcp_tool(mcp)).unwrap();
    let ContentPart::ToolResult {
        result: ToolResult::Content(parts),
        is_error,
        ..
    } = &projected[1].content[0]
    else {
        panic!("MCP image result was not structured")
    };
    assert!(*is_error);
    assert!(parts
        .iter()
        .any(|part| matches!(part, ContentPart::Text(text)
        if text.contains("MCP tool reported an error"))));
    let textual = parts
        .iter()
        .filter_map(|part| match part {
            ContentPart::Text(text) => Some(text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(textual.contains("caption"));
    assert!(!textual.contains(PNG));
    for protocol in [
        TextProtocol::ChatCompletions,
        TextProtocol::Responses,
        TextProtocol::Messages,
    ] {
        let mut request = linden_protocol::TurnRequest::new("fixture-model");
        request.messages = projected.clone();
        let wire = linden_protocol::encode_request(protocol, &request)
            .unwrap()
            .body;
        if protocol == TextProtocol::Messages {
            assert!(wire["messages"]
                .as_array()
                .unwrap()
                .iter()
                .flat_map(|item| item["content"].as_array().unwrap())
                .any(|item| item["type"] == "tool_result" && item["is_error"] == true));
        } else {
            assert!(wire.to_string().contains("MCP tool reported an error"));
        }
    }
}

#[test]
fn malformed_or_oversized_mcp_image_fails_before_next_model_request() {
    let image = |mime: &str, data: &str| {
        json!({
            "content":[{"type":"image","mimeType":mime,"data":data}],"isError":false
        })
    };
    let cases = [
        image("image/png", "not base64"),
        image("image/png", "YQ=="),
        image("image/svg+xml", PNG),
        image("image/png", &format!("{PNG}\n")),
        image("image/png", &"A".repeat(8 * 1024 * 1024 + 1)),
        json!({"content":[{"type":"image","mimeType":"image/png","data":PNG},
            {"type":"resource","resource":{"blob":"A".repeat(128 * 1024)}}]}),
        json!({"content":[{"type":"image","mimeType":"image/png","data":PNG}],
            "structuredContent":{"blob":"A".repeat(128 * 1024)}}),
        json!({"content":[{"type":"image","mimeType":"image/png","data":PNG}],
            "isError":"true"}),
    ];
    for result in cases {
        assert!(project_history(&stored_mcp_tool(result)).is_err());
    }
}

#[test]
fn corrupt_complete_images_fail_projection_before_protocol_encoding() {
    let decode = |encoded| {
        base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .unwrap()
    };
    let mut png = decode(PNG);
    let idat = png.windows(4).position(|window| window == b"IDAT").unwrap();
    png[idat + 5] ^= 0x40;
    let mut trailing_png = decode(PNG);
    trailing_png.extend_from_slice(b"ignored trailing bytes");

    let mut jpeg = decode(JPEG);
    let sos = jpeg
        .windows(2)
        .position(|window| window == [0xff, 0xda])
        .unwrap();
    let segment_length = u16::from_be_bytes(jpeg[sos + 2..sos + 4].try_into().unwrap()) as usize;
    jpeg.truncate(sos + 2 + segment_length);
    jpeg.extend_from_slice(&[0xff, 0xd9]);

    let mut gif = decode(GIF);
    let frame = gif.iter().position(|byte| *byte == 0x2c).unwrap();
    gif[frame + 10] = 0;

    let mut webp = decode(WEBP);
    let start_code = webp
        .windows(3)
        .position(|window| window == [0x9d, 0x01, 0x2a])
        .unwrap();
    webp[start_code] = 0;

    let mut wide_jpeg = decode(JPEG);
    let frame = wide_jpeg
        .windows(2)
        .position(|window| window == [0xff, 0xc0])
        .unwrap();
    wide_jpeg[frame + 7..frame + 9].copy_from_slice(&8193_u16.to_be_bytes());

    let mut animated_gif = decode(GIF);
    let image = animated_gif.iter().position(|byte| *byte == 0x2c).unwrap();
    let second_frame = animated_gif[image..animated_gif.len() - 1].to_vec();
    animated_gif.pop();
    animated_gif.extend_from_slice(&second_frame);
    animated_gif.push(0x3b);

    for (name, mime, bytes) in [
        ("bad PNG IDAT", "image/png", png),
        ("PNG trailing bytes", "image/png", trailing_png),
        ("empty JPEG scan", "image/jpeg", jpeg),
        ("bad GIF LZW", "image/gif", gif),
        ("bad WebP frame", "image/webp", webp),
        ("oversized JPEG dimensions", "image/jpeg", wide_jpeg),
        ("animated GIF", "image/gif", animated_gif),
    ] {
        let raw = json!({"content":[{"type":"image","mimeType":mime,
            "data":base64::engine::general_purpose::STANDARD.encode(bytes)}],"isError":false});
        assert!(
            project_history(&stored_mcp_tool(raw)).is_err(),
            "{name} reached protocol encoding"
        );
    }
}

#[test]
fn valid_images_of_each_supported_format_remain_projectable() {
    for (mime, encoded) in [
        ("image/png", PNG),
        ("image/jpeg", JPEG),
        ("image/gif", GIF),
        ("image/webp", WEBP),
    ] {
        let raw = json!({"content":[{"type":"image","mimeType":mime,"data":encoded}],
            "isError":false});
        let projected = project_history(&stored_mcp_tool(raw)).unwrap();
        let ContentPart::ToolResult {
            result: ToolResult::Content(parts),
            ..
        } = &projected[1].content[0]
        else {
            panic!("{mime}: expected structured tool result")
        };
        assert!(parts.iter().any(|part| matches!(part, ContentPart::Media(media)
            if media.mime_type == mime && media.location == format!("data:{mime};base64,{encoded}"))));
    }
}

#[test]
fn mcp_image_with_null_structured_content_and_small_resource_link_is_retained() {
    let result = json!({"content":[
        {"type":"image","mimeType":"image/png","data":PNG},
        {"type":"resource_link","uri":"https://example.invalid/readme","name":"readme"}
    ],"structuredContent":null,"isError":false});
    let projected = project_history(&stored_mcp_tool(result)).unwrap();
    let ContentPart::ToolResult {
        result: ToolResult::Content(parts),
        ..
    } = &projected[1].content[0]
    else {
        panic!("MCP image result was not structured")
    };
    assert!(parts
        .iter()
        .any(|part| matches!(part, ContentPart::Text(text) if text.contains("resource_link"))));
    assert!(parts.iter().any(|part| matches!(part, ContentPart::Text(text) if text.contains("Structured MCP tool result: null"))));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oversized_or_opaque_text_only_mcp_results_stop_before_next_model_request() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let cases = [
        (
            "oversized text",
            json!({"content":[{"type":"text","text":"A".repeat(1024 * 1024 + 1)}],"isError":false}),
        ),
        (
            "oversized structured content",
            json!({"content":[{"type":"text","text":"short"}],
                "structuredContent":{"detail":"A".repeat(128 * 1024)},"isError":false}),
        ),
        (
            "opaque resource blob",
            json!({"content":[{"type":"resource","resource":{
                "uri":"mcp://fixture/blob","mimeType":"application/octet-stream",
                "blob":"YQ=="}}],"isError":false}),
        ),
        (
            "opaque audio data",
            json!({"content":[{"type":"audio","mimeType":"audio/wav",
                "data":"YQ=="}],"isError":false}),
        ),
        (
            "oversized legacy object without content",
            json!({"text":"A".repeat(1024 * 1024 + 1)}),
        ),
        (
            "oversized legacy string without content",
            json!("A".repeat(1024 * 1024 + 1)),
        ),
        ("corrupt PNG IDAT", {
            let mut bytes = base64::engine::general_purpose::STANDARD
                .decode(PNG)
                .unwrap();
            let idat = bytes
                .windows(4)
                .position(|window| window == b"IDAT")
                .unwrap();
            bytes[idat + 5] ^= 0x40;
            json!({"content":[{"type":"image","mimeType":"image/png",
                    "data":base64::engine::general_purpose::STANDARD.encode(bytes)}],
                    "isError":false})
        }),
    ];
    for protocol in [
        TextProtocol::ChatCompletions,
        TextProtocol::Responses,
        TextProtocol::Messages,
    ] {
        for (case_name, raw) in &cases {
            let seen = Arc::new(AtomicUsize::new(0));
            let captured = seen.clone();
            let router = Router::new().route(
                protocol.gateway_path(),
                post(move |Json(_body): Json<Value>| {
                    let captured = captured.clone();
                    async move {
                        captured.fetch_add(1, Ordering::SeqCst);
                        (
                            [("content-type", "text/event-stream")],
                            Body::from(response_stream(protocol)),
                        )
                    }
                }),
            );
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let origin = format!("http://{}/", listener.local_addr().unwrap());
            tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
            let raw = raw.clone();
            let outcome = tokio::task::spawn_blocking(move || {
                let temp = TempDir::new().unwrap();
                let path = temp.path().join("sessions.sqlite");
                let mut store = SessionStore::open(&path).unwrap();
                store
                    .create_session(CreateSession {
                        id: SESSION.into(),
                        parent_id: None,
                        directory: Some(temp.path().to_string_lossy().into_owned()),
                        title: None,
                        permissions: None,
                        metadata: None,
                        now_ms: 1,
                    })
                    .unwrap();
                store
                    .admit_inbox(AdmitInbox {
                        id: "msg_user_1".into(),
                        session_id: SESSION.into(),
                        kind: InboxKind::User,
                        payload: json!({"text":"read the MCP result"}),
                        delivery: Delivery::Queue,
                        now_ms: 2,
                    })
                    .unwrap();
                let mut ids = Ids::default();
                let first = Executor {
                    store: &mut store,
                    model: &mut FirstModel,
                    tools: &mut FakeMcp {
                        result: raw.clone(),
                    },
                    ids: &mut ids,
                }
                .run(
                    SESSION,
                    RunOptions {
                        now_ms: 3,
                        max_steps: 1,
                    },
                    &NeverCancel,
                )
                .unwrap();
                assert_eq!(first, RunOutcome::StepLimit { steps: 1 });
                drop(store);
                let mut store = SessionStore::open(&path).unwrap();
                let mut model = HttpModelAdapter::new(
                    &origin,
                    "fixture-token",
                    ModelSettings {
                        protocol,
                        model_id: "fixture-model".into(),
                        system: vec![],
                        tools: vec![],
                        max_output_tokens: Some(100),
                    },
                )
                .unwrap();
                let outcome = Executor {
                    store: &mut store,
                    model: &mut model,
                    tools: &mut FakeMcp {
                        result: raw.clone(),
                    },
                    ids: &mut ids,
                }
                .run(
                    SESSION,
                    RunOptions {
                        now_ms: 4,
                        max_steps: 2,
                    },
                    &NeverCancel,
                );
                assert_eq!(
                    store
                        .messages(SESSION)
                        .unwrap()
                        .iter()
                        .find(|message| message.kind == "tool")
                        .unwrap()
                        .body["result"],
                    raw
                );
                outcome
            })
            .await
            .unwrap();
            assert!(
                matches!(outcome, Err(linden_executor::RunError::Model(_))),
                "{protocol:?} {case_name}: expected projection failure before model request; got {outcome:?}"
            );
            assert_eq!(seen.load(Ordering::SeqCst), 0, "{protocol:?} {case_name}");
        }
    }
}

#[test]
fn small_text_only_mcp_json_and_declared_error_remain_compatible() {
    let raw = json!({
        "content":[{"type":"text","text":"a short result"}],
        "structuredContent":{"answer":42},
        "isError":true,
    });
    let projected = project_history(&stored_mcp_tool(raw.clone())).unwrap();
    let ContentPart::ToolResult {
        result: ToolResult::Text(text),
        is_error,
        ..
    } = &projected[1].content[0]
    else {
        panic!("small MCP text result changed shape")
    };
    assert_eq!(text, &raw.to_string());
    assert!(*is_error);
    for protocol in [
        TextProtocol::ChatCompletions,
        TextProtocol::Responses,
        TextProtocol::Messages,
    ] {
        let mut request = linden_protocol::TurnRequest::new("fixture-model");
        request.messages = projected.clone();
        let wire = linden_protocol::encode_request(protocol, &request)
            .unwrap()
            .body;
        assert!(wire.to_string().contains("a short result"));
        if protocol == TextProtocol::Messages {
            assert!(wire.to_string().contains("\"is_error\":true"));
        }
    }
}
