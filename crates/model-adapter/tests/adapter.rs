use axum::{body::Body, http::HeaderMap, routing::post, Json, Router};
use linden_executor::{Cancellation, ModelClient, ModelContext, ModelFailure, NeverCancel};
use linden_model_adapter::{project_history, HttpModelAdapter, ModelSettings, ProjectionError};
use linden_protocol::{ContentPart, MediaKind, OutputEvent, OutputPart, Role, TextProtocol};
use linden_session_store::{MessageRecord, SessionInfo};
use serde_json::{json, Value};
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::net::TcpListener;

fn record(kind: &str, body: Value, seq: i64) -> MessageRecord {
    MessageRecord {
        id: format!("msg_{seq}"),
        session_id: "ses_test".into(),
        kind: kind.into(),
        body,
        seq,
        created_at_ms: seq,
    }
}

fn session() -> SessionInfo {
    SessionInfo {
        mode: linden_session_store::SessionMode::Unclassified,
        id: "ses_test".into(),
        parent_id: None,
        directory: "/tmp/linden-test-project".into(),
        title: None,
        permissions: None,
        metadata: None,
        created_at_ms: 1,
        updated_at_ms: 1,
        staged_revert: false,
    }
}

fn settings() -> ModelSettings {
    ModelSettings {
        protocol: TextProtocol::ChatCompletions,
        model_id: "test-model".into(),
        system: vec!["Be useful".into()],
        tools: vec![],
        max_output_tokens: Some(100),
    }
}

async fn serve(router: Router) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    origin
}

#[test]
fn projects_executor_history_without_dropping_tool_results() {
    let history = vec![
        record("user", json!({"text":"hello"}), 1),
        record(
            "assistant",
            json!({"executor":{"version":1},"parts":[
                {"type":"reasoning","id":"r","text":"plan"},
                {"type":"text","id":"t","text":"reading"},
                {"type":"tool_call","id":"c1","name":"read","input":{"path":"a"}}
            ]}),
            2,
        ),
        record(
            "tool",
            json!({"executor":{"version":1},"tool_call_id":"c1","name":"read","result":{"ok":true},"is_error":false}),
            3,
        ),
    ];
    let messages = project_history(&history).unwrap();
    assert_eq!(messages.len(), 3);
    assert_eq!(messages[0].role, Role::User);
    assert!(
        matches!(&messages[1].content[2], ContentPart::ToolCall { id, name, .. } if id == "c1" && name == "read")
    );
    assert!(
        matches!(&messages[2].content[0], ContentPart::ToolResult { id, name, .. } if id == "c1" && name == "read")
    );
}

#[test]
fn unknown_or_media_history_is_rejected_explicitly() {
    let media = vec![record(
        "user",
        json!({"parts":[{"type":"image","data":"opaque"}]}),
        1,
    )];
    assert!(matches!(
        project_history(&media),
        Err(ProjectionError::UnsupportedPart { .. })
    ));
    let old_assistant = vec![record(
        "assistant",
        json!({"parts":[{"type":"text","text":"old"}]}),
        2,
    )];
    assert!(matches!(
        project_history(&old_assistant),
        Err(ProjectionError::InvalidBody { .. })
    ));
}

#[test]
fn versioned_user_media_parts_preserve_order_mime_and_location() {
    let image = "data:image/png;base64,YQ==";
    let video = "https://media.example/clip.mp4";
    let history = vec![record(
        "user",
        json!({
            "text":"Describe both",
            "executor":{"version":1},
            "parts":[
                {"type":"text","text":"Describe both"},
                {"type":"media","kind":"image","mime_type":"image/png","location":image,"filename":"still.png"},
                {"type":"media","kind":"video","mime_type":"video/mp4","location":video,"filename":null}
            ]
        }),
        1,
    )];
    let projected = project_history(&history).unwrap();
    assert_eq!(projected[0].content.len(), 3);
    assert_eq!(
        projected[0].content[0],
        ContentPart::Text("Describe both".into())
    );
    assert!(matches!(&projected[0].content[1], ContentPart::Media(media)
        if media.kind == MediaKind::Image && media.mime_type == "image/png"
        && media.location == image && media.filename.as_deref() == Some("still.png")));
    assert!(matches!(&projected[0].content[2], ContentPart::Media(media)
        if media.kind == MediaKind::Video && media.mime_type == "video/mp4"
        && media.location == video && media.filename.is_none()));
}

#[test]
fn imported_inline_files_remain_on_the_original_user_message() {
    let history = vec![
        record(
            "user",
            json!({"type":"user","text":"Describe\n\nUploaded file: still.png\n",
                "files":[{"data":"YQ==","mime":"image/png",
                    "source":{"type":"inline"},"name":"still.png"}]}),
            1,
        ),
        record(
            "assistant",
            json!({"type":"assistant",
            "time":{"created":2,"completed":2},"content":[{"type":"text","text":"A square"}]}),
            2,
        ),
        record("user", json!({"text":"FOLLOW_UP"}), 3),
    ];
    let messages = project_history(&history).unwrap();
    assert_eq!(messages.len(), 3);
    assert!(matches!(&messages[0].content[1], ContentPart::Media(media)
        if media.kind == MediaKind::Image && media.mime_type == "image/png"
        && media.location == "data:image/png;base64,YQ=="
        && media.filename.as_deref() == Some("still.png")));
    assert_eq!(
        messages[2].content,
        vec![ContentPart::Text("FOLLOW_UP".into())]
    );
}

#[test]
fn malformed_imported_inline_file_is_not_silently_dropped() {
    for file in [
        json!({"data":"not-base64!","mime":"image/png","source":{"type":"inline"},"name":"still.png"}),
        json!({"data":"YQ==","mime":"image/png","source":{"type":"file"},"name":"still.png"}),
        json!({"data":"YQ==","mime":"image/png","source":{"type":"inline"},"name":"still.png","url":"https://example.test"}),
    ] {
        let history = vec![record("user", json!({"text":"look","files":[file]}), 1)];
        assert!(project_history(&history).is_err());
    }
}

#[test]
fn malformed_or_unversioned_media_never_falls_back_to_plain_text() {
    let cases = [
        json!({"text":"look","parts":[{"type":"media","kind":"image","mime_type":"image/png","location":"https://example.test/a.png"}]}),
        json!({"text":"look","executor":{"version":1},"parts":[{"type":"text","text":"different"}]}),
        json!({"text":"look","executor":{"version":1},"parts":[{"type":"text","text":"look"},{"type":"media","kind":"image","mime_type":"video/mp4","location":"https://example.test/a.png"}]}),
        json!({"text":"look","executor":{"version":1},"parts":[{"type":"text","text":"look"},{"type":"media","kind":"image","mime_type":"image/png","location":"data:image/jpeg;base64,YQ=="}]}),
        json!({"text":"look","executor":{"version":1},"parts":[{"type":"text","text":"look"},{"type":"media","kind":"image","mime_type":"image/png","location":"/tmp/a.png"}]}),
        json!({"text":"look","executor":{"version":1},"parts":[{"type":"text","text":"look"},{"type":"media","kind":"image","mime_type":"image/png","location":"https://example.test/a.png","extra":"ignored?"}]}),
    ];
    for (index, body) in cases.into_iter().enumerate() {
        let projected = project_history(&[record("user", body, 1)]);
        assert!(projected.is_err(), "case {index} unexpectedly projected");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn model_step_reads_persisted_history_and_calls_mock_gateway() {
    let router = Router::new().route("/v1/chat/completions", post(|headers: HeaderMap, Json(body): Json<Value>| async move {
        assert_eq!(headers["authorization"], "Bearer fake-token");
        assert_eq!(body["model"], "test-model");
        assert_eq!(body["messages"][0]["role"], "system");
        assert_eq!(body["messages"][1]["content"], "hello");
        ([("content-type", "text/event-stream")], Body::from(concat!(
            "data: {\"choices\":[{\"delta\":{\"content\":\"world\"},\"finish_reason\":\"stop\"}]}\n\n",
            "data: [DONE]\n\n"
        )))
    }));
    let origin = serve(router).await;
    let output = tokio::task::spawn_blocking(move || {
        let mut model = HttpModelAdapter::new(&origin, "fake-token", settings()).unwrap();
        let history = vec![record("user", json!({"text":"hello"}), 1)];
        let session = session();
        model.step(
            ModelContext {
                session: &session,
                history: &history,
            },
            &NeverCancel,
        )
    })
    .await
    .unwrap()
    .unwrap();
    assert!(output
        .parts
        .iter()
        .any(|part| matches!(part, OutputPart::Text { text, .. } if text == "world")));
    assert_eq!(output.finish_reason.as_deref(), Some("stop"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn model_adapter_forwards_provisional_tool_input_without_executing_it() {
    let router = Router::new().route(
        "/v1/chat/completions",
        post(|| async {
            (
                [("content-type", "text/event-stream")],
                Body::from(concat!(
                    "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"function\":{\"name\":\"lookup\",\"arguments\":\"{\\\"query\\\":\"}}]}}]}\n\n",
                    "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"\\\"value\\\"}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n",
                    "data: [DONE]\n\n"
                )),
            )
        }),
    );
    let origin = serve(router).await;
    let events = Arc::new(Mutex::new(Vec::new()));
    let captured = events.clone();
    let output = tokio::task::spawn_blocking(move || {
        let mut model = HttpModelAdapter::new(&origin, "fake-token", settings())
            .unwrap()
            .on_event(move |event| captured.lock().unwrap().push(event));
        let history = vec![record("user", json!({"text":"hello"}), 1)];
        let session = session();
        model.step(
            ModelContext {
                session: &session,
                history: &history,
            },
            &NeverCancel,
        )
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        output.parts,
        vec![OutputPart::ToolCall {
            id: "call_1".into(),
            name: "lookup".into(),
            input: json!({"query":"value"}),
        }]
    );
    let events = events.lock().unwrap();
    assert!(
        matches!(&events[0], OutputEvent::ToolInputStart { id, name }
        if id == "call_1" && name == "lookup")
    );
    assert!(
        matches!(&events[1], OutputEvent::ToolInputDelta { id, text }
        if id == "call_1" && text == "{\"query\":")
    );
    assert!(
        matches!(&events[2], OutputEvent::ToolInputDelta { id, text }
        if id == "call_1" && text == "\"value\"}")
    );
    assert!(matches!(&events[3], OutputEvent::ToolInputEnd { id, text }
        if id == "call_1" && text.as_deref() == Some("{\"query\":\"value\"}")));
    assert!(matches!(&events[4], OutputEvent::ToolCall { id, .. } if id == "call_1"));
}

struct Flag(Arc<AtomicBool>);
impl Cancellation for Flag {
    fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn model_step_observes_executor_cancellation() {
    let router = Router::new().route(
        "/v1/chat/completions",
        post(|| async {
            tokio::time::sleep(Duration::from_secs(3)).await;
            ([("content-type", "text/event-stream")], "data: [DONE]\n\n")
        }),
    );
    let origin = serve(router).await;
    let flag = Arc::new(AtomicBool::new(false));
    let worker_flag = flag.clone();
    let handle = tokio::task::spawn_blocking(move || {
        let mut model = HttpModelAdapter::new(&origin, "fake-token", settings()).unwrap();
        let history = vec![record("user", json!({"text":"hello"}), 1)];
        let session = session();
        model.step(
            ModelContext {
                session: &session,
                history: &history,
            },
            &Flag(worker_flag),
        )
    });
    tokio::time::sleep(Duration::from_millis(80)).await;
    flag.store(true, Ordering::SeqCst);
    let result = tokio::time::timeout(Duration::from_secs(1), handle)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result, Err(ModelFailure::Cancelled));
}

struct NoTools;
impl linden_executor::ToolExecutor for NoTools {
    fn execute(
        &mut self,
        _call: &linden_executor::ToolCall,
        _response: Option<&linden_executor::ResolvedRequest>,
        _cancel: &dyn Cancellation,
    ) -> Result<linden_executor::ToolOutcome, linden_executor::ToolFailure> {
        panic!("a text-only model turn must not call a tool")
    }
}

#[derive(Default)]
struct Ids(u32);
impl linden_executor::MessageIds for Ids {
    fn next_message_id(&mut self) -> String {
        self.0 += 1;
        format!("msg_generated_{}", self.0)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn executor_persists_live_mock_gateway_turn() {
    use linden_executor::{Executor, RunOptions, RunOutcome};
    use linden_session_store::{AdmitInbox, CreateSession, Delivery, InboxKind, SessionStore};

    let router = Router::new().route("/v1/chat/completions", post(|Json(body): Json<Value>| async move {
        assert_eq!(body["messages"][1]["content"], "hello");
        ([("content-type", "text/event-stream")], Body::from(concat!(
            "data: {\"choices\":[{\"delta\":{\"content\":\"persisted\"},\"finish_reason\":\"stop\"}]}\n\n",
            "data: [DONE]\n\n"
        )))
    }));
    let origin = serve(router).await;
    let (outcome, history) = tokio::task::spawn_blocking(move || {
        let mut store = SessionStore::in_memory().unwrap();
        store
            .create_session(CreateSession {
                id: "ses_test".into(),
                parent_id: None,
                directory: Some("/tmp".into()),
                title: None,
                permissions: None,
                metadata: None,
                now_ms: 1,
            })
            .unwrap();
        store
            .admit_inbox(AdmitInbox {
                id: "msg_user_1".into(),
                session_id: "ses_test".into(),
                kind: InboxKind::User,
                payload: json!({"text":"hello"}),
                delivery: Delivery::Queue,
                now_ms: 2,
            })
            .unwrap();
        let mut model = HttpModelAdapter::new(&origin, "fake-token", settings()).unwrap();
        let mut tools = NoTools;
        let mut ids = Ids::default();
        let outcome = Executor {
            store: &mut store,
            model: &mut model,
            tools: &mut tools,
            ids: &mut ids,
        }
        .run(
            "ses_test",
            RunOptions {
                now_ms: 3,
                max_steps: 2,
            },
            &NeverCancel,
        )
        .unwrap();
        (outcome, store.messages("ses_test").unwrap())
    })
    .await
    .unwrap();
    assert!(matches!(outcome, RunOutcome::Completed { steps: 1 }));
    assert_eq!(history.len(), 2);
    assert_eq!(history[0].kind, "user");
    assert_eq!(history[1].kind, "assistant");
    assert_eq!(history[1].body["parts"][0]["text"], "persisted");
}

/// Reasoning without a proof the target protocol accepts is display-only: the
/// request leaves it out and keeps everything else, instead of failing the
/// step forever (docs/spec/model-protocol.zh-CN.md, "思考回传").
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_or_foreign_provider_continuation_is_left_out_of_the_request() {
    let cases = [
        (
            TextProtocol::Responses,
            json!({"type":"reasoning","id":"r1","text":"hidden-plain"}),
        ),
        (
            TextProtocol::Messages,
            json!({"type":"reasoning","id":"r1","text":"hidden-plain"}),
        ),
        (
            TextProtocol::Responses,
            json!({"type":"reasoning","id":"r1","text":"hidden-signed","continuation":{
                "protocol":"messages","signature":"hidden-signature"
            }}),
        ),
        (
            TextProtocol::Messages,
            json!({"type":"reasoning","id":"r1","text":"hidden-summary","continuation":{
                "protocol":"responses","item":{
                    "type":"reasoning","id":"rs_1","encrypted_content":"hidden-item"
                }
            }}),
        ),
        (
            TextProtocol::Messages,
            json!({"type":"reasoning","id":"r1","text":"hidden-empty","continuation":{
                "protocol":"messages","signature":""
            }}),
        ),
        (
            TextProtocol::ChatCompletions,
            json!({"type":"redacted_thinking","data":"hidden-redacted"}),
        ),
    ];
    for (protocol, reasoning) in cases {
        let sent = Arc::new(Mutex::new(Vec::<Value>::new()));
        let router = Router::new().route(
            protocol.gateway_path(),
            post({
                let sent = sent.clone();
                move |Json(body): Json<Value>| async move {
                    sent.lock().unwrap().push(body);
                    (axum::http::StatusCode::BAD_REQUEST, "fixture stop")
                }
            }),
        );
        let origin = serve(router).await;
        tokio::task::spawn_blocking(move || {
            let mut selected = settings();
            selected.protocol = protocol;
            let mut model = HttpModelAdapter::new(&origin, "fake-token", selected).unwrap();
            let history = vec![
                record("user", json!({"text":"hello"}), 1),
                record(
                    "assistant",
                    json!({"executor":{"version":1},"finish_reason":"stop","parts":[
                        reasoning,
                        {"type":"text","id":"t1","text":"kept-answer"}
                    ]}),
                    2,
                ),
                record("user", json!({"text":"again"}), 3),
                record(
                    "assistant",
                    json!({"executor":{"version":1},"finish_reason":"interrupted","parts":[
                        {"type":"reasoning","id":null,"text":"stopped-thought","continuation":null}
                    ]}),
                    4,
                ),
                record("user", json!({"text":"last"}), 5),
            ];
            let session = session();
            let _ = model.step(
                ModelContext {
                    session: &session,
                    history: &history,
                },
                &NeverCancel,
            );
        })
        .await
        .unwrap();
        let sent = sent.lock().unwrap();
        assert_eq!(sent.len(), 1, "protocol: {protocol:?}");
        let body = sent[0].to_string();
        assert!(body.contains("kept-answer"), "{protocol:?}: {body}");
        assert!(!body.contains("hidden-"), "{protocol:?}: {body}");
        // Chat Completions replays reasoning that carries no proof at all.
        assert_eq!(
            body.contains("stopped-thought"),
            protocol == TextProtocol::ChatCompletions,
            "{protocol:?}: {body}"
        );
    }
}

#[test]
fn malformed_persisted_continuation_is_not_reinterpreted_as_text() {
    let history = vec![record(
        "assistant",
        json!({"executor":{"version":1},"parts":[
            {"type":"reasoning","id":"r1","text":"private","continuation":{
                "protocol":"unknown","value":"fixture"
            }}
        ]}),
        1,
    )];
    assert!(matches!(
        project_history(&history),
        Err(ProjectionError::InvalidBody { index: 0 })
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adapter_preserves_context_overflow_for_turn_and_summary() {
    let router = Router::new().route(
        "/v1/chat/completions",
        post(|| async {
            (
                axum::http::StatusCode::BAD_REQUEST,
                Json(json!({"error":{"code":"context_length_exceeded","message":"private provider diagnostic"}})),
            )
        }),
    );
    let origin = serve(router).await;
    let result = tokio::task::spawn_blocking(move || {
        use linden_executor::compaction::SummaryGenerator;
        let mut model = HttpModelAdapter::new(&origin, "fake-token", settings()).unwrap();
        let history = vec![record("user", json!({"text":"hello"}), 1)];
        let session = session();
        let step = model.step(
            ModelContext {
                session: &session,
                history: &history,
            },
            &NeverCancel,
        );
        let summary = model.summarize("summary", &NeverCancel);
        (step, summary)
    })
    .await
    .unwrap();
    assert_eq!(result.0, Err(ModelFailure::ContextOverflow));
    assert_eq!(result.1, Err(ModelFailure::ContextOverflow));
}

#[test]
fn legacy_assistant_requires_numeric_completion_before_model_projection() {
    for completed in [json!(null), json!("later")] {
        let history = vec![record(
            "assistant",
            json!({"type":"assistant","time":{"created":2,"completed":completed},
                   "content":[{"type":"text","text":"unfinished"}]}),
            2,
        )];
        assert!(matches!(
            project_history(&history),
            Err(ProjectionError::InvalidBody { index: 0 })
        ));
    }
    for completed in [json!(0), json!(12)] {
        let history = vec![record(
            "assistant",
            json!({"type":"assistant","time":{"created":2,"completed":completed},
                   "content":[{"type":"text","text":"done"}]}),
            2,
        )];
        assert_eq!(
            project_history(&history).unwrap()[0].content,
            vec![ContentPart::Text("done".into())]
        );
    }
}
