use axum::{body::Body, routing::post, Json, Router};
use linden_executor::{
    Cancellation, Executor, MessageIds, NeverCancel, ResolvedRequest, RunOptions, RunOutcome,
    ToolCall, ToolExecutor, ToolFailure, ToolOutcome,
};
use linden_model_adapter::{HttpModelAdapter, ModelSettings};
use linden_protocol::TextProtocol;
use linden_session_store::{
    AdmitInbox, CreateSession, Delivery, InboxKind, MessageRecord, SessionStore,
};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;

fn sse(events: Vec<Value>) -> Body {
    Body::from(
        events
            .into_iter()
            .map(|event| format!("data: {event}\n\n"))
            .collect::<String>(),
    )
}

fn responses_first() -> Body {
    sse(vec![
        json!({"type":"response.output_item.added","item":{
            "type":"reasoning","id":"rs_1","encrypted_content":"partial"
        }}),
        json!({"type":"response.reasoning_summary_text.delta","item_id":"rs_1","delta":"plan"}),
        json!({"type":"response.output_item.done","item":{
            "type":"reasoning","id":"rs_1","status":"completed",
            "summary":[{"type":"summary_text","text":"plan"}],
            "encrypted_content":"complete-fixture"
        }}),
        json!({"type":"response.output_item.done","item":{
            "type":"function_call","id":"fc_1","call_id":"call_1",
            "name":"lookup","arguments":"{}"
        }}),
        json!({"type":"response.completed","response":{}}),
    ])
}

fn responses_second() -> Body {
    sse(vec![
        json!({"type":"response.output_text.delta","item_id":"msg_2","delta":"done"}),
        json!({"type":"response.output_text.done","item_id":"msg_2","text":"done"}),
        json!({"type":"response.completed","response":{}}),
    ])
}

fn messages_first() -> Body {
    sse(vec![
        json!({"type":"content_block_start","index":0,"content_block":{
            "type":"thinking","thinking":"plan","signature":""
        }}),
        json!({"type":"content_block_delta","index":0,"delta":{
            "type":"signature_delta","signature":"signature-fixture"
        }}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"content_block_start","index":1,"content_block":{
            "type":"redacted_thinking","data":"redacted-fixture"
        }}),
        json!({"type":"content_block_stop","index":1}),
        json!({"type":"content_block_start","index":2,"content_block":{
            "type":"tool_use","id":"call_1","name":"lookup","input":{}
        }}),
        json!({"type":"content_block_stop","index":2}),
        json!({"type":"message_delta","delta":{"stop_reason":"tool_use"}}),
        json!({"type":"message_stop"}),
    ])
}

fn messages_second() -> Body {
    sse(vec![
        json!({"type":"content_block_start","index":0,"content_block":{
            "type":"text","text":"done"
        }}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn"}}),
        json!({"type":"message_stop"}),
    ])
}

struct FixtureTools;
impl ToolExecutor for FixtureTools {
    fn execute(
        &mut self,
        call: &ToolCall,
        _response: Option<&ResolvedRequest>,
        _cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        assert_eq!(call.name, "lookup");
        Ok(ToolOutcome::Complete(json!({"ok":true})))
    }
}

#[derive(Default)]
struct Ids(u32);
impl MessageIds for Ids {
    fn next_message_id(&mut self) -> String {
        self.0 += 1;
        format!("msg_reasoning_{}", self.0)
    }
}

async fn run_roundtrip(
    protocol: TextProtocol,
    first: fn() -> Body,
    second: fn() -> Body,
    followup_system: Option<Vec<String>>,
) -> (Vec<Value>, Vec<MessageRecord>) {
    let requests = Arc::new(Mutex::new(Vec::<Value>::new()));
    let seen = requests.clone();
    let path = protocol.gateway_path();
    let router = Router::new().route(
        path,
        post(move |Json(body): Json<Value>| {
            let seen = seen.clone();
            async move {
                let number = {
                    let mut requests = seen.lock().unwrap();
                    requests.push(body);
                    requests.len()
                };
                let response = if number == 1 { first() } else { second() };
                ([("content-type", "text/event-stream")], response)
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let history = tokio::task::spawn_blocking(move || {
        let mut store = SessionStore::in_memory().unwrap();
        store
            .create_session(CreateSession {
                id: "ses_roundtrip".into(),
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
                session_id: "ses_roundtrip".into(),
                kind: InboxKind::User,
                payload: json!({"text":"do a lookup"}),
                delivery: Delivery::Queue,
                now_ms: 2,
            })
            .unwrap();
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
        let mut tools = FixtureTools;
        let mut ids = Ids::default();
        let outcome = Executor {
            store: &mut store,
            model: &mut model,
            tools: &mut tools,
            ids: &mut ids,
        }
        .run(
            "ses_roundtrip",
            RunOptions {
                now_ms: 3,
                max_steps: 3,
            },
            &NeverCancel,
        )
        .unwrap();
        assert_eq!(outcome, RunOutcome::Completed { steps: 2 });
        if let Some(system) = followup_system {
            store
                .admit_inbox(AdmitInbox {
                    id: "msg_user_2".into(),
                    session_id: "ses_roundtrip".into(),
                    kind: InboxKind::User,
                    payload: json!({"text":"and now?"}),
                    delivery: Delivery::Queue,
                    now_ms: 4,
                })
                .unwrap();
            let mut model = HttpModelAdapter::new(
                &origin,
                "fixture-token",
                ModelSettings {
                    protocol,
                    model_id: "fixture-model".into(),
                    system,
                    tools: vec![],
                    max_output_tokens: Some(100),
                },
            )
            .unwrap();
            let outcome = Executor {
                store: &mut store,
                model: &mut model,
                tools: &mut tools,
                ids: &mut ids,
            }
            .run(
                "ses_roundtrip",
                RunOptions {
                    now_ms: 5,
                    max_steps: 1,
                },
                &NeverCancel,
            )
            .unwrap();
            assert_eq!(outcome, RunOutcome::Completed { steps: 1 });
        }
        store.messages("ses_roundtrip").unwrap()
    })
    .await
    .unwrap();
    let requests = requests.lock().unwrap().clone();
    (requests, history)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn responses_completed_reasoning_survives_sqlite_and_next_request() {
    let (requests, history) = run_roundtrip(
        TextProtocol::Responses,
        responses_first,
        responses_second,
        None,
    )
    .await;
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0]["include"][0], "reasoning.encrypted_content");
    let persisted = &history[1].body["parts"][0]["continuation"];
    assert_eq!(persisted["protocol"], "responses");
    assert_eq!(persisted["item"]["encrypted_content"], "complete-fixture");
    assert_eq!(requests[1]["input"][1], persisted["item"]);
    assert_eq!(requests[1]["input"][2]["type"], "function_call");
    assert_eq!(requests[1]["input"][3]["type"], "function_call_output");
    assert_ne!(requests[1]["input"][1]["encrypted_content"], "partial");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claude_signature_and_redaction_survive_sqlite_and_next_request() {
    let (requests, history) = run_roundtrip(
        TextProtocol::Messages,
        messages_first,
        messages_second,
        None,
    )
    .await;
    assert_eq!(requests.len(), 2);
    assert_eq!(
        history[1].body["parts"][0]["continuation"],
        json!({"protocol":"messages","signature":"signature-fixture"})
    );
    assert_eq!(history[1].body["parts"][1]["data"], "redacted-fixture");
    assert_eq!(
        requests[1]["messages"][1]["content"][0],
        json!({"type":"thinking","thinking":"plan","signature":"signature-fixture"})
    );
    assert_eq!(
        requests[1]["messages"][1]["content"][1],
        json!({"type":"redacted_thinking","data":"redacted-fixture"})
    );
    assert_eq!(
        requests[1]["messages"][2]["content"][0]["type"],
        "tool_result"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn claude_reasoning_is_replayed_only_with_the_prefix_that_produced_it() {
    // The same system prompt keeps the signature on the next turn.
    let (requests, history) = run_roundtrip(
        TextProtocol::Messages,
        messages_first,
        messages_second,
        Some(vec![]),
    )
    .await;
    assert_eq!(requests.len(), 3);
    let binding = history[1].body["executor"]["reasoning_binding"]
        .as_str()
        .unwrap();
    assert_eq!(binding.len(), 64);
    assert_eq!(
        requests[2]["messages"][1]["content"][0]["signature"],
        "signature-fixture"
    );

    // A rebuilt system prompt (a move, an agent switch) would make the
    // provider reject the old signature: it is left out, the tool call stays.
    let (requests, _) = run_roundtrip(
        TextProtocol::Messages,
        messages_first,
        messages_second,
        Some(vec!["moved to a work folder".into()]),
    )
    .await;
    assert_eq!(requests.len(), 3);
    let replayed = &requests[2]["messages"][1]["content"];
    assert_eq!(
        replayed,
        &json!([{"type":"tool_use","id":"call_1","name":"lookup","input":{}}])
    );
    assert_eq!(
        requests[2]["messages"][2]["content"][0]["type"],
        "tool_result"
    );
}

fn messages_hosted_paused() -> Body {
    sse(vec![
        json!({"type":"content_block_start","index":0,"content_block":{
            "type":"server_tool_use","id":"srv_1","name":"web_search",
            "input":{"query":"fixture"}
        }}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"content_block_start","index":1,"content_block":{
            "type":"web_search_tool_result","tool_use_id":"srv_1",
            "content":[{"type":"web_search_result","title":"Fixture"}]
        }}),
        json!({"type":"content_block_stop","index":1}),
        json!({"type":"message_delta","delta":{"stop_reason":"pause_turn"}}),
        json!({"type":"message_stop"}),
    ])
}

fn messages_hosted_resumed() -> Body {
    sse(vec![
        json!({"type":"content_block_start","index":0,"content_block":{
            "type":"text","text":"finished"
        }}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn"}}),
        json!({"type":"message_stop"}),
    ])
}

#[tokio::test]
async fn messages_hosted_pause_replays_assistant_blocks_without_local_tool_call() {
    let (requests, history) = run_roundtrip(
        TextProtocol::Messages,
        messages_hosted_paused,
        messages_hosted_resumed,
        None,
    )
    .await;
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1]["messages"][1]["role"], "assistant");
    assert_eq!(
        requests[1]["messages"][1]["content"][0]["type"],
        "server_tool_use"
    );
    assert_eq!(
        requests[1]["messages"][1]["content"][1]["type"],
        "web_search_tool_result"
    );
    let assistant = history
        .iter()
        .filter(|m| m.kind == "assistant")
        .collect::<Vec<_>>();
    assert_eq!(assistant.len(), 2);
    assert_eq!(assistant[0].body["finish_reason"], "pause");
    assert_eq!(assistant[1].body["parts"][0]["text"], "finished");
}
