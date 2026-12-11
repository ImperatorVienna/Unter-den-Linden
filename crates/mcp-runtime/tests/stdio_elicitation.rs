#![cfg(feature = "desktop-stdio")]

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use linden_mcp_runtime::{
    ConnectionState, ElicitationHandler, McpRuntime, PolicyFuture, ServerSpec, ToolAuthorizer,
    ToolCallRequest, TransportSpec,
};
use rmcp::model::{CallToolResponse, ElicitRequestParams, ElicitResult, ElicitationAction};
use serde_json::{json, Value};
use tokio::sync::{mpsc, oneshot};

struct Approve;

impl ToolAuthorizer for Approve {
    fn authorize<'a>(&'a self, _request: ToolCallRequest<'a>) -> PolicyFuture<'a, bool> {
        Box::pin(async { true })
    }
}

struct FormRequest {
    server_id: String,
    request: ElicitRequestParams,
    reply: oneshot::Sender<ElicitResult>,
}

struct CaptureForms(mpsc::UnboundedSender<FormRequest>);

impl ElicitationHandler for CaptureForms {
    fn respond<'a>(
        &'a self,
        server_id: &'a str,
        request: ElicitRequestParams,
    ) -> PolicyFuture<'a, ElicitResult> {
        let server_id = server_id.to_owned();
        let sender = self.0.clone();
        Box::pin(async move {
            let (reply, response) = oneshot::channel();
            sender
                .send(FormRequest {
                    server_id,
                    request,
                    reply,
                })
                .unwrap();
            response.await.unwrap()
        })
    }
}

async fn run_round(
    runtime: Arc<McpRuntime>,
    requests: &mut mpsc::UnboundedReceiver<FormRequest>,
    answer: Option<Value>,
) {
    let call = tokio::spawn(async move {
        runtime
            .call_tool("form_service", "ask_form", Default::default())
            .await
    });
    let form = tokio::time::timeout(Duration::from_secs(3), requests.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(form.server_id, "form_service");
    match form.request {
        ElicitRequestParams::FormElicitationParams {
            message,
            requested_schema,
            ..
        } => {
            assert_eq!(message, "Choose a label");
            assert_eq!(
                serde_json::to_value(requested_schema).unwrap(),
                json!({
                    "type": "object",
                    "properties": {"label": {"type": "string"}},
                    "required": ["label"]
                })
            );
        }
        other => panic!("expected mode=form elicitation, got {other:?}"),
    }

    let expected = match answer {
        Some(content) => {
            form.reply
                .send(ElicitResult::new(ElicitationAction::Accept).with_content(content.clone()))
                .unwrap();
            json!({"action": "accept", "content": content})
        }
        None => {
            form.reply
                .send(ElicitResult::new(ElicitationAction::Cancel))
                .unwrap();
            json!({"action": "cancel"})
        }
    };
    let outcome = tokio::time::timeout(Duration::from_secs(3), call)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let CallToolResponse::Complete(result) = outcome else {
        panic!("expected completed tool call after elicitation");
    };
    assert_eq!(result.structured_content, Some(expected));
}

#[tokio::test]
async fn stdio_server_form_elicitation_accepts_and_cancels() {
    let (sender, mut requests) = mpsc::unbounded_channel();
    let runtime = Arc::new(McpRuntime::with_authorizer(
        Arc::new(Approve),
        Some(Arc::new(CaptureForms(sender))),
    ));
    let script = format!(
        "{}/tests/fixtures/form_stdio.py",
        env!("CARGO_MANIFEST_DIR")
    );
    let mut spec = ServerSpec::new(
        "form_service",
        TransportSpec::Stdio {
            program: "python3".to_owned(),
            args: vec!["-u".to_owned(), script],
            cwd: None,
            environment: BTreeMap::new(),
        },
    );
    spec.connect_timeout = Duration::from_secs(5);
    spec.call_timeout = Duration::from_secs(5);
    runtime.register(spec).await.unwrap();
    runtime.connect("form_service").await.unwrap();
    assert_eq!(
        runtime.status("form_service").await.unwrap().state,
        ConnectionState::Ready
    );

    run_round(
        runtime.clone(),
        &mut requests,
        Some(json!({"label": "Ada"})),
    )
    .await;
    run_round(runtime.clone(), &mut requests, None).await;

    runtime.unregister("form_service").await.unwrap();
}
