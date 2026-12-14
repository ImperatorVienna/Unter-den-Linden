use linden_executor::{
    Executor, MessageIds, ModelClient, ModelContext, ModelFailure, RunOptions, RunOutcome,
};
use linden_protocol::{OutputPart, TurnOutput};
use linden_session_store::{AdmitInbox, CreateSession, Delivery, InboxKind, SessionStore};
use linden_tool_api::{Cancellation, NeverCancel};
use linden_tool_router::{
    ApprovalContext, ApprovalPolicy, AuthorizationBasis, BackendFailure, InvocationTicket,
    LocalBackend, McpBackend, PolicyDecision, ToolRouter,
};
use serde_json::{json, Map, Value};
use std::cell::RefCell;
use std::collections::VecDeque;
use std::path::Path;
use std::rc::Rc;

const SESSION: &str = "ses_router_bridge";

struct Model(VecDeque<TurnOutput>);
impl ModelClient for Model {
    fn step(
        &mut self,
        _context: ModelContext<'_>,
        _cancel: &dyn Cancellation,
    ) -> Result<TurnOutput, ModelFailure> {
        Ok(self.0.pop_front().expect("unexpected model step"))
    }
}

struct Ids(usize);
impl MessageIds for Ids {
    fn next_message_id(&mut self) -> String {
        self.0 += 1;
        format!("msg_router_{}", self.0)
    }
}

struct NoLocal;
impl LocalBackend for NoLocal {
    fn invoke(
        &mut self,
        _tool_id: &str,
        _input: &Map<String, Value>,
        _authorized_path: Option<&Path>,
        _cancel: &dyn Cancellation,
    ) -> Result<Value, BackendFailure> {
        panic!("local backend must not run")
    }
}

#[derive(Clone)]
struct McpMock(Rc<RefCell<Vec<InvocationTicket>>>);
impl McpBackend for McpMock {
    fn invoke(
        &mut self,
        server_id: &str,
        tool_name: &str,
        input: &Map<String, Value>,
        ticket: &InvocationTicket,
        _cancel: &dyn Cancellation,
    ) -> Result<Value, BackendFailure> {
        assert!(ticket.matches(server_id, tool_name, input));
        self.0.borrow_mut().push(ticket.clone());
        Ok(json!({"result":"fixture"}))
    }
}

struct AllowQuestion;
impl ApprovalPolicy for AllowQuestion {
    fn decide(&self, _context: ApprovalContext<'_>) -> PolicyDecision {
        PolicyDecision::Allow
    }
}

fn tool_step() -> TurnOutput {
    TurnOutput {
        parts: vec![OutputPart::ToolCall {
            id: "call_mcp_1".into(),
            name: "mcp_search".into(),
            input: json!({"query":"fixture"}),
        }],
        finish_reason: Some("tool_calls".into()),
        ..Default::default()
    }
}

fn text_step() -> TurnOutput {
    TurnOutput {
        parts: vec![OutputPart::Text {
            id: "text_1".into(),
            text: "Done".into(),
        }],
        finish_reason: Some("stop".into()),
        ..Default::default()
    }
}

#[test]
fn executor_persists_permission_before_router_invokes_mcp_and_resumes_once() {
    let workspace = tempfile::TempDir::new().unwrap();
    let mut store = SessionStore::in_memory().unwrap();
    store
        .create_session(CreateSession {
            id: SESSION.into(),
            parent_id: None,
            directory: Some(workspace.path().to_string_lossy().into_owned()),
            title: None,
            permissions: None,
            metadata: None,
            now_ms: 100,
        })
        .unwrap();
    store
        .admit_inbox(AdmitInbox {
            id: "msg_user_1".into(),
            session_id: SESSION.into(),
            kind: InboxKind::User,
            payload: json!({"text":"search"}),
            delivery: Delivery::Queue,
            now_ms: 101,
        })
        .unwrap();
    let observed = Rc::new(RefCell::new(Vec::new()));
    let mut router = ToolRouter::new(NoLocal, McpMock(observed.clone()));
    router
        .register_mcp("mcp_search", "fixture_server", "search", "mcp.search")
        .unwrap();
    let mut model = Model([tool_step(), text_step()].into());
    let mut ids = Ids(0);
    let request = match (Executor {
        store: &mut store,
        model: &mut model,
        tools: &mut router,
        ids: &mut ids,
    })
    .run(SESSION, RunOptions::new(200), &NeverCancel)
    .unwrap()
    {
        RunOutcome::AwaitingRequest { request, steps } => {
            assert_eq!(steps, 1);
            request
        }
        other => panic!("unexpected result: {other:?}"),
    };
    assert!(observed.borrow().is_empty());
    assert_eq!(
        request.payload["request"]["resources"][0],
        "mcp:fixture_server/search"
    );

    store
        .resolve_request(SESSION, &request.id, json!({"decision":"once"}), 210)
        .unwrap();
    assert_eq!(
        (Executor {
            store: &mut store,
            model: &mut model,
            tools: &mut router,
            ids: &mut ids,
        })
        .run(SESSION, RunOptions::new(211), &NeverCancel)
        .unwrap(),
        RunOutcome::Completed { steps: 1 }
    );
    let tickets = observed.borrow();
    assert_eq!(tickets.len(), 1);
    assert_eq!(tickets[0].call_id(), "call_mcp_1");
    assert_eq!(tickets[0].basis(), AuthorizationBasis::ApprovedOnce);
    assert_eq!(
        store
            .messages(SESSION)
            .unwrap()
            .into_iter()
            .map(|message| message.kind)
            .collect::<Vec<_>>(),
        vec!["user", "assistant", "tool", "assistant"]
    );
}

#[test]
fn executor_manual_question_approval_precedes_form_on_same_tool_call() {
    let workspace = tempfile::TempDir::new().unwrap();
    let mut store = SessionStore::in_memory().unwrap();
    store
        .create_session(CreateSession {
            id: SESSION.into(),
            parent_id: None,
            directory: Some(workspace.path().to_string_lossy().into_owned()),
            title: None,
            permissions: None,
            metadata: None,
            now_ms: 100,
        })
        .unwrap();
    store
        .admit_inbox(AdmitInbox {
            id: "msg_user_1".into(),
            session_id: SESSION.into(),
            kind: InboxKind::User,
            payload: json!({"text":"ask me"}),
            delivery: Delivery::Queue,
            now_ms: 101,
        })
        .unwrap();
    let observed = Rc::new(RefCell::new(Vec::new()));
    let mut router = ToolRouter::new(NoLocal, McpMock(observed.clone()));
    router.register_question("question").unwrap();
    let question = TurnOutput {
        parts: vec![OutputPart::ToolCall {
            id: "call_question_1".into(),
            name: "question".into(),
            input: json!({"questions":[{"header":"format","question":"Which format?","options":[]}]}),
        }],
        finish_reason: Some("tool_calls".into()),
        ..Default::default()
    };
    let mut model = Model([question, text_step()].into());
    let mut ids = Ids(0);
    let permission = match (Executor {
        store: &mut store,
        model: &mut model,
        tools: &mut router,
        ids: &mut ids,
    })
    .run(SESSION, RunOptions::new(200), &NeverCancel)
    .unwrap()
    {
        RunOutcome::AwaitingRequest { request, .. } => request,
        other => panic!("unexpected result: {other:?}"),
    };
    assert_eq!(permission.kind, linden_tool_api::RequestKind::Permission);
    assert_eq!(permission.payload["request"]["action"], "question");
    assert!(observed.borrow().is_empty());
    store
        .resolve_request(SESSION, &permission.id, json!({"decision":"once"}), 210)
        .unwrap();
    let form = match (Executor {
        store: &mut store,
        model: &mut model,
        tools: &mut router,
        ids: &mut ids,
    })
    .run(SESSION, RunOptions::new(211), &NeverCancel)
    .unwrap()
    {
        RunOutcome::AwaitingRequest { request, .. } => request,
        other => panic!("unexpected result: {other:?}"),
    };
    assert_eq!(form.kind, linden_tool_api::RequestKind::Question);
    assert_eq!(form.id, format!("{}:1", permission.id));
    assert_eq!(form.payload["request"]["questions"][0]["header"], "format");
    store
        .resolve_request(SESSION, &form.id, json!({"answers":[["brief"]]}), 220)
        .unwrap();
    assert_eq!(
        (Executor {
            store: &mut store,
            model: &mut model,
            tools: &mut router,
            ids: &mut ids,
        })
        .run(SESSION, RunOptions::new(221), &NeverCancel)
        .unwrap(),
        RunOutcome::Completed { steps: 1 }
    );
    assert!(observed.borrow().is_empty());
    assert_eq!(
        store.messages(SESSION).unwrap()[2].body["result"]["answers"][0][0],
        "brief"
    );
}

#[test]
fn executor_question_request_resumes_with_answer_without_invoking_backends() {
    let workspace = tempfile::TempDir::new().unwrap();
    let mut store = SessionStore::in_memory().unwrap();
    store
        .create_session(CreateSession {
            id: SESSION.into(),
            parent_id: None,
            directory: Some(workspace.path().to_string_lossy().into_owned()),
            title: None,
            permissions: None,
            metadata: None,
            now_ms: 100,
        })
        .unwrap();
    store
        .admit_inbox(AdmitInbox {
            id: "msg_user_1".into(),
            session_id: SESSION.into(),
            kind: InboxKind::User,
            payload: json!({"text":"ask me"}),
            delivery: Delivery::Queue,
            now_ms: 101,
        })
        .unwrap();
    let observed = Rc::new(RefCell::new(Vec::new()));
    let mut router = ToolRouter::with_policy(NoLocal, McpMock(observed.clone()), AllowQuestion);
    router.register_question("question").unwrap();
    let question = TurnOutput {
        parts: vec![OutputPart::ToolCall {
            id: "call_question_1".into(),
            name: "question".into(),
            input: json!({"questions":[{"header":"format","question":"Which format?","options":[]}]}),
        }],
        finish_reason: Some("tool_calls".into()),
        ..Default::default()
    };
    let mut model = Model([question, text_step()].into());
    let mut ids = Ids(0);
    let request = match (Executor {
        store: &mut store,
        model: &mut model,
        tools: &mut router,
        ids: &mut ids,
    })
    .run(SESSION, RunOptions::new(200), &NeverCancel)
    .unwrap()
    {
        RunOutcome::AwaitingRequest { request, .. } => request,
        other => panic!("unexpected result: {other:?}"),
    };
    assert_eq!(request.kind, linden_tool_api::RequestKind::Question);
    assert_eq!(
        request.payload["request"]["questions"][0]["header"],
        "format"
    );
    assert!(observed.borrow().is_empty());
    store
        .resolve_request(SESSION, &request.id, json!({"answers":[["brief"]]}), 210)
        .unwrap();
    assert_eq!(
        (Executor {
            store: &mut store,
            model: &mut model,
            tools: &mut router,
            ids: &mut ids,
        })
        .run(SESSION, RunOptions::new(211), &NeverCancel)
        .unwrap(),
        RunOutcome::Completed { steps: 1 }
    );
    assert!(observed.borrow().is_empty());
    assert_eq!(
        store.messages(SESSION).unwrap()[2].body["result"]["answers"][0][0],
        "brief"
    );
}
