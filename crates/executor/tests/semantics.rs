use linden_executor::{
    Cancellation, Executor, MessageIds, ModelClient, ModelContext, ModelFailure, NeverCancel,
    ResolvedRequest, RunOptions, RunOutcome, ToolCall, ToolExecutor, ToolFailure, ToolOutcome,
};
use linden_protocol::{OutputPart, TurnOutput};
use linden_session_store::{
    AdmitInbox, CompleteCompaction, CreateSession, Delivery, InboxKind, RequestKind, RequestStatus,
    SessionStore,
};
use serde_json::{json, Value};
use std::collections::VecDeque;

const SESSION: &str = "ses_executor_test";

struct SequenceModel {
    outputs: VecDeque<Result<TurnOutput, ModelFailure>>,
    seen_kinds: Vec<Vec<String>>,
    seen_rejection_messages: Vec<Option<String>>,
}

impl SequenceModel {
    fn new(outputs: Vec<Result<TurnOutput, ModelFailure>>) -> Self {
        Self {
            outputs: outputs.into(),
            seen_kinds: Vec::new(),
            seen_rejection_messages: Vec::new(),
        }
    }
}

impl ModelClient for SequenceModel {
    fn step(
        &mut self,
        context: ModelContext<'_>,
        _cancel: &dyn Cancellation,
    ) -> Result<TurnOutput, ModelFailure> {
        self.seen_kinds.push(
            context
                .history
                .iter()
                .map(|message| message.kind.clone())
                .collect(),
        );
        self.seen_rejection_messages.push(
            context
                .history
                .iter()
                .rev()
                .find(|message| message.kind == "tool")
                .and_then(|message| message.body["result"]["message"].as_str())
                .map(str::to_owned),
        );
        self.outputs.pop_front().expect("unexpected model step")
    }
}

#[derive(Clone, Copy)]
enum ToolMode {
    Complete,
    Pause(RequestKind),
    Error,
    Cancel,
}

struct TestTools {
    mode: ToolMode,
    calls: Vec<(String, Option<Value>)>,
    effects: usize,
}

impl TestTools {
    fn new(mode: ToolMode) -> Self {
        Self {
            mode,
            calls: Vec::new(),
            effects: 0,
        }
    }
}

impl ToolExecutor for TestTools {
    fn execute(
        &mut self,
        call: &ToolCall,
        response: Option<&ResolvedRequest>,
        _cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        self.calls.push((
            call.name.clone(),
            response.map(|value| value.response.clone()),
        ));
        match self.mode {
            ToolMode::Complete => {
                self.effects += 1;
                Ok(ToolOutcome::Complete(json!({"ok":true})))
            }
            ToolMode::Pause(kind) if response.is_none() => Ok(ToolOutcome::Pause {
                kind,
                payload: json!({"title":"approve or answer"}),
            }),
            ToolMode::Pause(_) => {
                self.effects += 1;
                Ok(ToolOutcome::Complete(json!({"approved_or_answered":true})))
            }
            ToolMode::Error => Err(ToolFailure::Failed("tool backend unavailable".into())),
            ToolMode::Cancel => Err(ToolFailure::Cancelled),
        }
    }
}

#[derive(Default)]
struct Ids(u32);

impl MessageIds for Ids {
    fn next_message_id(&mut self) -> String {
        self.0 += 1;
        format!("msg_executor_{}", self.0)
    }
}

fn text(text: &str) -> TurnOutput {
    TurnOutput {
        parts: vec![OutputPart::Text {
            id: "text_1".into(),
            text: text.into(),
        }],
        finish_reason: Some("stop".into()),
        ..Default::default()
    }
}

fn tool_call() -> TurnOutput {
    TurnOutput {
        parts: vec![OutputPart::ToolCall {
            id: "call_1".into(),
            name: "read".into(),
            input: json!({"path":"/tmp/example.txt"}),
        }],
        finish_reason: Some("tool_calls".into()),
        ..Default::default()
    }
}

fn setup() -> SessionStore {
    let mut store = SessionStore::in_memory().unwrap();
    populate(&mut store);
    store
}

fn populate(store: &mut SessionStore) {
    store
        .create_session(CreateSession {
            id: SESSION.into(),
            parent_id: None,
            directory: Some("/tmp".into()),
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
            payload: json!({"text":"hello"}),
            delivery: Delivery::Queue,
            now_ms: 101,
        })
        .unwrap();
}

fn run<T: ToolExecutor>(
    store: &mut SessionStore,
    model: &mut SequenceModel,
    tools: &mut T,
    ids: &mut Ids,
    max_steps: usize,
) -> RunOutcome {
    Executor {
        store,
        model,
        tools,
        ids,
    }
    .run(
        SESSION,
        RunOptions {
            now_ms: 200,
            max_steps,
        },
        &NeverCancel,
    )
    .unwrap()
}

#[test]
fn one_model_step_promotes_inbox_and_settles_assistant() {
    let mut store = setup();
    let mut model = SequenceModel::new(vec![Ok(text("Hello"))]);
    let mut tools = TestTools::new(ToolMode::Complete);
    let mut ids = Ids::default();
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids, 5),
        RunOutcome::Completed { steps: 1 }
    );
    let messages = store.messages(SESSION).unwrap();
    assert_eq!(
        messages
            .iter()
            .map(|message| message.kind.as_str())
            .collect::<Vec<_>>(),
        vec!["user", "assistant"]
    );
    assert_eq!(messages[1].body["parts"][0]["text"], "Hello");
    assert_eq!(model.seen_kinds, vec![vec!["user"]]);
    assert!(store.recoverable_claims().unwrap().is_empty());
}

#[test]
fn tool_round_is_persisted_before_follow_up_model_step() {
    let mut store = setup();
    let mut model = SequenceModel::new(vec![Ok(tool_call()), Ok(text("Done"))]);
    let mut tools = TestTools::new(ToolMode::Complete);
    let mut ids = Ids::default();
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids, 5),
        RunOutcome::Completed { steps: 2 }
    );
    assert_eq!(tools.effects, 1);
    assert_eq!(
        model.seen_kinds,
        vec![vec!["user"], vec!["user", "assistant", "tool"]]
    );
    assert!(store.pending_requests(SESSION).unwrap().is_empty());
    assert!(store.recoverable_claims().unwrap().is_empty());
}

#[test]
fn permission_pause_survives_then_allow_resumes_without_overwriting_answer() {
    let mut store = setup();
    let mut model = SequenceModel::new(vec![Ok(tool_call()), Ok(text("Approved"))]);
    let mut tools = TestTools::new(ToolMode::Pause(RequestKind::Permission));
    let mut ids = Ids::default();
    let request = match run(&mut store, &mut model, &mut tools, &mut ids, 5) {
        RunOutcome::AwaitingRequest { request, steps } => {
            assert_eq!(steps, 1);
            request
        }
        other => panic!("unexpected outcome: {other:?}"),
    };
    assert_eq!(request.status, RequestStatus::Pending);
    assert_eq!(tools.effects, 0);
    assert_eq!(store.recoverable_claims().unwrap().len(), 1);
    store
        .resolve_request(SESSION, &request.id, json!({"decision":"once"}), 210)
        .unwrap();
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids, 5),
        RunOutcome::Completed { steps: 1 }
    );
    assert_eq!(tools.effects, 1);
    assert_eq!(tools.calls[1].1, Some(json!({"decision":"once"})));
    assert_eq!(
        store
            .request(SESSION, &request.id)
            .unwrap()
            .unwrap()
            .response,
        Some(json!({"decision":"once"}))
    );
    assert!(store.recoverable_claims().unwrap().is_empty());
}

#[test]
fn permission_deny_never_calls_tool_again() {
    let mut store = setup();
    let mut model = SequenceModel::new(vec![Ok(tool_call()), Ok(text("Denied"))]);
    let mut tools = TestTools::new(ToolMode::Pause(RequestKind::Permission));
    let mut ids = Ids::default();
    let request = match run(&mut store, &mut model, &mut tools, &mut ids, 5) {
        RunOutcome::AwaitingRequest { request, .. } => request,
        other => panic!("unexpected outcome: {other:?}"),
    };
    store
        .resolve_request(SESSION, &request.id, json!({"decision":"reject"}), 210)
        .unwrap();
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids, 5),
        RunOutcome::Completed { steps: 1 }
    );
    assert_eq!(tools.calls.len(), 1);
    assert_eq!(tools.effects, 0);
    let messages = store.messages(SESSION).unwrap();
    assert_eq!(messages[2].body["is_error"], true);
    assert_eq!(messages[2].body["result"]["error"], "permission denied");
}

#[test]
fn rejection_feedback_survives_restart_without_tool_execution() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&path).unwrap();
    populate(&mut store);
    let mut model = SequenceModel::new(vec![Ok(tool_call())]);
    let mut tools = TestTools::new(ToolMode::Pause(RequestKind::Permission));
    let mut ids = Ids::default();
    let request = match run(&mut store, &mut model, &mut tools, &mut ids, 5) {
        RunOutcome::AwaitingRequest { request, .. } => request,
        other => panic!("unexpected outcome: {other:?}"),
    };
    assert_eq!(tools.effects, 0);
    drop(store);

    let mut store = SessionStore::open(&path).unwrap();
    let first = store
        .resolve_request(
            SESSION,
            &request.id,
            json!({"decision":"reject","message":"use a different approach"}),
            210,
        )
        .unwrap();
    let repeated = store
        .resolve_request(SESSION, &request.id, json!({"decision":"once"}), 211)
        .unwrap();
    assert_eq!(first.response, repeated.response);
    assert_eq!(first.resolved_at_ms, repeated.resolved_at_ms);
    drop(store);

    let mut store = SessionStore::open(&path).unwrap();
    let mut model = SequenceModel::new(vec![Ok(text("Denied"))]);
    let mut tools = TestTools::new(ToolMode::Pause(RequestKind::Permission));
    let mut ids = Ids(100);
    let outcome = Executor {
        store: &mut store,
        model: &mut model,
        tools: &mut tools,
        ids: &mut ids,
    }
    .resume_after_restart(
        SESSION,
        RunOptions {
            max_steps: 5,
            now_ms: 220,
        },
        &NeverCancel,
    )
    .unwrap();
    assert_eq!(outcome, RunOutcome::Completed { steps: 1 });
    assert_eq!(tools.effects, 0);
    assert!(tools.calls.is_empty());
    assert_eq!(model.seen_kinds, vec![vec!["user", "assistant", "tool"]]);
    assert_eq!(
        model.seen_rejection_messages,
        vec![Some("use a different approach".to_owned())]
    );
    let messages = store.messages(SESSION).unwrap();
    assert_eq!(messages[2].body["result"]["error"], "permission denied");
    assert_eq!(
        messages[2].body["result"]["message"],
        "use a different approach"
    );
}

#[test]
fn question_pause_passes_answer_to_tool_on_resume() {
    let mut store = setup();
    let mut model = SequenceModel::new(vec![Ok(tool_call()), Ok(text("Thanks"))]);
    let mut tools = TestTools::new(ToolMode::Pause(RequestKind::Question));
    let mut ids = Ids::default();
    let request = match run(&mut store, &mut model, &mut tools, &mut ids, 5) {
        RunOutcome::AwaitingRequest { request, .. } => request,
        other => panic!("unexpected outcome: {other:?}"),
    };
    store
        .resolve_request(SESSION, &request.id, json!({"answer":"brief"}), 210)
        .unwrap();
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids, 5),
        RunOutcome::Completed { steps: 1 }
    );
    assert_eq!(tools.calls[1].1, Some(json!({"answer":"brief"})));
    assert_eq!(tools.effects, 1);
}

struct TwoStageQuestion;

impl ToolExecutor for TwoStageQuestion {
    fn supports_safe_request_rounds(&self, call: &ToolCall) -> bool {
        call.name == "question"
    }

    fn execute(
        &mut self,
        _call: &ToolCall,
        response: Option<&ResolvedRequest>,
        _cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        Ok(match response {
            None => ToolOutcome::Pause {
                kind: RequestKind::Permission,
                payload: json!({"action":"question","resources":["question:question"]}),
            },
            Some(answer) if answer.kind == RequestKind::Permission => ToolOutcome::Pause {
                kind: RequestKind::Question,
                payload: json!({"questions":[{"header":"format","question":"Which format?","options":[]}]}),
            },
            Some(answer) if answer.kind == RequestKind::Question => {
                ToolOutcome::Complete(answer.response.clone())
            }
            _ => unreachable!(),
        })
    }
}

#[test]
fn safe_question_approval_then_form_survives_executor_restart_without_second_model_step() {
    let mut store = setup();
    let question_call = TurnOutput {
        parts: vec![OutputPart::ToolCall {
            id: "call_1".into(),
            name: "question".into(),
            input: json!({"questions":[{"header":"format","question":"Which format?","options":[]}]}),
        }],
        finish_reason: Some("tool_calls".into()),
        ..Default::default()
    };
    let mut model = SequenceModel::new(vec![Ok(question_call), Ok(text("Thanks"))]);
    let mut ids = Ids::default();
    let first = match run(&mut store, &mut model, &mut TwoStageQuestion, &mut ids, 5) {
        RunOutcome::AwaitingRequest { request, .. } => request,
        other => panic!("unexpected outcome: {other:?}"),
    };
    assert_eq!(first.kind, RequestKind::Permission);
    assert_eq!(model.seen_kinds.len(), 1);
    store
        .resolve_request(SESSION, &first.id, json!({"decision":"once"}), 210)
        .unwrap();

    // A new tool instance simulates rebuilding the runtime after approval.
    let second = match run(&mut store, &mut model, &mut TwoStageQuestion, &mut ids, 5) {
        RunOutcome::AwaitingRequest { request, .. } => request,
        other => panic!("unexpected outcome: {other:?}"),
    };
    assert_eq!(second.kind, RequestKind::Question);
    assert_eq!(second.id, format!("{}:1", first.id));
    assert_eq!(model.seen_kinds.len(), 1);
    assert_eq!(store.pending_requests(SESSION).unwrap().len(), 1);
    store
        .resolve_request(SESSION, &second.id, json!({"answers":[["brief"]]}), 220)
        .unwrap();
    assert_eq!(
        run(&mut store, &mut model, &mut TwoStageQuestion, &mut ids, 5),
        RunOutcome::Completed { steps: 1 }
    );
    assert_eq!(model.seen_kinds.len(), 2);
    let messages = store.messages(SESSION).unwrap();
    assert_eq!(messages[2].body["result"], json!({"answers":[["brief"]]}));
    assert!(store.recoverable_claims().unwrap().is_empty());
}

struct FourStageDocument {
    effects: usize,
}

impl ToolExecutor for FourStageDocument {
    fn supports_safe_request_rounds(&self, call: &ToolCall) -> bool {
        call.name == "read"
    }

    fn execute(
        &mut self,
        _call: &ToolCall,
        response: Option<&ResolvedRequest>,
        _cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        let stage = response
            .and_then(|answer| answer.request_payload["documentAuth"]["stage"].as_u64())
            .map_or(0, |last| last + 1);
        if stage == 4 {
            self.effects += 1;
            return Ok(ToolOutcome::Complete(json!({"content":"document"})));
        }
        let mut payload = json!({
            "action": if stage.is_multiple_of(2) { "external_directory" } else { "read" },
            "resources":[format!("stage:{stage}")],
            "documentAuth":{"stage":stage},
        });
        if let Some(previous) = response {
            payload["previousPermissionRequest"] = previous.request_payload.clone();
        }
        Ok(ToolOutcome::Pause {
            kind: RequestKind::Permission,
            payload,
        })
    }
}

#[test]
fn four_safe_document_approval_rounds_survive_restart_without_replaying_model() {
    let mut store = setup();
    let mut model = SequenceModel::new(vec![Ok(tool_call()), Ok(text("done"))]);
    let mut tools = FourStageDocument { effects: 0 };
    let mut ids = Ids::default();
    let mut first_id = String::new();
    for stage in 0..4 {
        let request = match run(&mut store, &mut model, &mut tools, &mut ids, 5) {
            RunOutcome::AwaitingRequest { request, .. } => request,
            other => panic!("stage {stage}: {other:?}"),
        };
        if stage == 0 {
            first_id = request.id.clone();
        } else {
            assert_eq!(request.id, format!("{first_id}:{stage}"));
        }
        assert_eq!(request.payload["request"]["documentAuth"]["stage"], stage);
        assert_eq!(model.seen_kinds.len(), 1);
        assert_eq!(tools.effects, 0);
        store
            .resolve_request(
                SESSION,
                &request.id,
                json!({"decision":"once"}),
                210 + stage,
            )
            .unwrap();
    }
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids, 5),
        RunOutcome::Completed { steps: 1 }
    );
    assert_eq!(tools.effects, 1);
    assert_eq!(model.seen_kinds.len(), 2);
    assert_eq!(
        store.messages(SESSION).unwrap()[2].body["result"]["content"],
        "document"
    );
}

#[test]
fn cancelled_model_and_tool_release_claim_without_fake_success() {
    let mut store = setup();
    let mut model = SequenceModel::new(vec![Err(ModelFailure::Cancelled)]);
    let mut tools = TestTools::new(ToolMode::Complete);
    let mut ids = Ids::default();
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids, 5),
        RunOutcome::Interrupted { steps: 0 }
    );
    assert_eq!(store.messages(SESSION).unwrap().len(), 1);
    assert!(store.recoverable_claims().unwrap().is_empty());

    let mut store = setup();
    let mut model = SequenceModel::new(vec![Ok(tool_call())]);
    let mut tools = TestTools::new(ToolMode::Cancel);
    let mut ids = Ids::default();
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids, 5),
        RunOutcome::Interrupted { steps: 1 }
    );
    // The stopped call is settled as a stopped error, never as a success,
    // so it is not run again by itself.
    let messages = store.messages(SESSION).unwrap();
    assert_eq!(messages.len(), 3);
    let settled = &messages[2].body;
    assert_eq!(settled["is_error"], true);
    assert_eq!(settled["stopped"], true);
    assert_eq!(
        settled["result"]["error"],
        "stopped by the user before it finished; it may have partly taken effect"
    );
    assert!(store.recoverable_claims().unwrap().is_empty());
}

#[test]
fn failed_tool_retains_unfinished_call_and_recovery_can_retry_it() {
    let mut store = setup();
    let mut model = SequenceModel::new(vec![Ok(tool_call()), Ok(text("Recovered"))]);
    let mut tools = TestTools::new(ToolMode::Error);
    let mut ids = Ids::default();
    let error = Executor {
        store: &mut store,
        model: &mut model,
        tools: &mut tools,
        ids: &mut ids,
    }
    .run(SESSION, RunOptions::new(200), &NeverCancel)
    .unwrap_err();
    assert!(format!("{error}").contains("tool execution failed"));
    assert_eq!(store.messages(SESSION).unwrap().len(), 2);
    assert!(store.recoverable_claims().unwrap().is_empty());
    tools.mode = ToolMode::Complete;
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids, 5),
        RunOutcome::Completed { steps: 1 }
    );
    assert_eq!(tools.effects, 1);
}

#[test]
fn step_limit_keeps_claim_and_continuation() {
    let mut store = setup();
    let mut model = SequenceModel::new(vec![Ok(tool_call()), Ok(text("Done"))]);
    let mut tools = TestTools::new(ToolMode::Complete);
    let mut ids = Ids::default();
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids, 1),
        RunOutcome::StepLimit { steps: 1 }
    );
    assert_eq!(store.recoverable_claims().unwrap().len(), 1);
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids, 5),
        RunOutcome::Completed { steps: 1 }
    );
    assert_eq!(tools.effects, 1);
}

#[test]
fn model_failure_retries_promoted_input_without_duplicate_user_message() {
    let mut store = setup();
    let mut model = SequenceModel::new(vec![
        Err(ModelFailure::Failed("transient transport error".into())),
        Ok(text("Recovered")),
    ]);
    let mut tools = TestTools::new(ToolMode::Complete);
    let mut ids = Ids::default();
    let error = Executor {
        store: &mut store,
        model: &mut model,
        tools: &mut tools,
        ids: &mut ids,
    }
    .run(SESSION, RunOptions::new(200), &NeverCancel)
    .unwrap_err();
    assert!(format!("{error}").contains("model step failed"));
    assert_eq!(store.messages(SESSION).unwrap().len(), 1);
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids, 1),
        RunOutcome::Completed { steps: 1 }
    );
    assert_eq!(model.seen_kinds, vec![vec!["user"], vec!["user"]]);
    assert_eq!(store.messages(SESSION).unwrap().len(), 2);
}

#[test]
fn malformed_permission_response_is_denied_and_does_not_stall_session() {
    let mut store = setup();
    let mut model = SequenceModel::new(vec![Ok(tool_call()), Ok(text("Not allowed"))]);
    let mut tools = TestTools::new(ToolMode::Pause(RequestKind::Permission));
    let mut ids = Ids::default();
    let request = match run(&mut store, &mut model, &mut tools, &mut ids, 5) {
        RunOutcome::AwaitingRequest { request, .. } => request,
        other => panic!("unexpected outcome: {other:?}"),
    };
    store
        .resolve_request(SESSION, &request.id, json!({"decision":"maybe"}), 210)
        .unwrap();
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids, 1),
        RunOutcome::Completed { steps: 1 }
    );
    assert_eq!(tools.effects, 0);
    assert_eq!(tools.calls.len(), 1);
    assert_eq!(
        store.messages(SESSION).unwrap()[2].body["result"]["error"],
        "permission not granted"
    );
}

#[test]
fn pending_request_survives_database_reopen_and_resumes_once() {
    let path = std::env::temp_dir().join(format!(
        "linden-executor-test-{}-{}.sqlite",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let mut store = SessionStore::open(&path).unwrap();
    store
        .create_session(CreateSession {
            id: SESSION.into(),
            parent_id: None,
            directory: Some("/tmp".into()),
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
            payload: json!({"text":"hello"}),
            delivery: Delivery::Queue,
            now_ms: 101,
        })
        .unwrap();
    let mut model = SequenceModel::new(vec![Ok(tool_call())]);
    let mut tools = TestTools::new(ToolMode::Pause(RequestKind::Permission));
    let mut ids = Ids::default();
    let request = match run(&mut store, &mut model, &mut tools, &mut ids, 5) {
        RunOutcome::AwaitingRequest { request, .. } => request,
        other => panic!("unexpected outcome: {other:?}"),
    };
    drop(store);

    let mut store = SessionStore::open(&path).unwrap();
    assert_eq!(store.recoverable_claims().unwrap().len(), 1);
    store
        .resolve_request(SESSION, &request.id, json!({"decision":"once"}), 210)
        .unwrap();
    let mut model = SequenceModel::new(vec![Ok(text("Completed after reopen"))]);
    let mut tools = TestTools::new(ToolMode::Pause(RequestKind::Permission));
    let mut ids = Ids(1); // Host ID allocator must remain unique across restarts.
    let outcome = Executor {
        store: &mut store,
        model: &mut model,
        tools: &mut tools,
        ids: &mut ids,
    }
    .resume_after_restart(SESSION, RunOptions::new(220), &NeverCancel)
    .unwrap();
    assert_eq!(outcome, RunOutcome::Completed { steps: 1 });
    assert_eq!(tools.effects, 1);
    assert_eq!(store.messages(SESSION).unwrap().len(), 4);
    assert!(store.recoverable_claims().unwrap().is_empty());
    drop(store);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn control_item_pauses_after_model_step_until_host_completes_it() {
    let mut store = setup();
    store
        .admit_inbox(AdmitInbox {
            id: "msg_move_1".into(),
            session_id: SESSION.into(),
            kind: InboxKind::Move,
            payload: json!({"location":{"directory":"/tmp/next"}}),
            delivery: Delivery::Queue,
            now_ms: 102,
        })
        .unwrap();
    let mut model = SequenceModel::new(vec![Ok(text("Before move"))]);
    let mut tools = TestTools::new(ToolMode::Complete);
    let mut ids = Ids::default();
    let item = match run(&mut store, &mut model, &mut tools, &mut ids, 5) {
        RunOutcome::AwaitingControl { item, steps } => {
            assert_eq!(steps, 1);
            item
        }
        other => panic!("unexpected outcome: {other:?}"),
    };
    assert_eq!(store.recoverable_claims().unwrap().len(), 1);
    store
        .complete_control(SESSION, &item.id, Some("/tmp/next"), 220)
        .unwrap();
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids, 5),
        RunOutcome::Completed { steps: 0 }
    );
    assert_eq!(
        store.get_session(SESSION).unwrap().unwrap().directory,
        "/tmp/next"
    );
}

#[test]
fn retry_after_tool_result_does_not_promote_queued_input_into_continuation() {
    let mut store = setup();
    store
        .admit_inbox(AdmitInbox {
            id: "msg_user_2".into(),
            session_id: SESSION.into(),
            kind: InboxKind::User,
            payload: json!({"text":"second prompt"}),
            delivery: Delivery::Queue,
            now_ms: 102,
        })
        .unwrap();
    let mut model = SequenceModel::new(vec![
        Ok(tool_call()),
        Err(ModelFailure::Failed("stream ended early".into())),
        Ok(text("Tool follow-up")),
        Ok(text("Second answer")),
    ]);
    let mut tools = TestTools::new(ToolMode::Complete);
    let mut ids = Ids::default();
    let result = Executor {
        store: &mut store,
        model: &mut model,
        tools: &mut tools,
        ids: &mut ids,
    }
    .run(SESSION, RunOptions::new(200), &NeverCancel);
    assert!(result.is_err());
    assert_eq!(
        store
            .messages(SESSION)
            .unwrap()
            .iter()
            .map(|m| m.kind.as_str())
            .collect::<Vec<_>>(),
        vec!["user", "assistant", "tool"]
    );
    assert_eq!(store.inbox(SESSION).unwrap().len(), 1);
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids, 1),
        RunOutcome::StepLimit { steps: 1 }
    );
    assert_eq!(model.seen_kinds[2], vec!["user", "assistant", "tool"]);
    assert_eq!(store.inbox(SESSION).unwrap().len(), 1);
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids, 1),
        RunOutcome::Completed { steps: 1 }
    );
    assert_eq!(
        model.seen_kinds[3],
        vec!["user", "assistant", "tool", "assistant", "user"]
    );
    assert_eq!(tools.effects, 1);
}

#[test]
fn two_tool_calls_pause_independently_without_replaying_completed_call() {
    let mut store = setup();
    let mut model = SequenceModel::new(vec![
        Ok(TurnOutput {
            parts: vec![
                OutputPart::ToolCall {
                    id: "call_1".into(),
                    name: "one".into(),
                    input: json!({}),
                },
                OutputPart::ToolCall {
                    id: "call_2".into(),
                    name: "two".into(),
                    input: json!({}),
                },
            ],
            finish_reason: Some("tool_calls".into()),
            ..Default::default()
        }),
        Ok(text("Both done")),
    ]);
    let mut tools = TestTools::new(ToolMode::Pause(RequestKind::Question));
    let mut ids = Ids::default();
    let first = match run(&mut store, &mut model, &mut tools, &mut ids, 5) {
        RunOutcome::AwaitingRequest { request, .. } => request,
        other => panic!("unexpected outcome: {other:?}"),
    };
    store
        .resolve_request(SESSION, &first.id, json!({"answer":"first"}), 210)
        .unwrap();
    let second = match run(&mut store, &mut model, &mut tools, &mut ids, 5) {
        RunOutcome::AwaitingRequest { request, steps } => {
            assert_eq!(steps, 0);
            request
        }
        other => panic!("unexpected outcome: {other:?}"),
    };
    assert_ne!(first.id, second.id);
    assert_eq!(tools.effects, 1);
    store
        .resolve_request(SESSION, &second.id, json!({"answer":"second"}), 220)
        .unwrap();
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids, 5),
        RunOutcome::Completed { steps: 1 }
    );
    assert_eq!(tools.effects, 2);
    assert_eq!(
        tools.calls.iter().filter(|(name, _)| name == "one").count(),
        2
    );
    assert_eq!(
        tools.calls.iter().filter(|(name, _)| name == "two").count(),
        2
    );
    let messages = store.messages(SESSION).unwrap();
    assert_eq!(
        messages.iter().map(|m| m.kind.as_str()).collect::<Vec<_>>(),
        vec!["user", "assistant", "tool", "tool", "assistant"]
    );
}

#[test]
fn uncertain_guarded_tool_call_is_not_replayed_after_failure() {
    struct MaybeSent {
        calls: usize,
    }
    impl ToolExecutor for MaybeSent {
        fn requires_attempt_guard(&self, _call: &ToolCall) -> bool {
            true
        }
        fn execute(
            &mut self,
            _call: &ToolCall,
            _response: Option<&ResolvedRequest>,
            _cancel: &dyn Cancellation,
        ) -> Result<ToolOutcome, ToolFailure> {
            self.calls += 1;
            Err(ToolFailure::Failed(
                "lost response after possible side effect".into(),
            ))
        }
    }
    let mut store = setup();
    let mut model = SequenceModel::new(vec![Ok(tool_call())]);
    let mut tools = MaybeSent { calls: 0 };
    let mut ids = Ids::default();
    let first = Executor {
        store: &mut store,
        model: &mut model,
        tools: &mut tools,
        ids: &mut ids,
    }
    .run(SESSION, RunOptions::new(200), &NeverCancel);
    assert!(matches!(first, Err(linden_executor::RunError::Tool(_))));
    assert_eq!(tools.calls, 1);
    let second = Executor {
        store: &mut store,
        model: &mut model,
        tools: &mut tools,
        ids: &mut ids,
    }
    .run(SESSION, RunOptions::new(210), &NeverCancel);
    assert!(matches!(
        second,
        Err(linden_executor::RunError::InvalidState(
            "uncertain tool call; manual reconciliation required"
        ))
    ));
    assert_eq!(tools.calls, 1);
}

#[test]
fn context_overflow_reaches_host_without_recording_assistant_or_replaying_user() {
    let mut store = setup();
    let mut model = SequenceModel::new(vec![
        Err(ModelFailure::ContextOverflow),
        Ok(text("Recovered after host compaction")),
    ]);
    let mut tools = TestTools::new(ToolMode::Complete);
    let mut ids = Ids::default();
    let error = Executor {
        store: &mut store,
        model: &mut model,
        tools: &mut tools,
        ids: &mut ids,
    }
    .run(SESSION, RunOptions::new(200), &NeverCancel)
    .unwrap_err();
    assert!(matches!(error, linden_executor::RunError::ContextOverflow));
    assert_eq!(store.messages(SESSION).unwrap().len(), 1);
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids, 1),
        RunOutcome::Completed { steps: 1 }
    );
    assert_eq!(model.seen_kinds, vec![vec!["user"], vec!["user"]]);
    assert_eq!(store.messages(SESSION).unwrap().len(), 2);
}

fn provider_pause() -> TurnOutput {
    TurnOutput {
        parts: vec![OutputPart::ProviderBlock {
            protocol: linden_protocol::TextProtocol::Messages,
            block: json!({"type":"server_tool_use","id":"srv_1",
                "name":"web_search","input":{"query":"fixture"}}),
        }],
        finish_reason: Some("pause".into()),
        ..Default::default()
    }
}

#[test]
fn provider_pause_survives_step_limit_and_resumes_without_local_tool() {
    let mut store = setup();
    let mut model = SequenceModel::new(vec![Ok(provider_pause()), Ok(text("Done"))]);
    let mut tools = TestTools::new(ToolMode::Complete);
    let mut ids = Ids::default();
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids, 1),
        RunOutcome::StepLimit { steps: 1 }
    );
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids, 5),
        RunOutcome::Completed { steps: 1 }
    );
    assert_eq!(
        model.seen_kinds,
        vec![vec!["user"], vec!["user", "assistant"]]
    );
    assert_eq!(tools.effects, 0);
    assert_eq!(
        store.messages(SESSION).unwrap()[1].body["finish_reason"],
        "pause"
    );
}

#[test]
fn provider_pause_continuation_does_not_promote_queued_user_input() {
    let mut store = setup();
    store
        .admit_inbox(AdmitInbox {
            id: "msg_user_2".into(),
            session_id: SESSION.into(),
            kind: InboxKind::User,
            payload: json!({"text":"second prompt"}),
            delivery: Delivery::Queue,
            now_ms: 102,
        })
        .unwrap();
    let mut model = SequenceModel::new(vec![
        Ok(provider_pause()),
        Ok(text("Hosted tool follow-up")),
        Ok(text("Second answer")),
    ]);
    let mut tools = TestTools::new(ToolMode::Complete);
    let mut ids = Ids::default();
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids, 1),
        RunOutcome::StepLimit { steps: 1 }
    );
    assert_eq!(store.inbox(SESSION).unwrap().len(), 1);
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids, 1),
        RunOutcome::StepLimit { steps: 1 }
    );
    assert_eq!(model.seen_kinds[1], vec!["user", "assistant"]);
    assert_eq!(store.inbox(SESSION).unwrap().len(), 1);
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids, 1),
        RunOutcome::Completed { steps: 1 }
    );
    assert_eq!(
        model.seen_kinds[2],
        vec!["user", "assistant", "assistant", "user"]
    );
    assert_eq!(tools.effects, 0);
}

#[test]
fn compaction_checkpoint_after_provider_pause_preserves_continuation() {
    let mut store = setup();
    let mut model = SequenceModel::new(vec![
        Ok(text("First answer")),
        Ok(provider_pause()),
        Ok(text("Hosted tool follow-up")),
    ]);
    let mut tools = TestTools::new(ToolMode::Complete);
    let mut ids = Ids::default();
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids, 1),
        RunOutcome::Completed { steps: 1 }
    );
    store
        .admit_inbox(AdmitInbox {
            id: "msg_user_2".into(),
            session_id: SESSION.into(),
            kind: InboxKind::User,
            payload: json!({"text":"search fixture"}),
            delivery: Delivery::Queue,
            now_ms: 201,
        })
        .unwrap();
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids, 1),
        RunOutcome::StepLimit { steps: 1 }
    );
    store
        .admit_inbox(AdmitInbox {
            id: "msg_compact_control".into(),
            session_id: SESSION.into(),
            kind: InboxKind::Compaction,
            payload: json!({"reason":"auto"}),
            delivery: Delivery::Steer,
            now_ms: 202,
        })
        .unwrap();
    store
        .complete_compaction(CompleteCompaction {
            session_id: SESSION,
            control_id: "msg_compact_control",
            summary_id: "msg_compact_summary",
            summary: "Earlier exchange",
            summarized_through_seq: 2,
            source_last_seq: 4,
            usage: None,
            now_ms: 203,
        })
        .unwrap();
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids, 1),
        RunOutcome::Completed { steps: 1 }
    );
    assert_eq!(
        model.seen_kinds[2],
        vec!["user", "assistant", "user", "assistant", "compaction"]
    );
    assert_eq!(tools.effects, 0);
}

#[test]
fn provider_pause_limit_releases_queued_user_after_error() {
    let path = std::env::temp_dir().join(format!(
        "linden-pause-recovery-test-{}-{}.sqlite",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let mut store = SessionStore::open(&path).unwrap();
    populate(&mut store);
    store
        .admit_inbox(AdmitInbox {
            id: "msg_user_2".into(),
            session_id: SESSION.into(),
            kind: InboxKind::User,
            payload: json!({"text":"new prompt after hosted tool failure"}),
            delivery: Delivery::Queue,
            now_ms: 102,
        })
        .unwrap();
    let mut model = SequenceModel::new(vec![Ok(provider_pause()); 5]);
    let mut tools = TestTools::new(ToolMode::Complete);
    let mut ids = Ids::default();
    let error = Executor {
        store: &mut store,
        model: &mut model,
        tools: &mut tools,
        ids: &mut ids,
    }
    .run(
        SESSION,
        RunOptions {
            now_ms: 200,
            max_steps: 10,
        },
        &NeverCancel,
    )
    .unwrap_err();
    assert!(format!("{error}").contains("provider pause continuation limit exceeded"));
    assert_eq!(store.inbox(SESSION).unwrap().len(), 1);
    assert_eq!(model.seen_kinds.len(), 5);
    drop(store);

    let mut store = SessionStore::open(&path).unwrap();
    let mut model = SequenceModel::new(vec![Ok(text("Recovered"))]);
    let mut ids = Ids(100); // A new host allocator must avoid IDs from the prior process.
    let outcome = Executor {
        store: &mut store,
        model: &mut model,
        tools: &mut tools,
        ids: &mut ids,
    }
    .run(SESSION, RunOptions::new(220), &NeverCancel)
    .unwrap();
    assert_eq!(outcome, RunOutcome::Completed { steps: 1 });
    assert!(store.inbox(SESSION).unwrap().is_empty());
    assert_eq!(model.seen_kinds[0].last().map(String::as_str), Some("user"));
    assert_eq!(tools.effects, 0);
    drop(store);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn repeated_provider_pause_has_persistent_limit() {
    let mut store = setup();
    let mut model = SequenceModel::new(vec![Ok(provider_pause()); 6]);
    let mut tools = TestTools::new(ToolMode::Complete);
    let mut ids = Ids::default();
    let error = Executor {
        store: &mut store,
        model: &mut model,
        tools: &mut tools,
        ids: &mut ids,
    }
    .run(
        SESSION,
        RunOptions {
            now_ms: 200,
            max_steps: 10,
        },
        &NeverCancel,
    )
    .unwrap_err();
    assert!(format!("{error}").contains("invalid model output"));
    assert_eq!(model.seen_kinds.len(), 5);
    assert_eq!(tools.effects, 0);
    assert_eq!(store.messages(SESSION).unwrap().len(), 6);
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids, 1),
        RunOutcome::Completed { steps: 0 }
    );
    assert_eq!(model.seen_kinds.len(), 5);
}
