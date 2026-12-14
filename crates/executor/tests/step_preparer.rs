use linden_executor::{
    Cancellation, Executor, MessageIds, ModelClient, ModelContext, ModelFailure, ModelPreflight,
    NeverCancel, ResolvedRequest, RunError, RunOptions, RunOutcome, StepPreparer, ToolCall,
    ToolExecutor, ToolFailure, ToolOutcome,
};
use linden_protocol::{OutputPart, TurnOutput};
use linden_session_store::{
    AdmitInbox, CreateSession, Delivery, InboxKind, NewMessage, SessionStore,
};
use serde_json::json;
use std::collections::VecDeque;

const SESSION: &str = "ses_step_preparer";

struct RecordingModel {
    outputs: VecDeque<TurnOutput>,
    preflight: Vec<Vec<String>>,
    steps: Vec<Vec<String>>,
}

impl RecordingModel {
    fn new(outputs: Vec<TurnOutput>) -> Self {
        Self {
            outputs: outputs.into(),
            preflight: Vec::new(),
            steps: Vec::new(),
        }
    }
}

impl ModelClient for RecordingModel {
    fn preflight(
        &mut self,
        context: ModelContext<'_>,
        _cancel: &dyn Cancellation,
    ) -> Result<ModelPreflight, ModelFailure> {
        self.preflight.push(
            context
                .history
                .iter()
                .map(|message| message.id.clone())
                .collect(),
        );
        Ok(ModelPreflight::Ready)
    }

    fn step(
        &mut self,
        context: ModelContext<'_>,
        _cancel: &dyn Cancellation,
    ) -> Result<TurnOutput, ModelFailure> {
        self.steps.push(
            context
                .history
                .iter()
                .map(|message| message.id.clone())
                .collect(),
        );
        Ok(self.outputs.pop_front().expect("unexpected model step"))
    }
}

struct CompleteTools;

impl ToolExecutor for CompleteTools {
    fn execute(
        &mut self,
        _call: &ToolCall,
        _response: Option<&ResolvedRequest>,
        _cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        Ok(ToolOutcome::Complete(json!({"ok":true})))
    }
}

#[derive(Default)]
struct Ids(usize);

impl MessageIds for Ids {
    fn next_message_id(&mut self) -> String {
        self.0 += 1;
        format!("msg_executor_{}", self.0)
    }
}

#[derive(Default)]
struct PersistingPreparer {
    calls: usize,
}

impl StepPreparer for PersistingPreparer {
    fn prepare_step(
        &mut self,
        store: &mut SessionStore,
        session_id: &str,
        now_ms: i64,
        _cancel: &dyn Cancellation,
    ) -> Result<(), ModelFailure> {
        self.calls += 1;
        store
            .record_message(
                NewMessage {
                    id: format!("msg_prepared_{}", self.calls),
                    session_id: session_id.to_owned(),
                    kind: "system".into(),
                    body: json!({"text":format!("prepared {}", self.calls)}),
                    created_at_ms: now_ms,
                },
                now_ms,
            )
            .map_err(|error| ModelFailure::Failed(error.to_string()))?;
        Ok(())
    }
}

struct FailingPreparer(ModelFailure);

impl StepPreparer for FailingPreparer {
    fn prepare_step(
        &mut self,
        _store: &mut SessionStore,
        _session_id: &str,
        _now_ms: i64,
        _cancel: &dyn Cancellation,
    ) -> Result<(), ModelFailure> {
        Err(self.0.clone())
    }
}

fn setup() -> SessionStore {
    let mut store = SessionStore::in_memory().unwrap();
    store
        .create_session(CreateSession {
            id: SESSION.into(),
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
            id: "msg_user".into(),
            session_id: SESSION.into(),
            kind: InboxKind::User,
            payload: json!({"text":"hello"}),
            delivery: Delivery::Queue,
            now_ms: 2,
        })
        .unwrap();
    store
}

fn text_output() -> TurnOutput {
    TurnOutput {
        parts: vec![OutputPart::Text {
            id: "text_1".into(),
            text: "Done".into(),
        }],
        finish_reason: Some("stop".into()),
        ..Default::default()
    }
}

fn tool_output() -> TurnOutput {
    TurnOutput {
        parts: vec![OutputPart::ToolCall {
            id: "call_1".into(),
            name: "read".into(),
            input: json!({}),
        }],
        finish_reason: Some("tool_calls".into()),
        ..Default::default()
    }
}

#[test]
fn prepares_each_model_step_before_the_shared_history_snapshot_and_skips_idle() {
    let mut store = setup();
    let mut model = RecordingModel::new(vec![tool_output(), text_output()]);
    let mut tools = CompleteTools;
    let mut ids = Ids::default();
    let mut preparer = PersistingPreparer::default();
    let mut options = RunOptions::new(3);
    options.max_steps = 2;

    let outcome = Executor {
        store: &mut store,
        model: &mut model,
        tools: &mut tools,
        ids: &mut ids,
    }
    .run_with_preparer(SESSION, options, &NeverCancel, &mut preparer)
    .unwrap();

    assert_eq!(outcome, RunOutcome::Completed { steps: 2 });
    assert_eq!(preparer.calls, 2);
    assert_eq!(model.preflight, model.steps);
    assert_eq!(model.steps[0], vec!["msg_user", "msg_prepared_1"]);
    assert_eq!(model.steps[1].last().unwrap(), "msg_prepared_2");
    assert_eq!(
        model.steps[1]
            .iter()
            .filter(|id| id.starts_with("msg_prepared_"))
            .count(),
        2
    );

    let idle = Executor {
        store: &mut store,
        model: &mut model,
        tools: &mut tools,
        ids: &mut ids,
    }
    .run_with_preparer(SESSION, options, &NeverCancel, &mut preparer)
    .unwrap();
    assert_eq!(idle, RunOutcome::Completed { steps: 0 });
    assert_eq!(preparer.calls, 2);
}

#[test]
fn preparation_failure_uses_model_error_and_preserves_promoted_input_for_retry() {
    let mut store = setup();
    let mut model = RecordingModel::new(vec![text_output()]);
    let mut tools = CompleteTools;
    let mut ids = Ids::default();

    let error = Executor {
        store: &mut store,
        model: &mut model,
        tools: &mut tools,
        ids: &mut ids,
    }
    .run_with_preparer(
        SESSION,
        RunOptions::new(3),
        &NeverCancel,
        &mut FailingPreparer(ModelFailure::Failed("preparation failed".into())),
    )
    .unwrap_err();
    assert!(matches!(error, RunError::Model(message) if message == "preparation failed"));
    assert!(model.steps.is_empty());
    assert_eq!(store.messages(SESSION).unwrap()[0].id, "msg_user");
    assert!(store.recoverable_claims().unwrap().is_empty());

    let outcome = Executor {
        store: &mut store,
        model: &mut model,
        tools: &mut tools,
        ids: &mut ids,
    }
    .run_with_preparer(
        SESSION,
        RunOptions::new(4),
        &NeverCancel,
        &mut PersistingPreparer::default(),
    )
    .unwrap();
    assert_eq!(outcome, RunOutcome::Completed { steps: 1 });
    assert_eq!(
        store
            .messages(SESSION)
            .unwrap()
            .iter()
            .filter(|message| message.id == "msg_user")
            .count(),
        1
    );
}

#[test]
fn cancelled_preparation_interrupts_without_model_request() {
    let mut store = setup();
    let mut model = RecordingModel::new(vec![]);
    let mut tools = CompleteTools;
    let mut ids = Ids::default();

    let outcome = Executor {
        store: &mut store,
        model: &mut model,
        tools: &mut tools,
        ids: &mut ids,
    }
    .run_with_preparer(
        SESSION,
        RunOptions::new(3),
        &NeverCancel,
        &mut FailingPreparer(ModelFailure::Cancelled),
    )
    .unwrap();

    assert_eq!(outcome, RunOutcome::Interrupted { steps: 0 });
    assert!(model.preflight.is_empty());
    assert!(model.steps.is_empty());
    assert_eq!(store.messages(SESSION).unwrap()[0].id, "msg_user");
    assert!(store.recoverable_claims().unwrap().is_empty());
}
