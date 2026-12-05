use linden_executor::{
    compaction::{run_compaction, CompactionRequest, SummaryGenerator},
    Cancellation, Executor, MessageIds, ModelClient, ModelContext, ModelFailure, ModelPreflight,
    NeverCancel, ResolvedRequest, RunError, RunOptions, RunOutcome, ToolCall, ToolExecutor,
    ToolFailure, ToolOutcome,
};
use linden_feature_compaction::CompactionModel;
use linden_protocol::{OutputPart, TurnOutput};
use linden_session_store::{
    AdmitInbox, CreateSession, Delivery, InboxKind, NewMessage, SessionStore,
};
use serde_json::json;
use std::collections::VecDeque;

const SESSION: &str = "ses_auto_compaction";

struct PreflightModel {
    decisions: VecDeque<Result<ModelPreflight, ModelFailure>>,
    seen_ids: Vec<Vec<String>>,
    steps: usize,
}

impl PreflightModel {
    fn new(decisions: Vec<Result<ModelPreflight, ModelFailure>>) -> Self {
        Self {
            decisions: decisions.into(),
            seen_ids: Vec::new(),
            steps: 0,
        }
    }
}

impl ModelClient for PreflightModel {
    fn preflight(
        &mut self,
        context: ModelContext<'_>,
        _cancel: &dyn Cancellation,
    ) -> Result<ModelPreflight, ModelFailure> {
        self.seen_ids.push(
            context
                .history
                .iter()
                .map(|record| record.id.clone())
                .collect(),
        );
        self.decisions
            .pop_front()
            .expect("unexpected preflight call")
    }

    fn step(
        &mut self,
        _context: ModelContext<'_>,
        _cancel: &dyn Cancellation,
    ) -> Result<TurnOutput, ModelFailure> {
        self.steps += 1;
        Ok(TurnOutput {
            parts: vec![OutputPart::Text {
                id: "text_1".into(),
                text: "Answer after compaction".into(),
            }],
            finish_reason: Some("stop".into()),
            ..Default::default()
        })
    }
}

struct NoTools;
impl ToolExecutor for NoTools {
    fn execute(
        &mut self,
        _call: &ToolCall,
        _response: Option<&ResolvedRequest>,
        _cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        panic!("no tool execution expected")
    }
}

#[derive(Default)]
struct Ids(usize);
impl MessageIds for Ids {
    fn next_message_id(&mut self) -> String {
        self.0 += 1;
        format!("msg_auto_{}", self.0)
    }
}

struct FakeSummary;
impl SummaryGenerator for FakeSummary {
    fn summarize(
        &mut self,
        _prompt: &str,
        _cancel: &dyn Cancellation,
    ) -> Result<linden_executor::compaction::GeneratedSummary, ModelFailure> {
        Ok(linden_executor::compaction::GeneratedSummary::from_host(
            "The old question was answered.",
        ))
    }
}

fn setup() -> SessionStore {
    let mut store = SessionStore::in_memory().unwrap();
    store
        .create_session(CreateSession {
            id: SESSION.into(),
            parent_id: None,
            directory: Some("/tmp/auto-compaction".into()),
            title: None,
            permissions: None,
            metadata: None,
            now_ms: 1,
        })
        .unwrap();
    for (id, kind, text) in [
        ("msg_old_user", "user", "old question"),
        ("msg_old_assistant", "assistant", "old answer"),
    ] {
        store
            .record_message(
                NewMessage {
                    id: id.into(),
                    session_id: SESSION.into(),
                    kind: kind.into(),
                    body: if kind == "assistant" {
                        json!({"executor":{"version":1},"parts":[{"type":"text","text":text}],"finish_reason":"stop"})
                    } else {
                        json!({"text": text})
                    },
                    created_at_ms: 2,
                },
                2,
            )
            .unwrap();
    }
    store
        .admit_inbox(AdmitInbox {
            id: "msg_new_user".into(),
            session_id: SESSION.into(),
            kind: InboxKind::User,
            payload: json!({"text":"latest question"}),
            delivery: Delivery::Queue,
            now_ms: 3,
        })
        .unwrap();
    store
}

fn run(
    store: &mut SessionStore,
    model: &mut PreflightModel,
    tools: &mut NoTools,
    ids: &mut Ids,
) -> Result<RunOutcome, RunError> {
    Executor {
        store,
        model,
        tools,
        ids,
    }
    .run(SESSION, RunOptions::new(4), &NeverCancel)
}

fn selected_model() -> CompactionModel {
    CompactionModel {
        provider_id: "mock".into(),
        id: "mock-model".into(),
        name: "Mock Model".into(),
        context: 8_192,
        output: 1_024,
    }
}

#[test]
fn preflight_promotes_queued_user_and_persists_control_before_model_step() {
    let mut store = setup();
    let mut model = PreflightModel::new(vec![Ok(ModelPreflight::NeedsCompaction)]);
    let mut tools = NoTools;
    let mut ids = Ids::default();

    let control = match run(&mut store, &mut model, &mut tools, &mut ids).unwrap() {
        RunOutcome::AwaitingControl { item, steps } => {
            assert_eq!(steps, 0);
            item
        }
        other => panic!("unexpected outcome: {other:?}"),
    };

    assert_eq!(control.kind, InboxKind::Compaction);
    assert_eq!(control.delivery, Delivery::Steer);
    assert_eq!(model.steps, 0);
    assert_eq!(
        model.seen_ids,
        vec![vec![
            "msg_old_user".to_owned(),
            "msg_old_assistant".to_owned(),
            "msg_new_user".to_owned()
        ]]
    );
    assert_eq!(
        store
            .messages(SESSION)
            .unwrap()
            .iter()
            .map(|record| record.kind.as_str())
            .collect::<Vec<_>>(),
        vec!["user", "assistant", "user"]
    );
    assert_eq!(store.inbox(SESSION).unwrap(), vec![control]);
    assert_eq!(store.recoverable_claims().unwrap().len(), 1);
}

#[test]
fn retry_returns_same_control_without_repromoting_or_rechecking_model_then_resumes() {
    let mut store = setup();
    let mut model = PreflightModel::new(vec![
        Ok(ModelPreflight::NeedsCompaction),
        Ok(ModelPreflight::Ready),
    ]);
    let mut tools = NoTools;
    let mut ids = Ids::default();

    let control = match run(&mut store, &mut model, &mut tools, &mut ids).unwrap() {
        RunOutcome::AwaitingControl { item, .. } => item,
        other => panic!("unexpected outcome: {other:?}"),
    };
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids).unwrap(),
        RunOutcome::AwaitingControl {
            item: control.clone(),
            steps: 0
        }
    );
    assert_eq!(model.seen_ids.len(), 1);
    assert_eq!(model.steps, 0);
    assert_eq!(store.messages(SESSION).unwrap().len(), 3);
    assert_eq!(store.inbox(SESSION).unwrap().len(), 1);

    run_compaction(
        &mut store,
        CompactionRequest {
            control: &control,
            summary_id: "msg_summary",
            current_model: &selected_model(),
            external: None,
            now_ms: 5,
        },
        &mut FakeSummary,
        &NeverCancel,
    )
    .unwrap();
    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids).unwrap(),
        RunOutcome::Completed { steps: 1 }
    );
    assert_eq!(model.steps, 1);
    assert!(store.inbox(SESSION).unwrap().is_empty());
    assert_eq!(
        store
            .messages(SESSION)
            .unwrap()
            .iter()
            .map(|record| record.kind.as_str())
            .collect::<Vec<_>>(),
        vec!["user", "assistant", "user", "compaction", "assistant"]
    );
    assert!(store.recoverable_claims().unwrap().is_empty());
}

#[test]
fn cancelled_preflight_keeps_promoted_input_and_releases_claim_without_control() {
    let mut store = setup();
    let mut model = PreflightModel::new(vec![Err(ModelFailure::Cancelled)]);
    let mut tools = NoTools;
    let mut ids = Ids::default();

    assert_eq!(
        run(&mut store, &mut model, &mut tools, &mut ids).unwrap(),
        RunOutcome::Interrupted { steps: 0 }
    );
    assert_eq!(model.steps, 0);
    assert_eq!(store.messages(SESSION).unwrap().len(), 3);
    assert!(store.inbox(SESSION).unwrap().is_empty());
    assert!(store.recoverable_claims().unwrap().is_empty());
}

#[test]
fn failed_preflight_keeps_promoted_input_and_releases_claim_without_control() {
    let mut store = setup();
    let mut model = PreflightModel::new(vec![Err(ModelFailure::Failed("mock failure".into()))]);
    let mut tools = NoTools;
    let mut ids = Ids::default();

    assert!(matches!(
        run(&mut store, &mut model, &mut tools, &mut ids),
        Err(RunError::Model(error)) if error == "mock failure"
    ));
    assert_eq!(model.steps, 0);
    assert_eq!(store.messages(SESSION).unwrap().len(), 3);
    assert!(store.inbox(SESSION).unwrap().is_empty());
    assert!(store.recoverable_claims().unwrap().is_empty());
}
