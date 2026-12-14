//! The model client a turn steps with: streaming progress, the per-step tool
//! refresh, and trim and compaction decisions.

use super::*;

/// What a model step has streamed so far, kept so that a stopped reply
/// leaves its partial text in the conversation.
pub(super) struct StepProgress {
    pub(super) message_id: String,
    pub(super) started_ms: i64,
    pub(super) text_ordinals: BTreeMap<String, usize>,
    pub(super) reasoning_ordinals: BTreeMap<String, usize>,
    pub(super) text_parts: BTreeMap<usize, String>,
    pub(super) reasoning_parts: BTreeMap<usize, String>,
}

impl StepProgress {
    pub(super) fn ordinal(ordinals: &mut BTreeMap<String, usize>, id: &str) -> usize {
        let next = ordinals.len();
        *ordinals.entry(id.to_owned()).or_insert(next)
    }

    pub(super) fn record_event(&mut self, event: &OutputEvent) {
        match event {
            OutputEvent::TextStart { id } => {
                Self::ordinal(&mut self.text_ordinals, id);
            }
            OutputEvent::ReasoningStart { id } => {
                Self::ordinal(&mut self.reasoning_ordinals, id);
            }
            OutputEvent::TextEnd { id, text } => {
                let ordinal = Self::ordinal(&mut self.text_ordinals, id);
                if let Some(text) = text {
                    self.text_parts.insert(ordinal, text.clone());
                }
            }
            OutputEvent::ReasoningEnd { id, text, .. } => {
                let ordinal = Self::ordinal(&mut self.reasoning_ordinals, id);
                if let Some(text) = text {
                    self.reasoning_parts.insert(ordinal, text.clone());
                }
            }
            OutputEvent::TextDelta { id, text } => {
                let ordinal = Self::ordinal(&mut self.text_ordinals, id);
                self.text_parts.entry(ordinal).or_default().push_str(text);
            }
            OutputEvent::ReasoningDelta { id, text } => {
                let ordinal = Self::ordinal(&mut self.reasoning_ordinals, id);
                self.reasoning_parts
                    .entry(ordinal)
                    .or_default()
                    .push_str(text);
            }
            _ => {}
        }
    }

    pub(super) fn streamed_parts(&self) -> impl Iterator<Item = (&'static str, &String)> {
        self.reasoning_parts
            .values()
            .filter(|text| !text.is_empty())
            .map(|text| ("reasoning", text))
            .chain(
                self.text_parts
                    .values()
                    .filter(|text| !text.is_empty())
                    .map(|text| ("text", text)),
            )
    }

    /// The stopped step in the executor's own format: what streamed so far,
    /// finished as `interrupted`. Nothing is recorded when nothing streamed.
    pub(super) fn interrupted_step(
        &self,
        session_id: &str,
        model_id: Option<&str>,
        provider_id: Option<&str>,
    ) -> Option<NewMessage> {
        let parts = self
            .streamed_parts()
            .map(|(kind, text)| match kind {
                "reasoning" => {
                    json!({"type":"reasoning","id":null,"text":text,"continuation":null})
                }
                _ => json!({"type":"text","id":null,"text":text}),
            })
            .collect::<Vec<_>>();
        if parts.is_empty() {
            return None;
        }
        let mut executor = json!({"version":1});
        if let Some(model_id) = model_id.filter(|id| !id.is_empty()) {
            executor["model_id"] = json!(model_id);
            if let Some(provider_id) = provider_id.filter(|id| !id.is_empty()) {
                executor["provider_id"] = json!(provider_id);
            }
        }
        Some(NewMessage {
            id: self.message_id.clone(),
            session_id: session_id.to_owned(),
            kind: "assistant".into(),
            body: json!({
                "executor":executor,
                "parts":parts,
                "finish_reason":"interrupted",
                "usage":null,
                "cost":0.0,
                "time":{"completed":now_ms().max(self.started_ms)}
            }),
            created_at_ms: self.started_ms,
        })
    }
}
pub(super) struct GuardedModel {
    pub(super) origin: String,
    pub(super) bearer: String,
    pub(super) local_route: bool,
    pub(super) settings: ModelSettings,
    pub(super) static_system: Vec<String>,
    pub(super) instruction_baseline: Arc<Mutex<Option<String>>>,
    /// How much of the instruction baseline is system prompt and memory.
    pub(super) baseline_shares: Arc<BaselineShares>,
    pub(super) generation: ModelGenerationOptions,
    pub(super) readable_reasoning: bool,
    pub(super) reasoning_params: serde_json::Map<String, Value>,
    pub(super) retry_policy: RetryPolicy,
    pub(super) prepared_tools: Arc<Mutex<Option<RefreshedTools>>>,
    pub(super) declared_tools: Arc<Mutex<Option<DeclaredTools>>>,
    /// Includes tools appended after an epoch that started with no tools.
    pub(super) can_call_tools: bool,
    pub(super) dynamic_tools: bool,
    pub(super) context_updates: ContextUpdates,
    pub(super) stream_state: ServerState,
    pub(super) work_lease: Option<WorkLeaseBinding>,
    pub(super) session_id: String,
    pub(super) run_id: String,
    pub(super) capture_progress: bool,
    /// The partial step a stopped reply leaves behind.
    pub(super) interrupted_step: Option<NewMessage>,
    pub(super) context_limit_tokens: Option<u32>,
    pub(super) supports_tools: Option<bool>,
    pub(super) input_modalities: Option<BTreeSet<String>>,
    pub(super) auto_compaction: bool,
    /// Ask mode: requests carry the history from the latest user message on.
    pub(super) latest_question_only: bool,
    pub(super) compaction_buffer_tokens: Option<u64>,
    pub(super) compaction_width_permille: Option<u16>,
    /// The last successful step's prefix fingerprint, from its adapter.
    pub(super) reasoning_binding: Option<String>,
}

impl GuardedModel {
    /// Whether the next request, with long tool outputs trimmed, fills at most
    /// half of the working window: the next compaction is then far away.
    pub(super) fn trim_suffices(&self, history: &[linden_session_store::MessageRecord]) -> bool {
        let Some(last) = history.last() else {
            return false;
        };
        let mut trimmed = history.to_vec();
        trimmed.push(linden_session_store::MessageRecord {
            id: "msg_trim_estimate".into(),
            session_id: last.session_id.clone(),
            kind: "compaction".into(),
            body: json!({
                "text": TRIM_NOTICE,
                "reason": "auto",
                "trim": {"version": 1, "through_seq": last.seq},
                "resume_pending": false,
                "time": {"completed": last.created_at_ms},
            }),
            seq: last.seq + 1,
            created_at_ms: last.created_at_ms,
        });
        let window = ModelWindow {
            input: 0,
            context: self.context_limit_tokens.map(u64::from).unwrap_or(0),
        };
        crate::session_budget::estimate_budget(
            &trimmed,
            &self.settings,
            &self.generation,
            window,
            BudgetSettings {
                auto: true,
                buffer: self.compaction_buffer_tokens,
                width_permille: self.compaction_width_permille,
            },
        )
        .is_ok_and(|budget| {
            budget
                .ceiling
                .is_some_and(|ceiling| budget.used <= ceiling / 2)
        })
    }

    pub(super) fn refresh_instruction_system(&mut self) -> Result<(), ModelFailure> {
        let baseline = self
            .instruction_baseline
            .lock()
            .map_err(|_| ModelFailure::Failed("instruction state lock failed".into()))?;
        self.settings.system = self.static_system.clone();
        if let Some(text) = baseline.as_deref().filter(|text| !text.is_empty()) {
            self.settings.system.push(text.to_owned());
        }
        Ok(())
    }

    pub(super) fn ensure_work_lease(&self) -> Result<(), ModelFailure> {
        if self
            .work_lease
            .as_ref()
            .is_some_and(|lease| !lease.is_current())
        {
            return Err(ModelFailure::Failed(
                "Work directory lease is unavailable".into(),
            ));
        }
        Ok(())
    }

    pub(super) fn refresh_tools(&mut self, cancel: &dyn Cancellation) -> Result<(), ModelFailure> {
        if cancel.is_cancelled() {
            return Err(ModelFailure::Cancelled);
        }
        let refreshed = self
            .prepared_tools
            .lock()
            .map_err(|_| ModelFailure::Failed("MCP step snapshot lock failed".into()))?
            .take();
        if self.dynamic_tools && refreshed.is_none() {
            return Err(ModelFailure::Failed(
                "MCP step snapshot is unavailable".into(),
            ));
        }
        let declared = self
            .declared_tools
            .lock()
            .map_err(|_| ModelFailure::Failed("declared tools lock failed".into()))?
            .take()
            .ok_or_else(|| ModelFailure::Failed("declared tools are unavailable".into()))?;
        // The epoch's declared tools are the top-level set; tools added later
        // travel in instruction notices (see `resolve_context_updates`).
        self.can_call_tools = self.supports_tools != Some(false) && !declared.all.is_empty();
        self.settings.tools = if self.supports_tools == Some(false) {
            Vec::new()
        } else {
            declared.epoch
        };
        let mcp_names = refreshed
            .as_ref()
            .map(|tools| {
                tools
                    .mcp_services
                    .iter()
                    .flat_map(|(_, definitions)| definitions.iter().map(|tool| tool.name.clone()))
                    .collect::<HashSet<_>>()
            })
            .unwrap_or_default();
        self.record_context_parts(&mcp_names);
        if let Some(tools) = refreshed {
            publish_mcp_failures(
                &self.stream_state,
                &self.session_id,
                &self.run_id,
                tools.failures,
            );
            // The budget is advisory: a failed estimate is not published.
            if let Some(Ok(budget)) = self.context_limit_tokens.map(|context_limit| {
                definition_budget(
                    self.settings.protocol,
                    &declared.all,
                    &tools.mcp_services,
                    context_limit,
                )
            }) {
                self.stream_state
                    .publish_mcp_budget(&self.session_id, &self.run_id, budget);
            }
        }
        Ok(())
    }
}

impl GuardedModel {
    /// What the next request carries besides the conversation, by kind, as
    /// advisory token estimates (wire bytes / 3, like the budget estimate).
    /// The context indicator shows them beside the measured total; the
    /// messages are the rest of that total.
    fn record_context_parts(&self, mcp_names: &HashSet<String>) {
        let tokens = |bytes: usize| u64::try_from(bytes.div_ceil(3)).unwrap_or(u64::MAX);
        let static_system = self.static_system.iter().map(String::len).sum::<usize>();
        let baseline = self
            .instruction_baseline
            .lock()
            .ok()
            .and_then(|text| text.as_ref().map(String::len))
            .unwrap_or(0);
        let share = |value: &AtomicU64| {
            usize::try_from(value.load(Ordering::Relaxed)).unwrap_or(usize::MAX)
        };
        // Source sizes are measured before rendering; the rendered baseline
        // also holds their framing, which counts as instructions.
        let agent = share(&self.baseline_shares.system).min(baseline);
        let memory = share(&self.baseline_shares.memory).min(baseline - agent);
        let (mcp, builtin): (Vec<_>, Vec<_>) = self
            .settings
            .tools
            .iter()
            .cloned()
            .partition(|tool| mcp_names.contains(&tool.name));
        let wire = |tools: &[ToolDefinition]| {
            estimate_tool_wire(self.settings.protocol, tools)
                .map(|estimate| u64::try_from(estimate.estimated_tokens).unwrap_or(u64::MAX))
                .unwrap_or(0)
        };
        self.stream_state.record_context_parts(
            &self.session_id,
            json!({
                "model_id": self.settings.model_id,
                "system": tokens(static_system + agent),
                "instructions": tokens(baseline - agent - memory),
                "memory": tokens(memory),
                "tools": wire(&builtin),
                "mcp_tools": wire(&mcp),
            }),
        );
    }
}

/// The history from the latest user message on: the current question, this
/// turn's steps and the instruction notices after it. Notices from before it
/// belong to an earlier epoch (Ask mode starts one per question).
pub(super) fn from_latest_question(
    history: &[linden_session_store::MessageRecord],
) -> &[linden_session_store::MessageRecord] {
    let start = history
        .iter()
        .rposition(|message| message.kind == "user")
        .unwrap_or(0);
    &history[start..]
}

impl GuardedModel {
    fn request_context<'a>(&self, context: ModelContext<'a>) -> ModelContext<'a> {
        if self.latest_question_only {
            ModelContext {
                session: context.session,
                history: from_latest_question(context.history),
            }
        } else {
            context
        }
    }
}

impl ModelClient for GuardedModel {
    fn selected_model_id(&self) -> Option<&str> {
        Some(&self.settings.model_id)
    }

    /// The same provider names model selections use.
    fn selected_provider_id(&self) -> Option<&str> {
        Some(if self.local_route { "local" } else { "linden" })
    }

    fn reasoning_binding(&self) -> Option<&str> {
        self.reasoning_binding.as_deref()
    }

    fn preflight(
        &mut self,
        context: ModelContext<'_>,
        cancel: &dyn Cancellation,
    ) -> Result<ModelPreflight, ModelFailure> {
        if cancel.is_cancelled() {
            return Err(ModelFailure::Cancelled);
        }
        let context = self.request_context(context);
        self.ensure_work_lease()?;
        self.refresh_instruction_system()?;
        self.refresh_tools(cancel)?;
        if !self.auto_compaction || self.context_limit_tokens.is_none() {
            return Ok(ModelPreflight::Ready);
        }
        let can_trim = trim_candidate(context.history, 0);
        if !(auto_compaction_candidate(context.history) || can_trim) {
            return Ok(ModelPreflight::Ready);
        }
        // A single large tool result should not be replayed for many steps
        // just because the model has a very large context window. Trim through
        // a new epoch before the next request, keeping its prefix append-only.
        if can_trim && trim_candidate(context.history, REPLAY_TOOL_RESULT_LIMIT_BYTES) {
            return Ok(ModelPreflight::NeedsCompaction);
        }
        let window = ModelWindow {
            input: 0,
            context: self.context_limit_tokens.map(u64::from).unwrap_or(0),
        };
        let budget = match crate::session_budget::estimate_budget(
            context.history,
            &self.settings,
            &self.generation,
            window,
            BudgetSettings {
                auto: self.auto_compaction,
                buffer: self.compaction_buffer_tokens,
                width_permille: self.compaction_width_permille,
            },
        ) {
            Ok(budget) => budget,
            Err(_) => return Ok(ModelPreflight::Ready),
        };
        if budget.at_auto_compaction_threshold() {
            Ok(ModelPreflight::NeedsCompaction)
        } else {
            Ok(ModelPreflight::Ready)
        }
    }

    fn step(
        &mut self,
        context: ModelContext<'_>,
        cancel: &dyn Cancellation,
    ) -> Result<linden_protocol::TurnOutput, ModelFailure> {
        let context = self.request_context(context);
        self.ensure_work_lease()?;
        // A model switch can make earlier media unsupported even when the
        // latest prompt was valid. Check the final projected history before
        // sending any request so the gateway is never asked to accept media
        // outside the selected model's trusted catalogue capabilities.
        let projected = project_history(context.history)
            .map_err(|_| ModelFailure::Failed("session history cannot be projected".into()))?;
        for message in projected {
            for part in message.content {
                if let ContentPart::Media(media) = part {
                    if !model_accepts_media(
                        self.input_modalities.as_ref(),
                        media.kind,
                        &media.mime_type,
                    ) {
                        return Err(ModelFailure::Failed(
                            "selected model does not accept media in session history".into(),
                        ));
                    }
                }
            }
        }
        // Executor calls preflight immediately before this step. Reuse that
        // exact tool snapshot so the budget decision and encoded request agree.
        // Invocation still revalidates a tool before any side effect.
        let allow_tools = self.can_call_tools;
        let stream_state = self.stream_state.clone();
        let stream_session_id = self.session_id.clone();
        let stream_run_id = self.run_id.clone();
        self.interrupted_step = None;
        let step_progress = self.capture_progress.then(|| {
            Arc::new(Mutex::new(StepProgress {
                message_id: new_id("msg_"),
                started_ms: now_ms(),
                text_ordinals: BTreeMap::new(),
                reasoning_ordinals: BTreeMap::new(),
                text_parts: BTreeMap::new(),
                reasoning_parts: BTreeMap::new(),
            }))
        });
        let progress_events = step_progress.clone();
        let adapter = if self.local_route {
            HttpModelAdapter::new_local(&self.origin, self.bearer.clone(), self.settings.clone())
        } else {
            HttpModelAdapter::new(&self.origin, self.bearer.clone(), self.settings.clone())
        };
        let mut adapter = adapter
            .map_err(|error| ModelFailure::Failed(error.to_string()))?
            .with_generation_options(self.generation.clone())
            .with_readable_reasoning(self.readable_reasoning)
            .with_reasoning_params(self.reasoning_params.clone())
            .with_context_updates(self.context_updates)
            .with_tool_additions(self.supports_tools != Some(false))
            .with_retry_policy(self.retry_policy)
            .on_event(move |event| {
                if let Some(progress) = &progress_events {
                    if let Ok(mut progress) = progress.lock() {
                        progress.record_event(&event);
                    }
                }
                if let Some(frame) = output_event_data(event) {
                    stream_state.publish(
                        "session.turn.output",
                        json!({
                            "runID": stream_run_id,
                            "sessionID": stream_session_id,
                            "event": frame
                        }),
                    );
                }
            });
        self.reasoning_binding = None;
        let output = adapter.step(context, cancel);
        if output.is_ok() {
            self.reasoning_binding = adapter.reasoning_binding().map(str::to_owned);
        }
        if matches!(&output, Err(ModelFailure::Cancelled)) {
            if let Some(progress) = &step_progress {
                let progress = progress
                    .lock()
                    .map_err(|_| ModelFailure::Failed("assistant progress lock failed".into()))?;
                self.interrupted_step = progress.interrupted_step(
                    &self.session_id,
                    self.selected_model_id(),
                    self.selected_provider_id(),
                );
            }
        }
        let output = output?;
        if !allow_tools
            && output
                .parts
                .iter()
                .any(|part| matches!(part, OutputPart::ToolCall { .. }))
        {
            return Err(ModelFailure::Failed(
                "model requested a tool but this host has no tool executor".into(),
            ));
        }
        Ok(output)
    }
}

/// Where a trim-only compaction stands in place of a summary.
pub(super) const TRIM_NOTICE: &str =
    "Long tool outputs earlier in this conversation were shortened to their start and end.";
pub(super) const REPLAY_TOOL_RESULT_LIMIT_BYTES: usize = 64 * 1024;

/// Whether trimming would shorten a tool result the next request still
/// carries in full (every compaction trims those it saw). Never right after
/// a compaction.
pub(super) fn trim_candidate(
    history: &[linden_session_store::MessageRecord],
    min_result_bytes: usize,
) -> bool {
    if history.last().is_none_or(|item| item.kind == "compaction") {
        return false;
    }
    let after = |pointer: &str, field: &str| {
        history
            .iter()
            .rev()
            .find(|message| message.kind == "compaction" && message.body.get(field).is_some())
            .and_then(|record| record.body.pointer(pointer))
            .and_then(Value::as_i64)
            .unwrap_or(0)
    };
    let visible_from =
        after("/checkpoint/source_last_seq", "checkpoint").max(after("/trim/through_seq", "trim"));
    history.iter().any(|message| {
        message.kind == "tool"
            && message.seq > visible_from
            && message.body.get("result").is_some_and(|result| {
                (min_result_bytes == 0 || result.to_string().len() > min_result_bytes)
                    && linden_feature_compaction::has_long_text(result)
            })
    })
}

pub(super) fn auto_compaction_candidate(history: &[linden_session_store::MessageRecord]) -> bool {
    let Some(latest_user) = history
        .iter()
        .rposition(|message| matches!(message.kind.as_str(), "user" | "synthetic"))
    else {
        return false;
    };
    let Some(cutoff) = latest_user.checked_sub(1) else {
        return false;
    };
    let through_seq = history[cutoff].seq;
    let previous = history
        .iter()
        .rev()
        .find(|message| message.kind == "compaction" && message.body.get("checkpoint").is_some());
    let previous_through = previous
        .and_then(|record| record.body.pointer("/checkpoint/through_seq"))
        .and_then(Value::as_i64)
        .unwrap_or(0);
    if previous_through >= through_seq
        || history.last().is_some_and(|item| item.kind == "compaction")
    {
        return false;
    }
    let effective = history.iter().filter(|message| {
        message.seq > previous_through
            && message.seq <= through_seq
            && message.kind != "system"
            && message.kind != "compaction"
    });
    // The preflight budget still refuses an unmeasured request with media.
    // A provider's explicit context-overflow error can, however, compact this
    // old prefix using content-neutral attachment placeholders.
    previous.is_some() || effective.into_iter().next().is_some()
}

impl SummaryGenerator for GuardedModel {
    fn summarize(
        &mut self,
        prompt: &str,
        cancel: &dyn Cancellation,
    ) -> Result<GeneratedSummary, ModelFailure> {
        let mut settings = self.settings.clone();
        settings.tools.clear();
        let adapter = if self.local_route {
            HttpModelAdapter::new_local(&self.origin, self.bearer.clone(), settings)
        } else {
            HttpModelAdapter::new(&self.origin, self.bearer.clone(), settings)
        };
        let mut adapter = adapter
            .map_err(|error| ModelFailure::Failed(error.to_string()))?
            .with_readable_reasoning(self.readable_reasoning)
            .with_retry_policy(self.retry_policy);
        adapter.summarize(prompt, cancel)
    }
}

#[cfg(test)]
mod compaction_candidate_tests {
    use super::auto_compaction_candidate;
    use linden_session_store::MessageRecord;
    use serde_json::{json, Value};

    fn record(seq: i64, kind: &str, body: Value) -> MessageRecord {
        MessageRecord {
            id: format!("msg_{seq}"),
            session_id: "ses_media".into(),
            kind: kind.into(),
            body,
            seq,
            created_at_ms: seq,
        }
    }

    #[test]
    fn latest_question_keeps_only_its_turn() {
        let history = [
            record(1, "user", json!({"text":"first"})),
            record(2, "assistant", json!({"parts":[]})),
            record(3, "user", json!({"text":"second"})),
            record(4, "assistant", json!({"parts":[]})),
            record(5, "tool", json!({"result":{}})),
        ];
        let kept = super::from_latest_question(&history);
        assert_eq!(
            kept.iter().map(|record| record.seq).collect::<Vec<_>>(),
            [3, 4, 5]
        );
        assert!(super::from_latest_question(&[]).is_empty());
    }

    #[test]
    fn explicit_overflow_can_compact_older_media_but_not_latest_only_media() {
        let latest = record(
            2,
            "user",
            json!({"text":"new request","parts":[
                {"type":"text","text":"new request"},
                {"type":"media","kind":"image","mime_type":"image/png","location":"data:image/png;base64,bmV3"}
            ]}),
        );
        assert!(!auto_compaction_candidate(std::slice::from_ref(&latest)));
        let history = [
            record(
                1,
                "user",
                json!({"text":"old request","files":[
                    {"mime":"application/pdf","data":"b2xk"}
                ]}),
            ),
            latest,
        ];
        assert!(auto_compaction_candidate(&history));
    }
}
