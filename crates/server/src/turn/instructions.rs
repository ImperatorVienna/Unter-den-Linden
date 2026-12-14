//! Per-step instruction sources (catalog files, memory, date). A failing
//! source keeps its last value and is reported once per segment.

use super::*;

pub(super) struct InstructionStepPreparer {
    pub(super) catalog: Option<Arc<crate::agent_catalog::AgentCatalog>>,
    pub(super) memory: Option<Arc<linden_feature_memory::MemoryStore>>,
    /// The agent and environment parts of the system prompt for this segment.
    pub(super) segment_sources: Vec<(String, Value)>,
    /// This segment's tools when no per-step refresh exists.
    pub(super) static_tools: Vec<ToolDefinition>,
    pub(super) tools_supported: bool,
    pub(super) declared_tools: Arc<Mutex<Option<DeclaredTools>>>,
    pub(super) baseline: Arc<Mutex<Option<String>>>,
    /// How much of the baseline is the system prompt and memory, for the
    /// context breakdown.
    pub(super) baseline_shares: Arc<BaselineShares>,
    pub(super) clock: Option<Arc<dyn Fn() -> i64 + Send + Sync>>,
    pub(super) refresh: Option<Box<StepRefresh>>,
    pub(super) prepared_tools: Arc<Mutex<Option<RefreshedTools>>>,
    /// Every recorded message is announced live (`session.turn.recorded`),
    /// so a client replaces the run's streamed text with the stored message.
    pub(super) events: ServerState,
    pub(super) run_id: String,
    /// Optional instruction sources already reported unavailable this segment.
    pub(super) reported: HashSet<&'static str>,
}

/// Bytes of the instruction baseline's sources by kind: the agent's system
/// prompt and environment (`core/agent`, `core/environment`) and memory
/// (`core/memory`). The rest is instructions (files, guidance, date).
#[derive(Default)]
pub(super) struct BaselineShares {
    pub(super) system: AtomicU64,
    pub(super) memory: AtomicU64,
}

impl BaselineShares {
    fn record(&self, sources: &[(String, Value)]) {
        let bytes = |keys: &[&str]| {
            let total = sources
                .iter()
                .filter(|(key, _)| keys.contains(&key.as_str()))
                .map(|(_, value)| {
                    value
                        .as_str()
                        .map_or_else(|| value.to_string().len(), str::len)
                })
                .sum::<usize>();
            u64::try_from(total).unwrap_or(u64::MAX)
        };
        self.system.store(
            bytes(&["core/agent", "core/environment"]),
            Ordering::Relaxed,
        );
        self.memory
            .store(bytes(&["core/memory"]), Ordering::Relaxed);
    }
}

impl InstructionStepPreparer {
    /// An optional instruction source could not be read: keep what the
    /// conversation last saw for it, so the prompt does not change, and
    /// report it once per segment.
    pub(super) fn keep_last(
        &mut self,
        store: &SessionStore,
        session_id: &str,
        key: &str,
        feature: &'static str,
        sources: &mut Vec<(String, Value)>,
    ) {
        if let Ok(Some(value)) = store.instruction_current_value(session_id, key) {
            sources.push((key.to_owned(), value));
        }
        if self.reported.insert(feature) {
            report_unavailable(&self.events, session_id, &self.run_id, feature, key);
        }
    }

    pub(super) fn announce(
        &self,
        session_id: &str,
        records: &[linden_session_store::MessageRecord],
    ) {
        for record in records {
            self.events.publish(
                "session.turn.recorded",
                json!({
                    "runID": self.run_id,
                    "sessionID": session_id,
                    "messageID": record.id,
                    "kind": record.kind,
                }),
            );
        }
    }
}

pub(super) fn instruction_date<Tz: chrono::TimeZone>(
    now_ms: i64,
    timezone: &Tz,
) -> Result<String, ModelFailure>
where
    Tz::Offset: fmt::Display,
{
    let instant = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(now_ms)
        .ok_or_else(|| ModelFailure::Failed("trusted instruction date is unavailable".into()))?;
    Ok(instant
        .with_timezone(timezone)
        .format("%a %b %-d %Y")
        .to_string())
}

impl StepPreparer for InstructionStepPreparer {
    fn prepare_step(
        &mut self,
        store: &mut SessionStore,
        session_id: &str,
        now_ms: i64,
        cancel: &dyn Cancellation,
    ) -> Result<(), ModelFailure> {
        if cancel.is_cancelled() {
            return Err(ModelFailure::Cancelled);
        }
        // The model and instruction observer must use one MCP discovery result
        // for this step. Otherwise a live service change could give the model
        // guidance for tools that are no longer in its actual request.
        let refreshed = self
            .refresh
            .as_mut()
            .map(|refresh| refresh(cancel))
            .transpose()?;
        let mut sources: Vec<(String, Value)> = self.segment_sources.clone();
        // The goal is read every step: the model may complete it, or the user
        // may pause or clear it, while the turn runs.
        if let Some(goal) = crate::goal::instruction_value(store, session_id) {
            sources.push((linden_session_store::GOAL_KEY.into(), goal));
        }
        // Tools only accumulate within an epoch: a tool that is no longer
        // available keeps its definition and is listed as unavailable, so the
        // request's tool set never shrinks.
        let current = |key: &str| {
            store
                .instruction_current_value(session_id, key)
                .map_err(|_| ModelFailure::Failed("declared tools are unavailable".into()))
        };
        let prior = current(linden_session_store::TOOLS_KEY)?;
        let mut declared = tools_from_value(prior.as_ref())?
            .into_iter()
            .map(|tool| (tool.name.clone(), tool))
            .collect::<BTreeMap<_, _>>();
        if self.tools_supported {
            let available = refreshed
                .as_ref()
                .map_or(&self.static_tools, |snapshot| &snapshot.definitions);
            for tool in available {
                declared.insert(tool.name.clone(), tool.clone());
            }
            let unavailable = declared
                .keys()
                .filter(|name| !available.iter().any(|tool| &tool.name == *name))
                .cloned()
                .collect::<Vec<_>>();
            sources.push((
                linden_session_store::TOOLS_KEY.into(),
                Value::Array(declared.values().map(tool_value).collect()),
            ));
            if !unavailable.is_empty() {
                sources.push((
                    linden_session_store::TOOL_AVAILABILITY_KEY.into(),
                    json!(unavailable),
                ));
            }
        } else {
            // A model without tools sends none; the declarations stay as they
            // were for when the session returns to a model with tools.
            if let Some(prior) = prior {
                sources.push((linden_session_store::TOOLS_KEY.into(), prior));
            }
            if let Some(unavailable) = current(linden_session_store::TOOL_AVAILABILITY_KEY)? {
                sources.push((
                    linden_session_store::TOOL_AVAILABILITY_KEY.into(),
                    unavailable,
                ));
            }
        }
        if let Some(snapshot) = &refreshed {
            if !snapshot.mcp_guidance.is_empty() {
                sources.push((
                    "core/mcp-guidance".into(),
                    Value::Array(
                        snapshot
                            .mcp_guidance
                            .iter()
                            .map(|(server, instructions)| {
                                json!({"server": server, "instructions": instructions})
                            })
                            .collect(),
                    ),
                ));
            }
        }
        let instructions = self.catalog.as_ref().map(|catalog| {
            catalog
                .live()
                .unwrap_or_else(|_| catalog.startup())
                .instruction_sources()
        });
        match instructions {
            Some(Ok(found)) => sources.extend(found),
            Some(Err(_)) => self.keep_last(
                store,
                session_id,
                "core/instructions",
                "instruction_files",
                &mut sources,
            ),
            None => {}
        }
        match self.memory.as_ref().map(|memory| memory.instruction_text()) {
            Some(Ok(Some(instructions))) => {
                sources.push(("core/memory".into(), Value::String(instructions)));
            }
            Some(Err(_)) => {
                self.keep_last(store, session_id, "core/memory", "memory", &mut sources)
            }
            _ => {}
        }
        let date = instruction_date(
            self.clock.as_ref().map_or(now_ms, |clock| clock()),
            &chrono::Local,
        )?;
        sources.push(("core/date".into(), Value::String(date)));
        // Read durable API entries in the same store step that observes
        // them, after shared sources and in their key order.
        sources.extend(
            store
                .load_active_instruction_entry_sources(session_id)
                .map_err(|_| ModelFailure::Failed("instruction entries are unavailable".into()))?,
        );
        if cancel.is_cancelled() {
            return Err(ModelFailure::Cancelled);
        }
        self.baseline_shares.record(&sources);
        let ordered_keys = sources
            .iter()
            .map(|(key, _): &(String, Value)| key.clone())
            .collect::<Vec<_>>();
        store
            .observe_instruction_sources(session_id, sources, now_ms)
            .map_err(|_| ModelFailure::Failed("trusted instruction observation failed".into()))?;
        let baseline = store
            .render_instruction_initial_for_sources(session_id, &ordered_keys)
            .map_err(|_| {
                ModelFailure::Failed("trusted instruction baseline is unavailable".into())
            })?;
        *self
            .baseline
            .lock()
            .map_err(|_| ModelFailure::Failed("instruction state lock failed".into()))? = baseline;
        let epoch = store
            .instruction_epoch_initial_values(session_id)
            .map_err(|_| ModelFailure::Failed("declared tools are unavailable".into()))?
            .unwrap_or_default();
        *self
            .declared_tools
            .lock()
            .map_err(|_| ModelFailure::Failed("declared tools lock failed".into()))? =
            Some(DeclaredTools {
                epoch: tools_from_value(epoch.get(linden_session_store::TOOLS_KEY))?,
                all: declared.into_values().collect(),
            });
        *self
            .prepared_tools
            .lock()
            .map_err(|_| ModelFailure::Failed("MCP step snapshot lock failed".into()))? = refreshed;
        Ok(())
    }

    fn recorded(&mut self, session_id: &str, records: &[linden_session_store::MessageRecord]) {
        self.announce(session_id, records);
    }

    fn tool_recorded(
        &mut self,
        session_id: &str,
        _assistant_id: &str,
        records: &[linden_session_store::MessageRecord],
    ) {
        self.announce(session_id, records);
    }
}

#[cfg(test)]
mod instruction_date_tests {
    use super::instruction_date;

    #[test]
    fn formats_js_local_date_across_a_timezone_midnight() {
        let timezone = chrono::FixedOffset::east_opt(9 * 60 * 60).unwrap();
        let before = chrono::DateTime::parse_from_rfc3339("2026-11-17T14:59:00Z").unwrap();
        let after = chrono::DateTime::parse_from_rfc3339("2026-11-17T15:01:00Z").unwrap();
        assert_eq!(
            instruction_date(before.timestamp_millis(), &timezone).unwrap(),
            "Tue Nov 17 2026"
        );
        assert_eq!(
            instruction_date(after.timestamp_millis(), &timezone).unwrap(),
            "Wed Nov 18 2026"
        );
    }
}
