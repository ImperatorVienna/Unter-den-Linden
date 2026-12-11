//! The model connection a turn runs with: configured runtimes, capabilities
//! (context, media, reasoning), and the conversation model they resolve to.

use super::*;

/// Host-provided model connection. The bearer is never accepted in an HTTP
/// request, returned by an API, included in Debug output, or logged here.
#[derive(Clone)]
pub struct ModelRuntimeConfig {
    pub(super) origin: String,
    pub(super) bearer: String,
    pub(super) local_route: bool,
    pub(crate) settings: ModelSettings,
    pub(crate) generation: ModelGenerationOptions,
    pub(super) readable_reasoning: bool,
    /// Effort levels the catalog verified for this model, and the request
    /// fields of the one a session selected (empty: provider default).
    pub(super) reasoning_levels: Vec<ReasoningLevel>,
    /// Speed levels the catalog verified; their chosen fields join the effort
    /// fields in `reasoning_params` (the two field sets are disjoint).
    pub(super) speed_levels: Vec<ReasoningLevel>,
    pub(super) reasoning_params: serde_json::Map<String, Value>,
    pub(super) turn_timeout: Duration,
    pub(super) retry_policy: RetryPolicy,
    pub(crate) context_limit_tokens: Option<u32>,
    pub(super) output_limit_tokens: Option<u32>,
    pub(crate) supports_tools: Option<bool>,
    pub(super) input_modalities: Option<BTreeSet<String>>,
    pub(crate) auto_compaction: bool,
    pub(crate) compaction_buffer_tokens: Option<u64>,
    pub(super) instruction_clock: Option<Arc<dyn Fn() -> i64 + Send + Sync>>,
    pub(super) context_updates: ContextUpdates,
}

/// A host-selected summary generator for one compaction run. The host
/// validates MCP grants, approval and this net input budget before return.
/// One generator instance serves every rolling chunk in this run.
pub struct ExternalSummaryBackend {
    /// Stable host-owned service identity across retries of one control.
    pub backend_id: String,
    pub input_budget_tokens: u64,
    pub generator: Box<dyn SummaryGenerator + Send>,
}

/// The model the conversation itself uses, as a compaction selector sees it:
/// its catalogue ID and whether it is a local model.
pub struct ConversationModel {
    pub id: String,
    pub local: bool,
}

/// The host chooses exactly one backend at the start of a compaction.
/// A configured but unavailable external service is an error from the
/// selector; it must not be represented as CurrentModel.
pub enum CompactionBackendSelection {
    CurrentModel,
    External(ExternalSummaryBackend),
}

#[derive(Debug)]
pub enum ModelRuntimeError {
    MissingModel,
    ToolsUnavailable,
    InvalidTimeout,
    InvalidContextLimit,
    InvalidInputModalities,
    Transport(TransportError),
}

impl fmt::Display for ModelRuntimeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingModel => f.write_str("model ID must not be empty"),
            Self::ToolsUnavailable => {
                f.write_str("model tools must be injected through the host tool factory")
            }
            Self::InvalidTimeout => f.write_str("model turn timeout must be positive"),
            Self::InvalidContextLimit => f.write_str("model context limit must be positive"),
            Self::InvalidInputModalities => f.write_str("model input modalities are invalid"),
            Self::Transport(error) => write!(f, "model transport configuration: {error}"),
        }
    }
}

impl std::error::Error for ModelRuntimeError {}

/// The catalogue distinguishes PDF from the three OpenXML Office formats.
/// Unknown document MIME types must not inherit either capability.
pub(super) fn media_input_modality(kind: MediaKind, mime: &str) -> Option<&'static str> {
    match kind {
        MediaKind::Image if mime.starts_with("image/") => Some("image"),
        MediaKind::Video if mime.starts_with("video/") => Some("video"),
        MediaKind::Audio if mime.starts_with("audio/") => Some("audio"),
        MediaKind::Document => match mime {
            "application/pdf" => Some("pdf"),
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
            | "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
            | "application/vnd.openxmlformats-officedocument.presentationml.presentation" => {
                Some("office")
            }
            _ => None,
        },
        _ => None,
    }
}

pub(super) fn model_accepts_media(
    modalities: Option<&BTreeSet<String>>,
    kind: MediaKind,
    mime: &str,
) -> bool {
    media_input_modality(kind, mime)
        .is_some_and(|modality| modalities.is_none_or(|allowed| allowed.contains(modality)))
}

impl ModelRuntimeConfig {
    pub fn new(
        origin: impl Into<String>,
        bearer: impl Into<String>,
        settings: ModelSettings,
    ) -> Result<Self, ModelRuntimeError> {
        if settings.model_id.trim().is_empty() {
            return Err(ModelRuntimeError::MissingModel);
        }
        if !settings.tools.is_empty() {
            return Err(ModelRuntimeError::ToolsUnavailable);
        }
        let origin = origin.into();
        let bearer = bearer.into();
        if origin.ends_with("/v1") {
            GatewayModelClient::new_local(&origin, bearer.clone())
                .map_err(ModelRuntimeError::Transport)?;
        } else {
            GatewayModelClient::new(&origin, bearer.clone())
                .map_err(ModelRuntimeError::Transport)?;
        }
        Ok(Self {
            origin,
            bearer,
            local_route: false,
            settings,
            generation: ModelGenerationOptions::default(),
            readable_reasoning: false,
            reasoning_levels: Vec::new(),
            speed_levels: Vec::new(),
            reasoning_params: serde_json::Map::new(),
            turn_timeout: Duration::from_secs(120),
            retry_policy: RetryPolicy::default(),
            context_limit_tokens: None,
            output_limit_tokens: None,
            supports_tools: None,
            input_modalities: None,
            auto_compaction: true,
            compaction_buffer_tokens: None,
            instruction_clock: None,
            context_updates: ContextUpdates::default(),
        })
    }

    /// The trusted desktop host's local model service uses a fixed loopback
    /// route. This cannot be selected by a session or model HTTP payload.
    pub fn with_local_route(mut self) -> Result<Self, ModelRuntimeError> {
        GatewayModelClient::new_local(&self.origin, self.bearer.clone())
            .map_err(ModelRuntimeError::Transport)?;
        if self.settings.protocol != linden_protocol::TextProtocol::ChatCompletions {
            return Err(ModelRuntimeError::Transport(TransportError::InvalidOrigin));
        }
        self.local_route = true;
        self.retry_policy = RetryPolicy::disabled();
        Ok(self)
    }

    pub(crate) fn accepts_selection(&self, selected: &Value) -> bool {
        selected.get("providerID").and_then(Value::as_str) == Some("linden")
            && selected.get("id").and_then(Value::as_str) == Some(self.settings.model_id.as_str())
            && self
                .with_selection(
                    selected.get("variant").and_then(Value::as_str),
                    selected.get("speed").and_then(Value::as_str),
                )
                .is_some()
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Result<Self, ModelRuntimeError> {
        if timeout.is_zero() {
            return Err(ModelRuntimeError::InvalidTimeout);
        }
        self.turn_timeout = timeout;
        Ok(self)
    }

    /// Override bounded model-step retries, primarily for deterministic
    /// loopback fixtures. The transport still enforces its retry safety caps.
    pub fn with_retry_policy(mut self, retry_policy: RetryPolicy) -> Self {
        self.retry_policy = retry_policy;
        self
    }

    /// Set options supplied by the trusted embedding host for ordinary model
    /// steps. The protocol encoder validates them against the selected model
    /// and current tool catalog before any gateway request is sent.
    pub fn with_generation_options(mut self, options: ModelGenerationOptions) -> Self {
        self.generation = options;
        self
    }

    /// The old desktop host supplies this only for a validated Responses model.
    /// The effort levels the gateway catalog publishes for this model.
    pub fn with_reasoning_levels(mut self, levels: Vec<ReasoningLevel>) -> Self {
        self.reasoning_levels = levels;
        self
    }

    /// The speed levels the gateway catalog publishes for this model.
    pub fn with_speed_levels(mut self, levels: Vec<ReasoningLevel>) -> Self {
        self.speed_levels = levels;
        self
    }

    /// This model with a session's effort and speed selection applied. `None`
    /// or "default" (effort) and `None` or "standard" (speed) send no field;
    /// an unpublished level is refused.
    pub(crate) fn with_selection(&self, effort: Option<&str>, speed: Option<&str>) -> Option<Self> {
        let chosen = |levels: &[ReasoningLevel], id: Option<&str>, none: &str| match id {
            None => Some(serde_json::Map::new()),
            Some(id) if id == none => Some(serde_json::Map::new()),
            Some(id) => levels
                .iter()
                .find(|level| level.id == id)
                .map(|level| level.params.clone()),
        };
        let mut params = chosen(&self.reasoning_levels, effort, "default")?;
        params.extend(chosen(&self.speed_levels, speed, "standard")?);
        let mut config = self.clone();
        config.reasoning_params = params;
        Some(config)
    }

    /// Whether this model publishes the speed a selection names.
    pub(crate) fn offers_speed(&self, speed: Option<&str>) -> bool {
        self.with_selection(None, speed).is_some()
    }

    pub fn with_readable_reasoning(mut self, enabled: bool) -> Self {
        self.readable_reasoning = enabled;
        self
    }

    /// Whether the selected model actually supports tool definitions. The host
    /// must obtain this from its model catalogue; false is enforced after each
    /// dynamic MCP refresh, so tools discovered later cannot bypass startup checks.
    pub fn with_tool_support(mut self, supports_tools: bool) -> Self {
        self.supports_tools = Some(supports_tools);
        self
    }

    /// Disable automatic compaction for this host. Manual compaction controls
    /// remain available; this never changes stored conversation history.
    pub fn with_auto_compaction(mut self, enabled: bool) -> Self {
        self.auto_compaction = enabled;
        self
    }

    /// Override the clock used by native dynamic instructions. Production
    /// steps use the executor's observation timestamp.
    pub fn with_instruction_clock(
        mut self,
        clock: impl Fn() -> i64 + Send + Sync + 'static,
    ) -> Self {
        self.instruction_clock = Some(Arc::new(clock));
        self
    }

    /// Set the trusted host's desired reserve before automatic compaction.
    /// A reserve at least as large as the model window uses the default
    /// percentage/minimum rule, matching `compaction_ceiling`.
    /// Append-only context forms from a trusted model catalogue.
    pub fn with_context_updates(mut self, updates: ContextUpdates) -> Self {
        self.context_updates = updates;
        self
    }

    pub fn with_compaction_buffer(mut self, buffer_tokens: u64) -> Self {
        self.compaction_buffer_tokens = Some(buffer_tokens);
        self
    }

    /// Input modalities come only from a trusted model catalogue. Unknown
    /// values fail closed rather than silently accepting media attachments.
    pub fn with_input_modalities(
        mut self,
        modalities: Vec<String>,
    ) -> Result<Self, ModelRuntimeError> {
        let allowed = ["text", "image", "pdf", "office", "video", "audio"];
        if !modalities.iter().any(|item| item == "text")
            || modalities
                .iter()
                .any(|item| !allowed.contains(&item.as_str()))
        {
            return Err(ModelRuntimeError::InvalidInputModalities);
        }
        self.input_modalities = Some(modalities.into_iter().collect());
        Ok(self)
    }

    pub(crate) fn accepts_media_mime(&self, mime: &str) -> bool {
        let kind = if mime.starts_with("image/") {
            MediaKind::Image
        } else if mime.starts_with("video/") {
            MediaKind::Video
        } else if mime.starts_with("audio/") {
            MediaKind::Audio
        } else {
            MediaKind::Document
        };
        model_accepts_media(self.input_modalities.as_ref(), kind, mime)
    }

    /// The selected model's real context limit, provided by the embedding
    /// host. An absent limit does not invent a budget or show a warning.
    pub fn with_context_limit(
        mut self,
        context_limit_tokens: u32,
    ) -> Result<Self, ModelRuntimeError> {
        if context_limit_tokens == 0 {
            return Err(ModelRuntimeError::InvalidContextLimit);
        }
        self.context_limit_tokens = Some(context_limit_tokens);
        Ok(self)
    }

    /// The catalogue's output limit is required for summary capacity planning.
    /// A storage-only host without this value cannot claim compaction works.
    pub fn with_output_limit(
        mut self,
        output_limit_tokens: u32,
    ) -> Result<Self, ModelRuntimeError> {
        if output_limit_tokens == 0 {
            return Err(ModelRuntimeError::InvalidContextLimit);
        }
        self.output_limit_tokens = Some(output_limit_tokens);
        Ok(self)
    }

    /// Auto-titling is an isolated text-only model request. It must not inherit
    /// project instructions, history attachments, or session tools.
    pub(crate) fn generate_title(
        &self,
        prompt: &str,
        cancel: &dyn Cancellation,
    ) -> Result<String, ModelFailure> {
        let mut settings = self.settings.clone();
        settings.system.clear();
        settings.tools.clear();
        settings.max_output_tokens = Some(settings.max_output_tokens.unwrap_or(64).min(64));
        let adapter = if self.local_route {
            HttpModelAdapter::new_local(&self.origin, self.bearer.clone(), settings)
        } else {
            HttpModelAdapter::new(&self.origin, self.bearer.clone(), settings)
        };
        let mut adapter = adapter
            .map_err(|_| ModelFailure::Failed("title model setup failed".into()))?
            .with_retry_policy(self.retry_policy);
        adapter.summarize(prompt, cancel).map(|title| title.text)
    }

    pub(crate) fn title_timeout(&self) -> Duration {
        self.turn_timeout.min(Duration::from_secs(30))
    }
}

impl ServerState {
    /// Add a model to an otherwise storage-only host. The runtime connection
    /// is injected by the embedding application, not supplied by API callers.
    pub fn with_model(mut self, config: ModelRuntimeConfig) -> Self {
        self.model = Some(Arc::new(config));
        self.cloud_models = Arc::new(std::sync::RwLock::new(Arc::new(BTreeMap::new())));
        self
    }

    /// Configure a trusted host selector for each compaction run. HTTP callers
    /// cannot choose a backend. Without a selector, the current model is used.
    /// The host must fail selection when an external service was selected but
    /// is unavailable or unauthorized; the core never silently falls back.
    pub fn with_compaction_selector(
        mut self,
        selector: impl Fn(&SessionInfo, &ConversationModel) -> Result<CompactionBackendSelection, String>
            + Send
            + Sync
            + 'static,
    ) -> Self {
        self.compaction_selector = Some(Arc::new(selector));
        self
    }

    /// Build one authorized router per session and run. The host must register
    /// only tools it actually implements and set workspace roots from its own
    /// grants, never from an untrusted HTTP request.
    pub fn with_tool_factory(
        mut self,
        factory: impl Fn(&SessionInfo, crate::ToolPlaces<'_>) -> Result<ToolRuntime, String>
            + Send
            + Sync
            + 'static,
    ) -> Self {
        self.tool_factory = Some(Arc::new(factory));
        self
    }

    /// Inject one approved MCP runtime into this host. The caller still owns
    /// service registration, connection, and authentication via bridge.runtime().
    pub fn with_mcp_bridge(mut self, bridge: McpToolBridge, handle: Handle) -> Self {
        self.mcp_bridge = Some((bridge, handle));
        self
    }
}

#[cfg(test)]
mod media_modality_tests {
    use super::{model_accepts_media, ModelRuntimeConfig, ModelSettings};
    use linden_protocol::{MediaKind, TextProtocol};
    use std::collections::BTreeSet;

    const DOCX: &str = "application/vnd.openxmlformats-officedocument.wordprocessingml.document";
    const XLSX: &str = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet";
    const PPTX: &str = "application/vnd.openxmlformats-officedocument.presentationml.presentation";

    fn config(modalities: &[&str]) -> ModelRuntimeConfig {
        ModelRuntimeConfig::new(
            "http://127.0.0.1:18888/v1",
            "local-fixture-only",
            ModelSettings {
                protocol: TextProtocol::Responses,
                model_id: "fixture-model".into(),
                system: Vec::new(),
                tools: Vec::new(),
                max_output_tokens: None,
            },
        )
        .unwrap()
        .with_input_modalities(modalities.iter().map(|item| (*item).into()).collect())
        .unwrap()
    }

    #[test]
    fn office_and_pdf_are_separate_catalogue_capabilities_at_prompt_admission() {
        let office = config(&["text", "office"]);
        for mime in [DOCX, XLSX, PPTX] {
            assert!(office.accepts_media_mime(mime));
        }
        assert!(!office.accepts_media_mime("application/pdf"));

        let pdf = config(&["text", "pdf"]);
        assert!(pdf.accepts_media_mime("application/pdf"));
        for mime in [DOCX, XLSX, PPTX] {
            assert!(!pdf.accepts_media_mime(mime));
        }
        assert!(!pdf.accepts_media_mime("application/msword"));
        assert!(!office.accepts_media_mime("application/vnd.ms-excel.sheet.macroenabled.12"));
    }

    #[test]
    fn model_switch_history_check_rejects_unknown_or_mismatched_document_mime() {
        let office = BTreeSet::from(["text".into(), "office".into()]);
        let pdf = BTreeSet::from(["text".into(), "pdf".into()]);
        for mime in [DOCX, XLSX, PPTX] {
            assert!(model_accepts_media(
                Some(&office),
                MediaKind::Document,
                mime
            ));
            assert!(!model_accepts_media(Some(&pdf), MediaKind::Document, mime));
        }
        assert!(model_accepts_media(
            Some(&pdf),
            MediaKind::Document,
            "application/pdf"
        ));
        assert!(!model_accepts_media(
            Some(&office),
            MediaKind::Document,
            "application/pdf"
        ));
        assert!(!model_accepts_media(
            Some(&office),
            MediaKind::Document,
            "application/msword"
        ));
        assert!(!model_accepts_media(
            None,
            MediaKind::Document,
            "application/msword"
        ));
        assert!(!model_accepts_media(
            Some(&office),
            MediaKind::Document,
            "image/png"
        ));
        assert!(!model_accepts_media(Some(&office), MediaKind::Image, DOCX));
    }
}
