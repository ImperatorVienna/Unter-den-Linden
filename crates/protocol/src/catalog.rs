use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::HashSet;
use std::fmt;

/// The three text protocols advertised by the current Linden gateway.
/// Non-text services use their own protocols and are intentionally absent here.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TextProtocol {
    ChatCompletions,
    Responses,
    Messages,
}

impl TextProtocol {
    pub const fn gateway_path(self) -> &'static str {
        match self {
            Self::ChatCompletions => "/v1/chat/completions",
            Self::Responses => "/v1/responses",
            Self::Messages => "/v1/messages",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct TextModel {
    /// Official model ID as returned by the gateway; case is significant.
    pub id: String,
    pub name: String,
    pub provider: String,
    pub protocol: TextProtocol,
    pub context_limit: u32,
    pub output_limit: u32,
    pub tools: bool,
    #[serde(default)]
    pub input_modalities: Vec<String>,
    /// File policy is carried through until a typed policy is implemented.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_rules: Option<Value>,
    /// Thinking-effort levels the gateway verified for this model, in display
    /// order. Choosing none sends the provider default with no effort field.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reasoning_levels: Vec<ReasoningLevel>,
    /// Speed levels the gateway verified for this model (faster or slower
    /// processing tiers), same shape as effort levels with their own fields.
    /// Choosing none sends the provider's standard speed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub speed_levels: Vec<ReasoningLevel>,
    /// Append-only context forms the gateway enabled for this model:
    /// `system_messages`, `inline_tools`. Unknown names are ignored, so a
    /// newer gateway can list forms this core does not use yet.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub context_updates: Vec<String>,
    /// In-memory setting from the strictly parsed old desktop snapshot. Live
    /// gateway catalogs cannot set it through JSON deserialization.
    #[serde(skip)]
    pub responses_reasoning_summary_auto: bool,
}

/// Top-level request fields an effort level may set. Everything else in the
/// upstream body (model, messages, tools, limits, streaming) stays core-owned.
pub const REASONING_PARAM_KEYS: [&str; 5] = [
    "reasoning",
    "reasoning_effort",
    "thinking",
    "output_config",
    "enable_thinking",
];

/// Top-level request fields a speed level may set (`service_tier`, Messages
/// `speed`); disjoint from the effort fields, so both choices merge.
pub const SPEED_PARAM_KEYS: [&str; 2] = ["service_tier", "speed"];

/// One thinking-effort level and the request fields that select it for this
/// model's protocol, e.g. `{"reasoning":{"effort":"high"}}` for Responses or
/// `{"reasoning_effort":"high"}` for Chat Completions. The gateway catalog is
/// the mapping's only source; the core merges `params` into the request body.
#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReasoningLevel {
    pub id: String,
    pub params: Map<String, Value>,
}

impl ReasoningLevel {
    fn valid(&self, keys: &[&str]) -> bool {
        let mut bytes = self.id.bytes();
        self.id.len() <= 32
            && self.id != "default"
            && matches!(bytes.next(), Some(b) if b.is_ascii_lowercase() || b.is_ascii_digit())
            && bytes
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'))
            && !self.params.is_empty()
            && self.params.keys().all(|key| keys.contains(&key.as_str()))
            && serde_json::to_vec(&self.params).is_ok_and(|bytes| bytes.len() <= 1024)
    }
}

impl TextModel {
    /// The request-side form of `context_updates`. Tool additions in place
    /// need system messages to carry them.
    pub fn context_update_forms(&self) -> crate::ContextUpdates {
        let has = |name: &str| self.context_updates.iter().any(|item| item == name);
        let system_messages = has("system_messages");
        crate::ContextUpdates {
            system_messages,
            inline_tools: system_messages && has("inline_tools"),
        }
    }

    /// The old desktop maps an absent or empty input list to text-only.
    pub fn accepts_input(&self, modality: &str) -> bool {
        if self.input_modalities.is_empty() {
            modality == "text"
        } else {
            self.input_modalities.iter().any(|value| value == modality)
        }
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
pub struct NonTextModel {
    pub id: String,
    pub name: String,
    pub provider: String,
    pub category: String,
}

/// Only text entries have routing semantics in this core. Other categories are
/// retained as generic metadata so a mixed gateway catalog remains parseable.
#[derive(Clone, Debug, PartialEq)]
pub enum CatalogModel {
    TextGeneration(TextModel),
    NonText(NonTextModel),
}

impl CatalogModel {
    pub fn id(&self) -> &str {
        match self {
            Self::TextGeneration(model) => &model.id,
            Self::NonText(model) => &model.id,
        }
    }

    pub fn provider(&self) -> &str {
        match self {
            Self::TextGeneration(model) => &model.provider,
            Self::NonText(model) => &model.provider,
        }
    }

    pub fn name(&self) -> &str {
        match self {
            Self::TextGeneration(model) => &model.name,
            Self::NonText(model) => &model.name,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Catalog {
    models: Vec<CatalogModel>,
}

#[derive(Debug)]
pub enum CatalogError {
    InvalidJson(serde_json::Error),
    InvalidModelId(String),
    DuplicateModelId(String),
    InvalidName(String),
    EmptyProvider(String),
    InvalidLimits(String),
    InvalidReasoning(String),
    UnknownModel(String),
    NotTextModel(String),
}

impl fmt::Display for CatalogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidJson(_) => f.write_str("invalid gateway model catalog JSON"),
            Self::InvalidModelId(id) => write!(f, "invalid model ID: {id}"),
            Self::DuplicateModelId(id) => write!(f, "duplicate model ID: {id}"),
            Self::InvalidName(id) => write!(f, "model has an invalid name: {id}"),
            Self::EmptyProvider(id) => write!(f, "model has an empty provider: {id}"),
            Self::InvalidLimits(id) => write!(f, "model has invalid context/output limits: {id}"),
            Self::InvalidReasoning(id) => write!(f, "model has invalid reasoning levels: {id}"),
            Self::UnknownModel(id) => write!(f, "unknown model ID: {id}"),
            Self::NotTextModel(id) => write!(f, "model is not text generation: {id}"),
        }
    }
}

impl std::error::Error for CatalogError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::InvalidJson(error) => Some(error),
            _ => None,
        }
    }
}

#[derive(Deserialize)]
struct CatalogResponse {
    data: Vec<Value>,
}

impl Catalog {
    /// Parse only bytes explicitly supplied by the caller. This never discovers
    /// configuration or contacts the gateway itself.
    pub fn from_gateway_json(bytes: &[u8]) -> Result<Self, CatalogError> {
        let response: CatalogResponse =
            serde_json::from_slice(bytes).map_err(CatalogError::InvalidJson)?;
        let models = response
            .data
            .into_iter()
            .map(|entry| {
                let category: String =
                    serde_json::from_value(entry.get("category").cloned().unwrap_or(Value::Null))
                        .map_err(CatalogError::InvalidJson)?;
                if category == "text_generation" {
                    serde_json::from_value::<TextModel>(entry)
                        .map(CatalogModel::TextGeneration)
                        .map_err(CatalogError::InvalidJson)
                } else {
                    serde_json::from_value::<NonTextModel>(entry)
                        .map(CatalogModel::NonText)
                        .map_err(CatalogError::InvalidJson)
                }
            })
            .collect::<Result<Vec<_>, _>>()?;
        Self::new(models)
    }

    pub fn new(models: Vec<CatalogModel>) -> Result<Self, CatalogError> {
        let mut ids = HashSet::new();
        for model in &models {
            let id = model.id();
            if !valid_model_id(id) {
                return Err(CatalogError::InvalidModelId(id.to_owned()));
            }
            if !ids.insert(id) {
                return Err(CatalogError::DuplicateModelId(id.to_owned()));
            }
            if model.name().is_empty() || model.name().encode_utf16().count() > 200 {
                return Err(CatalogError::InvalidName(id.to_owned()));
            }
            if model.provider().is_empty() {
                return Err(CatalogError::EmptyProvider(id.to_owned()));
            }
            if let CatalogModel::TextGeneration(text) = model {
                if text.context_limit == 0
                    || text.output_limit == 0
                    || text.output_limit > text.context_limit
                {
                    return Err(CatalogError::InvalidLimits(id.to_owned()));
                }
                let mut levels = HashSet::new();
                if text.reasoning_levels.len() > 8
                    || text.reasoning_levels.iter().any(|level| {
                        !level.valid(&REASONING_PARAM_KEYS) || !levels.insert(level.id.as_str())
                    })
                {
                    return Err(CatalogError::InvalidReasoning(id.to_owned()));
                }
                let mut speeds = HashSet::new();
                if text.speed_levels.len() > 8
                    || text.speed_levels.iter().any(|level| {
                        !level.valid(&SPEED_PARAM_KEYS) || !speeds.insert(level.id.as_str())
                    })
                {
                    return Err(CatalogError::InvalidReasoning(id.to_owned()));
                }
            }
        }
        Ok(Self { models })
    }

    pub fn models(&self) -> &[CatalogModel] {
        &self.models
    }

    pub fn text_model(&self, id: &str) -> Result<&TextModel, CatalogError> {
        match self.models.iter().find(|model| model.id() == id) {
            Some(CatalogModel::TextGeneration(model)) => Ok(model),
            Some(CatalogModel::NonText(_)) => Err(CatalogError::NotTextModel(id.to_owned())),
            None => Err(CatalogError::UnknownModel(id.to_owned())),
        }
    }

    pub fn gateway_route(&self, id: &str) -> Result<GatewayRoute<'_>, CatalogError> {
        let model = self.text_model(id)?;
        Ok(GatewayRoute {
            model_id: &model.id,
            protocol: model.protocol,
            path: model.protocol.gateway_path(),
        })
    }
}

/// Routing metadata only; credentials and transport are owned by the host.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GatewayRoute<'a> {
    pub model_id: &'a str,
    pub protocol: TextProtocol,
    pub path: &'static str,
}

fn valid_model_id(id: &str) -> bool {
    if id.is_empty() || id.len() > 128 {
        return false;
    }
    let mut bytes = id.bytes();
    matches!(bytes.next(), Some(b) if b.is_ascii_alphanumeric())
        && bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

#[cfg(test)]
mod tests {
    use super::*;

    const CATALOG: &str = r#"{"data":[
      {"id":"deepseek-chat","name":"DeepSeek Chat","category":"text_generation","provider":"deepseek","protocol":"chat_completions","context_limit":65536,"output_limit":8192,"tools":true,"input_modalities":["text","image"]},
      {"id":"claude-sonnet","name":"Claude Sonnet","category":"text_generation","provider":"anthropic","protocol":"messages","context_limit":200000,"output_limit":8192,"tools":true},
      {"id":"gpt-6","name":"GPT 6","category":"text_generation","provider":"openai","protocol":"responses","context_limit":128000,"output_limit":16384,"tools":true},
      {"id":"art","name":"Image","category":"image_generation","provider":"image-provider","protocol":"images","input_modalities":["text"]}
    ]}"#;

    #[test]
    fn routes_catalog_protocols_without_changing_official_model_ids() {
        let catalog = Catalog::from_gateway_json(CATALOG.as_bytes()).unwrap();
        assert_eq!(
            catalog.gateway_route("deepseek-chat").unwrap().path,
            "/v1/chat/completions"
        );
        assert_eq!(
            catalog.gateway_route("claude-sonnet").unwrap().path,
            "/v1/messages"
        );
        assert_eq!(
            catalog.gateway_route("gpt-6").unwrap().path,
            "/v1/responses"
        );
        assert_eq!(catalog.gateway_route("gpt-6").unwrap().model_id, "gpt-6");
        assert!(matches!(
            catalog.gateway_route("art"),
            Err(CatalogError::NotTextModel(_))
        ));
        assert!(matches!(
            catalog.gateway_route("gpt-6-alias"),
            Err(CatalogError::UnknownModel(_))
        ));
    }

    #[test]
    fn missing_modalities_fall_back_to_text_only_like_existing_desktop() {
        let catalog = Catalog::from_gateway_json(CATALOG.as_bytes()).unwrap();
        let model = catalog.text_model("claude-sonnet").unwrap();
        assert!(model.accepts_input("text"));
        assert!(!model.accepts_input("image"));
        assert!(catalog
            .text_model("deepseek-chat")
            .unwrap()
            .accepts_input("image"));
    }

    #[test]
    fn mixed_catalog_keeps_unknown_non_text_metadata_without_routing_it() {
        let unknown = CATALOG.replace("image_generation", "future_non_text");
        let catalog = Catalog::from_gateway_json(unknown.as_bytes()).unwrap();
        assert!(matches!(
            &catalog.models()[3],
            CatalogModel::NonText(NonTextModel { category, .. }) if category == "future_non_text"
        ));
        assert!(matches!(
            catalog.gateway_route("art"),
            Err(CatalogError::NotTextModel(_))
        ));
    }

    #[test]
    fn malformed_catalog_does_not_select_a_model() {
        let bad = CATALOG.replace("\"protocol\":\"responses\"", "\"protocol\":\"images\"");
        assert!(matches!(
            Catalog::from_gateway_json(bad.as_bytes()),
            Err(CatalogError::InvalidJson(_))
        ));
        let duplicate = CATALOG.replace("\"id\":\"art\"", "\"id\":\"gpt-6\"");
        assert!(matches!(
            Catalog::from_gateway_json(duplicate.as_bytes()),
            Err(CatalogError::DuplicateModelId(_))
        ));
        let bad_limit = CATALOG.replace("\"output_limit\":8192", "\"output_limit\":999999");
        assert!(matches!(
            Catalog::from_gateway_json(bad_limit.as_bytes()),
            Err(CatalogError::InvalidLimits(_))
        ));
    }

    #[test]
    fn model_id_matches_gateway_catalog_rule() {
        assert!(valid_model_id("DeepSeek.V4_1-Flash"));
        assert!(!valid_model_id("/model"));
        assert!(!valid_model_id("model#variant"));
        assert!(!valid_model_id("模型"));
        assert!(!valid_model_id(&"x".repeat(129)));
    }
}
