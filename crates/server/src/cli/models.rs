//! The model catalogue at startup: configured runtimes and the gateway
//! catalogue. An unreachable gateway is not fatal; a contradicting one is.

use super::*;

pub(super) fn configured_runtime(
    origin: String,
    bearer: String,
    selected: &TextModel,
    generation: ModelGenerationOptions,
) -> Result<ModelRuntimeConfig, io::Error> {
    let settings = ModelSettings {
        protocol: selected.protocol,
        model_id: selected.id.clone(),
        system: Vec::new(),
        tools: Vec::new(),
        max_output_tokens: None,
    };
    // The Linden gateway catalogue names native Office file input `file`; the
    // core calls it `office`. Both the startup snapshot and the live cloud
    // catalogue pass through here.
    let input_modalities = if selected.input_modalities.is_empty() {
        vec!["text".to_owned()]
    } else {
        selected
            .input_modalities
            .iter()
            .map(|value| {
                if value == "file" {
                    "office".to_owned()
                } else {
                    value.clone()
                }
            })
            .collect()
    };
    ModelRuntimeConfig::new(origin, bearer, settings)
        .and_then(|config| config.with_context_limit(selected.context_limit))
        .and_then(|config| config.with_output_limit(selected.output_limit))
        .and_then(|config| config.with_input_modalities(input_modalities))
        .map(|config| {
            config
                .with_tool_support(selected.tools)
                .with_context_updates(selected.context_update_forms())
                .with_generation_options(generation)
                .with_reasoning_levels(selected.reasoning_levels.clone())
                .with_speed_levels(selected.speed_levels.clone())
        })
        .map_err(|error| {
            io::Error::other(format!("model runtime configuration is invalid: {error}"))
        })
}

pub(super) async fn model_config(
    origin: String,
    id: String,
    protocol: TextProtocol,
    generation: ModelGenerationOptions,
    compaction_buffer: Option<u64>,
) -> Result<StartupModelCatalog, CatalogError> {
    let bearer = env::var("LINDEN_MODEL_BEARER")
        .map_err(|_| io::Error::other("LINDEN_MODEL_BEARER is required with model options"))?;
    let client = GatewayModelClient::new(&origin, bearer.clone())
        .map_err(|_| io::Error::other("model gateway configuration is invalid"))?;
    let catalog = tokio::time::timeout(
        Duration::from_secs(15),
        client.fetch_catalog(&CancellationToken::new()),
    )
    .await
    .map_err(|_| CatalogError::Unavailable("model catalog timed out"))?
    .map_err(|_| CatalogError::Unavailable("model catalog is unavailable"))?;
    let selected = catalog
        .text_model(&id)
        .map_err(|_| io::Error::other("model ID is absent from gateway catalog"))?;
    if selected.protocol != protocol {
        return Err(CatalogError::Invalid(io::Error::other(
            "model protocol differs from gateway catalog",
        )));
    }
    // The CLI's explicit model selects the default. Every other valid text
    // model from that same authenticated gateway is also selectable without
    // consuming an old OpenCode configuration snapshot. Generation flags and
    // compaction reserve belong only to the explicitly named default model:
    // carrying them to another protocol or a no-tool model can make a valid
    // catalog entry fail before reaching the gateway. Unsupported non-default
    // entries are omitted; the requested default must always validate.
    let mut runtimes = BTreeMap::new();
    for entry in catalog.models() {
        let CatalogModel::TextGeneration(model) = entry else {
            continue;
        };
        let is_default = model.id == id;
        let model_generation = if is_default {
            generation.clone()
        } else {
            ModelGenerationOptions::default()
        };
        let configured =
            configured_runtime(origin.clone(), bearer.clone(), model, model_generation);
        let configured = match configured {
            Ok(config) => config,
            Err(error) if is_default => return Err(error.into()),
            Err(_) => continue,
        };
        let configured = match (is_default, compaction_buffer) {
            (true, Some(buffer)) => configured.with_compaction_buffer(buffer),
            _ => configured,
        };
        runtimes.insert(model.id.clone(), configured.with_readable_reasoning(true));
    }
    if !runtimes.contains_key(&id) {
        return Err(CatalogError::Invalid(io::Error::other(
            "model ID is absent from gateway catalog",
        )));
    }
    Ok(StartupModelCatalog {
        default_model_id: id,
        runtimes,
        cloud_source: (origin, bearer),
    })
}

/// Why the startup model catalogue could not be used. An unreachable gateway
/// lets the engine start and read the catalogue later; a configuration that
/// contradicts the gateway stops startup.
pub(super) enum CatalogError {
    Unavailable(&'static str),
    Invalid(io::Error),
}

impl From<io::Error> for CatalogError {
    fn from(error: io::Error) -> Self {
        Self::Invalid(error)
    }
}
pub(super) struct StartupModelCatalog {
    pub(super) default_model_id: String,
    pub(super) runtimes: BTreeMap<String, ModelRuntimeConfig>,
    /// Authenticated gateway model directory used for live catalog refresh.
    pub(super) cloud_source: (String, String),
}

/// Current cloud text models, read from the authenticated gateway directory.
/// Models this core cannot run are left out.
pub(super) async fn cloud_catalog(
    origin: String,
    bearer: String,
) -> Result<BTreeMap<String, ModelRuntimeConfig>, String> {
    let client = GatewayModelClient::new(&origin, bearer.clone())
        .map_err(|_| "model gateway configuration is invalid".to_owned())?;
    let catalog = tokio::time::timeout(
        Duration::from_secs(15),
        client.fetch_catalog(&CancellationToken::new()),
    )
    .await
    .map_err(|_| "model catalog timed out".to_owned())?
    .map_err(|error| format!("model catalog is unavailable: {error:?}"))?;
    let mut runtimes = BTreeMap::new();
    for entry in catalog.models() {
        let CatalogModel::TextGeneration(model) = entry else {
            continue;
        };
        let Ok(config) = configured_runtime(
            origin.clone(),
            bearer.clone(),
            model,
            ModelGenerationOptions::default(),
        ) else {
            continue;
        };
        // Gateway models always ask for readable reasoning: users see what
        // the provider is willing to show.
        runtimes.insert(model.id.clone(), config.with_readable_reasoning(true));
    }
    Ok(runtimes)
}
