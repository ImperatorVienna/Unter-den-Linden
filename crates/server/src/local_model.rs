//! Trusted old desktop local text models. The host supplies only a loopback
//! service endpoint and secret at startup; model IDs come from that service's
//! bounded catalog, never from a session request or editable config file.

use super::{ApiError, ModelRuntimeConfig, ServerState};
use axum::{extract::State, Json};
use linden_model_adapter::ModelSettings;
use linden_model_http::GatewayModelClient;
use linden_protocol::{CatalogModel, TextProtocol};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tokio_util::sync::CancellationToken;

pub(super) struct LocalModelService {
    origin: String,
    bearer: String,
}

impl ServerState {
    /// The host's startup JSON declares this fixed service. The endpoint
    /// must already have passed the parser's exact local-v1 loopback check.
    pub fn with_local_model_service(
        mut self,
        origin: String,
        bearer: String,
    ) -> Result<Self, &'static str> {
        GatewayModelClient::new_local(&origin, bearer.clone())
            .map_err(|_| "local model service is invalid")?;
        self.local_model_service = Some(Arc::new(LocalModelService { origin, bearer }));
        Ok(self)
    }

    pub(super) async fn refresh_local_models(&self) -> Result<(), ApiError> {
        let Some(service) = &self.local_model_service else {
            return Ok(());
        };
        let client = GatewayModelClient::new_local(&service.origin, service.bearer.clone())
            .map_err(|_| ApiError::unavailable_reason("Local model service is unavailable"))?;
        let catalog = client
            .fetch_catalog(&CancellationToken::new())
            .await
            .map_err(|_| ApiError::unavailable_reason("Local model catalog is unavailable"))?;
        let mut fresh = BTreeMap::new();
        for entry in catalog.models() {
            let CatalogModel::TextGeneration(model) = entry else {
                return Err(ApiError::unavailable_reason(
                    "Local model catalog is invalid",
                ));
            };
            if model.protocol != TextProtocol::ChatCompletions
                || model.provider != "local"
                || !model.accepts_input("text")
            {
                return Err(ApiError::unavailable_reason(
                    "Local model catalog is invalid",
                ));
            }
            let config = ModelRuntimeConfig::new(
                service.origin.clone(),
                service.bearer.clone(),
                ModelSettings {
                    protocol: TextProtocol::ChatCompletions,
                    model_id: model.id.clone(),
                    system: Vec::new(),
                    tools: Vec::new(),
                    max_output_tokens: None,
                },
            )
            .and_then(ModelRuntimeConfig::with_local_route)
            .and_then(|config| config.with_context_limit(model.context_limit))
            .and_then(|config| config.with_output_limit(model.output_limit))
            .and_then(|config| config.with_input_modalities(model.input_modalities.clone()))
            .map(|config| config.with_tool_support(model.tools))
            .map_err(|_| ApiError::unavailable_reason("Local model catalog is invalid"))?;
            fresh.insert(model.id.clone(), Arc::new(config));
        }
        *self
            .local_models
            .lock()
            .map_err(|_| ApiError::unavailable())? = fresh;
        Ok(())
    }
}

/// The client polls this route after its workspace writes the
/// local-model list. Refresh from the host service, then project only names.
pub(super) async fn list(State(state): State<ServerState>) -> Result<Json<Value>, ApiError> {
    let local_unavailable = state.refresh_local_models().await.is_err();
    if local_unavailable {
        // A missing optional local service must not hide usable cloud models.
        // Drop stale local IDs so selecting one still requires a fresh catalog.
        state
            .local_models
            .lock()
            .map_err(|_| ApiError::unavailable())?
            .clear();
        if state.cloud_models().is_empty() {
            return Err(ApiError::unavailable_reason(
                "Local model catalog is unavailable",
            ));
        }
    }
    let cloud = state.cloud_models();
    let mut data = cloud
        .keys()
        .map(|id| json!({"providerID":"linden","modelID":id,"id":id}))
        .collect::<Vec<_>>();
    data.extend(
        state
            .local_models
            .lock()
            .map_err(|_| ApiError::unavailable())?
            .keys()
            .map(|id| json!({"providerID":"local","modelID":id,"id":id})),
    );
    let mut body = json!({"data":data});
    if state.local_model_service.is_some() {
        body["localStatus"] = json!(if local_unavailable {
            "unavailable"
        } else {
            "available"
        });
    }
    Ok(Json(body))
}

/// Separate storage ensures a local ID cannot override a cloud ID.
pub(super) fn empty_local_catalog() -> Arc<Mutex<BTreeMap<String, Arc<ModelRuntimeConfig>>>> {
    Arc::new(Mutex::new(BTreeMap::new()))
}
