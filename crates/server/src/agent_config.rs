//! Read-only projection of the exact old-host agent settings document. This
//! intentionally omits provider credentials, request headers and unrelated
//! configuration that the old settings editor does not need to verify writes.
use super::{ApiError, ServerState};
use axum::{extract::State, Json};
use serde_json::{json, Map, Value};

pub(super) async fn get(State(state): State<ServerState>) -> Result<Json<Value>, ApiError> {
    if !state.has_cloud_models() && state.local_model_service.is_none() {
        return Err(ApiError::unavailable_reason(
            "Agent configuration requires a configured model runtime",
        ));
    }
    let catalog = state.agent_catalog.as_deref().ok_or_else(|| {
        ApiError::unavailable_reason("Agent configuration requires executable agents")
    })?;
    let Some((path, document)) = catalog.document().map_err(|_| {
        ApiError::unavailable_reason("Agent configuration is invalid or unavailable")
    })?
    else {
        return Ok(Json(json!([])));
    };
    let root = document
        .as_object()
        .ok_or_else(|| ApiError::unavailable_reason("Agent configuration is invalid"))?;
    let mut info = Map::new();
    if let Some(agents) = root.get("agents").and_then(Value::as_object) {
        let mut projected = Map::new();
        for (id, raw) in agents {
            let Some(agent) = raw.as_object() else {
                continue;
            };
            let mut fields = Map::new();
            for key in [
                "disabled",
                "mode",
                "hidden",
                "model",
                "steps",
                "description",
                "system",
                "permissions",
            ] {
                if let Some(value) = agent.get(key) {
                    fields.insert(key.into(), value.clone());
                }
            }
            projected.insert(id.clone(), Value::Object(fields));
        }
        info.insert("agents".into(), Value::Object(projected));
    }
    if let Some(depth) = root
        .get("experimental")
        .and_then(Value::as_object)
        .and_then(|object| object.get("subagent_depth"))
    {
        info.insert("experimental".into(), json!({"subagent_depth":depth}));
    }
    Ok(Json(json!([{"type":"document","path":path,"info":info}])))
}
