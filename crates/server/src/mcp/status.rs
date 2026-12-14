//! Session-aware, read-only MCP status for a new client. A status response is
//! informational; tool discovery and invocation recheck the live host grants.

use crate::{lock_store, ApiError, ServerState};
use axum::extract::{rejection::QueryRejection, Path, Query, State};
use axum::Json;
use linden_mcp_runtime::{ConnectionState, ServerStatus};
use linden_session_store::{SessionInfo, SessionMode};
use serde_json::{json, Value};
use std::collections::HashSet;
use std::path::{Path as FilePath, PathBuf};

fn runtime_status(status: &ServerStatus) -> Value {
    match status.state {
        ConnectionState::Ready => json!({"status":"connected"}),
        ConnectionState::Disabled => json!({"status":"disabled"}),
        ConnectionState::Disconnected | ConnectionState::Connecting => {
            json!({"status":"pending"})
        }
        ConnectionState::AuthorizationRequired => {
            json!({"status":"needs_auth","error":"MCP authorization required"})
        }
        ConnectionState::DiscoveryFailed => {
            json!({"status":"failed","error":"MCP tool discovery failed"})
        }
        ConnectionState::Failed => json!({"status":"failed","error":"MCP connection failed"}),
    }
}

fn live_grants(state: &ServerState, session: &SessionInfo, agent: Option<&str>) -> HashSet<String> {
    // Explore and Ask use no MCP services.
    if matches!(agent, Some("explore" | "ask")) {
        return HashSet::new();
    }
    // A core work session may have a saved directory but no current host lease.
    // Match the model-step precondition before presenting any service as usable.
    if session.mode == SessionMode::Work && !matches!(agent, Some("chat" | "office")) {
        let root = PathBuf::from(&session.directory);
        let trusted_root = state
            .prompt_attachment_roots
            .as_ref()
            .is_some_and(|roots| roots(session).iter().any(|allowed| allowed == &root));
        let current_lease = state
            .pre_session_work_grants
            .as_ref()
            .is_some_and(|grants| grants.current_grant(&root).is_some());
        if !trusted_root || !current_lease {
            return HashSet::new();
        }
    }
    let mut granted = state
        .mcp_service_grants
        .as_ref()
        .map(|policy| policy(session).service_ids())
        .unwrap_or_default();
    let engineering_agent = agent == Some("engineering");
    if !engineering_agent {
        let chat = state
            .chat_mcp_service_grants
            .as_ref()
            .map(|policy| policy(session).service_ids())
            .unwrap_or_default();
        granted.retain(|id| id == "linden_folder" || id == "linden_browser" || chat.contains(id));
    }
    granted
}

pub(crate) async fn list(
    State(state): State<ServerState>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let (session, archived) = {
        let store = lock_store(&state)?;
        let session = store
            .get_session(&id)?
            .ok_or_else(|| ApiError::session_not_found(id.clone()))?;
        if !matches!(session.mode, SessionMode::Chat | SessionMode::Work) {
            return Err(ApiError::unavailable_reason(
                "Session MCP status requires a classified core session",
            ));
        }
        let archived = store.session_archive_at_ms(&id)?.is_some();
        (session, archived)
    };
    let Some((bridge, _)) = &state.mcp_bridge else {
        return Ok(Json(
            json!({"data":{"sessionID":id,"mode":session.mode,"services":[]}}),
        ));
    };
    // A registry may also have explicit static grants loaded by the trusted
    // host rather than a directory registration. Snapshot runtime states, but
    // only add those names if the current session grant contains them.
    let runtime_statuses = if state.private_mcp_list.is_none() {
        bridge.runtime().statuses().await
    } else {
        Vec::new()
    };
    let registry_listing = state.private_mcp_list.is_none() && state.mcp_registry.is_some();
    let runtime_only_listing = state.private_mcp_list.is_none() && state.mcp_registry.is_none();
    let mut services = if let Some(private) = &state.private_mcp_list {
        private.list_account().await?
    } else if let Some(registry) = &state.mcp_registry {
        registry
            .list_for_session(FilePath::new(&session.directory))
            .await
            .into_iter()
            .map(|row| json!({"name":row["name"],"status":row["status"]}))
            .collect::<Vec<_>>()
    } else {
        runtime_statuses
            .iter()
            .map(|status| json!({"name":status.id,"status":runtime_status(status)}))
            .collect::<Vec<_>>()
    };
    // A status read may await the runtime. Re-read the session and live policy
    // after those awaits, so an observed move/delete/archive cannot reuse the
    // previous session's grant snapshot.
    let (latest, agent) = {
        let store = lock_store(&state)?;
        let latest = store
            .get_session(&id)?
            .ok_or_else(|| ApiError::session_not_found(id.clone()))?;
        let latest_archived = store.session_archive_at_ms(&id)?.is_some();
        if latest != session || latest_archived != archived {
            return Err(ApiError::unavailable_reason(
                "Session MCP status changed during the request",
            ));
        }
        let agent = store.session_state(&id)?.agent;
        (latest, agent)
    };
    let granted = if archived {
        HashSet::new()
    } else {
        live_grants(&state, &latest, agent.as_deref())
    };
    if runtime_only_listing {
        // A bare runtime has no account or directory projection. Only reveal
        // the services this exact session currently has permission to use.
        services.retain(|row| {
            row["name"]
                .as_str()
                .is_some_and(|name| granted.contains(name))
        });
    }
    if registry_listing {
        let listed = services
            .iter()
            .filter_map(|row| row["name"].as_str().map(str::to_owned))
            .collect::<HashSet<_>>();
        services.extend(
            runtime_statuses
                .iter()
                .filter(|status| granted.contains(&status.id) && !listed.contains(&status.id))
                .map(|status| json!({"name":status.id,"status":runtime_status(status)})),
        );
    }
    for row in &mut services {
        let name = row["name"]
            .as_str()
            .ok_or_else(ApiError::unavailable)?
            .to_owned();
        let connected = row["status"]["status"] == "connected";
        row["granted"] = json!(granted.contains(&name));
        row["canExposeTools"] = json!(granted.contains(&name) && connected);
    }
    services.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    Ok(Json(json!({
        "data":{"sessionID":id,"mode":session.mode,"services":services}
    })))
}

/// The engine's MCP services and their status. The host manages them over the
/// control channel; whether a conversation may call one is decided per step.
pub(crate) async fn list_global(
    State(state): State<ServerState>,
    query: Result<Query<crate::mcp::registry::LocationQuery>, QueryRejection>,
) -> Result<Json<Value>, ApiError> {
    crate::mcp::registry::list(State(state), query).await
}
