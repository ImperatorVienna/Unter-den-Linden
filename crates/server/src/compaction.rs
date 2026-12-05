//! Admits a durable compaction control and wakes the conversation.

use super::{
    lock_store, new_id, now_ms, Admission, AdmitInbox, ApiError, Delivery, InboxKind, Response,
    ServerState, StoreError,
};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::Json;
use linden_session_store::{SessionInfo, SessionStore};
use serde::Deserialize;
use serde_json::json;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CompactInput {
    id: Option<String>,
    delivery: Option<Delivery>,
}

/// Admits a durable compaction control and wakes a turn for it. `check`
/// confirms, under the run gate, that the session's model can run it.
pub(super) fn admit(
    state: &ServerState,
    session_id: &str,
    input: CompactInput,
    check: impl FnOnce(&ServerState, &SessionStore, &SessionInfo) -> Result<(), ApiError>,
) -> Result<Response, ApiError> {
    let state = state.clone();
    let session_id = session_id.to_owned();
    let item_id = input.id.unwrap_or_else(|| new_id("msg_"));
    let delivery = input.delivery.unwrap_or(Delivery::Steer);
    let admission = {
        // Model/agent switches take the same gate. Keep the model check
        // and admission together so the control is never queued for a model
        // that cannot run after a concurrent switch.
        let _active = state.active.lock().map_err(|_| ApiError::unavailable())?;
        let mut store = lock_store(&state)?;
        let session = store
            .get_session(&session_id)?
            .ok_or_else(|| ApiError::session_not_found(session_id.clone()))?;
        if session.staged_revert {
            return Err(ApiError {
                status: StatusCode::CONFLICT,
                tag: "ConflictError",
                message: "Commit or clear staged revert before compaction",
                id: Some(session_id),
            });
        }
        check(&state, &store, &session)?;
        store.admit_inbox(AdmitInbox {
            id: item_id.clone(),
            session_id: session_id.clone(),
            kind: InboxKind::Compaction,
            payload: json!({}),
            delivery,
            now_ms: now_ms(),
        })?
    };
    let newly_enqueued = matches!(admission, Admission::Enqueued(_));
    let item = match admission {
        Admission::Enqueued(item) | Admission::AlreadyPending(item) => item,
        Admission::AlreadyDelivered(_) => {
            return Err(ApiError::from(StoreError::Conflict(item_id)));
        }
    };
    let public = json!({
        "id": item.id,
        "sessionID": item.session_id,
        "time": {"created": item.created_at_ms},
        "type": "compaction",
        "payload": {},
        "delivery": item.delivery,
    });
    if newly_enqueued {
        state.publish(
            "session.inbox.enqueued",
            json!({
                "inboxID": public["id"],
                "sessionID": session_id,
                "item": {"type":"compaction","payload":{},"delivery":public["delivery"]},
            }),
        );
    }
    // The old endpoint wakes execution itself. This helper waits for an
    // in-flight turn to release its claim before scheduling the control.
    super::prompt_api::wake_pending_prompt(state, session_id, item.id);
    Ok(Json(json!({"data": public})).into_response())
}
