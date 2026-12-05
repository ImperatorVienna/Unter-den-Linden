//! Interrupts a local run and optionally wakes pending work.

use super::{lock_store, new_id, public_request, turn, ApiError, ServerState};
use axum::http::StatusCode;
use linden_session_store::{Delivery, InboxItem, InboxKind};
use serde_json::json;
use std::time::{Duration, Instant};

const RESUME_WAKE_WINDOW: Duration = Duration::from_secs(180);

fn next_promotable(items: &[InboxItem]) -> bool {
    if items.iter().any(|item| item.delivery == Delivery::Steer) {
        return true;
    }
    items
        .iter()
        .find(|item| item.delivery == Delivery::Queue)
        .is_some_and(|item| matches!(item.kind, InboxKind::Compaction | InboxKind::Move))
}

fn pending_resume(state: &ServerState, session_id: &str) -> Result<bool, ApiError> {
    let store = lock_store(state)?;
    Ok(next_promotable(&store.inbox(session_id)?))
}

fn ticket_current(state: &ServerState, session_id: &str, ticket: &str) -> Result<bool, ApiError> {
    let scopes = state
        .resume_scopes
        .lock()
        .map_err(|_| ApiError::unavailable())?;
    Ok(scopes
        .get(session_id)
        .is_some_and(|current| current == ticket))
}

fn clear_ticket(state: &ServerState, session_id: &str, ticket: &str) -> Result<(), ApiError> {
    let mut scopes = state
        .resume_scopes
        .lock()
        .map_err(|_| ApiError::unavailable())?;
    if scopes
        .get(session_id)
        .is_some_and(|current| current == ticket)
    {
        scopes.remove(session_id);
    }
    Ok(())
}

fn wake_resumed(state: ServerState, session_id: String, ticket: String) {
    tokio::spawn(async move {
        let deadline = Instant::now() + RESUME_WAKE_WINDOW;
        loop {
            if !ticket_current(&state, &session_id, &ticket).unwrap_or(false) {
                return;
            }
            match pending_resume(&state, &session_id) {
                Ok(true) => {}
                Ok(false) => {
                    let _ = clear_ticket(&state, &session_id, &ticket);
                    return;
                }
                Err(error) => {
                    let _ = clear_ticket(&state, &session_id, &ticket);
                    state.publish(
                        "session.turn.failed",
                        json!({"sessionID":session_id,"message":error.message}),
                    );
                    return;
                }
            }
            match turn::schedule(&state, &session_id) {
                Ok(_) => return,
                Err(error)
                    if error.status == StatusCode::CONFLICT && error.tag == "SessionBusyError" => {}
                Err(error) => {
                    let _ = clear_ticket(&state, &session_id, &ticket);
                    state.publish(
                        "session.turn.failed",
                        json!({"sessionID":session_id,"message":error.message}),
                    );
                    return;
                }
            }
            if Instant::now() >= deadline {
                let _ = clear_ticket(&state, &session_id, &ticket);
                state.publish(
                    "session.turn.failed",
                    json!({"sessionID":session_id,"message":"interrupted input remains pending; retry the turn route"}),
                );
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    });
}

/// Stops the session's current step (or dismisses its parked native
/// question). With `resume`, steered input wakes a new step afterwards.
pub(super) fn interrupt_session(
    state: &ServerState,
    session_id: &str,
    resume: bool,
) -> Result<bool, ApiError> {
    let session_id = session_id.to_owned();
    {
        let store = lock_store(state)?;
        if store.get_session(&session_id)?.is_none() {
            return Err(ApiError::session_not_found(session_id));
        }
    }
    let ticket = if resume && pending_resume(state, &session_id)? {
        Some(new_id("resume_"))
    } else {
        None
    };
    let interrupted = turn::interrupt(state, &session_id, ticket.clone())?;
    // The executor has already released its in-process worker when a native
    // question is parked. The durable request still owns the old conversation
    // drain: interrupt must settle that request and end the execution instead
    // of reporting an idle no-op and leaving the old stream waiting forever.
    let dismissed = {
        let mut store = lock_store(state)?;
        let pending = store.pending_requests(&session_id)?;
        if pending.len() == 1 {
            if let Some(form) = crate::forms::api::info(&pending[0]) {
                let form_id = form["id"]
                    .as_str()
                    .expect("native form projection always has an ID")
                    .to_owned();
                let resolved = if crate::forms::api::compaction_owned(&pending[0]) {
                    store
                        .resolve_compaction_failure_request(
                            &session_id,
                            &pending[0].id,
                            json!({"answers":[["Cancel"]]}),
                            super::now_ms(),
                        )?
                        .0
                } else {
                    store.dismiss_native_question(
                        &session_id,
                        &pending[0].id,
                        &new_id("msg_"),
                        super::now_ms(),
                    )?
                };
                Some((form_id, resolved))
            } else {
                None
            }
        } else {
            None
        }
    };
    if let Some((form_id, resolved)) = &dismissed {
        state.publish(
            "form.cancelled",
            json!({"id":form_id,"sessionID":session_id}),
        );
        state.publish(
            "session.request.resolved",
            json!({"sessionID":session_id,"request":public_request(resolved)}),
        );
        state.publish(
            "session.execution.interrupted",
            json!({"sessionID":session_id,"reason":"user"}),
        );
    }
    if let Some(ticket) = ticket {
        wake_resumed(state.clone(), session_id, ticket);
    }
    Ok(interrupted || dismissed.is_some())
}

#[cfg(test)]
mod tests {
    use super::*;
    use linden_session_store::SessionStore;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pending_resume_wakes_after_finishing_run_releases_gate() {
        use crate::ModelRuntimeConfig;
        use linden_model_adapter::ModelSettings;
        use linden_protocol::TextProtocol;
        use linden_session_store::{AdmitInbox, CreateSession};

        let temp = tempfile::tempdir().unwrap();
        let directory = temp.path().join("ordinary");
        std::fs::create_dir(&directory).unwrap();
        let mut store = SessionStore::open(temp.path().join("sessions.sqlite")).unwrap();
        store
            .create_core_session(
                CreateSession {
                    id: "ses_finishing_interrupt".into(),
                    parent_id: None,
                    directory: Some(directory.to_string_lossy().into_owned()),
                    title: None,
                    permissions: None,
                    metadata: None,
                    now_ms: 1,
                },
                Some((
                    &linden_session_store::SessionWorkspace::default(),
                    &serde_json::json!([]),
                )),
            )
            .unwrap();
        store
            .admit_inbox(AdmitInbox {
                id: "msg_steered_after_final_check".into(),
                session_id: "ses_finishing_interrupt".into(),
                kind: InboxKind::User,
                payload: json!({"text":"send now"}),
                delivery: Delivery::Steer,
                now_ms: 2,
            })
            .unwrap();
        // A refused connection now receives bounded transport retries.
        // Use a non-retryable local response to test the resume wake itself.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}/", listener.local_addr().unwrap());
        let gateway = axum::Router::new().route(
            "/v1/chat/completions",
            axum::routing::post(|| async { StatusCode::BAD_REQUEST }),
        );
        let gateway_worker = tokio::spawn(async move {
            axum::serve(listener, gateway).await.unwrap();
        });
        let state = ServerState::new(store, "fixture-only".into(), origin.clone())
            .unwrap()
            .with_model(
                ModelRuntimeConfig::new(
                    origin,
                    "fixture-only-token",
                    ModelSettings {
                        protocol: TextProtocol::ChatCompletions,
                        model_id: "fixture-model".into(),
                        system: Vec::new(),
                        tools: Vec::new(),
                        max_output_tokens: Some(64),
                    },
                )
                .unwrap(),
            );
        let mut events = state.events.subscribe();
        // Simulate the old worker having made its last inbox check while the
        // process gate remains held. The interrupt wake must survive this gap.
        state
            .active
            .lock()
            .unwrap()
            .insert("ses_finishing_interrupt".into());
        let ticket = new_id("resume_");
        state
            .resume_scopes
            .lock()
            .unwrap()
            .insert("ses_finishing_interrupt".into(), ticket.clone());
        wake_resumed(state.clone(), "ses_finishing_interrupt".into(), ticket);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            lock_store(&state)
                .unwrap()
                .inbox("ses_finishing_interrupt")
                .unwrap()
                .len(),
            1,
        );
        state
            .active
            .lock()
            .unwrap()
            .remove("ses_finishing_interrupt");
        tokio::time::timeout(Duration::from_secs(5), async {
            while !lock_store(&state)
                .unwrap()
                .inbox("ses_finishing_interrupt")
                .unwrap()
                .is_empty()
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let event = events.recv().await.unwrap();
                if event["type"] == "session.turn.finished"
                    || event["type"] == "session.turn.failed"
                {
                    break;
                }
            }
        })
        .await
        .expect("resumed worker did not settle");
        gateway_worker.abort();
    }
}
