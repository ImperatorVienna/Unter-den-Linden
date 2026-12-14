//! The new event stream. Frames with an `id` are durable state invalidations:
//! they replay across reconnects and restarts, and on every connection the
//! client must refetch session metadata, messages, and global forms as needed.
//! Frames without an `id` are live: text and reasoning deltas, step progress
//! and the like, published as they happen and never replayed. A client that
//! falls behind gets `server.live_dropped` in place of the frames it missed.

use super::{lock_store, ApiError, ServerState};
use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::sse::{Event, KeepAlive, Sse};
use futures_util::stream::{self, Stream};
use futures_util::StreamExt;
use linden_session_store::{StateJournalBatch, StateJournalEvent};
use serde_json::json;
use std::collections::VecDeque;
use std::convert::Infallible;
use std::time::Duration;
use tokio::sync::broadcast;

const PAGE: usize = 128;

fn invalidation(event: StateJournalEvent) -> Event {
    let data = json!({
        "id": event.cursor,
        "type": "session.state_invalidated",
        "data": {
            "sessionID": event.session_id,
            "recordType": event.kind,
            "recordID": event.record_id,
        },
    });
    Event::default().id(event.cursor).data(data.to_string())
}

fn resync(cursor: &str) -> Event {
    Event::default().id(cursor).data(
        json!({
            "id": cursor,
            "type": "server.resync_required",
            "data": {"reason": "cursor_unavailable"},
        })
        .to_string(),
    )
}

/// A live frame carries no `id`, in the SSE field or the JSON, so it never
/// moves the client's replay cursor.
fn live(mut event: serde_json::Value) -> Event {
    if let Some(object) = event.as_object_mut() {
        object.remove("id");
    }
    Event::default().data(event.to_string())
}

fn live_dropped(dropped: u64) -> Event {
    Event::default()
        .data(json!({"type":"server.live_dropped","data":{"dropped":dropped}}).to_string())
}

fn read(state: &ServerState, cursor: Option<&str>) -> Result<StateJournalBatch, ApiError> {
    lock_store(state)?
        .journal_since(cursor, PAGE)
        .map_err(Into::into)
}

pub(super) async fn stream(
    State(state): State<ServerState>,
    headers: HeaderMap,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    // Subscribe first so a live frame published while the replay is read is
    // not lost.
    let receiver = state.events.subscribe();
    let resume = headers
        .get("last-event-id")
        .map(|value| value.to_str().unwrap_or(""));
    let batch = read(&state, resume)?;
    let connected = json!({
        "type": "server.connected",
        "data": {"cursor": batch.cursor, "snapshotRequired": true},
    });
    let mut initial = VecDeque::new();
    // A replay connection must not advance the browser's Last-Event-ID to the
    // head before its older invalidations have been delivered.
    let connected_frame = if resume.is_none() {
        Event::default()
            .id(batch.cursor.clone())
            .data(connected.to_string())
    } else {
        Event::default().data(connected.to_string())
    };
    initial.push_back(connected_frame);
    if batch.resync_required {
        initial.push_back(resync(&batch.cursor));
    } else {
        initial.extend(batch.events.into_iter().map(invalidation));
    }
    let cursor = batch.cursor;
    let initial = stream::iter(initial.into_iter().map(Ok));
    let mut interval = tokio::time::interval(Duration::from_millis(250));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let subsequent = stream::unfold(
        (state, cursor, interval, receiver, VecDeque::new()),
        |(state, mut cursor, mut interval, mut receiver, mut pending)| async move {
            loop {
                if let Some(event) = pending.pop_front() {
                    return Some((Ok(event), (state, cursor, interval, receiver, pending)));
                }
                tokio::select! {
                    received = receiver.recv() => match received {
                        Ok(event) => pending.push_back(live(event)),
                        Err(broadcast::error::RecvError::Lagged(dropped)) => {
                            pending.push_back(live_dropped(dropped));
                        }
                        // The server is shutting down.
                        Err(broadcast::error::RecvError::Closed) => return None,
                    },
                    _ = interval.tick() => {
                        // A DB read error terminates the stream. Reconnect with
                        // the last delivered cursor; never advance it on a
                        // failed query.
                        let batch = read(&state, Some(&cursor)).ok()?;
                        cursor = batch.cursor.clone();
                        if batch.resync_required {
                            pending.push_back(resync(&cursor));
                        } else {
                            pending.extend(batch.events.into_iter().map(invalidation));
                        }
                    }
                }
            }
        },
    );
    Ok(Sse::new(initial.chain(subsequent)).keep_alive(KeepAlive::default()))
}
