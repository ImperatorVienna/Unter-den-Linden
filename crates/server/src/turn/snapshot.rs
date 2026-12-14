//! Git snapshots before and after a run, which back change review and revert
//! (coding features).

use super::*;

// Git snapshots before and after a run back change review and revert, which
// are coding features.
pub(super) fn begin_git_snapshot(state: &ServerState, session_id: &str) -> Result<(), String> {
    let (directory, pending, _permit) = {
        let store = state
            .store
            .lock()
            .map_err(|_| "Session store lock failed")?;
        let session = store
            .get_session(session_id)
            .map_err(|error| error.to_string())?
            .ok_or("Session not found")?;
        let agent = store
            .session_state(session_id)
            .map_err(|error| error.to_string())?
            .agent;
        if matches!(session.mode, SessionMode::Chat | SessionMode::Unclassified)
            || crate::agent_catalog::folderless_agent(agent.as_deref())
            || crate::workspace::awaiting_first_folder(state, &session)
        {
            return Ok(());
        }
        // Snapshot reads and writes need the same exact host-issued lease as
        // model tools. A session directory by itself grants no file access.
        let lease = core_work_lease(state, &session);
        let Some(lease) = lease else {
            if session.mode == SessionMode::Work {
                return Err("Work directory lease is unavailable".into());
            }
            return Ok(());
        };
        let permit = lease
            .grants
            .acquire_exact(&lease.root, lease.id)
            .ok_or("Work directory lease changed")?;
        let pending = store
            .inbox(session_id)
            .map_err(|error| error.to_string())?
            .into_iter()
            .filter(|item| item.kind == InboxKind::User)
            .collect::<Vec<_>>();
        (session.directory, pending, permit)
    };
    if pending.is_empty() {
        return Ok(());
    }
    if pending.len() != 1 {
        if crate::work::git_snapshot::capture(&directory, None)?.is_some() {
            return Err("Git snapshot requires one user input per turn".into());
        }
        return Ok(());
    }
    let id = &pending[0].id;
    if state
        .store
        .lock()
        .map_err(|_| "Session store lock failed")?
        .git_snapshot(session_id, id)
        .map_err(|error| error.to_string())?
        .is_some()
    {
        return Ok(());
    }
    if let Some(snapshot) =
        crate::work::git_snapshot::capture(&directory, Some((session_id, id, "before")))?
    {
        state
            .store
            .lock()
            .map_err(|_| "Session store lock failed")?
            .git_snapshot_before(
                session_id,
                id,
                &directory,
                &serde_json::to_value(snapshot).map_err(|error| error.to_string())?,
            )
            .map_err(|error| error.to_string())?;
    }
    Ok(())
}

pub(super) fn finish_git_snapshot(state: &ServerState, session_id: &str) -> Result<(), String> {
    let (directory, pending, _permit) = {
        let store = state
            .store
            .lock()
            .map_err(|_| "Session store lock failed")?;
        let session = store
            .get_session(session_id)
            .map_err(|error| error.to_string())?
            .ok_or("Session not found")?;
        let pending = store
            .pending_git_snapshot(session_id)
            .map_err(|error| error.to_string())?;
        let messages = store
            .messages(session_id)
            .map_err(|error| error.to_string())?;
        let pending = pending.filter(|record| {
            messages
                .iter()
                .any(|message| message.id == record.message_id)
        });
        if pending.is_none() {
            return Ok(());
        }
        let lease =
            core_work_lease(state, &session).ok_or("Work directory lease is unavailable")?;
        let permit = lease
            .grants
            .acquire_exact(&lease.root, lease.id)
            .ok_or("Work directory lease changed")?;
        (session.directory, pending, permit)
    };
    let Some(pending) = pending else {
        return Ok(());
    };
    if pending.directory != directory {
        return Err("Git snapshot directory changed during turn".into());
    }
    let snapshot = crate::work::git_snapshot::capture(
        &directory,
        Some((session_id, &pending.message_id, "after")),
    )?
    .ok_or("Work folder snapshot unavailable during turn")?;
    state
        .store
        .lock()
        .map_err(|_| "Session store lock failed")?
        .git_snapshot_after(
            session_id,
            &pending.message_id,
            &serde_json::to_value(snapshot).map_err(|error| error.to_string())?,
        )
        .map_err(|error| error.to_string())
}
