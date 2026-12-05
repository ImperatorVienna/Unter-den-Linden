//! A conversation's workspace: approval mode, working folders, folders that
//! disappeared, remembered grants and independent copy. The settings belong
//! to the root session (subagents follow it). From them the core derives the
//! permission rules every tool policy reads, and writes those rules to the
//! whole session tree whenever the settings change. Design:
//! `docs/client-to-core-moves-design.zh-CN.md`.

use super::{lock_store, now_ms, ApiError, ServerState};
use axum::extract::{rejection::JsonRejection, Path, Query, State};
use axum::Json;
#[cfg(feature = "coding")]
use linden_session_store::MAX_WORKSPACE_FOLDERS;
use linden_session_store::{
    remembered_rules, ApprovalMode, RequestRecord, RequestStatus, SessionInfo, SessionMode,
    SessionStore, SessionWorkspace,
};
use linden_tool_api::RequestKind;
use serde::Deserialize;
use serde_json::{json, Value};
use std::path::Path as FilePath;

/// A root session and the folder it moves into (it had none before).
pub(super) type FolderMove = (String, String);

/// The action of the native folder request tool.
pub(super) const FOLDER_REQUEST_ACTION: &str = "request_folder";

/// The permission rules for a conversation's settings, evaluated last match
/// wins. Ask mode asks for everything. Otherwise the folders (and only they)
/// are reachable without asking, host-declared actions and folder requests
/// ask, and remembered grants allow. The always mode uses the same rules; it
/// approves what they ask (see `approves_automatically`).
pub(super) fn rules(workspace: &SessionWorkspace, ask_actions: &[String]) -> Value {
    if workspace.approval_mode == ApprovalMode::Ask {
        return json!([{"action": "*", "resource": "*", "effect": "ask"}]);
    }
    let mut rules = vec![
        json!({"action": "*", "resource": "*", "effect": "allow"}),
        json!({"action": "external_directory", "resource": "*", "effect": "ask"}),
    ];
    rules.extend(workspace.folders.iter().map(|folder| {
        json!({
            "action": "external_directory",
            "resource": format!("{}/*", folder.trim_end_matches(['/', '\\'])),
            "effect": "allow",
        })
    }));
    rules.extend(
        ask_actions
            .iter()
            .map(|action| json!({"action": action, "resource": "*", "effect": "ask"})),
    );
    rules.extend(workspace.grants.iter().cloned());
    rules.push(json!({"action": FOLDER_REQUEST_ACTION, "resource": "*", "effect": "ask"}));
    Value::Array(rules)
}

/// A session's settings (its root's); a conversation that never had any has
/// the defaults: automatic approvals and no working folder.
pub(super) fn current(
    _state: &ServerState,
    store: &SessionStore,
    session_id: &str,
) -> Result<(String, SessionWorkspace), ApiError> {
    current_settings(store, session_id)
}

fn current_settings(
    store: &SessionStore,
    session_id: &str,
) -> Result<(String, SessionWorkspace), ApiError> {
    let root = store.session_root(session_id)?;
    let workspace = store.session_workspace(&root)?.unwrap_or_default();
    Ok((root, workspace))
}

pub(super) fn is_chat_location(state: &ServerState, directory: &str) -> bool {
    let Some(chat) = state.folderless_chat_directory.as_deref() else {
        return false;
    };
    let path = FilePath::new(directory);
    path.starts_with(chat)
        || path
            .canonicalize()
            .ok()
            .zip(chat.canonicalize().ok())
            .is_some_and(|(a, b)| a.starts_with(b))
}

fn private_directory(state: &ServerState, session_id: &str) -> Result<String, ApiError> {
    if !session_id.starts_with("ses")
        || !session_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
    {
        return Err(ApiError::invalid("Invalid private session directory ID"));
    }
    let chat = state
        .folderless_chat_directory
        .as_deref()
        .ok_or_else(|| ApiError::unavailable_reason("No private chat location"))?;
    let directory = chat.join(session_id);
    std::fs::create_dir_all(&directory).map_err(|_| ApiError::unavailable())?;
    directory
        .canonicalize()
        .map_err(|_| ApiError::unavailable())?
        .into_os_string()
        .into_string()
        .map_err(|_| ApiError::invalid("Session directory must be valid UTF-8"))
}

/// A conversation that just got its first folder works there once its queued
/// move applies, before the reply's next model step. Until then it is still at
/// the private chat location and runs like a conversation without folders:
/// no folder lease, the chat tools.
pub(super) fn awaiting_first_folder(state: &ServerState, session: &SessionInfo) -> bool {
    session.mode == SessionMode::Work && is_chat_location(state, &session.directory)
}

/// The settings a new root conversation starts with: its working folders
/// (the first is the current one) and approval mode, the rules derived from
/// them, and its directory. Without folders it chats at `location`, or at the
/// private chat location when none is given.
pub(super) fn new_root(
    state: &ServerState,
    session_id: &str,
    folders: Vec<String>,
    approval_mode: Option<&str>,
    location: Option<String>,
) -> Result<(String, SessionWorkspace, Value), ApiError> {
    let approval_mode = approval_mode
        .map(|mode| {
            ApprovalMode::parse(mode).ok_or_else(|| ApiError::invalid("Unknown approval mode"))
        })
        .transpose()?
        .unwrap_or_default();
    let directory = if folders.is_empty() {
        match location {
            Some(location) => location,
            None => private_directory(state, session_id)?,
        }
    } else if location.is_some() {
        return Err(ApiError::invalid(
            "A conversation with folders works in its current folder",
        ));
    } else {
        String::new()
    };
    #[cfg(feature = "coding")]
    let (folders, directory) = if folders.is_empty() {
        (folders, directory)
    } else {
        let current = folders[0].clone();
        validated_folders(state, &folders, &current)?
    };
    #[cfg(not(feature = "coding"))]
    if !folders.is_empty() {
        return Err(ApiError::unavailable_reason(
            "This build has no working folders",
        ));
    }
    let workspace = SessionWorkspace {
        approval_mode,
        folders,
        ..SessionWorkspace::default()
    };
    let rules = rules(&workspace, &state.ask_actions);
    Ok((directory, workspace, rules))
}

/// Saves `workspace` for `root` and the derived rules for its whole tree.
pub(super) fn save(
    state: &ServerState,
    store: &mut SessionStore,
    root: &str,
    workspace: &SessionWorkspace,
) -> Result<(), ApiError> {
    store.put_session_workspace(
        root,
        workspace,
        &rules(workspace, &state.ask_actions),
        now_ms(),
    )?;
    Ok(())
}

fn public(
    state: &ServerState,
    store: &SessionStore,
    root: &str,
    workspace: &SessionWorkspace,
) -> Value {
    let current = store
        .get_session(root)
        .ok()
        .flatten()
        .map(|session| session.directory)
        .filter(|directory| !is_chat_location(state, directory))
        .filter(|directory| workspace.folders.iter().any(|folder| folder == directory))
        .unwrap_or_default();
    json!({
        "approvalMode": workspace.approval_mode.as_str(),
        "folders": workspace.folders,
        "current": current,
        "removed": workspace.removed,
        "worktree": workspace.worktree,
    })
}

fn publish(state: &ServerState, store: &SessionStore, root: &str, workspace: &SessionWorkspace) {
    state.publish(
        "session.workspace.updated",
        json!({"sessionID": root, "workspace": public(state, store, root, workspace)}),
    );
}

/// Whether the always mode approves this pending request by itself: any
/// permission request of the conversation or its subagents. Folder requests
/// are decided by the folder tool (they need a folder), questions are never
/// approvals.
pub(super) fn approves_automatically(store: &SessionStore, request: &RequestRecord) -> bool {
    if request.kind != RequestKind::Permission || request.status != RequestStatus::Pending {
        return false;
    }
    let payload = request.payload.get("request").unwrap_or(&request.payload);
    if payload.get("action").and_then(Value::as_str) == Some(FOLDER_REQUEST_ACTION) {
        return false;
    }
    store
        .session_workspace(&request.session_id)
        .ok()
        .flatten()
        .is_some_and(|workspace| workspace.approval_mode == ApprovalMode::Always)
}

/// Approves a pending request once, as the user would, and resumes the turn
/// that waits for it. Returns false when it was settled meanwhile.
pub(super) fn approve_once(state: &ServerState, request: &RequestRecord) -> bool {
    let resolved = lock_store(state).ok().and_then(|mut store| {
        store
            .resolve_request(
                &request.session_id,
                &request.id,
                json!({"decision": "once"}),
                now_ms(),
            )
            .ok()
    });
    if resolved.is_none() {
        return false;
    }
    state.publish(
        "session.request.resolved",
        json!({"sessionID": request.session_id, "request": super::public_request(resolved.as_ref().expect("checked"))}),
    );
    if request.id.starts_with("req:") && request.payload.get("tool_call").is_some() {
        super::turn::resume_after_reply(state.clone(), request.session_id.clone());
    }
    true
}

/// Approves what already waits in the tree of `root` once it switched to the
/// always mode.
fn approve_waiting(state: &ServerState, root: &str) {
    let waiting = lock_store(state).ok().map(|store| {
        store
            .session_subtree(root)
            .unwrap_or_default()
            .into_iter()
            .flat_map(|session| store.pending_requests(&session).unwrap_or_default())
            .filter(|request| approves_automatically(&store, request))
            .collect::<Vec<_>>()
    });
    for request in waiting.unwrap_or_default() {
        approve_once(state, &request);
    }
}

/// "Remember for this conversation": adds the request's exact rules to the
/// root's grants. Returns `None` for a session whose root has no settings
/// (the store's own session rule applies then).
pub(super) fn remember(
    state: &ServerState,
    store: &mut SessionStore,
    request: &RequestRecord,
) -> Result<Option<RequestRecord>, ApiError> {
    let root = store.session_root(&request.session_id)?;
    let Some(mut workspace) = store.session_workspace(&root)? else {
        return Ok(None);
    };
    if workspace.approval_mode == ApprovalMode::Ask {
        return Err(ApiError::invalid(
            "Turn on automatic approvals before remembering grants",
        ));
    }
    // Remembering access to a folder outside the working folders adds that
    // folder rather than a grant, so it shows and can be removed as one.
    #[cfg(feature = "coding")]
    {
        let payload = request.payload.get("request").unwrap_or(&request.payload);
        if payload.get("action").and_then(Value::as_str) == Some("external_directory") {
            let folder = payload
                .get("resources")
                .and_then(Value::as_array)
                .and_then(|resources| resources.first())
                .and_then(Value::as_str)
                .map(|resource| resource.trim_end_matches('*').trim_end_matches(['/', '\\']))
                .filter(|folder| !folder.is_empty())
                .ok_or_else(|| ApiError::invalid("The request names no folder"))?;
            add_folder(state, store, &request.session_id, folder)?;
            let resolved = store.resolve_request(
                &request.session_id,
                &request.id,
                json!({"decision": "once"}),
                now_ms(),
            )?;
            return Ok(Some(resolved));
        }
    }
    let rules = remembered_rules(&request.payload)?;
    for rule in rules {
        if !workspace.grants.contains(&rule) {
            workspace.grants.push(rule);
        }
    }
    save(state, store, &root, &workspace)?;
    let resolved = store.resolve_request(
        &request.session_id,
        &request.id,
        json!({"decision": "once"}),
        now_ms(),
    )?;
    publish(state, store, &root, &workspace);
    Ok(Some(resolved))
}

#[derive(Deserialize)]
pub(super) struct GetQuery {
    check: Option<u8>,
}

pub(super) async fn get(
    State(state): State<ServerState>,
    Path(session_id): Path<String>,
    Query(query): Query<GetQuery>,
) -> Result<Json<Value>, ApiError> {
    if query.check == Some(1) {
        #[cfg(feature = "coding")]
        prune(&state, &session_id)?;
    }
    let store = lock_store(&state)?;
    if store.get_session(&session_id)?.is_none() {
        return Err(ApiError::session_not_found(session_id));
    }
    let (root, workspace) = current(&state, &store, &session_id)?;
    Ok(Json(
        json!({"data": public(&state, &store, &root, &workspace)}),
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct PutInput {
    approval_mode: Option<String>,
    folders: Option<Vec<String>>,
    /// The folder the conversation works in: one of `folders`, or empty
    /// together with an empty list.
    current: Option<String>,
    /// Can only shrink (a folder added back leaves it by itself).
    removed: Option<Vec<String>>,
    /// Remembered grants, for a host carrying over settings it kept before.
    grants: Option<Vec<Value>>,
    /// Work in an independent copy (Git worktree) of the repository that
    /// holds one of the folders set in the same request.
    worktree: Option<WorktreeRequest>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(not(feature = "coding"), allow(dead_code))]
pub(super) struct WorktreeRequest {
    /// One of the folders; its repository is copied.
    from: String,
    /// Names the copy and its branch.
    title: String,
}

/// A folder and branch name from a conversation title: letters and digits of
/// any script, other runs as "-", at most 40 characters.
#[cfg(feature = "coding")]
fn slug(title: &str) -> String {
    let mut slug = String::new();
    for character in title.chars() {
        if character.is_alphanumeric() {
            slug.push(character);
        } else if !slug.ends_with('-') {
            slug.push('-');
        }
    }
    let slug = slug
        .trim_matches('-')
        .chars()
        .take(40)
        .collect::<String>()
        .trim_end_matches('-')
        .to_owned();
    if slug.is_empty() {
        "conversation".into()
    } else {
        slug
    }
}

fn valid_grant(rule: &Value) -> bool {
    let Some(object) = rule.as_object() else {
        return false;
    };
    let exact = |key: &str, limit: usize| {
        object
            .get(key)
            .and_then(Value::as_str)
            .is_some_and(|value| {
                !value.is_empty() && value.len() <= limit && !value.chars().any(char::is_control)
            })
    };
    exact("action", 256)
        && exact("resource", 4096)
        && object.get("effect").and_then(Value::as_str) == Some("allow")
        && object.keys().all(|key| {
            matches!(
                key.as_str(),
                "action" | "resource" | "effect" | "registrationID"
            )
        })
        && (!object.contains_key("registrationID") || exact("registrationID", 256))
}

/// A working folder as stored: absolute, existing, a readable and searchable
/// directory (its files can be listed and opened), not the private chat
/// location, canonical.
#[cfg(feature = "coding")]
fn canonical_folder(state: &ServerState, path: &str) -> Result<String, ApiError> {
    let path = FilePath::new(path);
    if !path.is_absolute() {
        return Err(ApiError::invalid("Working folders must be absolute paths"));
    }
    let path = path
        .canonicalize()
        .map_err(|_| ApiError::invalid("A working folder does not exist"))?;
    // Looking up "." inside the folder needs search permission on it.
    if !path.is_dir() || std::fs::read_dir(&path).is_err() || path.join(".").metadata().is_err() {
        return Err(ApiError::invalid(
            "A working folder is not a readable directory",
        ));
    }
    if is_chat_location(state, &path.to_string_lossy()) {
        return Err(ApiError::invalid(
            "The private chat location is not a working folder",
        ));
    }
    path.into_os_string()
        .into_string()
        .map_err(|_| ApiError::invalid("Working folders must be valid UTF-8"))
}

/// Paths compare without case on Windows.
#[cfg(feature = "coding")]
fn key(path: &str) -> String {
    if cfg!(windows) {
        path.to_lowercase()
    } else {
        path.to_owned()
    }
}

/// The working folder of a session's conversation that is `path` or contains
/// it, if any.
#[cfg(feature = "coding")]
pub(super) fn folder_covering(
    store: &SessionStore,
    session_id: &str,
    path: &str,
) -> Option<String> {
    let target = FilePath::new(path);
    if !target.is_absolute() {
        return None;
    }
    let target = target.canonicalize().ok()?.to_string_lossy().into_owned();
    let workspace = store.session_workspace(session_id).ok()??;
    workspace.folders.into_iter().find(|folder| {
        let folder_key = key(folder);
        let prefix = format!(
            "{}{}",
            folder_key.trim_end_matches(['/', '\\']),
            std::path::MAIN_SEPARATOR
        );
        key(&target) == folder_key || key(&target).starts_with(&prefix)
    })
}

/// Adds a folder to a session's conversation (approving a folder request, or
/// remembering access to a folder outside the working folders). Returns the
/// canonical folder and, when the conversation had no folder, the move into
/// it that the caller makes once it released the store.
#[cfg(feature = "coding")]
pub(super) fn add_folder(
    state: &ServerState,
    store: &mut SessionStore,
    session_id: &str,
    path: &str,
) -> Result<(String, Option<FolderMove>), ApiError> {
    let folder = canonical_folder(state, path)?;
    let (root, mut workspace) = current(state, store, session_id)?;
    if !workspace
        .folders
        .iter()
        .any(|existing| key(existing) == key(&folder))
    {
        if workspace.folders.len() >= MAX_WORKSPACE_FOLDERS {
            return Err(ApiError::invalid(
                "A conversation has at most 32 working folders",
            ));
        }
        workspace.folders.push(folder.clone());
    }
    workspace
        .removed
        .retain(|removed| key(removed) != key(&folder));
    save(state, store, &root, &workspace)?;
    publish(state, store, &root, &workspace);
    let folderless = store
        .get_session(&root)?
        .is_some_and(|session| is_chat_location(state, &session.directory));
    Ok((folder.clone(), folderless.then_some((root, folder))))
}

/// Settles the reply to a folder request: approving it means choosing the
/// folder (`response.directory`), which joins the conversation's folders.
/// The stored response names the canonical folder for the tool. Returns
/// `None` for any other request.
pub(super) fn reply_folder_request(
    state: &ServerState,
    store: &mut SessionStore,
    request: &RequestRecord,
    response: &Value,
) -> Result<Option<(RequestRecord, Option<FolderMove>)>, ApiError> {
    let payload = request.payload.get("request").unwrap_or(&request.payload);
    if payload.get("action").and_then(Value::as_str) != Some(FOLDER_REQUEST_ACTION) {
        if response.get("directory").is_some() {
            return Err(ApiError::invalid("Only a folder request takes a folder"));
        }
        return Ok(None);
    }
    if response["decision"] == "reject" {
        let resolved =
            store.resolve_request(&request.session_id, &request.id, response.clone(), now_ms())?;
        return Ok(Some((resolved, None)));
    }
    let Some(directory) = response.get("directory").and_then(Value::as_str) else {
        return Err(ApiError::invalid(
            "Approving a folder request needs a folder",
        ));
    };
    #[cfg(feature = "coding")]
    {
        let (folder, moved) = add_folder(state, store, &request.session_id, directory)?;
        let resolved = store.resolve_request(
            &request.session_id,
            &request.id,
            json!({"decision": "once", "directory": folder}),
            now_ms(),
        )?;
        Ok(Some((resolved, moved)))
    }
    #[cfg(not(feature = "coding"))]
    {
        let _ = (state, directory);
        Err(ApiError::unavailable_reason(
            "This build has no working folders",
        ))
    }
}

/// Moves a conversation that had no folder into the folder it was just
/// given; the move applies before the reply's next step.
pub(super) fn finish_move(state: &ServerState, moved: Option<FolderMove>) -> Result<(), ApiError> {
    #[cfg(feature = "coding")]
    if let Some((root, folder)) = moved {
        move_to(state, &root, &folder)?;
    }
    #[cfg(not(feature = "coding"))]
    let _ = (state, moved);
    Ok(())
}

/// The canonical working folders: absolute, existing, readable directories,
/// no duplicates, at most 32, and the current one among them.
#[cfg(feature = "coding")]
fn validated_folders(
    state: &ServerState,
    folders: &[String],
    current: &str,
) -> Result<(Vec<String>, String), ApiError> {
    if folders.is_empty() {
        if !current.is_empty() {
            return Err(ApiError::invalid(
                "The current folder must be a working folder",
            ));
        }
        return Ok((Vec::new(), String::new()));
    }
    if folders.len() > MAX_WORKSPACE_FOLDERS {
        return Err(ApiError::invalid(
            "A conversation has at most 32 working folders",
        ));
    }
    let canonical = |path: &str| canonical_folder(state, path);
    let mut paths = Vec::with_capacity(folders.len());
    for folder in folders {
        let path = canonical(folder)?;
        if paths
            .iter()
            .any(|existing: &String| key(existing) == key(&path))
        {
            return Err(ApiError::invalid("A working folder is listed twice"));
        }
        paths.push(path);
    }
    let selected = canonical(current)?;
    let current = paths
        .iter()
        .find(|path| key(path) == key(&selected))
        .cloned()
        .ok_or_else(|| ApiError::invalid("The current folder must be a working folder"))?;
    Ok((paths, current))
}

pub(super) async fn put(
    State(state): State<ServerState>,
    Path(session_id): Path<String>,
    input: Result<Json<PutInput>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let Json(input) = input.map_err(|_| ApiError::invalid("Invalid workspace settings"))?;
    let mode = input
        .approval_mode
        .as_deref()
        .map(|mode| {
            ApprovalMode::parse(mode).ok_or_else(|| ApiError::invalid("Unknown approval mode"))
        })
        .transpose()?;
    if input
        .grants
        .as_ref()
        .is_some_and(|grants| !grants.iter().all(valid_grant))
    {
        return Err(ApiError::invalid("Invalid grant"));
    }
    if input.folders.is_some() != input.current.is_some() {
        return Err(ApiError::invalid(
            "Folders and the current folder are set together",
        ));
    }
    #[cfg(feature = "coding")]
    let mut folders = input
        .folders
        .as_ref()
        .map(|folders| validated_folders(&state, folders, input.current.as_deref().unwrap_or("")))
        .transpose()?;
    // The copy replaces the folder it was made from (and, if that was the
    // current folder, becomes the current one).
    #[cfg(feature = "coding")]
    let copy = match (&input.worktree, folders.as_mut()) {
        (None, _) => None,
        (Some(_), None) => {
            return Err(ApiError::invalid(
                "An independent copy is made together with the folders",
            ))
        }
        (Some(request), Some((paths, current))) => {
            let from = canonical_folder(&state, &request.from)?;
            let index = paths
                .iter()
                .position(|path| key(path) == key(&from))
                .ok_or_else(|| ApiError::invalid("The copy is made from one of the folders"))?;
            {
                let store = lock_store(&state)?;
                let (_, existing) = current_settings(&store, &session_id)?;
                if existing.worktree.is_some() {
                    return Err(ApiError::invalid(
                        "This conversation already has an independent copy",
                    ));
                }
            }
            let id = session_id
                .trim_start_matches("ses_")
                .chars()
                .take(6)
                .collect::<String>();
            let name = format!("{}-{id}", slug(&request.title));
            let creator = state.clone();
            let (record, folder) = tokio::task::spawn_blocking(move || {
                super::work::project::create_conversation_copy(
                    &creator,
                    FilePath::new(&from),
                    &name,
                )
            })
            .await
            .map_err(|_| ApiError::unavailable_reason("Git worktree creation failed"))??;
            let folder = folder
                .into_os_string()
                .into_string()
                .map_err(|_| ApiError::invalid("Working folders must be valid UTF-8"))?;
            if key(current) == key(&paths[index]) {
                *current = folder.clone();
            }
            paths[index] = folder;
            Some(record)
        }
    };
    #[cfg(not(feature = "coding"))]
    if input.worktree.is_some() {
        return Err(ApiError::unavailable_reason(
            "This build has no working folders",
        ));
    }
    #[cfg(not(feature = "coding"))]
    if input
        .folders
        .as_ref()
        .is_some_and(|folders| !folders.is_empty())
    {
        return Err(ApiError::unavailable_reason(
            "This build has no working folders",
        ));
    }
    let (root, workspace, previous_mode, target) = {
        let store = lock_store(&state)?;
        let session = store
            .get_session(&session_id)?
            .ok_or_else(|| ApiError::session_not_found(session_id.clone()))?;
        if session.parent_id.is_some() {
            return Err(ApiError::invalid(
                "A subagent follows its conversation's settings",
            ));
        }
        let (root, mut workspace) = current(&state, &store, &session_id)?;
        let previous_mode = workspace.approval_mode;
        if let Some(mode) = mode {
            workspace.approval_mode = mode;
        }
        if let Some(grants) = input.grants {
            workspace.grants = grants;
        }
        #[cfg(feature = "coding")]
        let target = folders.and_then(|(folders, current)| {
            workspace.removed.retain(|path| !folders.contains(path));
            workspace.folders = folders;
            (current != session.directory).then_some(current)
        });
        #[cfg(not(feature = "coding"))]
        let target: Option<String> = None;
        if let Some(removed) = input.removed {
            if !removed.iter().all(|path| workspace.removed.contains(path)) {
                return Err(ApiError::invalid("The removed folders can only shrink"));
            }
            workspace.removed.retain(|path| removed.contains(path));
        }
        #[cfg(feature = "coding")]
        if copy.is_some() {
            workspace.worktree = copy.clone();
        }
        (root, workspace, previous_mode, target)
    };
    // Move first, so a busy conversation keeps its previous settings.
    #[cfg(feature = "coding")]
    if let Some(target) = &target {
        if let Err(error) = move_to(&state, &root, target) {
            if let Some(record) = &copy {
                let _ = super::work::project::remove_conversation_copy(&state, record);
            }
            return Err(error);
        }
    }
    {
        let mut store = lock_store(&state)?;
        let saved = save(&state, &mut store, &root, &workspace);
        // A copy whose settings could not be saved is not left behind.
        #[cfg(feature = "coding")]
        if let (Err(_), Some(record)) = (&saved, &copy) {
            let _ = super::work::project::remove_conversation_copy(&state, record);
        }
        saved?;
    }
    #[cfg(not(feature = "coding"))]
    let _ = target;
    if workspace.approval_mode == ApprovalMode::Always && previous_mode != ApprovalMode::Always {
        approve_waiting(&state, &root);
    }
    let store = lock_store(&state)?;
    publish(&state, &store, &root, &workspace);
    Ok(Json(
        json!({"data": public(&state, &store, &root, &workspace)}),
    ))
}

/// Moves the root session to `target`, or to the private chat location when
/// `target` is empty. Existing subagents keep their own locations.
fn move_to(state: &ServerState, root: &str, target: &str) -> Result<(), ApiError> {
    let directory = if target.is_empty() {
        private_directory(state, root)?
    } else {
        target.to_owned()
    };
    // An idle core conversation moves at once, subagents included. While a
    // reply runs, the move waits in the inbox and applies before the next
    // model step. The active gate is held until either commits.
    let directory = super::ordinary_directory(&directory)?
        .into_os_string()
        .into_string()
        .map_err(|_| ApiError::invalid("Session directory must be valid UTF-8"))?;
    let active = state.active.lock().map_err(|_| ApiError::unavailable())?;
    let mut store = lock_store(state)?;
    match store.move_core_conversation_when_idle(root, &directory, now_ms(), |candidate| {
        active.contains(candidate)
    }) {
        Ok(outcome) => {
            if outcome.changed {
                state.publish(
                    "session.moved",
                    json!({"sessionID": root, "directory": directory}),
                );
            }
            return Ok(());
        }
        Err(linden_session_store::StoreError::Busy(_)) if state.has_cloud_models() => {}
        Err(error) => return Err(error.into()),
    }
    let item_id = super::new_id("msg_");
    let admission = store.admit_inbox(linden_session_store::AdmitInbox {
        id: item_id.clone(),
        session_id: root.to_owned(),
        kind: linden_session_store::InboxKind::Move,
        payload: json!({"location": {"directory": directory}}),
        delivery: linden_session_store::Delivery::Steer,
        now_ms: now_ms(),
    })?;
    if let linden_session_store::Admission::Enqueued(item) = admission {
        state.publish(
            "session.inbox.enqueued",
            json!({
                "inboxID": item.id,
                "sessionID": item.session_id,
                "item": {"type": item.kind, "payload": item.payload, "delivery": item.delivery},
            }),
        );
    }
    drop(store);
    drop(active);
    super::session_move::wake_pending_move(state.clone(), root.to_owned(), item_id);
    Ok(())
}

/// Folders that disappeared outside Linden leave the list and are kept as
/// removed. A removed current folder falls back to the first one left; with
/// none left the conversation has no folder. Only when the conversation is
/// used (opened, a turn starts), never at start-up or for background reads,
/// so a drive mounted late does not empty every conversation.
#[cfg(feature = "coding")]
pub(super) fn prune(state: &ServerState, session_id: &str) -> Result<(), ApiError> {
    let (root, workspace, target) = {
        let mut store = lock_store(state)?;
        let Some(session) = store.get_session(session_id)? else {
            return Ok(());
        };
        if session.parent_id.is_some() {
            return Ok(());
        }
        let root = session.id.clone();
        let Some(mut workspace) = store.session_workspace(&root)? else {
            return Ok(());
        };
        let gone = workspace
            .folders
            .iter()
            .filter(|folder| !FilePath::new(folder).is_dir())
            .cloned()
            .collect::<Vec<_>>();
        if gone.is_empty() {
            return Ok(());
        }
        workspace.folders.retain(|folder| !gone.contains(folder));
        workspace.removed.retain(|folder| !gone.contains(folder));
        workspace.removed.extend(gone.iter().cloned());
        let excess = workspace.removed.len().saturating_sub(64);
        workspace.removed.drain(..excess);
        let target = gone
            .contains(&session.directory)
            .then(|| workspace.folders.first().cloned().unwrap_or_default());
        save(state, &mut store, &root, &workspace)?;
        (root, workspace, target)
    };
    if let Some(target) = target {
        move_to(state, &root, &target)?;
    }
    let store = lock_store(state)?;
    publish(state, &store, &root, &workspace);
    Ok(())
}

/// What deleting a conversation means for its independent copy: how many
/// other conversations work in it, and whether its repository is gone (then
/// it cannot be removed).
pub(super) async fn worktree(
    State(state): State<ServerState>,
    Path(session_id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let store = lock_store(&state)?;
    if store.get_session(&session_id)?.is_none() {
        return Err(ApiError::session_not_found(session_id));
    }
    let (root, workspace) = current_settings(&store, &session_id)?;
    let record = workspace.worktree.ok_or(ApiError {
        status: axum::http::StatusCode::NOT_FOUND,
        tag: "WorktreeNotFoundError",
        message: "This conversation has no independent copy",
        id: None,
    })?;
    let directory = record["directory"].as_str().unwrap_or_default();
    let users = store.sessions_with_folder_inside(directory, &root)?.len();
    let orphaned = FilePath::new(directory).exists()
        && !record["root"]
            .as_str()
            .is_some_and(|root| FilePath::new(root).is_dir());
    Ok(Json(
        json!({"data": {"users": users, "orphaned": orphaned}}),
    ))
}

/// Before a conversation is deleted with its copy: removes the copy unless
/// another conversation works in it, it has uncommitted changes, or its
/// repository is gone. A conversation without a copy has nothing to remove.
#[cfg(feature = "coding")]
pub(super) async fn remove_copy_before_delete(
    state: &ServerState,
    session_id: &str,
) -> Result<(), ApiError> {
    let record = {
        let store = lock_store(state)?;
        let (root, workspace) = current_settings(&store, session_id)?;
        if root != session_id {
            return Err(ApiError::invalid("A subagent has no copy of its own"));
        }
        let Some(record) = workspace.worktree else {
            return Ok(());
        };
        let directory = record["directory"].as_str().unwrap_or_default();
        if !store
            .sessions_with_folder_inside(directory, &root)?
            .is_empty()
        {
            return Err(conflict(
                "WorktreeSharedError",
                "Another conversation works in this copy",
            ));
        }
        record
    };
    let remover = state.clone();
    let removed = tokio::task::spawn_blocking(move || {
        super::work::project::remove_conversation_copy(&remover, &record)
    })
    .await
    .map_err(|_| ApiError::unavailable_reason("Git worktree removal failed"))?;
    use super::work::project::CopyRemoval;
    match removed {
        Ok(()) => Ok(()),
        Err(CopyRemoval::Dirty) => Err(conflict(
            "WorktreeDirtyError",
            "The copy has uncommitted changes",
        )),
        Err(CopyRemoval::Orphaned) => Err(conflict(
            "WorktreeOrphanedError",
            "The copy's repository is gone",
        )),
        Err(CopyRemoval::Failed) => {
            Err(ApiError::unavailable_reason("Git worktree removal failed"))
        }
    }
}

#[cfg(feature = "coding")]
fn conflict(tag: &'static str, message: &'static str) -> ApiError {
    ApiError {
        status: axum::http::StatusCode::CONFLICT,
        tag,
        message,
        id: None,
    }
}

/// A fork works in the same folders, with the same mode, grants and copy.
pub(super) fn copy_to_fork(state: &ServerState, source: &str, fork: &str) -> Result<(), ApiError> {
    let mut store = lock_store(state)?;
    let root = store.session_root(source)?;
    let Some(workspace) = store.session_workspace(&root)? else {
        return Ok(());
    };
    save(state, &mut store, fork, &workspace)?;
    let private = store
        .get_session(fork)?
        .is_some_and(|session| is_chat_location(state, &session.directory));
    drop(store);
    if private {
        move_to(state, fork, "")?;
    }
    Ok(())
}
