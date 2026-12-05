//! Host terminal protocol backed by an explicitly authorized local work
//! location. This is a user-operated terminal, never a model tool. A location
//! string alone grants nothing: the live work sessions and the trusted
//! host's directory callback must both approve it.

use crate::work::folder_access::Access;
use crate::{ApiError, ServerState};
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{
    rejection::JsonRejection, rejection::QueryRejection, Path as UrlPath, Query, State,
};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use uuid::Uuid;

#[cfg(unix)]
use cap_std::fs::MetadataExt as _;
#[cfg(unix)]
use cap_std::{ambient_authority, fs::Dir};
#[cfg(unix)]
use std::fs::File;
#[cfg(unix)]
use std::io::{Read, Write};
#[cfg(unix)]
use std::os::fd::{AsRawFd, FromRawFd};
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
#[cfg(unix)]
use std::os::unix::process::{CommandExt, ExitStatusExt};
#[cfg(unix)]
use std::process::{Child, Command, Stdio};

const MAX_TERMINALS: usize = 32;
const EXITED_LIMIT: usize = 25;
const MAX_TICKETS: usize = 10_000;
const MAX_ENV_ENTRIES: usize = 1024;
const MAX_ENV_BYTES: usize = 512 * 1024;
const MAX_PATH_BYTES: usize = 4096;
const MAX_INPUT_BYTES: usize = 1024 * 1024;
const MAX_REPLAY_BYTES: usize = 2 * 1024 * 1024;
const TICKET_TTL: Duration = Duration::from_secs(60);
const REPLAY_CHUNK: usize = 64 * 1024;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PtyQuery {
    #[serde(rename = "location[directory]", alias = "directory")]
    directory: String,
    #[serde(rename = "location[workspaceID]", alias = "workspaceID")]
    workspace_id: Option<String>,
    ticket: Option<String>,
    cursor: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CreateInput {
    command: Option<String>,
    args: Option<Vec<String>>,
    cwd: Option<String>,
    title: Option<String>,
    env: Option<BTreeMap<String, String>>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct UpdateInput {
    title: Option<String>,
    size: Option<Size>,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Size {
    cols: u16,
    rows: u16,
}

#[derive(Clone, Debug, Serialize)]
struct PtyInfo {
    id: String,
    title: String,
    command: String,
    args: Vec<String>,
    cwd: String,
    status: &'static str,
    pid: u32,
    #[serde(rename = "exitCode", skip_serializing_if = "Option::is_none")]
    exit_code: Option<u32>,
}

#[derive(Clone)]
struct Ticket {
    pty_id: String,
    directory: PathBuf,
    workspace_id: Option<String>,
    expires_at: Instant,
}

#[derive(Clone)]
struct WorkAuthority {
    directory: PathBuf,
    roots: Vec<PathBuf>,
    host_grants: Option<crate::PreSessionWorkGrants>,
    lease_ids: Vec<(PathBuf, Uuid)>,
    #[cfg(unix)]
    location_identity: (u64, u64),
    #[cfg(unix)]
    cwd_identity: Option<(PathBuf, (u64, u64))>,
}

impl WorkAuthority {
    fn new(
        state: &ServerState,
        directory: &Path,
        roots: Vec<PathBuf>,
        _access: Access,
    ) -> Result<Self, ApiError> {
        let host_grants = state.pre_session_work_grants.clone();
        if host_grants.is_none() {
            return Err(ApiError::unavailable_reason(
                "Folder access requires a host lease",
            ));
        }
        let lease_ids = if let Some(host_grants) = &host_grants {
            roots
                .iter()
                .map(|root| {
                    host_grants
                        .current_grant(root)
                        .map(|id| (root.clone(), id))
                        .ok_or_else(|| {
                            ApiError::unavailable_reason("PTY work authorization changed")
                        })
                })
                .collect::<Result<Vec<_>, _>>()?
        } else {
            Vec::new()
        };
        #[cfg(unix)]
        let location_identity = identity(directory)
            .map_err(|_| ApiError::unavailable_reason("PTY work location is unavailable"))?;
        Ok(Self {
            directory: directory.to_path_buf(),
            roots,
            host_grants,
            lease_ids,
            #[cfg(unix)]
            location_identity,
            #[cfg(unix)]
            cwd_identity: None,
        })
    }

    fn valid_now(&self) -> bool {
        if let Some(host_grants) = &self.host_grants {
            if self
                .lease_ids
                .iter()
                .any(|(root, id)| host_grants.current_grant(root) != Some(*id))
            {
                return false;
            }
        }
        #[cfg(unix)]
        {
            if identity(&self.directory).ok() != Some(self.location_identity) {
                return false;
            }
            if let Some((cwd, expected)) = &self.cwd_identity {
                if identity(cwd).ok() != Some(*expected) {
                    return false;
                }
            }
        }
        true
    }
}

#[cfg(unix)]
fn identity(path: &Path) -> io::Result<(u64, u64)> {
    let metadata = fs::metadata(path)?;
    Ok((metadata.dev(), metadata.ino()))
}

struct TerminalOutput {
    retained: String,
    first_cursor: usize,
    cursor: usize,
    subscribers: HashMap<Uuid, mpsc::Sender<TerminalEvent>>,
}

#[derive(Clone)]
enum TerminalEvent {
    Data {
        text: String,
        start: usize,
        end: usize,
    },
    End,
}

#[cfg(unix)]
#[derive(Default)]
struct WorkerState {
    handle: Option<std::thread::JoinHandle<io::Result<()>>>,
    joining: bool,
    completed: Option<bool>,
}

struct Terminal {
    created_at: Instant,
    info: Mutex<PtyInfo>,
    output: Mutex<TerminalOutput>,
    authority: WorkAuthority,
    stop: AtomicBool,
    #[cfg(unix)]
    master: Mutex<Option<File>>,
    #[cfg(unix)]
    worker: Mutex<WorkerState>,
    #[cfg(unix)]
    worker_done: Condvar,
}

impl Terminal {
    fn info(&self) -> Result<PtyInfo, ApiError> {
        self.info
            .lock()
            .map(|info| info.clone())
            .map_err(|_| ApiError::unavailable())
    }

    fn emit(&self, text: String) {
        if text.is_empty() {
            return;
        }
        let Ok(mut output) = self.output.lock() else {
            return;
        };
        let start = output.cursor;
        output.cursor = output.cursor.saturating_add(text.encode_utf16().count());
        let end = output.cursor;
        output.retained.push_str(&text);
        if output.retained.len() > MAX_REPLAY_BYTES {
            let mut to_drop = output.retained.len() - MAX_REPLAY_BYTES;
            while !output.retained.is_char_boundary(to_drop) {
                to_drop += 1;
            }
            let removed_units = output.retained[..to_drop].encode_utf16().count();
            output.retained.drain(..to_drop);
            output.first_cursor = output.first_cursor.saturating_add(removed_units);
        }
        let event = TerminalEvent::Data { text, start, end };
        output
            .subscribers
            .retain(|_, sender| sender.try_send(event.clone()).is_ok());
    }

    fn finish(&self, exit_code: u32) {
        if let Ok(mut info) = self.info.lock() {
            info.status = "exited";
            info.exit_code = Some(exit_code);
        }
        if let Ok(mut output) = self.output.lock() {
            output
                .subscribers
                .retain(|_, sender| sender.try_send(TerminalEvent::End).is_ok());
            output.subscribers.clear();
        }
        #[cfg(unix)]
        if let Ok(mut master) = self.master.lock() {
            *master = None;
        }
    }

    fn attach(
        &self,
        cursor: Option<i64>,
    ) -> Result<(Uuid, mpsc::Receiver<TerminalEvent>, String, usize), ApiError> {
        if !self.authority.valid_now() || self.info()?.status != "running" {
            return Err(pty_not_found());
        }
        let (sender, receiver) = mpsc::channel(128);
        let mut output = self.output.lock().map_err(|_| ApiError::unavailable())?;
        let cursor_now = output.cursor;
        let start = match cursor {
            Some(-1) => cursor_now,
            Some(value) if value >= 0 => value as usize,
            _ => output.first_cursor,
        };
        let offset = start.saturating_sub(output.first_cursor);
        let mut units = 0usize;
        let mut byte_index = output.retained.len();
        for (index, ch) in output.retained.char_indices() {
            if units >= offset {
                byte_index = index;
                break;
            }
            units += ch.len_utf16();
        }
        let replay = if start >= cursor_now {
            String::new()
        } else {
            output.retained[byte_index..].to_owned()
        };
        let subscriber = Uuid::new_v4();
        output.subscribers.insert(subscriber, sender);
        Ok((subscriber, receiver, replay, cursor_now))
    }

    fn detach(&self, subscriber: Uuid) {
        if let Ok(mut output) = self.output.lock() {
            output.subscribers.remove(&subscriber);
        }
    }

    fn stop(&self) {
        self.stop.store(true, Ordering::Release);
    }

    #[cfg(unix)]
    fn wait_for_exit(&self) -> io::Result<()> {
        let mut worker = self
            .worker
            .lock()
            .map_err(|_| io::Error::other("PTY worker state unavailable"))?;
        loop {
            if let Some(completed) = worker.completed {
                return if completed {
                    Ok(())
                } else {
                    Err(io::Error::other("PTY child exit was not confirmed"))
                };
            }
            if let Some(handle) = worker.handle.take() {
                worker.joining = true;
                drop(worker);
                let completed = matches!(handle.join(), Ok(Ok(())));
                worker = self
                    .worker
                    .lock()
                    .map_err(|_| io::Error::other("PTY worker state unavailable"))?;
                worker.completed = Some(completed);
                worker.joining = false;
                self.worker_done.notify_all();
                continue;
            }
            if !worker.joining {
                return Err(io::Error::other("PTY worker is missing"));
            }
            worker = self
                .worker_done
                .wait(worker)
                .map_err(|_| io::Error::other("PTY worker state unavailable"))?;
        }
    }

    #[cfg(unix)]
    fn write(&self, data: &[u8]) -> io::Result<()> {
        let mut master = self
            .master
            .lock()
            .map_err(|_| io::Error::other("PTY closed"))?;
        let master = master
            .as_mut()
            .ok_or_else(|| io::Error::other("PTY closed"))?;
        let deadline = Instant::now() + Duration::from_millis(100);
        let mut rest = data;
        while !rest.is_empty() {
            match master.write(rest) {
                Ok(0) => return Err(io::Error::other("PTY closed")),
                Ok(count) => rest = &rest[count..],
                Err(error)
                    if error.kind() == io::ErrorKind::WouldBlock && Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(2));
                }
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    #[cfg(not(unix))]
    fn write(&self, _data: &[u8]) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "PTY unavailable on this platform",
        ))
    }

    #[cfg(unix)]
    fn resize(&self, size: Size) -> io::Result<()> {
        if size.cols == 0 || size.rows == 0 || size.cols > 1000 || size.rows > 1000 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Invalid PTY size",
            ));
        }
        let master = self
            .master
            .lock()
            .map_err(|_| io::Error::other("PTY closed"))?;
        let master = master
            .as_ref()
            .ok_or_else(|| io::Error::other("PTY closed"))?;
        let window = libc::winsize {
            ws_row: size.rows,
            ws_col: size.cols,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        // SAFETY: the descriptor remains owned by the mutex guard for the duration of ioctl.
        if unsafe { libc::ioctl(master.as_raw_fd(), libc::TIOCSWINSZ, &window) } < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
}

impl Drop for Terminal {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
    }
}

pub(crate) struct TerminalRegistry {
    environment: BTreeMap<String, String>,
    terminals: Mutex<HashMap<String, Arc<Terminal>>>,
    tickets: Mutex<HashMap<String, Ticket>>,
}

#[derive(Clone)]
pub struct TerminalRevoke(Arc<TerminalRegistry>);

impl TerminalRevoke {
    pub(crate) fn new(registry: Arc<TerminalRegistry>) -> Self {
        Self(registry)
    }

    /// Cancel every terminal authorized under this exact lease and confirm
    /// its directly managed shell has exited before the host gets an ack.
    pub fn stop_and_wait(&self, lease_id: Uuid) -> io::Result<()> {
        self.0.stop_and_wait(lease_id)
    }
}

impl TerminalRegistry {
    /// `environment_json` is the trusted host's LINDEN_TERMINAL_ENVIRONMENT
    /// snapshot. Nothing is copied from the engine process environment.
    pub fn new(environment_json: &str) -> Result<Self, &'static str> {
        let value: Value = serde_json::from_str(environment_json)
            .map_err(|_| "Invalid terminal environment snapshot")?;
        let object = value
            .as_object()
            .ok_or("Invalid terminal environment snapshot")?;
        if object.len() > MAX_ENV_ENTRIES {
            return Err("Invalid terminal environment snapshot");
        }
        let mut total = 0usize;
        let mut environment = BTreeMap::new();
        for (key, value) in object {
            let value = value
                .as_str()
                .ok_or("Invalid terminal environment snapshot")?;
            // A desktop session can carry variables whose names are not shell names (for example `SENTRY-TRACE`).
            // A shell cannot use them, so they are left out instead of making the whole snapshot unusable.
            if !valid_env_key(key) {
                continue;
            }
            if value.contains('\0') {
                return Err("Invalid terminal environment snapshot");
            }
            total = total
                .checked_add(key.len())
                .and_then(|n| n.checked_add(value.len()))
                .ok_or("Invalid terminal environment snapshot")?;
            if total > MAX_ENV_BYTES {
                return Err("Invalid terminal environment snapshot");
            }
            environment.insert(key.clone(), value.to_owned());
        }
        Ok(Self {
            environment,
            terminals: Mutex::new(HashMap::new()),
            tickets: Mutex::new(HashMap::new()),
        })
    }

    fn get(&self, id: &str, location: &Path) -> Result<Arc<Terminal>, ApiError> {
        self.terminals
            .lock()
            .map_err(|_| ApiError::unavailable())?
            .get(id)
            .filter(|terminal| terminal.authority.directory == location)
            .cloned()
            .ok_or_else(pty_not_found)
    }

    fn issue_ticket(
        &self,
        terminal: &Terminal,
        workspace_id: Option<&str>,
        ttl: Duration,
    ) -> Result<String, ApiError> {
        let mut tickets = self.tickets.lock().map_err(|_| ApiError::unavailable())?;
        let now = Instant::now();
        tickets.retain(|_, ticket| ticket.expires_at > now);
        if tickets.len() >= MAX_TICKETS {
            return Err(ApiError::unavailable_reason("PTY ticket capacity reached"));
        }
        let info = terminal.info()?;
        let token = Uuid::new_v4().to_string();
        tickets.insert(
            token.clone(),
            Ticket {
                pty_id: info.id,
                directory: terminal.authority.directory.clone(),
                workspace_id: workspace_id.map(str::to_owned),
                expires_at: now + ttl,
            },
        );
        Ok(token)
    }

    fn consume_ticket(
        &self,
        ticket: &str,
        id: &str,
        directory: &Path,
        workspace_id: Option<&str>,
    ) -> bool {
        let Ok(mut tickets) = self.tickets.lock() else {
            return false;
        };
        let Some(record) = tickets.get(ticket) else {
            return false;
        };
        if record.expires_at <= Instant::now() {
            tickets.remove(ticket);
            return false;
        }
        if record.pty_id != id
            || record.directory != directory
            || record.workspace_id.as_deref() != workspace_id
        {
            return false;
        }
        tickets.remove(ticket);
        true
    }

    fn invalidate_tickets(&self, id: &str) {
        if let Ok(mut tickets) = self.tickets.lock() {
            tickets.retain(|_, ticket| ticket.pty_id != id);
        }
    }

    #[cfg(unix)]
    fn stop_and_wait(&self, lease_id: Uuid) -> io::Result<()> {
        // Creation holds this same lock through the final authority check and
        // insertion. A revocation cannot miss a shell spawned before it.
        let targets = self
            .terminals
            .lock()
            .map_err(|_| io::Error::other("PTY registry unavailable"))?
            .values()
            .filter(|terminal| {
                terminal
                    .authority
                    .lease_ids
                    .iter()
                    .any(|(_, id)| *id == lease_id)
            })
            .cloned()
            .collect::<Vec<_>>();
        for terminal in &targets {
            terminal.stop();
            if let Ok(info) = terminal.info() {
                self.invalidate_tickets(&info.id);
            }
        }
        for terminal in targets {
            terminal.wait_for_exit()?;
        }
        Ok(())
    }

    #[cfg(not(unix))]
    fn stop_and_wait(&self, _lease_id: Uuid) -> io::Result<()> {
        Ok(())
    }
}

impl Drop for TerminalRegistry {
    fn drop(&mut self) {
        if let Ok(terminals) = self.terminals.lock() {
            for terminal in terminals.values() {
                terminal.stop();
            }
        }
    }
}

fn valid_env_key(name: &str) -> bool {
    let mut bytes = name.bytes();
    matches!(bytes.next(), Some(b'A'..=b'Z' | b'a'..=b'z' | b'_'))
        && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

fn pty_not_found() -> ApiError {
    ApiError {
        status: StatusCode::NOT_FOUND,
        tag: "PtyNotFoundError",
        message: "PTY session not found",
        id: None,
    }
}

fn forbidden() -> ApiError {
    ApiError {
        status: StatusCode::FORBIDDEN,
        tag: "ForbiddenError",
        message: "Invalid PTY ticket or origin",
        id: None,
    }
}

fn query(input: Result<Query<PtyQuery>, QueryRejection>) -> Result<(PtyQuery, PathBuf), ApiError> {
    let Query(query) = input.map_err(|_| ApiError::invalid("Invalid PTY query"))?;
    if query.directory.len() > MAX_PATH_BYTES || !crate::work::fs::valid_location(&query.directory)
    {
        return Err(ApiError::invalid("Invalid PTY location"));
    }
    let canonical = fs::canonicalize(&query.directory)
        .map_err(|_| ApiError::invalid("Invalid PTY location"))?;
    if canonical != Path::new(&query.directory) || !canonical.is_dir() {
        return Err(ApiError::invalid("Invalid PTY location"));
    }
    if query
        .workspace_id
        .as_ref()
        .is_some_and(|id| id.len() > 128 || id.is_empty())
    {
        return Err(ApiError::invalid("Invalid PTY workspace"));
    }
    Ok((query, canonical))
}

fn authorization(
    state: &ServerState,
    directory: &Path,
    access: Access,
) -> Result<WorkAuthority, ApiError> {
    let text = directory
        .to_str()
        .ok_or_else(|| ApiError::invalid("Invalid PTY location"))?;
    let mut roots = crate::work::fs::authorized_roots(state, text, access)?;
    roots.sort();
    roots.dedup();
    if !roots.contains(&directory.to_path_buf()) {
        return Err(ApiError::unavailable_reason("PTY requires a work folder"));
    }
    let authority = WorkAuthority::new(state, directory, roots, access)?;
    if !authority.valid_now() {
        return Err(ApiError::unavailable_reason(
            "PTY work authorization changed",
        ));
    }
    Ok(authority)
}

fn registry(state: &ServerState) -> Result<&Arc<TerminalRegistry>, ApiError> {
    state
        .terminal_registry
        .as_ref()
        .ok_or_else(ApiError::unavailable)
}

fn wrapped(location: &Path, info: &PtyInfo) -> Json<Value> {
    Json(json!({"location":{"directory":location},"data":info}))
}

pub(crate) async fn list(
    State(state): State<ServerState>,
    access: Access,
    input: Result<Query<PtyQuery>, QueryRejection>,
) -> Result<Json<Value>, ApiError> {
    let (_, location) = query(input)?;
    let _ = authorization(&state, &location, access)?;
    let terminals = registry(&state)?
        .terminals
        .lock()
        .map_err(|_| ApiError::unavailable())?;
    let mut data = Vec::new();
    for terminal in terminals.values() {
        if terminal.authority.directory == location && terminal.authority.valid_now() {
            data.push(terminal.info()?);
        }
    }
    data.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(Json(json!({"location":{"directory":location},"data":data})))
}

pub(crate) async fn create(
    State(state): State<ServerState>,
    access: Access,
    input: Result<Query<PtyQuery>, QueryRejection>,
    body: Result<Json<CreateInput>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let (_, location) = query(input)?;
    let body = body
        .map_err(|_| ApiError::invalid("Invalid PTY create body"))?
        .0;
    if body.command.is_some() || body.args.is_some() {
        return Err(ApiError::invalid("PTY command selection is not authorized"));
    }
    let registry = registry(&state)?;
    if body
        .env
        .as_ref()
        .is_some_and(|env| env != &registry.environment)
    {
        return Err(ApiError::invalid(
            "PTY environment differs from host snapshot",
        ));
    }
    let authority = authorization(&state, &location, access)?;
    let raw_cwd = body
        .cwd
        .as_deref()
        .unwrap_or(location.to_str().unwrap_or_default());
    if raw_cwd.len() > MAX_PATH_BYTES || !crate::work::fs::valid_location(raw_cwd) {
        return Err(ApiError::invalid("Invalid PTY working folder"));
    }
    let cwd =
        fs::canonicalize(raw_cwd).map_err(|_| ApiError::invalid("Invalid PTY working folder"))?;
    if !cwd.is_dir() || !authority.roots.iter().any(|root| cwd.starts_with(root)) {
        return Err(ApiError::unavailable_reason(
            "PTY working folder is not authorized",
        ));
    }
    #[cfg(unix)]
    let authority = {
        let mut authority = authority;
        authority.cwd_identity = Some((
            cwd.clone(),
            identity(&cwd)
                .map_err(|_| ApiError::unavailable_reason("PTY working folder changed"))?,
        ));
        authority
    };
    let title = body.title.unwrap_or_default();
    if title.len() > 256 || title.contains('\0') {
        return Err(ApiError::invalid("Invalid PTY title"));
    }
    #[cfg(not(unix))]
    {
        let _ = (registry, authority, cwd, title);
        return Err(ApiError::unavailable_reason(
            "PTY is unavailable on this platform",
        ));
    }
    #[cfg(unix)]
    {
        let terminal = spawn_terminal(registry, authority, cwd, title)?;
        let info = terminal.info()?;
        Ok(wrapped(&location, &info))
    }
}

pub(crate) async fn get(
    State(state): State<ServerState>,
    access: Access,
    UrlPath(id): UrlPath<String>,
    input: Result<Query<PtyQuery>, QueryRejection>,
) -> Result<Json<Value>, ApiError> {
    let (_, location) = query(input)?;
    let _ = authorization(&state, &location, access)?;
    let terminal = registry(&state)?.get(&id, &location)?;
    if !terminal.authority.valid_now() {
        terminal.stop();
        return Err(pty_not_found());
    }
    Ok(wrapped(&location, &terminal.info()?))
}

pub(crate) async fn update(
    State(state): State<ServerState>,
    access: Access,
    UrlPath(id): UrlPath<String>,
    input: Result<Query<PtyQuery>, QueryRejection>,
    body: Result<Json<UpdateInput>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let (_, location) = query(input)?;
    let _ = authorization(&state, &location, access)?;
    let body = body
        .map_err(|_| ApiError::invalid("Invalid PTY update body"))?
        .0;
    let terminal = registry(&state)?.get(&id, &location)?;
    if !terminal.authority.valid_now() {
        terminal.stop();
        return Err(pty_not_found());
    }
    if body
        .title
        .as_ref()
        .is_some_and(|title| title.len() > 256 || title.contains('\0'))
    {
        return Err(ApiError::invalid("Invalid PTY title"));
    }
    #[cfg(unix)]
    if let Some(size) = body.size {
        terminal
            .resize(size)
            .map_err(|_| ApiError::invalid("Invalid PTY size"))?;
    }
    #[cfg(not(unix))]
    if body.size.is_some() {
        return Err(ApiError::unavailable_reason(
            "PTY is unavailable on this platform",
        ));
    }
    if let Some(title) = body.title {
        if !title.is_empty() {
            terminal
                .info
                .lock()
                .map_err(|_| ApiError::unavailable())?
                .title = title;
        }
    }
    Ok(wrapped(&location, &terminal.info()?))
}

pub(crate) async fn remove(
    State(state): State<ServerState>,
    access: Access,
    UrlPath(id): UrlPath<String>,
    input: Result<Query<PtyQuery>, QueryRejection>,
) -> Result<StatusCode, ApiError> {
    let (_, location) = query(input)?;
    let _ = authorization(&state, &location, access)?;
    let registry = registry(&state)?;
    let terminal = registry.get(&id, &location)?;
    if !terminal.authority.valid_now() {
        terminal.stop();
        return Err(pty_not_found());
    }
    registry.invalidate_tickets(&id);
    terminal.stop();
    #[cfg(unix)]
    {
        let waiting = terminal.clone();
        tokio::task::spawn_blocking(move || waiting.wait_for_exit())
            .await
            .map_err(|_| ApiError::unavailable())?
            .map_err(|_| ApiError::unavailable())?;
    }
    // Keep the terminal discoverable to host revocation until its worker has
    // confirmed child exit, even when HTTP DELETE races the control frame.
    registry
        .terminals
        .lock()
        .map_err(|_| ApiError::unavailable())?
        .remove(&id);
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn token(
    State(state): State<ServerState>,
    access: Access,
    UrlPath(id): UrlPath<String>,
    input: Result<Query<PtyQuery>, QueryRejection>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    if headers
        .get("x-linden-ticket")
        .and_then(|value| value.to_str().ok())
        != Some("1")
        || !crate::mcp::client::allowed_origin(&headers)
    {
        return Err(forbidden());
    }
    let (query, location) = query(input)?;
    let _ = authorization(&state, &location, access)?;
    let registry = registry(&state)?;
    let terminal = registry.get(&id, &location)?;
    if !terminal.authority.valid_now() || terminal.info()?.status != "running" {
        return Err(pty_not_found());
    }
    let ticket = registry.issue_ticket(&terminal, query.workspace_id.as_deref(), TICKET_TTL)?;
    Ok(Json(
        json!({"location":{"directory":location},"data":{"ticket":ticket,"expires_in":TICKET_TTL.as_secs()}}),
    ))
}

pub(crate) async fn websocket(
    State(state): State<ServerState>,
    access: Access,
    UrlPath(id): UrlPath<String>,
    input: Result<Query<PtyQuery>, QueryRejection>,
    headers: HeaderMap,
    upgrade: Result<WebSocketUpgrade, axum::extract::ws::rejection::WebSocketUpgradeRejection>,
) -> Result<Response, ApiError> {
    if !crate::mcp::client::allowed_origin(&headers) {
        return Err(forbidden());
    }
    let (query, location) = query(input)?;
    let _ = authorization(&state, &location, access)?;
    let registry = registry(&state)?;
    let terminal = registry.get(&id, &location)?;
    if let Some(ticket) = query.ticket.as_deref() {
        if !registry.consume_ticket(ticket, &id, &location, query.workspace_id.as_deref()) {
            return Err(forbidden());
        }
    }
    if !terminal.authority.valid_now() || terminal.info()?.status != "running" {
        terminal.stop();
        return Err(pty_not_found());
    }
    let upgrade = upgrade.map_err(|_| ApiError::invalid("WebSocket upgrade required"))?;
    let cursor = query
        .cursor
        .as_deref()
        .and_then(|value| value.parse::<i64>().ok())
        .filter(|value| *value >= -1);
    Ok(upgrade
        .max_message_size(MAX_INPUT_BYTES)
        .on_upgrade(move |socket| run_socket(terminal, socket, cursor))
        .into_response())
}

async fn run_socket(terminal: Arc<Terminal>, mut socket: WebSocket, cursor: Option<i64>) {
    let Ok((subscriber, mut receiver, replay, replay_cursor)) = terminal.attach(cursor) else {
        let _ = socket.send(Message::Close(None)).await;
        return;
    };
    for chunk in replay_chunks(&replay) {
        if socket.send(Message::Text(chunk.into())).await.is_err() {
            terminal.detach(subscriber);
            return;
        }
    }
    let mut meta = vec![0];
    meta.extend_from_slice(json!({"cursor":replay_cursor}).to_string().as_bytes());
    if socket.send(Message::Binary(meta.into())).await.is_err() {
        terminal.detach(subscriber);
        return;
    }
    let mut delivered_cursor = replay_cursor;
    loop {
        tokio::select! {
            inbound = socket.next() => match inbound {
                Some(Ok(Message::Text(text))) => {
                    if !terminal.authority.valid_now() || terminal.write(text.as_bytes()).is_err() { terminal.stop(); break; }
                }
                Some(Ok(Message::Binary(bytes))) => {
                    if !terminal.authority.valid_now() || std::str::from_utf8(&bytes).is_err() || terminal.write(&bytes).is_err() { terminal.stop(); break; }
                }
                Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                _ => {}
            },
            outbound = receiver.recv() => match outbound {
                Some(TerminalEvent::Data { text, start, end }) => {
                    if !terminal.authority.valid_now() { terminal.stop(); break; }
                    if end <= delivered_cursor { continue; }
                    let output = if start < delivered_cursor { suffix_from_utf16(&text, delivered_cursor - start) } else { text.as_str() };
                    if !output.is_empty() && socket.send(Message::Text(output.to_owned().into())).await.is_err() { break; }
                    delivered_cursor = end;
                }
                Some(TerminalEvent::End) | None => break,
            }
        }
    }
    terminal.detach(subscriber);
    let _ = socket.send(Message::Close(None)).await;
}

fn suffix_from_utf16(text: &str, offset: usize) -> &str {
    let mut units = 0;
    for (index, ch) in text.char_indices() {
        if units >= offset {
            return &text[index..];
        }
        units += ch.len_utf16();
    }
    ""
}

fn replay_chunks(text: &str) -> Vec<String> {
    let mut result = Vec::new();
    let mut from = 0;
    while from < text.len() {
        let mut to = (from + REPLAY_CHUNK).min(text.len());
        while !text.is_char_boundary(to) {
            to -= 1;
        }
        result.push(text[from..to].to_owned());
        from = to;
    }
    result
}

#[cfg(unix)]
fn spawn_terminal(
    registry: &TerminalRegistry,
    authority: WorkAuthority,
    cwd: PathBuf,
    title: String,
) -> Result<Arc<Terminal>, ApiError> {
    let mut terminals = registry
        .terminals
        .lock()
        .map_err(|_| ApiError::unavailable())?;
    // The old engine retained at most 25 exited terminals. Keep that useful
    // status window without allowing exited or revoked work to occupy all 32
    // running slots forever.
    let mut removed = Vec::new();
    terminals.retain(|id, terminal| {
        if terminal.authority.valid_now() {
            true
        } else {
            terminal.stop();
            // A cancelled shell stays tracked until its worker confirms exit.
            let exited = terminal.info().is_ok_and(|info| info.status == "exited");
            if exited {
                removed.push(id.clone());
            }
            !exited
        }
    });
    let mut exited: Vec<_> = terminals
        .iter()
        .filter_map(|(id, terminal)| {
            terminal
                .info()
                .ok()
                .filter(|info| info.status == "exited")
                .map(|_| (id.clone(), terminal.created_at))
        })
        .collect();
    exited.sort_by_key(|(_, created_at)| *created_at);
    while exited.len() >= EXITED_LIMIT || terminals.len() >= MAX_TERMINALS {
        let Some((id, _)) = exited.first().cloned() else {
            break;
        };
        exited.remove(0);
        terminals.remove(&id);
        removed.push(id);
    }
    for id in removed {
        registry.invalidate_tickets(&id);
    }
    if terminals.len() >= MAX_TERMINALS {
        return Err(ApiError::unavailable_reason("PTY session capacity reached"));
    }
    if !authority.valid_now() {
        return Err(ApiError::unavailable_reason(
            "PTY work authorization changed",
        ));
    }
    let shell = registry
        .environment
        .get("SHELL")
        .filter(|shell| Path::new(shell).is_absolute() && Path::new(shell).is_file())
        .map(String::as_str)
        .unwrap_or("/bin/sh");
    let shell = fs::canonicalize(shell)
        .map_err(|_| ApiError::unavailable_reason("PTY shell unavailable"))?;
    let (child, master, args) = spawn_pty(&shell, &cwd, &registry.environment)
        .map_err(|_| ApiError::unavailable_reason("PTY process could not start"))?;
    let writer = master
        .try_clone()
        .map_err(|_| ApiError::unavailable_reason("PTY process could not start"))?;
    let id = format!("pty_{}", Uuid::new_v4().simple());
    let pid = child.id();
    let terminal = Arc::new(Terminal {
        created_at: Instant::now(),
        info: Mutex::new(PtyInfo {
            id: id.clone(),
            title: if title.is_empty() {
                format!("Terminal {}", &id[id.len() - 4..])
            } else {
                title
            },
            command: shell.to_string_lossy().into_owned(),
            args,
            cwd: cwd.to_string_lossy().into_owned(),
            status: "running",
            pid,
            exit_code: None,
        }),
        output: Mutex::new(TerminalOutput {
            retained: String::new(),
            first_cursor: 0,
            cursor: 0,
            subscribers: HashMap::new(),
        }),
        authority,
        stop: AtomicBool::new(false),
        master: Mutex::new(Some(writer)),
        worker: Mutex::new(WorkerState::default()),
        worker_done: Condvar::new(),
    });
    let worker_terminal = terminal.clone();
    let worker = std::thread::Builder::new()
        .name("linden-pty".into())
        .spawn(move || run_terminal(worker_terminal, child, master))
        .map_err(|_| ApiError::unavailable_reason("PTY worker could not start"))?;
    terminal
        .worker
        .lock()
        .map_err(|_| ApiError::unavailable())?
        .handle = Some(worker);
    terminals.insert(id, terminal.clone());
    Ok(terminal)
}

#[cfg(unix)]
struct ChildGuard {
    child: Child,
    reaped: bool,
}

#[cfg(unix)]
impl ChildGuard {
    fn new(child: Child) -> Self {
        Self {
            child,
            reaped: false,
        }
    }
    fn id(&self) -> u32 {
        self.child.id()
    }
    fn try_wait(&mut self) -> io::Result<Option<std::process::ExitStatus>> {
        self.child.try_wait()
    }
    fn wait(&mut self) -> io::Result<std::process::ExitStatus> {
        self.child.wait()
    }
}

#[cfg(unix)]
impl Drop for ChildGuard {
    fn drop(&mut self) {
        if !self.reaped {
            kill_group(self.child.id());
            let _ = self.child.wait();
        }
    }
}

#[cfg(unix)]
fn spawn_pty(
    shell: &Path,
    cwd: &Path,
    environment: &BTreeMap<String, String>,
) -> io::Result<(ChildGuard, File, Vec<String>)> {
    let mut master_fd = -1;
    let mut slave_fd = -1;
    // SAFETY: openpty writes two owned descriptors to live stack locations.
    if unsafe {
        libc::openpty(
            &mut master_fd,
            &mut slave_fd,
            std::ptr::null_mut(),
            std::ptr::null(),
            std::ptr::null(),
        )
    } < 0
    {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: successful openpty transfers ownership of both descriptors.
    let master = unsafe { File::from_raw_fd(master_fd) };
    // SAFETY: successful openpty transfers ownership of both descriptors.
    let slave = unsafe { File::from_raw_fd(slave_fd) };
    let root = Dir::open_ambient_dir(cwd, ambient_authority())?;
    if identity(cwd)? != {
        let metadata = root.dir_metadata()?;
        (metadata.dev(), metadata.ino())
    } {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "PTY folder changed",
        ));
    }
    let root_fd = root.as_raw_fd();
    let tty_fd = slave.as_raw_fd();
    let mut command = Command::new(shell);
    let name = shell
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    let args = if matches!(name, "bash" | "zsh" | "fish") {
        vec!["-l".to_owned()]
    } else {
        Vec::new()
    };
    command
        .args(&args)
        .env_clear()
        .envs(environment)
        .env("TERM", "xterm-256color")
        .env("LINDEN_TERMINAL", "1");
    command
        .stdin(Stdio::from(slave.try_clone()?))
        .stdout(Stdio::from(slave.try_clone()?))
        .stderr(Stdio::from(slave.try_clone()?));
    // SAFETY: pre_exec only invokes async-signal-safe syscalls with already-open
    // descriptors; the parent holds `root` and `slave` until spawn returns.
    unsafe {
        command.pre_exec(move || {
            if libc::setsid() < 0
                || libc::ioctl(tty_fd, libc::TIOCSCTTY, 0) < 0
                || libc::fchdir(root_fd) < 0
            {
                Err(io::Error::last_os_error())
            } else {
                Ok(())
            }
        });
    }
    let child = command.spawn()?;
    let child = ChildGuard::new(child);
    drop(slave);
    drop(root);
    let flags = unsafe { libc::fcntl(master.as_raw_fd(), libc::F_GETFL) };
    if flags < 0
        || unsafe { libc::fcntl(master.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok((child, master, args))
}

#[cfg(unix)]
fn kill_group(pid: u32) {
    if pid > 0 && pid <= i32::MAX as u32 {
        // SAFETY: the child starts a new session/process group in pre_exec.
        unsafe {
            libc::kill(-(pid as i32), libc::SIGKILL);
        }
    }
}

#[cfg(unix)]
fn run_terminal(
    terminal: Arc<Terminal>,
    mut child: ChildGuard,
    mut master: File,
) -> io::Result<()> {
    let mut data = [0u8; 8192];
    let mut pending_utf8 = Vec::new();
    let mut last_auth = Instant::now() - Duration::from_secs(1);
    let mut status = None;
    let mut exited_at: Option<Instant> = None;
    loop {
        if terminal.stop.load(Ordering::Acquire) {
            if !child.reaped {
                kill_group(child.id());
            }
            break;
        }
        if last_auth.elapsed() >= Duration::from_millis(200) {
            last_auth = Instant::now();
            if !terminal.authority.valid_now() {
                if !child.reaped {
                    kill_group(child.id());
                }
                break;
            }
        }
        let mut read_data = false;
        match master.read(&mut data) {
            Ok(0) => {}
            Ok(n) => {
                read_data = true;
                pending_utf8.extend_from_slice(&data[..n]);
                match std::str::from_utf8(&pending_utf8) {
                    Ok(text) => {
                        terminal.emit(text.to_owned());
                        pending_utf8.clear();
                    }
                    Err(error) => {
                        let complete = error.valid_up_to();
                        if complete > 0 {
                            let text =
                                String::from_utf8_lossy(&pending_utf8[..complete]).into_owned();
                            terminal.emit(text);
                            pending_utf8.drain(..complete);
                        }
                        if error.error_len().is_some() {
                            terminal.emit("\u{FFFD}".into());
                            pending_utf8.drain(..1);
                        }
                    }
                }
            }
            Err(error)
                if error.kind() == io::ErrorKind::WouldBlock
                    || error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) if error.raw_os_error() == Some(libc::EIO) => {
                if status.is_none() {
                    status = child.try_wait().ok().flatten();
                    child.reaped = status.is_some();
                    if !child.reaped {
                        kill_group(child.id());
                    }
                }
                break;
            }
            Err(_) => {
                if !child.reaped {
                    kill_group(child.id());
                }
                break;
            }
        }
        if status.is_none() {
            match child.try_wait() {
                Ok(Some(exit)) => {
                    child.reaped = true;
                    status = Some(exit);
                    exited_at = Some(Instant::now());
                }
                Ok(None) => {}
                Err(_) => {
                    kill_group(child.id());
                    break;
                }
            }
        }
        if exited_at.is_some_and(|at| at.elapsed() >= Duration::from_secs(1)) {
            break;
        }
        if !read_data {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    if !pending_utf8.is_empty() {
        terminal.emit(String::from_utf8_lossy(&pending_utf8).into_owned());
    }
    if status.is_none() {
        status = Some(child.wait()?);
        child.reaped = true;
    }
    let code = status
        .and_then(|status| {
            status
                .code()
                .or_else(|| status.signal().map(|signal| 128 + signal))
        })
        .unwrap_or(1)
        .max(0) as u32;
    terminal.finish(code);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn environment_is_explicit_bounded_and_never_inherited() {
        assert!(
            TerminalRegistry::new(r#"{"PATH":"/bin","HOME":"/tmp","SHELL":"/bin/sh"}"#).is_ok()
        );
        for malformed in ["{} trailing", r#"{"A":"x\u0000y"}"#, r#"{"A":3}"#] {
            assert!(TerminalRegistry::new(malformed).is_err());
        }
        let registry = TerminalRegistry::new(r#"{"BAD-NAME":"x","PATH":"/bin"}"#).unwrap();
        assert_eq!(
            registry.environment,
            BTreeMap::from([("PATH".to_owned(), "/bin".to_owned())])
        );
    }
    #[test]
    fn replay_cursor_uses_utf16_and_chunks_at_character_boundaries() {
        assert_eq!(suffix_from_utf16("a😀b", 3), "b");
        let text = format!("{}😀", "x".repeat(REPLAY_CHUNK));
        assert_eq!(replay_chunks(&text).concat(), text);
    }
    #[test]
    fn ticket_is_one_use_scoped_and_expires() {
        let registry = TerminalRegistry::new("{}").unwrap();
        let directory = Path::new("/tmp/pty-fixture");
        let id = "pty_fixture";
        let token = Uuid::new_v4().to_string();
        registry.tickets.lock().unwrap().insert(
            token.clone(),
            Ticket {
                pty_id: id.into(),
                directory: directory.into(),
                workspace_id: None,
                expires_at: Instant::now() + TICKET_TTL,
            },
        );
        assert!(!registry.consume_ticket(&token, id, Path::new("/tmp/other"), None));
        assert!(registry.consume_ticket(&token, id, directory, None));
        assert!(!registry.consume_ticket(&token, id, directory, None));
        registry.tickets.lock().unwrap().insert(
            token.clone(),
            Ticket {
                pty_id: id.into(),
                directory: directory.into(),
                workspace_id: None,
                expires_at: Instant::now(),
            },
        );
        assert!(!registry.consume_ticket(&token, id, directory, None));
    }
}
