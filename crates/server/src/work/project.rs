//! Bounded, filesystem-backed compatibility for the host's location and
//! Git workspace endpoints. No remote Git operation or user shell is run.

// Project identity of a folder is shared; location, file search, Git and
// worktree routes are coding features.
#[cfg(feature = "coding")]
use crate::pre_session::{WorkLeasePermit, WorkspaceSource};
#[cfg(all(unix, feature = "coding"))]
use crate::prompt_api::open_nofollow_directory;
#[cfg(feature = "coding")]
use crate::work::folder_access::{self, Access};
#[cfg(feature = "coding")]
use crate::work::fs::valid_location;
#[cfg(feature = "coding")]
use crate::work::fs::{authorized_roots, selected_root};
#[cfg(feature = "coding")]
use crate::ServerState;
use crate::{prompt_api::AttachmentRoot, ApiError};
#[cfg(feature = "coding")]
use axum::extract::{rejection::QueryRejection, Query, State};
#[cfg(feature = "coding")]
use axum::http::StatusCode;
#[cfg(feature = "coding")]
use axum::response::{IntoResponse, Response};
#[cfg(feature = "coding")]
use axum::Json;
use cap_std::fs::Dir;
#[cfg(all(unix, feature = "coding"))]
use cap_std::fs::PermissionsExt as _;
#[cfg(feature = "coding")]
use serde::Deserialize;
#[cfg(feature = "coding")]
use serde_json::{json, Value};
use sha1::{Digest, Sha1};
#[cfg(feature = "coding")]
use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::io::Read;
#[cfg(unix)]
use std::os::fd::AsRawFd;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
#[cfg(all(unix, feature = "coding"))]
use std::os::unix::fs::PermissionsExt;
#[cfg(unix)]
use std::os::unix::process::CommandExt;
use std::path::{Component, Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};
#[cfg(feature = "coding")]
use tokio::task;
use url::Url;
#[cfg(feature = "coding")]
use uuid::Uuid;

const MAX_DIRECTORY_BYTES: usize = 4096;
#[cfg(feature = "coding")]
const MAX_FIND_QUERY_BYTES: usize = 512;
#[cfg(feature = "coding")]
const MAX_FIND_ENTRIES: usize = 100_000;
#[cfg(feature = "coding")]
const MAX_FIND_DEPTH: usize = 32;
#[cfg(feature = "coding")]
const MAX_FIND_RESULTS: usize = 200;
const MAX_GIT_OUTPUT: u64 = 256 * 1024;
const GIT_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ProjectIdentity {
    pub id: String,
    pub directory: PathBuf,
    pub canonical: PathBuf,
    pub git: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg(feature = "coding")]
pub(crate) struct LocationQuery {
    #[serde(rename = "location[directory]", alias = "directory")]
    directory: Option<String>,
}

#[cfg(feature = "coding")]
fn requested_location(
    input: Result<Query<LocationQuery>, QueryRejection>,
) -> Result<PathBuf, ApiError> {
    let Query(query) = input.map_err(|_| ApiError::invalid("Invalid location"))?;
    let directory = query
        .directory
        .ok_or_else(|| ApiError::invalid("Missing location"))?;
    canonical_directory(&directory)
}

#[cfg(feature = "coding")]
async fn trusted_vcs_response<F>(
    state: ServerState,
    access: Access,
    query: Result<Query<LocationQuery>, QueryRejection>,
    failure: &'static str,
    operation: F,
) -> Result<Json<Value>, ApiError>
where
    F: FnOnce(&Path) -> Result<Value, ApiError> + Send + 'static,
{
    let directory = requested_location(query)?;
    let authority = WorkspaceAuthority::new(&state, &directory, access)?;
    let result = task::spawn_blocking(move || {
        authority.recheck(&state)?;
        let data = operation(&directory)?;
        authority.recheck(&state)?;
        Ok::<_, ApiError>(json!({"location":{"directory":directory},"data":data}))
    })
    .await
    .map_err(|_| ApiError::unavailable_reason(failure))??;
    Ok(Json(result))
}

fn canonical_directory(input: &str) -> Result<PathBuf, ApiError> {
    if input.is_empty() || input.len() > MAX_DIRECTORY_BYTES {
        return Err(ApiError::invalid("Invalid location"));
    }
    let path = Path::new(input);
    if !path.is_absolute()
        || path
            .components()
            .any(|component| matches!(component, Component::ParentDir))
    {
        return Err(ApiError::invalid("Invalid location"));
    }
    let canonical = path
        .canonicalize()
        .map_err(|_| ApiError::invalid("Location not found"))?;
    if !canonical.is_dir() {
        return Err(ApiError::invalid("Location is not a directory"));
    }
    Ok(canonical)
}

#[cfg(test)]
thread_local! {
    // A fake Git script and short timeout must not alter process-wide PATH.
    static TEST_GIT_SETTINGS: std::cell::RefCell<Option<(PathBuf, Duration)>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(all(test, unix))]
thread_local! {
    // Swap the path after its inode check but before the Git child starts.
    static TEST_GIT_BEFORE_SPAWN_SWAP: std::cell::RefCell<Option<(PathBuf, PathBuf, PathBuf)>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(all(test, target_os = "linux"))]
thread_local! {
    static TEST_WORKTREE_BEFORE_GIT_SWAP: std::cell::RefCell<Option<(PathBuf, PathBuf, PathBuf)>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(all(test, target_os = "linux"))]
thread_local! {
    static TEST_WORKTREE_BEFORE_GIT_PAUSE: std::cell::RefCell<Option<(
        std::sync::mpsc::Sender<()>,
        std::sync::mpsc::Receiver<()>,
    )>> = const { std::cell::RefCell::new(None) };
}

#[cfg(all(test, feature = "coding"))]
type FindPause = (
    PathBuf,
    std::sync::mpsc::Sender<()>,
    std::sync::mpsc::Receiver<()>,
);

#[cfg(all(test, feature = "coding"))]
static TEST_FIND_PAUSE: std::sync::OnceLock<std::sync::Mutex<Option<FindPause>>> =
    std::sync::OnceLock::new();

#[cfg(all(test, feature = "coding"))]
fn pause_find_for_test(location: &Path) {
    let pause = TEST_FIND_PAUSE.get_or_init(Default::default);
    let hook = {
        let mut hook = pause.lock().unwrap();
        if hook.as_ref().is_some_and(|(path, _, _)| path == location) {
            hook.take()
        } else {
            None
        }
    };
    if let Some((_, entered, release)) = hook {
        entered.send(()).unwrap();
        release.recv().unwrap();
    }
}

#[cfg(all(test, target_os = "linux", feature = "coding"))]
fn swap_worktree_target_before_git_for_test() -> Result<(), ApiError> {
    TEST_WORKTREE_BEFORE_GIT_PAUSE.with(|pause| {
        if let Some((entered, release)) = pause.borrow_mut().take() {
            entered.send(()).unwrap();
            release.recv().unwrap();
        }
    });
    TEST_WORKTREE_BEFORE_GIT_SWAP.with(|swap| {
        if let Some((target, retired, outside)) = swap.borrow_mut().take() {
            std::fs::rename(&target, &retired)
                .map_err(|_| ApiError::unavailable_reason("Git test path swap failed"))?;
            std::os::unix::fs::symlink(outside, target)
                .map_err(|_| ApiError::unavailable_reason("Git test path swap failed"))?;
        }
        Ok(())
    })
}

#[cfg(all(test, unix, feature = "coding"))]
thread_local! {
    // Replace an untracked file after it has been opened or snapshotted.
    static TEST_UNTRACKED_PATH_SWAP: std::cell::RefCell<Option<(PathBuf, PathBuf, PathBuf)>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(all(test, unix, feature = "coding"))]
fn swap_untracked_path_for_test() -> Result<(), ApiError> {
    TEST_UNTRACKED_PATH_SWAP.with(|swap| {
        if let Some((source, retired, replacement)) = swap.borrow_mut().take() {
            std::fs::rename(&source, retired)
                .map_err(|_| ApiError::unavailable_reason("Git test path swap failed"))?;
            std::os::unix::fs::symlink(replacement, source)
                .map_err(|_| ApiError::unavailable_reason("Git test path swap failed"))?;
        }
        Ok(())
    })
}

fn git_timeout() -> Duration {
    #[cfg(test)]
    if let Some(timeout) =
        TEST_GIT_SETTINGS.with(|settings| settings.borrow().as_ref().map(|(_, timeout)| *timeout))
    {
        return timeout;
    }
    GIT_TIMEOUT
}

#[cfg(unix)]
fn set_nonblocking(pipe: &impl AsRawFd) -> Result<(), ApiError> {
    let fd = pipe.as_raw_fd();
    // SAFETY: fd belongs to the open child pipe and fcntl only changes flags.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags < 0 || unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err(ApiError::unavailable_reason("Git operation failed"));
    }
    Ok(())
}

#[cfg(unix)]
fn read_git_output(mut child: Child, max_output: u64) -> Result<(ExitStatus, Vec<u8>), ApiError> {
    let result = (|| {
        let mut stdout = child
            .stdout
            .take()
            .ok_or_else(|| ApiError::unavailable_reason("Git operation failed"))?;
        set_nonblocking(&stdout)?;
        let deadline = Instant::now() + git_timeout();
        let mut status = None;
        let mut closed = false;
        let mut output = Vec::new();
        let mut buffer = [0_u8; 16 * 1024];
        loop {
            if Instant::now() >= deadline {
                return Err(ApiError::unavailable_reason("Git operation timed out"));
            }
            let mut progressed = false;
            if status.is_none() {
                status = child
                    .try_wait()
                    .map_err(|_| ApiError::unavailable_reason("Git operation failed"))?;
                progressed = status.is_some();
            }
            if !closed {
                match stdout.read(&mut buffer) {
                    Ok(0) => {
                        closed = true;
                        progressed = true;
                    }
                    Ok(count) => {
                        if count > (max_output as usize).saturating_sub(output.len()) {
                            return Err(ApiError::unavailable_reason("Git output too large"));
                        }
                        output.extend_from_slice(&buffer[..count]);
                        progressed = true;
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
                    Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                    Err(_) => return Err(ApiError::unavailable_reason("Git operation failed")),
                }
            }
            if let Some(status) = status {
                if closed {
                    return Ok((status, output));
                }
            }
            if !progressed {
                std::thread::sleep(
                    Duration::from_millis(5)
                        .min(deadline.saturating_duration_since(Instant::now())),
                );
            }
        }
    })();
    if result.is_err() {
        let _ = child.kill();
        let _ = child.wait();
    }
    result
}

#[cfg(not(unix))]
fn read_git_output(mut child: Child, max_output: u64) -> Result<(ExitStatus, Vec<u8>), ApiError> {
    let result = (|| {
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| ApiError::unavailable_reason("Git operation failed"))?;
        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::Builder::new()
            .spawn(move || {
                let mut output = Vec::new();
                let result = stdout
                    .take(max_output + 1)
                    .read_to_end(&mut output)
                    .map(|_| output)
                    .map_err(|_| ());
                let _ = sender.send(result);
            })
            .map_err(|_| ApiError::unavailable_reason("Git operation failed"))?;
        let deadline = Instant::now() + git_timeout();
        let mut status = None;
        let mut output = None;
        loop {
            if Instant::now() >= deadline {
                return Err(ApiError::unavailable_reason("Git operation timed out"));
            }
            if status.is_none() {
                status = child
                    .try_wait()
                    .map_err(|_| ApiError::unavailable_reason("Git operation failed"))?;
            }
            match receiver.recv_timeout(
                Duration::from_millis(5).min(deadline.saturating_duration_since(Instant::now())),
            ) {
                Ok(Ok(bytes)) if bytes.len() as u64 > max_output => {
                    return Err(ApiError::unavailable_reason("Git output too large"));
                }
                Ok(Ok(bytes)) => output = Some(bytes),
                Ok(Err(())) => return Err(ApiError::unavailable_reason("Git operation failed")),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) if output.is_none() => {
                    return Err(ApiError::unavailable_reason("Git operation failed"));
                }
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {}
            }
            if let Some(status) = status {
                if let Some(output) = output.take() {
                    return Ok((status, output));
                }
            }
        }
    })();
    if result.is_err() {
        let _ = child.kill();
        let _ = child.wait();
    }
    result
}

fn run_git_raw_with_limit_at<I, S>(
    directory: &Path,
    pinned_root: Option<&Dir>,
    args: I,
    max_output: u64,
    read_only: bool,
) -> Result<(ExitStatus, Vec<u8>), ApiError>
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    #[cfg(all(test, unix))]
    let mut command = if let Some(script) =
        TEST_GIT_SETTINGS.with(|settings| settings.borrow().as_ref().map(|(path, _)| path.clone()))
    {
        let mut command = Command::new("/bin/sh");
        command.arg(script);
        command
    } else {
        Command::new(crate::work::git::executable().map_err(ApiError::unavailable_reason)?)
    };
    #[cfg(not(all(test, unix)))]
    let mut command =
        Command::new(crate::work::git::executable().map_err(ApiError::unavailable_reason)?);
    // Freeze the inherited non-Git environment. Git's repository, object,
    // index, config and trace variables can redirect reads or writes.
    let child_environment = std::env::vars_os().filter(|(name, _)| {
        !name
            .to_string_lossy()
            .get(..4)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("GIT_"))
    });
    command.env_clear().envs(child_environment);
    #[cfg(unix)]
    let root = match pinned_root {
        Some(root) => root
            .try_clone()
            .map_err(|_| ApiError::unavailable_reason("Git directory unavailable"))?,
        None => AttachmentRoot::open(directory)?.into_directory(),
    };
    #[cfg(not(unix))]
    let _ = pinned_root;
    #[cfg(unix)]
    let initial_identity = directory_identity(&root)?;
    #[cfg(unix)]
    {
        let current = AttachmentRoot::open(directory)?.into_directory();
        if directory_identity(&current)? != initial_identity {
            return Err(ApiError::unavailable_reason("Git directory changed"));
        }
        let child_root = root
            .try_clone()
            .map_err(|_| ApiError::unavailable_reason("Git directory unavailable"))?;
        command.env_remove("PWD");
        // SAFETY: the child uses only the async-signal-safe fchdir syscall
        // before exec; the cloned descriptor keeps the checked directory open.
        unsafe {
            command.pre_exec(move || {
                if libc::fchdir(child_root.as_raw_fd()) < 0 {
                    Err(std::io::Error::last_os_error())
                } else {
                    Ok(())
                }
            });
        }
    }
    #[cfg(all(test, unix))]
    TEST_GIT_BEFORE_SPAWN_SWAP.with(|swap| {
        if let Some((source, retired, replacement)) = swap.borrow_mut().take() {
            std::fs::rename(source, retired)
                .map_err(|_| ApiError::unavailable_reason("Git test path swap failed"))?;
            std::fs::rename(replacement, directory)
                .map_err(|_| ApiError::unavailable_reason("Git test path swap failed"))?;
        }
        Ok::<(), ApiError>(())
    })?;
    #[cfg(not(unix))]
    command.current_dir(directory);
    command
        .arg("--no-pager")
        .arg("--no-optional-locks")
        .arg("--literal-pathspecs")
        .args(args)
        .env("LC_ALL", "C")
        .env("GIT_TERMINAL_PROMPT", "0");
    // A partial clone can fetch missing objects during a read-only query.
    // Do not perform that implicit network operation when inspecting status,
    // branches, identity, or diffs. Worktree mutation keeps Git's normal
    // repository behavior, subject to the user's selected work folder.
    if read_only {
        command.env("GIT_NO_LAZY_FETCH", "1");
    }
    let child = command
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .stdin(Stdio::null())
        .spawn()
        .map_err(|_| ApiError::unavailable_reason("Git executable unavailable"))?;
    let output = read_git_output(child, max_output)?;
    #[cfg(unix)]
    {
        let current = AttachmentRoot::open(directory)?.into_directory();
        if directory_identity(&current)? != initial_identity {
            return Err(ApiError::unavailable_reason("Git directory changed"));
        }
    }
    Ok(output)
}

fn run_git_raw_with_limit<I, S>(
    directory: &Path,
    args: I,
    max_output: u64,
) -> Result<(ExitStatus, Vec<u8>), ApiError>
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    run_git_raw_with_limit_at(directory, None, args, max_output, true)
}

fn run_git_raw<I, S>(directory: &Path, args: I) -> Result<(ExitStatus, Vec<u8>), ApiError>
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    run_git_raw_with_limit(directory, args, MAX_GIT_OUTPUT)
}

#[cfg(feature = "coding")]
fn run_git_with_limit<I, S>(
    directory: &Path,
    args: I,
    max_output: u64,
) -> Result<Option<Vec<u8>>, ApiError>
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    let (status, output) = run_git_raw_with_limit(directory, args, max_output)?;
    Ok(status.success().then_some(output))
}

fn run_git<I, S>(directory: &Path, args: I) -> Result<Option<Vec<u8>>, ApiError>
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    let (status, output) = run_git_raw(directory, args)?;
    Ok(status.success().then_some(output))
}

fn git_text(bytes: Vec<u8>) -> Result<String, ApiError> {
    String::from_utf8(bytes)
        .map_err(|_| ApiError::unavailable_reason("Git output is not valid UTF-8"))
}

#[cfg(unix)]
fn git_path(bytes: &[u8]) -> Result<PathBuf, ApiError> {
    use std::os::unix::ffi::OsStringExt;
    Ok(PathBuf::from(OsString::from_vec(bytes.to_vec())))
}

#[cfg(not(unix))]
fn git_path(bytes: &[u8]) -> Result<PathBuf, ApiError> {
    let text = std::str::from_utf8(bytes)
        .map_err(|_| ApiError::unavailable_reason("Git path is not valid UTF-8"))?;
    Ok(PathBuf::from(text))
}

fn git_value(directory: &Path, args: &[&str]) -> Result<Option<String>, ApiError> {
    run_git(directory, args)?
        .map(git_text)
        .transpose()
        .map(|value| {
            value
                .map(|text| text.trim().to_owned())
                .filter(|text| !text.is_empty())
        })
}

fn first_marker(path: &Path) -> Result<Option<(PathBuf, &'static str)>, ApiError> {
    for ancestor in path.ancestors() {
        for marker in [".git", ".hg"] {
            match ancestor.join(marker).symlink_metadata() {
                Ok(_) => return Ok(Some((ancestor.to_owned(), marker))),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => return Err(ApiError::unavailable_reason("Project marker is unreadable")),
            }
        }
    }
    Ok(None)
}

fn sha1_hex(input: &str) -> String {
    format!("{:x}", Sha1::digest(input.as_bytes()))
}

fn remote_id(input: &str) -> Option<String> {
    let value = input.trim();
    let parts = if let Ok(url) = Url::parse(value) {
        if url.scheme() == "file" {
            return None;
        }
        (url.host_str()?.to_owned(), url.path().to_owned())
    } else {
        let (authority, pathname) = value.split_once(':')?;
        if authority.contains('/') || pathname.is_empty() {
            return None;
        }
        let host = authority.rsplit('@').next()?.to_owned();
        (host, pathname.to_owned())
    };
    let host = parts.0.to_lowercase();
    let mut pathname = parts
        .1
        .trim_start_matches('/')
        .trim_end_matches('/')
        .to_owned();
    if let Some(stripped) = pathname.strip_suffix(".git") {
        pathname = stripped.to_owned();
    }
    if host.is_empty() || pathname.is_empty() {
        return None;
    }
    Some(sha1_hex(&format!("git-remote:{host}/{pathname}")))
}

fn git_paths(root: &Path) -> Result<(PathBuf, PathBuf, PathBuf), ApiError> {
    let output = run_git(
        root,
        [
            "rev-parse",
            "--git-dir",
            "--git-common-dir",
            "--show-toplevel",
        ],
    )?
    .ok_or_else(|| ApiError::unavailable_reason("Git project identity cannot be verified"))?;
    let output = git_text(output)?;
    let mut lines = output.lines();
    let git_dir = lines
        .next()
        .filter(|line| !line.is_empty())
        .ok_or_else(|| ApiError::unavailable_reason("Git project identity cannot be verified"))?;
    let common_dir = lines
        .next()
        .filter(|line| !line.is_empty())
        .ok_or_else(|| ApiError::unavailable_reason("Git project identity cannot be verified"))?;
    let top = lines
        .next()
        .filter(|line| !line.is_empty())
        .ok_or_else(|| ApiError::unavailable_reason("Git project identity cannot be verified"))?;
    let resolve = |raw: &str| {
        let path = Path::new(raw);
        (if path.is_absolute() {
            path.to_owned()
        } else {
            root.join(path)
        })
        .canonicalize()
        .map_err(|_| ApiError::unavailable_reason("Git project identity cannot be verified"))
    };
    Ok((resolve(git_dir)?, resolve(common_dir)?, resolve(top)?))
}

fn registered_worktrees(root: &Path) -> Result<Vec<PathBuf>, ApiError> {
    let output = run_git(root, ["worktree", "list", "--porcelain", "-z"])?
        .ok_or_else(|| ApiError::unavailable_reason("Git worktree inventory unavailable"))?;
    let mut paths = Vec::new();
    for field in output.split(|byte| *byte == 0) {
        if let Some(path) = field.strip_prefix(b"worktree ") {
            let candidate = git_path(path)?;
            if !candidate.is_absolute() || candidate.as_os_str().len() > MAX_DIRECTORY_BYTES {
                return Err(ApiError::unavailable_reason(
                    "Git worktree inventory is invalid",
                ));
            }
            paths.push(candidate);
        }
    }
    if paths.is_empty() {
        return Err(ApiError::unavailable_reason(
            "Git worktree inventory is empty",
        ));
    }
    Ok(paths)
}

/// Resolve a Git repository's project identity. A linked worktree shares its
/// main checkout's project ID, while its own root remains the tool location.
pub(crate) fn resolve_directory(path: &Path) -> Result<ProjectIdentity, ApiError> {
    let input = path
        .to_str()
        .ok_or_else(|| ApiError::invalid("Location must be valid UTF-8"))?;
    let directory = canonical_directory(input)?;
    let Some((marker_root, marker)) = first_marker(&directory)? else {
        return Ok(ProjectIdentity {
            id: sha1_hex(&format!("directory:{}", directory.display())),
            directory: directory.clone(),
            canonical: directory,
            git: false,
        });
    };
    if marker == ".hg" {
        return Err(ApiError::unavailable_reason(
            "Mercurial project identity is unavailable",
        ));
    }
    let (git_dir, common_dir, worktree) = git_paths(&marker_root)?;
    let id = if let Some(id) =
        git_value(&worktree, &["remote", "get-url", "origin"])?.and_then(|url| remote_id(&url))
    {
        id
    } else {
        git_value(&worktree, &["rev-list", "--max-parents=0", "HEAD"])?
            .and_then(|value| {
                value
                    .lines()
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .min()
                    .map(str::to_owned)
            })
            .unwrap_or_else(|| "global".into())
    };
    let canonical = if git_dir == common_dir {
        worktree.clone()
    } else {
        registered_worktrees(&worktree)?
            .into_iter()
            .next()
            .unwrap_or_else(|| worktree.clone())
    };
    Ok(ProjectIdentity {
        id,
        directory: worktree,
        canonical,
        git: true,
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg(feature = "coding")]
pub(crate) struct FindQuery {
    #[serde(rename = "location[directory]", alias = "directory")]
    directory: Option<String>,
    query: String,
    r#type: Option<String>,
    limit: Option<usize>,
}

#[cfg(feature = "coding")]
fn find_score(path: &str, query: &str) -> Option<(u8, usize)> {
    if query.is_empty() {
        return Some((4, path.len()));
    }
    let lower = path.to_lowercase();
    let name = lower.rsplit('/').next().unwrap_or(&lower);
    let query = query.to_lowercase();
    if name.starts_with(query.as_str()) {
        return Some((0, path.len()));
    }
    if name.contains(query.as_str()) {
        return Some((1, path.len()));
    }
    if lower.contains(query.as_str()) {
        return Some((2, path.len()));
    }
    let mut chars = query.chars();
    let mut next = chars.next();
    for character in lower.chars() {
        if Some(character) == next {
            next = chars.next();
            if next.is_none() {
                return Some((3, path.len()));
            }
        }
    }
    None
}

#[cfg(unix)]
#[cfg(feature = "coding")]
fn scan_find_directory(
    directory: &Dir,
    relative: &Path,
    depth: usize,
    query: &str,
    kind: Option<&str>,
    scanned: &mut usize,
    found: &mut Vec<((u8, usize), String, &'static str)>,
) {
    if depth >= MAX_FIND_DEPTH || *scanned >= MAX_FIND_ENTRIES {
        return;
    }
    let entries = match directory.read_dir(".") {
        Ok(entries) => entries,
        Err(_) => return,
    };
    let mut children = Vec::new();
    for entry in entries {
        if *scanned >= MAX_FIND_ENTRIES {
            break;
        }
        *scanned += 1;
        let Ok(entry) = entry else { continue };
        let name = entry.file_name();
        if name.to_str().is_none_or(|name| name.starts_with('.')) {
            continue;
        }
        let Ok(metadata) = directory.symlink_metadata(&name) else {
            continue;
        };
        if metadata.file_type().is_symlink() {
            continue;
        }
        let entry_kind = if metadata.is_file() {
            "file"
        } else if metadata.is_dir() {
            "directory"
        } else {
            continue;
        };
        let path = relative.join(&name);
        let Some(display_path) = path.to_str() else {
            continue;
        };
        if kind.is_none() || kind == Some(entry_kind) {
            if let Some(score) = find_score(display_path, query) {
                found.push((score, display_path.to_owned(), entry_kind));
            }
        }
        if entry_kind == "directory" && depth + 1 < MAX_FIND_DEPTH {
            children.push((name, path));
        }
    }
    children.sort_by(|a, b| a.1.cmp(&b.1));
    for (name, path) in children {
        if *scanned >= MAX_FIND_ENTRIES {
            break;
        }
        // A child is opened only when visited, keeping the number of open
        // handles bounded by depth even when a directory is very wide.
        if let Ok(child) = open_nofollow_directory(directory, &name) {
            scan_find_directory(&child, &path, depth + 1, query, kind, scanned, found);
        }
    }
}

#[cfg(unix)]
#[cfg(feature = "coding")]
fn find_files(
    root: Dir,
    query: &str,
    kind: Option<&str>,
    limit: usize,
) -> Result<Vec<Value>, ApiError> {
    let mut found = Vec::<((u8, usize), String, &'static str)>::new();
    let mut scanned = 0usize;
    scan_find_directory(
        &root,
        Path::new(""),
        0,
        query,
        kind,
        &mut scanned,
        &mut found,
    );
    found.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    Ok(found
        .into_iter()
        .take(limit)
        .map(|(_, path, kind)| {
            let path = if kind == "directory" {
                format!("{path}/")
            } else {
                path
            };
            json!({"path":path,"type":kind})
        })
        .collect())
}

#[cfg(not(unix))]
fn find_files(
    _root: Dir,
    _query: &str,
    _kind: Option<&str>,
    _limit: usize,
) -> Result<Vec<Value>, ApiError> {
    Err(ApiError::unavailable_reason(
        "File search needs no-follow directory handles",
    ))
}

#[cfg(unix)]
fn directory_identity(directory: &Dir) -> Result<(u64, u64), ApiError> {
    let handle = directory
        .try_clone()
        .map_err(|_| ApiError::unavailable_reason("File search location is unavailable"))?;
    let metadata = handle
        .into_std_file()
        .metadata()
        .map_err(|_| ApiError::unavailable_reason("File search location is unavailable"))?;
    Ok((metadata.dev(), metadata.ino()))
}

#[cfg(unix)]
#[cfg(feature = "coding")]
fn recheck_directory(path: &Path, pinned: &Dir) -> Result<(), ApiError> {
    let current = AttachmentRoot::open(path)?.into_directory();
    if directory_identity(&current)? != directory_identity(pinned)? {
        return Err(ApiError::unavailable_reason(
            "Directory changed during Git operation",
        ));
    }
    Ok(())
}

#[cfg(target_os = "linux")]
#[cfg(feature = "coding")]
fn pinned_worktree_path(handle: &Dir) -> PathBuf {
    // Git resolves this path in the parent process, whose descriptor stays open
    // through the child wait. No descriptor needs to be inherited by Git.
    PathBuf::from(format!(
        "/proc/{}/fd/{}",
        std::process::id(),
        handle.as_raw_fd()
    ))
}

#[cfg(feature = "coding")]
pub(crate) async fn fs_find(
    State(state): State<ServerState>,
    access: Access,
    query: Result<Query<FindQuery>, QueryRejection>,
) -> Result<Json<Value>, ApiError> {
    let Query(input) = query.map_err(|_| ApiError::invalid("Invalid file search query"))?;
    let directory = input
        .directory
        .clone()
        .ok_or_else(|| ApiError::invalid("Missing location"))?;
    if !valid_location(&directory) {
        return Err(ApiError::invalid("Invalid file search location"));
    }
    let roots = authorized_roots(&state, &directory, access)?;
    let location = PathBuf::from(&directory);
    let selected = selected_root(&location, &roots)
        .map_err(|_| ApiError::unavailable_reason("File search location is not authorized"))?;
    let lease = WorkRootLease::acquire(&state, selected, None)?;
    if authorized_roots(&state, &directory, access)? != roots {
        return Err(ApiError::unavailable_reason(
            "File search authority changed",
        ));
    }
    let root = AttachmentRoot::open(&location)?.into_directory();
    #[cfg(unix)]
    let initial_identity = directory_identity(&root)?;
    if input.query.len() > MAX_FIND_QUERY_BYTES || input.query.contains('\0') {
        return Err(ApiError::invalid("Invalid file search query"));
    }
    let kind = match input.r#type.as_deref() {
        None | Some("file" | "directory") => input.r#type,
        _ => return Err(ApiError::invalid("Invalid file search type")),
    };
    let limit = match input.limit {
        None => 50,
        Some(value @ 1..=MAX_FIND_RESULTS) => value,
        _ => return Err(ApiError::invalid("Invalid file search limit")),
    };
    // Keep the permit in the blocking worker if the HTTP future is cancelled.
    // Revocation must still wait for the directory scan to stop using the root.
    #[cfg(test)]
    let find_location = location.clone();
    let (entries, lease) = task::spawn_blocking(move || {
        #[cfg(test)]
        pause_find_for_test(&find_location);
        let entries = find_files(root, &input.query, kind.as_deref(), limit)?;
        Ok::<_, ApiError>((entries, lease))
    })
    .await
    .map_err(|_| ApiError::unavailable_reason("File search failed"))??;
    if authorized_roots(&state, &directory, access)? != roots {
        return Err(ApiError::unavailable_reason(
            "File search authority changed",
        ));
    }
    if let Some(lease) = &lease {
        lease.recheck(&state)?;
    }
    #[cfg(unix)]
    if directory_identity(&AttachmentRoot::open(&location)?.into_directory())? != initial_identity {
        return Err(ApiError::unavailable_reason("File search location changed"));
    }
    Ok(Json(
        json!({"location":{"directory":location},"data":entries}),
    ))
}

#[cfg(feature = "coding")]
pub(crate) async fn location_get(
    State(state): State<ServerState>,
    access: Access,
    query: Result<Query<LocationQuery>, QueryRejection>,
) -> Result<Json<Value>, ApiError> {
    let directory = requested_location(query)?;
    let authority = WorkspaceAuthority::new(&state, &directory, access)?;
    let requested = directory.clone();
    let project = task::spawn_blocking(move || {
        authority.recheck(&state)?;
        let project = resolve_directory(&directory)?;
        authority.recheck(&state)?;
        Ok::<_, ApiError>(project)
    })
    .await
    .map_err(|_| ApiError::unavailable_reason("Project discovery failed"))??;
    Ok(Json(json!({
        "directory": requested,
        "project": {
            "id": project.id,
            "directory": project.directory,
            "canonical": project.canonical,
        }
    })))
}

#[cfg(feature = "coding")]
const MAX_BRANCH_SEARCH_BYTES: usize = 128;
#[cfg(feature = "coding")]
const MAX_BRANCH_LIMIT: usize = 200;
#[cfg(feature = "coding")]
const MAX_BRANCH_SCAN: usize = 5_000;
#[cfg(feature = "coding")]
const MAX_REVIEW_REF_BYTES: usize = 256;
#[cfg(feature = "coding")]
const MAX_DIFF_CONTEXT: usize = 10_000;
#[cfg(feature = "coding")]
const MAX_DIFF_FILES: usize = 200;
#[cfg(feature = "coding")]
const MAX_TOTAL_DIFF_PATCH_BYTES: usize = 10_000_000;
#[cfg(feature = "coding")]
const MAX_UNTRACKED_SNAPSHOT_BYTES: u64 = 10_000_000;

#[cfg(feature = "coding")]
fn current_branch(directory: &Path) -> Result<Option<String>, ApiError> {
    git_value(directory, &["symbolic-ref", "--quiet", "--short", "HEAD"])
}

#[cfg(feature = "coding")]
fn has_head(directory: &Path) -> Result<bool, ApiError> {
    Ok(run_git(
        directory,
        ["rev-parse", "--verify", "--end-of-options", "HEAD^{commit}"],
    )?
    .is_some())
}

#[cfg(feature = "coding")]
fn default_branch(directory: &Path) -> Result<Option<(String, String)>, ApiError> {
    let remotes = git_value(directory, &["remote"])?
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let remote = if remotes.iter().any(|name| name == "origin") {
        Some("origin")
    } else if remotes.len() == 1 {
        remotes.first().map(String::as_str)
    } else if remotes.iter().any(|name| name == "upstream") {
        Some("upstream")
    } else {
        remotes.first().map(String::as_str)
    };
    if let Some(remote) = remote {
        if let Some(reference) = git_value(
            directory,
            &["symbolic-ref", &format!("refs/remotes/{remote}/HEAD")],
        )? {
            if let Some(name) = reference.strip_prefix(&format!("refs/remotes/{remote}/")) {
                if !name.is_empty() {
                    return Ok(Some((name.to_owned(), format!("{remote}/{name}"))));
                }
            }
        }
    }
    let heads = git_value(
        directory,
        &["for-each-ref", "--format=%(refname:short)", "refs/heads"],
    )?
    .unwrap_or_default();
    let heads = heads.lines().collect::<Vec<_>>();
    if let Some(configured) = git_value(directory, &["config", "init.defaultBranch"])? {
        if heads.contains(&configured.as_str()) {
            return Ok(Some((configured.clone(), configured)));
        }
    }
    for name in ["main", "master"] {
        if heads.contains(&name) {
            return Ok(Some((name.into(), name.into())));
        }
    }
    Ok(None)
}

#[cfg(feature = "coding")]
fn resolve_commit(directory: &Path, reference: &str) -> Result<Option<String>, ApiError> {
    let Some(oid) = git_value(
        directory,
        &[
            "rev-parse",
            "--verify",
            "--end-of-options",
            &format!("{reference}^{{commit}}"),
        ],
    )?
    else {
        return Ok(None);
    };
    if !matches!(oid.len(), 40 | 64) || !oid.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(ApiError::unavailable_reason(
            "Git commit identity is invalid",
        ));
    }
    Ok(Some(oid))
}

#[cfg(feature = "coding")]
fn named_branch_ref(directory: &Path, input: &str) -> Result<Option<(String, String)>, ApiError> {
    if input == "HEAD"
        || input.ends_with("/HEAD")
        || input
            .chars()
            .any(|ch| ch.is_whitespace() || "~^:@{}".contains(ch))
    {
        return Ok(None);
    }
    let Some(reference) = git_value(
        directory,
        &[
            "rev-parse",
            "--symbolic-full-name",
            "--verify",
            "--end-of-options",
            input,
        ],
    )?
    else {
        return Ok(None);
    };
    let name = reference.strip_prefix("refs/heads/").or_else(|| {
        reference
            .strip_prefix("refs/remotes/")?
            .split_once('/')
            .map(|(_, name)| name)
    });
    let Some(name) = name.filter(|name| !name.is_empty()) else {
        return Ok(None);
    };
    if reference.ends_with("/HEAD") || resolve_commit(directory, &reference)?.is_none() {
        return Ok(None);
    }
    Ok(Some((name.to_owned(), reference)))
}

#[cfg(feature = "coding")]
fn is_ancestor(directory: &Path, commit: &str, reference: &str) -> Result<bool, ApiError> {
    if !matches!(commit.len(), 40 | 64) || !commit.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Ok(false);
    }
    Ok(run_git(
        directory,
        ["merge-base", "--is-ancestor", commit, reference],
    )?
    .is_some())
}

#[cfg(feature = "coding")]
fn review_base(directory: &Path) -> Result<Value, ApiError> {
    if !has_head(directory)? {
        return Ok(Value::Null);
    }
    let current = current_branch(directory)?.ok_or_else(|| {
        ApiError::unavailable_reason("Review base ambiguous; specify an explicit base")
    })?;
    let reflog = run_git(
        directory,
        [
            "reflog",
            "show",
            "--max-count=256",
            "--format=%H%x00%gs",
            &format!("refs/heads/{current}"),
        ],
    )?
    .map(git_text)
    .transpose()?
    .unwrap_or_default();
    let history = reflog
        .lines()
        .filter_map(|line| line.split_once('\0'))
        .collect::<Vec<_>>();
    if !history
        .iter()
        .any(|(_, message)| message.starts_with("Branch: renamed "))
    {
        if let Some((commit, message)) = history
            .iter()
            .find(|(_, message)| message.starts_with("branch: Created from "))
        {
            let origin = &message["branch: Created from ".len()..];
            if let Some((name, reference)) = named_branch_ref(directory, origin)? {
                if name != current
                    && is_ancestor(directory, commit, "HEAD")?
                    && is_ancestor(directory, commit, &reference)?
                {
                    return Ok(json!({"name":name,"ref":reference,"source":"reflog"}));
                }
            }
        }
    }
    let (name, reference) = default_branch(directory)?.ok_or_else(|| {
        ApiError::unavailable_reason("Review base ambiguous; specify an explicit base")
    })?;
    if current != name {
        return Err(ApiError::unavailable_reason(
            "Review base ambiguous; specify an explicit base",
        ));
    }
    let (_, reference) = named_branch_ref(directory, &reference)?
        .ok_or_else(|| ApiError::unavailable_reason("Default review base is unavailable"))?;
    Ok(json!({"name":name,"ref":reference,"source":"default"}))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg(feature = "coding")]
pub(crate) struct BranchesQuery {
    #[serde(rename = "location[directory]", alias = "directory")]
    directory: Option<String>,
    search: Option<String>,
    limit: Option<usize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg(feature = "coding")]
pub(crate) struct DiffQuery {
    #[serde(rename = "location[directory]", alias = "directory")]
    directory: Option<String>,
    mode: String,
    base: Option<String>,
    context: Option<usize>,
}

#[cfg(feature = "coding")]
fn branch_list(
    directory: &Path,
    search: Option<&str>,
    limit: usize,
) -> Result<Vec<String>, ApiError> {
    let output = run_git(
        directory,
        [
            "for-each-ref",
            "--ignore-case",
            "--sort=refname",
            "--sort=-committerdate",
            "--format=%(refname:short)",
            &format!("--count={}", MAX_BRANCH_SCAN + 1),
            "refs/heads",
            "refs/remotes",
        ],
    )?
    .ok_or_else(|| ApiError::unavailable_reason("Git branch inventory unavailable"))?;
    let output = git_text(output)?;
    let lines = output.lines().collect::<Vec<_>>();
    if lines.len() > MAX_BRANCH_SCAN {
        return Err(ApiError::unavailable_reason(
            "Git branch inventory is too large",
        ));
    }
    let search = search.map(str::trim).filter(|value| !value.is_empty());
    let search = search.map(str::to_lowercase);
    Ok(lines
        .into_iter()
        .filter(|name| !name.is_empty() && !name.ends_with("/HEAD"))
        .filter(|name| {
            search
                .as_ref()
                .is_none_or(|needle| name.to_lowercase().contains(needle))
        })
        .take(limit)
        .map(str::to_owned)
        .collect())
}

#[cfg(feature = "coding")]
pub(crate) async fn vcs_base(
    State(state): State<ServerState>,
    access: Access,
    query: Result<Query<LocationQuery>, QueryRejection>,
) -> Result<Json<Value>, ApiError> {
    trusted_vcs_response(
        state,
        access,
        query,
        "Git review base failed",
        |directory| {
            let project = resolve_directory(directory)?;
            if project.git {
                review_base(&project.directory)
            } else {
                Ok(Value::Null)
            }
        },
    )
    .await
}

#[cfg(feature = "coding")]
pub(crate) async fn vcs_branch(
    State(state): State<ServerState>,
    access: Access,
    query: Result<Query<BranchesQuery>, QueryRejection>,
) -> Result<Json<Value>, ApiError> {
    let Query(query) = query.map_err(|_| ApiError::invalid("Invalid branch query"))?;
    let limit = query.limit.unwrap_or(MAX_BRANCH_LIMIT);
    if limit == 0
        || limit > MAX_BRANCH_LIMIT
        || query.search.as_ref().is_some_and(|search| {
            search.len() > MAX_BRANCH_SEARCH_BYTES || search.chars().any(char::is_control)
        })
    {
        return Err(ApiError::invalid("Invalid branch search or limit"));
    }
    trusted_vcs_response(
        state,
        access,
        Ok(Query(LocationQuery {
            directory: query.directory,
        })),
        "Git branch list failed",
        move |directory| {
            let project = resolve_directory(directory)?;
            let data = if project.git {
                branch_list(&project.directory, query.search.as_deref(), limit)?
            } else {
                Vec::new()
            };
            Ok(json!(data))
        },
    )
    .await
}

#[derive(Clone, Copy)]
#[cfg(feature = "coding")]
struct ReviewFile {
    status: &'static str,
    untracked: bool,
}

#[cfg(feature = "coding")]
fn review_file_path(bytes: &[u8]) -> Result<String, ApiError> {
    let file = std::str::from_utf8(bytes)
        .map_err(|_| ApiError::unavailable_reason("Git diff path is not valid UTF-8"))?;
    let path = Path::new(file);
    if file.is_empty()
        || path.is_absolute()
        || path
            .components()
            .any(|part| !matches!(part, Component::Normal(_)))
    {
        return Err(ApiError::unavailable_reason("Git diff path is invalid"));
    }
    Ok(file.to_owned())
}

#[cfg(feature = "coding")]
fn review_status(code: &[u8]) -> &'static str {
    if code == b"??" || (code.contains(&b'A') && !code.contains(&b'D')) {
        "added"
    } else if code.contains(&b'D') && !code.contains(&b'A') {
        "deleted"
    } else {
        "modified"
    }
}

#[cfg(feature = "coding")]
fn git_diff_args(kind: &str, reference: &str, target: Option<&str>) -> Vec<OsString> {
    let mut args = vec![
        "diff".into(),
        "--no-ext-diff".into(),
        "--no-textconv".into(),
        "--no-renames".into(),
        kind.into(),
        "-z".into(),
        reference.into(),
    ];
    if let Some(target) = target {
        args.push(target.into());
    }
    args.extend([OsString::from("--"), OsString::from(".")]);
    args
}

#[cfg(feature = "coding")]
fn review_names(
    directory: &Path,
    reference: &str,
    target: Option<&str>,
) -> Result<BTreeMap<String, ReviewFile>, ApiError> {
    let output = run_git(directory, git_diff_args("--name-status", reference, target))?
        .ok_or_else(|| ApiError::unavailable_reason("Unable to list Git changes"))?;
    let mut fields = output
        .split(|byte| *byte == 0)
        .filter(|field| !field.is_empty());
    let mut files = BTreeMap::new();
    while let Some(code) = fields.next() {
        let path = fields
            .next()
            .ok_or_else(|| ApiError::unavailable_reason("Git diff names are malformed"))?;
        let file = review_file_path(path)?;
        files.insert(
            file,
            ReviewFile {
                status: review_status(code),
                untracked: false,
            },
        );
        if files.len() > MAX_DIFF_FILES {
            return Err(ApiError::unavailable_reason(
                "Git diff contains too many files",
            ));
        }
    }
    Ok(files)
}

#[cfg(feature = "coding")]
fn review_stats(
    directory: &Path,
    reference: &str,
    target: Option<&str>,
) -> Result<BTreeMap<String, (u64, u64)>, ApiError> {
    let output = run_git(directory, git_diff_args("--numstat", reference, target))?
        .ok_or_else(|| ApiError::unavailable_reason("Unable to count Git changes"))?;
    let mut result = BTreeMap::new();
    for field in output
        .split(|byte| *byte == 0)
        .filter(|field| !field.is_empty())
    {
        let mut columns = field.splitn(3, |byte| *byte == b'\t');
        let (Some(add), Some(del), Some(path)) = (columns.next(), columns.next(), columns.next())
        else {
            return Err(ApiError::unavailable_reason("Git diff stats are malformed"));
        };
        let file = review_file_path(path)?;
        let parse = |value: &[u8]| -> Result<u64, ApiError> {
            if value == b"-" {
                return Ok(0);
            }
            std::str::from_utf8(value)
                .ok()
                .and_then(|text| text.parse().ok())
                .ok_or_else(|| ApiError::unavailable_reason("Git diff stats are malformed"))
        };
        result.insert(file, (parse(add)?, parse(del)?));
    }
    Ok(result)
}

#[cfg(feature = "coding")]
fn review_worktree_status(
    directory: &Path,
    files: &mut BTreeMap<String, ReviewFile>,
    only_untracked: bool,
) -> Result<(), ApiError> {
    let output = run_git(
        directory,
        [
            "status",
            "--porcelain=v1",
            "--untracked-files=all",
            "--no-renames",
            "-z",
            "--",
            ".",
        ],
    )?
    .ok_or_else(|| ApiError::unavailable_reason("Git status unavailable"))?;
    for field in output
        .split(|byte| *byte == 0)
        .filter(|field| !field.is_empty())
    {
        if field.len() < 4 || field[2] != b' ' {
            return Err(ApiError::unavailable_reason("Git status is malformed"));
        }
        let code = &field[..2];
        if only_untracked && code != b"??" {
            continue;
        }
        let file = review_file_path(&field[3..])?;
        files.entry(file).or_insert(ReviewFile {
            status: review_status(code),
            untracked: true,
        });
        if files.len() > MAX_DIFF_FILES {
            return Err(ApiError::unavailable_reason(
                "Git diff contains too many files",
            ));
        }
    }
    Ok(())
}

#[cfg(feature = "coding")]
fn open_untracked_file(directory: &Path, file: &Path) -> Result<cap_std::fs::File, ApiError> {
    AttachmentRoot::open(directory)
        .and_then(|root| root.open_relative_file(file))
        .map_err(|_| ApiError::unavailable_reason("Git untracked file unavailable"))
}

#[cfg(feature = "coding")]
fn snapshot_untracked_file(directory: &Path, file: &str) -> Result<tempfile::TempDir, ApiError> {
    let source = open_untracked_file(directory, Path::new(file))?;
    let metadata = source
        .metadata()
        .map_err(|_| ApiError::unavailable_reason("Git untracked file unavailable"))?;
    if !metadata.is_file() || metadata.len() > MAX_UNTRACKED_SNAPSHOT_BYTES {
        return Err(ApiError::unavailable_reason(
            "Git untracked file unavailable",
        ));
    }
    // Git's --no-index implementation opens its path argument itself. A
    // private copy keeps that later open away from the mutable workspace path.
    let snapshot = tempfile::Builder::new()
        .prefix("linden-review-")
        .tempdir()
        .map_err(|_| ApiError::unavailable_reason("Git untracked file unavailable"))?;
    let mut destination = std::fs::File::create_new(snapshot.path().join("snapshot"))
        .map_err(|_| ApiError::unavailable_reason("Git untracked file unavailable"))?;
    let copied = std::io::copy(
        &mut source.take(MAX_UNTRACKED_SNAPSHOT_BYTES + 1),
        &mut destination,
    )
    .map_err(|_| ApiError::unavailable_reason("Git untracked file unavailable"))?;
    if copied > MAX_UNTRACKED_SNAPSHOT_BYTES {
        return Err(ApiError::unavailable_reason(
            "Git untracked file unavailable",
        ));
    }
    #[cfg(unix)]
    destination
        .set_permissions(std::fs::Permissions::from_mode(
            metadata.permissions().mode() & 0o777,
        ))
        .map_err(|_| ApiError::unavailable_reason("Git untracked file unavailable"))?;
    #[cfg(all(test, unix))]
    swap_untracked_path_for_test()?;
    Ok(snapshot)
}

#[cfg(feature = "coding")]
fn untracked_git(directory: &Path, kind: &str, context: usize) -> Result<Vec<u8>, ApiError> {
    let mut args: Vec<OsString> = vec![
        "diff".into(),
        "--no-index".into(),
        "--no-ext-diff".into(),
        "--no-textconv".into(),
        "--no-renames".into(),
        kind.into(),
    ];
    if kind == "--patch" {
        args.push(format!("--unified={context}").into());
    }
    args.extend([
        OsString::from("--"),
        OsString::from("/dev/null"),
        OsString::from("snapshot"),
    ]);
    let max_output = if kind == "--patch" {
        MAX_TOTAL_DIFF_PATCH_BYTES as u64
    } else {
        MAX_GIT_OUTPUT
    };
    let (status, output) = run_git_raw_with_limit(directory, args, max_output)?;
    if !status.success() && status.code() != Some(1) {
        return Err(ApiError::unavailable_reason("Git untracked diff failed"));
    }
    Ok(output)
}

#[cfg(feature = "coding")]
fn git_patch_path(file: &str, side: char) -> String {
    let path = format!("{side}/{file}");
    if !path.chars().any(|ch| {
        matches!(
            ch,
            '\\' | '"' | '\n' | '\r' | '\t' | '\x00'..='\x1f' | '\x7f'
        )
    }) {
        return path;
    }
    let mut quoted = String::from("\"");
    for ch in path.chars() {
        match ch {
            '\\' => quoted.push_str("\\\\"),
            '"' => quoted.push_str("\\\""),
            '\n' => quoted.push_str("\\n"),
            '\r' => quoted.push_str("\\r"),
            '\t' => quoted.push_str("\\t"),
            '\x00'..='\x1f' | '\x7f' => quoted.push_str(&format!("\\{:03o}", ch as u32)),
            _ => quoted.push(ch),
        }
    }
    quoted.push('"');
    quoted
}

#[cfg(feature = "coding")]
fn review_untracked_patch(patch: String, file: &str) -> Result<String, ApiError> {
    if patch.is_empty() {
        return Ok(patch);
    }
    if !patch.starts_with("diff --git a/snapshot b/snapshot\n") {
        return Err(ApiError::unavailable_reason(
            "Git untracked patch is malformed",
        ));
    }
    let before = git_patch_path(file, 'a');
    let after = git_patch_path(file, 'b');
    let mut result = String::with_capacity(patch.len() + file.len() * 3);
    let mut in_header = true;
    for line in patch.split_inclusive('\n') {
        let content = line.strip_suffix('\n').unwrap_or(line);
        if content.starts_with("@@") || content == "GIT binary patch" {
            in_header = false;
        }
        if in_header {
            match content {
                "diff --git a/snapshot b/snapshot" => {
                    result.push_str(&format!("diff --git {before} {after}\n"));
                    continue;
                }
                "+++ b/snapshot" => {
                    result.push_str(&format!("+++ {after}\n"));
                    continue;
                }
                "Binary files /dev/null and b/snapshot differ" => {
                    result.push_str(&format!("Binary files /dev/null and {after} differ\n"));
                    continue;
                }
                _ => {}
            }
        }
        result.push_str(line);
    }
    Ok(result)
}

#[cfg(feature = "coding")]
fn review_patch(
    directory: &Path,
    reference: &str,
    target: Option<&str>,
    file: &str,
    context: usize,
) -> Result<String, ApiError> {
    let mut args: Vec<OsString> = vec![
        "diff".into(),
        "--patch".into(),
        "--no-ext-diff".into(),
        "--no-textconv".into(),
        "--no-renames".into(),
        format!("--unified={context}").into(),
        reference.into(),
    ];
    if let Some(target) = target {
        args.push(target.into());
    }
    args.extend([OsString::from("--"), OsString::from(file)]);
    let output = run_git_with_limit(directory, args, MAX_TOTAL_DIFF_PATCH_BYTES as u64)?
        .ok_or_else(|| ApiError::unavailable_reason("Git patch unavailable"))?;
    git_text(output)
}

#[cfg(feature = "coding")]
fn review_diff(
    directory: &Path,
    mode: &str,
    base: Option<&str>,
    context: usize,
) -> Result<Vec<Value>, ApiError> {
    let project = resolve_directory(directory)?;
    if !project.git {
        return Ok(Vec::new());
    }
    let root = &project.directory;
    let head = has_head(root)?;
    let (reference, target) = if mode == "working" {
        (head.then(|| "HEAD".to_owned()), None)
    } else if !head {
        if mode == "committed" {
            return Ok(Vec::new());
        }
        (None, None)
    } else {
        let candidate = if let Some(base) = base {
            named_branch_ref(root, base)?
                .ok_or_else(|| ApiError::invalid("Invalid review base"))?
                .1
        } else {
            default_branch(root)?
                .ok_or_else(|| ApiError::unavailable_reason("No review base available"))?
                .1
        };
        let commit = resolve_commit(root, &candidate)?
            .ok_or_else(|| ApiError::unavailable_reason("Review base unavailable"))?;
        let ancestor = git_value(root, &["merge-base", &commit, "HEAD"])?
            .ok_or_else(|| ApiError::unavailable_reason("No merge base available"))?;
        if !matches!(ancestor.len(), 40 | 64)
            || !ancestor.bytes().all(|byte| byte.is_ascii_hexdigit())
        {
            return Err(ApiError::unavailable_reason("Git merge base is invalid"));
        }
        (Some(ancestor), (mode == "committed").then_some("HEAD"))
    };
    let mut files = if let Some(reference) = reference.as_deref() {
        review_names(root, reference, target)?
    } else {
        BTreeMap::new()
    };
    if target.is_none() {
        review_worktree_status(root, &mut files, reference.is_some())?;
    }
    let stats = if let Some(reference) = reference.as_deref() {
        review_stats(root, reference, target)?
    } else {
        BTreeMap::new()
    };
    let mut result = Vec::with_capacity(files.len());
    let mut total = 0_usize;
    for (file, item) in files {
        let (additions, deletions, patch) = if item.untracked {
            let snapshot = snapshot_untracked_file(root, &file)?;
            let output = untracked_git(snapshot.path(), "--numstat", context)?;
            let mut columns = output.splitn(3, |byte| *byte == b'\t');
            let (Some(add), Some(del)) = (columns.next(), columns.next()) else {
                return Err(ApiError::unavailable_reason(
                    "Git untracked stats are malformed",
                ));
            };
            let parse = |field: &[u8]| -> Result<u64, ApiError> {
                if field == b"-" {
                    return Ok(0);
                }
                std::str::from_utf8(field)
                    .ok()
                    .and_then(|value| value.parse::<u64>().ok())
                    .ok_or_else(|| {
                        ApiError::unavailable_reason("Git untracked stats are malformed")
                    })
            };
            let patch = review_untracked_patch(
                git_text(untracked_git(snapshot.path(), "--patch", context)?)?,
                &file,
            )?;
            (parse(add)?, parse(del)?, patch)
        } else {
            let reference = reference
                .as_deref()
                .ok_or_else(|| ApiError::unavailable_reason("Git patch unavailable"))?;
            let patch = review_patch(root, reference, target, &file, context)?;
            let (additions, deletions) = stats.get(&file).copied().unwrap_or((0, 0));
            (additions, deletions, patch)
        };
        total = total.saturating_add(patch.len());
        if total > MAX_TOTAL_DIFF_PATCH_BYTES {
            return Err(ApiError::unavailable_reason(
                "Git diff exceeds patch budget",
            ));
        }
        result.push(json!({
            "file":file,
            "patch":patch,
            "additions":additions,
            "deletions":deletions,
            "status":item.status,
        }));
    }
    Ok(result)
}

#[cfg(feature = "coding")]
pub(crate) async fn vcs_diff(
    State(state): State<ServerState>,
    access: Access,
    query: Result<Query<DiffQuery>, QueryRejection>,
) -> Result<Json<Value>, ApiError> {
    let Query(query) = query.map_err(|_| ApiError::invalid("Invalid diff query"))?;
    if !matches!(query.mode.as_str(), "working" | "branch" | "committed") {
        return Err(ApiError::invalid("Invalid diff mode"));
    }
    let context = query.context.unwrap_or(i32::MAX as usize);
    if query.context.is_some() && context > MAX_DIFF_CONTEXT {
        return Err(ApiError::invalid("Invalid diff context"));
    }
    if query.base.as_ref().is_some_and(|base| {
        base.is_empty()
            || base.len() > MAX_REVIEW_REF_BYTES
            || base.starts_with('-')
            || base.ends_with("/HEAD")
            || base
                .chars()
                .any(|ch| ch.is_whitespace() || "~^:@{}".contains(ch))
    }) {
        return Err(ApiError::invalid("Invalid review base"));
    }
    trusted_vcs_response(
        state,
        access,
        Ok(Query(LocationQuery {
            directory: query.directory,
        })),
        "Git diff failed",
        move |directory| {
            Ok(json!(review_diff(
                directory,
                &query.mode,
                query.base.as_deref(),
                context
            )?))
        },
    )
    .await
}

#[cfg(feature = "coding")]
pub(crate) async fn vcs_get(
    State(state): State<ServerState>,
    access: Access,
    query: Result<Query<LocationQuery>, QueryRejection>,
) -> Result<Json<Value>, ApiError> {
    trusted_vcs_response(state, access, query, "Git status failed", |directory| {
        let project = resolve_directory(directory)?;
        if project.git {
            let current = current_branch(&project.directory)?;
            let default = default_branch(&project.directory)?;
            let mut data = json!({"provider":"git", "branch": {}});
            if let Some(current) = current {
                data["branch"]["current"] = json!(current);
            }
            if let Some((default, _)) = default {
                data["branch"]["default"] = json!(default);
            }
            Ok(data)
        } else {
            Ok(json!({"branch": {}}))
        }
    })
    .await
}

#[cfg(feature = "coding")]
fn count_text_lines(directory: &Path, relative: &Path) -> Result<u64, ApiError> {
    let file = open_untracked_file(directory, relative)
        .map_err(|_| ApiError::unavailable_reason("Git file status unavailable"))?;
    let metadata = file
        .metadata()
        .map_err(|_| ApiError::unavailable_reason("Git file status unavailable"))?;
    if !metadata.is_file() || metadata.len() > 1024 * 1024 {
        return Err(ApiError::unavailable_reason("Git file status unavailable"));
    }
    #[cfg(all(test, unix))]
    swap_untracked_path_for_test()?;
    let mut data = Vec::new();
    file.take(1024 * 1024 + 1)
        .read_to_end(&mut data)
        .map_err(|_| ApiError::unavailable_reason("Git file status unavailable"))?;
    if data.len() > 1024 * 1024 || data.contains(&0) {
        return Err(ApiError::unavailable_reason("Git file status unavailable"));
    }
    Ok(if data.is_empty() {
        0
    } else {
        data.iter().filter(|byte| **byte == b'\n').count() as u64
            + u64::from(*data.last().unwrap() != b'\n')
    })
}

#[cfg(feature = "coding")]
fn git_file_status(directory: &Path, project: &ProjectIdentity) -> Result<Vec<Value>, ApiError> {
    if !project.git {
        return Ok(Vec::new());
    }
    let names = run_git(
        directory,
        [
            "status",
            "--porcelain=v1",
            "--untracked-files=all",
            "--no-renames",
            "-z",
            "--",
            ".",
        ],
    )?
    .ok_or_else(|| ApiError::unavailable_reason("Git status unavailable"))?;
    let names = git_text(names)?;
    let has_head = git_value(directory, &["rev-parse", "--verify", "HEAD"])?.is_some();
    let stats = if has_head {
        run_git(
            directory,
            [
                "diff",
                "--no-ext-diff",
                "--no-textconv",
                "--no-renames",
                "--numstat",
                "-z",
                "HEAD",
                "--",
                ".",
            ],
        )?
        .ok_or_else(|| ApiError::unavailable_reason("Git status unavailable"))?
    } else {
        Vec::new()
    };
    let stats = git_text(stats)?;
    let mut counts = BTreeMap::<String, (u64, u64)>::new();
    for line in stats.split('\0').filter(|line| !line.is_empty()) {
        let mut fields = line.splitn(3, '\t');
        let (Some(add), Some(del), Some(file)) = (fields.next(), fields.next(), fields.next())
        else {
            return Err(ApiError::unavailable_reason("Git status is malformed"));
        };
        let additions = add.parse::<u64>().unwrap_or(0);
        let deletions = del.parse::<u64>().unwrap_or(0);
        counts.insert(file.to_owned(), (additions, deletions));
    }
    let mut result = BTreeMap::<String, Value>::new();
    for line in names.split('\0').filter(|line| !line.is_empty()) {
        if line.len() < 4 || line.as_bytes()[2] != b' ' {
            return Err(ApiError::unavailable_reason("Git status is malformed"));
        }
        let code = &line[..2];
        let file = &line[3..];
        let relative = Path::new(file);
        if file.is_empty()
            || relative.is_absolute()
            || relative
                .components()
                .any(|part| !matches!(part, Component::Normal(_)))
        {
            return Err(ApiError::unavailable_reason("Git status path is invalid"));
        }
        let status = if code == "??" || (code.contains('A') && !code.contains('D')) {
            "added"
        } else if code.contains('D') && !code.contains('A') {
            "deleted"
        } else {
            "modified"
        };
        let (additions, deletions) = if let Some(count) = counts.get(file) {
            *count
        } else if status == "added" {
            (count_text_lines(&project.directory, relative)?, 0)
        } else {
            (0, 0)
        };
        result.insert(
            file.to_owned(),
            json!({
                "file": file,
                "status": status,
                "additions": additions,
                "deletions": deletions,
            }),
        );
    }
    Ok(result.into_values().collect())
}

#[cfg(feature = "coding")]
pub(crate) async fn vcs_status(
    State(state): State<ServerState>,
    access: Access,
    query: Result<Query<LocationQuery>, QueryRejection>,
) -> Result<Json<Value>, ApiError> {
    trusted_vcs_response(state, access, query, "Git status failed", |directory| {
        let project = resolve_directory(directory)?;
        Ok(json!(git_file_status(directory, &project)?))
    })
    .await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[cfg(feature = "coding")]
pub(crate) struct CreateWorktreeInput {
    #[serde(rename = "projectID")]
    project_id: String,
    from: Option<String>,
    directory: Option<String>,
    name: Option<String>,
    branch: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[cfg(feature = "coding")]
pub(crate) struct RemoveWorktreeInput {
    #[serde(rename = "projectID")]
    project_id: String,
    directory: String,
    force: bool,
}

#[cfg(feature = "coding")]
fn worktree_error(message: &'static str, force_required: bool) -> Box<Response> {
    let mut body = json!({
        "_tag": "WorktreeError",
        "name": "WorktreeError",
        "data": {"message": message}
    });
    if force_required {
        body["data"]["forceRequired"] = json!(true);
    }
    Box::new((StatusCode::BAD_REQUEST, Json(body)).into_response())
}

#[cfg(feature = "coding")]
fn worktree_name(name: &str) -> Result<(), ApiError> {
    if name.is_empty()
        || name.len() > 80
        || name.starts_with('-')
        || name.starts_with('.')
        || !name.chars().all(|ch| ch.is_alphanumeric() || ch == '-')
    {
        return Err(ApiError::invalid("Invalid worktree name"));
    }
    Ok(())
}

#[cfg(feature = "coding")]
fn expected_worktree_parent(root: &Path) -> Result<PathBuf, ApiError> {
    let parent = root
        .parent()
        .ok_or_else(|| ApiError::unavailable_reason("Git root has no parent"))?;
    let basename = root
        .file_name()
        .ok_or_else(|| ApiError::unavailable_reason("Git root has no name"))?;
    let mut name = OsString::from(basename);
    name.push(".worktrees");
    Ok(parent.join(name))
}

// The old removal request names only the worktree. Recover the source from
// its fixed sibling layout before any Git discovery, then verify it against
// Git's registered project identity while holding the source lease.
#[cfg(feature = "coding")]
fn worktree_source_from_target(target: &Path) -> Result<PathBuf, ApiError> {
    let parent = target
        .parent()
        .ok_or_else(|| ApiError::invalid("Invalid worktree directory"))?;
    let name = parent
        .file_name()
        .and_then(OsStr::to_str)
        .and_then(|name| name.strip_suffix(".worktrees"))
        .filter(|name| !name.is_empty())
        .ok_or_else(|| ApiError::invalid("Invalid worktree directory"))?;
    let source = parent.with_file_name(name);
    if source.canonicalize().ok().as_deref() != Some(source.as_path()) {
        return Err(ApiError::invalid("Invalid worktree source"));
    }
    Ok(source)
}

#[cfg(feature = "coding")]
fn checked_worktree_status(
    target: &Path,
    #[cfg(unix)] target_handle: &Dir,
) -> Result<Option<Vec<u8>>, ApiError> {
    let args = ["status", "--porcelain=v1", "--untracked-files=all", "-z"];
    #[cfg(unix)]
    {
        let (status, output) =
            run_git_raw_with_limit_at(target, Some(target_handle), args, MAX_GIT_OUTPUT, true)?;
        Ok(status.success().then_some(output))
    }
    #[cfg(not(unix))]
    {
        run_git(target, args)
    }
}

#[cfg(feature = "coding")]
fn workspace_roots(
    state: &ServerState,
    directory: &Path,
    _access: Access,
) -> Result<(Vec<PathBuf>, WorkspaceSource), ApiError> {
    let (root, id) = folder_access::leased_root(state, directory)?;
    Ok((vec![root], WorkspaceSource::PreSession(id)))
}

// A permit pins one exact host lease for the whole route operation. The
// trusted embedded host may omit the registry and keep its callback policy.
#[cfg(feature = "coding")]
struct WorkRootLease {
    root: PathBuf,
    id: Uuid,
    _permit: WorkLeasePermit,
}

#[cfg(feature = "coding")]
impl WorkRootLease {
    fn acquire(
        state: &ServerState,
        root: &Path,
        expected_id: Option<Uuid>,
    ) -> Result<Option<Self>, ApiError> {
        let Some(grants) = &state.pre_session_work_grants else {
            return Ok(None);
        };
        let id = expected_id
            .or_else(|| grants.current_grant(root))
            .ok_or_else(|| ApiError::unavailable_reason("Workspace lease changed"))?;
        let permit = grants
            .acquire_exact(root, id)
            .ok_or_else(|| ApiError::unavailable_reason("Workspace lease changed"))?;
        Ok(Some(Self {
            root: root.to_owned(),
            id,
            _permit: permit,
        }))
    }

    fn recheck(&self, state: &ServerState) -> Result<(), ApiError> {
        if state
            .pre_session_work_grants
            .as_ref()
            .and_then(|grants| grants.current_grant(&self.root))
            != Some(self.id)
        {
            return Err(ApiError::unavailable_reason("Workspace lease changed"));
        }
        Ok(())
    }
}

#[cfg(feature = "coding")]
struct WorkspaceAuthority {
    source: PathBuf,
    roots: Vec<PathBuf>,
    origin: WorkspaceSource,
    access: Access,
    lease: Option<WorkRootLease>,
    // Pins the folder for Git commands, a coding feature.
    #[cfg(all(unix, feature = "coding"))]
    handle: Dir,
    #[cfg(unix)]
    identity: (u64, u64),
}

#[cfg(feature = "coding")]
impl WorkspaceAuthority {
    fn new(state: &ServerState, source: &Path, access: Access) -> Result<Self, ApiError> {
        let (roots, origin) = workspace_roots(state, source, access)?;
        let selected = selected_root(source, &roots)
            .map_err(|_| ApiError::unavailable_reason("Workspace directory is not authorized"))?;
        let expected_id = match origin {
            WorkspaceSource::PreSession(id) => Some(id),
        };
        let lease = WorkRootLease::acquire(state, selected, expected_id)?;
        if workspace_roots(state, source, access)? != (roots.clone(), origin) {
            return Err(ApiError::unavailable_reason("Workspace authority changed"));
        }
        let handle = AttachmentRoot::open(source)?.into_directory();
        #[cfg(unix)]
        let identity = directory_identity(&handle)?;
        #[cfg(not(unix))]
        let _ = handle;
        Ok(Self {
            source: source.to_owned(),
            roots,
            origin,
            access,
            lease,
            #[cfg(all(unix, feature = "coding"))]
            handle,
            #[cfg(unix)]
            identity,
        })
    }

    #[cfg(feature = "coding")]
    fn run_git<I, S>(&self, args: I) -> Result<Option<Vec<u8>>, ApiError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        #[cfg(unix)]
        let pinned_root = Some(&self.handle);
        #[cfg(not(unix))]
        let pinned_root = None;
        let (status, output) =
            run_git_raw_with_limit_at(&self.source, pinned_root, args, MAX_GIT_OUTPUT, false)?;
        Ok(status.success().then_some(output))
    }

    fn recheck(&self, state: &ServerState) -> Result<(), ApiError> {
        if let Some(lease) = &self.lease {
            lease.recheck(state)?;
        }
        if workspace_roots(state, &self.source, self.access)? != (self.roots.clone(), self.origin) {
            return Err(ApiError::unavailable_reason("Workspace authority changed"));
        }
        let handle = AttachmentRoot::open(&self.source)?.into_directory();
        #[cfg(unix)]
        if directory_identity(&handle)? != self.identity {
            return Err(ApiError::unavailable_reason("Workspace directory changed"));
        }
        #[cfg(not(unix))]
        let _ = handle;
        Ok(())
    }
}

#[cfg(feature = "coding")]
fn create_worktree(state: &ServerState, input: CreateWorktreeInput) -> Result<Value, ApiError> {
    let source = canonical_directory(
        input
            .from
            .as_deref()
            .ok_or_else(|| ApiError::invalid("Missing worktree source"))?,
    )?;
    let authority = WorkspaceAuthority::new(state, &source, Access::Lease)?;
    #[cfg(unix)]
    let source_handle = AttachmentRoot::open(&source)?.into_directory();
    let identity = resolve_directory(&source)?;
    if !identity.git
        || identity.id != input.project_id
        || identity.directory != source
        || identity.canonical != source
    {
        return Err(ApiError::invalid(
            "Worktree project identity does not match source",
        ));
    }
    let requested_parent = input
        .directory
        .ok_or_else(|| ApiError::invalid("Missing worktree directory"))?;
    let expected_parent = expected_worktree_parent(&source)?;
    if Path::new(&requested_parent) != expected_parent
        || requested_parent.len() > MAX_DIRECTORY_BYTES
    {
        return Err(ApiError::invalid("Invalid worktree directory"));
    }
    let name = input
        .name
        .ok_or_else(|| ApiError::invalid("Missing worktree name"))?;
    worktree_name(&name)?;
    let target = expected_parent.join(&name);
    if target.exists() || target.symlink_metadata().is_ok() {
        return Err(ApiError::invalid("Worktree directory already exists"));
    }
    #[cfg(unix)]
    if directory_identity(&source_handle)? != directory_identity(&authority.handle)? {
        return Err(ApiError::unavailable_reason("Worktree source changed"));
    }
    #[cfg(unix)]
    let parent_handle = {
        let source_parent = source
            .parent()
            .ok_or_else(|| ApiError::unavailable_reason("Git root has no parent"))?;
        let source_parent_handle = AttachmentRoot::open(source_parent)?.into_directory();
        let source_name = source
            .file_name()
            .ok_or_else(|| ApiError::unavailable_reason("Git root has no name"))?;
        let source_from_parent = open_nofollow_directory(&source_parent_handle, source_name)?;
        if directory_identity(&source_from_parent)? != directory_identity(&source_handle)? {
            return Err(ApiError::unavailable_reason("Worktree source changed"));
        }
        let parent_name = expected_parent
            .file_name()
            .ok_or_else(|| ApiError::unavailable_reason("Git root has no name"))?;
        match source_parent_handle.symlink_metadata(parent_name) {
            Ok(metadata) if !metadata.file_type().is_dir() => {
                return Err(ApiError::invalid("Invalid worktree parent"));
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                source_parent_handle
                    .create_dir(parent_name)
                    .map_err(|_| ApiError::unavailable_reason("Cannot create worktree parent"))?;
            }
            Err(_) => {
                return Err(ApiError::unavailable_reason(
                    "Cannot inspect worktree parent",
                ));
            }
        }
        open_nofollow_directory(&source_parent_handle, parent_name)?
    };
    #[cfg(not(unix))]
    match expected_parent.symlink_metadata() {
        Ok(metadata) if !metadata.file_type().is_dir() => {
            return Err(ApiError::invalid("Invalid worktree parent"));
        }
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            std::fs::create_dir(&expected_parent)
                .map_err(|_| ApiError::unavailable_reason("Cannot create worktree parent"))?;
        }
        Err(_) => {
            return Err(ApiError::unavailable_reason(
                "Cannot inspect worktree parent",
            ));
        }
    }
    authority.recheck(state)?;
    #[cfg(unix)]
    recheck_directory(&expected_parent, &parent_handle)?;
    if target.symlink_metadata().is_ok() {
        return Err(ApiError::invalid("Worktree directory already exists"));
    }
    #[cfg(target_os = "linux")]
    let target_handle = {
        parent_handle
            .create_dir(&name)
            .map_err(|_| ApiError::unavailable_reason("Cannot create worktree directory"))?;
        open_nofollow_directory(&parent_handle, OsStr::new(&name))?
    };
    #[cfg(target_os = "linux")]
    let git_target = pinned_worktree_path(&target_handle);
    #[cfg(not(target_os = "linux"))]
    let git_target = target.clone();
    // Git accepts only a pathname. On Linux this names the already-open target,
    // so replacing its original pathname cannot redirect Git to another tree.
    // Git may still resolve it after a concurrent rename; the postcheck rejects
    // that result without deleting through the now-untrusted original pathname.
    let result = (|| {
        #[cfg(all(test, target_os = "linux"))]
        swap_worktree_target_before_git_for_test()?;
        authority.recheck(state)?;
        authority.run_git([
            OsStr::new("worktree"),
            OsStr::new("add"),
            OsStr::new("--detach"),
            OsStr::new("--"),
            git_target.as_os_str(),
            OsStr::new(input.branch.as_deref().unwrap_or("HEAD")),
        ])
    })();
    // Git leaves a pre-existing empty target behind when the starting ref is
    // invalid. If the final lease check or Git fails, remove only the directory
    // created above if it is still the same empty target under the same parent.
    #[cfg(target_os = "linux")]
    if !matches!(&result, Ok(Some(_)))
        && recheck_directory(&expected_parent, &parent_handle).is_ok()
        && recheck_directory(&target, &target_handle).is_ok()
    {
        let _ = parent_handle.remove_dir(&name);
    }
    if result?.is_none() {
        return Err(ApiError::unavailable_reason("Git worktree creation failed"));
    }
    authority.recheck(state)?;
    #[cfg(unix)]
    {
        recheck_directory(&expected_parent, &parent_handle)?;
        #[cfg(target_os = "linux")]
        recheck_directory(&target, &target_handle)?;
        #[cfg(not(target_os = "linux"))]
        let _ = AttachmentRoot::open(&target)?;
    }
    let actual = target
        .canonicalize()
        .map_err(|_| ApiError::unavailable_reason("Git worktree creation failed"))?;
    if actual != target {
        return Err(ApiError::unavailable_reason(
            "Git worktree directory changed",
        ));
    }
    Ok(json!({"directory":actual}))
}

#[cfg(feature = "coding")]
fn remove_worktree(state: &ServerState, input: RemoveWorktreeInput) -> Result<(), Box<Response>> {
    let target = Path::new(&input.directory);
    if !target.is_absolute()
        || input.directory.len() > MAX_DIRECTORY_BYTES
        || target
            .components()
            .any(|part| matches!(part, Component::ParentDir))
    {
        return Err(Box::new(
            ApiError::invalid("Invalid worktree directory").into_response(),
        ));
    }
    let source =
        worktree_source_from_target(target).map_err(|error| Box::new(error.into_response()))?;
    let authority = WorkspaceAuthority::new(state, &source, Access::Lease)
        .map_err(|error| Box::new(error.into_response()))?;
    let target = target
        .canonicalize()
        .map_err(|_| Box::new(ApiError::invalid("Worktree directory not found").into_response()))?;
    #[cfg(unix)]
    let target_handle = AttachmentRoot::open(&target)
        .map(|root| root.into_directory())
        .map_err(|error| Box::new(error.into_response()))?;
    let project = resolve_directory(&target).map_err(|error| Box::new(error.into_response()))?;
    if !project.git
        || project.id != input.project_id
        || project.directory != target
        || project.canonical != source
        || project.canonical == target
    {
        return Err(Box::new(
            ApiError::invalid("Worktree project identity does not match directory").into_response(),
        ));
    }
    let parent = expected_worktree_parent(&project.canonical)
        .map_err(|error| Box::new(error.into_response()))?;
    if target.parent() != Some(parent.as_path())
        || !registered_worktrees(&target)
            .map_err(|error| Box::new(error.into_response()))?
            .contains(&target)
    {
        return Err(Box::new(
            ApiError::invalid("Worktree is not registered").into_response(),
        ));
    }
    #[cfg(unix)]
    let parent_handle = AttachmentRoot::open(&parent)
        .map(|root| root.into_directory())
        .map_err(|error| Box::new(error.into_response()))?;
    if !input.force {
        let status = checked_worktree_status(
            &target,
            #[cfg(unix)]
            &target_handle,
        )
        .map_err(|error| Box::new(error.into_response()))?
        .ok_or_else(|| {
            Box::new(
                ApiError::unavailable_reason("Git worktree status unavailable").into_response(),
            )
        })?;
        if !status.is_empty() {
            return Err(worktree_error(
                "worktree has modified or untracked files",
                true,
            ));
        }
    }
    authority
        .recheck(state)
        .map_err(|error| Box::new(error.into_response()))?;
    #[cfg(unix)]
    {
        recheck_directory(&parent, &parent_handle)
            .map_err(|error| Box::new(error.into_response()))?;
        recheck_directory(&target, &target_handle)
            .map_err(|error| Box::new(error.into_response()))?;
    }
    let mut args = vec![OsString::from("worktree"), OsString::from("remove")];
    if input.force {
        args.push(OsString::from("--force"));
    }
    #[cfg(target_os = "linux")]
    args.push(pinned_worktree_path(&target_handle).into_os_string());
    #[cfg(not(target_os = "linux"))]
    args.push(target.as_os_str().to_os_string());
    // On Linux the open target is the Git argument; a changed original pathname
    // cannot redirect removal. The parent handle stays open through the child.
    #[cfg(all(test, target_os = "linux"))]
    swap_worktree_target_before_git_for_test().map_err(|error| Box::new(error.into_response()))?;
    authority
        .recheck(state)
        .map_err(|error| Box::new(error.into_response()))?;
    if authority
        .run_git(args)
        .map_err(|error| Box::new(error.into_response()))?
        .is_none()
    {
        return Err(worktree_error("Git worktree removal failed", false));
    }
    authority
        .recheck(state)
        .map_err(|error| Box::new(error.into_response()))?;
    #[cfg(unix)]
    recheck_directory(&parent, &parent_handle).map_err(|error| Box::new(error.into_response()))?;
    #[cfg(target_os = "linux")]
    match parent_handle.symlink_metadata(
        target.file_name().ok_or_else(|| {
            Box::new(ApiError::invalid("Invalid worktree directory").into_response())
        })?,
    ) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        _ => {
            return Err(Box::new(
                ApiError::unavailable_reason("Worktree directory changed").into_response(),
            ));
        }
    }
    Ok(())
}

// These exercise work folders, Git and the file and shell tools.
#[cfg(all(test, feature = "coding"))]
mod tests {
    use super::*;
    use crate::pre_session::{PreSessionWorkGrant, PreSessionWorkGrants};
    use linden_session_store::{CreateSession, SessionStore, SessionWorkspace};
    use std::sync::mpsc;
    use std::thread;
    use tempfile::TempDir;

    fn git(directory: &Path, args: &[&str]) -> String {
        let output = Command::new("git")
            .current_dir(directory)
            .args([
                "-c",
                "user.name=Linden",
                "-c",
                "user.email=linden@example.invalid",
                "-c",
                "core.hooksPath=/dev/null",
            ])
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git test command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().to_owned()
    }

    fn committed_repository(root: &Path) -> String {
        std::fs::create_dir_all(root).unwrap();
        std::fs::write(root.join("outline.md"), "outline\n").unwrap();
        git(root, &["init", "-q", "-b", "main"]);
        git(root, &["add", "."]);
        git(root, &["commit", "-q", "-m", "initial"]);
        git(root, &["rev-parse", "HEAD"])
    }

    fn authorized_state(root: &Path) -> ServerState {
        let mut store = SessionStore::in_memory().unwrap();
        store
            .create_core_session(
                CreateSession {
                    id: "ses_work".into(),
                    parent_id: None,
                    directory: Some(root.to_str().unwrap().into()),
                    title: None,
                    permissions: None,
                    metadata: None,
                    now_ms: 1,
                },
                Some((
                    &SessionWorkspace {
                        folders: vec![root.to_str().unwrap().into()],
                        ..SessionWorkspace::default()
                    },
                    &serde_json::json!([]),
                )),
            )
            .unwrap();
        let granted = root.to_path_buf();
        ServerState::new(store, "fixture-only".into(), "http://127.0.0.1:0".into())
            .unwrap()
            .with_prompt_attachment_roots(move |session| {
                if session.directory == granted.to_string_lossy() {
                    vec![granted.clone()]
                } else {
                    Vec::new()
                }
            })
    }

    fn leased_state(root: &Path) -> (ServerState, crate::PreSessionWorkGrant) {
        let grants = PreSessionWorkGrants::default();
        let lease = grants.grant(root).unwrap();
        (
            authorized_state(root).with_pre_session_work_grants(grants),
            lease,
        )
    }

    #[cfg(unix)]
    fn revoke_while_active(
        grants: &PreSessionWorkGrants,
        root: &Path,
        guard: PreSessionWorkGrant,
    ) -> (mpsc::Receiver<()>, thread::JoinHandle<()>) {
        let (finished_tx, finished_rx) = mpsc::channel();
        let revoker = thread::spawn(move || {
            drop(guard);
            finished_tx.send(()).unwrap();
        });
        let deadline = Instant::now() + Duration::from_secs(3);
        while grants.current_grant(root).is_some() {
            assert!(Instant::now() < deadline, "revocation did not start");
            thread::sleep(Duration::from_millis(1));
        }
        assert!(
            finished_rx.recv_timeout(Duration::from_millis(50)).is_err(),
            "revocation acknowledged while a route still held its permit"
        );
        (finished_rx, revoker)
    }

    #[cfg(unix)]
    fn find_query(root: &Path) -> Result<Query<FindQuery>, QueryRejection> {
        Ok(Query(FindQuery {
            directory: Some(root.to_str().unwrap().into()),
            query: "outline".into(),
            r#type: None,
            limit: None,
        }))
    }

    #[cfg(unix)]
    fn pause_next_find(root: &Path) -> (mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let pause = TEST_FIND_PAUSE.get_or_init(Default::default);
        let mut hook = pause.lock().unwrap();
        assert!(hook.is_none());
        *hook = Some((root.to_owned(), entered_tx, release_rx));
        (entered_rx, release_tx)
    }

    #[cfg(unix)]
    #[test]
    fn worktree_authority_rejects_replaced_source_directory() {
        let temp = TempDir::new().unwrap();
        let source = temp.path().join("source");
        std::fs::create_dir(&source).unwrap();
        let (state, _lease) = leased_state(&source);
        let authority = WorkspaceAuthority::new(&state, &source, Access::Lease).unwrap();

        std::fs::rename(&source, temp.path().join("retired")).unwrap();
        std::fs::create_dir(&source).unwrap();
        assert!(authority.recheck(&state).is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn vcs_disallows_replaced_directory_before_response() {
        let temp = TempDir::new().unwrap();
        let source = temp.path().join("source");
        std::fs::create_dir(&source).unwrap();
        let (state, _lease) = leased_state(&source);
        let replace = source.clone();
        let retired = temp.path().join("retired");
        let result = trusted_vcs_response(
            state,
            Access::Lease,
            Ok(Query(LocationQuery {
                directory: Some(source.to_str().unwrap().into()),
            })),
            "Fixture read failed",
            move |_| {
                std::fs::rename(&replace, retired).unwrap();
                std::fs::create_dir(&replace).unwrap();
                Ok(json!({"fixture": true}))
            },
        )
        .await;
        assert!(result.is_err());
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn vcs_session_and_pre_session_bind_exact_lease_across_revocation_and_aba() {
        for pre_session in [false, true] {
            let temp = TempDir::new().unwrap();
            let root = temp.path().join("notes");
            std::fs::create_dir(&root).unwrap();
            let grants = PreSessionWorkGrants::default();
            let state = if pre_session {
                ServerState::new(
                    SessionStore::in_memory().unwrap(),
                    "fixture-only".into(),
                    "http://127.0.0.1:0".into(),
                )
                .unwrap()
                .with_pre_session_work_grants(grants.clone())
            } else {
                authorized_state(&root).with_pre_session_work_grants(grants.clone())
            };
            assert!(
                trusted_vcs_response(
                    state.clone(),
                    Access::Lease,
                    Ok(Query(LocationQuery {
                        directory: Some(root.to_str().unwrap().into()),
                    })),
                    "Fixture read failed",
                    |_| Ok(json!({"fixture": true})),
                )
                .await
                .is_err(),
                "a configured registry must fail closed without a grant"
            );
            let guard = grants.grant(&root).unwrap();
            let old_id = guard.id();
            let (entered_tx, entered_rx) = mpsc::channel();
            let (release_tx, release_rx) = mpsc::channel();
            let location = root.to_str().unwrap().to_owned();
            let pending = tokio::spawn(trusted_vcs_response(
                state.clone(),
                Access::Lease,
                Ok(Query(LocationQuery {
                    directory: Some(location),
                })),
                "Fixture read failed",
                move |directory| {
                    entered_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                    resolve_directory(directory)?;
                    Ok(json!({"fixture": true}))
                },
            ));
            entered_rx.recv_timeout(Duration::from_secs(3)).unwrap();
            let (finished_rx, revoker) = revoke_while_active(&grants, &root, guard);
            assert!(grants.grant(&root).is_err());
            release_tx.send(()).unwrap();
            assert!(pending.await.unwrap().is_err());
            finished_rx.recv_timeout(Duration::from_secs(3)).unwrap();
            revoker.join().unwrap();
            assert!(grants.acquire_exact(&root, old_id).is_none());

            let renewed = grants.grant(&root).unwrap();
            assert_ne!(renewed.id(), old_id);
            assert!(grants.acquire_exact(&root, old_id).is_none());
            let accepted = trusted_vcs_response(
                state,
                Access::Lease,
                Ok(Query(LocationQuery {
                    directory: Some(root.to_str().unwrap().into()),
                })),
                "Fixture read failed",
                |_| Ok(json!({"fixture": true})),
            )
            .await;
            assert!(accepted.is_ok(), "new exact lease should work");
            drop(renewed);
        }
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn find_worker_holds_lease_after_http_cancellation_and_rejects_revoked_response() {
        let temp = TempDir::new().unwrap();
        let root = temp.path().join("notes");
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("outline.md"), "outline\n").unwrap();
        let grants = PreSessionWorkGrants::default();
        let state = authorized_state(&root).with_pre_session_work_grants(grants.clone());
        assert!(
            fs_find(State(state.clone()), Access::Lease, find_query(&root))
                .await
                .is_err()
        );

        let guard = grants.grant(&root).unwrap();
        let old_id = guard.id();
        let (entered_rx, release_tx) = pause_next_find(&root);
        let pending = tokio::spawn(fs_find(
            State(state.clone()),
            Access::Lease,
            find_query(&root),
        ));
        entered_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        pending.abort();
        assert!(pending.await.is_err());
        let (finished_rx, revoker) = revoke_while_active(&grants, &root, guard);
        release_tx.send(()).unwrap();
        finished_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        revoker.join().unwrap();
        assert!(grants.acquire_exact(&root, old_id).is_none());

        let guard = grants.grant(&root).unwrap();
        let (entered_rx, release_tx) = pause_next_find(&root);
        let pending = tokio::spawn(fs_find(
            State(state.clone()),
            Access::Lease,
            find_query(&root),
        ));
        entered_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        let (finished_rx, revoker) = revoke_while_active(&grants, &root, guard);
        release_tx.send(()).unwrap();
        assert!(pending.await.unwrap().is_err());
        finished_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        revoker.join().unwrap();

        let renewed = grants.grant(&root).unwrap();
        let accepted = fs_find(State(state), Access::Lease, find_query(&root)).await;
        assert!(accepted.is_ok(), "new exact lease should work");
        drop(renewed);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn worktree_create_and_remove_wait_for_revoke_and_recheck_before_git() {
        let temp = TempDir::new().unwrap();
        let root = temp.path().join("notes");
        let id = committed_repository(&root);
        let grants = PreSessionWorkGrants::default();
        let state = authorized_state(&root).with_pre_session_work_grants(grants.clone());
        let parent = expected_worktree_parent(&root).unwrap();
        let target = parent.join("copy");
        let create_input = || CreateWorktreeInput {
            project_id: id.clone(),
            from: Some(root.to_str().unwrap().into()),
            directory: Some(parent.to_str().unwrap().into()),
            name: Some("copy".into()),
            branch: None,
        };
        assert!(create_worktree(&state, create_input()).is_err());
        assert!(!parent.exists());

        let guard = grants.grant(&root).unwrap();
        let old_id = guard.id();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let worker_state = state.clone();
        let input = create_input();
        let worker = thread::spawn(move || {
            TEST_WORKTREE_BEFORE_GIT_PAUSE.with(|pause| {
                *pause.borrow_mut() = Some((entered_tx, release_rx));
            });
            create_worktree(&worker_state, input)
        });
        entered_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        let (finished_rx, revoker) = revoke_while_active(&grants, &root, guard);
        assert!(grants.grant(&root).is_err());
        release_tx.send(()).unwrap();
        let error = worker.join().unwrap().unwrap_err();
        assert_eq!(error.message, "Workspace lease changed");
        finished_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        revoker.join().unwrap();
        assert!(grants.acquire_exact(&root, old_id).is_none());
        assert!(
            !git(&root, &["worktree", "list", "--porcelain"]).contains(target.to_str().unwrap())
        );
        assert!(!target.exists(), "failed lease check left an empty target");

        let guard = grants.grant(&root).unwrap();
        let created = create_worktree(&state, create_input()).unwrap();
        assert_eq!(created["directory"], target.to_str().unwrap());
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let worker_state = state.clone();
        let remove_input = RemoveWorktreeInput {
            project_id: id.clone(),
            directory: target.to_str().unwrap().into(),
            force: false,
        };
        let worker = thread::spawn(move || {
            TEST_WORKTREE_BEFORE_GIT_PAUSE.with(|pause| {
                *pause.borrow_mut() = Some((entered_tx, release_rx));
            });
            remove_worktree(&worker_state, remove_input)
        });
        entered_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        let (finished_rx, revoker) = revoke_while_active(&grants, &root, guard);
        release_tx.send(()).unwrap();
        assert!(worker.join().unwrap().is_err());
        finished_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        revoker.join().unwrap();
        assert!(target.join("outline.md").exists());
        assert!(git(&root, &["worktree", "list", "--porcelain"]).contains(target.to_str().unwrap()));

        let renewed = grants.grant(&root).unwrap();
        remove_worktree(
            &state,
            RemoveWorktreeInput {
                project_id: id,
                directory: target.to_str().unwrap().into(),
                force: false,
            },
        )
        .unwrap();
        drop(renewed);
    }

    #[test]
    fn plain_git_subdirectory_and_linked_copy_have_truthful_project_identity() {
        let temp = TempDir::new().unwrap();
        let plain = temp.path().join("plain");
        std::fs::create_dir(&plain).unwrap();
        let plain_identity = resolve_directory(&plain).unwrap();
        assert!(!plain_identity.git);
        assert_eq!(
            plain_identity.id,
            sha1_hex(&format!("directory:{}", plain.display()))
        );

        let root = temp.path().join("notes");
        let head = committed_repository(&root);
        let (state, _lease) = leased_state(&root);
        let docs = root.join("docs");
        std::fs::create_dir(&docs).unwrap();
        let nested = resolve_directory(&docs).unwrap();
        assert!(nested.git);
        assert_eq!(nested.id, head);
        assert_eq!(nested.directory, root);
        assert_eq!(nested.canonical, root);

        let parent = expected_worktree_parent(&root).unwrap();
        let created = create_worktree(
            &state,
            CreateWorktreeInput {
                project_id: nested.id.clone(),
                from: Some(root.to_string_lossy().into_owned()),
                directory: Some(parent.to_string_lossy().into_owned()),
                name: Some("Fix-outline-123456".into()),
                branch: None,
            },
        )
        .unwrap();
        let copy = PathBuf::from(created["directory"].as_str().unwrap());
        let linked = resolve_directory(&copy).unwrap();
        assert_eq!(linked.id, head);
        assert_eq!(linked.directory, copy);
        assert_eq!(linked.canonical, root);
        remove_worktree(
            &state,
            RemoveWorktreeInput {
                project_id: head,
                directory: copy.to_string_lossy().into_owned(),
                force: false,
            },
        )
        .unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn failed_worktree_add_cleans_its_empty_target_and_allows_retry() {
        let temp = TempDir::new().unwrap();
        let root = temp.path().join("source");
        let id = committed_repository(&root);
        let (state, _lease) = leased_state(&root);
        let parent = expected_worktree_parent(&root).unwrap();
        let target = parent.join("copy");
        let request = |branch: Option<&str>| CreateWorktreeInput {
            project_id: id.clone(),
            from: Some(root.to_string_lossy().into_owned()),
            directory: Some(parent.to_string_lossy().into_owned()),
            name: Some("copy".into()),
            branch: branch.map(str::to_owned),
        };

        let error = create_worktree(&state, request(Some("missing-start-ref"))).unwrap_err();
        assert_eq!(error.message, "Git worktree creation failed");
        assert!(!target.exists(), "failed Git add left an empty target");

        std::fs::create_dir(&target).unwrap();
        let error = create_worktree(&state, request(None)).unwrap_err();
        assert_eq!(error.message, "Worktree directory already exists");
        assert!(target.is_dir(), "pre-existing target was removed");
        std::fs::remove_dir(&target).unwrap();

        let created = create_worktree(&state, request(None)).unwrap();
        assert_eq!(created["directory"], target.to_str().unwrap());
        assert_eq!(git(&target, &["branch", "--show-current"]), "");
        remove_worktree(
            &state,
            RemoveWorktreeInput {
                project_id: id,
                directory: target.to_string_lossy().into_owned(),
                force: false,
            },
        )
        .unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn worktree_add_pins_target_across_pre_spawn_symlink_swap() {
        let temp = TempDir::new().unwrap();
        let root = temp.path().join("notes");
        let id = committed_repository(&root);
        let (state, _lease) = leased_state(&root);
        let parent = expected_worktree_parent(&root).unwrap();
        let target = parent.join("copy");
        let retired = parent.join("retired");
        let outside = temp.path().join("outside");
        std::fs::create_dir(&outside).unwrap();
        TEST_WORKTREE_BEFORE_GIT_SWAP.with(|swap| {
            *swap.borrow_mut() = Some((target.clone(), retired.clone(), outside.clone()));
        });

        let result = create_worktree(
            &state,
            CreateWorktreeInput {
                project_id: id,
                from: Some(root.to_str().unwrap().into()),
                directory: Some(parent.to_str().unwrap().into()),
                name: Some("copy".into()),
                branch: None,
            },
        );
        assert!(result.is_err());
        assert!(target.symlink_metadata().unwrap().file_type().is_symlink());
        assert_eq!(std::fs::read_dir(&outside).unwrap().count(), 0);
        assert_eq!(
            std::fs::read(retired.join("outline.md")).unwrap(),
            b"outline\n"
        );
        assert!(
            git(&root, &["worktree", "list", "--porcelain"]).contains(retired.to_str().unwrap())
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn worktree_remove_pins_target_across_pre_spawn_symlink_swap() {
        let temp = TempDir::new().unwrap();
        let root = temp.path().join("notes");
        let id = committed_repository(&root);
        let (state, _lease) = leased_state(&root);
        let parent = expected_worktree_parent(&root).unwrap();
        let created = create_worktree(
            &state,
            CreateWorktreeInput {
                project_id: id.clone(),
                from: Some(root.to_str().unwrap().into()),
                directory: Some(parent.to_str().unwrap().into()),
                name: Some("copy".into()),
                branch: None,
            },
        )
        .unwrap();
        let target = PathBuf::from(created["directory"].as_str().unwrap());
        let retired = parent.join("retired");
        let outside = temp.path().join("outside");
        std::fs::create_dir(&outside).unwrap();
        std::fs::write(outside.join("keep"), "outside\n").unwrap();
        TEST_WORKTREE_BEFORE_GIT_SWAP.with(|swap| {
            *swap.borrow_mut() = Some((target.clone(), retired.clone(), outside.clone()));
        });

        let result = remove_worktree(
            &state,
            RemoveWorktreeInput {
                project_id: id,
                directory: target.to_str().unwrap().into(),
                force: false,
            },
        );
        assert!(result.is_err());
        assert!(target.symlink_metadata().unwrap().file_type().is_symlink());
        assert_eq!(std::fs::read(outside.join("keep")).unwrap(), b"outside\n");
        assert!(!outside.join("outline.md").exists());
        // Git may refuse removal after the registered path is renamed. If it
        // does, the original worktree remains intact for explicit recovery.
        if retired.exists() {
            assert_eq!(
                std::fs::read(retired.join("outline.md")).unwrap(),
                b"outline\n"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn worktree_status_rejects_clean_replacement_before_git() {
        let temp = TempDir::new().unwrap();
        let root = temp.path().join("notes");
        let id = committed_repository(&root);
        let (state, _lease) = leased_state(&root);
        let parent = expected_worktree_parent(&root).unwrap();
        let created = create_worktree(
            &state,
            CreateWorktreeInput {
                project_id: id,
                from: Some(root.to_str().unwrap().into()),
                directory: Some(parent.to_str().unwrap().into()),
                name: Some("copy".into()),
                branch: None,
            },
        )
        .unwrap();
        let target = PathBuf::from(created["directory"].as_str().unwrap());
        std::fs::write(target.join("dirty"), "keep\n").unwrap();
        let target_handle = AttachmentRoot::open(&target).unwrap().into_directory();
        let retired = parent.join("retired");
        std::fs::rename(&target, &retired).unwrap();
        std::fs::create_dir(&target).unwrap();
        let script = temp.path().join("fake-git.sh");
        std::fs::write(&script, "printf seen > marker\n").unwrap();
        TEST_GIT_SETTINGS.with(|settings| {
            *settings.borrow_mut() = Some((script, Duration::from_secs(5)));
        });
        let status = checked_worktree_status(&target, &target_handle);
        TEST_GIT_SETTINGS.with(|settings| *settings.borrow_mut() = None);

        assert!(status.is_err());
        assert!(!target.join("marker").exists());
        assert_eq!(std::fs::read(retired.join("dirty")).unwrap(), b"keep\n");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn dirty_non_utf8_filename_requires_force_without_leaking_filename() {
        use std::os::unix::ffi::OsStringExt;

        let temp = TempDir::new().unwrap();
        let root = temp.path().join("notes");
        let id = committed_repository(&root);
        let (state, _lease) = leased_state(&root);
        let parent = expected_worktree_parent(&root).unwrap();
        let created = create_worktree(
            &state,
            CreateWorktreeInput {
                project_id: id.clone(),
                from: Some(root.to_str().unwrap().into()),
                directory: Some(parent.to_str().unwrap().into()),
                name: Some("non-utf8-file".into()),
                branch: None,
            },
        )
        .unwrap();
        let copy = PathBuf::from(created["directory"].as_str().unwrap());
        let bad_name = OsString::from_vec(b"bad-\xff.txt".to_vec());
        std::fs::write(copy.join(&bad_name), "untracked\n").unwrap();
        let response = *remove_worktree(
            &state,
            RemoveWorktreeInput {
                project_id: id.clone(),
                directory: copy.to_str().unwrap().into(),
                force: false,
            },
        )
        .unwrap_err();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["data"]["forceRequired"], true);
        assert_eq!(
            body["data"]["message"],
            "worktree has modified or untracked files"
        );
        assert!(copy.join(&bad_name).exists());
        std::fs::remove_file(copy.join(&bad_name)).unwrap();
        remove_worktree(
            &state,
            RemoveWorktreeInput {
                project_id: id,
                directory: copy.to_str().unwrap().into(),
                force: false,
            },
        )
        .unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn read_only_git_disables_lazy_fetch_without_restricting_protocols() {
        let temp = TempDir::new().unwrap();
        let root = temp.path().join("root");
        std::fs::create_dir(&root).unwrap();
        let script = temp.path().join("fake-git.sh");
        std::fs::write(
            &script,
            "#!/bin/sh\nprintf '%s|%s|%s\n' \"${GIT_NO_LAZY_FETCH-unset}\" \"${GIT_ALLOW_PROTOCOL-unset}\" \"${GIT_TERMINAL_PROMPT-unset}\"\n",
        )
        .unwrap();
        TEST_GIT_SETTINGS.with(|settings| {
            *settings.borrow_mut() = Some((script, Duration::from_secs(5)));
        });
        let readonly = run_git(&root, ["rev-parse", "--show-toplevel"]);
        let mutation =
            run_git_raw_with_limit_at(&root, None, ["worktree", "add"], MAX_GIT_OUTPUT, false);
        TEST_GIT_SETTINGS.with(|settings| *settings.borrow_mut() = None);
        assert_eq!(readonly.unwrap().unwrap(), b"1|unset|0\n");
        assert_eq!(mutation.unwrap().1, b"unset|unset|0\n");
    }

    #[cfg(unix)]
    #[test]
    fn git_runner_uses_host_selected_absolute_executable() {
        let temp = TempDir::new().unwrap();
        let fake = temp.path().join("host-git");
        std::fs::write(&fake, "#!/bin/sh\nprintf 'host-selected\n'\n").unwrap();
        let mut permissions = std::fs::metadata(&fake).unwrap().permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&fake, permissions).unwrap();
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "work::project::tests::git_runner_host_executable_probe",
                "--nocapture",
            ])
            .env("LINDEN_GIT_EXECUTABLE_PROBE", "selected")
            .env("npm_config_git", &fake)
            .env("PATH", "/nonexistent")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let missing = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "work::project::tests::git_runner_host_executable_probe",
                "--nocapture",
            ])
            .env("LINDEN_GIT_EXECUTABLE_PROBE", "missing")
            .env_remove("npm_config_git")
            .output()
            .unwrap();
        assert!(
            missing.status.success(),
            "{}",
            String::from_utf8_lossy(&missing.stderr)
        );
    }

    #[cfg(unix)]
    #[test]
    fn git_runner_host_executable_probe() {
        let Some(mode) = std::env::var_os("LINDEN_GIT_EXECUTABLE_PROBE") else {
            return;
        };
        let temp = TempDir::new().unwrap();
        let output = run_git(temp.path(), ["status"]);
        if mode == "selected" {
            assert_eq!(output.unwrap().unwrap(), b"host-selected\n");
        } else {
            let error = output.unwrap_err();
            assert_eq!(error.message, "Host Git executable is not configured");
        }
    }

    #[cfg(unix)]
    #[test]
    fn git_runner_ignores_hostile_repository_environment() {
        let temp = TempDir::new().unwrap();
        let root = temp.path().join("root");
        let outside = temp.path().join("outside");
        let head = committed_repository(&root);
        committed_repository(&outside);
        std::fs::write(outside.join("outside-only.txt"), "outside\n").unwrap();
        git(&outside, &["add", "."]);
        git(&outside, &["commit", "-q", "-m", "outside"]);
        let trace = outside.join("git-trace.log");
        let trace2 = outside.join("git-trace2.json");
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "work::project::tests::git_runner_hostile_environment_probe",
                "--nocapture",
            ])
            .env("LINDEN_GIT_ENV_PROBE_ROOT", &root)
            .env("LINDEN_GIT_ENV_PROBE_HEAD", &head)
            .env("GIT_DIR", outside.join(".git"))
            .env("GIT_WORK_TREE", &outside)
            .env("GIT_COMMON_DIR", outside.join(".git"))
            .env("GIT_INDEX_FILE", outside.join(".git/index"))
            .env("GIT_OBJECT_DIRECTORY", outside.join(".git/objects"))
            .env(
                "GIT_ALTERNATE_OBJECT_DIRECTORIES",
                outside.join(".git/objects"),
            )
            .env("GIT_NAMESPACE", "outside")
            .env("GIT_TRACE", &trace)
            .env("GIT_TRACE2_EVENT", &trace2)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "hostile environment probe failed: {} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!trace.exists());
        assert!(!trace2.exists());
    }

    #[cfg(unix)]
    #[test]
    fn git_runner_hostile_environment_probe() {
        let Some(root) = std::env::var_os("LINDEN_GIT_ENV_PROBE_ROOT") else {
            return;
        };
        let root = PathBuf::from(root);
        let head = std::env::var("LINDEN_GIT_ENV_PROBE_HEAD").unwrap();
        let top = run_git(&root, ["rev-parse", "--show-toplevel"])
            .unwrap()
            .unwrap();
        assert_eq!(
            Path::new(std::str::from_utf8(&top).unwrap().trim()),
            root.as_path()
        );
        let actual_head = run_git(&root, ["rev-parse", "HEAD"]).unwrap().unwrap();
        assert_eq!(std::str::from_utf8(&actual_head).unwrap().trim(), head);
        let files = run_git(&root, ["ls-files", "-z"]).unwrap().unwrap();
        assert_eq!(files, b"outline.md\0");
        assert!(
            crate::work::git_snapshot::capture(root.to_str().unwrap(), None)
                .unwrap()
                .is_some()
        );
    }

    #[cfg(unix)]
    #[test]
    fn git_runner_pins_child_cwd_and_rejects_path_replacement() {
        let temp = TempDir::new().unwrap();
        let source = temp.path().join("source");
        let retired = temp.path().join("retired");
        let replacement = temp.path().join("replacement");
        std::fs::create_dir(&source).unwrap();
        std::fs::create_dir(&replacement).unwrap();
        let script = temp.path().join("fake-git.sh");
        std::fs::write(&script, "printf seen > marker; printf ok\n").unwrap();
        TEST_GIT_SETTINGS.with(|settings| {
            *settings.borrow_mut() = Some((script, Duration::from_secs(5)));
        });
        TEST_GIT_BEFORE_SPAWN_SWAP.with(|swap| {
            *swap.borrow_mut() = Some((source.clone(), retired.clone(), replacement));
        });
        let result = run_git(&source, ["status"]);
        TEST_GIT_SETTINGS.with(|settings| *settings.borrow_mut() = None);
        assert!(result.is_err());
        assert_eq!(std::fs::read(retired.join("marker")).unwrap(), b"seen");
        assert!(!source.join("marker").exists());
    }

    #[cfg(unix)]
    #[test]
    fn git_runner_forces_c_locale_drains_pipe_and_reaps_on_timeout() {
        let temp = TempDir::new().unwrap();
        let script = temp.path().join("fake-git.sh");
        let run_fake = |source: &str, timeout: Duration| {
            std::fs::write(&script, source).unwrap();
            TEST_GIT_SETTINGS.with(|settings| {
                *settings.borrow_mut() = Some((script.clone(), timeout));
            });
            let result = run_git(temp.path(), ["status"]);
            TEST_GIT_SETTINGS.with(|settings| *settings.borrow_mut() = None);
            result
        };
        assert_eq!(
            run_fake(r#"printf '%s' "$LC_ALL""#, Duration::from_secs(1)).unwrap(),
            Some(b"C".to_vec())
        );
        assert_eq!(
            run_fake("head -c 131072 /dev/zero\n", Duration::from_secs(1))
                .unwrap()
                .unwrap()
                .len(),
            131072
        );
        let started = Instant::now();
        assert!(run_fake("exec sleep 2\n", Duration::from_millis(50)).is_err());
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn remote_and_commit_ids_do_not_need_network_access() {
        let temp = TempDir::new().unwrap();
        let empty = temp.path().join("empty");
        std::fs::create_dir(&empty).unwrap();
        git(&empty, &["init", "-q", "-b", "main"]);
        assert_eq!(resolve_directory(&empty).unwrap().id, "global");
        let root = temp.path().join("notes");
        let head = committed_repository(&root);
        assert_eq!(resolve_directory(&root).unwrap().id, head);
        git(
            &root,
            &["remote", "add", "origin", "git@Example.COM:team/notes.git"],
        );
        assert_eq!(
            resolve_directory(&root).unwrap().id,
            sha1_hex("git-remote:example.com/team/notes")
        );
        git(&root, &["remote", "remove", "origin"]);
        assert_eq!(resolve_directory(&root).unwrap().id, head);
    }

    #[cfg(unix)]
    #[test]
    fn remote_id_does_not_require_root_commit_enumeration() {
        let temp = TempDir::new().unwrap();
        let root = temp.path().join("repo");
        committed_repository(&root);
        let fake = temp.path().join("oversized-roots.sh");
        std::fs::write(
            &fake,
            "case \" $* \" in\n  *\" rev-list \"*) head -c 262145 /dev/zero ;;\n  *) exec git \"$@\" ;;\nesac\n",
        )
        .unwrap();
        TEST_GIT_SETTINGS.with(|settings| {
            *settings.borrow_mut() = Some((fake, Duration::from_secs(5)));
        });
        let before_remote = resolve_directory(&root);
        git(
            &root,
            &["remote", "add", "origin", "git@example.com:team/repo.git"],
        );
        let remote = resolve_directory(&root);
        git(&root, &["remote", "remove", "origin"]);
        let fallback = resolve_directory(&root);
        TEST_GIT_SETTINGS.with(|settings| *settings.borrow_mut() = None);

        assert!(
            before_remote.is_err(),
            "root commit enumeration must respect the output limit"
        );
        assert_eq!(
            remote.unwrap().id,
            sha1_hex("git-remote:example.com/team/repo")
        );
        assert!(
            fallback.is_err(),
            "fake root enumeration must exceed the output limit"
        );
    }

    #[cfg(unix)]
    fn arm_untracked_path_swap(source: &Path, retired: &Path, replacement: &Path) {
        TEST_UNTRACKED_PATH_SWAP.with(|swap| {
            *swap.borrow_mut() = Some((
                source.to_path_buf(),
                retired.to_path_buf(),
                replacement.to_path_buf(),
            ));
        });
    }

    #[cfg(unix)]
    #[test]
    fn status_count_reads_open_inode_after_path_becomes_external_symlink() {
        let temp = TempDir::new().unwrap();
        let root = temp.path().join("repo");
        std::fs::create_dir(&root).unwrap();
        let source = root.join("new.txt");
        let retired = root.join("retired.txt");
        let outside = temp.path().join("outside.txt");
        std::fs::write(&source, "inside\n").unwrap();
        std::fs::write(&outside, "outside\nsecret\n").unwrap();
        arm_untracked_path_swap(&source, &retired, &outside);

        assert_eq!(count_text_lines(&root, Path::new("new.txt")).unwrap(), 1);
        assert_eq!(std::fs::read(&retired).unwrap(), b"inside\n");
        assert!(count_text_lines(&root, Path::new("new.txt")).is_err());
        assert_eq!(std::fs::read(&outside).unwrap(), b"outside\nsecret\n");
    }

    #[cfg(unix)]
    #[test]
    fn untracked_review_uses_snapshot_after_workspace_path_swap() {
        let temp = TempDir::new().unwrap();
        let root = temp.path().join("repo");
        committed_repository(&root);
        let source = root.join("new.txt");
        let retired = root.join("retired.txt");
        let outside = temp.path().join("outside.txt");
        std::fs::write(&source, "inside\n").unwrap();
        std::fs::write(&outside, "outside\nsecret\n").unwrap();
        arm_untracked_path_swap(&source, &retired, &outside);

        let files = review_diff(&root, "working", None, 3).unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0]["file"], "new.txt");
        assert_eq!(files[0]["additions"], 1);
        let patch = files[0]["patch"].as_str().unwrap();
        assert!(patch.contains("+inside\n"));
        assert!(!patch.contains("outside"));
        assert!(!patch.contains("secret"));
        assert!(patch.starts_with("diff --git a/new.txt b/new.txt\n"));
        assert_eq!(std::fs::read(&outside).unwrap(), b"outside\nsecret\n");
    }

    #[cfg(unix)]
    #[test]
    fn untracked_status_and_review_reject_external_symlinks() {
        let temp = TempDir::new().unwrap();
        let root = temp.path().join("repo");
        committed_repository(&root);
        let outside_dir = temp.path().join("outside");
        std::fs::create_dir(&outside_dir).unwrap();
        let outside = outside_dir.join("secret.txt");
        std::fs::write(&outside, "secret\nsecret\n").unwrap();
        std::os::unix::fs::symlink(&outside, root.join("new.txt")).unwrap();
        assert!(count_text_lines(&root, Path::new("new.txt")).is_err());
        assert!(review_diff(&root, "working", None, 3).is_err());

        std::os::unix::fs::symlink(&outside_dir, root.join("nested")).unwrap();
        assert!(count_text_lines(&root, Path::new("nested/secret.txt")).is_err());
        assert!(snapshot_untracked_file(&root, "nested/secret.txt").is_err());
    }

    #[cfg(unix)]
    #[test]
    fn untracked_review_preserves_git_patch_path_and_executable_mode() {
        let temp = TempDir::new().unwrap();
        let root = temp.path().join("repo");
        committed_repository(&root);
        let name = "with\tquote\".txt";
        let source = root.join(name);
        std::fs::write(&source, "inside\n").unwrap();
        std::fs::set_permissions(&source, std::fs::Permissions::from_mode(0o755)).unwrap();

        let files = review_diff(&root, "working", None, 3).unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0]["file"], name);
        assert_eq!(files[0]["additions"], 1);
        let output = Command::new("git")
            .current_dir(&root)
            .args([
                "diff",
                "--no-index",
                "--no-ext-diff",
                "--no-textconv",
                "--no-renames",
                "--patch",
                "--unified=3",
                "--",
                "/dev/null",
                name,
            ])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1));
        assert_eq!(files[0]["patch"], String::from_utf8(output.stdout).unwrap());
        assert!(files[0]["patch"]
            .as_str()
            .unwrap()
            .contains("new file mode 100755"));
    }

    #[test]
    fn status_uses_root_relative_paths_and_real_line_counts() {
        let temp = TempDir::new().unwrap();
        let root = temp.path().join("notes");
        committed_repository(&root);
        let docs = root.join("docs");
        std::fs::create_dir(&docs).unwrap();
        std::fs::write(docs.join("new.txt"), "first\nsecond\n").unwrap();
        std::fs::write(root.join("outline.md"), "outline\nnext step\n").unwrap();
        let project = resolve_directory(&docs).unwrap();
        let files = git_file_status(&docs, &project).unwrap();
        assert_eq!(
            files,
            vec![json!({"file":"docs/new.txt","status":"added","additions":2,"deletions":0})]
        );
        let root_files = git_file_status(&root, &project).unwrap();
        assert!(root_files.contains(
            &json!({"file":"outline.md","status":"modified","additions":1,"deletions":0})
        ));
    }

    #[test]
    fn worktree_refuses_wrong_project_parent_and_dirty_removal() {
        let temp = TempDir::new().unwrap();
        let root = temp.path().join("notes");
        let id = committed_repository(&root);
        let (state, _lease) = leased_state(&root);
        let parent = expected_worktree_parent(&root).unwrap();
        let bad = create_worktree(
            &state,
            CreateWorktreeInput {
                project_id: "wrong".into(),
                from: Some(root.to_string_lossy().into_owned()),
                directory: Some(parent.to_string_lossy().into_owned()),
                name: Some("bad".into()),
                branch: None,
            },
        );
        assert!(bad.is_err());
        assert!(!parent.exists());
        let bad_parent = create_worktree(
            &state,
            CreateWorktreeInput {
                project_id: id.clone(),
                from: Some(root.to_string_lossy().into_owned()),
                directory: Some(temp.path().to_string_lossy().into_owned()),
                name: Some("bad".into()),
                branch: None,
            },
        );
        assert!(bad_parent.is_err());
        assert!(!parent.exists());
        let created = create_worktree(
            &state,
            CreateWorktreeInput {
                project_id: id.clone(),
                from: Some(root.to_string_lossy().into_owned()),
                directory: Some(parent.to_string_lossy().into_owned()),
                name: Some("copy-123456".into()),
                branch: None,
            },
        )
        .unwrap();
        let copy = PathBuf::from(created["directory"].as_str().unwrap());
        std::fs::write(copy.join("outline.md"), "outline\nnext step\n").unwrap();
        let removal = RemoveWorktreeInput {
            project_id: id.clone(),
            directory: copy.to_string_lossy().into_owned(),
            force: false,
        };
        assert_eq!(
            remove_worktree(&state, removal).unwrap_err().status(),
            StatusCode::BAD_REQUEST
        );
        assert!(copy.exists());
        git(&copy, &["commit", "-q", "-am", "next step"]);
        remove_worktree(
            &state,
            RemoveWorktreeInput {
                project_id: id,
                directory: copy.to_string_lossy().into_owned(),
                force: false,
            },
        )
        .unwrap();
        assert!(!copy.exists());
    }
}

/// A conversation's independent copy: a Git worktree of the repository that
/// holds `folder`, beside it in `<repository>.worktrees/<name>`, on a new
/// branch `linden/<name>`. Returns the record
/// `{project, directory, root, branch}` and the folder inside the copy that
/// matches `folder`. Nothing is left behind when a step fails.
#[cfg(feature = "coding")]
pub(crate) fn create_conversation_copy(
    state: &ServerState,
    folder: &Path,
    name: &str,
) -> Result<(Value, PathBuf), ApiError> {
    worktree_name(name)?;
    let inside = resolve_directory(folder)?;
    if !inside.git {
        return Err(ApiError::invalid(
            "The folder is not inside a Git repository",
        ));
    }
    let source = inside.canonical.clone();
    let project = resolve_directory(&source)?;
    let parent = expected_worktree_parent(&source)?;
    let utf8 = |path: &Path| {
        path.to_str()
            .map(str::to_owned)
            .ok_or_else(|| ApiError::invalid("Location must be valid UTF-8"))
    };
    let created = create_worktree(
        state,
        CreateWorktreeInput {
            project_id: project.id.clone(),
            from: Some(utf8(&source)?),
            directory: Some(utf8(&parent)?),
            name: Some(name.to_owned()),
            branch: None,
        },
    )?;
    let directory = PathBuf::from(
        created["directory"]
            .as_str()
            .ok_or_else(|| ApiError::unavailable_reason("Git worktree creation failed"))?,
    );
    // The copy is checked out detached; the conversation's work goes on its
    // own branch.
    let branch = format!("linden/{name}");
    let switched = Command::new("git")
        .args(["switch", "--quiet", "-c", &branch])
        .current_dir(&directory)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success());
    if !switched {
        let _ = remove_worktree(
            state,
            RemoveWorktreeInput {
                project_id: project.id,
                directory: utf8(&directory)?,
                force: true,
            },
        );
        return Err(ApiError::unavailable_reason(
            "Could not create the copy's branch",
        ));
    }
    let relative = folder
        .canonicalize()
        .ok()
        .and_then(|folder| folder.strip_prefix(&source).ok().map(Path::to_path_buf))
        .unwrap_or_default();
    let record = json!({
        "project": project.id,
        "directory": utf8(&directory)?,
        "root": utf8(&source)?,
        "branch": branch,
    });
    let inside = if relative.as_os_str().is_empty() {
        directory
    } else {
        directory.join(relative)
    };
    Ok((record, inside))
}

/// Why a conversation's copy cannot be removed.
#[cfg(feature = "coding")]
pub(crate) enum CopyRemoval {
    Dirty,
    Orphaned,
    Failed,
}

/// Removes a conversation's copy; its branch and commits stay. A copy already
/// deleted by hand leaves only Git's registration, which is pruned. A copy
/// whose repository is gone is a plain folder Git can no longer check for
/// uncommitted work, so it is kept and the removal refused.
#[cfg(feature = "coding")]
pub(crate) fn remove_conversation_copy(
    state: &ServerState,
    record: &Value,
) -> Result<(), CopyRemoval> {
    let (Some(project), Some(directory), Some(root)) = (
        record["project"].as_str(),
        record["directory"].as_str(),
        record["root"].as_str(),
    ) else {
        return Err(CopyRemoval::Failed);
    };
    let (target, root) = (Path::new(directory), Path::new(root));
    if !target.exists() {
        if root.is_dir() {
            let _ = Command::new("git")
                .args(["worktree", "prune"])
                .current_dir(root)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
        }
        return Ok(());
    }
    if !root.is_dir() {
        return Err(CopyRemoval::Orphaned);
    }
    #[cfg(unix)]
    let handle = AttachmentRoot::open(target)
        .map(|root| root.into_directory())
        .map_err(|_| CopyRemoval::Failed)?;
    let status = checked_worktree_status(
        target,
        #[cfg(unix)]
        &handle,
    )
    .map_err(|_| CopyRemoval::Failed)?
    .ok_or(CopyRemoval::Failed)?;
    if !status.is_empty() {
        return Err(CopyRemoval::Dirty);
    }
    remove_worktree(
        state,
        RemoveWorktreeInput {
            project_id: project.to_owned(),
            directory: directory.to_owned(),
            force: false,
        },
    )
    .map_err(|_| CopyRemoval::Failed)
}
