//! Git-worktree snapshots for staged rewind. New snapshot objects live in an
//! account-scoped engine repository, independent of the user's Git repository.
//! Older manifests without `storage` still use their original repository refs.
#[cfg(unix)]
use cap_std::fs::PermissionsExt;
use cap_std::fs::{Dir, File as CapFile, OpenOptions as CapOpenOptions};
#[cfg(unix)]
use cap_std::{ambient_authority, fs::OpenOptionsExt};
use serde::{Deserialize, Serialize};
use sha1::{Digest, Sha1};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{Read, Write};
#[cfg(unix)]
use std::os::fd::AsRawFd;
#[cfg(unix)]
use std::os::unix::{fs::MetadataExt, process::CommandExt};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

const MAX_FILES: usize = 20_000;
const MAX_BYTES: u64 = 256 * 1024 * 1024;
const GIT_COMMAND_TIMEOUT: Duration = Duration::from_secs(30);
const GIT_IO_WAIT: Duration = Duration::from_millis(5);

#[cfg(test)]
thread_local! {
    // Tests may run in parallel, so a fake executable must not change process-wide PATH.
    static TEST_GIT_SETTINGS: std::cell::RefCell<Option<(PathBuf, Duration)>> =
        const { std::cell::RefCell::new(None) };
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub(crate) struct FileEntry {
    path: String,
    mode: u32,
    oid: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub(crate) struct Snapshot {
    root: String,
    pub(crate) scope: String,
    tree: String,
    files: Vec<FileEntry>,
    // Old records deserialize, but cannot be used for diff/restore: a cloned
    // repository may have the same tree and ref under a different directory.
    #[serde(default)]
    identity: Option<SnapshotIdentity>,
    // Absent on old manifests: their tree and ref were written in the user's
    // Git repository. New manifests point to the engine-owned bare repository.
    #[serde(default)]
    storage: Option<String>,
    #[serde(default = "source_was_git")]
    source_git: bool,
}

fn source_was_git() -> bool {
    true
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct SnapshotIdentity {
    root_dev: u64,
    root_ino: u64,
    scope_dev: u64,
    scope_ino: u64,
}

struct PinnedSnapshotLocation<'a> {
    root_path: &'a Path,
    scope_path: &'a Path,
    root: Dir,
    scope: Dir,
}

fn git_command(
    root: &Path,
    index: Option<&Path>,
    _use_global_ignores: bool,
) -> Result<Command, String> {
    git_command_with_storage(root, index, None)
}

fn git_command_with_storage(
    root: &Path,
    index: Option<&Path>,
    storage: Option<&Path>,
) -> Result<Command, String> {
    #[cfg(all(test, unix))]
    let mut cmd = if let Some(script) =
        TEST_GIT_SETTINGS.with(|settings| settings.borrow().as_ref().map(|(path, _)| path.clone()))
    {
        let mut cmd = Command::new("/bin/sh");
        cmd.arg(script);
        cmd
    } else {
        Command::new(crate::work::git::executable().map_err(str::to_owned)?)
    };
    #[cfg(not(all(test, unix)))]
    let mut cmd = Command::new(crate::work::git::executable().map_err(str::to_owned)?);
    // The host chooses the executable; inherited Git selectors and overrides
    // must not redirect this command to an unrelated repository.
    let child_environment = std::env::vars_os().filter(|(name, _)| {
        !name
            .to_string_lossy()
            .get(..4)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("GIT_"))
    });
    cmd.env_clear().envs(child_environment);
    cmd.arg("-C").arg(root);
    if let Some(storage) = storage {
        cmd.arg(format!("--git-dir={}", storage.display()));
    }
    cmd.env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_NO_LAZY_FETCH", "1")
        .env("LC_ALL", "C");
    if let Some(index) = index {
        cmd.env("GIT_INDEX_FILE", index);
    }
    Ok(cmd)
}

#[cfg(unix)]
fn git_command_in(
    root: &Dir,
    index: Option<&Path>,
    _use_global_ignores: bool,
) -> Result<Command, String> {
    git_command_in_storage(root, index, None)
}

#[cfg(unix)]
fn git_command_in_storage(
    root: &Dir,
    index: Option<&Path>,
    storage: Option<&Path>,
) -> Result<Command, String> {
    let pinned = root
        .try_clone()
        .map_err(|_| "Git snapshot root handle unavailable")?;
    // -C . is resolved after the child has entered the pinned directory.
    let mut cmd = git_command_with_storage(Path::new("."), index, storage)?;
    cmd.env_remove("PWD");
    // SAFETY: pre_exec runs in the child before exec. fchdir is async-signal-safe;
    // the cloned descriptor stays open through spawn and grants only this directory.
    unsafe {
        cmd.pre_exec(move || {
            if libc::fchdir(pinned.as_raw_fd()) < 0 {
                Err(std::io::Error::last_os_error())
            } else {
                Ok(())
            }
        });
    }
    Ok(cmd)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum GitCommandError {
    Unavailable,
    Failed,
    TimedOut,
    OutputLimit,
}

fn git_timeout() -> Duration {
    #[cfg(test)]
    if let Some(timeout) =
        TEST_GIT_SETTINGS.with(|settings| settings.borrow().as_ref().map(|(_, timeout)| *timeout))
    {
        return timeout;
    }
    GIT_COMMAND_TIMEOUT
}

#[cfg(unix)]
fn set_nonblocking(pipe: &impl AsRawFd) -> Result<(), GitCommandError> {
    let fd = pipe.as_raw_fd();
    // SAFETY: fd belongs to an open child pipe, and fcntl only reads or updates its flags.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags < 0 {
        return Err(GitCommandError::Failed);
    }
    // SAFETY: the descriptor remains open for this call and flags came from F_GETFL.
    if unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err(GitCommandError::Failed);
    }
    Ok(())
}

#[cfg(unix)]
fn run_git_command(
    mut cmd: Command,
    input: Option<&[u8]>,
    output_limit: usize,
) -> Result<(ExitStatus, Vec<u8>), GitCommandError> {
    cmd.stdin(if input.is_some() {
        Stdio::piped()
    } else {
        Stdio::null()
    })
    .stdout(Stdio::piped())
    .stderr(Stdio::null());
    let mut child = cmd.spawn().map_err(|_| GitCommandError::Unavailable)?;
    let result = (|| {
        let mut stdin = child.stdin.take();
        let mut stdout = child.stdout.take().ok_or(GitCommandError::Failed)?;
        if let Some(pipe) = &stdin {
            set_nonblocking(pipe)?;
        }
        set_nonblocking(&stdout)?;

        let deadline = Instant::now() + git_timeout();
        let mut output = Vec::new();
        let mut written = 0;
        let mut status = None;
        let mut stdout_closed = false;
        let mut buffer = [0_u8; 16 * 1024];
        loop {
            if Instant::now() >= deadline {
                return Err(GitCommandError::TimedOut);
            }
            let mut progressed = false;
            if status.is_none() {
                status = child.try_wait().map_err(|_| GitCommandError::Failed)?;
                progressed = status.is_some();
            }
            if let (Some(pipe), Some(bytes)) = (stdin.as_mut(), input) {
                if written == bytes.len() {
                    stdin = None; // Send EOF, including for empty input.
                    progressed = true;
                } else {
                    let end = bytes.len().min(written.saturating_add(64 * 1024));
                    match pipe.write(&bytes[written..end]) {
                        Ok(0) => return Err(GitCommandError::Failed),
                        Ok(count) => {
                            written += count;
                            progressed = true;
                            if written == bytes.len() {
                                stdin = None;
                            }
                        }
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
                        Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                        Err(_) => return Err(GitCommandError::Failed),
                    }
                }
            }
            if !stdout_closed {
                match stdout.read(&mut buffer) {
                    Ok(0) => {
                        stdout_closed = true;
                        progressed = true;
                    }
                    Ok(count) => {
                        if count > output_limit.saturating_sub(output.len()) {
                            return Err(GitCommandError::OutputLimit);
                        }
                        output.extend_from_slice(&buffer[..count]);
                        progressed = true;
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
                    Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
                    Err(_) => return Err(GitCommandError::Failed),
                }
            }
            if let Some(status) = status {
                if stdout_closed && stdin.is_none() {
                    return Ok((status, output));
                }
            }
            if !progressed {
                std::thread::sleep(
                    GIT_IO_WAIT.min(deadline.saturating_duration_since(Instant::now())),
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

#[cfg(any(test, not(unix)))]
fn run_git_command_threaded(
    mut cmd: Command,
    input: Option<&[u8]>,
    output_limit: usize,
) -> Result<(ExitStatus, Vec<u8>), GitCommandError> {
    enum PipeEvent {
        Input(Result<(), GitCommandError>),
        Output(Result<Vec<u8>, GitCommandError>),
    }

    cmd.stdin(if input.is_some() {
        Stdio::piped()
    } else {
        Stdio::null()
    })
    .stdout(Stdio::piped())
    .stderr(Stdio::null());
    let mut child = cmd.spawn().map_err(|_| GitCommandError::Unavailable)?;
    let result = (|| {
        let deadline = Instant::now() + git_timeout();
        let (sender, receiver) = std::sync::mpsc::channel();
        let mut input_done = input.is_none();
        if let Some(bytes) = input {
            let mut stdin = child.stdin.take().ok_or(GitCommandError::Failed)?;
            let bytes = bytes.to_vec();
            let sender = sender.clone();
            std::thread::Builder::new()
                .spawn(move || {
                    let result = stdin.write_all(&bytes).map_err(|_| GitCommandError::Failed);
                    let _ = sender.send(PipeEvent::Input(result));
                })
                .map_err(|_| GitCommandError::Failed)?;
        }
        let stdout = child.stdout.take().ok_or(GitCommandError::Failed)?;
        std::thread::Builder::new()
            .spawn(move || {
                let mut bytes = Vec::new();
                let result = match stdout
                    .take(output_limit.saturating_add(1) as u64)
                    .read_to_end(&mut bytes)
                {
                    Ok(_) if bytes.len() > output_limit => Err(GitCommandError::OutputLimit),
                    Ok(_) => Ok(bytes),
                    Err(_) => Err(GitCommandError::Failed),
                };
                let _ = sender.send(PipeEvent::Output(result));
            })
            .map_err(|_| GitCommandError::Failed)?;

        let mut status = None;
        let mut output = None;
        loop {
            if Instant::now() >= deadline {
                return Err(GitCommandError::TimedOut);
            }
            if status.is_none() {
                status = child.try_wait().map_err(|_| GitCommandError::Failed)?;
            }
            if input_done {
                if let Some(status) = status {
                    if let Some(output) = output.take() {
                        return Ok((status, output));
                    }
                }
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if input_done && output.is_some() {
                // Both pipe workers finished; the child can still be exiting.
                std::thread::sleep(GIT_IO_WAIT.min(remaining));
                continue;
            }
            match receiver.recv_timeout(GIT_IO_WAIT.min(remaining)) {
                Ok(PipeEvent::Input(Ok(()))) => input_done = true,
                Ok(PipeEvent::Input(Err(error))) | Ok(PipeEvent::Output(Err(error))) => {
                    return Err(error);
                }
                Ok(PipeEvent::Output(Ok(bytes))) => output = Some(bytes),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                    return Err(GitCommandError::Failed);
                }
            }
        }
    })();
    if result.is_err() {
        let _ = child.kill();
        let _ = child.wait();
        // Do not join pipe workers: inherited pipe handles could outlive Git.
    }
    result
}

#[cfg(not(unix))]
fn run_git_command(
    cmd: Command,
    input: Option<&[u8]>,
    output_limit: usize,
) -> Result<(ExitStatus, Vec<u8>), GitCommandError> {
    run_git_command_threaded(cmd, input, output_limit)
}

#[cfg(test)]
fn run(
    root: &Path,
    args: &[&str],
    input: Option<&[u8]>,
    index: Option<&Path>,
) -> Result<Vec<u8>, String> {
    let mut cmd = git_command(root, index, false)?;
    cmd.args(args);
    let (status, output) =
        run_git_command(cmd, input, MAX_BYTES as usize).map_err(|error| match error {
            GitCommandError::Unavailable => "Git snapshot command unavailable",
            GitCommandError::Failed => "Git snapshot command failed",
            GitCommandError::TimedOut => "Git snapshot command timed out",
            GitCommandError::OutputLimit => "Git snapshot output exceeds the safe limit",
        })?;
    if !status.success() {
        return Err("Git snapshot command failed".into());
    }
    Ok(output)
}

fn run_in(
    root: &Dir,
    args: &[&str],
    input: Option<&[u8]>,
    index: Option<&Path>,
) -> Result<Vec<u8>, String> {
    run_in_storage(root, args, input, index, None)
}

fn run_in_storage(
    root: &Dir,
    args: &[&str],
    input: Option<&[u8]>,
    index: Option<&Path>,
    storage: Option<&Path>,
) -> Result<Vec<u8>, String> {
    #[cfg(unix)]
    {
        let mut cmd = git_command_in_storage(root, index, storage)?;
        cmd.args(args);
        let (status, output) =
            run_git_command(cmd, input, MAX_BYTES as usize).map_err(|error| match error {
                GitCommandError::Unavailable => "Git snapshot command unavailable",
                GitCommandError::Failed => "Git snapshot command failed",
                GitCommandError::TimedOut => "Git snapshot command timed out",
                GitCommandError::OutputLimit => "Git snapshot output exceeds the safe limit",
            })?;
        if !status.success() {
            return Err("Git snapshot command failed".into());
        }
        Ok(output)
    }
    #[cfg(not(unix))]
    {
        let _ = (root, args, input, index, storage);
        Err("Git snapshot capture is unsupported without no-follow opens".into())
    }
}

#[cfg(test)]
fn run_limited(root: &Path, args: &[&str], limit: usize) -> Result<Vec<u8>, String> {
    let mut cmd = git_command(root, None, false)?;
    cmd.args(args);
    let (status, output) = run_git_command(cmd, None, limit).map_err(|error| match error {
        GitCommandError::Unavailable => "Git diff command unavailable",
        GitCommandError::Failed => "Git diff command failed",
        GitCommandError::TimedOut => "Git diff command timed out",
        GitCommandError::OutputLimit => "Git diff output exceeds the safe limit",
    })?;
    if !status.success() {
        return Err("Git diff command failed".into());
    }
    Ok(output)
}

#[cfg(test)]
fn ignored_by_source(root: &Path, path: &str) -> Result<bool, String> {
    // Use the source repository's current local, global and system ignore
    // rules, including tracked paths (--no-index). This check happens before
    // reading a changed file's patch or returning its name to the caller.
    let mut cmd = git_command(root, None, true)?;
    cmd.args(["check-ignore", "--no-index", "-q", "--", path]);
    let (status, _) = run_git_command(cmd, None, 0).map_err(|error| match error {
        GitCommandError::Unavailable => "Git ignore check unavailable",
        GitCommandError::Failed | GitCommandError::OutputLimit => "Git ignore check failed",
        GitCommandError::TimedOut => "Git ignore check timed out",
    })?;
    match status.code() {
        Some(0) => Ok(true),
        Some(1) => Ok(false),
        _ => Err("Git ignore check failed".into()),
    }
}

fn ignored_by_source_in(root: &Dir, path: &str) -> Result<bool, String> {
    #[cfg(unix)]
    {
        let mut cmd = git_command_in(root, None, true)?;
        cmd.args(["check-ignore", "--no-index", "-q", "--", path]);
        let (status, _) = run_git_command(cmd, None, 0).map_err(|error| match error {
            GitCommandError::Unavailable => "Git ignore check unavailable",
            GitCommandError::Failed | GitCommandError::OutputLimit => "Git ignore check failed",
            GitCommandError::TimedOut => "Git ignore check timed out",
        })?;
        match status.code() {
            Some(0) => Ok(true),
            Some(1) => Ok(false),
            _ => Err("Git ignore check failed".into()),
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (root, path);
        Err("Git snapshot capture is unsupported without no-follow opens".into())
    }
}

fn oid(bytes: &[u8], root: &Dir, storage: Option<&Path>) -> Result<String, String> {
    let out = run_in_storage(
        root,
        &["hash-object", "-w", "--no-filters", "--stdin"],
        Some(bytes),
        None,
        storage,
    )?;
    let value = String::from_utf8(out).map_err(|_| "Git object ID encoding failed")?;
    let value = value.trim();
    if value.len() != 40 && value.len() != 64 {
        return Err("Git object ID invalid".into());
    }
    if !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err("Git object ID invalid".into());
    }
    Ok(value.to_owned())
}

#[cfg(unix)]
fn pin_snapshot_scope(scope: &Path) -> Result<Dir, String> {
    use std::path::Component;

    // The path was canonicalized when capture began, but an ancestor can be
    // replaced before a normal ambient open. Pin each component from `/`.
    let mut dir = Dir::open_ambient_dir("/", ambient_authority())
        .map_err(|_| "Git snapshot root unavailable".to_owned())?;
    for component in scope.components() {
        let Component::Normal(name) = component else {
            if component == Component::RootDir {
                continue;
            }
            return Err("Git snapshot scope is invalid".into());
        };
        dir = open_child_dir(&dir, name)?;
    }
    Ok(dir)
}

#[cfg(not(unix))]
fn pin_snapshot_scope(_scope: &Path) -> Result<Dir, String> {
    // A no-follow component walk is not implemented for this platform yet.
    Err("Git snapshot capture is unsupported without no-follow opens".into())
}

#[cfg(unix)]
fn open_child_dir(parent: &Dir, name: &std::ffi::OsStr) -> Result<Dir, String> {
    let mut options = CapOpenOptions::new();
    options.read(true);
    options.custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW);
    let opened = parent
        .open_with(Path::new(name), &options)
        .map_err(|_| "Git snapshot directory changed or is unsafe".to_owned())?;
    Ok(Dir::from_std_file(opened.into_std()))
}

#[cfg(not(unix))]
fn open_child_dir(_parent: &Dir, _name: &std::ffi::OsStr) -> Result<Dir, String> {
    Err("Git snapshot capture is unsupported without no-follow opens".into())
}

#[cfg(unix)]
fn same_directory(left: &Dir, right: &Dir) -> Result<bool, String> {
    let identity = |dir: &Dir| {
        let metadata = dir
            .try_clone()
            .map_err(|_| "Git snapshot directory handle unavailable")?
            .into_std_file()
            .metadata()
            .map_err(|_| "Git snapshot directory identity unavailable")?;
        Ok::<_, String>((metadata.dev(), metadata.ino()))
    };
    Ok(identity(left)? == identity(right)?)
}

#[cfg(not(unix))]
fn same_directory(_left: &Dir, _right: &Dir) -> Result<bool, String> {
    Err("Git snapshot capture is unsupported without no-follow opens".into())
}

#[cfg(unix)]
fn scope_matches_root(root: &Dir, scope: &Dir, relative: &Path) -> Result<bool, String> {
    use std::path::Component;

    let mut child = root
        .try_clone()
        .map_err(|_| "Git snapshot root handle unavailable")?;
    for component in relative.components() {
        let Component::Normal(name) = component else {
            return Err("Git snapshot scope is invalid".into());
        };
        child = open_child_dir(&child, name)?;
    }
    same_directory(&child, scope)
}

#[cfg(not(unix))]
fn scope_matches_root(_root: &Dir, _scope: &Dir, _relative: &Path) -> Result<bool, String> {
    Err("Git snapshot capture is unsupported without no-follow opens".into())
}
#[cfg(unix)]
fn directory_identity(dir: &Dir) -> Result<(u64, u64), String> {
    let metadata = dir
        .try_clone()
        .map_err(|_| "Git snapshot directory handle unavailable")?
        .into_std_file()
        .metadata()
        .map_err(|_| "Git snapshot directory identity unavailable")?;
    Ok((metadata.dev(), metadata.ino()))
}

#[cfg(not(unix))]
fn directory_identity(_dir: &Dir) -> Result<(u64, u64), String> {
    Err("Git snapshot directory identity is unsupported".into())
}

impl<'a> PinnedSnapshotLocation<'a> {
    fn open(root_path: &'a Path, scope_path: &'a Path) -> Result<Self, String> {
        if !root_path.is_absolute() || !scope_path.is_absolute() {
            return Err("Git snapshot location is invalid".into());
        }
        let root = pin_snapshot_scope(root_path)?;
        let scope = pin_snapshot_scope(scope_path)?;
        let location = Self {
            root_path,
            scope_path,
            root,
            scope,
        };
        location.ensure_relation()?;
        Ok(location)
    }

    fn ensure_relation(&self) -> Result<(), String> {
        let relative = self
            .scope_path
            .strip_prefix(self.root_path)
            .map_err(|_| "Git snapshot scope escapes repository")?;
        if !scope_matches_root(&self.root, &self.scope, relative)? {
            return Err("Git snapshot root or scope changed".into());
        }
        Ok(())
    }

    fn identity(&self) -> Result<SnapshotIdentity, String> {
        let (root_dev, root_ino) = directory_identity(&self.root)?;
        let (scope_dev, scope_ino) = directory_identity(&self.scope)?;
        Ok(SnapshotIdentity {
            root_dev,
            root_ino,
            scope_dev,
            scope_ino,
        })
    }

    fn require_snapshot(&self, snapshot: &Snapshot) -> Result<(), String> {
        let expected = snapshot
            .identity
            .ok_or("Git snapshot predates directory identity checks")?;
        if snapshot.root != self.root_path.to_string_lossy()
            || snapshot.scope != self.scope_path.to_string_lossy()
            || self.identity()? != expected
        {
            return Err("Git snapshot directory identity changed".into());
        }
        self.ensure_live()
    }

    fn ensure_live(&self) -> Result<(), String> {
        // Rewalk the ambient names without following symlinks, then compare
        // their identities with the retained handles. Commands and writes still
        // use the handles, so a rename after this check cannot redirect them.
        let root_now = pin_snapshot_scope(self.root_path)?;
        let scope_now = pin_snapshot_scope(self.scope_path)?;
        if !same_directory(&self.root, &root_now)? || !same_directory(&self.scope, &scope_now)? {
            return Err("Git snapshot directory path changed".into());
        }
        self.ensure_relation()
    }
}

fn open_regular_nofollow(
    dir: &Dir,
    name: &std::ffi::OsStr,
    remaining: u64,
) -> Result<(CapFile, bool), String> {
    let mut options = CapOpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    let file = dir
        .open_with(Path::new(name), &options)
        .map_err(|_| "Git snapshot file changed or is unsafe".to_owned())?;
    let metadata = file
        .metadata()
        .map_err(|_| "Git snapshot metadata unavailable".to_owned())?;
    if !metadata.is_file() || metadata.len() > remaining {
        return Err("Git snapshot file changed or exceeds size limit".into());
    }
    #[cfg(unix)]
    let executable = metadata.permissions().mode() & 0o111 != 0;
    #[cfg(not(unix))]
    let executable = false;
    Ok((file, executable))
}

fn walk(
    root: &Dir,
    dir: &Dir,
    relative_dir: &Path,
    files: &mut Vec<FileEntry>,
    total: &mut u64,
    source_git: bool,
    storage: Option<&Path>,
) -> Result<(), String> {
    let mut entries = dir
        .read_dir(".")
        .map_err(|_| "Git snapshot directory unreadable".to_owned())?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| "Git snapshot directory unreadable".to_owned())?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let file_name = entry.file_name();
        if file_name == ".git" {
            // Git metadata is never part of a worktree snapshot, including
            // nested repositories and linked-worktree .git pointer files.
            continue;
        }
        let relative = relative_dir.join(&file_name);
        let name = relative.to_str().ok_or("Git snapshot path is not UTF-8")?;
        // On Unix a backslash is a literal filename byte, not a separator.
        // Rewriting it as a slash would make restore operate on another path.
        if name.contains('\\') {
            return Err("Git snapshot path contains a backslash".into());
        }
        if name
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == ".." || part == ".git")
        {
            return Err("Git snapshot path invalid".into());
        }
        // Ignore rules apply before descending or reading anything. Tracked
        // files newly matching an ignore rule are conservatively skipped too.
        if source_git && ignored_by_source_in(root, name)? {
            continue;
        }
        let meta = dir
            .symlink_metadata(&file_name)
            .map_err(|_| "Git snapshot metadata unavailable".to_owned())?;
        if meta.is_dir() {
            let child = open_child_dir(dir, &file_name)?;
            walk(root, &child, &relative, files, total, source_git, storage)?;
            continue;
        }
        if files.len() >= MAX_FILES {
            return Err("Git snapshot file count exceeds limit".into());
        }
        let remaining = MAX_BYTES.saturating_sub(*total);
        let (bytes, executable) = if meta.file_type().is_symlink() {
            // read_link reads the link text only; it never opens the target.
            let target = dir
                .read_link_contents(&file_name)
                .map_err(|_| "Git symlink changed or is unreadable".to_owned())?;
            let bytes = target
                .to_str()
                .ok_or("Git symlink is not UTF-8")?
                .as_bytes()
                .to_vec();
            (bytes, false)
        } else if meta.is_file() {
            let (file, executable) = open_regular_nofollow(dir, &file_name, remaining)?;
            let mut bytes = Vec::new();
            file.take(remaining.saturating_add(1))
                .read_to_end(&mut bytes)
                .map_err(|_| "Git snapshot file unreadable".to_owned())?;
            (bytes, executable)
        } else {
            return Err("Git snapshot contains unsupported file type".into());
        };
        if bytes.len() as u64 > remaining {
            return Err("Git snapshot size exceeds limit".into());
        }
        *total = total
            .checked_add(bytes.len() as u64)
            .ok_or("Git snapshot size overflow")?;
        let mode = if meta.file_type().is_symlink() {
            0o120000
        } else if executable {
            0o100755
        } else {
            0o100644
        };
        files.push(FileEntry {
            path: name.to_owned(),
            mode,
            oid: oid(&bytes, root, storage)?,
        });
    }
    Ok(())
}

fn safe_ref(session: &str, message: &str, phase: &str) -> Result<String, String> {
    if ![session, message].iter().all(|value| {
        !value.is_empty()
            && value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    }) {
        return Err("Git snapshot reference invalid".into());
    }
    Ok(format!("refs/linden/snapshots/{session}/{message}/{phase}"))
}

#[cfg(unix)]
fn has_discoverable_git_marker(scope: &Path, pinned_scope: &Dir) -> Result<bool, String> {
    let mut found = false;
    for ancestor in scope.ancestors() {
        let directory = pin_snapshot_scope(ancestor)?;
        match directory.symlink_metadata(".git") {
            Ok(_) => found = true,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return Err("Git repository marker cannot be checked".into()),
        }
    }
    let current = pin_snapshot_scope(scope)?;
    if !same_directory(pinned_scope, &current)? {
        return Err("Git snapshot work directory changed".into());
    }
    Ok(found)
}

fn probe_git_root(scope: &Path, pinned_scope: &Dir) -> Result<Option<Vec<u8>>, String> {
    #[cfg(unix)]
    {
        let mut cmd = git_command_in(pinned_scope, None, false)?;
        cmd.args(["rev-parse", "--show-toplevel"]);
        let (status, output) =
            run_git_command(cmd, None, MAX_BYTES as usize).map_err(|error| match error {
                GitCommandError::Unavailable => "Git repository probe unavailable",
                GitCommandError::Failed => "Git repository probe failed",
                GitCommandError::TimedOut => "Git repository probe timed out",
                GitCommandError::OutputLimit => {
                    "Git repository probe output exceeds the safe limit"
                }
            })?;
        if status.success() {
            return Ok(Some(output));
        }
        // Git uses exit 128 when repository discovery finds no worktree.
        // The same code can mean a broken repository, so only classify it as
        // non-Git when no ancestor has a .git marker at this pinned location.
        if status.code() == Some(128) && !has_discoverable_git_marker(scope, pinned_scope)? {
            return Ok(None);
        }
        Err("Git repository probe failed".into())
    }
    #[cfg(not(unix))]
    {
        let _ = (scope, pinned_scope);
        Err("Git snapshot capture is unsupported without no-follow opens".into())
    }
}

static SNAPSHOT_INIT_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn snapshot_storage(root: &Path, object_format: &str) -> Result<PathBuf, String> {
    if object_format != "sha1" && object_format != "sha256" {
        return Err("Git snapshot object format is unsupported".into());
    }
    #[cfg(test)]
    let base = {
        static TEST_STORAGE: std::sync::OnceLock<tempfile::TempDir> = std::sync::OnceLock::new();
        TEST_STORAGE
            .get_or_init(|| tempfile::tempdir().expect("snapshot test storage"))
            .path()
            .to_path_buf()
    };
    #[cfg(not(test))]
    let base = std::env::var_os("XDG_DATA_HOME")
        .map(PathBuf::from)
        .ok_or("XDG_DATA_HOME is required for engine snapshots")?;
    if !base.is_absolute() {
        return Err("Snapshot data root must be absolute".into());
    }
    let digest = Sha1::digest(root.as_os_str().to_string_lossy().as_bytes());
    let base = base.join("unter-den-linden/snapshot");
    let repository = base.join(format!("{digest:x}-{object_format}"));
    let _guard = SNAPSHOT_INIT_LOCK
        .lock()
        .map_err(|_| "Git snapshot initialization lock failed")?;
    fs::create_dir_all(&base).map_err(|_| "Git snapshot data directory unavailable")?;
    if !repository.join("HEAD").is_file() || !repository.join("objects").is_dir() {
        let mut cmd = git_command(&base, None, false)?;
        cmd.args(["init", "--bare", "-q"])
            .arg(format!("--object-format={object_format}"));
        cmd.arg(&repository);
        let (status, _) = run_git_command(cmd, None, 1024 * 1024)
            .map_err(|_| "Git snapshot repository initialization failed")?;
        if !status.success() {
            return Err("Git snapshot repository initialization failed".into());
        }
    }
    Ok(repository)
}

fn source_object_format(root: &Dir, source_git: bool) -> Result<String, String> {
    if !source_git {
        return Ok("sha1".into());
    }
    let output = run_in(root, &["rev-parse", "--show-object-format"], None, None)?;
    let format = String::from_utf8(output).map_err(|_| "Git object format invalid")?;
    let format = format.trim();
    if format != "sha1" && format != "sha256" {
        return Err("Git snapshot object format is unsupported".into());
    }
    Ok(format.to_owned())
}

pub(crate) fn capture(
    directory: &str,
    pin: Option<(&str, &str, &str)>,
) -> Result<Option<Snapshot>, String> {
    let scope = fs::canonicalize(directory)
        .map_err(|_| "Git snapshot work directory unavailable".to_owned())?;
    if !scope.is_dir() {
        return Err("Git snapshot work directory is not a folder".into());
    }
    let scope_dir = pin_snapshot_scope(&scope)?;
    let root_bytes = probe_git_root(&scope, &scope_dir)?;
    let (root, source_git) = if let Some(root_bytes) = root_bytes {
        let root_text = String::from_utf8(root_bytes).map_err(|_| "Git root is not UTF-8")?;
        (
            fs::canonicalize(root_text.trim()).map_err(|_| "Git root unavailable")?,
            true,
        )
    } else {
        (scope.clone(), false)
    };
    let root_dir = pin_snapshot_scope(&root)?;
    let format = source_object_format(&root_dir, source_git)?;
    let storage = snapshot_storage(&root, &format)?;
    let location = PinnedSnapshotLocation {
        root_path: &root,
        scope_path: &scope,
        root: root_dir,
        scope: scope_dir,
    };
    location.ensure_relation()?;
    Ok(Some(capture_with_location(
        &location,
        pin,
        Some(&storage),
        source_git,
    )?))
}

fn capture_with_location(
    location: &PinnedSnapshotLocation<'_>,
    pin: Option<(&str, &str, &str)>,
    storage: Option<&Path>,
    source_git: bool,
) -> Result<Snapshot, String> {
    location.ensure_live()?;
    let identity = location.identity()?;
    let relative_scope = location
        .scope_path
        .strip_prefix(location.root_path)
        .map_err(|_| "Git snapshot scope escapes repository")?;
    let mut files = Vec::new();
    let mut total = 0;
    walk(
        &location.root,
        &location.scope,
        relative_scope,
        &mut files,
        &mut total,
        source_git,
        storage,
    )?;
    files.sort_by(|a, b| a.path.cmp(&b.path));
    let index = std::env::temp_dir().join(format!(
        "linden-git-snapshot-{}.index",
        uuid::Uuid::new_v4()
    ));
    let tree = (|| {
        run_in_storage(
            &location.root,
            &["read-tree", "--empty"],
            None,
            Some(&index),
            storage,
        )?;
        let mut input = Vec::new();
        for file in &files {
            input.extend_from_slice(
                format!("{:o} {}\t{}", file.mode, file.oid, file.path).as_bytes(),
            );
            input.push(0);
        }
        if !input.is_empty() {
            run_in_storage(
                &location.root,
                &["update-index", "-z", "--index-info"],
                Some(&input),
                Some(&index),
                storage,
            )?;
        }
        let tree = String::from_utf8(run_in_storage(
            &location.root,
            &["write-tree"],
            None,
            Some(&index),
            storage,
        )?)
        .map_err(|_| "Git tree encoding failed")?
        .trim()
        .to_owned();
        if let Some((session, message, phase)) = pin {
            let reference = safe_ref(session, message, phase)?;
            run_in_storage(
                &location.root,
                &["update-ref", &reference, &tree],
                None,
                None,
                storage,
            )?;
        }
        Ok::<_, String>(tree)
    })();
    let _ = fs::remove_file(index);
    location.ensure_live()?;
    Ok(Snapshot {
        root: location
            .root_path
            .to_str()
            .ok_or("Git root is not UTF-8")?
            .to_owned(),
        scope: location
            .scope_path
            .to_str()
            .ok_or("Git scope is not UTF-8")?
            .to_owned(),
        tree: tree?,
        files,
        identity: Some(identity),
        storage: storage.map(|path| path.to_string_lossy().into_owned()),
        source_git,
    })
}

impl Snapshot {
    fn storage_path(&self) -> Option<&Path> {
        self.storage.as_deref().map(Path::new)
    }

    pub(crate) fn same_location(&self, other: &Self) -> bool {
        self.root == other.root
            && self.scope == other.scope
            && self.identity == other.identity
            && self.source_git == other.source_git
    }
    pub(crate) fn same_state(&self, other: &Self) -> bool {
        self.same_location(other) && self.tree == other.tree && self.files == other.files
    }
    pub(crate) fn changed_files(&self, other: &Self) -> Result<Vec<String>, String> {
        if !self.same_location(other) {
            return Err("Git snapshot location changed".into());
        }
        let before: BTreeMap<_, _> = self
            .files
            .iter()
            .map(|file| (file.path.as_str(), file))
            .collect();
        let after: BTreeMap<_, _> = other
            .files
            .iter()
            .map(|file| (file.path.as_str(), file))
            .collect();
        let scope = Path::new(&self.scope)
            .strip_prefix(&self.root)
            .map_err(|_| "Git snapshot scope invalid")?;
        let mut changed = Vec::new();
        for path in before.keys().chain(after.keys()) {
            if before.get(path) == after.get(path) && before.contains_key(path) {
                continue;
            }
            let path = Path::new(path)
                .strip_prefix(scope)
                .map_err(|_| "Git snapshot path outside scope")?;
            let text = path
                .to_str()
                .ok_or("Git snapshot path is not UTF-8")?
                .to_owned();
            if !changed.contains(&text) {
                changed.push(text);
            }
        }
        changed.sort();
        Ok(changed)
    }
}

const MAX_DIFF_FILES: usize = 256;
const MAX_DIFF_NAMES_BYTES: usize = 1024 * 1024;
const MAX_DIFF_PATCH_BYTES: usize = 10_000_000;
const MAX_DIFF_CONTEXT: usize = 2_147_483_647;

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub(crate) struct FileDiffInfo {
    file: String,
    patch: String,
    additions: usize,
    deletions: usize,
    status: &'static str,
}

impl Snapshot {
    /// A stored JSON snapshot is only a usable diff endpoint when its exact
    /// tree is still pinned by the ref capture wrote for this user turn.
    pub(crate) fn verify_pinned(
        &self,
        directory: &str,
        session: &str,
        message: &str,
        phase: &str,
    ) -> Result<(), String> {
        if self.scope != directory || !valid_oid(&self.tree) {
            return Err("Git diff snapshot location or tree is invalid".into());
        }
        let root_path = Path::new(&self.root);
        let scope_path = Path::new(&self.scope);
        let location = PinnedSnapshotLocation::open(root_path, scope_path)?;
        location.require_snapshot(self)?;
        if self.source_git {
            let actual_root = String::from_utf8(run_in(
                &location.scope,
                &["rev-parse", "--show-toplevel"],
                None,
                None,
            )?)
            .map_err(|_| "Git diff repository root is invalid")?;
            if actual_root.trim() != self.root {
                return Err("Git diff repository changed".into());
            }
        }
        let reference = safe_ref(session, message, phase)?;
        let pinned = String::from_utf8(run_in_storage(
            &location.root,
            &["rev-parse", "--verify", &reference],
            None,
            None,
            self.storage_path(),
        )?)
        .map_err(|_| "Git diff snapshot reference is invalid")?;
        if pinned.trim() != self.tree {
            return Err("Git diff snapshot reference changed".into());
        }
        let kind = String::from_utf8(run_in_storage(
            &location.root,
            &["cat-file", "-t", &self.tree],
            None,
            None,
            self.storage_path(),
        )?)
        .map_err(|_| "Git diff snapshot tree is invalid")?;
        if kind.trim() != "tree" {
            return Err("Git diff snapshot is not a tree".into());
        }
        location.ensure_live()?;
        Ok(())
    }
}

fn valid_oid(value: &str) -> bool {
    (value.len() == 40 || value.len() == 64) && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn git_object_directory(
    root_path: &Path,
    root: &Dir,
    storage: Option<&Path>,
) -> Result<PathBuf, String> {
    if let Some(storage) = storage {
        return Ok(storage.join("objects"));
    }
    let output = run_in(root, &["rev-parse", "--git-path", "objects"], None, None)?;
    let path = String::from_utf8(output).map_err(|_| "Git object directory invalid")?;
    let path = PathBuf::from(path.trim());
    Ok(if path.is_absolute() {
        path
    } else {
        root_path.join(path)
    })
}

fn run_limited_in_storage_alternate(
    root: &Dir,
    args: &[&str],
    limit: usize,
    storage: Option<&Path>,
    alternate: Option<&Path>,
) -> Result<Vec<u8>, String> {
    #[cfg(unix)]
    {
        let mut cmd = git_command_in_storage(root, None, storage)?;
        if let Some(alternate) = alternate {
            cmd.env("GIT_ALTERNATE_OBJECT_DIRECTORIES", alternate);
        }
        cmd.args(args);
        let (status, output) = run_git_command(cmd, None, limit).map_err(|error| match error {
            GitCommandError::Unavailable => "Git diff command unavailable",
            GitCommandError::Failed => "Git diff command failed",
            GitCommandError::TimedOut => "Git diff command timed out",
            GitCommandError::OutputLimit => "Git diff output exceeds the safe limit",
        })?;
        if !status.success() {
            return Err("Git diff command failed".into());
        }
        Ok(output)
    }
    #[cfg(not(unix))]
    {
        let _ = (root, args, limit, storage, alternate);
        Err("Git diff is unsupported without no-follow opens".into())
    }
}

fn git_numstat(
    root: &Dir,
    from: &str,
    to: &str,
    path: &str,
    storage: Option<&Path>,
    alternate: Option<&Path>,
) -> Result<(usize, usize, bool), String> {
    let output = run_limited_in_storage_alternate(
        root,
        &[
            "--literal-pathspecs",
            "diff",
            "--no-ext-diff",
            "--no-textconv",
            "--no-renames",
            "--numstat",
            "-z",
            from,
            to,
            "--",
            path,
        ],
        16 * 1024,
        storage,
        alternate,
    )?;
    let row = output
        .strip_suffix(&[0])
        .ok_or("Git diff statistics are incomplete")?;
    let mut columns = row.splitn(3, |byte| *byte == b'\t');
    let additions = columns.next().ok_or("Git diff statistics missing")?;
    let deletions = columns.next().ok_or("Git diff statistics missing")?;
    let file = columns.next().ok_or("Git diff statistics missing")?;
    if file != path.as_bytes() {
        return Err("Git diff statistics path differs".into());
    }
    if additions == b"-" && deletions == b"-" {
        return Ok((0, 0, true));
    }
    let additions = std::str::from_utf8(additions)
        .map_err(|_| "Git diff statistics invalid")?
        .parse::<usize>()
        .map_err(|_| "Git diff statistics invalid")?;
    let deletions = std::str::from_utf8(deletions)
        .map_err(|_| "Git diff statistics invalid")?
        .parse::<usize>()
        .map_err(|_| "Git diff statistics invalid")?;
    Ok((additions, deletions, false))
}

/// Compare only persisted Git trees. The source repository's ignore rules are
/// checked before any per-file patch is produced, so ignored names and bytes
/// never reach the host's diff result.
pub(crate) fn diff(
    from: &Snapshot,
    to: &Snapshot,
    context: Option<usize>,
) -> Result<Vec<FileDiffInfo>, String> {
    if !from.same_location(to) || context.is_some_and(|value| value > MAX_DIFF_CONTEXT) {
        return Err("Git diff snapshots cannot be compared".into());
    }
    let root = Path::new(&from.root);
    let location = PinnedSnapshotLocation::open(root, Path::new(&from.scope))?;
    location.require_snapshot(from)?;
    location.require_snapshot(to)?;
    let scope = Path::new(&from.scope)
        .strip_prefix(root)
        .map_err(|_| "Git diff scope is invalid")?;
    let alternate = if from.storage != to.storage {
        Some(git_object_directory(
            root,
            &location.root,
            to.storage_path(),
        )?)
    } else {
        None
    };
    let names = run_limited_in_storage_alternate(
        &location.root,
        &[
            "diff",
            "--no-ext-diff",
            "--no-textconv",
            "--no-renames",
            "--name-status",
            "-z",
            &from.tree,
            &to.tree,
            "--",
        ],
        MAX_DIFF_NAMES_BYTES,
        from.storage_path(),
        alternate.as_deref(),
    )?;
    if names.is_empty() {
        location.ensure_live()?;
        return Ok(Vec::new());
    }
    if !names.ends_with(&[0]) {
        return Err("Git diff names are incomplete".into());
    }
    let fields = names[..names.len() - 1]
        .split(|byte| *byte == 0)
        .collect::<Vec<_>>();
    if fields.len() % 2 != 0 || fields.len() / 2 > MAX_DIFF_FILES {
        return Err("Git diff file count is invalid or exceeds the safe limit".into());
    }
    let mut seen = BTreeSet::new();
    let mut result = Vec::new();
    let mut patch_bytes = 0usize;
    for pair in fields.as_chunks::<2>().0 {
        let code = std::str::from_utf8(pair[0]).map_err(|_| "Git diff status is invalid")?;
        let status = match code.as_bytes().first() {
            Some(b'A') => "added",
            Some(b'D') => "deleted",
            Some(b'M' | b'T') => "modified",
            _ => return Err("Git diff status is unsupported".into()),
        };
        let name = std::str::from_utf8(pair[1]).map_err(|_| "Git diff path is not UTF-8")?;
        let path = Path::new(name);
        if name.is_empty()
            || name.contains('\\')
            || path
                .components()
                .any(|part| !matches!(part, std::path::Component::Normal(_)))
            || name.split('/').any(|part| part == ".git")
            || !seen.insert(name)
        {
            return Err("Git diff path is invalid".into());
        }
        let relative = path
            .strip_prefix(scope)
            .map_err(|_| "Git diff path is outside the work directory")?;
        let file = relative
            .to_str()
            .filter(|value| !value.is_empty())
            .ok_or("Git diff path is outside the work directory")?;
        if from.source_git && ignored_by_source_in(&location.root, name)? {
            continue;
        }
        let (additions, deletions, binary) = git_numstat(
            &location.root,
            &from.tree,
            &to.tree,
            name,
            from.storage_path(),
            alternate.as_deref(),
        )?;
        let patch = if binary {
            String::new()
        } else {
            let remaining = MAX_DIFF_PATCH_BYTES
                .checked_sub(patch_bytes)
                .ok_or("Git diff patch budget exceeded")?;
            let unified = format!("--unified={}", context.unwrap_or(MAX_DIFF_CONTEXT));
            let output = run_limited_in_storage_alternate(
                &location.root,
                &[
                    "--literal-pathspecs",
                    "diff",
                    "--no-ext-diff",
                    "--no-textconv",
                    "--no-renames",
                    &unified,
                    &from.tree,
                    &to.tree,
                    "--",
                    name,
                ],
                remaining,
                from.storage_path(),
                alternate.as_deref(),
            )?;
            if output.is_empty() {
                return Err("Git diff patch is missing".into());
            }
            patch_bytes = patch_bytes
                .checked_add(output.len())
                .ok_or("Git diff patch budget exceeded")?;
            String::from_utf8(output).map_err(|_| "Git diff patch is not UTF-8")?
        };
        result.push(FileDiffInfo {
            file: file.to_owned(),
            patch,
            additions,
            deletions,
            status,
        });
    }
    location.ensure_live()?;
    Ok(result)
}

fn safe_relative(name: &str) -> Result<&Path, String> {
    let relative = Path::new(name);
    if name.contains('\\')
        || relative.as_os_str().is_empty()
        || relative.is_absolute()
        || relative
            .components()
            .any(|part| !matches!(part, std::path::Component::Normal(_)))
    {
        return Err("Git snapshot path invalid".into());
    }
    Ok(relative)
}

fn restore_parent_existing(root: &Dir, relative: &Path) -> Result<Option<Dir>, String> {
    use std::path::Component;

    let mut parent = root
        .try_clone()
        .map_err(|_| "Git snapshot root handle unavailable".to_owned())?;
    for component in relative
        .parent()
        .ok_or("Git snapshot parent invalid")?
        .components()
    {
        let Component::Normal(name) = component else {
            return Err("Git snapshot parent invalid".into());
        };
        match parent.symlink_metadata(name) {
            Ok(metadata) if metadata.is_dir() && !metadata.file_type().is_symlink() => {
                parent = open_child_dir(&parent, name)?;
            }
            Ok(_) => return Err("Git snapshot parent is unsafe".into()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(_) => return Err("Git snapshot parent cannot be verified".into()),
        }
    }
    Ok(Some(parent))
}

/// Check every path conflict before any file is rewritten. A Git tree can
/// replace a file with a directory, but this multi-file restore cannot perform
/// that transition atomically. Reject it rather than partly changing a worktree.
pub(crate) fn preflight_restore_layout(from: &Snapshot, to: &Snapshot) -> Result<(), String> {
    if !from.same_location(to) {
        return Err("Git snapshot location changed".into());
    }
    let location = PinnedSnapshotLocation::open(Path::new(&from.root), Path::new(&from.scope))?;
    location.require_snapshot(from)?;
    location.require_snapshot(to)?;
    preflight_restore_layout_in(from, to, &location)
}

fn ensure_restore_path_not_ignored(root: &Dir, name: &str, source_git: bool) -> Result<(), String> {
    if source_git && ignored_by_source_in(root, name)? {
        return Err("Git snapshot restore path is now ignored".into());
    }
    Ok(())
}

fn preflight_restore_layout_in(
    from: &Snapshot,
    to: &Snapshot,
    location: &PinnedSnapshotLocation<'_>,
) -> Result<(), String> {
    // A path present in an older snapshot can become ignored later. The
    // current capture then excludes it, so comparing captured trees cannot
    // prove its live bytes are unchanged. Never overwrite or delete such a
    // path during restore.
    let source_entries: BTreeMap<_, _> = from
        .files
        .iter()
        .map(|file| (file.path.as_str(), file))
        .collect();
    let target_entries: BTreeMap<_, _> = to
        .files
        .iter()
        .map(|file| (file.path.as_str(), file))
        .collect();
    let source = from
        .files
        .iter()
        .map(|file| file.path.as_str())
        .collect::<BTreeSet<_>>();
    let target = to
        .files
        .iter()
        .map(|file| file.path.as_str())
        .collect::<BTreeSet<_>>();
    for (names, other) in [(&source, &target), (&target, &source)] {
        for name in names {
            let mut ancestor = Path::new(name).parent();
            while let Some(path) = ancestor {
                if path.as_os_str().is_empty() {
                    break;
                }
                if other.contains(path.to_str().ok_or("Git snapshot path is not UTF-8")?) {
                    return Err("Git snapshot file/directory transition is unsafe".into());
                }
                ancestor = path.parent();
            }
        }
    }
    for name in source.union(&target) {
        if source_entries.get(name) != target_entries.get(name) {
            ensure_restore_path_not_ignored(&location.root, name, from.source_git)?;
        }
        let relative = safe_relative(name)?;
        let parent = restore_parent_existing(&location.root, relative)?;
        if target.contains(name) {
            if let Some(parent) = parent {
                let file_name = relative
                    .file_name()
                    .ok_or("Git snapshot filename invalid")?;
                match parent.symlink_metadata(file_name) {
                    Ok(meta) if meta.is_dir() => {
                        return Err("Git snapshot target is an existing directory".into());
                    }
                    Ok(_) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(_) => return Err("Git snapshot target cannot be verified".into()),
                }
            }
        }
    }
    location.ensure_live()
}

fn restore_parent(root: &Dir, relative: &Path, create: bool) -> Result<Dir, String> {
    use std::path::Component;

    let mut parent = root
        .try_clone()
        .map_err(|_| "Git snapshot root handle unavailable".to_owned())?;
    for component in relative
        .parent()
        .ok_or("Git snapshot parent invalid")?
        .components()
    {
        let Component::Normal(name) = component else {
            return Err("Git snapshot parent invalid".into());
        };
        match open_child_dir(&parent, name) {
            Ok(child) => parent = child,
            Err(_) if create => {
                // A concurrent symlink or regular file cannot be opened as a
                // directory and also cannot pass create_dir's exclusive name.
                parent
                    .create_dir(name)
                    .map_err(|_| "Git snapshot parent creation failed".to_owned())?;
                parent = open_child_dir(&parent, name)?;
            }
            Err(error) => return Err(error),
        }
    }
    Ok(parent)
}

fn apply_in(
    from: &Snapshot,
    to: &Snapshot,
    location: &PinnedSnapshotLocation<'_>,
) -> Result<(), String> {
    location.ensure_live()?;
    let source: BTreeMap<_, _> = from
        .files
        .iter()
        .map(|file| (file.path.as_str(), file))
        .collect();
    let target: BTreeMap<_, _> = to
        .files
        .iter()
        .map(|file| (file.path.as_str(), file))
        .collect();
    let mut prepared = Vec::new();
    for name in source.keys().chain(target.keys()) {
        if source.get(name) == target.get(name) {
            continue;
        }
        if prepared
            .iter()
            .any(|(path, _, _): &(PathBuf, Option<Vec<u8>>, u32)| path == Path::new(name))
        {
            continue;
        }
        let relative = safe_relative(name)?.to_path_buf();
        let next = target.get(name).copied();
        let bytes = next
            .map(|file| {
                run_in_storage(
                    &location.root,
                    &["cat-file", "blob", &file.oid],
                    None,
                    None,
                    to.storage_path(),
                )
            })
            .transpose()?;
        prepared.push((relative, bytes, next.map_or(0, |file| file.mode)));
    }
    for (relative, content, mode) in prepared {
        location.ensure_live()?;
        // Earlier writes in this same restore can change .gitignore. Recheck
        // before each mutation, including during a best-effort rollback.
        ensure_restore_path_not_ignored(
            &location.root,
            relative.to_str().ok_or("Git snapshot path is not UTF-8")?,
            from.source_git,
        )?;
        let name = relative
            .file_name()
            .ok_or("Git snapshot filename invalid")?;
        let parent = restore_parent(&location.root, &relative, content.is_some())?;
        if let Some(bytes) = content {
            let temp_name = format!(".linden-restore-{}", uuid::Uuid::new_v4());
            let result = (|| {
                if mode == 0o120000 {
                    #[cfg(unix)]
                    {
                        let target = PathBuf::from(
                            String::from_utf8(bytes).map_err(|_| "Git symlink target invalid")?,
                        );
                        parent
                            .symlink_contents(&target, &temp_name)
                            .map_err(|_| "Git symlink restore failed".to_owned())?;
                    }
                    #[cfg(not(unix))]
                    {
                        return Err("Git symlink restore unsupported".into());
                    }
                } else {
                    let mut options = CapOpenOptions::new();
                    options.write(true).create_new(true);
                    #[cfg(unix)]
                    options.mode(0o600);
                    let mut file = parent
                        .open_with(&temp_name, &options)
                        .map_err(|_| "Git file restore failed".to_owned())?;
                    file.write_all(&bytes)
                        .map_err(|_| "Git file restore failed".to_owned())?;
                    #[cfg(unix)]
                    file.set_permissions(cap_std::fs::Permissions::from_mode(
                        if mode == 0o100755 { 0o755 } else { 0o644 },
                    ))
                    .map_err(|_| "Git file mode restore failed".to_owned())?;
                    file.sync_all()
                        .map_err(|_| "Git file sync failed".to_owned())?;
                }
                match parent.symlink_metadata(name) {
                    Ok(meta) if meta.is_dir() => {
                        return Err("Git snapshot target became a directory".into());
                    }
                    Ok(_) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(_) => return Err("Git snapshot target cannot be verified".into()),
                }
                location.ensure_live()?;
                parent
                    .rename(&temp_name, &parent, name)
                    .map_err(|_| "Git file replacement failed".to_owned())?;
                Ok::<_, String>(())
            })();
            if result.is_err() {
                let _ = parent.remove_file(&temp_name);
            }
            result?;
        } else {
            location.ensure_live()?;
            if let Err(error) = parent.remove_file(name) {
                if error.kind() != std::io::ErrorKind::NotFound {
                    return Err("Git file removal failed".into());
                }
            }
        }
    }
    location.ensure_live()
}

pub(crate) fn restore(from: &Snapshot, to: &Snapshot) -> Result<Vec<String>, String> {
    let files = from.changed_files(to)?;
    let location = PinnedSnapshotLocation::open(Path::new(&from.root), Path::new(&from.scope))?;
    location.require_snapshot(from)?;
    location.require_snapshot(to)?;
    let format = if from.tree.len() == 64 {
        "sha256"
    } else {
        "sha1"
    };
    let storage = snapshot_storage(Path::new(&from.root), format)?;
    let current = capture_with_location(&location, None, Some(&storage), from.source_git)?;
    if !current.same_state(from) {
        return Err("Git worktree changed since snapshot; refusing to overwrite files".into());
    }
    preflight_restore_layout_in(from, to, &location)?;
    if let Err(error) = apply_in(from, to, &location) {
        let _ = apply_in(to, from, &location);
        return Err(error);
    }
    location.ensure_live()?;
    Ok(files)
}

/// Complete or cancel a durable staged rewind after a restart or a partially
/// failed multi-file restore. Only file states already present in the saved
/// pre/post snapshots are eligible; an unrelated user edit stops recovery.
pub(crate) fn restore_staged_rewind(
    clear: &Snapshot,
    target: &Snapshot,
    to_target: bool,
) -> Result<(), String> {
    if !clear.same_location(target) {
        return Err("Staged rewind snapshots have different locations".into());
    }
    let current =
        capture(&clear.scope, None)?.ok_or("Staged rewind work folder snapshot unavailable")?;
    if !current.same_location(clear) {
        return Err("Staged rewind work folder changed location".into());
    }
    let current_files = current
        .files
        .iter()
        .map(|entry| (entry.path.as_str(), entry))
        .collect::<BTreeMap<_, _>>();
    let clear_files = clear
        .files
        .iter()
        .map(|entry| (entry.path.as_str(), entry))
        .collect::<BTreeMap<_, _>>();
    let target_files = target
        .files
        .iter()
        .map(|entry| (entry.path.as_str(), entry))
        .collect::<BTreeMap<_, _>>();
    let paths = current_files
        .keys()
        .chain(clear_files.keys())
        .chain(target_files.keys())
        .copied()
        .collect::<BTreeSet<_>>();
    for path in paths {
        let file = current_files.get(path).copied();
        if file != clear_files.get(path).copied() && file != target_files.get(path).copied() {
            return Err("Staged rewind work folder has unrelated file changes".into());
        }
    }
    let destination = if to_target { target } else { clear };
    if !current.same_state(destination) {
        preflight_restore_layout(&current, destination)?;
        restore(&current, destination)?;
    }
    let final_state =
        capture(&clear.scope, None)?.ok_or("Staged rewind work folder verification unavailable")?;
    if !final_state.same_state(destination) {
        return Err("Staged rewind file restoration could not be verified".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    fn with_fake_git<T>(body: &str, test: impl FnOnce(&Path) -> T) -> T {
        use std::os::unix::fs::PermissionsExt as _;

        struct RestoreSettings(Option<(PathBuf, Duration)>);
        impl Drop for RestoreSettings {
            fn drop(&mut self) {
                TEST_GIT_SETTINGS.with(|settings| {
                    settings.replace(self.0.take());
                });
            }
        }

        let temp = tempfile::tempdir().unwrap();
        let executable = temp.path().join("git");
        fs::write(
            &executable,
            format!("#!/bin/sh\nprintf '%s\\n' \"$$\" > \"$0.pid\"\n{body}\n"),
        )
        .unwrap();
        let mut permissions = fs::metadata(&executable).unwrap().permissions();
        permissions.set_mode(0o700);
        fs::set_permissions(&executable, permissions).unwrap();
        let prior = TEST_GIT_SETTINGS.with(|settings| {
            settings.replace(Some((executable.clone(), Duration::from_millis(150))))
        });
        let _restore = RestoreSettings(prior);
        test(&executable)
    }

    #[cfg(unix)]
    fn assert_fake_git_reaped(executable: &Path) {
        let pid: i32 = fs::read_to_string(executable.with_file_name("git.pid"))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        // SAFETY: signal 0 only checks whether the recorded test child still exists.
        assert_eq!(unsafe { libc::kill(pid, 0) }, -1);
        assert_eq!(
            std::io::Error::last_os_error().raw_os_error(),
            Some(libc::ESRCH)
        );
    }

    #[cfg(unix)]
    #[test]
    fn git_snapshot_runner_prevents_lazy_fetch_without_blocking_git_config() {
        with_fake_git(
            "printf '%s|%s|%s' \"${GIT_NO_LAZY_FETCH-unset}\" \"${GIT_ALLOW_PROTOCOL-unset}\" \"${GIT_NO_REPLACE_OBJECTS-unset}\"",
            |executable| {
                let output = run(executable.parent().unwrap(), &["rev-parse"], None, None)
                    .unwrap();
                assert_eq!(output, b"1|unset|unset");
            },
        );
    }

    #[cfg(unix)]
    #[test]
    fn git_snapshot_child_uses_pinned_directory_after_path_swap() {
        use std::os::unix::fs::symlink;

        with_fake_git("printf 'pinned' > anchor-marker\npwd -P", |_| {
            let temp = tempfile::tempdir().unwrap();
            let scope = temp.path().join("scope");
            let retired = temp.path().join("retired");
            let outside = temp.path().join("outside");
            fs::create_dir(&scope).unwrap();
            fs::create_dir(&outside).unwrap();
            let pinned = pin_snapshot_scope(&scope).unwrap();

            fs::rename(&scope, &retired).unwrap();
            symlink(&outside, &scope).unwrap();
            let output = run_in(&pinned, &["status"], None, None).unwrap();

            assert_eq!(
                String::from_utf8(output).unwrap().trim(),
                retired.to_str().unwrap()
            );
            assert_eq!(fs::read(retired.join("anchor-marker")).unwrap(), b"pinned");
            assert!(!outside.join("anchor-marker").exists());
        });
    }

    #[cfg(unix)]
    #[test]
    fn git_snapshot_real_git_writes_to_pinned_repository_after_path_swap() {
        use std::os::unix::fs::symlink;

        let temp = tempfile::tempdir().unwrap();
        let scope = temp.path().join("scope");
        let retired = temp.path().join("retired");
        let outside = temp.path().join("outside");
        for repository in [&scope, &outside] {
            assert!(Command::new("git")
                .args(["init", "-q"])
                .arg(repository)
                .status()
                .unwrap()
                .success());
        }
        let pinned = pin_snapshot_scope(&scope).unwrap();

        fs::rename(&scope, &retired).unwrap();
        symlink(&outside, &scope).unwrap();
        let oid = String::from_utf8(
            run_in(
                &pinned,
                &["hash-object", "-w", "--no-filters", "--stdin"],
                Some(b"synthetic pinned content"),
                None,
            )
            .unwrap(),
        )
        .unwrap();
        let oid = oid.trim();
        assert!(run(&retired, &["cat-file", "-e", oid], None, None).is_ok());
        assert!(run(&outside, &["cat-file", "-e", oid], None, None).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn git_snapshot_rejects_replaced_root_and_legacy_identity() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("work");
        let retired = temp.path().join("retired");
        fs::create_dir(&root).unwrap();
        assert!(Command::new("git")
            .arg("init")
            .arg("-q")
            .arg(&root)
            .status()
            .unwrap()
            .success());
        fs::write(root.join("file.txt"), b"before").unwrap();
        let directory = root.to_str().unwrap();
        let before = capture(directory, Some(("ses_swap", "msg_swap", "before")))
            .unwrap()
            .unwrap();
        fs::write(root.join("file.txt"), b"after").unwrap();
        let after = capture(directory, Some(("ses_swap", "msg_swap", "after")))
            .unwrap()
            .unwrap();
        let mut old_json = serde_json::to_value(&before).unwrap();
        old_json.as_object_mut().unwrap().remove("identity");
        let old: Snapshot = serde_json::from_value(old_json).unwrap();
        assert!(old
            .verify_pinned(directory, "ses_swap", "msg_swap", "before")
            .unwrap_err()
            .contains("predates directory identity"));
        assert!(diff(&old, &old, None)
            .unwrap_err()
            .contains("predates directory identity"));
        assert!(restore(&old, &old)
            .unwrap_err()
            .contains("predates directory identity"));

        // Hold the validated handles, then replace the named worktree with a
        // different repository. Neither later validation nor writes may switch
        // to the replacement, even when the serialized paths are unchanged.
        let pinned = PinnedSnapshotLocation::open(&root, &root).unwrap();
        pinned.require_snapshot(&after).unwrap();
        fs::rename(&root, &retired).unwrap();
        fs::create_dir(&root).unwrap();
        assert!(Command::new("git")
            .arg("init")
            .arg("-q")
            .arg(&root)
            .status()
            .unwrap()
            .success());
        fs::write(root.join("file.txt"), b"replacement").unwrap();

        assert!(pinned.ensure_live().is_err());
        assert!(apply_in(&after, &before, &pinned).is_err());
        assert!(after
            .verify_pinned(directory, "ses_swap", "msg_swap", "after")
            .is_err());
        assert!(diff(&before, &after, None).is_err());
        assert!(preflight_restore_layout(&after, &before).is_err());
        assert!(restore(&after, &before).is_err());
        assert_eq!(fs::read(root.join("file.txt")).unwrap(), b"replacement");
        assert_eq!(fs::read(retired.join("file.txt")).unwrap(), b"after");
    }

    #[cfg(unix)]
    #[test]
    fn git_snapshot_clears_inherited_git_config_overrides() {
        if std::env::var_os("LINDEN_GIT_CONFIG_PROBE").is_some() {
            let temp = tempfile::tempdir().unwrap();
            assert!(Command::new("git")
                .args(["init", "-q"])
                .arg(temp.path())
                .status()
                .unwrap()
                .success());
            assert!(capture(temp.path().to_str().unwrap(), None)
                .unwrap()
                .is_some());
            assert!(!ignored_by_source(temp.path(), "example").unwrap());
            return;
        }
        let executable = std::env::current_exe().unwrap();
        for kind in ["count", "global"] {
            let mut child = Command::new(&executable);
            child
                .arg("--exact")
                .arg(
                    "work::git_snapshot::tests::git_snapshot_clears_inherited_git_config_overrides",
                )
                .env("LINDEN_GIT_CONFIG_PROBE", kind);
            if kind == "count" {
                child
                    .env("GIT_CONFIG_COUNT", "1")
                    .env("GIT_CONFIG_KEY_0", "core.excludesFile")
                    .env("GIT_CONFIG_VALUE_0", "/synthetic-ignore-file");
            } else {
                child.env("GIT_CONFIG_GLOBAL", "/synthetic-global-config");
            }
            let output = child.output().unwrap();
            assert!(
                output.status.success(),
                "child failed: {}",
                String::from_utf8_lossy(&output.stdout)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("running 1 test"));
        }
    }

    #[cfg(unix)]
    #[test]
    fn git_repository_probe_timeout_does_not_look_like_non_git() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        assert!(Command::new("git")
            .arg("init")
            .arg("-q")
            .arg(root)
            .status()
            .unwrap()
            .success());
        with_fake_git("while :; do :; done", |executable| {
            assert_eq!(
                capture(root.to_str().unwrap(), None).unwrap_err(),
                "Git repository probe timed out"
            );
            assert_fake_git_reaped(executable);
        });
    }

    #[cfg(unix)]
    #[test]
    fn git_snapshot_commands_timeout_and_reap_hung_children() {
        with_fake_git(
            "printf 'private fixture detail\\n' >&2\nwhile :; do :; done",
            |executable| {
                let root = executable.parent().unwrap();
                let input = vec![b'x'; 512 * 1024];
                let started = Instant::now();
                assert_eq!(
                    run(root, &["hash-object", "--stdin"], Some(&input), None).unwrap_err(),
                    "Git snapshot command timed out"
                );
                assert!(started.elapsed() < Duration::from_secs(3));
                assert_fake_git_reaped(executable);

                let started = Instant::now();
                assert_eq!(
                    run_limited(root, &["diff"], 10).unwrap_err(),
                    "Git diff command timed out"
                );
                assert!(started.elapsed() < Duration::from_secs(3));
                assert_fake_git_reaped(executable);

                let started = Instant::now();
                assert_eq!(
                    ignored_by_source(root, "private-fixture-path").unwrap_err(),
                    "Git ignore check timed out"
                );
                assert!(started.elapsed() < Duration::from_secs(3));
                assert_fake_git_reaped(executable);
            },
        );
    }

    #[cfg(unix)]
    #[test]
    fn git_snapshot_output_limit_reaps_child_and_ignore_codes_stay_distinct() {
        with_fake_git("printf '12345'\nwhile :; do :; done", |executable| {
            assert_eq!(
                run_limited(executable.parent().unwrap(), &["diff"], 4).unwrap_err(),
                "Git diff output exceeds the safe limit"
            );
            assert_fake_git_reaped(executable);
        });
        with_fake_git("exit 0", |executable| {
            assert!(ignored_by_source(executable.parent().unwrap(), "file").unwrap());
        });
        with_fake_git("exit 1", |executable| {
            assert!(!ignored_by_source(executable.parent().unwrap(), "file").unwrap());
        });
        with_fake_git("exit 2", |executable| {
            assert_eq!(
                ignored_by_source(executable.parent().unwrap(), "file").unwrap_err(),
                "Git ignore check failed"
            );
        });
    }

    #[cfg(unix)]
    #[test]
    fn git_snapshot_threaded_fallback_is_bounded_and_reaps_child() {
        with_fake_git("while :; do :; done", |executable| {
            let input = vec![b'x'; 512 * 1024];
            let mut cmd = git_command(executable.parent().unwrap(), None, false).unwrap();
            cmd.arg("hash-object");
            assert_eq!(
                run_git_command_threaded(cmd, Some(&input), 10).unwrap_err(),
                GitCommandError::TimedOut
            );
            assert_fake_git_reaped(executable);
        });
        with_fake_git("printf '12345'\nwhile :; do :; done", |executable| {
            let mut cmd = git_command(executable.parent().unwrap(), None, false).unwrap();
            cmd.arg("diff");
            assert_eq!(
                run_git_command_threaded(cmd, None, 4).unwrap_err(),
                GitCommandError::OutputLimit
            );
            assert_fake_git_reaped(executable);
        });
        with_fake_git("IFS= read -r line\nprintf '%s' \"$line\"", |executable| {
            let mut cmd = git_command(executable.parent().unwrap(), None, false).unwrap();
            cmd.arg("hash-object");
            let (status, output) = run_git_command_threaded(cmd, Some(b"fixture\n"), 10).unwrap();
            assert!(status.success());
            assert_eq!(output, b"fixture");
        });
    }

    #[cfg(unix)]
    #[test]
    fn git_snapshot_fake_git_can_exchange_input_and_output() {
        with_fake_git("IFS= read -r line\nprintf '%s' \"$line\"", |executable| {
            assert_eq!(
                run(
                    executable.parent().unwrap(),
                    &["hash-object", "--stdin"],
                    Some(b"fixture\n"),
                    None,
                )
                .unwrap(),
                b"fixture"
            );
        });
    }

    #[test]
    fn git_snapshot_restores_untracked_files_and_rejects_external_drift() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        assert!(Command::new("git")
            .arg("init")
            .arg("-q")
            .arg(root)
            .status()
            .unwrap()
            .success());
        fs::write(root.join("existing.txt"), b"before").unwrap();
        let directory = root.to_str().unwrap();
        let before = capture(directory, Some(("ses_fixture", "msg_fixture", "before")))
            .unwrap()
            .unwrap();
        fs::write(root.join("existing.txt"), b"after").unwrap();
        fs::write(root.join("generated.txt"), b"created").unwrap();
        let after = capture(directory, Some(("ses_fixture", "msg_fixture", "after")))
            .unwrap()
            .unwrap();
        assert_eq!(
            after.changed_files(&before).unwrap(),
            vec!["existing.txt", "generated.txt"]
        );
        assert_eq!(
            restore(&after, &before).unwrap(),
            vec!["existing.txt", "generated.txt"]
        );
        assert_eq!(fs::read(root.join("existing.txt")).unwrap(), b"before");
        assert!(!root.join("generated.txt").exists());
        restore(&before, &after).unwrap();
        assert_eq!(fs::read(root.join("generated.txt")).unwrap(), b"created");
        fs::write(root.join("generated.txt"), b"external edit").unwrap();
        assert!(restore(&after, &before).is_err());
        assert_eq!(
            fs::read(root.join("generated.txt")).unwrap(),
            b"external edit"
        );
    }

    #[test]
    fn ordinary_folder_snapshots_diff_and_restore_without_a_git_repository() {
        let temp = tempfile::tempdir().unwrap();
        let work = temp.path().join("plain-folder");
        fs::create_dir(&work).unwrap();
        fs::write(work.join("note.txt"), b"before").unwrap();
        let directory = work.to_str().unwrap();
        let before = capture(directory, Some(("ses_plain", "msg_plain", "before")))
            .unwrap()
            .unwrap();
        assert!(!before.source_git);
        assert_eq!(before.root, before.scope);
        assert!(before.storage_path().unwrap().join("objects").is_dir());
        before
            .verify_pinned(directory, "ses_plain", "msg_plain", "before")
            .unwrap();
        fs::write(work.join("note.txt"), b"after").unwrap();
        fs::write(work.join("new.txt"), b"created").unwrap();
        let after = capture(directory, Some(("ses_plain", "msg_plain", "after")))
            .unwrap()
            .unwrap();
        assert_eq!(
            after.changed_files(&before).unwrap(),
            vec!["new.txt", "note.txt"]
        );
        let changes = diff(&before, &after, Some(3)).unwrap();
        assert_eq!(changes.len(), 2);
        assert_eq!(
            restore(&after, &before).unwrap(),
            vec!["new.txt", "note.txt"]
        );
        assert_eq!(fs::read(work.join("note.txt")).unwrap(), b"before");
        assert!(!work.join("new.txt").exists());
        assert!(!work.join(".git").exists());
    }

    #[test]
    fn git_repository_subdirectory_snapshot_only_changes_its_work_scope() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("repository");
        let work = root.join("docs");
        fs::create_dir_all(&work).unwrap();
        assert!(Command::new("git")
            .args(["init", "-q"])
            .arg(&root)
            .status()
            .unwrap()
            .success());
        fs::write(root.join("sibling.txt"), b"sibling before").unwrap();
        fs::write(work.join("note.txt"), b"before\n").unwrap();
        let directory = work.to_str().unwrap();
        let before = capture(directory, Some(("ses_subdir", "msg_subdir", "before")))
            .unwrap()
            .unwrap();
        assert!(before.source_git);
        assert_eq!(before.root, root.to_str().unwrap());
        assert_eq!(before.scope, directory);
        assert_eq!(
            before
                .files
                .iter()
                .map(|file| file.path.as_str())
                .collect::<Vec<_>>(),
            vec!["docs/note.txt"]
        );
        before
            .verify_pinned(directory, "ses_subdir", "msg_subdir", "before")
            .unwrap();

        fs::write(root.join("sibling.txt"), b"sibling after").unwrap();
        fs::write(work.join("note.txt"), b"after\n").unwrap();
        fs::write(work.join("new.txt"), b"created\n").unwrap();
        let after = capture(directory, Some(("ses_subdir", "msg_subdir", "after")))
            .unwrap()
            .unwrap();
        assert_eq!(
            after.changed_files(&before).unwrap(),
            vec!["new.txt", "note.txt"]
        );
        let changes = diff(&before, &after, Some(3)).unwrap();
        assert_eq!(
            changes
                .iter()
                .map(|change| change.file.as_str())
                .collect::<Vec<_>>(),
            vec!["new.txt", "note.txt"]
        );
        assert!(changes
            .iter()
            .all(|change| !change.patch.contains("sibling")));
        assert_eq!(
            restore(&after, &before).unwrap(),
            vec!["new.txt", "note.txt"]
        );
        assert_eq!(fs::read(work.join("note.txt")).unwrap(), b"before\n");
        assert!(!work.join("new.txt").exists());
        assert_eq!(
            fs::read(root.join("sibling.txt")).unwrap(),
            b"sibling after"
        );
    }

    #[test]
    fn legacy_repository_snapshot_remains_readable_after_new_storage_is_enabled() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("repository");
        fs::create_dir(&root).unwrap();
        assert!(Command::new("git")
            .args(["init", "-q"])
            .arg(&root)
            .status()
            .unwrap()
            .success());
        fs::write(root.join("note.txt"), b"old").unwrap();
        let location = PinnedSnapshotLocation::open(&root, &root).unwrap();
        // Simulate a pre-migration manifest and its ref in the user repository.
        let old = capture_with_location(
            &location,
            Some(("ses_legacy", "msg_legacy", "before")),
            None,
            true,
        )
        .unwrap();
        let mut old_json = serde_json::to_value(old).unwrap();
        old_json.as_object_mut().unwrap().remove("storage");
        old_json.as_object_mut().unwrap().remove("source_git");
        let old: Snapshot = serde_json::from_value(old_json).unwrap();
        old.verify_pinned(root.to_str().unwrap(), "ses_legacy", "msg_legacy", "before")
            .unwrap();
        fs::write(root.join("note.txt"), b"new").unwrap();
        let current = capture(
            root.to_str().unwrap(),
            Some(("ses_legacy", "msg_legacy", "after")),
        )
        .unwrap()
        .unwrap();
        let changes = diff(&current, &old, Some(3)).unwrap();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].file, "note.txt");
        restore(&current, &old).unwrap();
        assert_eq!(fs::read(root.join("note.txt")).unwrap(), b"old");
        let source_ref = run(
            &root,
            &[
                "rev-parse",
                "--verify",
                "refs/linden/snapshots/ses_legacy/msg_legacy/after",
            ],
            None,
            None,
        );
        assert!(
            source_ref.is_err(),
            "new snapshots must not write user repository refs"
        );
    }

    #[test]
    fn sha256_repository_uses_matching_engine_snapshot_objects() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("sha256-work");
        fs::create_dir(&root).unwrap();
        assert!(Command::new("git")
            .args(["init", "-q", "--object-format=sha256"])
            .arg(&root)
            .status()
            .unwrap()
            .success());
        fs::write(root.join("note.txt"), b"first").unwrap();
        let directory = root.to_str().unwrap();
        let before = capture(directory, Some(("ses_sha256", "msg_sha256", "before")))
            .unwrap()
            .unwrap();
        assert_eq!(before.tree.len(), 64);
        fs::write(root.join("note.txt"), b"second").unwrap();
        let after = capture(directory, Some(("ses_sha256", "msg_sha256", "after")))
            .unwrap()
            .unwrap();
        assert_eq!(diff(&before, &after, Some(3)).unwrap().len(), 1);
        restore(&after, &before).unwrap();
        assert_eq!(fs::read(root.join("note.txt")).unwrap(), b"first");
    }

    #[test]
    fn git_snapshot_file_directory_transition_never_partially_rewrites_worktree() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        assert!(Command::new("git")
            .arg("init")
            .arg("-q")
            .arg(root)
            .status()
            .unwrap()
            .success());
        fs::write(root.join("a-first.txt"), b"original").unwrap();
        fs::create_dir(root.join("switch")).unwrap();
        fs::write(root.join("switch/child.txt"), b"keep child").unwrap();
        let directory = root.to_str().unwrap();
        let before = capture(directory, None).unwrap().unwrap();
        fs::write(root.join("a-first.txt"), b"later").unwrap();
        fs::remove_file(root.join("switch/child.txt")).unwrap();
        fs::remove_dir(root.join("switch")).unwrap();
        fs::write(root.join("switch"), b"later file").unwrap();
        let after = capture(directory, None).unwrap().unwrap();
        fs::write(root.join("a-first.txt"), b"original").unwrap();
        fs::remove_file(root.join("switch")).unwrap();
        fs::create_dir(root.join("switch")).unwrap();
        fs::write(root.join("switch/child.txt"), b"keep child").unwrap();
        assert!(restore(&before, &after).is_err());
        assert_eq!(fs::read(root.join("a-first.txt")).unwrap(), b"original");
        assert_eq!(
            fs::read(root.join("switch/child.txt")).unwrap(),
            b"keep child"
        );
        assert!(root.join("switch").is_dir());
    }

    #[test]
    fn git_snapshot_refuses_existing_empty_directory_before_other_writes() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        assert!(Command::new("git")
            .arg("init")
            .arg("-q")
            .arg(root)
            .status()
            .unwrap()
            .success());
        fs::write(root.join("a-first.txt"), b"original").unwrap();
        fs::create_dir(root.join("empty")).unwrap();
        let directory = root.to_str().unwrap();
        let before = capture(directory, None).unwrap().unwrap();
        fs::write(root.join("a-first.txt"), b"later").unwrap();
        fs::remove_dir(root.join("empty")).unwrap();
        fs::write(root.join("empty"), b"later file").unwrap();
        let after = capture(directory, None).unwrap().unwrap();
        fs::write(root.join("a-first.txt"), b"original").unwrap();
        fs::remove_file(root.join("empty")).unwrap();
        fs::create_dir(root.join("empty")).unwrap();
        assert!(restore(&before, &after).is_err());
        assert_eq!(fs::read(root.join("a-first.txt")).unwrap(), b"original");
        assert!(root.join("empty").is_dir());
    }

    #[cfg(unix)]
    #[test]
    fn git_snapshot_rejects_literal_backslash_filename() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        assert!(Command::new("git")
            .arg("init")
            .arg("-q")
            .arg(root)
            .status()
            .unwrap()
            .success());
        fs::write(root.join("literal\\backslash.txt"), b"synthetic fixture").unwrap();
        assert!(capture(root.to_str().unwrap(), None).is_err());
    }

    #[test]
    fn git_restore_refuses_file_newly_ignored_after_older_snapshot() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        assert!(Command::new("git")
            .arg("init")
            .arg("-q")
            .arg(root)
            .status()
            .unwrap()
            .success());
        let directory = root.to_str().unwrap();
        fs::write(root.join(".gitignore"), b"").unwrap();
        fs::write(root.join("secret.txt"), b"first version").unwrap();
        let before = capture(directory, None).unwrap().unwrap();

        fs::write(root.join(".gitignore"), b"secret.txt\n").unwrap();
        fs::write(root.join("secret.txt"), b"later private version").unwrap();
        let after = capture(directory, None).unwrap().unwrap();
        // An ignored file can change without changing the captured state.
        fs::write(root.join("secret.txt"), b"newest private version").unwrap();
        assert!(capture(directory, None)
            .unwrap()
            .unwrap()
            .same_state(&after));

        assert!(preflight_restore_layout(&after, &before)
            .unwrap_err()
            .contains("now ignored"));
        assert!(restore(&after, &before)
            .unwrap_err()
            .contains("now ignored"));
        assert_eq!(
            fs::read(root.join("secret.txt")).unwrap(),
            b"newest private version"
        );
        assert_eq!(fs::read(root.join(".gitignore")).unwrap(), b"secret.txt\n");
    }

    #[test]
    fn git_restore_rechecks_ignore_after_restoring_gitignore() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        assert!(Command::new("git")
            .arg("init")
            .arg("-q")
            .arg(root)
            .status()
            .unwrap()
            .success());
        let directory = root.to_str().unwrap();
        fs::write(root.join(".gitignore"), b"").unwrap();
        fs::write(root.join("secret.txt"), b"keep this version").unwrap();
        let before = capture(directory, None).unwrap().unwrap();

        fs::write(root.join(".gitignore"), b"secret.txt\n").unwrap();
        let after = capture(directory, None).unwrap().unwrap();
        fs::write(root.join(".gitignore"), b"").unwrap();
        assert!(capture(directory, None)
            .unwrap()
            .unwrap()
            .same_state(&before));

        // The current rule permits secret.txt, but writing the target
        // .gitignore first would make it ignored before its deletion.
        preflight_restore_layout(&before, &after).unwrap();
        assert!(restore(&before, &after)
            .unwrap_err()
            .contains("now ignored"));
        assert_eq!(
            fs::read(root.join("secret.txt")).unwrap(),
            b"keep this version"
        );
        assert_eq!(fs::read(root.join(".gitignore")).unwrap(), b"");
    }

    #[test]
    fn git_snapshot_skips_ignored_file_directory_and_tracked_match_before_hashing() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        assert!(Command::new("git")
            .arg("init")
            .arg("-q")
            .arg(root)
            .status()
            .unwrap()
            .success());
        fs::write(
            root.join(".gitignore"),
            ".fixture-secret\nfixture-private/\nfixture-tracked\n",
        )
        .unwrap();
        let private = root.join("fixture-private");
        fs::create_dir(&private).unwrap();
        // Descending an ignored directory would reject this nested marker.
        fs::create_dir(private.join(".git")).unwrap();
        let secret = b"synthetic fixture secret outside snapshot";
        fs::write(root.join(".fixture-secret"), secret).unwrap();
        fs::write(
            private.join("inner.txt"),
            b"synthetic private directory content",
        )
        .unwrap();
        fs::write(
            root.join("fixture-tracked"),
            b"synthetic tracked ignore match",
        )
        .unwrap();
        assert!(Command::new("git")
            .arg("-C")
            .arg(root)
            .args(["add", "-f", "fixture-tracked"])
            .status()
            .unwrap()
            .success());
        fs::write(root.join("included.txt"), b"included").unwrap();
        let snapshot = capture(
            root.to_str().unwrap(),
            Some(("ses_safe", "msg_safe", "before")),
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            snapshot
                .files
                .iter()
                .map(|file| file.path.as_str())
                .collect::<Vec<_>>(),
            vec![".gitignore", "included.txt"]
        );
        let pinned_root = pin_snapshot_scope(root).unwrap();
        let tree = run_in_storage(
            &pinned_root,
            &["ls-tree", "-r", "--name-only", &snapshot.tree],
            None,
            None,
            snapshot.storage_path(),
        )
        .unwrap();
        assert_eq!(tree, b".gitignore\nincluded.txt\n");
        let secret_oid = String::from_utf8(
            run(
                root,
                &["hash-object", "--no-filters", "--stdin"],
                Some(secret),
                None,
            )
            .unwrap(),
        )
        .unwrap();
        assert!(run_in_storage(
            &pinned_root,
            &["cat-file", "-e", secret_oid.trim()],
            None,
            None,
            snapshot.storage_path(),
        )
        .is_err());
    }

    #[cfg(unix)]
    #[test]
    fn git_restore_parent_handle_ignores_swapped_symlink() {
        use std::os::unix::fs::symlink;

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("work");
        let outside = temp.path().join("outside");
        fs::create_dir(&root).unwrap();
        fs::create_dir(&outside).unwrap();
        fs::create_dir(root.join("nested")).unwrap();
        let pinned = pin_snapshot_scope(&root).unwrap();
        let parent = restore_parent(&pinned, Path::new("nested/fixture.txt"), false).unwrap();
        fs::rename(root.join("nested"), root.join("moved-nested")).unwrap();
        symlink(&outside, root.join("nested")).unwrap();
        let mut options = CapOpenOptions::new();
        options.write(true).create_new(true);
        let mut temp_file = parent.open_with("restore-temp", &options).unwrap();
        temp_file.write_all(b"synthetic restored data").unwrap();
        drop(temp_file);
        parent
            .rename("restore-temp", &parent, "fixture.txt")
            .unwrap();
        assert_eq!(
            fs::read(root.join("moved-nested/fixture.txt")).unwrap(),
            b"synthetic restored data"
        );
        assert!(!outside.join("fixture.txt").exists());
        assert!(restore_parent(&pinned, Path::new("nested/fixture.txt"), false).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn git_snapshot_pins_ancestors_and_does_not_follow_file_or_directory_symlinks() {
        use std::os::unix::fs::symlink;

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("work");
        let outside = temp.path().join("outside");
        fs::create_dir(&root).unwrap();
        fs::create_dir(&outside).unwrap();
        assert!(Command::new("git")
            .arg("init")
            .arg("-q")
            .arg(&root)
            .status()
            .unwrap()
            .success());
        let outside_content = b"synthetic outside file contents";
        fs::write(outside.join("outside.txt"), outside_content).unwrap();
        symlink(&outside, root.join("redirect")).unwrap();
        symlink(outside.join("outside.txt"), root.join("file-link")).unwrap();

        // Simulates a canonical scope component replaced by a symlink before
        // the initial open. Each component must be opened with O_NOFOLLOW.
        assert!(pin_snapshot_scope(&root.join("redirect")).is_err());
        let pinned = pin_snapshot_scope(&root).unwrap();
        assert!(open_child_dir(&pinned, std::ffi::OsStr::new("redirect")).is_err());
        assert!(
            open_regular_nofollow(&pinned, std::ffi::OsStr::new("file-link"), MAX_BYTES).is_err()
        );

        let snapshot = capture(
            root.to_str().unwrap(),
            Some(("ses_safe", "msg_links", "before")),
        )
        .unwrap()
        .unwrap();
        assert_eq!(snapshot.files.len(), 2);
        assert!(snapshot.files.iter().all(|file| file.mode == 0o120000));
        let outside_oid = String::from_utf8(
            run(
                &root,
                &["hash-object", "--no-filters", "--stdin"],
                Some(outside_content),
                None,
            )
            .unwrap(),
        )
        .unwrap();
        assert!(run(&root, &["cat-file", "-e", outside_oid.trim()], None, None).is_err());
    }
}
