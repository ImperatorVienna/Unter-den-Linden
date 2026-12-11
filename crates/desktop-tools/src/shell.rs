//! Bounded desktop command backend. Model registration requires the trusted
//! host lease registry and ToolRouter's exact, one-use approval path.

use crate::jobs::{JobEnd, SessionJobs};
use cap_std::ambient_authority;
use cap_std::fs::Dir;
use linden_tool_api::Cancellation;
use linden_tool_router::{BackendFailure, LocalBackend};
use same_file::Handle;
use serde_json::Value;
use serde_json::{json, Map};
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
use std::fs::File;
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
use std::io::{Read, Seek, SeekFrom, Write};
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
use std::os::unix::ffi::OsStringExt;
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
use std::os::unix::fs::MetadataExt;
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
use std::os::unix::process::{CommandExt, ExitStatusExt};
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
use std::process::{Child, Command, Stdio};
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
use std::time::Instant;

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
struct GitMountFds {
    executable: i32,
    component: Option<i32>,
    wrapper: i32,
}

pub fn model_definition() -> linden_protocol::ToolDefinition {
    linden_protocol::ToolDefinition {
        name: "shell".into(),
        description: "Run a command in the work folder, sandboxed without network; needs approval. timeout is in milliseconds, at most 120000. Output over 64 KiB keeps its first 16 KiB and last 48 KiB; filter long output in the command. For long commands set background: the command runs up to timeout (at most 7200000), the call returns a task ID at once and you are told when it ends; use task_output and task_stop.".into(),
        input_schema: json!({
            "type":"object",
            "properties":{
                "command":{"type":"string"},
                "timeout":{"type":"integer","minimum":1,"maximum":7200000},
                "background":{"type":"boolean"}
            },
            "required":["command","timeout"],
            "additionalProperties":false
        }),
    }
}

pub const MAX_COMMAND_BYTES: usize = 16 * 1024;
/// Output of a command the model runs directly; it goes into the conversation.
pub const MAX_OUTPUT_BYTES: usize = 64 * 1024;
/// Output of a command a script runs; only the script sees it.
pub const SCRIPT_OUTPUT_BYTES: usize = 4 * 1024 * 1024;
/// Long output keeps this share of its limit from the start, the rest from
/// its end (16 KiB of 64 KiB).
const fn output_head_bytes(limit: usize) -> usize {
    limit / 4
}
pub const MAX_TIMEOUT: Duration = Duration::from_secs(120);
const MAX_HOST_SNAPSHOT_BYTES: usize = 1024;

/// The host must explicitly opt into a minimal shell environment by passing
/// `{}` and selecting Git through its absolute `npm_config_git`. Arbitrary
/// host or engine variables are never copied into a model command. The parser
/// never includes supplied snapshot names or values in errors.
#[derive(Clone)]
pub struct ShellEnvironment {
    variables: BTreeMap<String, String>,
    git_path: PathBuf,
    git_mount: GitMount,
}

#[derive(Clone)]
enum GitMount {
    ExecutableOnly,
    Component(PathBuf),
}

impl ShellEnvironment {
    pub fn from_host_snapshot(json: &str) -> io::Result<Self> {
        let git = std::env::var_os("npm_config_git").ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "host Git executable is not configured",
            )
        })?;
        Self::from_host_snapshot_with_git(json, Path::new(&git))
    }

    /// The explicit-path form is useful when a trusted caller has already
    /// extracted the host selection. It does not discover or choose Git.
    pub fn from_host_snapshot_with_git(json: &str, git_path: &Path) -> io::Result<Self> {
        if json.len() > MAX_HOST_SNAPSHOT_BYTES {
            return Err(invalid_input());
        }
        let value: Value = serde_json::from_str(json).map_err(|_| invalid_input())?;
        let object = value.as_object().ok_or_else(invalid_input)?;
        if !object.is_empty() {
            return Err(invalid_input());
        }
        if !git_path.is_absolute() {
            return Err(invalid_git());
        }
        let selected = git_path.to_str().ok_or_else(invalid_git)?;
        validate_git_executable(git_path)?;
        let git_mount = git_component_root(git_path)
            .map(GitMount::Component)
            .unwrap_or(GitMount::ExecutableOnly);
        let path = "/run/linden-git:/usr/bin:/bin".to_owned();
        Ok(Self {
            variables: BTreeMap::from([
                ("GIT_TERMINAL_PROMPT".to_owned(), "0".to_owned()),
                ("PATH".to_owned(), path),
                ("npm_config_git".to_owned(), selected.to_owned()),
            ]),
            git_path: git_path.to_path_buf(),
            git_mount,
        })
    }
}

fn invalid_git() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "host Git executable path is invalid",
    )
}

fn validate_git_executable(path: &Path) -> io::Result<()> {
    let metadata = std::fs::metadata(path)?;
    if !metadata.is_file() {
        return Err(invalid_git());
    }
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    if metadata.mode() & 0o111 == 0 {
        return Err(invalid_git());
    }
    Ok(())
}

fn git_component_root(git_path: &Path) -> Option<PathBuf> {
    // Unter den Linden 1.8.0 publishes its bundled/updated Git at
    // <components>/git/<version>/launcher/git. This is the only installation
    // layout whose root can be identified from the selected executable alone.
    let launcher = git_path.parent()?;
    let root = launcher.parent()?;
    (git_path.file_name() == Some(OsStr::new("git"))
        && launcher.file_name() == Some(OsStr::new("launcher"))
        && root.parent()?.file_name() == Some(OsStr::new("git"))
        && root.parent()?.parent()?.file_name() == Some(OsStr::new("components")))
    .then(|| root.to_path_buf())
}

fn invalid_input() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, "invalid shell configuration")
}

fn validate_request(command: &str, timeout: Duration, background: bool) -> io::Result<()> {
    let limit = if background {
        crate::jobs::MAX_BACKGROUND_TIMEOUT
    } else {
        MAX_TIMEOUT
    };
    if command.is_empty()
        || command.len() > MAX_COMMAND_BYTES
        || command.contains('\0')
        || timeout.is_zero()
        || timeout > limit
    {
        return Err(invalid_input());
    }
    Ok(())
}

/// A host-owned work-root lease. Clone it only for the same live work grant;
/// a new grant gets a new ID even when it names the same directory. Revoking
/// cancels all commands using this lease and waits for their child cleanup.
#[derive(Clone)]
pub struct ShellLease {
    inner: Arc<ShellLeaseInner>,
}

struct ShellLeaseInner {
    id: String,
    root_path: PathBuf,
    directory: Dir,
    lifecycle: Mutex<ShellLeaseLifecycle>,
    idle: Condvar,
}

#[derive(Default)]
struct ShellLeaseLifecycle {
    revoked: bool,
    active: usize,
}

struct ShellRunPermit {
    lease: ShellLease,
}

impl Drop for ShellRunPermit {
    fn drop(&mut self) {
        let mut lifecycle = self
            .lease
            .inner
            .lifecycle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        lifecycle.active -= 1;
        if lifecycle.active == 0 {
            self.lease.inner.idle.notify_all();
        }
    }
}

/// Only the trusted host-control channel creates and retires these leases, or,
/// for the old desktop host that has no channel, the core when that host
/// selects a work folder (`PreSessionWorkGrants::select_for_approved_call`).
/// The host grant ID is a lookup key; each shell lease also has its own
/// fresh identity, so reissuing the same host UUID cannot revive a card.
#[derive(Clone, Default)]
pub struct ShellLeaseRegistry {
    leases: Arc<Mutex<BTreeMap<String, ShellLease>>>,
}

impl ShellLeaseRegistry {
    pub fn grant(
        &self,
        host_grant_id: &str,
        root: &Path,
        host_directory_identity: (u64, u64),
    ) -> io::Result<()> {
        #[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
        {
            let _ = (host_grant_id, root, host_directory_identity);
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "shell sandbox is unavailable on this platform",
            ));
        }
        #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
        {
            validate_runtime()?;
            let lease = ShellLease::new(root)?;
            // The host grant and shell lease open the pathname independently.
            // Reject a rename/replacement between those opens: the model may
            // only receive a shell lease for the exact host-pinned inode.
            let pinned = lease
                .inner
                .directory
                .try_clone()?
                .into_std_file()
                .metadata()?;
            if (pinned.dev(), pinned.ino()) != host_directory_identity {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "shell root differs from host grant",
                ));
            }
            let mut leases = self.leases.lock().map_err(|_| {
                io::Error::new(io::ErrorKind::PermissionDenied, "shell leases unavailable")
            })?;
            if leases.contains_key(host_grant_id) {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "shell lease exists",
                ));
            }
            leases.insert(host_grant_id.to_owned(), lease);
            Ok(())
        }
    }

    pub fn lease_for(&self, host_grant_id: &str, root: &Path) -> Option<ShellLease> {
        let leases = self.leases.lock().ok()?;
        let lease = leases.get(host_grant_id)?;
        (lease.root_path() == root && !lease.is_revoked()).then(|| lease.clone())
    }

    /// Mark revoked, cancel all active commands, and wait until their child
    /// processes have been reaped before acknowledging host revocation.
    pub fn revoke_and_wait(&self, host_grant_id: &str) {
        let lease = self
            .leases
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(host_grant_id);
        if let Some(lease) = lease {
            lease.revoke();
        }
    }
}

impl ShellLease {
    pub fn new(workspace_root: &Path) -> io::Result<Self> {
        if !workspace_root.is_absolute() {
            return Err(invalid_input());
        }
        let canonical = workspace_root.canonicalize()?;
        let directory = Dir::open_ambient_dir(&canonical, ambient_authority())?;
        if !directory.dir_metadata()?.is_dir() {
            return Err(invalid_input());
        }
        let opened = Handle::from_file(directory.try_clone()?.into_std_file())?;
        let current = Handle::from_path(&canonical)?;
        if opened != current {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "workspace root changed while opening",
            ));
        }
        #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
        validate_work_root(&canonical, directory.as_raw_fd())?;
        Ok(Self {
            inner: Arc::new(ShellLeaseInner {
                // This is a freshness marker, not a bearer credential.
                id: format!("{:016x}{:016x}", fastrand::u64(..), fastrand::u64(..)),
                root_path: canonical,
                directory,
                lifecycle: Mutex::new(ShellLeaseLifecycle::default()),
                idle: Condvar::new(),
            }),
        })
    }

    pub fn id(&self) -> &str {
        &self.inner.id
    }

    pub fn root_path(&self) -> &Path {
        &self.inner.root_path
    }

    /// Once this returns, no command under this lease is still running.
    /// The caller must invoke this for session move, removal, or work-root
    /// revocation; a grant for the same path must use ShellLease::new.
    pub fn revoke(&self) {
        let mut lifecycle = self
            .inner
            .lifecycle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        lifecycle.revoked = true;
        while lifecycle.active != 0 {
            lifecycle = self
                .inner
                .idle
                .wait(lifecycle)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    fn is_revoked(&self) -> bool {
        self.inner
            .lifecycle
            .lock()
            .map_or(true, |lifecycle| lifecycle.revoked)
    }

    fn acquire(&self) -> io::Result<ShellRunPermit> {
        let mut lifecycle = self.inner.lifecycle.lock().map_err(|_| {
            io::Error::new(io::ErrorKind::PermissionDenied, "shell lease unavailable")
        })?;
        if lifecycle.revoked {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "shell lease revoked",
            ));
        }
        lifecycle.active += 1;
        Ok(ShellRunPermit {
            lease: self.clone(),
        })
    }
}

struct LeaseCancellation<'a> {
    caller: &'a dyn Cancellation,
    lease: &'a ShellLease,
}

impl Cancellation for LeaseCancellation<'_> {
    fn is_cancelled(&self) -> bool {
        self.caller.is_cancelled() || self.lease.is_revoked()
    }
}

/// One pinned work directory and one explicit environment. The host must
/// construct this only for a user-granted work session, after applying its
/// command/path approval policy. The Linux launcher enforces work-root IO.
#[derive(Clone)]
pub struct ShellRunner {
    lease: ShellLease,
    environment: ShellEnvironment,
    jobs: Option<SessionJobs>,
    output_limit: usize,
}

#[derive(Debug, PartialEq, Eq)]
pub struct ShellOutput {
    pub output: String,
    pub truncated: bool,
    pub exit: Option<i32>,
    pub signal: Option<i32>,
    pub timeout: bool,
}

impl ShellRunner {
    pub fn new(workspace_root: &Path, environment: ShellEnvironment) -> io::Result<Self> {
        Ok(Self::from_lease(
            ShellLease::new(workspace_root)?,
            environment,
        ))
    }

    /// Reuse a live lease across executor segments. Never mint a new lease to
    /// honor an approval issued before a pause or after a host restart.
    pub fn from_lease(lease: ShellLease, environment: ShellEnvironment) -> Self {
        Self {
            lease,
            environment,
            jobs: None,
            output_limit: MAX_OUTPUT_BYTES,
        }
    }

    /// Keep up to `bytes` of foreground output instead of `MAX_OUTPUT_BYTES`.
    #[must_use]
    pub fn with_output_limit(mut self, bytes: usize) -> Self {
        self.output_limit = bytes.max(1024);
        self
    }

    /// Allow background commands for this runner's session.
    #[must_use]
    pub fn with_jobs(mut self, jobs: SessionJobs) -> Self {
        self.jobs = Some(jobs);
        self
    }

    pub fn has_jobs(&self) -> bool {
        self.jobs.is_some()
    }

    pub fn lease(&self) -> ShellLease {
        self.lease.clone()
    }

    pub fn model_approval_payload(
        &self,
        input: &Map<String, Value>,
        root: &Path,
    ) -> Result<Value, BackendFailure> {
        if self.lease.root_path() != root {
            return Err(BackendFailure::Denied);
        }
        let (command, timeout, background) = model_input(input)?;
        if background && self.jobs.is_none() {
            return Err(BackendFailure::InvalidInput);
        }
        self.approval_payload_for(command, timeout, background)
            .map_err(classify_io_error)
    }

    pub fn run_model_approved(
        &self,
        input: &Map<String, Value>,
        root: &Path,
        approved_payload: &Value,
        cancel: &dyn Cancellation,
    ) -> Result<Value, BackendFailure> {
        if self.lease.root_path() != root {
            return Err(BackendFailure::Denied);
        }
        let (command, timeout, background) = model_input(input)?;
        let mut exact = approved_payload.clone();
        let Some(payload) = exact.as_object_mut() else {
            return Err(BackendFailure::Denied);
        };
        let Some(host_id) = payload.remove("workspaceLeaseID") else {
            return Err(BackendFailure::Denied);
        };
        if !host_id.is_string() {
            return Err(BackendFailure::Denied);
        }
        if background {
            if exact
                != self
                    .approval_payload_for(command, timeout, true)
                    .map_err(classify_io_error)?
            {
                return Err(BackendFailure::Denied);
            }
            let task = self
                .start_background(command, timeout)
                .map_err(classify_io_error)?;
            return Ok(json!({"task": task, "status": "running"}));
        }
        let result = self
            .run_approved(command, timeout, &exact, cancel)
            .map_err(classify_io_error)?;
        Ok(json!({
            "output": result.output,
            "exit": result.exit,
            "signal": result.signal,
            "timeout": result.timeout,
            "truncated": result.truncated,
        }))
    }

    /// Exact, inspectable request the host may persist and present for
    /// approval. The command text is intentional: a user must see what runs.
    /// The host must only call run_approved with a resolved request payload.
    pub fn approval_payload(&self, command: &str, timeout: Duration) -> io::Result<Value> {
        self.approval_payload_for(command, timeout, false)
    }

    /// The approval request of a foreground or background command. A
    /// background card also says so, since its limit is much longer.
    pub fn approval_payload_for(
        &self,
        command: &str,
        timeout: Duration,
        background: bool,
    ) -> io::Result<Value> {
        validate_request(command, timeout, background)?;
        if self.lease.is_revoked() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "shell lease revoked",
            ));
        }
        let mut payload = json!({
            "action":"shell",
            "tool":"shell",
            "resources":[format!("shell:{}", self.lease.root_path().display())],
            "shellCommand":command,
            "shellTimeoutMs":timeout.as_millis() as u64,
            "shellRoot":self.lease.root_path().to_string_lossy(),
            "shellLeaseID":self.lease.id(),
        });
        if background {
            payload["shellBackground"] = Value::Bool(true);
        }
        Ok(payload)
    }

    /// Check the exact command, timeout, root and live grant against the
    /// immutable approved payload before any effect. This comparison alone
    /// is not an approval mechanism; the host/router must supply the payload
    /// from its durable resolved request.
    pub fn run_approved(
        &self,
        command: &str,
        timeout: Duration,
        approved_payload: &Value,
        cancel: &dyn Cancellation,
    ) -> io::Result<ShellOutput> {
        if *approved_payload != self.approval_payload(command, timeout)? {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "shell approval does not match request",
            ));
        }
        self.run(command, timeout, cancel)
    }

    /// Run a foreground command only. No background or unbounded timeout is
    /// accepted. Cancellation kills the shell's process group before return.
    /// The caller must still authorize command side effects first.
    pub fn run(
        &self,
        command: &str,
        timeout: Duration,
        cancel: &dyn Cancellation,
    ) -> io::Result<ShellOutput> {
        validate_request(command, timeout, false)?;
        let mut output = BoundedOutput::new(self.output_limit);
        let end = self.run_with(command, timeout, cancel, &mut output)?;
        let (output, truncated) = output.finish();
        Ok(ShellOutput {
            output,
            truncated,
            exit: end.exit,
            signal: end.signal,
            timeout: end.timeout,
        })
    }

    /// Starts a background command and returns its task ID at once. The
    /// command runs on its own thread under this runner's lease; the job
    /// observer hears when it ends.
    fn start_background(&self, command: &str, timeout: Duration) -> io::Result<String> {
        validate_request(command, timeout, true)?;
        let Some(session) = self.jobs.clone() else {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "background commands are unavailable",
            ));
        };
        let observer = session.jobs.observer().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                "background commands are unavailable",
            )
        })?;
        if self.lease.is_revoked() {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "shell lease revoked",
            ));
        }
        let reservation = session.jobs.reserve(&session.session_id)?;
        let task = reservation.task.clone();
        let started = observer.started(&crate::jobs::JobStarted {
            task: &task,
            session_id: &session.session_id,
            command,
            timeout_ms: timeout.as_millis() as u64,
        });
        if let Err(error) = started {
            session.jobs.release(&task);
            let _ = session.jobs.remove_log(&task);
            return Err(error);
        }
        let runner = self.clone();
        let command = command.to_owned();
        let thread_task = task.clone();
        let thread_session = session.clone();
        let thread_observer = observer.clone();
        let spawned = std::thread::Builder::new()
            .name("linden-shell-job".into())
            .spawn(move || {
                let (session, observer) = (thread_session, thread_observer);
                let crate::jobs::Reservation { stop, mut log, .. } = reservation;
                let cancel = StopFlag(stop.clone());
                let mut sink = LogOutput {
                    log: &mut log,
                    failed: false,
                };
                let result = runner.run_with(&command, timeout, &cancel, &mut sink);
                let end = match result {
                    Ok(end) if end.timeout => JobEnd::Timeout,
                    Ok(end) => JobEnd::Exited {
                        exit: end.exit,
                        signal: end.signal,
                    },
                    Err(_) if stop.load(std::sync::atomic::Ordering::SeqCst) => JobEnd::Killed,
                    Err(_) => JobEnd::Interrupted,
                };
                session.jobs.release(&thread_task);
                observer.finished(&thread_task, &session.session_id, end);
            });
        if let Err(error) = spawned {
            session.jobs.release(&task);
            observer.finished(&task, &session.session_id, JobEnd::Interrupted);
            return Err(error);
        }
        Ok(task)
    }

    fn run_with(
        &self,
        command: &str,
        timeout: Duration,
        cancel: &dyn Cancellation,
        output: &mut dyn OutputSink,
    ) -> io::Result<RunEnd> {
        let _permit = self.lease.acquire()?;
        let cancel = LeaseCancellation {
            caller: cancel,
            lease: &self.lease,
        };
        if cancel.is_cancelled() {
            return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
        }
        // Reject a moved or replaced work root before launching. The pinned
        // handle prevents pathname replacement from redirecting the mount;
        // the host must cancel a running process when its session moves.
        let opened = Handle::from_file(self.lease.inner.directory.try_clone()?.into_std_file())?;
        let current = Handle::from_path(&self.lease.inner.root_path).map_err(|_| {
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                "workspace root unavailable",
            )
        })?;
        if opened != current {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "workspace root changed before command",
            ));
        }
        #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
        {
            self.run_linux(command, timeout, &cancel, output)
        }
        #[cfg(not(all(target_os = "linux", target_arch = "x86_64")))]
        {
            let _ = (&self.lease.inner.directory, &self.environment, output);
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "shell sandbox is unavailable on this platform",
            ))
        }
    }

    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    fn run_linux(
        &self,
        command: &str,
        timeout: Duration,
        cancel: &dyn Cancellation,
        output: &mut dyn OutputSink,
    ) -> io::Result<RunEnd> {
        validate_runtime()?;
        // Duplicate the approved directory to an fd above stdio. Bubblewrap
        // mounts this inode directly, so a pathname swap cannot redirect it.
        let root = duplicate_fd(self.lease.inner.directory.as_raw_fd())?;
        let git = File::open(&self.environment.git_path)?;
        validate_open_git_executable(&git)?;
        let git_component = match &self.environment.git_mount {
            GitMount::ExecutableOnly => None,
            GitMount::Component(path) => {
                let directory = Dir::open_ambient_dir(path, ambient_authority())?;
                let launcher = open_component_launcher(&directory)?;
                let selected = git.metadata()?;
                let mounted = launcher.metadata()?;
                if (selected.dev(), selected.ino()) != (mounted.dev(), mounted.ino()) {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "Git component changed before command",
                    ));
                }
                Some(directory)
            }
        };
        let filter = network_filter_fd()?;
        let environment_args = sealed_memfd(&sandbox_environment_args(&self.environment))?;
        let script = sealed_memfd(command.as_bytes())?;
        let git_wrapper = sealed_memfd(&git_wrapper_script(&self.environment.git_path)?)?;
        let root_fd = root.as_raw_fd();
        let git_fd = git.as_raw_fd();
        let git_component_fd = git_component.as_ref().map(AsRawFd::as_raw_fd);
        let filter_fd = filter.as_raw_fd();
        let environment_args_fd = environment_args.as_raw_fd();
        let script_fd = script.as_raw_fd();
        let git_wrapper_fd = git_wrapper.as_raw_fd();
        validate_work_root(
            &self.lease.inner.root_path,
            self.lease.inner.directory.as_raw_fd(),
        )?;
        let mut process = self.sandboxed_command(
            root_fd,
            GitMountFds {
                executable: git_fd,
                component: git_component_fd,
                wrapper: git_wrapper_fd,
            },
            filter_fd,
            environment_args_fd,
            script_fd,
        )?;
        // SAFETY: these are syscall-only operations after fork. The source fds
        // remain open until spawn returns. Mark every inherited fd CLOEXEC so
        // the sandbox cannot receive an unrelated host file or socket.
        unsafe {
            process.pre_exec(move || {
                if libc::syscall(
                    libc::SYS_close_range,
                    3u32,
                    u32::MAX,
                    4u32, // CLOSE_RANGE_CLOEXEC
                ) < 0
                {
                    return Err(io::Error::last_os_error());
                }
                for fd in [
                    root_fd,
                    git_fd,
                    filter_fd,
                    environment_args_fd,
                    script_fd,
                    git_wrapper_fd,
                ]
                .into_iter()
                .chain(git_component_fd)
                {
                    let flags = libc::fcntl(fd, libc::F_GETFD);
                    if flags < 0 || libc::fcntl(fd, libc::F_SETFD, flags & !libc::FD_CLOEXEC) < 0 {
                        return Err(io::Error::last_os_error());
                    }
                }
                if libc::fchdir(root_fd) < 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        if cancel.is_cancelled() {
            return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
        }
        let mut child = process.spawn()?;
        drop(filter);
        drop(root);
        drop(git);
        drop(git_component);
        drop(environment_args);
        drop(script);
        drop(git_wrapper);
        let mut stdout = child.stdout.take().expect("piped stdout");
        let mut stderr = child.stderr.take().expect("piped stderr");
        if let Err(error) =
            set_nonblocking(stdout.as_raw_fd()).and_then(|()| set_nonblocking(stderr.as_raw_fd()))
        {
            kill_group_and_wait(&mut child);
            return Err(error);
        }
        let started = Instant::now();
        let mut exited = None;
        let mut stdout_open = true;
        let mut stderr_open = true;
        loop {
            if cancel.is_cancelled() {
                kill_group_and_wait(&mut child);
                return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
            }
            if started.elapsed() >= timeout {
                kill_group_and_wait(&mut child);
                return Ok(RunEnd {
                    exit: None,
                    signal: Some(libc::SIGKILL),
                    timeout: true,
                });
            }
            if exited.is_none() {
                match child_exited_without_reaping(child.id()) {
                    Ok(true) => exited = Some(Instant::now()),
                    Ok(false) => {}
                    Err(error) => {
                        kill_group_and_wait(&mut child);
                        return Err(error);
                    }
                }
            }
            let mut polls = [
                libc::pollfd {
                    fd: if stdout_open { stdout.as_raw_fd() } else { -1 },
                    events: libc::POLLIN,
                    revents: 0,
                },
                libc::pollfd {
                    fd: if stderr_open { stderr.as_raw_fd() } else { -1 },
                    events: libc::POLLIN,
                    revents: 0,
                },
            ];
            // SAFETY: poll receives a fixed-size live stack array of valid pipe
            // descriptors (or -1 for an already closed stream).
            let ready = unsafe { libc::poll(polls.as_mut_ptr(), polls.len() as libc::nfds_t, 10) };
            if ready < 0 {
                let error = io::Error::last_os_error();
                if error.kind() != io::ErrorKind::Interrupted {
                    kill_group_and_wait(&mut child);
                    return Err(error);
                }
            }
            if ready > 0 {
                if stdout_open && polls[0].revents != 0 {
                    stdout_open = match read_once(&mut stdout, output) {
                        Ok(open) => open,
                        Err(error) => {
                            kill_group_and_wait(&mut child);
                            return Err(error);
                        }
                    };
                }
                if stderr_open && polls[1].revents != 0 {
                    stderr_open = match read_once(&mut stderr, output) {
                        Ok(open) => open,
                        Err(error) => {
                            kill_group_and_wait(&mut child);
                            return Err(error);
                        }
                    };
                }
            }
            if exited.is_some()
                && ((!stdout_open && !stderr_open)
                    || exited
                        .is_some_and(|instant| instant.elapsed() >= Duration::from_millis(100)))
            {
                break;
            }
        }
        // The leader has not been reaped, so its PID cannot be reused as a
        // different group ID. Kill any background descendants before wait.
        kill_process_group(child.id());
        let status = child.wait()?;
        Ok(RunEnd {
            exit: status.code(),
            signal: status.signal(),
            timeout: false,
        })
    }

    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    fn sandboxed_command(
        &self,
        root_fd: i32,
        git: GitMountFds,
        filter_fd: i32,
        environment_args_fd: i32,
        script_fd: i32,
    ) -> io::Result<Command> {
        // An absolute executable path is essential. The launcher receives an
        // empty environment. Environment values and script text are passed by
        // sealed descriptors, never in the host-visible bwrap or shell argv.
        let mut process = Command::new("/usr/bin/bwrap");
        process
            .arg("--unshare-all")
            .arg("--unshare-user")
            .arg("--die-with-parent")
            .arg("--disable-userns")
            .arg("--assert-userns-disabled")
            .arg("--cap-drop")
            .arg("ALL")
            .arg("--seccomp")
            .arg(filter_fd.to_string())
            .arg("--dev")
            .arg("/dev");

        // Recreate only directory names needed for the approved work root
        // and the selected Git path. No host ancestor is bound. The runtime
        // symlinks are created below, after their parent names exist.
        let mut ancestors = BTreeSet::new();
        for location in [&self.lease.inner.root_path, &self.environment.git_path] {
            for ancestor in location.ancestors().skip(1) {
                if ancestor != Path::new("/")
                    && !["/bin", "/lib", "/lib64", "/usr/lib64"]
                        .iter()
                        .any(|link| ancestor == Path::new(link))
                {
                    ancestors.insert(ancestor.to_path_buf());
                }
            }
        }
        let mut ancestors = ancestors.into_iter().collect::<Vec<_>>();
        ancestors.sort_by_key(|path| path.components().count());
        for ancestor in ancestors {
            process.arg("--dir").arg(ancestor);
        }
        process
            .arg("--ro-bind")
            .arg("/usr/bin")
            .arg("/usr/bin")
            .arg("--ro-bind")
            .arg("/usr/lib")
            .arg("/usr/lib")
            .arg("--symlink")
            .arg("usr/bin")
            .arg("/bin")
            .arg("--symlink")
            .arg("usr/lib")
            .arg("/lib")
            .arg("--symlink")
            .arg("usr/lib")
            .arg("/lib64")
            .arg("--symlink")
            .arg("lib")
            .arg("/usr/lib64");
        if let (GitMount::Component(path), Some(fd)) = (&self.environment.git_mount, git.component)
        {
            process.arg("--ro-bind-fd").arg(fd.to_string()).arg(path);
        }
        // The selected component may live inside the user work folder (or
        // vice versa). Bind the work folder last so it remains writable in
        // either arrangement; both have the same user-chosen trust level.
        process
            .arg("--bind-fd")
            .arg(root_fd.to_string())
            .arg(&self.lease.inner.root_path);
        // The executable itself is pinned independently of path replacement.
        // Keep the original destination: the component launcher derives its
        // installation root from $0 ending in /launcher/git.
        process
            .arg("--ro-bind-fd")
            .arg(git.executable.to_string())
            .arg(&self.environment.git_path)
            .arg("--dir")
            .arg("/run")
            .arg("--dir")
            .arg("/run/linden-git")
            .arg("--perms")
            .arg("0500")
            .arg("--file")
            .arg(git.wrapper.to_string())
            .arg("/run/linden-git/git")
            .arg("--perms")
            .arg("0600")
            .arg("--file")
            .arg(script_fd.to_string())
            .arg("/run/linden-command.sh")
            .arg("--remount-ro")
            .arg("/")
            .arg("--chdir")
            .arg(&self.lease.inner.root_path)
            .arg("--clearenv")
            .arg("--args")
            .arg(environment_args_fd.to_string())
            .arg("--")
            .arg("/bin/sh")
            .arg("/run/linden-command.sh");
        process
            .env_clear()
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0);
        Ok(process)
    }
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn git_wrapper_script(path: &Path) -> io::Result<Vec<u8>> {
    let selected = path.to_str().ok_or_else(invalid_git)?;
    let quoted = selected.replace('\'', "'\"'\"'");
    Ok(format!("#!/bin/sh\nexec '{quoted}' \"$@\"\n").into_bytes())
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn validate_open_git_executable(file: &File) -> io::Result<()> {
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.mode() & 0o111 == 0 {
        return Err(invalid_git());
    }
    Ok(())
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn open_component_launcher(directory: &Dir) -> io::Result<File> {
    // Open relative to the pinned component root, so a root-path swap cannot
    // pair an unrelated launcher with its read-only installation mount.
    let fd = unsafe {
        libc::openat(
            directory.as_raw_fd(),
            c"launcher/git".as_ptr(),
            libc::O_RDONLY | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { File::from_raw_fd(fd) })
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn sandbox_environment_args(environment: &ShellEnvironment) -> Vec<u8> {
    let mut args = Vec::new();
    for (name, value) in &environment.variables {
        for part in ["--setenv", name, value] {
            args.extend_from_slice(part.as_bytes());
            args.push(0);
        }
    }
    args
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn sealed_memfd(bytes: &[u8]) -> io::Result<OwnedFd> {
    // The anonymous fd is never a host pathname or an argv value. Sealing also
    // prevents a concurrent caller from replacing bytes after validation.
    // SAFETY: the name is a static NUL-terminated C string and the returned fd
    // is immediately owned by File, including every error path.
    let fd = unsafe {
        libc::memfd_create(
            c"linden-shell".as_ptr(),
            libc::MFD_CLOEXEC | libc::MFD_ALLOW_SEALING,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    let mut file = unsafe { File::from_raw_fd(fd) };
    file.write_all(bytes)?;
    file.seek(SeekFrom::Start(0))?;
    // SAFETY: fcntl seals only this owned, private memfd.
    if unsafe {
        libc::fcntl(
            file.as_raw_fd(),
            libc::F_ADD_SEALS,
            libc::F_SEAL_WRITE | libc::F_SEAL_SHRINK | libc::F_SEAL_GROW | libc::F_SEAL_SEAL,
        )
    } < 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(file.into())
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn validate_work_root(root: &Path, fd: i32) -> io::Result<()> {
    // Runtime and special host mounts must never become writable work roots.
    if root == Path::new("/")
        || [
            "/usr", "/bin", "/lib", "/lib64", "/dev", "/proc", "/sys", "/run",
        ]
        .iter()
        .any(|path| root.starts_with(Path::new(path)))
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "workspace overlaps shell runtime or special filesystem",
        ));
    }
    // SAFETY: fd is the pinned, live work directory and statfs initializes
    // the stack value on success.
    let mut filesystem: libc::statfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstatfs(fd, &mut filesystem) } < 0 {
        return Err(io::Error::last_os_error());
    }
    // Fail closed for procfs, sysfs, device mounts and unknown filesystems.
    // These regular filesystem types cover local Linux desktop work folders.
    if !matches!(
        filesystem.f_type as u64,
        0xef53         // ext2/3/4
            | 0x5846_5342 // XFS
            | 0x9123_683e // Btrfs
            | 0x794c_7630 // overlayfs
            | 0x0102_1994 // tmpfs (including isolated test folders)
            | 0xf2f5_2010 // F2FS
    ) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "unsupported shell workspace filesystem",
        ));
    }
    // A nested bind/device/special mount would otherwise be carried into the
    // sandbox along with the work root. Treat unreadable mountinfo as denial.
    let mountinfo = std::fs::read_to_string("/proc/self/mountinfo")?;
    for line in mountinfo.lines() {
        let encoded = line.split_whitespace().nth(4).ok_or_else(invalid_input)?;
        let mount = decode_mount_point(encoded)?;
        if mount != root && mount.starts_with(root) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "workspace contains a nested mount",
            ));
        }
    }
    Ok(())
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn decode_mount_point(encoded: &str) -> io::Result<std::path::PathBuf> {
    let source = encoded.as_bytes();
    let mut decoded = Vec::with_capacity(source.len());
    let mut index = 0;
    while index < source.len() {
        if source[index] == b'\\' {
            if index + 3 >= source.len()
                || !source[index + 1..=index + 3]
                    .iter()
                    .all(|byte| (b'0'..=b'7').contains(byte))
            {
                return Err(invalid_input());
            }
            let value = (source[index + 1] - b'0') * 64
                + (source[index + 2] - b'0') * 8
                + source[index + 3]
                - b'0';
            decoded.push(value);
            index += 4;
        } else {
            decoded.push(source[index]);
            index += 1;
        }
    }
    let path = std::path::PathBuf::from(std::ffi::OsString::from_vec(decoded));
    if !path.is_absolute() {
        return Err(invalid_input());
    }
    Ok(path)
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn validate_runtime() -> io::Result<()> {
    // A user-writable launcher or runtime mount would invalidate the sandbox.
    for path in ["/", "/usr", "/usr/bin", "/usr/lib"] {
        let metadata = std::fs::symlink_metadata(path)?;
        if !metadata.is_dir() || metadata.uid() != 0 || metadata.mode() & 0o022 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "shell runtime is not trusted",
            ));
        }
    }
    let launcher = std::fs::symlink_metadata("/usr/bin/bwrap")?;
    if !launcher.is_file()
        || launcher.uid() != 0
        || launcher.mode() & 0o022 != 0
        || launcher.mode() & 0o111 == 0
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "shell sandbox launcher is not trusted",
        ));
    }
    Ok(())
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn duplicate_fd(fd: i32) -> io::Result<OwnedFd> {
    // SAFETY: fd is a live directory or pipe descriptor; the duplicate is
    // owned by the returned OwnedFd.
    let duplicate = unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 3) };
    if duplicate < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(duplicate) })
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn network_filter_fd() -> io::Result<OwnedFd> {
    // Linux seccomp BPF: reject x32 and every socket/network entry point,
    // including io_uring, before allowing ordinary syscalls.
    fn instruction(code: u16, jt: u8, jf: u8, k: u32) -> libc::sock_filter {
        libc::sock_filter { code, jt, jf, k }
    }
    const KILL: u32 = 0x8000_0000;
    const DENY: u32 = 0x0005_0000 | libc::EPERM as u32;
    const ALLOW: u32 = 0x7fff_0000;
    let mut rules = vec![
        instruction(0x20, 0, 0, 4),           // seccomp_data.arch
        instruction(0x15, 1, 0, 0xc000_003e), // AUDIT_ARCH_X86_64
        instruction(0x06, 0, 0, KILL),
        instruction(0x20, 0, 0, 0),           // seccomp_data.nr
        instruction(0x45, 0, 1, 0x4000_0000), // x32 syscall bit
        instruction(0x06, 0, 0, KILL),
    ];
    for syscall in [
        libc::SYS_socket,
        libc::SYS_socketpair,
        libc::SYS_connect,
        libc::SYS_bind,
        libc::SYS_listen,
        libc::SYS_accept,
        libc::SYS_accept4,
        libc::SYS_sendto,
        libc::SYS_sendmsg,
        libc::SYS_sendmmsg,
        libc::SYS_recvfrom,
        libc::SYS_recvmsg,
        libc::SYS_recvmmsg,
        libc::SYS_getsockopt,
        libc::SYS_setsockopt,
        libc::SYS_io_uring_setup,
        libc::SYS_pidfd_getfd,
        libc::SYS_open_by_handle_at,
    ] {
        rules.push(instruction(0x15, 0, 1, syscall as u32));
        rules.push(instruction(0x06, 0, 0, DENY));
    }
    rules.push(instruction(0x06, 0, 0, ALLOW));

    let mut pipe = [-1; 2];
    // SAFETY: pipe points to two writable fd slots. Both fds are wrapped
    // immediately and closed on every error path.
    if unsafe { libc::pipe2(pipe.as_mut_ptr(), libc::O_CLOEXEC) } < 0 {
        return Err(io::Error::last_os_error());
    }
    let reader = unsafe { OwnedFd::from_raw_fd(pipe[0]) };
    let writer = unsafe { OwnedFd::from_raw_fd(pipe[1]) };
    let reader = duplicate_fd(reader.as_raw_fd())?;
    let mut writer = File::from(writer);
    // SAFETY: sock_filter has the kernel's eight-byte layout; the slice is
    // borrowed only while rules remains alive for this write.
    let bytes = unsafe {
        std::slice::from_raw_parts(
            rules.as_ptr().cast::<u8>(),
            rules.len() * std::mem::size_of::<libc::sock_filter>(),
        )
    };
    writer.write_all(bytes)?;
    drop(writer);
    Ok(reader)
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn set_nonblocking(fd: i32) -> io::Result<()> {
    // SAFETY: fd belongs to a live child pipe; fcntl changes only its flags.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: same descriptor, with the existing flags preserved.
    if unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn read_once(reader: &mut impl Read, output: &mut dyn OutputSink) -> io::Result<bool> {
    let mut buffer = [0u8; 8192];
    match reader.read(&mut buffer) {
        Ok(0) => Ok(false),
        Ok(length) => {
            output.push(&buffer[..length]);
            Ok(true)
        }
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(true),
        Err(error) => Err(error),
    }
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn child_exited_without_reaping(pid: u32) -> io::Result<bool> {
    let id = i32::try_from(pid).map_err(|_| invalid_input())?;
    // SAFETY: waitid writes siginfo. WNOWAIT leaves the child waitable, so
    // the PID remains reserved until group cleanup and the final child.wait.
    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
    let result = unsafe {
        libc::waitid(
            libc::P_PID,
            id as libc::id_t,
            &mut info,
            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
        )
    };
    if result < 0 {
        let error = io::Error::last_os_error();
        if error.kind() == io::ErrorKind::Interrupted {
            return Ok(false);
        }
        return Err(error);
    }
    // SAFETY: waitid initialized siginfo, and zero PID means no exit yet.
    Ok(unsafe { info.si_pid() } == id)
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn kill_process_group(pid: u32) {
    if let Ok(id) = i32::try_from(pid) {
        // SAFETY: process_group(0) put this child in its own group. Callers
        // keep the leader unreaped until this signal, preventing PGID reuse.
        unsafe { libc::kill(-id, libc::SIGKILL) };
    }
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn kill_group_and_wait(child: &mut Child) {
    kill_process_group(child.id());
    let _ = child.kill();
    let _ = child.wait();
}

/// How a command ended; its output went to an `OutputSink`.
struct RunEnd {
    exit: Option<i32>,
    signal: Option<i32>,
    timeout: bool,
}

/// Receives a command's interleaved stdout and stderr.
trait OutputSink {
    fn push(&mut self, bytes: &[u8]);
}

/// Foreground output, at most a limit. Longer output keeps its first part
/// (`output_head_bytes`) and its last bytes, since errors and summaries
/// usually come at the end; a marker line between them says how much is left
/// out.
struct BoundedOutput {
    head: Vec<u8>,
    tail: std::collections::VecDeque<u8>,
    omitted: u64,
    head_limit: usize,
    tail_limit: usize,
}

impl BoundedOutput {
    fn new(limit: usize) -> Self {
        let head_limit = output_head_bytes(limit);
        Self {
            head: Vec::new(),
            tail: std::collections::VecDeque::new(),
            omitted: 0,
            head_limit,
            tail_limit: limit - head_limit,
        }
    }
}

impl OutputSink for BoundedOutput {
    fn push(&mut self, mut bytes: &[u8]) {
        let take = bytes
            .len()
            .min(self.head_limit.saturating_sub(self.head.len()));
        self.head.extend_from_slice(&bytes[..take]);
        bytes = &bytes[take..];
        if bytes.len() > self.tail_limit {
            let skip = bytes.len() - self.tail_limit;
            self.omitted += (self.tail.len() + skip) as u64;
            self.tail.clear();
            bytes = &bytes[skip..];
        }
        let over = (self.tail.len() + bytes.len()).saturating_sub(self.tail_limit);
        self.tail.drain(..over);
        self.omitted += over as u64;
        self.tail.extend(bytes);
    }
}

impl BoundedOutput {
    fn finish(self) -> (String, bool) {
        let tail: Vec<u8> = self.tail.into();
        if self.omitted == 0 {
            let mut bytes = self.head;
            bytes.extend_from_slice(&tail);
            return (String::from_utf8_lossy(&bytes).into_owned(), false);
        }
        // Cut at character boundaries so the seams carry no replacement
        // characters; the bytes dropped there count as omitted.
        let head_end = match std::str::from_utf8(&self.head) {
            Err(error) if error.error_len().is_none() => error.valid_up_to(),
            _ => self.head.len(),
        };
        let tail_start = tail
            .iter()
            .take(3)
            .take_while(|byte| (**byte & 0xC0) == 0x80)
            .count();
        let omitted = self.omitted + (self.head.len() - head_end + tail_start) as u64;
        let head = String::from_utf8_lossy(&self.head[..head_end]);
        let tail = String::from_utf8_lossy(&tail[tail_start..]);
        let seam = if head.ends_with('\n') || head.is_empty() {
            ""
        } else {
            "\n"
        };
        (
            format!("{head}{seam}[... {omitted} bytes of output omitted ...]\n{tail}"),
            true,
        )
    }
}

/// Background output: the job log. A failed write keeps the command running
/// and stops logging.
struct LogOutput<'a> {
    log: &'a mut crate::jobs::JobLog,
    failed: bool,
}

impl OutputSink for LogOutput<'_> {
    fn push(&mut self, bytes: &[u8]) {
        if !self.failed && self.log.append(bytes).is_err() {
            self.failed = true;
        }
    }
}

struct StopFlag(Arc<std::sync::atomic::AtomicBool>);

impl Cancellation for StopFlag {
    fn is_cancelled(&self) -> bool {
        self.0.load(std::sync::atomic::Ordering::SeqCst)
    }
}

fn model_input(input: &Map<String, Value>) -> Result<(&str, Duration, bool), BackendFailure> {
    let background = match input.get("background") {
        None => false,
        Some(Value::Bool(value)) => *value,
        Some(_) => return Err(BackendFailure::InvalidInput),
    };
    if input.len() != 2 + usize::from(input.contains_key("background")) {
        return Err(BackendFailure::InvalidInput);
    }
    let command = input
        .get("command")
        .and_then(Value::as_str)
        .ok_or(BackendFailure::InvalidInput)?;
    let timeout_ms = input
        .get("timeout")
        .and_then(Value::as_u64)
        .ok_or(BackendFailure::InvalidInput)?;
    let timeout = Duration::from_millis(timeout_ms);
    validate_request(command, timeout, background).map_err(classify_io_error)?;
    Ok((command, timeout, background))
}

fn classify_io_error(error: io::Error) -> BackendFailure {
    match error.kind() {
        io::ErrorKind::Interrupted => BackendFailure::Cancelled,
        io::ErrorKind::InvalidInput => BackendFailure::InvalidInput,
        io::ErrorKind::PermissionDenied | io::ErrorKind::Unsupported => BackendFailure::Denied,
        io::ErrorKind::QuotaExceeded => {
            BackendFailure::Reported("too many background commands are running")
        }
        _ => BackendFailure::Failed,
    }
}

// Generic LocalBackend cannot receive the immutable resolved permission
// payload. The model shell uses a separate BoundCommand route that passes the
// exact command/root/lease binding into run_approved. Keep accidental generic
// ToolRouter registration fail-closed.
impl LocalBackend for ShellRunner {
    fn requires_attempt_guard(&self, tool_id: &str) -> bool {
        tool_id == "shell"
    }

    fn invoke(
        &mut self,
        _tool_id: &str,
        _input: &Map<String, Value>,
        _authorized_path: Option<&Path>,
        _cancel: &dyn Cancellation,
    ) -> Result<Value, BackendFailure> {
        Err(BackendFailure::Denied)
    }
}

#[cfg(test)]
mod output_tests {
    use super::*;

    fn bounded(pieces: &[&[u8]]) -> (String, bool) {
        let mut output = BoundedOutput::new(MAX_OUTPUT_BYTES);
        for piece in pieces {
            output.push(piece);
        }
        output.finish()
    }

    #[test]
    fn short_output_is_whole() {
        assert_eq!(bounded(&[b"a\n", b"b\n"]), ("a\nb\n".to_owned(), false));
    }

    #[test]
    fn long_output_keeps_head_and_tail_however_it_arrives() {
        let bytes: Vec<u8> = (0..200_000u32).map(|i| b'a' + (i % 26) as u8).collect();
        let whole = bounded(&[&bytes]);
        let chunks: Vec<&[u8]> = bytes.chunks(777).collect();
        assert_eq!(bounded(&chunks), whole);
        let (text, truncated) = whole;
        assert!(truncated);
        let omitted = 200_000 - MAX_OUTPUT_BYTES;
        let marker = format!("\n[... {omitted} bytes of output omitted ...]\n");
        let (head, tail) = text.split_once(&marker).unwrap();
        let head_bytes = output_head_bytes(MAX_OUTPUT_BYTES);
        assert_eq!(head.as_bytes(), &bytes[..head_bytes]);
        assert_eq!(
            tail.as_bytes(),
            &bytes[bytes.len() - (MAX_OUTPUT_BYTES - head_bytes)..]
        );
    }

    #[test]
    fn a_script_limit_keeps_more_of_the_same_output() {
        let bytes: Vec<u8> = (0..200_000u32).map(|i| b'a' + (i % 26) as u8).collect();
        let mut output = BoundedOutput::new(SCRIPT_OUTPUT_BYTES);
        output.push(&bytes);
        assert_eq!(output.finish(), (String::from_utf8(bytes).unwrap(), false));
    }

    #[test]
    fn seams_fall_on_character_boundaries() {
        let text = "é".repeat(MAX_OUTPUT_BYTES);
        let (output, truncated) = bounded(&[text.as_bytes()]);
        assert!(truncated);
        assert!(!output.contains('\u{FFFD}'));
        let (head, tail) = output.split_once("\n[... ").unwrap();
        assert!(head.chars().all(|c| c == 'é'));
        let tail = tail.split_once("...]\n").unwrap().1;
        assert!(tail.chars().all(|c| c == 'é'));
        let omitted: usize = output
            .split_once("[... ")
            .and_then(|(_, rest)| rest.split_once(' '))
            .and_then(|(count, _)| count.parse().ok())
            .unwrap();
        assert_eq!(head.len() + tail.len() + omitted, text.len());
    }
}
