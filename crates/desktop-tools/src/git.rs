//! Read-only Git tools for one exact, host-approved workspace root.

use super::pin_external_scope;
use cap_std::fs::Dir;
use linden_tool_api::Cancellation;
use linden_tool_router::BackendFailure;
use same_file::Handle;
use serde_json::{json, Value};
use std::ffi::OsString;
use std::io::Read;
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::Child;
use std::process::ExitStatus;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const MAX_OUTPUT: usize = 256 * 1024;
const MAX_FILES: usize = 200;
const TIMEOUT: Duration = Duration::from_secs(5);

fn root_identity(root: &Dir) -> Result<Handle, BackendFailure> {
    let file = root
        .try_clone()
        .map_err(|_| BackendFailure::Denied)?
        .into_std_file();
    Handle::from_file(file).map_err(|_| BackendFailure::Denied)
}

pub(super) fn same_root(path: &Path, pinned: &Dir) -> Result<bool, BackendFailure> {
    let current = pin_external_scope(path)?;
    Ok(root_identity(&current)? == root_identity(pinned)?)
}

fn set_nonblocking(file: &impl AsRawFd) -> Result<(), BackendFailure> {
    let fd = file.as_raw_fd();
    // SAFETY: fcntl changes only the flags of this owned child pipe.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags < 0 || unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) } < 0 {
        return Err(BackendFailure::Failed);
    }
    Ok(())
}

fn read_output(
    mut child: Child,
    cancel: &dyn Cancellation,
    output_limit: usize,
    deadline: Instant,
    timeout_code: &'static str,
    limit_code: &'static str,
) -> Result<(ExitStatus, Vec<u8>), BackendFailure> {
    let result = (|| {
        let mut stdout = child.stdout.take().ok_or(BackendFailure::Failed)?;
        set_nonblocking(&stdout)?;
        let deadline = deadline.min(Instant::now() + TIMEOUT);
        let mut output = Vec::new();
        let mut buffer = [0_u8; 16 * 1024];
        let mut closed = false;
        loop {
            if cancel.is_cancelled() {
                return Err(BackendFailure::Cancelled);
            }
            if Instant::now() >= deadline {
                return Err(BackendFailure::Reported(timeout_code));
            }
            let mut progressed = false;
            if !closed {
                match stdout.read(&mut buffer) {
                    Ok(0) => {
                        closed = true;
                        progressed = true;
                    }
                    Ok(count) => {
                        if count > output_limit.saturating_sub(output.len()) {
                            return Err(BackendFailure::Reported(limit_code));
                        }
                        output.extend_from_slice(&buffer[..count]);
                        progressed = true;
                    }
                    Err(error)
                        if matches!(
                            error.kind(),
                            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
                        ) => {}
                    Err(_) => return Err(BackendFailure::Failed),
                }
            }
            if closed {
                // Keep the leader unreaped while any descendant can hold the
                // pipe open. Its PID then reserves the process-group ID until
                // group cleanup on timeout or cancellation.
                if let Some(status) = child.try_wait().map_err(|_| BackendFailure::Failed)? {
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
        // Stop the sandbox process group, including any Git helper descendants.
        unsafe { libc::kill(-(child.id() as i32), libc::SIGKILL) };
        let _ = child.kill();
        let _ = child.wait();
    }
    result
}

fn item(bytes: &[u8]) -> Result<&str, BackendFailure> {
    std::str::from_utf8(bytes).map_err(|_| BackendFailure::Reported("git_status_invalid_path"))
}

fn parse_status(bytes: &[u8]) -> Result<Value, BackendFailure> {
    if !bytes.is_empty() && bytes.last() != Some(&0) {
        return Err(BackendFailure::Failed);
    }
    let mut files = Vec::new();
    let mut items = bytes.split(|byte| *byte == 0);
    while let Some(entry) = items.next() {
        if entry.is_empty() {
            if items.next().is_some() {
                return Err(BackendFailure::Failed);
            }
            break;
        }
        if files.len() == MAX_FILES {
            return Err(BackendFailure::Reported("git_status_too_many_files"));
        }
        if entry.len() < 4 || entry[2] != b' ' {
            return Err(BackendFailure::Failed);
        }
        let code = item(&entry[..2])?;
        let path = item(&entry[3..])?;
        if path.is_empty() {
            return Err(BackendFailure::Failed);
        }
        let mut file = json!({"path": path, "status": code});
        if code.contains(['R', 'C']) {
            let original = items.next().ok_or(BackendFailure::Failed)?;
            file["originalPath"] = json!(item(original)?);
        }
        files.push(file);
    }
    files.sort_by(|a, b| a["path"].as_str().cmp(&b["path"].as_str()));
    Ok(json!({"files": files}))
}

pub(super) struct GitBudget {
    pub(super) output_limit: usize,
    pub(super) deadline: Instant,
    pub(super) timeout_code: &'static str,
    pub(super) limit_code: &'static str,
}

pub(super) fn run_git_raw(
    path: &Path,
    pinned: &Dir,
    args: &[&str],
    cancel: &dyn Cancellation,
    budget: GitBudget,
) -> Result<(ExitStatus, Vec<u8>), BackendFailure> {
    if cancel.is_cancelled() {
        return Err(BackendFailure::Cancelled);
    }
    if !same_root(path, pinned)? {
        return Err(BackendFailure::Denied);
    }
    run_confined_git(path, pinned, args, cancel, budget)
}

fn run_confined_git(
    path: &Path,
    pinned: &Dir,
    args: &[&str],
    cancel: &dyn Cancellation,
    budget: GitBudget,
) -> Result<(ExitStatus, Vec<u8>), BackendFailure> {
    use crate::shell;
    let unavailable = |_| BackendFailure::Reported("git_sandbox_unavailable");
    shell::validate_runtime().map_err(unavailable)?;
    shell::validate_work_root(path, pinned.as_raw_fd()).map_err(unavailable)?;
    let git_binary = std::fs::symlink_metadata("/usr/bin/git").map_err(unavailable)?;
    if !git_binary.is_file()
        || git_binary.uid() != 0
        || git_binary.mode() & 0o022 != 0
        || git_binary.mode() & 0o111 == 0
    {
        return Err(BackendFailure::Reported("git_sandbox_unavailable"));
    }
    let root = shell::duplicate_fd(pinned.as_raw_fd()).map_err(unavailable)?;
    let filter = shell::network_filter_fd().map_err(unavailable)?;
    let root_fd = root.as_raw_fd();
    let filter_fd = filter.as_raw_fd();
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
        .arg("/dev")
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
    let mut ancestors = path
        .ancestors()
        .skip(1)
        .filter(|ancestor| *ancestor != Path::new("/"))
        .collect::<Vec<_>>();
    ancestors.reverse();
    for ancestor in ancestors {
        process.arg("--dir").arg(ancestor);
    }
    process
        .arg("--bind-fd")
        .arg(root_fd.to_string())
        .arg(path)
        .arg("--remount-ro")
        .arg("/")
        .arg("--chdir")
        .arg(path)
        .arg("--clearenv");
    for (key, value) in [
        ("PATH", "/usr/bin:/bin"),
        ("LC_ALL", "C"),
        ("GIT_TERMINAL_PROMPT", "0"),
        ("GIT_CONFIG_NOSYSTEM", "1"),
        ("GIT_CONFIG_GLOBAL", "/dev/null"),
        ("GIT_OPTIONAL_LOCKS", "0"),
        ("GIT_NO_LAZY_FETCH", "1"),
    ] {
        process.arg("--setenv").arg(key).arg(value);
    }
    let mut worktree = OsString::from("core.worktree=");
    worktree.push(path.as_os_str());
    process
        .arg("--")
        .arg("/usr/bin/git")
        .arg("--no-pager")
        .arg("--no-optional-locks")
        .arg("--literal-pathspecs")
        .arg("-c")
        .arg("core.hooksPath=/dev/null")
        .arg("-c")
        .arg("core.fsmonitor=false")
        .arg("-c")
        .arg(worktree)
        .args(args)
        .env_clear()
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .process_group(0);
    // SAFETY: only async-signal-safe fd and cwd syscalls run after fork.
    // All inherited descriptors are closed by exec except the two bwrap inputs.
    unsafe {
        process.pre_exec(move || {
            if libc::syscall(
                libc::SYS_close_range,
                3u32,
                u32::MAX,
                4u32, // CLOSE_RANGE_CLOEXEC
            ) < 0
            {
                return Err(std::io::Error::last_os_error());
            }
            for fd in [root_fd, filter_fd] {
                let flags = libc::fcntl(fd, libc::F_GETFD);
                if flags < 0 || libc::fcntl(fd, libc::F_SETFD, flags & !libc::FD_CLOEXEC) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
            }
            if libc::fchdir(root_fd) < 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    if cancel.is_cancelled() {
        return Err(BackendFailure::Cancelled);
    }
    let child = process
        .spawn()
        .map_err(|_| BackendFailure::Reported("git_sandbox_unavailable"))?;
    let output = read_output(
        child,
        cancel,
        budget.output_limit,
        budget.deadline,
        budget.timeout_code,
        budget.limit_code,
    )?;
    if !same_root(path, pinned)? {
        return Err(BackendFailure::Denied);
    }
    Ok(output)
}

fn run_git(
    path: &Path,
    pinned: &Dir,
    args: &[&str],
    cancel: &dyn Cancellation,
) -> Result<Vec<u8>, BackendFailure> {
    let (status, output) = run_git_raw(
        path,
        pinned,
        args,
        cancel,
        GitBudget {
            output_limit: MAX_OUTPUT,
            deadline: Instant::now() + TIMEOUT,
            timeout_code: "git_status_timed_out",
            limit_code: "git_status_output_too_large",
        },
    )?;
    if status.success() {
        Ok(output)
    } else {
        Err(BackendFailure::Reported("git_status_unavailable"))
    }
}

pub(super) fn status(
    path: &Path,
    pinned: &Dir,
    cancel: &dyn Cancellation,
) -> Result<Value, BackendFailure> {
    // A linked worktree can refer to a Git directory outside this lease.
    if !pinned
        .symlink_metadata(".git")
        .is_ok_and(|metadata| metadata.is_dir())
    {
        return Err(BackendFailure::Denied);
    }
    // Git would otherwise discover an ancestor repository and report file
    // names outside the selected work root. The top level must be this exact
    // canonical directory. Linked worktrees fail closed above.
    let top = run_git(path, pinned, &["rev-parse", "--show-toplevel"], cancel)?;
    let mut expected = path.as_os_str().as_bytes().to_vec();
    expected.push(b'\n');
    if top != expected {
        return Err(BackendFailure::Denied);
    }
    let output = run_git(
        path,
        pinned,
        &[
            "status",
            "--porcelain=v1",
            "-z",
            "--untracked-files=all",
            "--ignore-submodules=all",
            "--",
        ],
        cancel,
    )?;
    parse_status(&output)
}

#[cfg(test)]
mod tests {
    use super::*;
    use linden_tool_api::NeverCancel;

    #[test]
    fn rejects_malformed_porcelain() {
        assert_eq!(parse_status(b" M file"), Err(BackendFailure::Failed));
        assert_eq!(
            parse_status(b" M \xff\0"),
            Err(BackendFailure::Reported("git_status_invalid_path"))
        );
        assert_eq!(
            parse_status(b"R  new\0old\0").unwrap(),
            json!({"files":[{"path":"new","status":"R ","originalPath":"old"}]})
        );
    }

    #[test]
    fn descendant_holding_stdout_times_out_with_leader_unreaped() {
        let child = Command::new("/bin/sh")
            .arg("-c")
            .arg("sleep 3 & exit 0")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .unwrap();
        assert_eq!(
            read_output(
                child,
                &NeverCancel,
                1024,
                Instant::now() + Duration::from_millis(100),
                "test_timeout",
                "test_limit",
            ),
            Err(BackendFailure::Reported("test_timeout"))
        );
    }
}
