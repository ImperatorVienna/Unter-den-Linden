//! Bounded, read-only review diff for one exact pinned Git work root.

use crate::{git, pin_external_scope};
use cap_std::fs::{Dir, OpenOptions, OpenOptionsExt, PermissionsExt as _};
use linden_tool_api::Cancellation;
use linden_tool_router::BackendFailure;
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Component, Path};
use std::time::{Duration, Instant};

const MAX_CONTROL_OUTPUT: usize = 256 * 1024;
const MAX_FILES: usize = 200;
const MAX_PATCH_BYTES: usize = 10_000_000;
const MAX_UNTRACKED_BYTES: u64 = 10_000_000;
const MAX_CONTEXT: usize = 10_000;
const MAX_REF_BYTES: usize = 256;
const OPERATION_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy)]
struct ReviewFile {
    status: &'static str,
    untracked: bool,
}

fn live(
    path: &Path,
    pinned: &Dir,
    deadline: Instant,
    cancel: &dyn Cancellation,
) -> Result<(), BackendFailure> {
    if cancel.is_cancelled() {
        return Err(BackendFailure::Cancelled);
    }
    if Instant::now() >= deadline {
        return Err(BackendFailure::Reported("git_diff_timed_out"));
    }
    if !git::same_root(path, pinned)? {
        return Err(BackendFailure::Denied);
    }
    Ok(())
}

fn raw(
    path: &Path,
    pinned: &Dir,
    args: &[&str],
    limit: usize,
    deadline: Instant,
    cancel: &dyn Cancellation,
) -> Result<(std::process::ExitStatus, Vec<u8>), BackendFailure> {
    git::run_git_raw(
        path,
        pinned,
        args,
        cancel,
        git::GitBudget {
            output_limit: limit,
            deadline,
            timeout_code: "git_diff_timed_out",
            limit_code: "git_diff_output_too_large",
        },
    )
}

fn run(
    path: &Path,
    pinned: &Dir,
    args: &[&str],
    limit: usize,
    deadline: Instant,
    cancel: &dyn Cancellation,
) -> Result<Vec<u8>, BackendFailure> {
    let (status, output) = raw(path, pinned, args, limit, deadline, cancel)?;
    if status.success() {
        Ok(output)
    } else {
        Err(BackendFailure::Reported("git_diff_unavailable"))
    }
}

fn optional_text(
    path: &Path,
    pinned: &Dir,
    args: &[&str],
    deadline: Instant,
    cancel: &dyn Cancellation,
) -> Result<Option<String>, BackendFailure> {
    let (status, output) = raw(path, pinned, args, MAX_CONTROL_OUTPUT, deadline, cancel)?;
    if !status.success() {
        return Ok(None);
    }
    let text = String::from_utf8(output)
        .map_err(|_| BackendFailure::Reported("git_diff_invalid_output"))?;
    Ok(Some(text.trim().to_owned()))
}

fn valid_oid(oid: &str) -> bool {
    matches!(oid.len(), 40 | 64) && oid.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn commit(
    path: &Path,
    pinned: &Dir,
    reference: &str,
    deadline: Instant,
    cancel: &dyn Cancellation,
) -> Result<Option<String>, BackendFailure> {
    let revision = format!("{reference}^{{commit}}");
    let oid = optional_text(
        path,
        pinned,
        &["rev-parse", "--verify", "--end-of-options", &revision],
        deadline,
        cancel,
    )?;
    match oid {
        Some(oid) if valid_oid(&oid) => Ok(Some(oid)),
        Some(_) => Err(BackendFailure::Reported("git_diff_invalid_output")),
        None => Ok(None),
    }
}

fn named_branch(
    path: &Path,
    pinned: &Dir,
    input: &str,
    deadline: Instant,
    cancel: &dyn Cancellation,
) -> Result<Option<String>, BackendFailure> {
    if input.is_empty()
        || input.len() > MAX_REF_BYTES
        || input.starts_with('-')
        || input == "HEAD"
        || input.ends_with("/HEAD")
        || input
            .chars()
            .any(|ch| ch.is_whitespace() || ch.is_control() || "~^:@{}".contains(ch))
    {
        return Ok(None);
    }
    let Some(reference) = optional_text(
        path,
        pinned,
        &[
            "rev-parse",
            "--symbolic-full-name",
            "--verify",
            "--end-of-options",
            input,
        ],
        deadline,
        cancel,
    )?
    else {
        return Ok(None);
    };
    let branch = reference.strip_prefix("refs/heads/").or_else(|| {
        reference
            .strip_prefix("refs/remotes/")?
            .split_once('/')
            .map(|(_, name)| name)
    });
    if branch.is_none_or(str::is_empty)
        || reference.ends_with("/HEAD")
        || commit(path, pinned, &reference, deadline, cancel)?.is_none()
    {
        return Ok(None);
    }
    Ok(Some(reference))
}

fn default_branch(
    path: &Path,
    pinned: &Dir,
    deadline: Instant,
    cancel: &dyn Cancellation,
) -> Result<Option<String>, BackendFailure> {
    let remotes = optional_text(path, pinned, &["remote"], deadline, cancel)?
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
        if let Some(reference) = optional_text(
            path,
            pinned,
            &["symbolic-ref", &format!("refs/remotes/{remote}/HEAD")],
            deadline,
            cancel,
        )? {
            if let Some(name) = reference.strip_prefix(&format!("refs/remotes/{remote}/")) {
                if !name.is_empty() {
                    return Ok(Some(format!("{remote}/{name}")));
                }
            }
        }
    }
    let heads = optional_text(
        path,
        pinned,
        &["for-each-ref", "--format=%(refname:short)", "refs/heads"],
        deadline,
        cancel,
    )?
    .unwrap_or_default();
    let heads = heads.lines().collect::<Vec<_>>();
    if let Some(configured) = optional_text(
        path,
        pinned,
        &["config", "init.defaultBranch"],
        deadline,
        cancel,
    )? {
        if heads.contains(&configured.as_str()) {
            return Ok(Some(configured));
        }
    }
    for name in ["main", "master"] {
        if heads.contains(&name) {
            return Ok(Some(name.to_owned()));
        }
    }
    Ok(None)
}

fn file_path(bytes: &[u8]) -> Result<String, BackendFailure> {
    let name = std::str::from_utf8(bytes)
        .map_err(|_| BackendFailure::Reported("git_diff_invalid_path"))?;
    let path = Path::new(name);
    if name.is_empty()
        || name.contains('\\')
        || path.is_absolute()
        || path
            .components()
            .any(|part| !matches!(part, Component::Normal(_)))
        || name.split('/').any(|part| part == ".git")
    {
        return Err(BackendFailure::Reported("git_diff_invalid_path"));
    }
    Ok(name.to_owned())
}

fn status(code: &[u8]) -> &'static str {
    if code == b"??" || (code.contains(&b'A') && !code.contains(&b'D')) {
        "added"
    } else if code.contains(&b'D') && !code.contains(&b'A') {
        "deleted"
    } else {
        "modified"
    }
}

fn diff_args(kind: &str, reference: &str, target: Option<&str>) -> Vec<String> {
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
    args.extend(["--".into(), ".".into()]);
    args
}

fn args_refs(args: &[String]) -> Vec<&str> {
    args.iter().map(String::as_str).collect()
}

fn review_names(
    path: &Path,
    pinned: &Dir,
    reference: &str,
    target: Option<&str>,
    deadline: Instant,
    cancel: &dyn Cancellation,
) -> Result<BTreeMap<String, ReviewFile>, BackendFailure> {
    let args = diff_args("--name-status", reference, target);
    let output = run(
        path,
        pinned,
        &args_refs(&args),
        MAX_CONTROL_OUTPUT,
        deadline,
        cancel,
    )?;
    if !output.is_empty() && output.last() != Some(&0) {
        return Err(BackendFailure::Reported("git_diff_invalid_output"));
    }
    let mut fields = output
        .split(|byte| *byte == 0)
        .filter(|field| !field.is_empty());
    let mut files = BTreeMap::new();
    while let Some(code) = fields.next() {
        let name = fields
            .next()
            .ok_or(BackendFailure::Reported("git_diff_invalid_output"))?;
        let file = file_path(name)?;
        if files
            .insert(
                file,
                ReviewFile {
                    status: status(code),
                    untracked: false,
                },
            )
            .is_some()
        {
            return Err(BackendFailure::Reported("git_diff_invalid_output"));
        }
        if files.len() > MAX_FILES {
            return Err(BackendFailure::Reported("git_diff_too_many_files"));
        }
    }
    Ok(files)
}

fn review_worktree(
    path: &Path,
    pinned: &Dir,
    files: &mut BTreeMap<String, ReviewFile>,
    only_untracked: bool,
    deadline: Instant,
    cancel: &dyn Cancellation,
) -> Result<(), BackendFailure> {
    let output = run(
        path,
        pinned,
        &[
            "status",
            "--porcelain=v1",
            "--untracked-files=all",
            "--no-renames",
            "-z",
            "--",
            ".",
        ],
        MAX_CONTROL_OUTPUT,
        deadline,
        cancel,
    )?;
    if !output.is_empty() && output.last() != Some(&0) {
        return Err(BackendFailure::Reported("git_diff_invalid_output"));
    }
    for field in output
        .split(|byte| *byte == 0)
        .filter(|field| !field.is_empty())
    {
        if field.len() < 4 || field[2] != b' ' {
            return Err(BackendFailure::Reported("git_diff_invalid_output"));
        }
        let code = &field[..2];
        if only_untracked && code != b"??" {
            continue;
        }
        let file = file_path(&field[3..])?;
        files.entry(file).or_insert(ReviewFile {
            status: status(code),
            untracked: true,
        });
        if files.len() > MAX_FILES {
            return Err(BackendFailure::Reported("git_diff_too_many_files"));
        }
    }
    Ok(())
}

fn review_stats(
    path: &Path,
    pinned: &Dir,
    reference: &str,
    target: Option<&str>,
    deadline: Instant,
    cancel: &dyn Cancellation,
) -> Result<BTreeMap<String, (u64, u64)>, BackendFailure> {
    let args = diff_args("--numstat", reference, target);
    let output = run(
        path,
        pinned,
        &args_refs(&args),
        MAX_CONTROL_OUTPUT,
        deadline,
        cancel,
    )?;
    if !output.is_empty() && output.last() != Some(&0) {
        return Err(BackendFailure::Reported("git_diff_invalid_output"));
    }
    let mut stats = BTreeMap::new();
    for field in output
        .split(|byte| *byte == 0)
        .filter(|field| !field.is_empty())
    {
        let mut columns = field.splitn(3, |byte| *byte == b'\t');
        let (Some(add), Some(del), Some(name)) = (columns.next(), columns.next(), columns.next())
        else {
            return Err(BackendFailure::Reported("git_diff_invalid_output"));
        };
        let file = file_path(name)?;
        let parse = |count: &[u8]| -> Result<u64, BackendFailure> {
            if count == b"-" {
                return Ok(0);
            }
            std::str::from_utf8(count)
                .ok()
                .and_then(|value| value.parse().ok())
                .ok_or(BackendFailure::Reported("git_diff_invalid_output"))
        };
        if stats.insert(file, (parse(add)?, parse(del)?)).is_some() {
            return Err(BackendFailure::Reported("git_diff_invalid_output"));
        }
    }
    Ok(stats)
}

fn open_untracked(root: &Dir, name: &str) -> Result<cap_std::fs::File, BackendFailure> {
    let path = Path::new(name);
    let mut current = root.try_clone().map_err(|_| BackendFailure::Denied)?;
    let mut parts = path.components().peekable();
    while let Some(Component::Normal(part)) = parts.next() {
        let mut options = OpenOptions::new();
        options.read(true);
        if parts.peek().is_some() {
            options.custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW);
            let next = current
                .open_with(part, &options)
                .map_err(|_| BackendFailure::Denied)?;
            current = Dir::from_std_file(next.into_std());
        } else {
            options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
            let file = current
                .open_with(part, &options)
                .map_err(|_| BackendFailure::Denied)?;
            let metadata = file.metadata().map_err(|_| BackendFailure::Failed)?;
            if !metadata.is_file() || metadata.len() > MAX_UNTRACKED_BYTES {
                return Err(BackendFailure::Reported("git_diff_untracked_unavailable"));
            }
            return Ok(file);
        }
    }
    Err(BackendFailure::Reported("git_diff_invalid_path"))
}

fn copy_untracked(
    path: &Path,
    pinned: &Dir,
    name: &str,
    deadline: Instant,
    cancel: &dyn Cancellation,
) -> Result<tempfile::TempDir, BackendFailure> {
    live(path, pinned, deadline, cancel)?;
    let mut source = open_untracked(pinned, name)?;
    let metadata = source.metadata().map_err(|_| BackendFailure::Failed)?;
    let snapshot = tempfile::Builder::new()
        .prefix("linden-review-")
        .tempdir()
        .map_err(|_| BackendFailure::Failed)?;
    let mut destination = std::fs::File::create_new(snapshot.path().join("snapshot"))
        .map_err(|_| BackendFailure::Failed)?;
    let mut copied = 0_u64;
    let mut buffer = [0_u8; 16 * 1024];
    loop {
        live(path, pinned, deadline, cancel)?;
        let count = source
            .read(&mut buffer)
            .map_err(|_| BackendFailure::Failed)?;
        if count == 0 {
            break;
        }
        copied = copied
            .checked_add(count as u64)
            .ok_or(BackendFailure::Reported("git_diff_untracked_unavailable"))?;
        if copied > MAX_UNTRACKED_BYTES {
            return Err(BackendFailure::Reported("git_diff_untracked_unavailable"));
        }
        destination
            .write_all(&buffer[..count])
            .map_err(|_| BackendFailure::Failed)?;
    }
    destination
        .set_permissions(std::fs::Permissions::from_mode(
            metadata.permissions().mode() & 0o777,
        ))
        .map_err(|_| BackendFailure::Failed)?;
    destination.sync_all().map_err(|_| BackendFailure::Failed)?;
    live(path, pinned, deadline, cancel)?;
    Ok(snapshot)
}

fn verify_tracked_path(root: &Dir, name: &str, deleted: bool) -> Result<(), BackendFailure> {
    let mut current = root.try_clone().map_err(|_| BackendFailure::Denied)?;
    let mut parts = Path::new(name).components().peekable();
    while let Some(Component::Normal(part)) = parts.next() {
        if parts.peek().is_some() {
            let mut options = OpenOptions::new();
            options.read(true);
            options.custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW);
            match current.open_with(part, &options) {
                Ok(next) => current = Dir::from_std_file(next.into_std()),
                Err(error) if deleted && error.kind() == std::io::ErrorKind::NotFound => {
                    return Ok(());
                }
                Err(_) => return Err(BackendFailure::Denied),
            }
        } else {
            match current.symlink_metadata(part) {
                Ok(metadata) if metadata.file_type().is_symlink() => {
                    return Err(BackendFailure::Denied);
                }
                Ok(metadata) if metadata.is_file() || metadata.is_dir() => return Ok(()),
                Err(error) if deleted && error.kind() == std::io::ErrorKind::NotFound => {
                    return Ok(());
                }
                _ => return Err(BackendFailure::Denied),
            }
        }
    }
    Err(BackendFailure::Reported("git_diff_invalid_path"))
}

fn patch_mentions_symlink(patch: &str) -> bool {
    patch.lines().any(|line| {
        matches!(
            line,
            "new file mode 120000"
                | "deleted file mode 120000"
                | "old mode 120000"
                | "new mode 120000"
        ) || line.starts_with("index ") && line.ends_with(" 120000")
    })
}

fn patch_path(file: &str, side: char) -> String {
    let value = format!("{side}/{file}");
    if !value.chars().any(|ch| {
        matches!(
            ch,
            '\\' | '"' | '\n' | '\r' | '\t' | '\x00'..='\x1f' | '\x7f'
        )
    }) {
        return value;
    }
    let mut quoted = String::from("\"");
    for ch in value.chars() {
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

fn rename_untracked_patch(patch: String, file: &str) -> Result<String, BackendFailure> {
    if patch.is_empty() {
        return Ok(patch);
    }
    if !patch.starts_with("diff --git a/snapshot b/snapshot\n") {
        return Err(BackendFailure::Reported("git_diff_invalid_output"));
    }
    let before = patch_path(file, 'a');
    let after = patch_path(file, 'b');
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

fn no_index(
    temp: &tempfile::TempDir,
    kind: &str,
    context: usize,
    deadline: Instant,
    cancel: &dyn Cancellation,
) -> Result<Vec<u8>, BackendFailure> {
    let pinned = pin_external_scope(temp.path())?;
    let unified = format!("--unified={context}");
    let mut args = vec![
        "diff",
        "--no-index",
        "--no-ext-diff",
        "--no-textconv",
        "--no-renames",
        kind,
    ];
    if kind == "--patch" {
        args.push(&unified);
    }
    args.extend(["--", "/dev/null", "snapshot"]);
    let limit = if kind == "--patch" {
        MAX_PATCH_BYTES
    } else {
        MAX_CONTROL_OUTPUT
    };
    let (status, output) = raw(temp.path(), &pinned, &args, limit, deadline, cancel)?;
    if status.success() || status.code() == Some(1) {
        Ok(output)
    } else {
        Err(BackendFailure::Reported("git_diff_unavailable"))
    }
}

fn untracked_info(
    path: &Path,
    pinned: &Dir,
    name: &str,
    context: usize,
    deadline: Instant,
    cancel: &dyn Cancellation,
) -> Result<(u64, u64, String), BackendFailure> {
    let temp = copy_untracked(path, pinned, name, deadline, cancel)?;
    let output = no_index(&temp, "--numstat", context, deadline, cancel)?;
    let mut columns = output.splitn(3, |byte| *byte == b'\t');
    let (Some(add), Some(del)) = (columns.next(), columns.next()) else {
        return Err(BackendFailure::Reported("git_diff_invalid_output"));
    };
    let parse = |count: &[u8]| -> Result<u64, BackendFailure> {
        if count == b"-" {
            return Ok(0);
        }
        std::str::from_utf8(count)
            .ok()
            .and_then(|value| value.parse().ok())
            .ok_or(BackendFailure::Reported("git_diff_invalid_output"))
    };
    let patch = String::from_utf8(no_index(&temp, "--patch", context, deadline, cancel)?)
        .map_err(|_| BackendFailure::Reported("git_diff_invalid_output"))?;
    live(path, pinned, deadline, cancel)?;
    Ok((
        parse(add)?,
        parse(del)?,
        rename_untracked_patch(patch, name)?,
    ))
}

struct DiffSession<'a> {
    path: &'a Path,
    pinned: &'a Dir,
    deadline: Instant,
    cancel: &'a dyn Cancellation,
}

fn tracked_patch(
    session: &DiffSession<'_>,
    reference: &str,
    target: Option<&str>,
    name: &str,
    context: usize,
) -> Result<String, BackendFailure> {
    let unified = format!("--unified={context}");
    let mut args = vec![
        "diff",
        "--patch",
        "--no-ext-diff",
        "--no-textconv",
        "--no-renames",
        &unified,
        reference,
    ];
    if let Some(target) = target {
        args.push(target);
    }
    args.extend(["--", name]);
    String::from_utf8(run(
        session.path,
        session.pinned,
        &args,
        MAX_PATCH_BYTES,
        session.deadline,
        session.cancel,
    )?)
    .map_err(|_| BackendFailure::Reported("git_diff_invalid_output"))
}

pub(super) fn diff(
    path: &Path,
    pinned: &Dir,
    input: &Map<String, Value>,
    cancel: &dyn Cancellation,
) -> Result<Value, BackendFailure> {
    if input
        .keys()
        .any(|key| !matches!(key.as_str(), "path" | "mode" | "base" | "context"))
        || input
            .get("path")
            .and_then(Value::as_str)
            .is_none_or(str::is_empty)
    {
        return Err(BackendFailure::InvalidInput);
    }
    let mode = input
        .get("mode")
        .and_then(Value::as_str)
        .ok_or(BackendFailure::InvalidInput)?;
    if !matches!(mode, "working" | "branch" | "committed") {
        return Err(BackendFailure::InvalidInput);
    }
    let base = input
        .get("base")
        .map(|value| value.as_str().ok_or(BackendFailure::InvalidInput))
        .transpose()?;
    if mode == "working" && base.is_some() {
        return Err(BackendFailure::InvalidInput);
    }
    let context = input
        .get("context")
        .map(|value| value.as_u64().ok_or(BackendFailure::InvalidInput))
        .transpose()?
        .map(|value| usize::try_from(value).map_err(|_| BackendFailure::InvalidInput))
        .transpose()?
        .unwrap_or(3);
    if context > MAX_CONTEXT {
        return Err(BackendFailure::InvalidInput);
    }
    let deadline = Instant::now() + OPERATION_TIMEOUT;
    // A linked worktree's .git file may point outside the approved mount.
    // The first slice accepts only a Git directory inside the pinned root.
    if !pinned
        .symlink_metadata(".git")
        .is_ok_and(|metadata| metadata.is_dir())
    {
        return Err(BackendFailure::Denied);
    }
    let session = DiffSession {
        path,
        pinned,
        deadline,
        cancel,
    };
    live(path, pinned, deadline, cancel)?;
    let top = run(
        path,
        pinned,
        &["rev-parse", "--show-toplevel"],
        MAX_CONTROL_OUTPUT,
        deadline,
        cancel,
    )?;
    let mut expected = path.as_os_str().as_encoded_bytes().to_vec();
    expected.push(b'\n');
    if top != expected {
        return Err(BackendFailure::Denied);
    }
    let head = commit(path, pinned, "HEAD", deadline, cancel)?;
    let (reference, target) = if mode == "working" {
        (head.clone(), None)
    } else if head.is_none() {
        if mode == "committed" {
            return Ok(json!({"files":[]}));
        }
        (None, None)
    } else {
        let branch = match base {
            Some(base) => base.to_owned(),
            None => default_branch(path, pinned, deadline, cancel)?
                .ok_or(BackendFailure::Reported("git_diff_base_unavailable"))?,
        };
        let reference = named_branch(path, pinned, &branch, deadline, cancel)?
            .ok_or(BackendFailure::InvalidInput)?;
        let base_oid = commit(path, pinned, &reference, deadline, cancel)?
            .ok_or(BackendFailure::InvalidInput)?;
        let head_oid = head.as_ref().expect("HEAD exists");
        let ancestor = String::from_utf8(run(
            path,
            pinned,
            &["merge-base", &base_oid, head_oid],
            MAX_CONTROL_OUTPUT,
            deadline,
            cancel,
        )?)
        .map_err(|_| BackendFailure::Reported("git_diff_invalid_output"))?
        .trim()
        .to_owned();
        if !valid_oid(&ancestor) {
            return Err(BackendFailure::Reported("git_diff_invalid_output"));
        }
        (
            Some(ancestor),
            (mode == "committed").then(|| head_oid.clone()),
        )
    };
    let mut files = if let Some(reference) = reference.as_deref() {
        review_names(path, pinned, reference, target.as_deref(), deadline, cancel)?
    } else {
        BTreeMap::new()
    };
    if target.is_none() {
        review_worktree(
            path,
            pinned,
            &mut files,
            reference.is_some(),
            deadline,
            cancel,
        )?;
    }
    if target.is_none() {
        for (name, entry) in &files {
            if !entry.untracked {
                verify_tracked_path(pinned, name, entry.status == "deleted")?;
            }
        }
    }
    let stats = if let Some(reference) = reference.as_deref() {
        review_stats(path, pinned, reference, target.as_deref(), deadline, cancel)?
    } else {
        BTreeMap::new()
    };
    let mut result = Vec::with_capacity(files.len());
    let mut total = 0_usize;
    for (name, entry) in files {
        live(path, pinned, deadline, cancel)?;
        let (additions, deletions, patch) = if entry.untracked {
            untracked_info(path, pinned, &name, context, deadline, cancel)?
        } else {
            let reference = reference
                .as_deref()
                .ok_or(BackendFailure::Reported("git_diff_unavailable"))?;
            if target.is_none() {
                verify_tracked_path(pinned, &name, entry.status == "deleted")?;
            }
            let patch = tracked_patch(&session, reference, target.as_deref(), &name, context)?;
            if target.is_none() {
                verify_tracked_path(pinned, &name, entry.status == "deleted")?;
                if patch_mentions_symlink(&patch) {
                    return Err(BackendFailure::Denied);
                }
            }
            let (additions, deletions) = stats.get(&name).copied().unwrap_or((0, 0));
            (additions, deletions, patch)
        };
        total = total.saturating_add(patch.len());
        if total > MAX_PATCH_BYTES {
            return Err(BackendFailure::Reported("git_diff_output_too_large"));
        }
        result.push(json!({
            "file":name,
            "patch":patch,
            "additions":additions,
            "deletions":deletions,
            "status":entry.status,
        }));
    }
    live(path, pinned, deadline, cancel)?;
    Ok(json!({"files":result}))
}
