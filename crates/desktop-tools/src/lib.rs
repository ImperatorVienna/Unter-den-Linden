//! Desktop-only, workspace-scoped local file tools.
//!
//! ToolRouter authorizes paths and approvals first. DesktopTools independently
//! pins every granted workspace with a capability directory handle. A path
//! swapped to an external symlink after router validation cannot escape that
//! handle. A separately approved external directory gets a one-call pinned
//! handle; ordinary calls with no workspace roots remain denied.

mod document;
/// Background shell commands: registry, output log and host observer.
pub mod jobs;
/// Bounded Linux shell backend. The desktop model route registers it only
/// through a separate, lease-bound adapter with exact per-command approval;
/// generic file-tool registration never grants command execution.
pub mod shell;

use cap_std::ambient_authority;
#[cfg(unix)]
use cap_std::fs::OpenOptionsExt;
use cap_std::fs::{Dir, File, OpenOptions, Permissions};
use glob::{MatchOptions, Pattern};
use linden_feature_document::DocumentTasks;
use linden_protocol::ToolDefinition as ModelToolDefinition;
use linden_tool_api::Cancellation;
use linden_tool_router::{
    BackendFailure, LocalBackend, RegistrationError, ToolRouter, WorkspaceAccess,
};
use regex::RegexBuilder;
use same_file::Handle;
use serde_json::{json, Map, Value};
use std::io::{self, Read, Write};
use std::path::{Component, Path, PathBuf};

pub const MAX_FILE_BYTES: usize = 1024 * 1024;
pub const MAX_WALK_ENTRIES: usize = 10_000;
pub const MAX_WALK_DEPTH: usize = 32;
pub const MAX_SEARCH_RESULTS: usize = 200;
const MAX_PATTERN_BYTES: usize = 4096;
const MAX_GLOB_PATTERN_BYTES: usize = 512;
const MAX_RESULT_LINE_CHARS: usize = 2000;

struct WorkspaceRoot {
    path: PathBuf,
    dir: Dir,
}

#[derive(Default)]
pub struct DesktopTools {
    roots: Vec<WorkspaceRoot>,
    documents: DocumentTasks,
}

impl DesktopTools {
    /// Pin directories granted to this session. The host must pass the same
    /// grants to ToolRouter::set_workspace_roots before invoking any tool.
    pub fn from_workspace_roots(roots: impl IntoIterator<Item = PathBuf>) -> io::Result<Self> {
        let mut pinned = Vec::new();
        for root in roots {
            let canonical = root.canonicalize()?;
            let dir = Dir::open_ambient_dir(&canonical, ambient_authority())?;
            if !dir.dir_metadata()?.is_dir() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "workspace root is not a directory",
                ));
            }
            // Bind the ambient canonical name to the handle that will actually
            // be used. A rename between canonicalize and open fails closed.
            let opened = Handle::from_file(dir.try_clone()?.into_std_file())?;
            let current = Handle::from_path(&canonical)?;
            if opened != current {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "workspace directory changed while opening",
                ));
            }
            if !pinned
                .iter()
                .any(|entry: &WorkspaceRoot| entry.path == canonical)
            {
                pinned.push(WorkspaceRoot {
                    path: canonical,
                    dir,
                });
            }
        }
        Ok(Self {
            roots: pinned,
            documents: DocumentTasks::new(),
        })
    }

    fn root_for_path<'a, 'b>(
        &'a self,
        authorized_path: &'b Path,
    ) -> Result<(&'a Dir, &'b Path), BackendFailure> {
        self.roots
            .iter()
            .filter_map(|root| {
                authorized_path
                    .strip_prefix(&root.path)
                    .ok()
                    .map(|relative| (&root.dir, relative, root.path.components().count()))
            })
            .max_by_key(|(_, _, depth)| *depth)
            .map(|(dir, relative, _)| (dir, nonempty_path(relative)))
            .ok_or(BackendFailure::Denied)
    }

    fn invoke_under(
        &self,
        root: &Dir,
        tool_id: &str,
        input: &Map<String, Value>,
        path: &Path,
        relative: &Path,
        cancel: &dyn Cancellation,
    ) -> Result<Value, BackendFailure> {
        if relative.components().any(|component| {
            matches!(
                component,
                Component::ParentDir | Component::RootDir | Component::Prefix(_)
            )
        }) {
            return Err(BackendFailure::Denied);
        }
        match tool_id {
            "read" => read(root, relative, path, cancel),
            "linden_document_read" => {
                document::read_document(root, relative, path, &self.documents, cancel)
            }
            document::CREATE => document::create_document(root, relative, path, input, cancel),
            document::EDIT => document::edit_document(root, relative, path, input, cancel),
            document::CONVERT => document::convert_document(root, relative, path, cancel),
            "write" => write(root, relative, path, input, cancel),
            "edit" => edit(root, relative, path, input, cancel),
            "glob" => glob_files(root, relative, input, cancel),
            "grep" => grep_files(root, relative, input, cancel),
            _ => Err(BackendFailure::Denied),
        }
    }
}

/// Every file tool this backend serves, for hosts that route by tool ID.
pub const FILE_TOOLS: [&str; 9] = [
    "read",
    "linden_document_read",
    document::CREATE,
    document::EDIT,
    document::CONVERT,
    "write",
    "edit",
    "glob",
    "grep",
];

pub fn is_file_tool(tool_id: &str) -> bool {
    FILE_TOOLS.contains(&tool_id)
}

/// Register all desktop file tools. The caller must set matching
/// user-approved workspace roots on both this backend and ToolRouter.
pub fn register_tools<L, M, P>(router: &mut ToolRouter<L, M, P>) -> Result<(), RegistrationError> {
    router.register_local(
        "linden_document_read",
        "linden_document_read",
        "read",
        WorkspaceAccess::ExistingPathTwoStage {
            argument: "path".into(),
        },
    )?;
    // Office documents: creating and converting write a new file, editing
    // changes an existing one; the same actions as `write` and `edit`.
    for (name, action, access) in [
        (
            document::CREATE,
            "write",
            WorkspaceAccess::CreatablePath {
                argument: "path".into(),
            },
        ),
        (
            document::EDIT,
            "edit",
            WorkspaceAccess::ExistingPath {
                argument: "path".into(),
            },
        ),
        (
            document::CONVERT,
            "write",
            WorkspaceAccess::ExistingPath {
                argument: "path".into(),
            },
        ),
    ] {
        router.register_local(name, name, action, access)?;
    }
    for (name, action, create) in [
        ("read", "read", false),
        ("write", "write", true),
        ("edit", "edit", false),
        ("glob", "read", false),
        ("grep", "read", false),
    ] {
        let access = if create {
            WorkspaceAccess::CreatablePath {
                argument: "path".into(),
            }
        } else {
            WorkspaceAccess::ExistingPath {
                argument: "path".into(),
            }
        };
        router.register_local(name, name, action, access)?;
    }
    Ok(())
}

/// Model tool declarations. The host may choose which tools to expose, but
/// must register the same names in ToolRouter.
pub fn model_tool_definitions() -> Vec<ModelToolDefinition> {
    vec![
        tool(
            "read",
            "Read a UTF-8 text file (at most 1 MiB) in an approved folder. For PDF and Office files use linden_document_read.",
            json!({"type":"object","properties":{"path":{"type":"string"}},"required":["path"],"additionalProperties":false}),
        ),
        tool(
            "linden_document_read",
            "Read a PDF, Word, Excel, PowerPoint or text file (under 50 MB) in an approved folder as text. PDFs give their text layer only. Excel sheets are tables with column letters and row numbers; formula cells show the cached value and formula, like `400 (=SUM(A1:B1)*2)`.",
            json!({"type":"object","properties":{"path":{"type":"string"}},"required":["path"],"additionalProperties":false}),
        ),
        document::create_definition(),
        document::edit_definition(),
        document::convert_definition(),
        tool(
            "write",
            "Create or overwrite a UTF-8 file (at most 1 MiB) in an approved folder. The parent directory must exist.",
            json!({"type":"object","properties":{"path":{"type":"string"},"content":{"type":"string"}},"required":["path","content"],"additionalProperties":false}),
        ),
        tool(
            "edit",
            "Replace old_string with new_string in a UTF-8 file (at most 1 MiB) in an approved folder. old_string must match exactly and occur once, unless replace_all is true; otherwise nothing changes. Returns the replacement count.",
            json!({"type":"object","properties":{"path":{"type":"string"},"old_string":{"type":"string"},"new_string":{"type":"string"},"replace_all":{"type":"boolean"}},"required":["path","old_string","new_string"],"additionalProperties":false}),
        ),
        tool(
            "glob",
            "List files under an approved directory whose relative path matches a glob (case-sensitive; ** spans directories). Returns up to 200 sorted paths; truncated means more matched or the scan stopped at 10000 entries or 32 levels.",
            json!({"type":"object","properties":{"path":{"type":"string"},"pattern":{"type":"string"}},"required":["path","pattern"],"additionalProperties":false}),
        ),
        tool(
            "grep",
            "Search UTF-8 files under an approved directory, or one file, with a Rust regex (prefix (?i) to ignore case). Returns up to 200 matches with path, line number and line; truncated means there were more. Files over 1 MiB are skipped.",
            json!({"type":"object","properties":{"path":{"type":"string"},"pattern":{"type":"string"}},"required":["path","pattern"],"additionalProperties":false}),
        ),
    ]
}

fn tool(name: &str, description: &str, input_schema: Value) -> ModelToolDefinition {
    ModelToolDefinition {
        name: name.into(),
        description: description.into(),
        input_schema,
    }
}

impl LocalBackend for DesktopTools {
    fn requires_attempt_guard(&self, tool_id: &str) -> bool {
        matches!(
            tool_id,
            "write" | "edit" | document::CREATE | document::EDIT | document::CONVERT
        )
    }

    fn invoke_external(
        &mut self,
        tool_id: &str,
        input: &Map<String, Value>,
        authorized_path: &Path,
        scope_dir: &Path,
        cancel: &dyn Cancellation,
    ) -> Result<Value, BackendFailure> {
        if cancel.is_cancelled() {
            return Err(BackendFailure::Cancelled);
        }
        // The router supplies a canonical directory, never the model's path.
        // Reject a changed or non-normalized scope before opening an ambient
        // directory handle for this one invocation.
        if !scope_dir.is_absolute()
            || scope_dir
                .canonicalize()
                .map_err(|_| BackendFailure::Denied)?
                .as_os_str()
                != scope_dir.as_os_str()
        {
            return Err(BackendFailure::Denied);
        }
        let relative = authorized_path
            .strip_prefix(scope_dir)
            .map(nonempty_path)
            .map_err(|_| BackendFailure::Denied)?;
        let dir = pin_external_scope(scope_dir)?;
        if !dir
            .dir_metadata()
            .map_err(|_| BackendFailure::Failed)?
            .is_dir()
        {
            return Err(BackendFailure::Denied);
        }
        let opened = Handle::from_file(
            dir.try_clone()
                .map_err(|_| BackendFailure::Failed)?
                .into_std_file(),
        )
        .map_err(|_| BackendFailure::Failed)?;
        let current = Handle::from_path(scope_dir).map_err(|_| BackendFailure::Denied)?;
        if opened != current {
            return Err(BackendFailure::Denied);
        }
        self.invoke_under(&dir, tool_id, input, authorized_path, relative, cancel)
    }

    fn invoke(
        &mut self,
        tool_id: &str,
        input: &Map<String, Value>,
        authorized_path: Option<&Path>,
        cancel: &dyn Cancellation,
    ) -> Result<Value, BackendFailure> {
        if cancel.is_cancelled() {
            return Err(BackendFailure::Cancelled);
        }
        let path = authorized_path.ok_or(BackendFailure::Denied)?;
        // Git model tools remain disabled until worktree reads cannot execute
        // repository-configured filters or other subprocesses.
        let (root, relative) = self.root_for_path(path)?;
        self.invoke_under(root, tool_id, input, path, relative, cancel)
    }
}

/// Pin a canonical external scope for one approved invocation. On Unix,
/// walk its components with O_NOFOLLOW so a symlink swapped into any parent
/// after router validation cannot redirect the handle outside the scope.
#[cfg(unix)]
fn pin_external_scope(scope_dir: &Path) -> Result<Dir, BackendFailure> {
    let mut dir =
        Dir::open_ambient_dir("/", ambient_authority()).map_err(|_| BackendFailure::Denied)?;
    for component in scope_dir.components() {
        let Component::Normal(name) = component else {
            if component == Component::RootDir {
                continue;
            }
            return Err(BackendFailure::Denied);
        };
        let mut options = OpenOptions::new();
        options.read(true);
        options.custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW);
        let next = dir
            .open_with(Path::new(name), &options)
            .map_err(|_| BackendFailure::Denied)?;
        dir = Dir::from_std_file(next.into_std());
    }
    Ok(dir)
}

#[cfg(not(unix))]
fn pin_external_scope(scope_dir: &Path) -> Result<Dir, BackendFailure> {
    Dir::open_ambient_dir(scope_dir, ambient_authority()).map_err(|_| BackendFailure::Denied)
}

fn nonempty_path(path: &Path) -> &Path {
    if path.as_os_str().is_empty() {
        Path::new(".")
    } else {
        path
    }
}

fn string_arg<'a>(input: &'a Map<String, Value>, key: &str) -> Result<&'a str, BackendFailure> {
    input
        .get(key)
        .and_then(Value::as_str)
        .ok_or(BackendFailure::InvalidInput)
}

fn open_regular(root: &Dir, relative: &Path) -> Result<File, BackendFailure> {
    let metadata = root
        .symlink_metadata(relative)
        .map_err(|_| BackendFailure::Failed)?;
    if !metadata.file_type().is_file() {
        return Err(BackendFailure::Denied);
    }
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    let file = root
        .open_with(relative, &options)
        .map_err(|_| BackendFailure::Denied)?;
    if !file
        .metadata()
        .map_err(|_| BackendFailure::Failed)?
        .is_file()
    {
        return Err(BackendFailure::Denied);
    }
    Ok(file)
}

fn read_limited(
    root: &Dir,
    relative: &Path,
    cancel: &dyn Cancellation,
) -> Result<String, BackendFailure> {
    let mut file = open_regular(root, relative)?;
    let mut bytes = Vec::new();
    let mut chunk = [0_u8; 8192];
    loop {
        if cancel.is_cancelled() {
            return Err(BackendFailure::Cancelled);
        }
        let size = file.read(&mut chunk).map_err(|_| BackendFailure::Failed)?;
        if size == 0 {
            break;
        }
        if bytes.len() + size > MAX_FILE_BYTES {
            return Err(BackendFailure::InvalidInput);
        }
        bytes.extend_from_slice(&chunk[..size]);
    }
    String::from_utf8(bytes).map_err(|_| BackendFailure::InvalidInput)
}

fn read(
    root: &Dir,
    relative: &Path,
    display_path: &Path,
    cancel: &dyn Cancellation,
) -> Result<Value, BackendFailure> {
    let content = read_limited(root, relative, cancel)?;
    Ok(json!({
        "path":display_path.to_string_lossy(),
        "content":content,
        "bytes":content.len()
    }))
}

fn target_permissions(parent: &Dir, name: &Path) -> Result<Option<Permissions>, BackendFailure> {
    match parent.symlink_metadata(name) {
        Ok(metadata) if metadata.file_type().is_file() => Ok(Some(metadata.permissions())),
        Ok(_) => Err(BackendFailure::Denied),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(BackendFailure::Failed),
    }
}

struct TempGuard<'a> {
    parent: &'a Dir,
    name: String,
    committed: bool,
}
impl Drop for TempGuard<'_> {
    fn drop(&mut self) {
        if !self.committed {
            let _ = self.parent.remove_file(&self.name);
        }
    }
}

fn atomic_write(
    root: &Dir,
    relative: &Path,
    content: &str,
    cancel: &dyn Cancellation,
) -> Result<(), BackendFailure> {
    if content.len() > MAX_FILE_BYTES {
        return Err(BackendFailure::InvalidInput);
    }
    atomic_write_bytes(
        root,
        relative,
        content.as_bytes(),
        Target::CreateOrReplace,
        cancel,
    )
}

/// Whether an atomic write may replace an existing file.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Target {
    CreateOrReplace,
    /// Refuse when the name already exists (checked again just before the
    /// rename).
    CreateOnly,
}

const TARGET_EXISTS: &str = "A file with this name already exists. Choose another name.";

/// Write through a temporary file in the same pinned directory, then rename it
/// over the name, keeping an existing file's permissions.
pub(crate) fn atomic_write_bytes(
    root: &Dir,
    relative: &Path,
    content: &[u8],
    target: Target,
    cancel: &dyn Cancellation,
) -> Result<(), BackendFailure> {
    let name = relative.file_name().ok_or(BackendFailure::InvalidInput)?;
    let parent_path = nonempty_path(relative.parent().ok_or(BackendFailure::InvalidInput)?);
    let parent = root
        .open_dir(parent_path)
        .map_err(|_| BackendFailure::Denied)?;
    let permissions = target_permissions(&parent, Path::new(name))?;
    if target == Target::CreateOnly && permissions.is_some() {
        return Err(BackendFailure::Reported(TARGET_EXISTS));
    }
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    options.mode(0o600);
    let (temporary_name, mut temporary) = (0..16)
        .find_map(|_| {
            let name = format!(".linden-write-{:016x}.tmp", fastrand::u64(..));
            match parent.open_with(&name, &options) {
                Ok(file) => Some(Ok((name, file))),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => None,
                Err(_) => Some(Err(BackendFailure::Failed)),
            }
        })
        .unwrap_or(Err(BackendFailure::Failed))?;
    let mut guard = TempGuard {
        parent: &parent,
        name: temporary_name,
        committed: false,
    };
    temporary
        .write_all(content)
        .map_err(|_| BackendFailure::Failed)?;
    if let Some(permissions) = permissions {
        temporary
            .set_permissions(permissions)
            .map_err(|_| BackendFailure::Failed)?;
    }
    temporary.sync_all().map_err(|_| BackendFailure::Failed)?;
    drop(temporary);
    if cancel.is_cancelled() {
        return Err(BackendFailure::Cancelled);
    }
    // Rename replaces the last path component rather than following a
    // final symlink. Parent is a pinned capability directory handle.
    if target_permissions(&parent, Path::new(name))?.is_some() && target == Target::CreateOnly {
        return Err(BackendFailure::Reported(TARGET_EXISTS));
    }
    parent
        .rename(&guard.name, &parent, Path::new(name))
        .map_err(|_| BackendFailure::Failed)?;
    guard.committed = true;
    Ok(())
}

fn write(
    root: &Dir,
    relative: &Path,
    display_path: &Path,
    input: &Map<String, Value>,
    cancel: &dyn Cancellation,
) -> Result<Value, BackendFailure> {
    let content = string_arg(input, "content")?;
    atomic_write(root, relative, content, cancel)?;
    Ok(json!({"path":display_path.to_string_lossy(),"bytes":content.len()}))
}

fn edit(
    root: &Dir,
    relative: &Path,
    display_path: &Path,
    input: &Map<String, Value>,
    cancel: &dyn Cancellation,
) -> Result<Value, BackendFailure> {
    let old = string_arg(input, "old_string")?;
    let new = string_arg(input, "new_string")?;
    if old.is_empty() {
        return Err(BackendFailure::InvalidInput);
    }
    let content = read_limited(root, relative, cancel)?;
    let count = content.matches(old).count();
    if count == 0 || (count != 1 && input.get("replace_all") != Some(&Value::Bool(true))) {
        return Err(BackendFailure::InvalidInput);
    }
    let replacement = content.replace(old, new);
    atomic_write(root, relative, &replacement, cancel)?;
    Ok(json!({
        "path":display_path.to_string_lossy(),
        "replacements":count,
        "bytes":replacement.len()
    }))
}

fn relative_name<'a>(start: &'a Path, path: &'a Path) -> Result<&'a Path, BackendFailure> {
    if start == path {
        path.file_name()
            .map(Path::new)
            .ok_or(BackendFailure::InvalidInput)
    } else {
        path.strip_prefix(start).map_err(|_| BackendFailure::Denied)
    }
}

fn search_entries(
    root: &Dir,
    path: &Path,
    cancel: &dyn Cancellation,
) -> Result<(Vec<PathBuf>, bool), BackendFailure> {
    let metadata = root
        .symlink_metadata(path)
        .map_err(|_| BackendFailure::Failed)?;
    if !metadata.is_dir() && !metadata.is_file() {
        return Err(BackendFailure::Denied);
    }
    let mut pending = vec![(path.to_path_buf(), 0_usize)];
    let mut files = Vec::new();
    let mut truncated = false;
    let mut discovered = 1;
    while let Some((candidate, depth)) = pending.pop() {
        if cancel.is_cancelled() {
            return Err(BackendFailure::Cancelled);
        }
        let metadata = root
            .symlink_metadata(&candidate)
            .map_err(|_| BackendFailure::Failed)?;
        if metadata.file_type().is_symlink() {
            continue;
        }
        if metadata.is_file() {
            files.push(candidate);
            continue;
        }
        if !metadata.is_dir() {
            continue;
        }
        if depth == MAX_WALK_DEPTH {
            truncated = true;
            continue;
        }
        let mut children = Vec::new();
        for entry in root
            .read_dir(&candidate)
            .map_err(|_| BackendFailure::Denied)?
        {
            if cancel.is_cancelled() {
                return Err(BackendFailure::Cancelled);
            }
            if discovered >= MAX_WALK_ENTRIES {
                truncated = true;
                break;
            }
            discovered += 1;
            children.push(entry.map_err(|_| BackendFailure::Failed)?.file_name());
        }
        children.sort();
        for name in children.into_iter().rev() {
            pending.push((candidate.join(name), depth + 1));
        }
    }
    Ok((files, truncated))
}

fn valid_glob_pattern(pattern: &str) -> Result<(), BackendFailure> {
    if pattern.is_empty()
        || pattern.len() > MAX_GLOB_PATTERN_BYTES
        || Path::new(pattern).components().any(|component| {
            matches!(
                component,
                Component::ParentDir | Component::RootDir | Component::Prefix(_)
            )
        })
    {
        return Err(BackendFailure::InvalidInput);
    }
    Ok(())
}

fn glob_files(
    root: &Dir,
    path: &Path,
    input: &Map<String, Value>,
    cancel: &dyn Cancellation,
) -> Result<Value, BackendFailure> {
    let pattern = string_arg(input, "pattern")?;
    valid_glob_pattern(pattern)?;
    let pattern = Pattern::new(pattern).map_err(|_| BackendFailure::InvalidInput)?;
    let options = MatchOptions {
        case_sensitive: true,
        require_literal_separator: true,
        require_literal_leading_dot: false,
    };
    let (entries, mut truncated) = search_entries(root, path, cancel)?;
    let mut paths = Vec::<String>::new();
    for entry in entries {
        if cancel.is_cancelled() {
            return Err(BackendFailure::Cancelled);
        }
        let relative = relative_name(path, &entry)?;
        if pattern.matches_path_with(relative, options) {
            if paths.len() >= MAX_SEARCH_RESULTS {
                truncated = true;
                break;
            }
            paths.push(relative.to_string_lossy().into_owned());
        }
    }
    paths.sort();
    Ok(json!({"paths":paths,"truncated":truncated}))
}

fn grep_files(
    root: &Dir,
    path: &Path,
    input: &Map<String, Value>,
    cancel: &dyn Cancellation,
) -> Result<Value, BackendFailure> {
    let pattern = string_arg(input, "pattern")?;
    if pattern.is_empty() || pattern.len() > MAX_PATTERN_BYTES {
        return Err(BackendFailure::InvalidInput);
    }
    let regex = RegexBuilder::new(pattern)
        .size_limit(1024 * 1024)
        .build()
        .map_err(|_| BackendFailure::InvalidInput)?;
    let (entries, mut truncated) = search_entries(root, path, cancel)?;
    let mut matches = Vec::<Value>::new();
    let mut skipped_large = 0;
    let mut skipped_non_utf8 = 0;
    for entry in entries {
        if cancel.is_cancelled() {
            return Err(BackendFailure::Cancelled);
        }
        let relative = relative_name(path, &entry)?.to_string_lossy().into_owned();
        let content = match read_limited(root, &entry, cancel) {
            Ok(content) => content,
            Err(BackendFailure::InvalidInput) => {
                if root
                    .metadata(&entry)
                    .map_err(|_| BackendFailure::Failed)?
                    .len()
                    > MAX_FILE_BYTES as u64
                {
                    skipped_large += 1;
                } else {
                    skipped_non_utf8 += 1;
                }
                continue;
            }
            Err(error) => return Err(error),
        };
        for (line_index, line) in content.lines().enumerate() {
            if cancel.is_cancelled() {
                return Err(BackendFailure::Cancelled);
            }
            if regex.is_match(line) {
                if matches.len() >= MAX_SEARCH_RESULTS {
                    truncated = true;
                    break;
                }
                let line_truncated = line.chars().count() > MAX_RESULT_LINE_CHARS;
                let excerpt = line.chars().take(MAX_RESULT_LINE_CHARS).collect::<String>();
                matches.push(json!({
                    "path":relative,
                    "line_number":line_index + 1,
                    "line":excerpt,
                    "line_truncated":line_truncated,
                }));
            }
        }
        if truncated && matches.len() >= MAX_SEARCH_RESULTS {
            break;
        }
    }
    Ok(json!({
        "matches":matches,
        "truncated":truncated,
        "skipped_large_files":skipped_large,
        "skipped_non_utf8_files":skipped_non_utf8,
    }))
}
