//! Account skill management. A trusted host chooses exact source directories;
//! the core copies them into its account root and never scans arbitrary paths.

use crate::parse_skill;
use cap_std::ambient_authority;
#[cfg(unix)]
use cap_std::fs::DirBuilderExt;
#[cfg(any(unix, windows))]
use cap_std::fs::OpenOptionsExt;
use cap_std::fs::{Dir, DirBuilder, OpenOptions};
use same_file::Handle;
use std::collections::VecDeque;
use std::io::{self, Read, Write};
use std::path::{Component, Path, PathBuf};
use uuid::Uuid;

const MAX_DEPTH: usize = 6;
const MAX_ENTRIES: usize = 256;
const MAX_FILE_BYTES: u64 = 2 * 1024 * 1024;
const MAX_SKILL_BYTES: u64 = 256 * 1024;
const MAX_TOTAL_BYTES: u64 = 16 * 1024 * 1024;
// Discovery sees this invalid root SKILL.md and will not descend into a
// partially copied directory, including nested directories with SKILL.md.
const INCOMPLETE_SKILL: &[u8] = b"---\nname: [\n---\n";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ImportStatus {
    Imported,
    Existing,
    Collision,
    Path,
    TooLarge,
    Invalid,
    Unreadable,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RemoveStatus {
    Removed,
    Missing,
    Invalid,
    Unreadable,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ImportResult {
    pub source: PathBuf,
    pub target: Option<PathBuf>,
    pub status: ImportStatus,
}

/// Copy only the source directories explicitly selected by the trusted host.
/// Each source is independent and remains untouched. The host creates the account
/// root before calling this function. A failed write can leave an invalid private
/// directory that discovery ignores until the host removes it.
pub fn import_skills(account_root: &Path, sources: &[PathBuf]) -> Vec<ImportResult> {
    sources
        .iter()
        .map(|source| import_one(account_root, source))
        .collect()
}

/// Remove one direct child of the account skill root. The user's source folder
/// and project skills are never touched.
pub fn remove_skill(account_root: &Path, name: &str) -> RemoveStatus {
    if name.is_empty()
        || Path::new(name).components().count() != 1
        || !matches!(
            Path::new(name).components().next(),
            Some(Component::Normal(_))
        )
        || name.starts_with('.')
    {
        return RemoveStatus::Invalid;
    }
    let account = match open_absolute_dir_nofollow(account_root) {
        Ok(account) => account,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return RemoveStatus::Missing,
        Err(_) => return RemoveStatus::Unreadable,
    };
    if !still_current(account_root, &account) {
        return RemoveStatus::Invalid;
    }
    match account.remove_dir_all(name) {
        Ok(()) => RemoveStatus::Removed,
        Err(error) if error.kind() == io::ErrorKind::NotFound => RemoveStatus::Missing,
        Err(_) => RemoveStatus::Unreadable,
    }
}

fn import_one(account_root: &Path, source: &Path) -> ImportResult {
    let mut result = ImportResult {
        source: source.to_path_buf(),
        target: None,
        status: ImportStatus::Invalid,
    };
    let Some(name) = valid_source_name(source) else {
        result.status = ImportStatus::Path;
        return result;
    };
    let target = account_root.join(name);
    result.target = Some(target.clone());

    let source_dir = match open_absolute_dir_nofollow(source) {
        Ok(dir) => dir,
        Err(error) => {
            result.status = if error.kind() == io::ErrorKind::PermissionDenied {
                ImportStatus::Unreadable
            } else {
                ImportStatus::Path
            };
            return result;
        }
    };
    let payload = match read_payload(source, &source_dir) {
        Ok(payload) => payload,
        Err(status) => {
            result.status = status;
            return result;
        }
    };
    if !still_current(source, &source_dir) {
        result.status = ImportStatus::Invalid;
        return result;
    }

    let account_dir = match open_absolute_dir_nofollow(account_root) {
        Ok(dir) => dir,
        Err(error) => {
            result.status = classify_open_error(error);
            return result;
        }
    };
    if !still_current(account_root, &account_dir) || !still_current(source, &source_dir) {
        result.status = ImportStatus::Invalid;
        return result;
    }
    match create_private_dir(&account_dir, Path::new(name)) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            result.status = open_child_nofollow(&account_dir, Path::new(name))
                .ok()
                .and_then(|existing| read_payload(&target, &existing).ok())
                .filter(|existing| existing == &payload)
                .filter(|_| {
                    still_current(account_root, &account_dir) && still_current(source, &source_dir)
                })
                .map(|_| ImportStatus::Existing)
                .unwrap_or(ImportStatus::Collision);
            return result;
        }
        Err(_) => {
            result.status = ImportStatus::Unreadable;
            return result;
        }
    }
    let target_dir = match open_child_nofollow(&account_dir, Path::new(name)) {
        Ok(dir) => dir,
        Err(_) => {
            result.status = ImportStatus::Unreadable;
            return result;
        }
    };
    result.status = write_payload(
        account_root,
        &account_dir,
        Path::new(name),
        &target_dir,
        source,
        &source_dir,
        payload,
    );
    result
}

fn valid_source_name(source: &Path) -> Option<&std::ffi::OsStr> {
    if !valid_absolute(source) {
        return None;
    }
    let name = source.file_name()?;
    let visible = name.to_str()?;
    if visible.is_empty() || visible.starts_with('.') || ignored_name(visible) {
        return None;
    }
    Some(name)
}

fn ignored_name(name: &str) -> bool {
    matches!(
        name,
        "node_modules" | "target" | "dist" | "build" | "vendor" | "__pycache__"
    )
}

fn valid_absolute(path: &Path) -> bool {
    path.is_absolute()
        && !path
            .components()
            .any(|component| matches!(component, Component::CurDir | Component::ParentDir))
}

pub(crate) fn open_absolute_dir_nofollow(path: &Path) -> io::Result<Dir> {
    if !valid_absolute(path) {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid path"));
    }
    let root = path
        .ancestors()
        .find(|ancestor| ancestor.has_root() && ancestor.parent().is_none())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid root"))?;
    let mut directory = Dir::open_ambient_dir(root, ambient_authority())?;
    let relative = path
        .strip_prefix(root)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid root"))?;
    for component in relative.components() {
        let Component::Normal(name) = component else {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid path"));
        };
        directory = open_child_nofollow(&directory, Path::new(name))?;
    }
    Ok(directory)
}

pub(crate) fn open_child_nofollow(parent: &Dir, name: &Path) -> io::Result<Dir> {
    let held_parent = parent.try_clone()?.into_std_file();
    cap_primitives::fs::open_dir_nofollow(&held_parent, name).map(Dir::from_std_file)
}

fn same_dir(left: &Dir, right: &Dir) -> bool {
    let left = left.try_clone().map(Dir::into_std_file);
    let right = right.try_clone().map(Dir::into_std_file);
    match (left, right) {
        (Ok(left), Ok(right)) => {
            matches!((Handle::from_file(left), Handle::from_file(right)), (Ok(left), Ok(right)) if left == right)
        }
        _ => false,
    }
}

pub(crate) fn still_current(path: &Path, held: &Dir) -> bool {
    open_absolute_dir_nofollow(path).is_ok_and(|current| same_dir(&current, held))
}

fn classify_open_error(error: io::Error) -> ImportStatus {
    if error.kind() == io::ErrorKind::PermissionDenied {
        ImportStatus::Unreadable
    } else {
        ImportStatus::Invalid
    }
}

#[derive(PartialEq, Eq)]
struct FilePayload {
    relative: PathBuf,
    bytes: Vec<u8>,
}

#[derive(PartialEq, Eq)]
struct Payload {
    directories: Vec<PathBuf>,
    files: Vec<FilePayload>,
    skill: FilePayload,
}

fn read_payload(source: &Path, source_dir: &Dir) -> Result<Payload, ImportStatus> {
    let mut directories = Vec::new();
    let mut files = Vec::new();
    let mut skill = None;
    let mut entries_seen = 0;
    let mut total_bytes = 0;
    let mut queue = VecDeque::from([(
        source_dir
            .try_clone()
            .map_err(|_| ImportStatus::Unreadable)?,
        PathBuf::new(),
        0usize,
    )]);
    while let Some((directory, relative, depth)) = queue.pop_front() {
        let entries = directory.entries().map_err(|_| ImportStatus::Unreadable)?;
        let mut bounded_entries = Vec::new();
        for entry in entries {
            entries_seen += 1;
            if entries_seen > MAX_ENTRIES {
                return Err(ImportStatus::TooLarge);
            }
            bounded_entries.push(entry.map_err(|_| ImportStatus::Unreadable)?);
        }
        bounded_entries.sort_by_key(|entry| entry.file_name());
        for entry in bounded_entries {
            let name = entry.file_name();
            let child_relative = relative.join(&name);
            let kind = entry.file_type().map_err(|_| ImportStatus::Unreadable)?;
            if kind.is_symlink() {
                return Err(ImportStatus::Invalid);
            }
            if kind.is_dir() {
                if depth >= MAX_DEPTH {
                    return Err(ImportStatus::TooLarge);
                }
                let child = open_child_nofollow(&directory, Path::new(&name))
                    .map_err(classify_open_error)?;
                directories.push(child_relative.clone());
                queue.push_back((child, child_relative, depth + 1));
                continue;
            }
            if !kind.is_file() {
                return Err(ImportStatus::Invalid);
            }
            let is_skill = child_relative == Path::new("SKILL.md");
            let limit = if is_skill {
                MAX_SKILL_BYTES
            } else {
                MAX_FILE_BYTES
            };
            let bytes = read_file_nofollow(&directory, Path::new(&name), limit)?;
            total_bytes += bytes.len() as u64;
            if total_bytes > MAX_TOTAL_BYTES {
                return Err(ImportStatus::TooLarge);
            }
            let file = FilePayload {
                relative: child_relative,
                bytes,
            };
            if is_skill {
                skill = Some(file);
            } else {
                files.push(file);
            }
        }
    }
    let skill = skill.ok_or(ImportStatus::Invalid)?;
    let text = std::str::from_utf8(&skill.bytes).map_err(|_| ImportStatus::Invalid)?;
    if text.trim().is_empty()
        || parse_skill(
            source.parent().ok_or(ImportStatus::Invalid)?,
            &source.join("SKILL.md"),
            text,
        )
        .is_none()
    {
        return Err(ImportStatus::Invalid);
    }
    Ok(Payload {
        directories,
        files,
        skill,
    })
}

/// Open one regular file relative to an already held directory without
/// following a concurrently swapped symlink at the final component.
pub(crate) fn open_regular_nofollow(directory: &Dir, name: &Path) -> io::Result<cap_std::fs::File> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    #[cfg(windows)]
    options.custom_flags(0x0020_0000); // FILE_FLAG_OPEN_REPARSE_POINT
    let file = directory.open_with(name, &options)?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "not a regular file",
        ));
    }
    Ok(file)
}

fn read_file_nofollow(directory: &Dir, name: &Path, limit: u64) -> Result<Vec<u8>, ImportStatus> {
    let mut file = open_regular_nofollow(directory, name).map_err(classify_open_error)?;
    let before = file.metadata().map_err(|_| ImportStatus::Unreadable)?;
    if before.len() > limit {
        return Err(ImportStatus::TooLarge);
    }
    let held = Handle::from_file(
        file.try_clone()
            .map_err(|_| ImportStatus::Unreadable)?
            .into_std(),
    )
    .map_err(|_| ImportStatus::Unreadable)?;
    let mut bytes = Vec::new();
    Read::by_ref(&mut file)
        .take(limit + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| ImportStatus::Unreadable)?;
    if bytes.len() as u64 > limit {
        return Err(ImportStatus::TooLarge);
    }
    let after = file.metadata().map_err(|_| ImportStatus::Unreadable)?;
    if before.len() != after.len() || before.modified().ok() != after.modified().ok() {
        return Err(ImportStatus::Invalid);
    }
    let reopened = open_regular_nofollow(directory, name).map_err(classify_open_error)?;
    let current = Handle::from_file(reopened.into_std()).map_err(|_| ImportStatus::Unreadable)?;
    if held != current {
        return Err(ImportStatus::Invalid);
    }
    Ok(bytes)
}

fn create_private_dir(parent: &Dir, name: &Path) -> io::Result<()> {
    let mut builder = DirBuilder::new();
    #[cfg(unix)]
    builder.mode(0o700);
    parent.create_dir_with(name, &builder)
}

fn write_payload(
    account_root: &Path,
    account_dir: &Dir,
    target_name: &Path,
    target_dir: &Dir,
    source: &Path,
    source_dir: &Dir,
    payload: Payload,
) -> ImportStatus {
    let target_path = account_root.join(target_name);
    // Make the invalid marker visible only after its full bytes are durable.
    // Discovery treats a missing marker (or this complete invalid marker) as
    // non-discoverable; an empty/partial marker could parse as plain text.
    let pending = format!(".linden-import-pending-{}.md", Uuid::new_v4());
    if write_new_file(target_dir, Path::new(&pending), INCOMPLETE_SKILL).is_err()
        || target_dir.rename(&pending, target_dir, "SKILL.md").is_err()
    {
        return ImportStatus::Unreadable;
    }
    for relative in payload.directories {
        if !still_current(account_root, account_dir)
            || !still_current(source, source_dir)
            || !current_child(account_dir, target_name, target_dir)
        {
            return ImportStatus::Invalid;
        }
        let parent = match open_relative_parent(target_dir, &relative) {
            Ok(parent) => parent,
            Err(_) => return ImportStatus::Invalid,
        };
        if create_private_dir(&parent, Path::new(relative.file_name().unwrap())).is_err() {
            return ImportStatus::Unreadable;
        }
    }
    for file in payload.files {
        if !still_current(account_root, account_dir)
            || !still_current(source, source_dir)
            || !current_child(account_dir, target_name, target_dir)
            || !still_current(&target_path, target_dir)
        {
            return ImportStatus::Invalid;
        }
        let parent = match open_relative_parent(target_dir, &file.relative) {
            Ok(parent) => parent,
            Err(_) => return ImportStatus::Invalid,
        };
        if write_new_file(
            &parent,
            Path::new(file.relative.file_name().unwrap()),
            &file.bytes,
        )
        .is_err()
        {
            return ImportStatus::Unreadable;
        }
    }
    let ready = format!(".linden-import-ready-{}.md", Uuid::new_v4());
    if write_new_file(target_dir, Path::new(&ready), &payload.skill.bytes).is_err() {
        return ImportStatus::Unreadable;
    }
    if !still_current(account_root, account_dir)
        || !still_current(source, source_dir)
        || !current_child(account_dir, target_name, target_dir)
        || !still_current(&target_path, target_dir)
    {
        return ImportStatus::Invalid;
    }
    if target_dir.rename(&ready, target_dir, "SKILL.md").is_err() {
        return ImportStatus::Unreadable;
    }
    if !still_current(account_root, account_dir)
        || !still_current(source, source_dir)
        || !current_child(account_dir, target_name, target_dir)
    {
        return ImportStatus::Invalid;
    }
    ImportStatus::Imported
}

fn current_child(parent: &Dir, name: &Path, held: &Dir) -> bool {
    open_child_nofollow(parent, name).is_ok_and(|current| same_dir(&current, held))
}

fn open_relative_parent(root: &Dir, relative: &Path) -> io::Result<Dir> {
    let mut parent = root.try_clone()?;
    for component in relative.parent().unwrap_or(Path::new("")).components() {
        let Component::Normal(name) = component else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid relative path",
            ));
        };
        parent = open_child_nofollow(&parent, Path::new(name))?;
    }
    Ok(parent)
}

fn write_new_file(parent: &Dir, name: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    options.mode(0o600);
    let mut file = parent.open_with(name, &options)?;
    file.write_all(bytes)?;
    file.sync_all()
}
