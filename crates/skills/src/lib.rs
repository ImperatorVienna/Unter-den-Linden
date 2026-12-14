mod manage;
pub use manage::{import_skills, remove_skill, ImportResult, ImportStatus, RemoveStatus};

use cap_std::fs::{Dir, DirEntry};
use serde_yaml_ng::{Mapping, Value};
use std::collections::{HashMap, VecDeque};
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};

const MAX_SCAN_DEPTH: usize = 6;
pub(crate) const MAX_SKILL_BYTES: u64 = 256 * 1024;

#[derive(Clone, PartialEq, Eq)]
pub struct Skill {
    pub id: String,
    pub name: String,
    pub description: Option<String>,
    pub autoinvoke: Option<bool>,
    pub path: PathBuf,
    pub content: String,
}

#[derive(Default)]
pub struct Discovery {
    pub skills: Vec<Skill>,
    pub invalid_files: usize,
    pub skipped_symlinks: usize,
    pub rejected_project_roots: usize,
}

/// Scan only the caller's Linden-owned account root and explicitly authorized project roots.
/// A project is limited to its .linden/skills child. All traversal below a selected root
/// uses directory handles so a concurrent link replacement cannot escape that root.
pub fn discover(account_root: &Path, authorized_projects: &[PathBuf]) -> Discovery {
    let mut report = Discovery::default();
    let mut sources = Vec::new();
    match fs::symlink_metadata(account_root) {
        Ok(info) if info.file_type().is_symlink() => report.skipped_symlinks += 1,
        Ok(info) if info.is_dir() => {
            if let Ok(dir) = manage::open_absolute_dir_nofollow(account_root) {
                sources.push((account_root.to_path_buf(), dir));
            }
        }
        _ => {}
    }
    for project in authorized_projects {
        let Ok(project_root) = fs::canonicalize(project) else {
            report.rejected_project_roots += 1;
            continue;
        };
        // Keep explicitly authorized symlink aliases to project roots, but open
        // the resolved target by no-follow handles and reject a changed alias.
        let Ok(project_dir) = manage::open_absolute_dir_nofollow(&project_root) else {
            report.rejected_project_roots += 1;
            continue;
        };
        if fs::canonicalize(project).ok().as_deref() != Some(project_root.as_path())
            || !manage::still_current(&project_root, &project_dir)
        {
            report.rejected_project_roots += 1;
            continue;
        }
        let Ok(linden_info) = project_dir.symlink_metadata(".linden") else {
            continue;
        };
        if linden_info.file_type().is_symlink() || !linden_info.is_dir() {
            report.rejected_project_roots += 1;
            continue;
        }
        let Ok(linden_dir) = manage::open_child_nofollow(&project_dir, Path::new(".linden")) else {
            report.rejected_project_roots += 1;
            continue;
        };
        let Ok(skills_info) = linden_dir.symlink_metadata("skills") else {
            continue;
        };
        if skills_info.file_type().is_symlink() || !skills_info.is_dir() {
            report.rejected_project_roots += 1;
            continue;
        }
        let Ok(skills_dir) = manage::open_child_nofollow(&linden_dir, Path::new("skills")) else {
            report.rejected_project_roots += 1;
            continue;
        };
        sources.push((project_root.join(".linden/skills"), skills_dir));
    }
    let mut merged: HashMap<String, Skill> = HashMap::new();
    for (source, dir) in sources {
        for skill in scan_root(&source, dir, &mut report) {
            merged.insert(skill.id.clone(), skill);
        }
    }
    report.skills = merged.into_values().collect();
    report.skills.sort_by(|a, b| a.id.cmp(&b.id));
    report
}

fn scan_root(root: &Path, root_dir: Dir, report: &mut Discovery) -> Vec<Skill> {
    let mut queue = VecDeque::from([(root_dir, root.to_path_buf(), 0usize)]);
    let mut skills = Vec::new();
    while let Some((directory, display_path, depth)) = queue.pop_front() {
        let Ok(entries) = directory.entries() else {
            continue;
        };
        let mut entries: Vec<_> = entries.filter_map(Result::ok).collect();
        entries.sort_by_key(DirEntry::file_name);
        let mut files = Vec::new();
        let mut children = Vec::new();
        for entry in entries {
            let name = entry.file_name();
            let visible = name.to_string_lossy();
            if visible.starts_with('.') || ignored_directory(&visible) {
                continue;
            }
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            if kind.is_symlink() {
                report.skipped_symlinks += 1;
                continue;
            }
            if kind.is_dir() {
                if let Ok(child) = manage::open_child_nofollow(&directory, Path::new(&name)) {
                    children.push((child, display_path.join(&name)));
                }
            } else if kind.is_file() {
                files.push((name, entry));
            }
        }
        if let Some((name, _)) = files
            .iter()
            .find(|(name, _)| name == "SKILL.md" && depth > 0)
        {
            if let Some(skill) = read_skill(
                root,
                &display_path.join(name),
                &directory,
                Path::new(name),
                report,
            ) {
                skills.push(skill);
            }
            continue;
        }
        if depth < MAX_SCAN_DEPTH {
            for (child, path) in children {
                queue.push_back((child, path, depth + 1));
            }
        }
    }
    skills
}

fn ignored_directory(name: &str) -> bool {
    matches!(
        name,
        "node_modules" | "target" | "dist" | "build" | "vendor" | "__pycache__"
    )
}

fn read_skill(
    root: &Path,
    path: &Path,
    directory: &Dir,
    name: &Path,
    report: &mut Discovery,
) -> Option<Skill> {
    let content = (|| {
        let file = manage::open_regular_nofollow(directory, name)?;
        let mut content = String::new();
        file.take(MAX_SKILL_BYTES + 1)
            .read_to_string(&mut content)?;
        if content.len() as u64 > MAX_SKILL_BYTES {
            return Err(std::io::Error::other("skill file is too large"));
        }
        Ok::<_, std::io::Error>(content)
    })();
    let content = match content {
        Ok(content) => content,
        Err(_) => {
            report.invalid_files += 1;
            return None;
        }
    };
    let result = parse_skill(root, path, &content);
    if result.is_none() {
        report.invalid_files += 1;
    }
    result
}

pub fn parse_skill(root: &Path, path: &Path, source: &str) -> Option<Skill> {
    if path.file_name()? != "SKILL.md" || !path.starts_with(root) || path.parent()? == root {
        return None;
    }
    let id = path.parent()?.file_name()?.to_str()?.to_string();
    let (metadata, content) = parse_frontmatter(source)?;
    let name = string_field(&metadata, "name")?.unwrap_or_else(|| id.clone());
    let description = string_field(&metadata, "description")?;
    let autoinvoke = metadata
        .get(Value::String("disable-model-invocation".into()))
        .and_then(Value::as_bool)
        .and_then(|disabled| if disabled { Some(false) } else { None });
    Some(Skill {
        id,
        name,
        description,
        autoinvoke,
        path: path.to_path_buf(),
        content,
    })
}

fn parse_frontmatter(source: &str) -> Option<(Mapping, String)> {
    let source = source
        .trim_start_matches('\u{feff}')
        .replace("\r\n", "\n")
        .replace('\r', "\n");
    if !source.starts_with("---\n") {
        return Some((Mapping::new(), source));
    }
    let tail = &source[4..];
    let (head, body) = tail
        .split_once("\n---\n")
        .or_else(|| tail.strip_suffix("\n---").map(|head| (head, "")))?;
    let decoded: Value = serde_yaml_ng::from_str(head).ok()?;
    let metadata = match decoded {
        Value::Mapping(value) => value,
        Value::Null => Mapping::new(),
        _ => return None,
    };
    Some((metadata, body.to_string()))
}

fn string_field(metadata: &Mapping, name: &str) -> Option<Option<String>> {
    match metadata.get(Value::String(name.into())) {
        None => Some(None),
        Some(Value::String(value)) => Some(Some(value.clone())),
        Some(_) => None,
    }
}
