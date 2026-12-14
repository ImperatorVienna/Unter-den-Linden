//! Skill inventory and explicit activation. Only the host-owned config
//! document and Linden-controlled/account or authorized project roots are read.

use super::pre_session::WorkLeasePermit;
use super::{lock_store, new_id, now_ms, turn, ApiError, ServerState};
use axum::extract::{rejection::JsonRejection, Path as RoutePath, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::Json;
#[cfg(unix)]
use cap_std::fs::MetadataExt;
use jsonc_parser::{parse_to_serde_value, ParseOptions};
use linden_session_store::{NewMessage, SessionInfo, SessionMode, SessionStore};
use linden_skills::{discover, parse_skill, Skill};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::Read;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use uuid::Uuid;

const MAX_CONFIG_BYTES: u64 = 1024 * 1024;
const MAX_SKILL_BYTES: u64 = 256 * 1024;
const MAX_SKILL_DIRECTORIES: usize = 64;
const MAX_PATH_BYTES: usize = 4096;

#[cfg(test)]
mod project_race_test_hook {
    use std::path::{Path, PathBuf};
    use std::sync::{mpsc, Arc, Mutex, OnceLock};

    struct Pause {
        directory: PathBuf,
        reached: mpsc::Sender<()>,
        resume: Mutex<mpsc::Receiver<()>>,
    }

    static PAUSE: OnceLock<Mutex<Option<Arc<Pause>>>> = OnceLock::new();

    fn slot() -> &'static Mutex<Option<Arc<Pause>>> {
        PAUSE.get_or_init(|| Mutex::new(None))
    }

    pub(super) struct PauseGuard;

    impl Drop for PauseGuard {
        fn drop(&mut self) {
            *slot().lock().unwrap() = None;
        }
    }

    pub(super) fn install(directory: &Path) -> (mpsc::Receiver<()>, mpsc::Sender<()>, PauseGuard) {
        let (reached, wait_for_reached) = mpsc::channel();
        let (resume, wait_for_resume) = mpsc::channel();
        *slot().lock().unwrap() = Some(Arc::new(Pause {
            directory: directory.to_path_buf(),
            reached,
            resume: Mutex::new(wait_for_resume),
        }));
        (wait_for_reached, resume, PauseGuard)
    }

    pub(super) fn pause(directory: &Path) {
        let selected = slot()
            .lock()
            .unwrap()
            .as_ref()
            .filter(|pause| pause.directory == directory)
            .cloned();
        if let Some(selected) = selected {
            let _ = selected.reached.send(());
            let _ = selected.resume.lock().unwrap().recv();
        }
    }
}

pub(super) struct SkillCatalog {
    account_root: PathBuf,
    config_directory: PathBuf,
    private_chat_directory: PathBuf,
    private_chat_canonical: Option<PathBuf>,
}

/// Exact catalog and work-root authority used to materialize skill IDs in one
/// prompt. The host leases remain pinned until that prompt is admitted.
pub(super) struct PromptSkillSnapshot {
    pub(super) skills: Vec<Skill>,
    file_stamps: Vec<SkillFileStamp>,
    directory: String,
    sources: Vec<SkillSource>,
    folderless: bool,
    _lease_permits: Vec<WorkLeasePermit>,
}

/// A folder whose `.linden/skills` a session may read, and why.
#[derive(Clone, PartialEq, Eq)]
struct SkillSource {
    root: PathBuf,
    access: ProjectAccess,
}

fn source_roots(sources: &[SkillSource]) -> Vec<PathBuf> {
    sources.iter().map(|source| source.root.clone()).collect()
}

// An exact source snapshot is kept beside the resolved Skill. The parsed
// content alone cannot detect a same-name file replacement or a frontmatter
// edit that happens to produce the same model-visible fields.
#[derive(PartialEq, Eq)]
struct SkillFileStamp {
    source: String,
    #[cfg(unix)]
    device: u64,
    #[cfg(unix)]
    inode: u64,
}

fn skill_source_root(
    catalog: &SkillCatalog,
    projects: &[PathBuf],
    skill: &Skill,
) -> Option<PathBuf> {
    if let Some(root) = projects
        .iter()
        .map(|path| path.join(".linden/skills"))
        .find(|root| skill.path.starts_with(root))
    {
        return Some(root);
    }
    if skill.path.starts_with(&catalog.account_root) {
        return Some(catalog.account_root.clone());
    }
    projects
        .iter()
        .find(|root| skill.path.starts_with(root))
        .cloned()
}

fn read_skill_stamp(
    catalog: &SkillCatalog,
    projects: &[PathBuf],
    skill: &Skill,
) -> Option<SkillFileStamp> {
    let root = skill_source_root(catalog, projects, skill)?;
    let relative = skill.path.strip_prefix(&root).ok()?;
    let handle = super::prompt_api::AttachmentRoot::open(&root).ok()?;
    let mut file = handle.open_relative_file(relative).ok()?;
    let before = file.metadata().ok()?;
    if !before.is_file() || before.len() > MAX_SKILL_BYTES {
        return None;
    }
    let mut source = String::new();
    (&mut file)
        .take(MAX_SKILL_BYTES + 1)
        .read_to_string(&mut source)
        .ok()?;
    let after = file.metadata().ok()?;
    if source.len() as u64 > MAX_SKILL_BYTES
        || before.len() != after.len()
        || !after.is_file()
        || parse_skill(&root, &skill.path, &source).as_ref() != Some(skill)
    {
        return None;
    }
    #[cfg(unix)]
    if before.dev() != after.dev() || before.ino() != after.ino() {
        return None;
    }
    Some(SkillFileStamp {
        source,
        #[cfg(unix)]
        device: after.dev(),
        #[cfg(unix)]
        inode: after.ino(),
    })
}

impl PromptSkillSnapshot {
    /// The caller holds the store lock and passes the store.
    pub(super) fn still_authorized(
        &self,
        state: &ServerState,
        store: &SessionStore,
        session: &SessionInfo,
        folderless: bool,
    ) -> Result<bool, ApiError> {
        if session.directory != self.directory || folderless != self.folderless {
            return Ok(false);
        }
        let catalog = configured(state)?;
        if skill_sources(state, store, &catalog, session, folderless)? != self.sources {
            return Ok(false);
        }
        let roots = source_roots(&self.sources);
        let current: BTreeMap<_, _> = catalog
            .discover_in(&roots)?
            .into_iter()
            .map(|skill| (skill.id.clone(), skill))
            .collect();
        Ok(self
            .skills
            .iter()
            .zip(&self.file_stamps)
            .all(|(skill, original)| {
                current.get(&skill.id) == Some(skill)
                    && read_skill_stamp(&catalog, &roots, skill).as_ref() == Some(original)
            }))
    }
}

/// The folders whose skills a session sees besides the account's own.
/// A chat sees none. A work conversation sees its currently leased folders.
fn skill_sources(
    state: &ServerState,
    store: &SessionStore,
    catalog: &SkillCatalog,
    session: &SessionInfo,
    folderless: bool,
) -> Result<Vec<SkillSource>, ApiError> {
    if folderless {
        return Ok(Vec::new());
    }
    let Some(grants) = &state.pre_session_work_grants else {
        return Ok(Vec::new());
    };
    let (_, workspace) = super::workspace::current(state, store, &session.id)?;
    Ok(workspace
        .folders
        .iter()
        .map(PathBuf::from)
        .filter(|root| !catalog.is_private_chat_location(root))
        .filter_map(|root| {
            grants.current_grant(&root).map(|id| SkillSource {
                root,
                access: ProjectAccess::HostLease(id),
            })
        })
        .collect())
}

/// Holds each source's exact host lease while its files are read.
fn pin_sources(
    state: &ServerState,
    sources: &[SkillSource],
) -> Result<Vec<WorkLeasePermit>, ApiError> {
    sources
        .iter()
        .filter_map(|source| {
            pin_project_access(state, Some(&source.root), Some(source.access)).transpose()
        })
        .collect()
}

pub(super) fn resolve_prompt_skills(
    state: &ServerState,
    session: &SessionInfo,
    ids: &[String],
    folderless: bool,
) -> Result<PromptSkillSnapshot, ApiError> {
    let catalog = configured(state)?;
    let sources = skill_sources(state, &*lock_store(state)?, &catalog, session, folderless)?;
    let lease_permits = pin_sources(state, &sources)?;
    let roots = source_roots(&sources);
    let discovered: BTreeMap<_, _> = catalog
        .discover_in(&roots)?
        .into_iter()
        .map(|skill| (skill.id.clone(), skill))
        .collect();
    let skills = ids
        .iter()
        .map(|id| {
            discovered.get(id).cloned().ok_or(ApiError {
                status: StatusCode::NOT_FOUND,
                tag: "SkillNotFoundError",
                message: "Skill not found",
                id: Some(id.clone()),
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let file_stamps = skills
        .iter()
        .map(|skill| {
            read_skill_stamp(&catalog, &roots, skill)
                .ok_or_else(|| ApiError::unavailable_reason("Prompt skill catalog changed"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(PromptSkillSnapshot {
        skills,
        file_stamps,
        directory: session.directory.clone(),
        sources,
        folderless,
        _lease_permits: lease_permits,
    })
}

impl SkillCatalog {
    pub(super) fn new(
        account_root: PathBuf,
        config_directory: PathBuf,
        startup_directory: PathBuf,
        private_chat_directory: PathBuf,
    ) -> Result<Self, &'static str> {
        for path in [
            &account_root,
            &config_directory,
            &startup_directory,
            &private_chat_directory,
        ] {
            if !path.is_absolute()
                || path
                    .components()
                    .any(|part| matches!(part, Component::ParentDir))
            {
                return Err("Skill roots must be absolute without parent traversal");
            }
        }
        let startup_directory = startup_directory
            .canonicalize()
            .map_err(|_| "Skill startup directory is unavailable")?;
        if !startup_directory.is_dir() {
            return Err("Skill startup directory is not a folder");
        }
        let private_chat_canonical = private_chat_directory.canonicalize().ok();
        Ok(Self {
            account_root,
            config_directory,
            private_chat_directory,
            private_chat_canonical,
        })
    }

    fn is_private_chat_location(&self, canonical: &Path) -> bool {
        canonical.starts_with(&self.private_chat_directory)
            || self
                .private_chat_canonical
                .as_ref()
                .is_some_and(|chat| canonical.starts_with(chat))
            || self
                .private_chat_directory
                .canonicalize()
                .is_ok_and(|chat| canonical.starts_with(chat))
    }

    fn config_directories(&self) -> Result<Vec<PathBuf>, ApiError> {
        let primary = self.config_directory.join("linden.jsonc");
        let fallback = self.config_directory.join("linden.json");
        let selected = if primary.exists() { primary } else { fallback };
        let file = match open_regular_nofollow(&selected, MAX_CONFIG_BYTES) {
            Ok(Some(file)) => file,
            Ok(None) => return Ok(Vec::new()),
            Err(()) => {
                return Err(ApiError::unavailable_reason(
                    "Skill configuration is invalid or unavailable",
                ));
            }
        };
        let mut source = String::new();
        file.take(MAX_CONFIG_BYTES + 1)
            .read_to_string(&mut source)
            .map_err(|_| {
                ApiError::unavailable_reason("Skill configuration is invalid or unavailable")
            })?;
        if source.len() as u64 > MAX_CONFIG_BYTES {
            return Err(ApiError::unavailable_reason(
                "Skill configuration is too large",
            ));
        }
        let options = ParseOptions {
            allow_comments: true,
            allow_trailing_commas: true,
            ..ParseOptions::default()
        };
        let document: Value = parse_to_serde_value(&source, &options).map_err(|_| {
            ApiError::unavailable_reason("Skill configuration is invalid or unavailable")
        })?;
        let Some(object) = document.as_object() else {
            return Err(ApiError::unavailable_reason(
                "Skill configuration is invalid or unavailable",
            ));
        };
        let Some(values) = object.get("skills") else {
            return Ok(Vec::new());
        };
        let Some(values) = values
            .as_array()
            .filter(|items| items.len() <= MAX_SKILL_DIRECTORIES)
        else {
            return Err(ApiError::unavailable_reason(
                "Skill configuration is invalid or unavailable",
            ));
        };
        values
            .iter()
            .map(|value| {
                let raw = value
                    .as_str()
                    .filter(|text| !text.is_empty() && text.len() <= MAX_PATH_BYTES)
                    .ok_or_else(|| {
                        ApiError::unavailable_reason(
                            "Skill configuration is invalid or unavailable",
                        )
                    })?;
                let path = PathBuf::from(raw);
                if !path.is_absolute()
                    || path
                        .components()
                        .any(|part| matches!(part, Component::ParentDir))
                {
                    return Err(ApiError::unavailable_reason(
                        "Skill configuration is invalid or unavailable",
                    ));
                }
                Ok(path)
            })
            .collect()
    }

    /// The account's skills and those of every authorized project folder.
    fn discover_in(&self, projects: &[PathBuf]) -> Result<Vec<Skill>, ApiError> {
        let mut merged: BTreeMap<String, Skill> = discover(&self.account_root, projects)
            .skills
            .into_iter()
            .map(|skill| (skill.id.clone(), skill))
            .collect();
        if projects.is_empty() {
            return Ok(merged.into_values().collect());
        }
        for directory in self.config_directories()? {
            // Old Linden's explicit import list is a host-owned document. An
            // imported source is still constrained to an authorized project;
            // out-of-project migration must copy into the account root first.
            if let Some(skill) = projects
                .iter()
                .find_map(|project| read_explicit_skill(project, &directory))
            {
                merged.insert(skill.id.clone(), skill);
            }
        }
        Ok(merged.into_values().collect())
    }
}

fn open_regular_nofollow(path: &Path, limit: u64) -> Result<Option<File>, ()> {
    match fs::symlink_metadata(path) {
        Ok(metadata)
            if metadata.file_type().is_symlink()
                || !metadata.is_file()
                || metadata.len() > limit =>
        {
            return Err(());
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(()),
        _ => {}
    }
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW);
    }
    let file = options.open(path).map_err(|_| ())?;
    let metadata = file.metadata().map_err(|_| ())?;
    if !metadata.is_file() || metadata.len() > limit {
        return Err(());
    }
    Ok(Some(file))
}

fn read_explicit_skill(project: &Path, directory: &Path) -> Option<Skill> {
    let relative = directory.strip_prefix(project).ok()?;
    if relative.as_os_str().is_empty() {
        return None;
    }
    // The project itself and every skill path component must stay beneath a
    // fixed no-follow directory handle, even if another process swaps a
    // symlink between discovery and opening the skill body.
    let root = super::prompt_api::AttachmentRoot::open(project).ok()?;
    let file = root.open_relative_file(&relative.join("SKILL.md")).ok()?;
    let metadata = file.metadata().ok()?;
    if !metadata.is_file() || metadata.len() > MAX_SKILL_BYTES {
        return None;
    }
    let mut source = String::new();
    file.take(MAX_SKILL_BYTES + 1)
        .read_to_string(&mut source)
        .ok()?;
    if source.len() as u64 > MAX_SKILL_BYTES || source.trim().is_empty() {
        return None;
    }
    parse_skill(project, &directory.join("SKILL.md"), &source)
}

fn configured(state: &ServerState) -> Result<Arc<SkillCatalog>, ApiError> {
    state
        .skill_catalog
        .clone()
        .ok_or_else(|| ApiError::unavailable_reason("Skill catalog is not configured"))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ProjectAccess {
    HostLease(Uuid),
}

fn pin_project_access(
    state: &ServerState,
    project: Option<&Path>,
    access: Option<ProjectAccess>,
) -> Result<Option<WorkLeasePermit>, ApiError> {
    let Some(ProjectAccess::HostLease(id)) = access else {
        return Ok(None);
    };
    let grants = state
        .pre_session_work_grants
        .as_ref()
        .ok_or_else(|| ApiError::unavailable_reason("Skill project authority changed"))?;
    grants
        .acquire_exact(project.expect("host lease has project root"), id)
        .map(Some)
        .ok_or_else(|| ApiError::unavailable_reason("Skill project authority changed"))
}

fn public_skill(skill: Skill) -> Value {
    json!({"id":skill.id,"name":skill.name,"description":skill.description,"autoinvoke":skill.autoinvoke,"path":skill.path,"content":skill.content})
}

/// The account's own skills, which every conversation sees.
pub(super) async fn list_global(State(state): State<ServerState>) -> Result<Json<Value>, ApiError> {
    let catalog = configured(&state)?;
    let data: Vec<_> = catalog
        .discover_in(&[])?
        .into_iter()
        .map(public_skill)
        .collect();
    Ok(Json(json!({ "data": data })))
}

/// The skills a core conversation can use: the account's own and those in
/// each working folder the host currently leases.
pub(super) async fn list_for_session(
    State(state): State<ServerState>,
    RoutePath(session_id): RoutePath<String>,
) -> Result<Json<Value>, ApiError> {
    let catalog = configured(&state)?;
    let session = super::prompt_api::core_session(&*lock_store(&state)?, &session_id)?;
    if lock_store(&state)?
        .session_archive_at_ms(&session_id)?
        .is_some()
    {
        return Err(ApiError::unavailable_reason(
            "Archived session cannot list skills",
        ));
    }
    let folderless = session.mode == SessionMode::Chat;
    let sources = skill_sources(
        &state,
        &*lock_store(&state)?,
        &catalog,
        &session,
        folderless,
    )?;
    let _lease_permits = pin_sources(&state, &sources)?;
    let data: Vec<_> = catalog
        .discover_in(&source_roots(&sources))?
        .into_iter()
        .map(public_skill)
        .collect();
    #[cfg(test)]
    project_race_test_hook::pause(Path::new(&session.directory));
    if lock_store(&state)?
        .session_archive_at_ms(&session_id)?
        .is_some()
    {
        return Err(ApiError::unavailable_reason(
            "Archived session cannot list skills",
        ));
    }
    if skill_sources(
        &state,
        &*lock_store(&state)?,
        &catalog,
        &session,
        folderless,
    )? != sources
    {
        return Err(ApiError::unavailable_reason(
            "Skill project authority changed",
        ));
    }
    Ok(Json(json!({ "data": data })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ActivateInput {
    id: String,
    resume: Option<bool>,
}

pub(super) async fn activate(
    State(state): State<ServerState>,
    RoutePath(session_id): RoutePath<String>,
    body: Result<Json<ActivateInput>, JsonRejection>,
) -> Result<impl IntoResponse, ApiError> {
    let catalog = configured(&state)?;
    let Json(input) = body.map_err(|_| ApiError::invalid("Invalid skill activation"))?;
    if input.id.is_empty() || input.id.len() > 200 {
        return Err(ApiError::invalid("Invalid skill ID"));
    }
    let active = state.active.lock().map_err(|_| ApiError::unavailable())?;
    if active.contains(&session_id) {
        return Err(ApiError::from(linden_session_store::StoreError::Busy(
            session_id,
        )));
    }
    let (message, _lease_permits) = {
        let session = {
            let store = lock_store(&state)?;
            let session = store
                .get_session(&session_id)?
                .ok_or_else(|| ApiError::session_not_found(session_id.clone()))?;
            super::prompt_api::core_session(&store, &session_id)?;
            if store.session_archive_at_ms(&session_id)?.is_some() {
                return Err(ApiError::unavailable_reason(
                    "Archived session cannot activate skills",
                ));
            }
            session
        };
        let folderless = session.mode == SessionMode::Chat;
        let sources = skill_sources(
            &state,
            &*lock_store(&state)?,
            &catalog,
            &session,
            folderless,
        )?;
        let lease_permits = pin_sources(&state, &sources)?;
        let skill = catalog
            .discover_in(&source_roots(&sources))?
            .into_iter()
            .find(|skill| skill.id == input.id)
            .ok_or(ApiError {
                status: StatusCode::NOT_FOUND,
                tag: "SkillNotFoundError",
                message: "Skill not found",
                id: Some(input.id.clone()),
            })?;
        if skill_sources(
            &state,
            &*lock_store(&state)?,
            &catalog,
            &session,
            folderless,
        )? != sources
        {
            return Err(ApiError::unavailable_reason(
                "Skill project authority changed",
            ));
        }
        let mut store = lock_store(&state)?;
        let created = now_ms();
        let id = new_id("msg_");
        let body = json!({"id":id,"type":"skill","skill":skill.id,"name":skill.name,"text":skill.content,"time":{"created":created}});
        let message = store.record_message(
            NewMessage {
                id,
                session_id: session_id.clone(),
                kind: "skill".to_owned(),
                body,
                created_at_ms: created,
            },
            created,
        )?;
        #[cfg(test)]
        project_race_test_hook::pause(Path::new(&session.directory));
        (message, lease_permits)
    };
    drop(active);
    // The old event reducer derives the message ID from the event ID.
    // Keep both identities aligned so an SSE subscriber does not append a
    // second skill message when it subsequently reads durable history.
    let event_id = message.id.replacen("msg_", "evt_", 1);
    let _ = state.events.send(json!({
        "id": event_id,
        "type": "session.skill.activated",
        "data": {"sessionID":session_id,"id":message.body["skill"],"name":message.body["name"],"text":message.body["text"]}
    }));
    if input.resume != Some(false) {
        let _ = turn::schedule(&state, &session_id);
    }
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn write_skill(base: &Path, name: &str, body: &str) -> PathBuf {
        let path = base.join(name);
        fs::create_dir_all(&path).unwrap();
        fs::write(path.join("SKILL.md"), body).unwrap();
        path
    }

    #[test]
    fn explicit_import_only_within_authorized_project_and_no_symlink_escape() {
        let tmp = tempdir().unwrap();
        let project = tmp.path().join("project");
        let outside = tmp.path().join("outside");
        let config = tmp.path().join("config");
        fs::create_dir_all(&project).unwrap();
        fs::create_dir_all(&config).unwrap();
        let good = write_skill(
            &project.join("library"),
            "example-skill",
            "---\nname: Example\n---\nmarker",
        );
        let bad = write_skill(&outside, "foreign", "foreign marker");
        #[cfg(unix)]
        std::os::unix::fs::symlink(&bad, project.join("escape")).unwrap();
        fs::write(
            config.join("linden.json"),
            format!(
                "{{\"skills\":[{},{},{}]}}",
                serde_json::to_string(&good).unwrap(),
                serde_json::to_string(&bad).unwrap(),
                serde_json::to_string(&project.join("escape")).unwrap()
            ),
        )
        .unwrap();
        let catalog = SkillCatalog::new(
            tmp.path().join("account"),
            config,
            project.clone(),
            tmp.path().join("chat"),
        )
        .unwrap();
        let skills = catalog.discover_in(std::slice::from_ref(&project)).unwrap();
        assert_eq!(skills.len(), 1);
        assert_eq!(skills[0].id, "example-skill");
        assert_eq!(skills[0].path, good.join("SKILL.md"));
        assert!(catalog.discover_in(&[]).unwrap().is_empty());
    }

    #[test]
    fn config_hot_reload_and_invalid_skill_do_not_become_visible() {
        let tmp = tempdir().unwrap();
        let project = tmp.path().join("project");
        let config = tmp.path().join("config");
        fs::create_dir_all(&project).unwrap();
        fs::create_dir_all(&config).unwrap();
        let skill = write_skill(&project, "example", "---\nname: Example\n---\nmarker");
        let invalid = write_skill(&project, "empty", "  \n");
        let catalog = SkillCatalog::new(
            tmp.path().join("account"),
            config.clone(),
            project.clone(),
            tmp.path().join("chat"),
        )
        .unwrap();
        fs::write(
            config.join("linden.json"),
            format!(
                "{{\"skills\":[{},{}]}}",
                serde_json::to_string(&skill).unwrap(),
                serde_json::to_string(&invalid).unwrap()
            ),
        )
        .unwrap();
        assert_eq!(
            catalog
                .discover_in(std::slice::from_ref(&project))
                .unwrap()
                .len(),
            1
        );
        fs::write(config.join("linden.json"), "{\"skills\":[]}").unwrap();
        assert!(catalog.discover_in(&[project]).unwrap().is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn core_skill_list_and_activation_hold_exact_host_lease() {
        use linden_session_store::{
            CreateSession, SessionStore, SessionWorkspace, UpdateCoreSession,
        };

        let tmp = tempdir().unwrap();
        let startup = tmp.path().join("startup");
        let chat = tmp.path().join("chat");
        let live = tmp.path().join("live");
        for directory in [&startup, &chat, &live] {
            fs::create_dir(directory).unwrap();
        }
        write_skill(
            &live.join(".linden/skills"),
            "fixture",
            "---\nname: Fixture\n---\nPRIVATE PROJECT SKILL",
        );
        let mut store = SessionStore::in_memory().unwrap();
        store
            .create_core_session(
                CreateSession {
                    id: "ses_live".into(),
                    parent_id: None,
                    directory: Some(live.to_string_lossy().into_owned()),
                    title: None,
                    permissions: None,
                    metadata: None,
                    now_ms: 1,
                },
                Some((
                    &SessionWorkspace {
                        folders: vec![live.to_string_lossy().into_owned()],
                        ..Default::default()
                    },
                    &json!([]),
                )),
            )
            .unwrap();
        let grants = super::super::PreSessionWorkGrants::default();
        let lease = grants.grant(&live).unwrap();
        let state = ServerState::new(
            store,
            "fixture-password".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap()
        .with_pre_session_work_grants(grants.clone())
        .with_skill_catalog(
            tmp.path().join("account"),
            tmp.path().join("config"),
            startup,
            chat,
        )
        .unwrap();
        let listed = list_for_session(State(state.clone()), RoutePath("ses_live".into()))
            .await
            .unwrap();
        assert!(listed.0["data"]
            .as_array()
            .unwrap()
            .iter()
            .any(|skill| skill["id"] == "fixture"));

        let (reached, resume, pause_guard) = project_race_test_hook::install(&live);
        let pending_state = state.clone();
        let pending = tokio::spawn(async move {
            list_for_session(State(pending_state), RoutePath("ses_live".into())).await
        });
        tokio::task::spawn_blocking(move || {
            reached.recv_timeout(std::time::Duration::from_secs(3))
        })
        .await
        .unwrap()
        .expect("skill scan reached post-scan boundary");
        let (revoked_tx, revoked_rx) = std::sync::mpsc::channel();
        let revoker = std::thread::spawn(move || {
            drop(lease);
            revoked_tx.send(()).unwrap();
        });
        for _ in 0..100 {
            if grants.current_grant(&live).is_none() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(grants.current_grant(&live), None);
        assert!(revoked_rx
            .recv_timeout(std::time::Duration::from_millis(25))
            .is_err());
        assert!(grants.grant(&live).is_err());
        resume.send(()).unwrap();
        assert!(
            matches!(pending.await.unwrap(), Err(error) if error.status == StatusCode::SERVICE_UNAVAILABLE)
        );
        revoker.join().unwrap();
        revoked_rx.recv().unwrap();
        drop(pause_guard);

        let activation_lease = grants.grant(&live).unwrap();
        let old_id = grants.current_grant(&live).unwrap();
        let (reached, resume, pause_guard) = project_race_test_hook::install(&live);
        let pending_state = state.clone();
        let pending = tokio::spawn(async move {
            activate(
                State(pending_state),
                RoutePath("ses_live".into()),
                Ok(Json(ActivateInput {
                    id: "fixture".into(),
                    resume: Some(false),
                })),
            )
            .await
        });
        tokio::task::spawn_blocking(move || {
            reached.recv_timeout(std::time::Duration::from_secs(3))
        })
        .await
        .unwrap()
        .expect("activation reached stored-before-event boundary");
        let (revoked_tx, revoked_rx) = std::sync::mpsc::channel();
        let revoker = std::thread::spawn(move || {
            drop(activation_lease);
            revoked_tx.send(()).unwrap();
        });
        for _ in 0..100 {
            if grants.current_grant(&live).is_none() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(grants.current_grant(&live), None);
        assert!(revoked_rx
            .recv_timeout(std::time::Duration::from_millis(25))
            .is_err());
        resume.send(()).unwrap();
        assert!(pending.await.unwrap().is_ok());
        revoker.join().unwrap();
        revoked_rx.recv().unwrap();
        drop(pause_guard);
        assert_eq!(
            lock_store(&state)
                .unwrap()
                .messages("ses_live")
                .unwrap()
                .len(),
            1
        );
        let _lease = grants.grant(&live).unwrap();
        assert_ne!(grants.current_grant(&live), Some(old_id));
        assert!(grants.acquire_exact(&live, old_id).is_none());

        let (reached, resume, pause_guard) = project_race_test_hook::install(&live);
        let pending_state = state.clone();
        let pending = tokio::spawn(async move {
            list_for_session(State(pending_state), RoutePath("ses_live".into())).await
        });
        tokio::task::spawn_blocking(move || {
            reached.recv_timeout(std::time::Duration::from_secs(3))
        })
        .await
        .unwrap()
        .expect("skill scan reached post-scan boundary");
        lock_store(&state)
            .unwrap()
            .update_core_session(
                "ses_live",
                UpdateCoreSession {
                    title: None,
                    metadata: None,
                    archived: Some(true),
                    now_ms: 3,
                },
                |_| false,
            )
            .unwrap();
        resume.send(()).unwrap();
        assert!(
            matches!(pending.await.unwrap(), Err(error) if error.status == StatusCode::SERVICE_UNAVAILABLE)
        );
        drop(pause_guard);
    }
}
