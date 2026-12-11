//! Tool policies and runtimes a session gets: host permission rules, live
//! work-folder grants, and the native question runtime.

use super::*;

/// An explicit host permission rule is evaluated in original order, last match wins.
/// ToolRouter still independently validates and confines paths to pinned roots.
pub(super) struct FilePolicy(pub(super) Vec<(String, String, PolicyDecision, Option<String>)>);

/// Runtime identities append an epoch and catalogue revision. A committed
/// service starts with a store-bound digest plus a fresh registration nonce:
/// saved `always` rules compare the digest, while a one-time reply still checks
/// the complete identity in ToolRouter. Ephemeral/client registrations match
/// only their exact slot ID.
pub(super) fn same_mcp_registration(saved: &str, current: &str) -> bool {
    fn slot_id(identity: &str) -> Option<&str> {
        let mut parts = identity.split(':');
        let slot = parts.next()?;
        let epoch = parts.next()?;
        let revision = parts.next()?;
        if slot.is_empty()
            || epoch.is_empty()
            || revision.is_empty()
            || parts.next().is_some()
            || !epoch.bytes().all(|byte| byte.is_ascii_digit())
            || !revision.bytes().all(|byte| byte.is_ascii_digit())
        {
            return None;
        }
        Some(slot)
    }
    fn persisted_digest(slot: &str) -> Option<&str> {
        let (digest, nonce) = slot.split_once('.')?;
        if digest.len() == 65
            && digest.starts_with('p')
            && digest[1..].bytes().all(|byte| byte.is_ascii_hexdigit())
            && Uuid::parse_str(nonce).is_ok()
        {
            Some(digest)
        } else {
            None
        }
    }
    match (slot_id(saved), slot_id(current)) {
        (Some(saved), Some(current)) => {
            match (persisted_digest(saved), persisted_digest(current)) {
                (Some(saved), Some(current)) => saved == current,
                _ => saved == current,
            }
        }
        (None, None) if !saved.contains(':') && !current.contains(':') => saved == current,
        _ => false,
    }
}

impl ApprovalPolicy for FilePolicy {
    fn decide(&self, context: ApprovalContext<'_>) -> PolicyDecision {
        // The approval card for a tool without a path or input resource uses
        // this stable identity. Match that same value when applying an exact
        // saved rule; otherwise `always` would save a rule that never works.
        let identity = matches!(context.tool.access, WorkspaceAccess::None).then(|| match &context
            .tool
            .source
        {
            ToolSource::Local { tool_id } => format!("local:{tool_id}"),
            ToolSource::Mcp {
                server_id,
                tool_name,
            } => format!("mcp:{server_id}/{tool_name}"),
            ToolSource::Question { tool_id } => format!("question:{tool_id}"),
        });
        let fallback = if matches!(&context.tool.source, ToolSource::Local { tool_id } if tool_id == "skill" || tool_id.starts_with("linden_memory_"))
        {
            PolicyDecision::Allow
        } else {
            PolicyDecision::Ask
        };
        let decision = self.decide_for(
            &context.tool.action,
            context.authorized_path,
            context.input_resource.or(identity.as_deref()),
            context.approval_identity,
            fallback,
        );
        if context.tool.action == "linden_memory" && decision == PolicyDecision::Ask {
            return PolicyDecision::Allow;
        }
        decision
    }

    fn decide_external_directory(&self, scope_dir: &Path) -> PolicyDecision {
        self.decide_for(
            "external_directory",
            Some(scope_dir),
            None,
            None,
            PolicyDecision::Deny,
        )
    }
}

// Old permission rules use glob-like * and ? in action names, including
// service-scoped MCP actions such as oauth_fixture_*. Keep matching bounded
// and allocation-free; a later matching rule overrides an earlier wildcard.
pub(super) fn permission_pattern_matches(input: &str, pattern: &str) -> bool {
    let input: Vec<char> = input.chars().collect();
    let pattern: Vec<char> = pattern.chars().collect();
    let (mut input_index, mut pattern_index) = (0, 0);
    let (mut last_star, mut last_match) = (None, 0);
    while input_index < input.len() {
        if pattern_index < pattern.len()
            && (pattern[pattern_index] == '?' || pattern[pattern_index] == input[input_index])
        {
            input_index += 1;
            pattern_index += 1;
        } else if pattern_index < pattern.len() && pattern[pattern_index] == '*' {
            last_star = Some(pattern_index);
            last_match = input_index;
            pattern_index += 1;
        } else if let Some(star) = last_star {
            last_match += 1;
            input_index = last_match;
            pattern_index = star + 1;
        } else {
            return false;
        }
    }
    pattern[pattern_index..]
        .iter()
        .all(|character| *character == '*')
}

impl FilePolicy {
    #[cfg(all(test, feature = "coding"))]
    pub(super) fn unscoped(rules: Vec<(String, String, PolicyDecision)>) -> Self {
        Self(rules.into_iter().map(|(a, r, e)| (a, r, e, None)).collect())
    }

    pub(super) fn decide_for(
        &self,
        action_name: &str,
        path: Option<&Path>,
        input_resource: Option<&str>,
        approval_identity: Option<&str>,
        fallback: PolicyDecision,
    ) -> PolicyDecision {
        let mut decision = fallback;
        for (action, resource, effect, registration_id) in &self.0 {
            let action_matches = permission_pattern_matches(action_name, action);
            let resource_matches = resource == "*"
                || input_resource.is_some_and(|value| permission_pattern_matches(value, resource))
                || path.is_some_and(|path| {
                    resource
                        .strip_suffix("/*")
                        .is_some_and(|prefix| path.starts_with(Path::new(prefix)))
                        || permission_pattern_matches(&path.to_string_lossy(), resource)
                });
            let registration_matches = registration_id.as_deref().is_none_or(|saved| {
                approval_identity.is_some_and(|current| same_mcp_registration(saved, current))
            });
            if action_matches && resource_matches && registration_matches {
                decision = *effect;
            }
        }
        decision
    }
}

pub(super) fn session_file_policy(session: &SessionInfo) -> FilePolicy {
    let rules = session.permissions.as_ref().and_then(Value::as_array);
    FilePolicy(
        rules
            .into_iter()
            .flatten()
            .filter_map(|rule| {
                let action = rule.get("action")?.as_str()?;
                let resource = rule.get("resource")?.as_str()?;
                let effect = match rule.get("effect")?.as_str()? {
                    "allow" => PolicyDecision::Allow,
                    "ask" => PolicyDecision::Ask,
                    "deny" => PolicyDecision::Deny,
                    _ => return None,
                };
                // Missing scope preserves explicit host-authored rules.
                // A malformed present scope must never become unbound.
                let registration_id = rule
                    .get("registrationID")
                    .map(|value| value.as_str().unwrap_or("").to_owned());
                Some((
                    action.to_owned(),
                    resource.to_owned(),
                    effect,
                    registration_id,
                ))
            })
            .collect(),
    )
}

pub(super) fn granted_workspaces(
    session: &SessionInfo,
    chat_directory: &Path,
    host_grants: &PreSessionWorkGrants,
) -> Vec<(PathBuf, Uuid)> {
    // A Basic-authenticated session record (including a moved or restored
    // record) is a location, not proof that the user selected that folder.
    // Only the separate trusted host control channel may keep a grant alive.
    if matches!(session.mode, SessionMode::Chat | SessionMode::Unclassified) {
        return Vec::new();
    }
    let requested = Path::new(&session.directory);
    if requested.starts_with(chat_directory) {
        return Vec::new();
    }
    let Ok(current) = requested.canonicalize() else {
        return Vec::new();
    };
    if !current.is_dir()
        || chat_directory
            .canonicalize()
            .is_ok_and(|chat| current.starts_with(chat))
    {
        return Vec::new();
    }
    let Some(id) = host_grants.current_grant(&current) else {
        return Vec::new();
    };
    let mut roots = vec![(current, id)];
    let rules = session.permissions.as_ref().and_then(Value::as_array);
    for rule in rules.into_iter().flatten() {
        if rule.get("action").and_then(Value::as_str) != Some("external_directory")
            || rule.get("effect").and_then(Value::as_str) != Some("allow")
        {
            continue;
        }
        let Some(resource) = rule.get("resource").and_then(Value::as_str) else {
            continue;
        };
        let Some(path) = resource.strip_suffix("/*") else {
            continue;
        };
        let requested = Path::new(path);
        if !requested.is_absolute() {
            continue;
        }
        let Ok(canonical) = requested.canonicalize() else {
            continue;
        };
        if !canonical.is_dir() {
            continue;
        }
        let Some(id) = host_grants.current_grant(&canonical) else {
            continue;
        };
        if canonical.is_dir() && !roots.iter().any(|(root, _)| root == &canonical) {
            roots.push((canonical, id));
        }
        if roots.len() == 32 {
            break;
        }
    }
    roots
}

pub(super) fn granted_workspace_roots(
    session: &SessionInfo,
    chat_directory: &Path,
    host_grants: &PreSessionWorkGrants,
) -> Vec<PathBuf> {
    granted_workspaces(session, chat_directory, host_grants)
        .into_iter()
        .map(|(path, _)| path)
        .collect()
}

#[cfg(feature = "coding")]
pub(super) struct LiveWorkspacePolicy {
    pub(super) inner: FilePolicy,
    pub(super) host_grants: PreSessionWorkGrants,
    pub(super) roots: Vec<(PathBuf, Uuid)>,
    /// Office mode's conversation folder: core-owned, so it needs no host
    /// lease, and changes there are copies the user saves later, so they are
    /// not asked (office design §13.4).
    pub(super) owned: Option<PathBuf>,
}

#[cfg(feature = "coding")]
impl LiveWorkspacePolicy {
    pub(super) fn owns(&self, path: &Path) -> bool {
        self.owned
            .as_deref()
            .is_some_and(|root| path.starts_with(root))
    }

    pub(super) fn live_lease_root_for(&self, path: &Path) -> Option<(PathBuf, Uuid)> {
        if let Some((root, id)) = self
            .roots
            .iter()
            .filter(|(root, _)| path.starts_with(root))
            .max_by_key(|(root, _)| root.components().count())
        {
            return (self.host_grants.current_grant(root) == Some(*id))
                .then(|| (root.clone(), *id));
        }
        // A one-call external_directory approval may address a host-owned
        // root outside the session snapshot. ToolRouter persists this exact
        // lease ID in the approval payload, so a new turn segment cannot
        // consume the old answer after revoke/regrant or ancestor changes.
        path.ancestors().find_map(|ancestor| {
            self.host_grants
                .current_grant(ancestor)
                .map(|id| (ancestor.to_path_buf(), id))
        })
    }

    pub(super) fn current_lease_for(&self, path: &Path) -> Option<Uuid> {
        self.live_lease_root_for(path).map(|(_, id)| id)
    }

    pub(super) fn current_for(&self, path: &Path) -> bool {
        self.current_lease_for(path).is_some()
    }

    /// The host grants the folders a conversation works in, not every folder
    /// the model may touch: the user's answer to a path's
    /// `external_directory` request (or a rule the user chose) is the
    /// selection of its folder. Such a path is decided by those rules, and
    /// the folder opens only when the approved call executes
    /// (`select_for_approved_call`).
    pub(super) fn approval_selects_outside(&self, path: &Path) -> bool {
        self.host_grants.approval_selects()
            && !self.roots.iter().any(|(root, _)| path.starts_with(root))
    }
}

#[cfg(feature = "coding")]
impl ApprovalPolicy for LiveWorkspacePolicy {
    fn approval_binding_for_path(&self, path: &Path) -> Option<String> {
        if self.owns(path) {
            return None;
        }
        self.current_lease_for(path).map(|id| id.to_string())
    }

    fn acquire_execution_permit(
        &self,
        path: &Path,
        binding: Option<&str>,
    ) -> Result<Option<Box<dyn Send>>, &'static str> {
        if binding.is_none() && self.owns(path) {
            return Ok(None);
        }
        let Some(expected) = binding.and_then(|value| Uuid::parse_str(value).ok()) else {
            // An approved call outside the conversation's folders (see
            // `approval_selects_outside`): its folder opens for this call.
            if binding.is_none() && self.approval_selects_outside(path) {
                let folder = if path.is_dir() {
                    path
                } else {
                    path.parent().ok_or("workspace_access_denied")?
                };
                let folder = folder
                    .canonicalize()
                    .map_err(|_| "workspace_access_denied")?;
                return self
                    .host_grants
                    .select_for_approved_call(&folder)
                    .map(Some)
                    .ok_or("workspace_access_denied");
            }
            return Err("workspace_access_denied");
        };
        let (root, current) = self
            .live_lease_root_for(path)
            .ok_or("workspace_access_denied")?;
        if current != expected {
            return Err("workspace_access_denied");
        }
        self.host_grants
            .acquire_exact(&root, expected)
            .map(|permit| Some(Box::new(permit) as Box<dyn Send>))
            .ok_or("workspace_access_denied")
    }

    fn decide(&self, context: ApprovalContext<'_>) -> PolicyDecision {
        // Guard the known file backends by identity too. If a future edit
        // accidentally labels one as InputResource or None, it must not skip
        // the host grant check before reaching the backend.
        let file_backend = matches!(
            &context.tool.source,
            ToolSource::Local { tool_id }
                if linden_desktop_tools::is_file_tool(tool_id)
        );
        let path_access = !matches!(
            context.tool.access,
            WorkspaceAccess::None | WorkspaceAccess::InputResource { .. }
        );
        if path_access && context.authorized_path.is_some_and(|path| self.owns(path)) {
            return PolicyDecision::Allow;
        }
        if (file_backend || matches!(&context.tool.source, ToolSource::Local { .. }) && path_access)
            && !context
                .authorized_path
                .is_some_and(|path| self.current_for(path) || self.approval_selects_outside(path))
        {
            return PolicyDecision::Deny;
        }
        self.inner.decide(context)
    }

    fn decide_external_directory(&self, scope_dir: &Path) -> PolicyDecision {
        if self.owns(scope_dir) {
            return PolicyDecision::Allow;
        }
        if !self.current_for(scope_dir) && !self.approval_selects_outside(scope_dir) {
            return PolicyDecision::Deny;
        }
        self.inner.decide_external_directory(scope_dir)
    }
}

/// The shell a turn's tools may run: its leases and the background jobs it
/// starts.
#[cfg(feature = "coding")]
pub(super) struct ShellAccess<'a> {
    pub(super) leases: &'a ShellLeaseRegistry,
    pub(super) jobs: &'a ShellJobs,
}

/// Native question is available without folders. File tools are added only
/// when the current work location has a live host-owned directory grant.
pub(super) fn native_question_runtime(
    session: &SessionInfo,
    places: linden_server::ToolPlaces<'_>,
    chat_directory: &Path,
    memory_directory: &Path,
    skills_root: &Path,
    host_grants: &PreSessionWorkGrants,
    #[cfg(feature = "coding")] shell: ShellAccess<'_>,
) -> Result<ToolRuntime, String> {
    #[cfg(feature = "coding")]
    let conversation_folder = places.conversation_folder;
    // Chat mode uses no working folder, even when the conversation has them.
    let granted = if places.working_folders {
        granted_workspaces(session, chat_directory, host_grants)
    } else {
        Vec::new()
    };
    let roots = granted
        .iter()
        .map(|(path, _)| path.clone())
        .collect::<Vec<_>>();
    let policy = session_file_policy(session);
    let skill_root = skills_root.to_path_buf();
    let skill_grants = host_grants.clone();
    let skill_sources = granted.clone();
    let skill_lookup: linden_core::local_tools::SkillLookup = Arc::new(move |input| {
        let action = input
            .get("action")
            .and_then(Value::as_str)
            .ok_or(BackendFailure::InvalidInput)?;
        let held = skill_sources
            .iter()
            .filter_map(|(root, id)| {
                skill_grants
                    .acquire_exact(root, *id)
                    .map(|permit| (root.clone(), permit))
            })
            .collect::<Vec<_>>();
        let projects = held
            .iter()
            .map(|(root, _)| root.clone())
            .collect::<Vec<_>>();
        let skills = linden_skills::discover(&skill_root, &projects)
            .skills
            .into_iter()
            .filter(|skill| skill.autoinvoke != Some(false))
            .collect::<Vec<_>>();
        match action {
            "list" => Ok(
                serde_json::json!({"skills": skills.iter().map(|skill| serde_json::json!({"id":skill.id,"name":skill.name,"description":skill.description})).collect::<Vec<_>>() }),
            ),
            "read" => {
                let id = input
                    .get("id")
                    .and_then(Value::as_str)
                    .ok_or(BackendFailure::InvalidInput)?;
                let skill = skills
                    .iter()
                    .find(|skill| skill.id == id)
                    .ok_or(BackendFailure::Reported("skill_not_found"))?;
                Ok(serde_json::json!({"id":skill.id,"name":skill.name,"content":skill.content}))
            }
            _ => Err(BackendFailure::InvalidInput),
        }
    });
    if session.mode == SessionMode::Unclassified {
        return Err("Core session mode is unclassified".to_owned());
    }
    // A conversation that just got its first folder is still at the chat
    // location until its queued move applies; it keeps the chat tools.
    if places.working_folders
        && session.mode == SessionMode::Work
        && roots.is_empty()
        && !Path::new(&session.directory).starts_with(chat_directory)
    {
        return Err("Work directory lease is unavailable".to_owned());
    }
    // Without the coding features there are no work folders and no file or
    // shell tools; every conversation gets the chat tools.
    #[cfg(not(feature = "coding"))]
    {
        if session.mode == SessionMode::Work {
            return Err("This build has no coding features".to_owned());
        }
        let (router, definitions) = linden_core::local_tools::chat_tool_router(
            memory_directory,
            policy,
            Some(skill_lookup),
        )
        .map_err(|error| format!("{error:?}"))?;
        ToolRuntime::from_router(router, definitions).map_err(str::to_owned)
    }
    #[cfg(feature = "coding")]
    if roots.is_empty() && conversation_folder.is_none() {
        let (router, definitions) = linden_core::local_tools::chat_tool_router(
            memory_directory,
            policy,
            Some(skill_lookup),
        )
        .map_err(|error| format!("{error:?}"))?;
        ToolRuntime::from_router(router, definitions).map_err(str::to_owned)
    } else {
        let shell = granted.first().and_then(|(root, host_id)| {
            let lease = shell.leases.lease_for(&host_id.to_string(), root)?;
            // A missing or invalid host-selected Git leaves model shell
            // unavailable; the sandbox must not substitute /usr/bin/git.
            let environment = ShellEnvironment::from_host_snapshot("{}").ok()?;
            let runner = ShellRunner::from_lease(lease, environment);
            Some(if places.script {
                runner.with_output_limit(linden_desktop_tools::shell::SCRIPT_OUTPUT_BYTES)
            } else {
                runner.with_jobs(SessionJobs::new(shell.jobs.clone(), session.id.clone()))
            })
        });
        let policy = LiveWorkspacePolicy {
            inner: policy,
            host_grants: host_grants.clone(),
            roots: granted,
            owned: conversation_folder.map(Path::to_path_buf),
        };
        // Relative paths resolve from the first root: the main working
        // folder, or the conversation folder when there is none.
        let roots = roots
            .into_iter()
            .chain(conversation_folder.map(Path::to_path_buf))
            .collect::<Vec<_>>();
        let (router, definitions) = linden_core::local_tools::desktop_tool_router(
            memory_directory,
            roots,
            policy,
            shell,
            Some(skill_lookup),
        )
        .map_err(|error| error.to_string())?;
        ToolRuntime::from_router(router, definitions).map_err(str::to_owned)
    }
}
