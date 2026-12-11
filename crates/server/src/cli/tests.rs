use super::*;
use linden_tool_api::{NeverCancel, ResolvedRequest, ToolCall, ToolExecutor, ToolOutcome};
use linden_tool_router::{ToolDefinition as Route, ToolSource, WorkspaceAccess};
use serde_json::{json, Map};

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn model_git_reads_are_not_registered_even_with_host_work_root_lease() {
    let fixture = tempfile::tempdir().unwrap();
    let work = fixture.path().join("work");
    std::fs::create_dir(&work).unwrap();
    let grants = PreSessionWorkGrants::default();
    let lease_id = Uuid::new_v4();
    let _guard = grants.grant_with_id(&work, lease_id).unwrap();
    let policy = LiveWorkspacePolicy {
        inner: FilePolicy::unscoped(vec![("*".into(), "*".into(), PolicyDecision::Allow)]),
        host_grants: grants,
        owned: None,
        roots: vec![(work.clone(), lease_id)],
    };
    let (mut router, definitions) = linden_core::local_tools::desktop_tool_router(
        fixture.path().join("memory"),
        [work],
        policy,
        None,
        None,
    )
    .unwrap();
    for name in ["git_status", "git_diff"] {
        assert!(!definitions.iter().any(|definition| definition.name == name));
        let input = if name == "git_diff" {
            json!({"path":".","mode":"working"})
        } else {
            json!({"path":"."})
        };
        let call = ToolCall {
            id: format!("call-{name}"),
            name: name.into(),
            input,
        };
        assert_eq!(
            router.execute(&call, None, &NeverCancel).unwrap(),
            ToolOutcome::Failed("tool_not_registered".into())
        );
    }
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn conversation_folder_changes_need_no_lease_and_no_question() {
    let fixture = tempfile::tempdir().unwrap();
    let folder = fixture.path().join("conversation").join("files");
    std::fs::create_dir_all(&folder).unwrap();
    let folder = folder.canonicalize().unwrap();
    let policy = LiveWorkspacePolicy {
        inner: FilePolicy::unscoped(vec![("*".into(), "*".into(), PolicyDecision::Ask)]),
        host_grants: PreSessionWorkGrants::default(),
        owned: Some(folder.clone()),
        roots: Vec::new(),
    };
    let (mut router, _) = linden_core::local_tools::desktop_tool_router(
        fixture.path().join("memory"),
        [folder.clone()],
        policy,
        None,
        None,
    )
    .unwrap();
    let call = ToolCall {
        id: "call-create".into(),
        name: "linden_document_create".into(),
        input: json!({"path": folder.join("summary.docx"), "markdown": "# Summary"}),
    };
    let outcome = router.execute(&call, None, &NeverCancel).unwrap();
    assert!(matches!(outcome, ToolOutcome::Complete(_)), "{outcome:?}");
    assert!(folder.join("summary.docx").is_file());

    // Outside it the usual rules apply: with no folder granted, refused.
    let outside = fixture.path().join("outside.docx");
    let call = ToolCall {
        id: "call-outside".into(),
        name: "linden_document_create".into(),
        input: json!({"path": outside, "markdown": "# Outside"}),
    };
    let outcome = router.execute(&call, None, &NeverCancel).unwrap();
    assert_eq!(outcome, ToolOutcome::Failed("approval_denied".into()));
    assert!(!outside.exists());
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
fn leased_shell_router(
    memory: &Path,
    work: &Path,
    grants: &PreSessionWorkGrants,
    registry: &ShellLeaseRegistry,
) -> linden_core::local_tools::DesktopToolRouter<LiveWorkspacePolicy> {
    let host_id = grants.current_grant(work).unwrap();
    let lease = registry.lease_for(&host_id.to_string(), work).unwrap();
    let runner = ShellRunner::from_lease(
        lease,
        ShellEnvironment::from_host_snapshot_with_git("{}", Path::new("/usr/bin/git")).unwrap(),
    );
    let policy = LiveWorkspacePolicy {
        inner: FilePolicy::unscoped(vec![("*".into(), "*".into(), PolicyDecision::Allow)]),
        host_grants: grants.clone(),
        owned: None,
        roots: vec![(work.to_path_buf(), host_id)],
    };
    let (router, definitions) = linden_core::local_tools::desktop_tool_router(
        memory,
        [work.to_path_buf()],
        policy,
        Some(runner),
        None,
    )
    .unwrap();
    assert!(definitions.iter().any(|item| item.name == "shell"));
    router
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn model_shell_requires_exact_once_card_and_fresh_host_and_shell_leases() {
    let fixture = tempfile::tempdir().unwrap();
    let work = fixture.path().join("work");
    std::fs::create_dir(&work).unwrap();
    let grants = PreSessionWorkGrants::default();
    let host_id = Uuid::new_v4();
    let guard = grants.grant_with_id(&work, host_id).unwrap();
    let registry = ShellLeaseRegistry::default();
    registry
        .grant(&host_id.to_string(), &work, guard.directory_identity())
        .unwrap();
    let mut router = leased_shell_router(fixture.path(), &work, &grants, &registry);
    let call = ToolCall {
        id: "call-shell".into(),
        name: "shell".into(),
        input: json!({"command":"printf approved > marker","timeout":2000}),
    };
    assert!(router.requires_attempt_guard(&call));
    let ToolOutcome::Pause { kind, payload } = router.execute(&call, None, &NeverCancel).unwrap()
    else {
        panic!("even a wildcard allow must ask for an exact shell card");
    };
    assert_eq!(kind, linden_tool_api::RequestKind::Permission);
    assert_eq!(payload["shellCommand"], "printf approved > marker");
    assert_eq!(payload["shellTimeoutMs"], 2000);
    assert_eq!(payload["shellRoot"], work.to_string_lossy().as_ref());
    assert_eq!(payload["workspaceLeaseID"], host_id.to_string());
    assert!(payload["shellLeaseID"].is_string());
    let answer = ResolvedRequest {
        kind,
        request_payload: payload.clone(),
        response: json!({"decision":"once"}),
    };
    let mut rejected = answer.clone();
    rejected.response = json!({"decision":"reject"});
    assert_eq!(
        router
            .execute(&call, Some(&rejected), &NeverCancel)
            .unwrap(),
        ToolOutcome::Failed("approval_denied".into())
    );
    let mut changed = call.clone();
    changed.input["command"] = json!("printf changed > marker");
    assert_eq!(
        router
            .execute(&changed, Some(&answer), &NeverCancel)
            .unwrap(),
        ToolOutcome::Failed("stale_shell_approval".into())
    );
    let mut broad = answer.clone();
    broad.response = json!({"decision":"allow"});
    assert_eq!(
        router.execute(&call, Some(&broad), &NeverCancel).unwrap(),
        ToolOutcome::Failed("approval_denied".into())
    );
    let mut background = call.clone();
    background.input["background"] = json!(true);
    assert_eq!(
        router.execute(&background, None, &NeverCancel).unwrap(),
        ToolOutcome::Failed("invalid_tool_input".into())
    );
    assert!(!work.join("marker").exists());
    let result = router.execute(&call, Some(&answer), &NeverCancel).unwrap();
    assert!(matches!(result, ToolOutcome::Complete(ref value) if value["exit"] == 0));
    assert_eq!(
        std::fs::read_to_string(work.join("marker")).unwrap(),
        "approved"
    );

    registry.revoke_and_wait(&host_id.to_string());
    drop(guard);
    assert_eq!(
        router.execute(&call, Some(&answer), &NeverCancel).unwrap(),
        ToolOutcome::Failed("workspace_access_denied".into())
    );
    let renewed = grants.grant_with_id(&work, host_id).unwrap();
    registry
        .grant(&host_id.to_string(), &work, renewed.directory_identity())
        .unwrap();
    let mut newer = leased_shell_router(fixture.path(), &work, &grants, &registry);
    assert_eq!(
        newer.execute(&call, Some(&answer), &NeverCancel).unwrap(),
        ToolOutcome::Failed("stale_shell_approval".into())
    );
    drop(renewed);
    registry.revoke_and_wait(&host_id.to_string());
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn revoking_host_root_cancels_active_model_shell_before_releasing_grant() {
    use std::time::{Duration, Instant};

    let fixture = tempfile::tempdir().unwrap();
    let work = fixture.path().join("work");
    std::fs::create_dir(&work).unwrap();
    let grants = PreSessionWorkGrants::default();
    let host_id = Uuid::new_v4();
    let guard = grants.grant_with_id(&work, host_id).unwrap();
    let registry = ShellLeaseRegistry::default();
    registry
        .grant(&host_id.to_string(), &work, guard.directory_identity())
        .unwrap();
    let mut router = leased_shell_router(fixture.path(), &work, &grants, &registry);
    let call = ToolCall {
        id: "call-revoked-shell".into(),
        name: "shell".into(),
        input: json!({
            "command":"printf started > started; sleep 30; printf late > late",
            "timeout":60000
        }),
    };
    let ToolOutcome::Pause { kind, payload } = router.execute(&call, None, &NeverCancel).unwrap()
    else {
        panic!("shell must request exact approval");
    };
    let answer = ResolvedRequest {
        kind,
        request_payload: payload,
        response: json!({"decision":"once"}),
    };
    let worker = std::thread::spawn(move || router.execute(&call, Some(&answer), &NeverCancel));
    let deadline = Instant::now() + Duration::from_secs(5);
    while !work.join("started").exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        work.join("started").exists(),
        "sandbox command did not start"
    );
    guard.begin_revoke();
    assert!(grants.acquire_exact(&work, host_id).is_none());
    registry.revoke_and_wait(&host_id.to_string());
    drop(guard);
    let outcome = worker.join().unwrap();
    assert!(matches!(outcome, Err(_) | Ok(ToolOutcome::Failed(_))));
    assert!(!work.join("late").exists());
    assert!(grants.current_grant(&work).is_none());
}

fn session(directory: &Path, permissions: Value) -> SessionInfo {
    SessionInfo {
        mode: linden_session_store::SessionMode::Work,
        id: "ses_fixture".into(),
        parent_id: None,
        directory: directory.to_string_lossy().into_owned(),
        title: None,
        permissions: Some(permissions),
        metadata: None,
        created_at_ms: 0,
        updated_at_ms: 0,
        staged_revert: false,
    }
}

#[test]
fn poisoned_private_mcp_mutation_barrier_fails_closed() {
    let barrier = std::sync::Arc::new(std::sync::RwLock::new(()));
    let poison = barrier.clone();
    assert!(std::thread::spawn(move || {
        let _held = poison.write().unwrap();
        panic!("test-only poisoned mutation barrier");
    })
    .join()
    .is_err());
    assert!(!private_mcp_completion_allowed(
        &barrier,
        &CancellationToken::new(),
        &NeverCancel,
        || true,
    ));
}

#[test]
fn host_mcp_reads_only_named_account_jsonc() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().canonicalize().unwrap();
    let config = root.join("config");
    let directory = config.join("linden");
    fs::create_dir_all(&directory).unwrap();
    fs::write(
        directory.join("linden.jsonc"),
        r#"{ // host-owned account fixture
            "mcp": {"servers": {
                "fixture": {
                    "type": "local",
                    "command": ["fixture-mcp"],
                    "codemode": true,
                }
            }}
        }"#,
    )
    .unwrap();
    let entries = host_mcp_services(&config).unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries["fixture"]["codemode"], true);
    assert!(host_mcp_services(&root.join("elsewhere"))
        .unwrap()
        .is_empty());
    assert!(host_mcp_services(Path::new("relative/config")).is_err());
}

#[test]
fn host_mcp_rejects_invalid_config_without_disclosing_content() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().canonicalize().unwrap();
    let directory = root.join("config/linden");
    fs::create_dir_all(&directory).unwrap();
    let file = directory.join("linden.jsonc");
    fs::write(&file, r#"{"mcp":{"servers":[]}}"#).unwrap();
    let error = host_mcp_services(&root.join("config")).unwrap_err();
    assert_eq!(error.to_string(), "account MCP config is invalid");
    fs::write(
        &file,
        r#"{"mcp":{"servers":{"fixture":{"headers":{"Authorization":"fixture-secret"}}}}}"#,
    )
    .unwrap();
    let entries = host_mcp_services(&root.join("config")).unwrap();
    assert_eq!(entries.len(), 1);
}

#[cfg(unix)]
#[test]
fn host_mcp_rejects_symlinked_config_file_and_directory() {
    use std::os::unix::fs::symlink;
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().canonicalize().unwrap();
    let outside = root.join("outside");
    fs::create_dir(&outside).unwrap();
    fs::write(outside.join("foreign.jsonc"), r#"{"mcp":{"servers":{}}}"#).unwrap();
    let directory = root.join("config/linden");
    fs::create_dir_all(&directory).unwrap();
    symlink(
        outside.join("foreign.jsonc"),
        directory.join("linden.jsonc"),
    )
    .unwrap();
    assert!(host_mcp_services(&root.join("config")).is_err());
    fs::remove_file(directory.join("linden.jsonc")).unwrap();
    fs::remove_dir(&directory).unwrap();
    symlink(&outside, &directory).unwrap();
    assert!(host_mcp_services(&root.join("config")).is_err());
}

#[cfg(unix)]
#[test]
fn file_tools_need_live_host_workspace_grants_even_for_saved_sessions() {
    let root = tempfile::tempdir().unwrap();
    let work = root.path().join("work");
    let other = root.path().join("other");
    std::fs::create_dir(&work).unwrap();
    std::fs::create_dir(&other).unwrap();
    let grants = PreSessionWorkGrants::default();
    let work_session = session(
        &work,
        json!([
            {"action":"*","resource":"*","effect":"allow"},
            {"action":"external_directory","resource":format!("{}/*",other.display()),"effect":"allow"},
        ]),
    );
    // An HTTP-created/restored session and its allow rules are only
    // stored metadata. They never manufacture a filesystem capability.
    assert!(granted_workspace_roots(&work_session, &other, &grants).is_empty());
    let work_guard = grants.grant(&work).unwrap();
    assert_eq!(
        granted_workspace_roots(&work_session, &other, &grants),
        vec![work.clone()]
    );
    let external_guard = grants.grant(&other).unwrap();
    assert_eq!(
        granted_workspace_roots(&work_session, &other, &grants),
        vec![work.clone(), other.clone()]
    );
    let chat = session(
        &work,
        json!([{"action":"*","resource":"*","effect":"allow"}]),
    );
    assert!(granted_workspace_roots(&chat, &work, &grants).is_empty());
    drop(external_guard);
    assert_eq!(
        granted_workspace_roots(&work_session, &other, &grants),
        vec![work.clone()]
    );
    drop(work_guard);
    assert!(granted_workspace_roots(&work_session, &other, &grants).is_empty());
}

#[cfg(unix)]
#[test]
fn core_chat_never_borrows_same_directory_work_lease_and_work_never_downgrades() {
    let root = tempfile::tempdir().unwrap();
    let work = root.path().join("work");
    let chat_home = root.path().join("chat-home");
    let memory = root.path().join("memory");
    fs::create_dir(&work).unwrap();
    fs::create_dir(&chat_home).unwrap();
    let grants = PreSessionWorkGrants::default();
    let shell = ShellLeaseRegistry::default();
    let jobs = ShellJobs::new(std::env::temp_dir().join("linden-unused-jobs"));
    let mut chat = session(&work, json!([]));
    chat.mode = SessionMode::Chat;
    let mut working = session(&work, json!([]));
    working.mode = SessionMode::Work;
    let mut unknown = session(&work, json!([]));
    unknown.mode = SessionMode::Unclassified;
    assert!(granted_workspace_roots(&chat, &chat_home, &grants).is_empty());
    assert!(native_question_runtime(
        &chat,
        linden_server::ToolPlaces {
            conversation_folder: None,
            working_folders: true,
            script: false
        },
        &chat_home,
        &memory,
        &memory.join("skills"),
        &grants,
        ShellAccess {
            leases: &shell,
            jobs: &jobs,
        }
    )
    .is_ok());
    assert_eq!(
        native_question_runtime(
            &working,
            linden_server::ToolPlaces {
                conversation_folder: None,
                working_folders: true,
                script: false
            },
            &chat_home,
            &memory,
            &memory.join("skills"),
            &grants,
            ShellAccess {
                leases: &shell,
                jobs: &jobs,
            }
        )
        .err()
        .as_deref(),
        Some("Work directory lease is unavailable")
    );
    assert_eq!(
        native_question_runtime(
            &unknown,
            linden_server::ToolPlaces {
                conversation_folder: None,
                working_folders: true,
                script: false
            },
            &chat_home,
            &memory,
            &memory.join("skills"),
            &grants,
            ShellAccess {
                leases: &shell,
                jobs: &jobs,
            }
        )
        .err()
        .as_deref(),
        Some("Core session mode is unclassified")
    );
    let lease = grants.grant(&work).unwrap();
    assert!(granted_workspace_roots(&chat, &chat_home, &grants).is_empty());
    assert_eq!(
        granted_workspace_roots(&working, &chat_home, &grants),
        vec![work]
    );
    assert!(native_question_runtime(
        &chat,
        linden_server::ToolPlaces {
            conversation_folder: None,
            working_folders: true,
            script: false
        },
        &chat_home,
        &memory,
        &memory.join("skills"),
        &grants,
        ShellAccess {
            leases: &shell,
            jobs: &jobs,
        }
    )
    .is_ok());
    assert!(native_question_runtime(
        &working,
        linden_server::ToolPlaces {
            conversation_folder: None,
            working_folders: true,
            script: false
        },
        &chat_home,
        &memory,
        &memory.join("skills"),
        &grants,
        ShellAccess {
            leases: &shell,
            jobs: &jobs,
        }
    )
    .is_ok());
    drop(lease);
    assert_eq!(
        native_question_runtime(
            &working,
            linden_server::ToolPlaces {
                conversation_folder: None,
                working_folders: true,
                script: false
            },
            &chat_home,
            &memory,
            &memory.join("skills"),
            &grants,
            ShellAccess {
                leases: &shell,
                jobs: &jobs,
            }
        )
        .err()
        .as_deref(),
        Some("Work directory lease is unavailable")
    );
}

#[cfg(unix)]
#[test]
fn persisted_session_directory_needs_a_fresh_host_lease_after_restart() {
    let root = tempfile::tempdir().unwrap();
    let work = root.path().join("work");
    let chat = root.path().join("chat");
    std::fs::create_dir(&work).unwrap();
    std::fs::create_dir(&chat).unwrap();
    let database = root.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&database).unwrap();
    store
        .create_core_session(
            linden_session_store::CreateSession {
                id: "ses_saved_work".into(),
                parent_id: None,
                directory: Some(work.to_string_lossy().into_owned()),
                title: None,
                permissions: None,
                metadata: None,
                now_ms: 1,
            },
            Some((
                &linden_session_store::SessionWorkspace {
                    folders: vec![work.to_string_lossy().into_owned()],
                    ..Default::default()
                },
                &json!([{"action":"*","resource":"*","effect":"allow"}]),
            )),
        )
        .unwrap();
    drop(store);
    let reopened = SessionStore::open(&database).unwrap();
    let persisted = reopened.get_session("ses_saved_work").unwrap().unwrap();
    let grants = PreSessionWorkGrants::default();
    assert!(granted_workspace_roots(&persisted, &chat, &grants).is_empty());
    let lease = grants.grant(&work).unwrap();
    assert_eq!(
        granted_workspace_roots(&persisted, &chat, &grants),
        vec![work.clone()]
    );
    drop(lease);
    assert!(granted_workspace_roots(&persisted, &chat, &grants).is_empty());
}

#[cfg(unix)]
#[test]
fn session_location_never_grants_work_roots() {
    let root = tempfile::tempdir().unwrap();
    let work = root.path().join("work");
    let extra = root.path().join("extra");
    let chat = root.path().join("chat");
    for directory in [&work, &extra, &chat] {
        std::fs::create_dir(directory).unwrap();
    }
    let database = root.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&database).unwrap();
    store
        .create_core_session(
            linden_session_store::CreateSession {
                id: "ses_old_host".into(),
                parent_id: None,
                directory: Some(work.to_string_lossy().into_owned()),
                title: None,
                permissions: None,
                metadata: None,
                now_ms: 1,
            },
            Some((
                &linden_session_store::SessionWorkspace {
                    folders: vec![work.to_string_lossy().into_owned()],
                    ..Default::default()
                },
                &json!([
                    {"action":"*","resource":"*","effect":"allow"},
                    {"action":"external_directory","resource":format!("{}/*", extra.display()),"effect":"allow"}
                ]),
            )),
        )
        .unwrap();
    let mut session = store.get_session("ses_old_host").unwrap().unwrap();
    let grants = PreSessionWorkGrants::default();
    assert!(granted_workspace_roots(&session, &chat, &grants).is_empty());
    let work_grant = grants.grant(&work).unwrap();
    let extra_grant = grants.grant(&extra).unwrap();
    assert_eq!(
        granted_workspace_roots(&session, &chat, &grants),
        vec![work.clone(), extra.clone()]
    );
    drop(extra_grant);
    assert_eq!(
        granted_workspace_roots(&session, &chat, &grants),
        vec![work.clone()]
    );
    drop(work_grant);
    assert!(granted_workspace_roots(&session, &chat, &grants).is_empty());
    assert!(grants.current_grant(root.path()).is_none());
    session.directory = chat.to_string_lossy().into_owned();
    session.permissions = None;
    assert!(granted_workspace_roots(&session, &chat, &grants).is_empty());
    assert!(grants.current_grant(&chat).is_none());
}

#[cfg(unix)]
#[test]
fn model_file_policy_denies_after_revoke_and_old_snapshot_stays_revoked() {
    let root = tempfile::tempdir().unwrap();
    let work = root.path().join("work");
    std::fs::create_dir(&work).unwrap();
    let grants = PreSessionWorkGrants::default();
    let guard = grants.grant(&work).unwrap();
    let id = grants.current_grant(&work).unwrap();
    let policy = LiveWorkspacePolicy {
        inner: FilePolicy::unscoped(vec![("read".into(), "*".into(), PolicyDecision::Allow)]),
        host_grants: grants.clone(),
        owned: None,
        roots: vec![(work.clone(), id)],
    };
    let route = Route {
        model_name: "read".into(),
        action: "read".into(),
        source: ToolSource::Local {
            tool_id: "read".into(),
        },
        access: WorkspaceAccess::ExistingPath {
            argument: "filePath".into(),
        },
    };
    let input = Map::new();
    let file = work.join("note.txt");
    let check = || {
        policy.decide(ApprovalContext {
            tool: &route,
            input: &input,
            authorized_path: Some(&file),
            input_resource: None,
            approval_identity: None,
        })
    };
    assert_eq!(check(), PolicyDecision::Allow);
    let mislabeled_document = Route {
        model_name: "linden_document_read".into(),
        action: "read".into(),
        source: ToolSource::Local {
            tool_id: "linden_document_read".into(),
        },
        access: WorkspaceAccess::InputResource {
            argument: "path".into(),
        },
    };
    assert_eq!(
        policy.decide(ApprovalContext {
            tool: &mislabeled_document,
            input: &input,
            authorized_path: None,
            input_resource: Some(file.to_str().unwrap()),
            approval_identity: None,
        }),
        PolicyDecision::Deny
    );
    drop(guard);
    assert_eq!(check(), PolicyDecision::Deny);
    let newer = grants.grant(&work).unwrap();
    assert_ne!(grants.current_grant(&work), Some(id));
    assert_eq!(check(), PolicyDecision::Deny);
    drop(newer);
}

#[cfg(unix)]
fn leased_desktop_router(
    memory: &Path,
    work: &Path,
    grants: &PreSessionWorkGrants,
    rules: Vec<(String, String, PolicyDecision)>,
) -> linden_core::local_tools::DesktopToolRouter<LiveWorkspacePolicy> {
    let work_id = grants.current_grant(work).expect("work lease exists");
    let policy = LiveWorkspacePolicy {
        inner: FilePolicy::unscoped(rules),
        host_grants: grants.clone(),
        owned: None,
        roots: vec![(work.to_path_buf(), work_id)],
    };
    linden_core::local_tools::desktop_tool_router(
        memory.to_path_buf(),
        [work.to_path_buf()],
        policy,
        None,
        None,
    )
    .unwrap()
    .0
}

#[cfg(unix)]
#[test]
fn with_a_host_channel_an_approved_outside_call_opens_its_folder_for_that_call() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let (work, outside, chat) = (root.join("work"), root.join("outside"), root.join("chat"));
    for directory in [&work, &outside, &chat] {
        std::fs::create_dir(directory).unwrap();
    }
    let note = outside.join("note.txt");
    std::fs::write(&note, "outside").unwrap();
    let grants = PreSessionWorkGrants::default();
    let lease = grants.grant(&work).unwrap();
    let policy = LiveWorkspacePolicy {
        inner: FilePolicy::unscoped(Vec::new()),
        host_grants: grants.clone(),
        owned: None,
        roots: vec![(work.clone(), lease.id())],
    };
    // Without call selection (no channel, no host) nothing outside opens.
    assert!(policy.acquire_execution_permit(&note, None).is_err());
    grants.enable_call_selection(&chat);
    let permit = policy.acquire_execution_permit(&note, None).unwrap();
    assert!(grants.current_grant(&outside).is_some());
    drop(permit);
    assert_eq!(
        grants.current_grant(&outside),
        None,
        "open for the call only"
    );
    // A folder the host granted itself stays granted after the call.
    let host = grants.grant(&outside).unwrap();
    drop(policy.acquire_execution_permit(&note, None).unwrap());
    assert_eq!(grants.current_grant(&outside), Some(host.id()));
    // The private chat folder never opens.
    assert!(policy
        .acquire_execution_permit(&chat.join("note.txt"), None)
        .is_err());
}

#[cfg(unix)]
fn once(payload: Value, kind: linden_tool_api::RequestKind) -> ResolvedRequest {
    ResolvedRequest {
        kind,
        response: json!({"decision":"once"}),
        request_payload: payload,
    }
}

#[cfg(unix)]
#[test]
fn file_tool_holds_host_lease_until_backend_io_finishes() {
    use linden_tool_api::Cancellation;
    use linden_tool_router::{BackendFailure, LocalBackend, ToolRouter};
    use std::sync::mpsc;
    use std::thread;
    use std::time::{Duration, Instant};

    struct WaitingWrite {
        entered: mpsc::Sender<()>,
        proceed: mpsc::Receiver<()>,
    }

    impl LocalBackend for WaitingWrite {
        fn invoke(
            &mut self,
            _tool_id: &str,
            _input: &Map<String, Value>,
            authorized_path: Option<&Path>,
            _cancel: &dyn Cancellation,
        ) -> Result<Value, BackendFailure> {
            self.entered.send(()).unwrap();
            self.proceed.recv().unwrap();
            std::fs::write(authorized_path.unwrap(), "written").unwrap();
            Ok(json!({"ok":true}))
        }
    }

    let root = tempfile::tempdir().unwrap();
    let work = root.path().join("work");
    std::fs::create_dir(&work).unwrap();
    let target = work.join("out.txt");
    let grants = PreSessionWorkGrants::default();
    let guard = grants.grant(&work).unwrap();
    let id = grants.current_grant(&work).unwrap();
    let policy = LiveWorkspacePolicy {
        inner: FilePolicy::unscoped(vec![("write".into(), "*".into(), PolicyDecision::Allow)]),
        host_grants: grants.clone(),
        owned: None,
        roots: vec![(work.clone(), id)],
    };
    let (entered_tx, entered_rx) = mpsc::channel();
    let (proceed_tx, proceed_rx) = mpsc::channel();
    let mut router = ToolRouter::with_policy(
        WaitingWrite {
            entered: entered_tx,
            proceed: proceed_rx,
        },
        linden_core::local_tools::NoMcp,
        policy,
    );
    router.set_workspace_roots([work.clone()]).unwrap();
    router
        .register_local(
            "write",
            "write",
            "write",
            WorkspaceAccess::CreatablePath {
                argument: "path".into(),
            },
        )
        .unwrap();
    let call = ToolCall {
        id: "write_under_lease".into(),
        name: "write".into(),
        input: json!({"path":target}),
    };
    let worker = thread::spawn(move || router.execute(&call, None, &NeverCancel));
    entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();

    let (revoking_tx, revoking_rx) = mpsc::channel();
    let (revoked_tx, revoked_rx) = mpsc::channel();
    let revoker = thread::spawn(move || {
        revoking_tx.send(()).unwrap();
        drop(guard);
        revoked_tx.send(()).unwrap();
    });
    revoking_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    let deadline = Instant::now() + Duration::from_secs(2);
    while grants.current_grant(&work).is_some() && Instant::now() < deadline {
        thread::yield_now();
    }
    assert_eq!(grants.current_grant(&work), None);
    assert!(
        revoked_rx.recv_timeout(Duration::from_millis(30)).is_err(),
        "host revocation must wait until the backend finishes I/O"
    );
    proceed_tx.send(()).unwrap();
    assert!(matches!(
        worker.join().unwrap(),
        Ok(ToolOutcome::Complete(_))
    ));
    revoked_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    revoker.join().unwrap();
    assert_eq!(std::fs::read_to_string(target).unwrap(), "written");
    assert!(grants.acquire_exact(&work, id).is_none());
}

#[cfg(unix)]
#[test]
fn document_tool_holds_requested_and_resolved_host_leases() {
    use linden_tool_api::Cancellation;
    use linden_tool_router::{BackendFailure, LocalBackend, ToolRouter};
    use std::os::unix::fs::symlink;
    use std::sync::mpsc;
    use std::thread;
    use std::time::{Duration, Instant};

    struct WaitingRead {
        entered: mpsc::Sender<()>,
        proceed: mpsc::Receiver<()>,
    }

    impl LocalBackend for WaitingRead {
        fn invoke(
            &mut self,
            _tool_id: &str,
            _input: &Map<String, Value>,
            authorized_path: Option<&Path>,
            _cancel: &dyn Cancellation,
        ) -> Result<Value, BackendFailure> {
            self.entered.send(()).unwrap();
            self.proceed.recv().unwrap();
            let text = std::fs::read_to_string(authorized_path.unwrap()).unwrap();
            Ok(json!({"text":text}))
        }

        fn invoke_external(
            &mut self,
            tool_id: &str,
            input: &Map<String, Value>,
            authorized_path: &Path,
            _scope_dir: &Path,
            cancel: &dyn Cancellation,
        ) -> Result<Value, BackendFailure> {
            self.invoke(tool_id, input, Some(authorized_path), cancel)
        }
    }

    let root = tempfile::tempdir().unwrap();
    let work = root.path().join("work");
    let external = root.path().join("external");
    std::fs::create_dir(&work).unwrap();
    std::fs::create_dir(&external).unwrap();
    let target = external.join("note.txt");
    std::fs::write(&target, "external").unwrap();
    let alias = work.join("alias.txt");
    symlink(&target, &alias).unwrap();
    let grants = PreSessionWorkGrants::default();
    let work_guard = grants.grant(&work).unwrap();
    let external_guard = grants.grant(&external).unwrap();
    let work_id = grants.current_grant(&work).unwrap();
    let external_id = grants.current_grant(&external).unwrap();
    let policy = LiveWorkspacePolicy {
        inner: FilePolicy::unscoped(vec![
            ("read".into(), "*".into(), PolicyDecision::Allow),
            (
                "external_directory".into(),
                "*".into(),
                PolicyDecision::Allow,
            ),
        ]),
        host_grants: grants.clone(),
        owned: None,
        roots: vec![(work.clone(), work_id)],
    };
    let (entered_tx, entered_rx) = mpsc::channel();
    let (proceed_tx, proceed_rx) = mpsc::channel();
    let mut router = ToolRouter::with_policy(
        WaitingRead {
            entered: entered_tx,
            proceed: proceed_rx,
        },
        linden_core::local_tools::NoMcp,
        policy,
    );
    router.set_workspace_roots([work.clone()]).unwrap();
    router
        .register_local(
            "document",
            "document",
            "read",
            WorkspaceAccess::ExistingPathTwoStage {
                argument: "path".into(),
            },
        )
        .unwrap();
    let call = ToolCall {
        id: "document_under_leases".into(),
        name: "document".into(),
        input: json!({"path":alias}),
    };
    let worker = thread::spawn(move || router.execute(&call, None, &NeverCancel));
    entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();

    let (revoked_tx, revoked_rx) = mpsc::channel();
    let work_done = revoked_tx.clone();
    let work_revoker = thread::spawn(move || {
        drop(work_guard);
        work_done.send("work").unwrap();
    });
    let external_revoker = thread::spawn(move || {
        drop(external_guard);
        revoked_tx.send("external").unwrap();
    });
    let deadline = Instant::now() + Duration::from_secs(2);
    while (grants.current_grant(&work).is_some() || grants.current_grant(&external).is_some())
        && Instant::now() < deadline
    {
        thread::yield_now();
    }
    assert_eq!(grants.current_grant(&work), None);
    assert_eq!(grants.current_grant(&external), None);
    assert!(
        revoked_rx.recv_timeout(Duration::from_millis(30)).is_err(),
        "both leases must remain held until document I/O completes"
    );
    proceed_tx.send(()).unwrap();
    assert_eq!(
        worker.join().unwrap(),
        Ok(ToolOutcome::Complete(json!({"text":"external"})))
    );
    assert!(matches!(
        revoked_rx.recv_timeout(Duration::from_secs(2)),
        Ok("work" | "external")
    ));
    assert!(matches!(
        revoked_rx.recv_timeout(Duration::from_secs(2)),
        Ok("work" | "external")
    ));
    work_revoker.join().unwrap();
    external_revoker.join().unwrap();
    assert!(grants.acquire_exact(&work, work_id).is_none());
    assert!(grants.acquire_exact(&external, external_id).is_none());
}

#[cfg(unix)]
#[test]
fn external_approval_is_bound_across_router_rebuild_and_ancestor_change() {
    let root = tempfile::tempdir().unwrap();
    let work = root.path().join("work");
    let external = root.path().join("external");
    let nested = external.join("nested");
    std::fs::create_dir(&work).unwrap();
    std::fs::create_dir_all(&nested).unwrap();
    let target = nested.join("note.txt");
    std::fs::write(&target, "example").unwrap();
    let grants = PreSessionWorkGrants::default();
    let _work_lease = grants.grant(&work).unwrap();
    let external_lease = grants.grant(&external).unwrap();
    let rules = vec![
        ("read".into(), "*".into(), PolicyDecision::Allow),
        ("external_directory".into(), "*".into(), PolicyDecision::Ask),
    ];
    let call = ToolCall {
        id: "call_external".into(),
        name: "read".into(),
        input: json!({"path":target}),
    };
    let mut first = leased_desktop_router(root.path(), &work, &grants, rules.clone());
    let ToolOutcome::Pause { kind, payload } = first.execute(&call, None, &NeverCancel).unwrap()
    else {
        panic!("external directory must pause");
    };
    assert_eq!(payload["action"], "external_directory");
    assert_eq!(
        payload["workspaceLeaseID"],
        grants.current_grant(&external).unwrap().to_string()
    );
    let mut same_lease = leased_desktop_router(root.path(), &work, &grants, rules.clone());
    assert!(matches!(
        same_lease.execute(&call, Some(&once(payload.clone(), kind)), &NeverCancel),
        Ok(ToolOutcome::Complete(_))
    ));
    let mut unbound = payload.clone();
    unbound.as_object_mut().unwrap().remove("workspaceLeaseID");
    let mut old_approval = leased_desktop_router(root.path(), &work, &grants, rules.clone());
    assert_eq!(
        old_approval.execute(&call, Some(&once(unbound, kind)), &NeverCancel),
        Ok(ToolOutcome::Failed("stale_workspace_approval".into()))
    );
    drop(external_lease);
    let same_path_lease = grants.grant(&external).unwrap();
    let mut resumed = leased_desktop_router(root.path(), &work, &grants, rules.clone());
    assert_eq!(
        resumed.execute(&call, Some(&once(payload.clone(), kind)), &NeverCancel),
        Ok(ToolOutcome::Failed("stale_workspace_approval".into()))
    );
    // A new invocation can obtain the new lease; an old answer cannot.
    let ToolOutcome::Pause {
        kind: fresh_kind,
        payload: fresh_payload,
    } = resumed.execute(&call, None, &NeverCancel).unwrap()
    else {
        panic!("fresh external directory request must pause");
    };
    assert_ne!(
        fresh_payload["workspaceLeaseID"],
        payload["workspaceLeaseID"]
    );
    drop(same_path_lease);
    let _nested_lease = grants.grant(&nested).unwrap();
    let mut moved_ancestor = leased_desktop_router(root.path(), &work, &grants, rules);
    assert_eq!(
        moved_ancestor.execute(&call, Some(&once(fresh_payload, fresh_kind)), &NeverCancel,),
        Ok(ToolOutcome::Failed("stale_workspace_approval".into()))
    );
}

#[cfg(unix)]
#[test]
fn file_action_approval_is_bound_across_router_rebuild() {
    let root = tempfile::tempdir().unwrap();
    let work = root.path().join("work");
    let external = root.path().join("external");
    std::fs::create_dir(&work).unwrap();
    std::fs::create_dir(&external).unwrap();
    let target = external.join("note.txt");
    std::fs::write(&target, "example").unwrap();
    let grants = PreSessionWorkGrants::default();
    let work_lease = grants.grant(&work).unwrap();
    let external_lease = grants.grant(&external).unwrap();
    let rules = vec![
        ("read".into(), "*".into(), PolicyDecision::Ask),
        (
            "external_directory".into(),
            "*".into(),
            PolicyDecision::Allow,
        ),
    ];
    let call = ToolCall {
        id: "call_read".into(),
        name: "read".into(),
        input: json!({"path":target}),
    };
    let mut first = leased_desktop_router(root.path(), &work, &grants, rules.clone());
    let ToolOutcome::Pause { kind, payload } = first.execute(&call, None, &NeverCancel).unwrap()
    else {
        panic!("file action must pause");
    };
    assert_eq!(payload["action"], "read");
    assert_eq!(
        payload["workspaceLeaseID"],
        grants.current_grant(&external).unwrap().to_string()
    );
    drop(external_lease);
    let _new_external = grants.grant(&external).unwrap();
    let mut resumed = leased_desktop_router(root.path(), &work, &grants, rules.clone());
    assert_eq!(
        resumed.execute(&call, Some(&once(payload, kind)), &NeverCancel),
        Ok(ToolOutcome::Failed("stale_workspace_approval".into()))
    );

    // The same durable binding also protects an ordinary in-workspace
    // approval when its main work-root lease is reissued.
    let inside = work.join("inside.txt");
    std::fs::write(&inside, "inside").unwrap();
    let inside_call = ToolCall {
        id: "call_inside".into(),
        name: "read".into(),
        input: json!({"path":inside}),
    };
    let mut old_work = leased_desktop_router(root.path(), &work, &grants, rules.clone());
    let ToolOutcome::Pause {
        kind: inside_kind,
        payload: inside_payload,
    } = old_work.execute(&inside_call, None, &NeverCancel).unwrap()
    else {
        panic!("work file action must pause");
    };
    drop(work_lease);
    let _new_work = grants.grant(&work).unwrap();
    let mut new_work = leased_desktop_router(root.path(), &work, &grants, rules);
    assert_eq!(
        new_work.execute(
            &inside_call,
            Some(&once(inside_payload, inside_kind)),
            &NeverCancel,
        ),
        Ok(ToolOutcome::Failed("stale_workspace_approval".into()))
    );
}

#[cfg(unix)]
#[test]
fn leased_file_approval_cannot_follow_a_changed_symlink() {
    use std::os::unix::fs::symlink;

    let root = tempfile::tempdir().unwrap();
    let work = root.path().join("work");
    std::fs::create_dir(&work).unwrap();
    let first = work.join("first.txt");
    let second = work.join("second.txt");
    std::fs::write(&first, "first").unwrap();
    std::fs::write(&second, "second").unwrap();
    let alias = work.join("alias.txt");
    symlink(&first, &alias).unwrap();
    let grants = PreSessionWorkGrants::default();
    let _work_lease = grants.grant(&work).unwrap();
    let rules = vec![("read".into(), "*".into(), PolicyDecision::Ask)];
    let call = ToolCall {
        id: "call_alias".into(),
        name: "read".into(),
        input: json!({"path":alias}),
    };
    let mut old = leased_desktop_router(root.path(), &work, &grants, rules.clone());
    let ToolOutcome::Pause { kind, payload } = old.execute(&call, None, &NeverCancel).unwrap()
    else {
        panic!("file read must ask");
    };
    assert_eq!(payload["resources"], json!([first]));
    std::fs::remove_file(&alias).unwrap();
    symlink(&second, &alias).unwrap();
    let mut resumed = leased_desktop_router(root.path(), &work, &grants, rules);
    assert_eq!(
        resumed.execute(&call, Some(&once(payload, kind)), &NeverCancel),
        Ok(ToolOutcome::Failed("invalid_approval".into()))
    );
}

#[cfg(unix)]
#[test]
fn document_approval_stages_keep_old_lease_across_router_rebuild() {
    let root = tempfile::tempdir().unwrap();
    let work = root.path().join("work");
    let external = root.path().join("external");
    std::fs::create_dir(&work).unwrap();
    std::fs::create_dir(&external).unwrap();
    let target = external.join("note.txt");
    std::fs::write(&target, "example").unwrap();
    let grants = PreSessionWorkGrants::default();
    let _work_lease = grants.grant(&work).unwrap();
    let external_lease = grants.grant(&external).unwrap();
    let rules = vec![
        ("read".into(), "*".into(), PolicyDecision::Ask),
        ("external_directory".into(), "*".into(), PolicyDecision::Ask),
    ];
    let call = ToolCall {
        id: "call_document".into(),
        name: "linden_document_read".into(),
        input: json!({"path":target}),
    };
    let mut first = leased_desktop_router(root.path(), &work, &grants, rules.clone());
    let ToolOutcome::Pause {
        kind: external_kind,
        payload: external_payload,
    } = first.execute(&call, None, &NeverCancel).unwrap()
    else {
        panic!("document external stage must pause");
    };
    assert_eq!(
        external_payload["documentAuth"]["stage"],
        "requested_external"
    );
    let mut second = leased_desktop_router(root.path(), &work, &grants, rules.clone());
    let ToolOutcome::Pause {
        kind: read_kind,
        payload: read_payload,
    } = second
        .execute(
            &call,
            Some(&once(external_payload, external_kind)),
            &NeverCancel,
        )
        .unwrap()
    else {
        panic!("document read stage must pause");
    };
    assert_eq!(read_payload["documentAuth"]["stage"], "requested_read");
    assert!(read_payload["documentAuth"]["approved"][0]["workspaceLeaseID"].is_string());
    drop(external_lease);
    let _new_external = grants.grant(&external).unwrap();
    let mut resumed = leased_desktop_router(root.path(), &work, &grants, rules);
    assert_eq!(
        resumed.execute(&call, Some(&once(read_payload, read_kind)), &NeverCancel),
        Ok(ToolOutcome::Failed("stale_document_approval".into()))
    );
}

#[cfg(unix)]
#[test]
fn document_resolved_stage_also_binds_requested_path_lease() {
    use std::os::unix::fs::symlink;

    let root = tempfile::tempdir().unwrap();
    let work = root.path().join("work");
    let external = root.path().join("external");
    std::fs::create_dir(&work).unwrap();
    std::fs::create_dir(&external).unwrap();
    let target = external.join("note.txt");
    std::fs::write(&target, "example").unwrap();
    let alias = work.join("alias.txt");
    symlink(&target, &alias).unwrap();
    let grants = PreSessionWorkGrants::default();
    let work_lease = grants.grant(&work).unwrap();
    let _external_lease = grants.grant(&external).unwrap();
    let rules = vec![
        ("read".into(), "*".into(), PolicyDecision::Ask),
        ("external_directory".into(), "*".into(), PolicyDecision::Ask),
    ];
    let call = ToolCall {
        id: "call_alias".into(),
        name: "linden_document_read".into(),
        input: json!({"path":alias}),
    };
    let mut first = leased_desktop_router(root.path(), &work, &grants, rules.clone());
    let ToolOutcome::Pause {
        kind: requested_kind,
        payload: requested_payload,
    } = first.execute(&call, None, &NeverCancel).unwrap()
    else {
        panic!("requested document path must ask");
    };
    assert_eq!(requested_payload["documentAuth"]["stage"], "requested_read");
    let mut second = leased_desktop_router(root.path(), &work, &grants, rules.clone());
    let ToolOutcome::Pause {
        kind: resolved_kind,
        payload: resolved_payload,
    } = second
        .execute(
            &call,
            Some(&once(requested_payload, requested_kind)),
            &NeverCancel,
        )
        .unwrap()
    else {
        panic!("resolved external path must ask");
    };
    assert_eq!(
        resolved_payload["documentAuth"]["stage"],
        "resolved_external"
    );
    assert_eq!(
        resolved_payload["documentAuth"]["requestedLeaseID"],
        grants.current_grant(&work).unwrap().to_string()
    );
    drop(work_lease);
    let _new_work = grants.grant(&work).unwrap();
    let mut resumed = leased_desktop_router(root.path(), &work, &grants, rules);
    assert_eq!(
        resumed.execute(
            &call,
            Some(&once(resolved_payload, resolved_kind)),
            &NeverCancel,
        ),
        Ok(ToolOutcome::Failed("stale_document_approval".into()))
    );
}

#[cfg(unix)]
#[test]
fn desktop_file_tools_require_paths_while_webfetch_uses_only_url_resource() {
    let root = tempfile::tempdir().unwrap();
    let work = root.path().join("work");
    std::fs::create_dir(&work).unwrap();
    let (router, _) = linden_core::local_tools::desktop_tool_router(
        root.path().join("memory"),
        vec![work],
        FilePolicy::unscoped(Vec::new()),
        None,
        None,
    )
    .unwrap();
    let routes = router
        .definitions()
        .map(|route| (route.model_name.as_str(), &route.access))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(
        routes["linden_document_read"],
        &WorkspaceAccess::ExistingPathTwoStage {
            argument: "path".into()
        }
    );
    for name in ["read", "edit", "glob", "grep"] {
        assert_eq!(
            routes[name],
            &WorkspaceAccess::ExistingPath {
                argument: "path".into()
            }
        );
    }
    assert_eq!(
        routes["write"],
        &WorkspaceAccess::CreatablePath {
            argument: "path".into()
        }
    );
    assert_eq!(
        routes["webfetch"],
        &WorkspaceAccess::InputResource {
            argument: "url".into()
        }
    );
}

#[test]
fn imported_public_allow_rules_cannot_auto_approve_local_tools() {
    // The HTTP transfer test verifies that public import persists exactly
    // this deny/ask subset after removing untrusted `allow` rules. Check
    // the actual desktop tool policy against that stored shape.
    let imported_permissions = json!([
        {"action":"read","resource":"*","effect":"deny"},
        {"action":"write","resource":"*","effect":"ask"}
    ]);
    let policy = session_file_policy(&session(Path::new("/tmp"), imported_permissions));
    assert_eq!(
        policy.decide_for("mcp_example_read", None, None, None, PolicyDecision::Ask),
        PolicyDecision::Ask,
    );
    assert_eq!(
        policy.decide_for("read", None, None, None, PolicyDecision::Ask),
        PolicyDecision::Deny,
    );
    assert_eq!(
        policy.decide_for("write", None, None, None, PolicyDecision::Ask),
        PolicyDecision::Ask,
    );
    assert_eq!(
        policy.decide_for("shell", None, None, None, PolicyDecision::Ask),
        PolicyDecision::Ask,
    );
}

#[test]
fn mcp_permission_action_glob_overrides_wildcard_deny() {
    assert!(permission_pattern_matches(
        "oauth_fixture_echo",
        "oauth_fixture_*"
    ));
    assert!(permission_pattern_matches("mcp_x_read", "mcp_?_read"));
    assert!(!permission_pattern_matches("other_echo", "oauth_fixture_*"));
    let source = session(
        Path::new("/tmp"),
        json!([
            {"action":"*","resource":"*","effect":"deny"},
            {"action":"oauth_fixture_*","resource":"*","effect":"allow"},
        ]),
    );
    let policy = session_file_policy(&source);
    assert_eq!(
        policy.decide_for("oauth_fixture_echo", None, None, None, PolicyDecision::Ask),
        PolicyDecision::Allow,
    );
    assert_eq!(
        policy.decide_for("other_echo", None, None, None, PolicyDecision::Ask),
        PolicyDecision::Deny,
    );
}

#[test]
fn webfetch_permission_rules_match_the_exact_url_resource() {
    let source = session(
        Path::new("/tmp"),
        json!([
            {"action":"webfetch","resource":"*","effect":"deny"},
            {"action":"webfetch","resource":"https://public.example/allowed/*","effect":"allow"}
        ]),
    );
    let policy = session_file_policy(&source);
    assert_eq!(
        policy.decide_for(
            "webfetch",
            None,
            Some("https://public.example/allowed/page"),
            None,
            PolicyDecision::Ask,
        ),
        PolicyDecision::Allow
    );
    assert_eq!(
        policy.decide_for(
            "webfetch",
            None,
            Some("https://public.example/other/page"),
            None,
            PolicyDecision::Ask,
        ),
        PolicyDecision::Deny
    );
}

#[test]
fn external_directory_policy_requires_its_own_last_matching_rule() {
    let root = tempfile::tempdir().unwrap();
    let allowed = root.path().join("allowed");
    let other = root.path().join("other");
    std::fs::create_dir(&allowed).unwrap();
    std::fs::create_dir(&other).unwrap();
    let sample = session(
        root.path(),
        json!([
            {"action":"*","resource":"*","effect":"allow"},
            {"action":"external_directory","resource":"*","effect":"ask"},
            {"action":"external_directory","resource":format!("{}/*",allowed.display()),"effect":"allow"},
        ]),
    );
    let policy = session_file_policy(&sample);
    assert_eq!(
        policy.decide_external_directory(&allowed),
        PolicyDecision::Allow
    );
    assert_eq!(
        policy.decide_external_directory(&other),
        PolicyDecision::Ask
    );
    let manual = session_file_policy(&session(
        root.path(),
        json!([{"action":"*","resource":"*","effect":"ask"}]),
    ));
    assert_eq!(
        manual.decide_external_directory(&allowed),
        PolicyDecision::Ask
    );
}

#[test]
fn private_mcp_grant_never_revives_after_same_path_regrant_or_handle_rotation() {
    let temp = tempfile::tempdir().unwrap();
    let work = temp.path().join("work");
    std::fs::create_dir(&work).unwrap();
    let roots = PreSessionWorkGrants::default();
    let grants = std::sync::Arc::new(std::sync::RwLock::new(ServiceAllowlist::new([
        "alpha".to_owned()
    ])));
    let path = work.to_str().unwrap();
    let mutation_barrier = std::sync::Arc::new(std::sync::RwLock::new(()));
    assert!(
        private_mcp_grant_for_session(&grants, &mutation_barrier, &roots, path)
            .service_ids()
            .is_empty()
    );
    let first = roots.grant(&work).unwrap();
    let parked_approval = private_mcp_grant_for_session(&grants, &mutation_barrier, &roots, path);
    assert!(parked_approval.service_ids().contains("alpha"));
    drop(first);
    assert!(!parked_approval.service_ids().contains("alpha"));
    let _second = roots.grant(&work).unwrap();
    assert!(!parked_approval.service_ids().contains("alpha"));
    let newly_issued = private_mcp_grant_for_session(&grants, &mutation_barrier, &roots, path);
    assert!(newly_issued.service_ids().contains("alpha"));
    grants
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .replace([]);
    *grants
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner) =
        ServiceAllowlist::new(["beta".to_owned()]);
    assert!(newly_issued.service_ids().is_empty());
    assert!(
        private_mcp_grant_for_session(&grants, &mutation_barrier, &roots, path)
            .service_ids()
            .contains("beta")
    );
}

#[test]
fn saved_identity_rules_apply_only_to_the_requested_local_or_mcp_tool() {
    let source = session(
        Path::new("/tmp"),
        json!([
            {"action":"fixture.invoke","resource":"local:fixture_tool","effect":"allow"},
            {"action":"mcp_fixture_call","resource":"mcp:fixture/echo","effect":"allow",
             "registrationID":"old-slot:1:1"}
        ]),
    );
    let policy = session_file_policy(&source);
    let input = Map::new();
    let mut route = Route {
        model_name: "fixture_tool".into(),
        action: "fixture.invoke".into(),
        source: ToolSource::Local {
            tool_id: "fixture_tool".into(),
        },
        access: WorkspaceAccess::None,
    };
    let decide = |route: &Route, registration_id: Option<&str>| {
        policy.decide(ApprovalContext {
            tool: route,
            input: &input,
            authorized_path: None,
            input_resource: None,
            approval_identity: registration_id,
        })
    };
    assert_eq!(decide(&route, None), PolicyDecision::Allow);
    route.source = ToolSource::Local {
        tool_id: "other_tool".into(),
    };
    assert_eq!(decide(&route, None), PolicyDecision::Ask);
    route.action = "mcp_fixture_call".into();
    route.source = ToolSource::Mcp {
        server_id: "fixture".into(),
        tool_name: "echo".into(),
    };
    assert_eq!(decide(&route, Some("old-slot:1:1")), PolicyDecision::Allow);
    assert_eq!(decide(&route, Some("old-slot:2:3")), PolicyDecision::Allow);
    assert_eq!(decide(&route, Some("new-slot:1:1")), PolicyDecision::Ask);
    assert_eq!(decide(&route, None), PolicyDecision::Ask);
    route.source = ToolSource::Mcp {
        server_id: "other".into(),
        tool_name: "echo".into(),
    };
    assert_eq!(decide(&route, Some("old-slot:2:3")), PolicyDecision::Ask);
}

#[test]
fn saved_committed_mcp_rule_uses_digest_but_one_time_identity_stays_distinct() {
    let digest = format!("p{}", "a".repeat(64));
    let saved = format!("{digest}.{}:1:1", Uuid::new_v4());
    let restarted = format!("{digest}.{}:1:1", Uuid::new_v4());
    let changed = format!("p{}.{}:1:1", "b".repeat(64), Uuid::new_v4());
    assert_ne!(saved, restarted);
    assert!(same_mcp_registration(&saved, &restarted));
    assert!(!same_mcp_registration(&saved, &changed));
    assert!(!same_mcp_registration(&saved, "malformed:1:1"));

    let source = session(
        Path::new("/tmp"),
        json!([{"action":"demo_echo","resource":"mcp:demo/echo",
                "effect":"allow","registrationID":saved}]),
    );
    let policy = session_file_policy(&source);
    let route = Route {
        model_name: "demo_echo".into(),
        action: "demo_echo".into(),
        source: ToolSource::Mcp {
            server_id: "demo".into(),
            tool_name: "echo".into(),
        },
        access: WorkspaceAccess::None,
    };
    let input = Map::new();
    let decision = |identity: &str| {
        policy.decide(ApprovalContext {
            tool: &route,
            input: &input,
            authorized_path: None,
            input_resource: None,
            approval_identity: Some(identity),
        })
    };
    assert_eq!(decision(&restarted), PolicyDecision::Allow);
    assert_eq!(decision(&changed), PolicyDecision::Ask);
}

#[tokio::test]
async fn saved_mcp_rule_asks_after_endpoint_replacement_and_process_restart() {
    use linden_mcp_runtime::{McpRuntime, ServerSpec, TransportSpec};

    fn disabled_spec(endpoint: &str) -> ServerSpec {
        let mut spec = ServerSpec::new(
            "demo",
            TransportSpec::StreamableHttp {
                url: endpoint.into(),
                headers: BTreeMap::new(),
            },
        );
        spec.enabled = false;
        spec
    }
    let first_endpoint = "http://127.0.0.1:1/first";
    let replacement_endpoint = "http://127.0.0.1:2/replacement";
    let runtime = McpRuntime::new();
    runtime
        .register(disabled_spec(first_endpoint))
        .await
        .unwrap();
    let old_id = runtime.status("demo").await.unwrap().approval_identity;
    let source = session(
        Path::new("/tmp"),
        json!([{"action":"demo_echo","resource":"mcp:demo/echo",
                "effect":"allow","registrationID":old_id}]),
    );
    let policy = session_file_policy(&source);
    let route = Route {
        model_name: "demo_echo".into(),
        action: "demo_echo".into(),
        source: ToolSource::Mcp {
            server_id: "demo".into(),
            tool_name: "echo".into(),
        },
        access: WorkspaceAccess::None,
    };
    let input = Map::new();
    let decide = |current_id: &str| {
        policy.decide(ApprovalContext {
            tool: &route,
            input: &input,
            authorized_path: None,
            input_resource: None,
            approval_identity: Some(current_id),
        })
    };
    assert_eq!(decide(&old_id), PolicyDecision::Allow);
    runtime.unregister("demo").await.unwrap();
    runtime
        .register(disabled_spec(replacement_endpoint))
        .await
        .unwrap();
    let replacement_id = runtime.status("demo").await.unwrap().approval_identity;
    assert_ne!(old_id, replacement_id);
    assert_eq!(decide(&replacement_id), PolicyDecision::Ask);
    let restarted = McpRuntime::new();
    restarted
        .register(disabled_spec(first_endpoint))
        .await
        .unwrap();
    let restarted_id = restarted.status("demo").await.unwrap().approval_identity;
    assert_eq!(decide(&restarted_id), PolicyDecision::Ask);
}

#[test]
fn file_policy_uses_last_matching_rule() {
    let root = tempfile::tempdir().unwrap();
    let sample = session(
        root.path(),
        json!([
            {"action":"*","resource":"*","effect":"allow"},
            {"action":"read","resource":"*","effect":"ask"},
            {"action":"write","resource":"*","effect":"deny"},
        ]),
    );
    let policy = session_file_policy(&sample);
    let input = Map::new();
    let mut route = Route {
        model_name: "read".into(),
        action: "read".into(),
        source: ToolSource::Local {
            tool_id: "read".into(),
        },
        access: WorkspaceAccess::None,
    };
    assert_eq!(
        policy.decide(ApprovalContext {
            tool: &route,
            input: &input,
            authorized_path: None,
            input_resource: None,
            approval_identity: None,
        }),
        PolicyDecision::Ask
    );
    route.action = "write".into();
    assert_eq!(
        policy.decide(ApprovalContext {
            tool: &route,
            input: &input,
            authorized_path: None,
            input_resource: None,
            approval_identity: None,
        }),
        PolicyDecision::Deny
    );
    route.action = "edit".into();
    assert_eq!(
        policy.decide(ApprovalContext {
            tool: &route,
            input: &input,
            authorized_path: None,
            input_resource: None,
            approval_identity: None,
        }),
        PolicyDecision::Allow
    );
}
