use linden_desktop_tools::{
    model_tool_definitions, register_tools, DesktopTools, MAX_FILE_BYTES, MAX_SEARCH_RESULTS,
    MAX_WALK_ENTRIES,
};
use linden_tool_api::RequestKind;
use linden_tool_api::{
    Cancellation, NeverCancel, ResolvedRequest, ToolCall, ToolExecutor, ToolFailure, ToolOutcome,
};
use linden_tool_router::{
    ApprovalContext, ApprovalPolicy, BackendFailure, InvocationTicket, McpBackend, PolicyDecision,
    ToolRouter,
};
use serde_json::{json, Map, Value};
use std::fs;
use std::path::PathBuf;

struct NoMcp;
impl McpBackend for NoMcp {
    fn invoke(
        &mut self,
        _: &str,
        _: &str,
        _: &Map<String, Value>,
        _: &InvocationTicket,
        _: &dyn Cancellation,
    ) -> Result<Value, BackendFailure> {
        panic!("MCP backend should not run for local file tools")
    }
}

struct Allow;
impl ApprovalPolicy for Allow {
    fn decide(&self, _: ApprovalContext<'_>) -> PolicyDecision {
        PolicyDecision::Allow
    }
}

struct AlwaysCancel;
impl Cancellation for AlwaysCancel {
    fn is_cancelled(&self) -> bool {
        true
    }
}

fn router<P: ApprovalPolicy>(
    policy: P,
    roots: impl IntoIterator<Item = PathBuf>,
) -> ToolRouter<DesktopTools, NoMcp, P> {
    let roots = roots.into_iter().collect::<Vec<_>>();
    let backend = DesktopTools::from_workspace_roots(roots.clone()).unwrap();
    let mut router = ToolRouter::with_policy(backend, NoMcp, policy);
    router.set_workspace_roots(roots).unwrap();
    register_tools(&mut router).unwrap();
    router
}

fn execute<P: ApprovalPolicy>(
    router: &mut ToolRouter<DesktopTools, NoMcp, P>,
    name: &str,
    input: Value,
) -> ToolOutcome {
    router
        .execute(
            &ToolCall {
                id: "call_1".into(),
                name: name.into(),
                input,
            },
            None,
            &NeverCancel,
        )
        .unwrap()
}

fn complete(outcome: ToolOutcome) -> Value {
    match outcome {
        ToolOutcome::Complete(value) => value,
        other => panic!("expected tool completion, got {other:?}"),
    }
}

#[test]
fn registers_the_desktop_file_tools_and_schemas() {
    let mut router = router(Allow, []);
    let names = router
        .definitions()
        .map(|definition| definition.model_name.as_str())
        .collect::<Vec<_>>();
    assert_eq!(
        names,
        [
            "edit",
            "glob",
            "grep",
            "linden_document_convert",
            "linden_document_create",
            "linden_document_edit",
            "linden_document_read",
            "read",
            "write"
        ]
    );
    let schemas = model_tool_definitions();
    assert_eq!(schemas.len(), 9);
    assert!(schemas.iter().all(|schema| schema.input_schema.is_object()));
    assert_eq!(
        execute(
            &mut router,
            "unknown",
            json!({"path":"anywhere","content":"x"})
        ),
        ToolOutcome::Failed("tool_not_registered".into())
    );
}

#[test]
fn read_write_edit_glob_and_grep_use_approved_workspace() {
    let workspace = tempfile::TempDir::new().unwrap();
    fs::create_dir(workspace.path().join("nested")).unwrap();
    fs::write(workspace.path().join("nested/notes.txt"), "alpha\nbeta\n").unwrap();
    let mut router = router(Allow, [workspace.path().to_path_buf()]);

    let read = complete(execute(
        &mut router,
        "read",
        json!({"path":"nested/notes.txt"}),
    ));
    assert_eq!(read["content"], "alpha\nbeta\n");
    assert_eq!(read["bytes"], 11);

    let edited = complete(execute(
        &mut router,
        "edit",
        json!({"path":"nested/notes.txt","old_string":"beta","new_string":"gamma"}),
    ));
    assert_eq!(edited["replacements"], 1);
    assert_eq!(
        fs::read_to_string(workspace.path().join("nested/notes.txt")).unwrap(),
        "alpha\ngamma\n"
    );

    let written = complete(execute(
        &mut router,
        "write",
        json!({"path":"nested/new.txt","content":"gamma line\n"}),
    ));
    assert_eq!(written["bytes"], 11);
    assert_eq!(
        fs::read_to_string(workspace.path().join("nested/new.txt")).unwrap(),
        "gamma line\n"
    );

    let glob = complete(execute(
        &mut router,
        "glob",
        json!({"path":".","pattern":"nested/*.txt"}),
    ));
    assert_eq!(glob["paths"], json!(["nested/new.txt", "nested/notes.txt"]));
    assert_eq!(glob["truncated"], false);

    let grep = complete(execute(
        &mut router,
        "grep",
        json!({"path":"nested","pattern":"gamma"}),
    ));
    assert_eq!(grep["matches"].as_array().unwrap().len(), 2);
    assert_eq!(grep["matches"][0]["line_number"], 1);
    assert_eq!(grep["matches"][0]["path"], "new.txt");
    assert_eq!(grep["matches"][1]["line_number"], 2);
    assert_eq!(grep["matches"][1]["path"], "notes.txt");
}

#[test]
fn no_workspace_and_path_escape_fail_closed() {
    let sandbox = tempfile::TempDir::new().unwrap();
    let root = sandbox.path().join("root");
    fs::create_dir(&root).unwrap();
    let outside = sandbox.path().join("outside.txt");
    fs::write(&outside, "secret fixture").unwrap();
    let mut no_roots = router(Allow, []);
    for name in ["read", "write", "edit", "glob", "grep"] {
        let input =
            json!({"path":"x.txt","content":"x","old_string":"x","new_string":"y","pattern":"x"});
        assert_eq!(
            execute(&mut no_roots, name, input),
            ToolOutcome::Failed("workspace_access_denied".into())
        );
    }
    let mut router = router(Allow, [root.clone()]);
    for name in ["read", "write", "edit", "glob", "grep"] {
        let input = json!({"path":"../outside.txt","content":"x","old_string":"x","new_string":"y","pattern":"x"});
        assert_eq!(
            execute(&mut router, name, input),
            ToolOutcome::Failed("workspace_access_denied".into())
        );
    }
    assert_eq!(
        execute(
            &mut router,
            "read",
            json!({"path":outside.to_string_lossy()})
        ),
        ToolOutcome::Failed("workspace_access_denied".into())
    );
    assert_eq!(fs::read_to_string(&outside).unwrap(), "secret fixture");

    // The backend also rejects an untrusted direct caller that bypasses
    // ToolRouter and supplies a lexical parent traversal.
    let mut backend = DesktopTools::from_workspace_roots([root.clone()]).unwrap();
    assert_eq!(
        linden_tool_router::LocalBackend::invoke(
            &mut backend,
            "read",
            &Map::new(),
            Some(&root.join("../outside.txt")),
            &NeverCancel,
        ),
        Err(BackendFailure::Denied)
    );
}

#[cfg(unix)]
#[test]
fn symlink_escape_is_denied_for_existing_and_new_targets() {
    use std::os::unix::fs::symlink;
    let sandbox = tempfile::TempDir::new().unwrap();
    let root = sandbox.path().join("root");
    let outside = sandbox.path().join("outside");
    fs::create_dir(&root).unwrap();
    fs::create_dir(&outside).unwrap();
    fs::write(outside.join("secret.txt"), "untouched").unwrap();
    symlink(&outside, root.join("escape")).unwrap();
    symlink(outside.join("secret.txt"), root.join("file-link")).unwrap();
    let mut router = router(Allow, [root.clone()]);
    for path in ["escape/secret.txt", "file-link"] {
        assert_eq!(
            execute(&mut router, "read", json!({"path":path})),
            ToolOutcome::Failed("workspace_access_denied".into())
        );
    }
    assert_eq!(
        execute(
            &mut router,
            "write",
            json!({"path":"escape/new.txt","content":"bad"})
        ),
        ToolOutcome::Failed("workspace_access_denied".into())
    );
    assert_eq!(
        execute(
            &mut router,
            "write",
            json!({"path":"file-link","content":"bad"})
        ),
        ToolOutcome::Failed("workspace_access_denied".into())
    );
    assert!(!outside.join("new.txt").exists());
    assert_eq!(
        fs::read_to_string(outside.join("secret.txt")).unwrap(),
        "untouched"
    );
}

#[test]
fn write_is_paused_until_approval_then_reject_and_cancel_leave_no_file() {
    let workspace = tempfile::TempDir::new().unwrap();
    let backend = DesktopTools::from_workspace_roots([workspace.path().to_path_buf()]).unwrap();
    let mut router = ToolRouter::new(backend, NoMcp);
    router
        .set_workspace_roots([workspace.path().to_path_buf()])
        .unwrap();
    register_tools(&mut router).unwrap();
    let call = ToolCall {
        id: "call_write".into(),
        name: "write".into(),
        input: json!({"path":"new.txt","content":"approved"}),
    };
    assert!(matches!(
        router.execute(&call, None, &NeverCancel).unwrap(),
        ToolOutcome::Pause {
            kind: RequestKind::Permission,
            ..
        }
    ));
    assert!(!workspace.path().join("new.txt").exists());
    let rejected = ResolvedRequest {
        kind: RequestKind::Permission,
        response: json!({"decision":"reject"}),
        request_payload: Value::Null,
    };
    assert_eq!(
        router
            .execute(&call, Some(&rejected), &NeverCancel)
            .unwrap(),
        ToolOutcome::Failed("approval_denied".into())
    );
    assert!(!workspace.path().join("new.txt").exists());
    let approved = ResolvedRequest {
        response: json!({"decision":"once"}),
        ..rejected
    };
    assert_eq!(
        router.execute(&call, Some(&approved), &AlwaysCancel),
        Err(ToolFailure::Cancelled)
    );
    assert!(!workspace.path().join("new.txt").exists());
    assert!(matches!(
        router
            .execute(&call, Some(&approved), &NeverCancel)
            .unwrap(),
        ToolOutcome::Complete(_)
    ));
    assert_eq!(
        fs::read_to_string(workspace.path().join("new.txt")).unwrap(),
        "approved"
    );
}

#[test]
fn bounds_and_invalid_edit_never_mutate_content() {
    let workspace = tempfile::TempDir::new().unwrap();
    let target = workspace.path().join("notes.txt");
    fs::write(&target, "same same").unwrap();
    let mut router = router(Allow, [workspace.path().to_path_buf()]);
    assert_eq!(
        execute(
            &mut router,
            "edit",
            json!({"path":"notes.txt","old_string":"same","new_string":"other"})
        ),
        ToolOutcome::Failed("invalid_tool_input".into())
    );
    assert_eq!(fs::read_to_string(&target).unwrap(), "same same");
    let changed = complete(execute(
        &mut router,
        "edit",
        json!({"path":"notes.txt","old_string":"same","new_string":"new","replace_all":true}),
    ));
    assert_eq!(changed["replacements"], 2);
    assert_eq!(fs::read_to_string(&target).unwrap(), "new new");
    let oversized = "x".repeat(MAX_FILE_BYTES + 1);
    assert_eq!(
        execute(
            &mut router,
            "write",
            json!({"path":"notes.txt","content":oversized})
        ),
        ToolOutcome::Failed("invalid_tool_input".into())
    );
    assert_eq!(fs::read_to_string(&target).unwrap(), "new new");
    fs::write(&target, vec![b'x'; MAX_FILE_BYTES + 1]).unwrap();
    assert_eq!(
        execute(&mut router, "read", json!({"path":"notes.txt"})),
        ToolOutcome::Failed("invalid_tool_input".into())
    );
    let grep = complete(execute(
        &mut router,
        "grep",
        json!({"path":".","pattern":"x"}),
    ));
    assert_eq!(grep["skipped_large_files"], 1);
    assert_eq!(grep["matches"], json!([]));
}

#[test]
fn traversal_skips_symlinks_and_reports_depth_limit() {
    let workspace = tempfile::TempDir::new().unwrap();
    let root = workspace.path();
    let mut path = root.to_path_buf();
    for index in 0..33 {
        path.push(format!("d{index}"));
        fs::create_dir(&path).unwrap();
    }
    fs::write(path.join("hidden.txt"), "not traversed").unwrap();
    fs::write(root.join("shown.txt"), "visible").unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(root.join("shown.txt"), root.join("linked.txt")).unwrap();
    let mut router = router(Allow, [root.to_path_buf()]);
    let result = complete(execute(
        &mut router,
        "glob",
        json!({"path":".","pattern":"**/*.txt"}),
    ));
    assert_eq!(result["paths"], json!(["shown.txt"]));
    assert_eq!(result["truncated"], true);
}

#[test]
fn search_keeps_discovered_files_when_directory_hits_walk_limit() {
    let workspace = tempfile::TempDir::new().unwrap();
    for index in 0..MAX_WALK_ENTRIES {
        fs::write(
            workspace.path().join(format!("entry-{index:05}.txt")),
            "needle",
        )
        .unwrap();
    }
    let mut router = router(Allow, [workspace.path().to_path_buf()]);
    let glob = complete(execute(
        &mut router,
        "glob",
        json!({"path":".","pattern":"*.txt"}),
    ));
    assert_eq!(glob["paths"].as_array().unwrap().len(), MAX_SEARCH_RESULTS);
    assert_eq!(glob["truncated"], true);

    let grep = complete(execute(
        &mut router,
        "grep",
        json!({"path":".","pattern":"needle"}),
    ));
    assert_eq!(
        grep["matches"].as_array().unwrap().len(),
        MAX_SEARCH_RESULTS
    );
    assert_eq!(grep["truncated"], true);
}

#[test]
fn cancellation_prevents_side_effects_and_invalid_search_pattern_fails() {
    let workspace = tempfile::TempDir::new().unwrap();
    let target = workspace.path().join("notes.txt");
    fs::write(&target, "unchanged").unwrap();
    let mut router = router(Allow, [workspace.path().to_path_buf()]);
    let call = ToolCall {
        id: "cancelled".into(),
        name: "edit".into(),
        input: json!({"path":"notes.txt","old_string":"unchanged","new_string":"changed"}),
    };
    assert_eq!(
        router.execute(&call, None, &AlwaysCancel),
        Err(ToolFailure::Cancelled)
    );
    assert_eq!(fs::read_to_string(&target).unwrap(), "unchanged");
    assert_eq!(
        execute(
            &mut router,
            "glob",
            json!({"path":".","pattern":"../*.txt"})
        ),
        ToolOutcome::Failed("invalid_tool_input".into())
    );
    assert_eq!(
        execute(&mut router, "grep", json!({"path":".","pattern":"("})),
        ToolOutcome::Failed("invalid_tool_input".into())
    );
}

#[cfg(unix)]
#[test]
fn symlink_swap_after_authorization_cannot_escape_pinned_workspace() {
    use linden_tool_router::LocalBackend;
    use std::os::unix::fs::symlink;

    let sandbox = tempfile::TempDir::new().unwrap();
    let root = sandbox.path().join("root");
    let outside = sandbox.path().join("outside");
    fs::create_dir(&root).unwrap();
    fs::create_dir(&outside).unwrap();
    fs::create_dir(root.join("nested")).unwrap();
    fs::write(root.join("nested/notes.txt"), "inside").unwrap();
    fs::write(outside.join("notes.txt"), "outside").unwrap();
    let mut backend = DesktopTools::from_workspace_roots([root.clone()]).unwrap();
    let authorized_read = root.join("nested/notes.txt");
    let authorized_new = root.join("nested/new.txt");
    let authorized_search = root.join("nested");

    // Simulate a change between ToolRouter validation and backend invocation.
    fs::rename(root.join("nested"), root.join("old-nested")).unwrap();
    symlink(&outside, root.join("nested")).unwrap();

    let empty = Map::new();
    assert!(backend
        .invoke("read", &empty, Some(&authorized_read), &NeverCancel)
        .is_err());
    let write = json!({"content":"must not escape"})
        .as_object()
        .unwrap()
        .clone();
    assert!(backend
        .invoke("write", &write, Some(&authorized_new), &NeverCancel)
        .is_err());
    let edit = json!({"old_string":"outside","new_string":"changed"})
        .as_object()
        .unwrap()
        .clone();
    assert!(backend
        .invoke("edit", &edit, Some(&authorized_read), &NeverCancel)
        .is_err());
    let pattern = json!({"pattern":"*.txt"}).as_object().unwrap().clone();
    assert!(backend
        .invoke("glob", &pattern, Some(&authorized_search), &NeverCancel)
        .is_err());
    assert!(backend
        .invoke("grep", &pattern, Some(&authorized_search), &NeverCancel)
        .is_err());
    assert_eq!(
        fs::read_to_string(outside.join("notes.txt")).unwrap(),
        "outside"
    );
    assert!(!outside.join("new.txt").exists());
}

#[cfg(unix)]
#[test]
fn moving_workspace_path_does_not_redirect_open_directory_handle() {
    use linden_tool_router::LocalBackend;
    use std::os::unix::fs::symlink;

    let sandbox = tempfile::TempDir::new().unwrap();
    let root = sandbox.path().join("root");
    let outside = sandbox.path().join("outside");
    fs::create_dir(&root).unwrap();
    fs::create_dir(&outside).unwrap();
    fs::write(root.join("notes.txt"), "original granted data").unwrap();
    fs::write(outside.join("notes.txt"), "outside data").unwrap();
    let mut backend = DesktopTools::from_workspace_roots([root.clone()]).unwrap();
    let authorized = root.join("notes.txt");

    fs::rename(&root, sandbox.path().join("moved-root")).unwrap();
    symlink(&outside, &root).unwrap();
    let read = backend
        .invoke("read", &Map::new(), Some(&authorized), &NeverCancel)
        .unwrap();
    assert_eq!(read["content"], "original granted data");
    assert_ne!(read["content"], "outside data");
}

#[test]
fn backend_can_be_owned_by_server_turn_worker() {
    fn assert_send<T: Send>() {}
    assert_send::<DesktopTools>();
}

#[test]
fn one_call_external_scope_reads_and_writes_only_inside_approved_directory() {
    use linden_tool_router::LocalBackend;

    let sandbox = tempfile::TempDir::new().unwrap();
    let workspace = sandbox.path().join("workspace");
    let external = sandbox.path().join("external");
    let unrelated = sandbox.path().join("unrelated");
    fs::create_dir(&workspace).unwrap();
    fs::create_dir(&external).unwrap();
    fs::create_dir(&unrelated).unwrap();
    fs::write(external.join("notes.txt"), "approved outside data").unwrap();
    fs::write(unrelated.join("notes.txt"), "unrelated data").unwrap();
    let mut backend = DesktopTools::from_workspace_roots([workspace]).unwrap();
    let approved_path = external.join("notes.txt");

    assert_eq!(
        backend.invoke("read", &Map::new(), Some(&approved_path), &NeverCancel),
        Err(BackendFailure::Denied)
    );
    let read = backend
        .invoke_external("read", &Map::new(), &approved_path, &external, &NeverCancel)
        .unwrap();
    assert_eq!(read["content"], "approved outside data");

    let write = json!({"content":"written after approval"})
        .as_object()
        .unwrap()
        .clone();
    backend
        .invoke_external(
            "write",
            &write,
            &external.join("new.txt"),
            &external,
            &NeverCancel,
        )
        .unwrap();
    assert_eq!(
        fs::read_to_string(external.join("new.txt")).unwrap(),
        "written after approval"
    );
    assert_eq!(
        backend.invoke_external(
            "read",
            &Map::new(),
            &unrelated.join("notes.txt"),
            &external,
            &NeverCancel,
        ),
        Err(BackendFailure::Denied)
    );
    assert_eq!(
        backend.invoke_external(
            "read",
            &Map::new(),
            &external.join("../unrelated/notes.txt"),
            &external,
            &NeverCancel,
        ),
        Err(BackendFailure::Denied)
    );
    for non_normalized_scope in [external.join("."), external.join("../external")] {
        assert_eq!(
            backend.invoke_external(
                "read",
                &Map::new(),
                &approved_path,
                &non_normalized_scope,
                &NeverCancel,
            ),
            Err(BackendFailure::Denied)
        );
    }
    assert_eq!(
        fs::read_to_string(unrelated.join("notes.txt")).unwrap(),
        "unrelated data"
    );
}

#[cfg(unix)]
#[test]
fn one_call_external_scope_rejects_symlink_swap_after_path_authorization() {
    use linden_tool_router::LocalBackend;
    use std::os::unix::fs::symlink;

    let sandbox = tempfile::TempDir::new().unwrap();
    let external = sandbox.path().join("external");
    let unrelated = sandbox.path().join("unrelated");
    fs::create_dir(&external).unwrap();
    fs::create_dir(&unrelated).unwrap();
    fs::create_dir(external.join("nested")).unwrap();
    fs::write(external.join("nested/notes.txt"), "approved data").unwrap();
    fs::write(unrelated.join("notes.txt"), "unrelated data").unwrap();
    let mut backend = DesktopTools::from_workspace_roots([]).unwrap();
    let approved_path = external.join("nested/notes.txt");
    let approved_new = external.join("nested/new.txt");
    let approved_search = external.join("nested");

    fs::rename(external.join("nested"), external.join("old-nested")).unwrap();
    symlink(&unrelated, external.join("nested")).unwrap();
    assert!(backend
        .invoke_external("read", &Map::new(), &approved_path, &external, &NeverCancel,)
        .is_err());
    let write = json!({"content":"must not escape"})
        .as_object()
        .unwrap()
        .clone();
    assert!(backend
        .invoke_external("write", &write, &approved_new, &external, &NeverCancel)
        .is_err());
    let pattern = json!({"pattern":"*.txt"}).as_object().unwrap().clone();
    assert!(backend
        .invoke_external("glob", &pattern, &approved_search, &external, &NeverCancel)
        .is_err());
    assert_eq!(
        fs::read_to_string(unrelated.join("notes.txt")).unwrap(),
        "unrelated data"
    );
    assert!(!unrelated.join("new.txt").exists());

    // Replacing the scope itself with a symlink must not turn an old grant
    // into an ambient grant to the symlink target.
    fs::rename(&external, sandbox.path().join("moved-external")).unwrap();
    symlink(&unrelated, &external).unwrap();
    assert_eq!(
        backend.invoke_external(
            "read",
            &Map::new(),
            &external.join("notes.txt"),
            &external,
            &NeverCancel,
        ),
        Err(BackendFailure::Denied)
    );
}
