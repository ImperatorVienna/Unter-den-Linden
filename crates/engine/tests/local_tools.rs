use linden_core::local_tools::{chat_tool_router, ChatLocalTools, NoMcp};
use linden_feature_memory::{TOOL_LOOKUP, TOOL_SAVE};
use linden_tool_api::{NeverCancel, ToolCall, ToolExecutor, ToolOutcome};
use linden_tool_router::{ApprovalContext, ApprovalPolicy, PolicyDecision, ToolRouter};
use serde_json::{json, Value};
use std::collections::BTreeSet;

#[cfg(feature = "desktop")]
use linden_core::local_tools::{desktop_tool_router, DesktopLocalTools};

struct Allow;
impl ApprovalPolicy for Allow {
    fn decide(&self, _: ApprovalContext<'_>) -> PolicyDecision {
        PolicyDecision::Allow
    }
}

fn call(name: &str, input: Value) -> ToolCall {
    ToolCall {
        id: format!("call-{name}"),
        name: name.into(),
        input,
    }
}

fn invoke<L: linden_tool_router::LocalBackend>(
    router: &mut ToolRouter<L, NoMcp, Allow>,
    name: &str,
    input: Value,
) -> ToolOutcome {
    router
        .execute(&call(name, input), None, &NeverCancel)
        .unwrap()
}

fn assert_matching_definitions<L>(
    router: &ToolRouter<L, NoMcp, Allow>,
    definitions: &[linden_protocol::ToolDefinition],
) {
    let registered = router
        .definitions()
        .map(|entry| entry.model_name.as_str())
        .collect::<BTreeSet<_>>();
    let exposed = definitions
        .iter()
        .map(|entry| entry.name.as_str())
        .collect::<BTreeSet<_>>();
    assert_eq!(registered, exposed);
    assert_eq!(definitions.len(), registered.len());
}

#[test]
fn rootless_chat_exposes_memory_but_not_file_tools() {
    let account = tempfile::tempdir().unwrap();
    let (mut router, definitions): (ToolRouter<ChatLocalTools, NoMcp, Allow>, _) =
        chat_tool_router(account.path().join("account"), Allow, None).unwrap();
    assert_matching_definitions(&router, &definitions);
    assert_eq!(definitions.len(), 6);
    assert!(router.requires_attempt_guard(&call(TOOL_SAVE, json!({}))));
    assert!(!router.requires_attempt_guard(&call("question", json!({}))));
    assert!(!router.requires_attempt_guard(&call("read", json!({}))));
    assert!(definitions
        .iter()
        .any(|definition| definition.name == "question"));

    let saved = invoke(
        &mut router,
        TOOL_SAVE,
        json!({"title":"Style","text":"Use concise answers."}),
    );
    assert!(matches!(saved, ToolOutcome::Complete(_)));
    assert!(
        matches!(invoke(&mut router, TOOL_LOOKUP, json!({"query":"concise"})), ToolOutcome::Complete(ref value) if value["items"][0]["text"] == "Use concise answers.")
    );
    assert_eq!(
        invoke(&mut router, "read", json!({"path":"notes.txt"})),
        ToolOutcome::Failed("tool_not_registered".into())
    );
    assert_eq!(
        invoke(
            &mut router,
            "linden_document_read",
            json!({"path":"notes.txt"})
        ),
        ToolOutcome::Failed("tool_not_registered".into())
    );
    assert!(!definitions
        .iter()
        .any(|definition| definition.name == "git_status"));
    assert!(!definitions
        .iter()
        .any(|definition| definition.name == "git_diff"));
}

#[cfg(feature = "desktop")]
#[test]
fn desktop_router_handles_workspace_files_and_account_memory() {
    let workspace = tempfile::tempdir().unwrap();
    let account = tempfile::tempdir().unwrap();
    std::fs::write(workspace.path().join("notes.txt"), "workspace text").unwrap();
    let (mut router, definitions): (ToolRouter<DesktopLocalTools, NoMcp, Allow>, _) =
        desktop_tool_router(
            account.path().join("account"),
            [workspace.path().to_path_buf()],
            Allow,
            None,
            None,
        )
        .unwrap();
    assert_matching_definitions(&router, &definitions);
    assert_eq!(definitions.len(), 15);
    for name in ["git_status", "git_diff"] {
        assert!(!definitions.iter().any(|definition| definition.name == name));
        let input = if name == "git_diff" {
            json!({"path":".","mode":"working"})
        } else {
            json!({"path":"."})
        };
        assert_eq!(
            invoke(&mut router, name, input),
            ToolOutcome::Failed("tool_not_registered".into())
        );
    }
    assert!(!router.requires_attempt_guard(&call("read", json!({}))));
    assert!(router.requires_attempt_guard(&call("write", json!({}))));
    assert!(router.requires_attempt_guard(&call("edit", json!({}))));
    assert!(router.requires_attempt_guard(&call(TOOL_SAVE, json!({}))));
    assert!(definitions
        .iter()
        .any(|definition| definition.name == "question"));

    let document = invoke(
        &mut router,
        "linden_document_read",
        json!({"path":"notes.txt"}),
    );
    assert!(matches!(document, ToolOutcome::Complete(ref value)
        if value["content"] == "workspace text" && value["metadata"]["warnings"] == json!([])));
    let read = invoke(&mut router, "read", json!({"path":"notes.txt"}));
    assert!(
        matches!(read, ToolOutcome::Complete(ref value) if value["content"] == "workspace text")
    );
    let saved = invoke(
        &mut router,
        TOOL_SAVE,
        json!({"title":"Style","text":"Use concise answers."}),
    );
    assert!(
        matches!(saved, ToolOutcome::Complete(ref value) if value["content"].as_str().unwrap().contains("Saved memory"))
    );
    let written = invoke(
        &mut router,
        "write",
        json!({"path":"new.txt","content":"approved text"}),
    );
    assert!(matches!(written, ToolOutcome::Complete(_)));
    assert_eq!(
        std::fs::read_to_string(workspace.path().join("new.txt")).unwrap(),
        "approved text"
    );
}

#[cfg(feature = "desktop")]
#[test]
fn desktop_without_granted_root_denies_files_but_keeps_memory() {
    let account = tempfile::tempdir().unwrap();
    let (mut router, definitions) =
        desktop_tool_router(account.path().join("account"), [], Allow, None, None).unwrap();
    assert_matching_definitions(&router, &definitions);
    assert!(!definitions
        .iter()
        .any(|definition| definition.name == "git_status"));
    assert!(!definitions
        .iter()
        .any(|definition| definition.name == "git_diff"));
    assert_eq!(
        invoke(&mut router, "git_status", json!({"path":"."})),
        ToolOutcome::Failed("tool_not_registered".into())
    );
    assert_eq!(
        invoke(
            &mut router,
            "git_diff",
            json!({"path":".","mode":"working"})
        ),
        ToolOutcome::Failed("tool_not_registered".into())
    );
    assert_eq!(
        invoke(&mut router, "read", json!({"path":"notes.txt"})),
        ToolOutcome::Failed("workspace_access_denied".into())
    );
    assert_eq!(
        invoke(
            &mut router,
            "linden_document_read",
            json!({"path":"notes.txt"})
        ),
        ToolOutcome::Failed("workspace_access_denied".into())
    );
    assert!(matches!(
        invoke(
            &mut router,
            TOOL_SAVE,
            json!({"title":"Style","text":"Use concise answers."})
        ),
        ToolOutcome::Complete(_)
    ));
}

#[cfg(feature = "desktop")]
#[test]
fn desktop_router_reads_external_file_only_after_scope_approval() {
    use linden_tool_api::RequestKind;
    use linden_tool_api::ResolvedRequest;
    use std::path::Path;

    struct AskExternal;
    impl ApprovalPolicy for AskExternal {
        fn decide(&self, _: ApprovalContext<'_>) -> PolicyDecision {
            PolicyDecision::Allow
        }
        fn decide_external_directory(&self, _: &Path) -> PolicyDecision {
            PolicyDecision::Ask
        }
    }

    let fixture = tempfile::tempdir().unwrap();
    let project = fixture.path().join("project");
    let outside = fixture.path().join("outside");
    std::fs::create_dir_all(&project).unwrap();
    std::fs::create_dir_all(&outside).unwrap();
    let file = outside.join("note.txt");
    std::fs::write(&file, "external fixture text").unwrap();
    let (mut router, _) = desktop_tool_router(
        fixture.path().join("memory"),
        [project],
        AskExternal,
        None,
        None,
    )
    .unwrap();
    let input = call("read", json!({"path": file}));
    let ToolOutcome::Pause { kind, payload } = router.execute(&input, None, &NeverCancel).unwrap()
    else {
        panic!("external file must require a directory approval");
    };
    assert_eq!(kind, RequestKind::Permission);
    assert_eq!(payload["action"], "external_directory");
    let approved = ResolvedRequest {
        kind,
        response: json!({"decision":"once"}),
        request_payload: payload,
    };
    let result = router
        .execute(&input, Some(&approved), &NeverCancel)
        .unwrap();
    assert!(
        matches!(result, ToolOutcome::Complete(ref value) if value["content"] == "external fixture text"),
        "approved external file read must reach the pinned DesktopTools backend: {result:?}"
    );
}

struct AskAll;
impl ApprovalPolicy for AskAll {
    fn decide(&self, _: ApprovalContext<'_>) -> PolicyDecision {
        PolicyDecision::Ask
    }
}

fn assert_webfetch_local_target_is_blocked<L: linden_tool_router::LocalBackend>(
    router: &mut ToolRouter<L, NoMcp, AskAll>,
    definitions: &[linden_protocol::ToolDefinition],
) {
    use linden_tool_api::RequestKind;
    use linden_tool_api::ResolvedRequest;

    assert!(definitions.iter().any(|definition| {
        definition.name == "webfetch"
            && definition.input_schema["required"] == json!(["url"])
            && definition.input_schema["properties"]["format"]["enum"]
                == json!(["text", "markdown", "html"])
    }));
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}/fixture", listener.local_addr().unwrap());
    let request = call("webfetch", json!({"url":url}));
    assert!(router.requires_attempt_guard(&request));
    let ToolOutcome::Pause { kind, payload } =
        router.execute(&request, None, &NeverCancel).unwrap()
    else {
        panic!("webfetch must pause for approval");
    };
    assert_eq!(kind, RequestKind::Permission);
    assert_eq!(payload["action"], "webfetch");
    assert_eq!(payload["tool"], "webfetch");
    assert_eq!(payload["resources"], json!([url]));
    let forged = ResolvedRequest {
        kind,
        response: json!({"decision":"once"}),
        request_payload: json!({"action":"webfetch","tool":"webfetch","resources":["http://127.0.0.1/other"]}),
    };
    assert_eq!(
        router
            .execute(&request, Some(&forged), &NeverCancel)
            .unwrap(),
        ToolOutcome::Failed("invalid_approval".into())
    );
    let approved = ResolvedRequest {
        kind,
        response: json!({"decision":"once"}),
        request_payload: payload,
    };
    assert_eq!(
        router
            .execute(&request, Some(&approved), &NeverCancel)
            .unwrap(),
        ToolOutcome::Failed("tool_access_denied".into())
    );
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock,
        "blocked local URL must never reach the fake HTTP service"
    );
}

#[test]
fn chat_and_desktop_webfetch_use_approval_and_block_loopback() {
    let account = tempfile::tempdir().unwrap();
    let (mut chat, chat_defs) =
        chat_tool_router(account.path().join("chat"), AskAll, None).unwrap();
    assert_webfetch_local_target_is_blocked(&mut chat, &chat_defs);

    #[cfg(feature = "desktop")]
    {
        let (mut desktop, desktop_defs) =
            desktop_tool_router(account.path().join("work"), [], AskAll, None, None).unwrap();
        assert_webfetch_local_target_is_blocked(&mut desktop, &desktop_defs);
    }
}
