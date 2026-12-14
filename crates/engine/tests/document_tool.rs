#![cfg(feature = "desktop")]

use linden_core::local_tools::{desktop_tool_router, DesktopLocalTools, NoMcp};
use linden_tool_api::RequestKind;
use linden_tool_api::{
    Cancellation, NeverCancel, ResolvedRequest, ToolCall, ToolExecutor, ToolFailure, ToolOutcome,
};
use linden_tool_router::{ApprovalContext, ApprovalPolicy, PolicyDecision, ToolRouter};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

struct Allow;
impl ApprovalPolicy for Allow {
    fn decide(&self, _: ApprovalContext<'_>) -> PolicyDecision {
        PolicyDecision::Allow
    }
}

struct AskAll;
impl ApprovalPolicy for AskAll {
    fn decide(&self, _: ApprovalContext<'_>) -> PolicyDecision {
        PolicyDecision::Ask
    }
    fn decide_external_directory(&self, _: &Path) -> PolicyDecision {
        PolicyDecision::Ask
    }
}

struct Cancelled;
impl Cancellation for Cancelled {
    fn is_cancelled(&self) -> bool {
        true
    }
}

fn call(path: &Path) -> ToolCall {
    ToolCall {
        id: "document-call".into(),
        name: "linden_document_read".into(),
        input: json!({"path":path}),
    }
}

fn router<P: ApprovalPolicy>(root: PathBuf, policy: P) -> ToolRouter<DesktopLocalTools, NoMcp, P> {
    desktop_tool_router(root.join("account"), [root], policy, None, None)
        .unwrap()
        .0
}

fn approve(payload: Value) -> ResolvedRequest {
    ResolvedRequest {
        kind: RequestKind::Permission,
        response: json!({"decision":"once"}),
        request_payload: payload,
    }
}

fn complete(outcome: ToolOutcome) -> Value {
    let ToolOutcome::Complete(value) = outcome else {
        panic!("expected document content, got {outcome:?}");
    };
    value
}

#[test]
fn reads_text_and_pdf_from_approved_workspace() {
    let temp = tempfile::tempdir().unwrap();
    let text = temp.path().join("notes.md");
    let pdf = temp.path().join("pages.pdf");
    std::fs::write(&text, "Document fixture text").unwrap();
    std::fs::write(
        &pdf,
        include_bytes!("../../features/document/tests/fixtures/text.pdf"),
    )
    .unwrap();
    let mut router = router(temp.path().to_path_buf(), Allow);
    let text_result = complete(router.execute(&call(&text), None, &NeverCancel).unwrap());
    assert_eq!(text_result["content"], "Document fixture text");
    assert_eq!(text_result["metadata"]["warnings"], json!([]));
    let pdf_result = complete(router.execute(&call(&pdf), None, &NeverCancel).unwrap());
    assert!(pdf_result["content"]
        .as_str()
        .unwrap()
        .contains("Plugin PDF document test"));
}

#[test]
fn exact_limit_is_rejected_without_allocating_file_size() {
    let temp = tempfile::tempdir().unwrap();
    let file = temp.path().join("huge.md");
    std::fs::File::create(&file)
        .unwrap()
        .set_len(linden_feature_document::FILE_LIMIT as u64)
        .unwrap();
    let mut router = router(temp.path().to_path_buf(), Allow);
    assert_eq!(
        router.execute(&call(&file), None, &NeverCancel).unwrap(),
        ToolOutcome::Failed("Document exceeds 50 MB. Split it before reading.".into())
    );
}

#[test]
fn cancelled_queued_read_does_not_execute_after_approval() {
    let temp = tempfile::tempdir().unwrap();
    let file = temp.path().join("notes.md");
    std::fs::write(&file, "fixture").unwrap();
    let mut router = router(temp.path().to_path_buf(), AskAll);
    let ToolOutcome::Pause { kind, payload } =
        router.execute(&call(&file), None, &NeverCancel).unwrap()
    else {
        panic!("read must ask");
    };
    assert_eq!(kind, RequestKind::Permission);
    assert_eq!(payload["action"], "read");
    assert!(matches!(
        router.execute(&call(&file), Some(&approve(payload)), &Cancelled),
        Err(ToolFailure::Cancelled)
    ));
}

#[cfg(unix)]
#[test]
fn external_symlink_target_requires_request_and_realpath_grants() {
    use std::os::unix::fs::symlink;
    let temp = tempfile::tempdir().unwrap();
    let project = temp.path().join("project");
    let requested_dir = temp.path().join("requested");
    let actual_dir = temp.path().join("actual");
    for path in [&project, &requested_dir, &actual_dir] {
        std::fs::create_dir(path).unwrap();
    }
    let target = actual_dir.join("report.md");
    std::fs::write(&target, "outside document content").unwrap();
    let requested = requested_dir.join("report.md");
    symlink(&target, &requested).unwrap();
    let mut router = router(project, AskAll);
    let call = call(&requested);
    let mut response = None;
    let expected = [
        ("requested_external", "external_directory"),
        ("requested_read", "read"),
        ("resolved_external", "external_directory"),
        ("resolved_read", "read"),
    ];
    for (index, (stage, action)) in expected.into_iter().enumerate() {
        let ToolOutcome::Pause { kind, payload } = router
            .execute(&call, response.as_ref(), &NeverCancel)
            .unwrap()
        else {
            panic!("expected stage {index} {stage}");
        };
        assert_eq!(kind, RequestKind::Permission);
        assert_eq!(payload["action"], action);
        assert_eq!(payload["documentAuth"]["stage"], stage);
        assert_eq!(
            payload["documentAuth"]["approved"]
                .as_array()
                .unwrap()
                .len(),
            index
        );
        response = Some(approve(payload));
    }
    let value = complete(
        router
            .execute(&call, response.as_ref(), &NeverCancel)
            .unwrap(),
    );
    assert_eq!(value["content"], "outside document content");
}

#[cfg(unix)]
#[test]
fn changed_symlink_cannot_reuse_a_resolved_path_grant() {
    use std::os::unix::fs::symlink;
    let temp = tempfile::tempdir().unwrap();
    let project = temp.path().join("project");
    let requested_dir = temp.path().join("requested");
    let first_dir = temp.path().join("first");
    let second_dir = temp.path().join("second");
    for path in [&project, &requested_dir, &first_dir, &second_dir] {
        std::fs::create_dir(path).unwrap();
    }
    let first = first_dir.join("report.md");
    let second = second_dir.join("report.md");
    std::fs::write(&first, "first").unwrap();
    std::fs::write(&second, "second").unwrap();
    let requested = requested_dir.join("report.md");
    symlink(&first, &requested).unwrap();
    let mut router = router(project, AskAll);
    let call = call(&requested);
    let mut response = None;
    for stage in ["requested_external", "requested_read", "resolved_external"] {
        let ToolOutcome::Pause { payload, .. } = router
            .execute(&call, response.as_ref(), &NeverCancel)
            .unwrap()
        else {
            panic!("expected {stage}");
        };
        assert_eq!(payload["documentAuth"]["stage"], stage);
        response = Some(approve(payload));
    }
    std::fs::remove_file(&requested).unwrap();
    symlink(&second, &requested).unwrap();
    let result = router
        .execute(&call, response.as_ref(), &NeverCancel)
        .unwrap();
    assert!(
        matches!(result, ToolOutcome::Failed(ref code)
            if code == "invalid_document_approval" || code == "stale_document_approval"),
        "stale target must fail closed: {result:?}"
    );
}

#[cfg(unix)]
#[test]
fn intermediate_symlink_swap_after_final_policy_is_denied() {
    use std::os::unix::fs::symlink;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    struct Swap {
        final_path: PathBuf,
        nested: PathBuf,
        moved: PathBuf,
        other: PathBuf,
        done: Arc<AtomicBool>,
    }
    impl ApprovalPolicy for Swap {
        fn decide(&self, context: ApprovalContext<'_>) -> PolicyDecision {
            if context.authorized_path == Some(self.final_path.as_path())
                && !self.done.swap(true, Ordering::SeqCst)
            {
                std::fs::rename(&self.nested, &self.moved).unwrap();
                symlink(&self.other, &self.nested).unwrap();
            }
            PolicyDecision::Allow
        }
    }
    let temp = tempfile::tempdir().unwrap();
    let project = temp.path().join("project");
    let nested = project.join("nested");
    let moved = project.join("moved");
    let other = project.join("other");
    std::fs::create_dir_all(&nested).unwrap();
    std::fs::create_dir_all(&other).unwrap();
    std::fs::write(nested.join("report.md"), "approved").unwrap();
    std::fs::write(other.join("report.md"), "swapped").unwrap();
    let alias = project.join("alias.md");
    symlink(nested.join("report.md"), &alias).unwrap();
    let mut router = router(
        project,
        Swap {
            final_path: nested.join("report.md"),
            nested,
            moved,
            other,
            done: Arc::new(AtomicBool::new(false)),
        },
    );
    assert_eq!(
        router.execute(&call(&alias), None, &NeverCancel).unwrap(),
        ToolOutcome::Failed("tool_access_denied".into())
    );
}
