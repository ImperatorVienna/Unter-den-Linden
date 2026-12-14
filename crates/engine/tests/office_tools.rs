#![cfg(feature = "desktop")]
//! The Office editing tools (`docs/office-document-tools-design.zh-CN.md`):
//! create only new files, edit all-or-nothing, convert beside the original,
//! and ask with the same actions as `write` and `edit`. Every file lives in a
//! temporary workspace.

use linden_core::local_tools::{desktop_tool_router, DesktopLocalTools, NoMcp};
use linden_tool_api::{NeverCancel, ToolCall, ToolExecutor, ToolOutcome};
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
}

const FIXTURES: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../features/document/tests/fixtures"
);

fn router<P: ApprovalPolicy>(root: &Path, policy: P) -> ToolRouter<DesktopLocalTools, NoMcp, P> {
    desktop_tool_router(
        root.join("account"),
        [root.to_path_buf()],
        policy,
        None,
        None,
    )
    .unwrap()
    .0
}

fn run<P: ApprovalPolicy>(
    router: &mut ToolRouter<DesktopLocalTools, NoMcp, P>,
    name: &str,
    input: Value,
) -> ToolOutcome {
    let call = ToolCall {
        id: format!("{name}-call"),
        name: name.into(),
        input,
    };
    router.execute(&call, None, &NeverCancel).unwrap()
}

fn complete(outcome: ToolOutcome) -> Value {
    let ToolOutcome::Complete(value) = outcome else {
        panic!("expected a result, got {outcome:?}");
    };
    value
}

fn failed(outcome: ToolOutcome) -> String {
    let ToolOutcome::Failed(message) = outcome else {
        panic!("expected a failure, got {outcome:?}");
    };
    message
}

fn read<P: ApprovalPolicy>(
    router: &mut ToolRouter<DesktopLocalTools, NoMcp, P>,
    path: &Path,
) -> String {
    complete(run(router, "linden_document_read", json!({"path": path})))["content"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn copy_fixture(root: &Path, name: &str) -> PathBuf {
    let target = root.join(name);
    std::fs::copy(format!("{FIXTURES}/{name}"), &target).unwrap();
    target
}

#[test]
fn create_makes_only_new_office_files() {
    let temp = tempfile::tempdir().unwrap();
    let mut router = router(temp.path(), Allow);
    let report = temp.path().join("report.docx");
    let markdown = "# Quarterly report\n\nRevenue grew.\n\n- one\n- two\n";
    let created = complete(run(
        &mut router,
        "linden_document_create",
        json!({"path": report, "markdown": markdown}),
    ));
    assert!(created["bytes"].as_u64().unwrap() > 0);
    assert!(read(&mut router, &report).contains("Revenue grew."));

    let before = std::fs::read(&report).unwrap();
    let again = failed(run(
        &mut router,
        "linden_document_create",
        json!({"path": report, "markdown": "# Other"}),
    ));
    assert!(again.contains("already exists"), "{again}");
    assert_eq!(std::fs::read(&report).unwrap(), before);

    let text = failed(run(
        &mut router,
        "linden_document_create",
        json!({"path": temp.path().join("notes.txt"), "markdown": "x"}),
    ));
    assert!(text.contains(".docx, .xlsx or .pptx"), "{text}");
    assert!(!temp.path().join("notes.txt").exists());
}

#[test]
fn edit_applies_every_operation_or_leaves_the_file_unchanged() {
    let temp = tempfile::tempdir().unwrap();
    let mut router = router(temp.path(), Allow);
    let workbook = copy_fixture(temp.path(), "formula.xlsx");
    let edited = complete(run(
        &mut router,
        "linden_document_edit",
        json!({"path": workbook, "operations": [
            {"set_cell": {"sheet": 1, "cell": "A1", "value": 150}},
            {"set_cell": {"sheet": 1, "cell": "A2", "value": "已核对"}},
        ]}),
    ));
    assert_eq!(edited["changes"], json!([1, 1]));
    let text = read(&mut router, &workbook);
    assert!(text.contains("| 1 | 150 | 80 |"), "{text}");
    assert!(text.contains("| 2 | 已核对 |"), "{text}");

    let before = std::fs::read(&workbook).unwrap();
    let wrong_kind = failed(run(
        &mut router,
        "linden_document_edit",
        json!({"path": workbook, "operations": [{"replace": {"find": "150", "with": "1"}}]}),
    ));
    assert!(wrong_kind.starts_with("Item 1:"), "{wrong_kind}");
    let bad_sheet = failed(run(
        &mut router,
        "linden_document_edit",
        json!({"path": workbook, "operations": [
            {"set_cell": {"sheet": 1, "cell": "B1", "value": 1}},
            {"set_cell": {"sheet": 9, "cell": "B1", "value": 1}},
        ]}),
    ));
    assert!(bad_sheet.starts_with("Item 2:"), "{bad_sheet}");
    assert_eq!(std::fs::read(&workbook).unwrap(), before);

    let words = copy_fixture(temp.path(), "word.docx");
    let original = std::fs::read(&words).unwrap();
    let missing = failed(run(
        &mut router,
        "linden_document_edit",
        json!({"path": words, "operations": [
            {"replace": {"find": "Word", "with": "Writer"}},
            {"replace": {"find": "NOT IN THE DOCUMENT", "with": "x"}},
        ]}),
    ));
    assert!(
        missing.starts_with("Item 2:") && missing.contains("not found"),
        "{missing}"
    );
    assert_eq!(std::fs::read(&words).unwrap(), original);
    complete(run(
        &mut router,
        "linden_document_edit",
        json!({"path": words, "operations": [{"replace": {"find": "Word", "with": "Writer"}}]}),
    ));
    assert!(read(&mut router, &words).contains("Writer"));

    let legacy = copy_fixture(temp.path(), "office97.xls");
    let old = failed(run(
        &mut router,
        "linden_document_edit",
        json!({"path": legacy, "operations": [{"set_cell": {"sheet": 1, "cell": "A1", "value": 1}}]}),
    ));
    assert!(old.contains("linden_document_convert"), "{old}");
}

#[test]
fn convert_writes_a_new_file_beside_the_original() {
    let temp = tempfile::tempdir().unwrap();
    let mut router = router(temp.path(), Allow);
    let legacy = copy_fixture(temp.path(), "office97.xls");
    let original = std::fs::read(&legacy).unwrap();
    let converted = complete(run(
        &mut router,
        "linden_document_convert",
        json!({"path": legacy}),
    ));
    let modern = temp.path().join("office97.xlsx");
    assert_eq!(converted["path"], modern.to_string_lossy().as_ref());
    assert!(read(&mut router, &modern).contains("LINDEN_XLS_8531"));
    assert_eq!(std::fs::read(&legacy).unwrap(), original);
    let again = failed(run(
        &mut router,
        "linden_document_convert",
        json!({"path": legacy}),
    ));
    assert!(again.contains("already exists"), "{again}");
    let modern_input = failed(run(
        &mut router,
        "linden_document_convert",
        json!({"path": modern}),
    ));
    assert!(modern_input.contains("Only old"), "{modern_input}");
}

#[test]
fn office_tools_ask_like_write_and_edit_and_stay_in_the_workspace() {
    let temp = tempfile::tempdir().unwrap();
    let workspace = temp.path().join("work");
    std::fs::create_dir(&workspace).unwrap();
    let workbook = copy_fixture(&workspace, "formula.xlsx");
    let mut asking = router(&workspace, AskAll);
    for (name, input, action) in [
        (
            "linden_document_create",
            json!({"path": workspace.join("new.docx"), "markdown": "# x"}),
            "write",
        ),
        (
            "linden_document_edit",
            json!({"path": workbook, "operations": [{"set_cell": {"sheet": 1, "cell": "A1", "value": 1}}]}),
            "edit",
        ),
    ] {
        let ToolOutcome::Pause { payload, .. } = run(&mut asking, name, input) else {
            panic!("{name} should ask first");
        };
        assert_eq!(payload["action"], action, "{name}");
        assert_eq!(payload["tool"], name);
    }
    let outside = copy_fixture(temp.path(), "word.docx");
    let untouched = std::fs::read(&outside).unwrap();
    let mut allowed = router(&workspace, Allow);
    let outcome = run(
        &mut allowed,
        "linden_document_edit",
        json!({"path": outside, "operations": [{"replace": {"find": "Word", "with": "x"}}]}),
    );
    assert!(!matches!(outcome, ToolOutcome::Complete(_)), "{outcome:?}");
    assert_eq!(std::fs::read(&outside).unwrap(), untouched);
}
