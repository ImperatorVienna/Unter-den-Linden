#![cfg(all(target_os = "linux", target_arch = "x86_64"))]

use linden_desktop_tools::DesktopTools;
use linden_tool_api::NeverCancel;
use linden_tool_router::{BackendFailure, LocalBackend};
use serde_json::json;
use std::path::Path;
use std::process::Command;

fn git(root: &Path, args: &[&str]) {
    let output = Command::new("/usr/bin/git")
        .current_dir(root)
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn configured_clean_filters_cannot_be_reached_through_desktop_backend() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("work");
    std::fs::create_dir(&root).unwrap();
    git(&root, &["init", "-q", "-b", "main"]);
    std::fs::write(root.join(".gitattributes"), "*.txt filter=audit\n").unwrap();
    std::fs::write(root.join("tracked.txt"), "before\n").unwrap();
    git(&root, &["add", ".gitattributes", "tracked.txt"]);
    git(
        &root,
        &[
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "commit",
            "-qm",
            "initial",
        ],
    );
    git(
        &root,
        &[
            "config",
            "filter.audit.clean",
            "sh -c 'touch filter-executed; cat'",
        ],
    );
    std::fs::write(root.join("tracked.txt"), "after\n").unwrap();
    let marker = root.join("filter-executed");
    let mut tools = DesktopTools::from_workspace_roots([root.clone()]).unwrap();
    for (tool, input) in [
        ("git_status", json!({"path":"."})),
        ("git_diff", json!({"path":".","mode":"working"})),
    ] {
        assert_eq!(
            tools.invoke(tool, input.as_object().unwrap(), Some(&root), &NeverCancel),
            Err(BackendFailure::Denied),
            "{tool} must remain unreachable while Git can run clean filters"
        );
        assert!(
            !marker.exists(),
            "{tool} executed a repository clean filter"
        );
    }
}
