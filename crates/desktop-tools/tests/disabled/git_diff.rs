#![cfg(all(target_os = "linux", target_arch = "x86_64"))]

use linden_desktop_tools::DesktopTools;
use linden_tool_api::{Cancellation, NeverCancel};
use linden_tool_router::{BackendFailure, LocalBackend};
use serde_json::{json, Value};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};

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
        "git {:?}: {}",
        args,
        String::from_utf8_lossy(&output.stderr)
    );
}

fn repository(root: &Path) {
    std::fs::create_dir(root).unwrap();
    git(root, &["init", "-q", "-b", "main"]);
    std::fs::write(root.join("tracked.txt"), "before\n").unwrap();
    git(root, &["add", "tracked.txt"]);
    git(
        root,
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
}

fn invoke(
    tools: &mut DesktopTools,
    root: &Path,
    path: &str,
    mode: &str,
    base: Option<&str>,
    cancel: &dyn Cancellation,
) -> Result<Value, BackendFailure> {
    let mut input = json!({"path":path,"mode":mode,"context":3});
    if let Some(base) = base {
        input["base"] = json!(base);
    }
    tools.invoke(
        "git_diff",
        input.as_object().unwrap(),
        Some(&root.join(path)),
        cancel,
    )
}

fn file<'a>(result: &'a Value, name: &str) -> &'a Value {
    result["files"]
        .as_array()
        .unwrap()
        .iter()
        .find(|file| file["file"] == name)
        .unwrap()
}

#[test]
fn git_diff_distinguishes_working_branch_and_committed_changes() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("work");
    repository(&root);
    git(&root, &["checkout", "-qb", "feature"]);
    std::fs::write(root.join("tracked.txt"), "committed\n").unwrap();
    git(&root, &["add", "tracked.txt"]);
    git(
        &root,
        &[
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "commit",
            "-qm",
            "feature",
        ],
    );
    std::fs::write(root.join("tracked.txt"), "working\n").unwrap();
    std::fs::write(root.join("new.txt"), "new\n").unwrap();
    let mut tools = DesktopTools::from_workspace_roots([root.clone()]).unwrap();

    let working = invoke(&mut tools, &root, ".", "working", None, &NeverCancel).unwrap();
    assert_eq!(working["files"].as_array().unwrap().len(), 2);
    assert_eq!(file(&working, "tracked.txt")["status"], "modified");
    assert!(file(&working, "tracked.txt")["patch"]
        .as_str()
        .unwrap()
        .contains("+working"));
    assert_eq!(file(&working, "new.txt")["status"], "added");
    assert_eq!(file(&working, "new.txt")["additions"], 1);

    let committed = invoke(
        &mut tools,
        &root,
        ".",
        "committed",
        Some("main"),
        &NeverCancel,
    )
    .unwrap();
    assert_eq!(committed["files"].as_array().unwrap().len(), 1);
    assert!(file(&committed, "tracked.txt")["patch"]
        .as_str()
        .unwrap()
        .contains("+committed"));
    let branch = invoke(&mut tools, &root, ".", "branch", Some("main"), &NeverCancel).unwrap();
    assert_eq!(branch["files"].as_array().unwrap().len(), 2);
    assert!(file(&branch, "tracked.txt")["patch"]
        .as_str()
        .unwrap()
        .contains("+working"));
    assert_eq!(
        invoke(&mut tools, &root, ".", "committed", None, &NeverCancel).unwrap()["files"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn git_diff_bounds_files_and_reports_binary_without_content() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("work");
    repository(&root);
    std::fs::write(root.join("binary.dat"), b"\0tracked\x01").unwrap();
    git(&root, &["add", "binary.dat"]);
    std::fs::write(root.join("loose.bin"), b"\0untracked\x01").unwrap();
    let mut tools = DesktopTools::from_workspace_roots([root.clone()]).unwrap();
    let result = invoke(&mut tools, &root, ".", "working", None, &NeverCancel).unwrap();
    for name in ["binary.dat", "loose.bin"] {
        let entry = file(&result, name);
        assert_eq!(entry["additions"], 0);
        assert_eq!(entry["deletions"], 0);
        assert!(entry["patch"].as_str().unwrap().contains("Binary files"));
        assert!(!entry["patch"].as_str().unwrap().contains("untracked"));
    }

    for index in 0..201 {
        std::fs::write(root.join(format!("file-{index:03}.txt")), "x").unwrap();
    }
    assert_eq!(
        invoke(&mut tools, &root, ".", "working", None, &NeverCancel),
        Err(BackendFailure::Reported("git_diff_too_many_files"))
    );
}

#[test]
fn git_diff_rejects_invalid_base_and_non_root_path() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("work");
    repository(&root);
    std::fs::create_dir(root.join("subdir")).unwrap();
    let mut tools = DesktopTools::from_workspace_roots([root.clone()]).unwrap();
    for base in ["HEAD~1", "-evil", "missing"] {
        assert_eq!(
            invoke(&mut tools, &root, ".", "branch", Some(base), &NeverCancel),
            Err(BackendFailure::InvalidInput)
        );
    }
    assert_eq!(
        invoke(&mut tools, &root, "subdir", "working", None, &NeverCancel),
        Err(BackendFailure::Denied)
    );
}

#[test]
fn git_diff_rejects_replaced_root_and_cancellation() {
    struct CancelAfter(AtomicUsize);
    impl Cancellation for CancelAfter {
        fn is_cancelled(&self) -> bool {
            self.0.fetch_add(1, Ordering::SeqCst) >= 2
        }
    }
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("work");
    repository(&root);
    std::fs::write(root.join("tracked.txt"), "after\n").unwrap();
    let mut tools = DesktopTools::from_workspace_roots([root.clone()]).unwrap();
    assert_eq!(
        invoke(
            &mut tools,
            &root,
            ".",
            "working",
            None,
            &CancelAfter(AtomicUsize::new(0))
        ),
        Err(BackendFailure::Cancelled)
    );
    std::fs::rename(&root, temp.path().join("retired")).unwrap();
    repository(&root);
    assert_eq!(
        invoke(&mut tools, &root, ".", "working", None, &NeverCancel),
        Err(BackendFailure::Denied)
    );
}

#[test]
fn git_diff_ignores_hostile_git_environment() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("work");
    let other = temp.path().join("other");
    repository(&root);
    repository(&other);
    std::fs::write(root.join("tracked.txt"), "only work\n").unwrap();
    std::fs::write(other.join("tracked.txt"), "only other\n").unwrap();
    let fake_bin = temp.path().join("fake-bin");
    std::fs::create_dir(&fake_bin).unwrap();
    let fake_git = fake_bin.join("git");
    std::fs::write(&fake_git, "#!/bin/sh\n: > fake-git-invoked\nexit 77\n").unwrap();
    std::fs::set_permissions(&fake_git, std::fs::Permissions::from_mode(0o755)).unwrap();
    let output = Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("git_diff_environment_probe")
        .env("LINDEN_GIT_DIFF_PROBE_ROOT", &root)
        .env("GIT_DIR", other.join(".git"))
        .env("GIT_WORK_TREE", &other)
        .env("GIT_INDEX_FILE", other.join(".git/index"))
        .env("PATH", &fake_bin)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!root.join("fake-git-invoked").exists());
}

#[test]
fn git_diff_environment_probe() {
    let Some(root) = std::env::var_os("LINDEN_GIT_DIFF_PROBE_ROOT") else {
        return;
    };
    let root = std::path::PathBuf::from(root);
    let mut tools = DesktopTools::from_workspace_roots([root.clone()]).unwrap();
    let result = invoke(&mut tools, &root, ".", "working", None, &NeverCancel).unwrap();
    assert!(file(&result, "tracked.txt")["patch"]
        .as_str()
        .unwrap()
        .contains("+only work"));
}

#[test]
fn git_diff_rejects_swapped_tracked_path() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("work");
    repository(&root);
    std::fs::create_dir(root.join("nested")).unwrap();
    std::fs::write(root.join("nested/tracked.txt"), "inside\n").unwrap();
    git(&root, &["add", "nested/tracked.txt"]);
    git(
        &root,
        &[
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.invalid",
            "commit",
            "-qm",
            "nested",
        ],
    );
    let outside = temp.path().join("outside");
    std::fs::create_dir(&outside).unwrap();
    std::fs::write(outside.join("tracked.txt"), "OUTSIDE_SECRET\n").unwrap();
    std::fs::rename(root.join("nested"), temp.path().join("retired")).unwrap();
    symlink(&outside, root.join("nested")).unwrap();
    let mut tools = DesktopTools::from_workspace_roots([root.clone()]).unwrap();
    assert_eq!(
        invoke(&mut tools, &root, ".", "working", None, &NeverCancel),
        Err(BackendFailure::Denied)
    );
}

#[test]
fn git_diff_without_head_fails_closed_on_staged_deletion() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("work");
    std::fs::create_dir(&root).unwrap();
    git(&root, &["init", "-q", "-b", "main"]);
    std::fs::write(root.join("staged.txt"), "brief\n").unwrap();
    git(&root, &["add", "staged.txt"]);
    std::fs::remove_file(root.join("staged.txt")).unwrap();
    let mut tools = DesktopTools::from_workspace_roots([root.clone()]).unwrap();
    assert_eq!(
        invoke(&mut tools, &root, ".", "working", None, &NeverCancel),
        Err(BackendFailure::Denied)
    );
}

#[test]
fn git_diff_rejects_swapped_tracked_file_symlink() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("work");
    repository(&root);
    let outside = temp.path().join("outside-secret.txt");
    std::fs::write(&outside, "OUTSIDE_SECRET\n").unwrap();
    std::fs::remove_file(root.join("tracked.txt")).unwrap();
    symlink(&outside, root.join("tracked.txt")).unwrap();
    let mut tools = DesktopTools::from_workspace_roots([root.clone()]).unwrap();
    assert_eq!(
        invoke(&mut tools, &root, ".", "working", None, &NeverCancel),
        Err(BackendFailure::Denied)
    );
}

#[test]
fn git_diff_without_head_reviews_staged_addition() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("work");
    std::fs::create_dir(&root).unwrap();
    git(&root, &["init", "-q", "-b", "main"]);
    std::fs::write(root.join("staged.txt"), "brief\n").unwrap();
    git(&root, &["add", "staged.txt"]);
    let mut tools = DesktopTools::from_workspace_roots([root.clone()]).unwrap();
    let result = invoke(&mut tools, &root, ".", "working", None, &NeverCancel).unwrap();
    assert_eq!(file(&result, "staged.txt")["status"], "added");
    assert!(file(&result, "staged.txt")["patch"]
        .as_str()
        .unwrap()
        .contains("+brief"));
    let branch = invoke(&mut tools, &root, ".", "branch", None, &NeverCancel).unwrap();
    assert_eq!(file(&branch, "staged.txt")["status"], "added");
    let committed = invoke(&mut tools, &root, ".", "committed", None, &NeverCancel).unwrap();
    assert!(committed["files"].as_array().unwrap().is_empty());
}

#[test]
fn model_git_reads_fail_closed_for_linked_worktree_gitdir() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("work");
    repository(&root);
    let linked = temp.path().join("linked");
    git(
        &root,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "linked",
            linked.to_str().unwrap(),
        ],
    );
    let mut tools = DesktopTools::from_workspace_roots([linked.clone()]).unwrap();
    assert_eq!(
        invoke(&mut tools, &linked, ".", "working", None, &NeverCancel),
        Err(BackendFailure::Denied)
    );
    assert_eq!(
        tools.invoke(
            "git_status",
            json!({"path":"."}).as_object().unwrap(),
            Some(&linked),
            &NeverCancel,
        ),
        Err(BackendFailure::Denied)
    );
}

#[test]
fn git_diff_caps_untracked_copy_and_tracked_patch() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("work");
    repository(&root);
    let mut tools = DesktopTools::from_workspace_roots([root.clone()]).unwrap();
    std::fs::write(root.join("large-untracked.txt"), vec![b'x'; 10_000_001]).unwrap();
    assert_eq!(
        invoke(&mut tools, &root, ".", "working", None, &NeverCancel),
        Err(BackendFailure::Reported("git_diff_untracked_unavailable"))
    );
    std::fs::remove_file(root.join("large-untracked.txt")).unwrap();
    std::fs::write(root.join("tracked.txt"), vec![b'x'; 10_000_001]).unwrap();
    assert_eq!(
        invoke(&mut tools, &root, ".", "working", None, &NeverCancel),
        Err(BackendFailure::Reported("git_diff_output_too_large"))
    );
}
