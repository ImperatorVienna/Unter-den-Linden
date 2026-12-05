#![cfg(all(target_os = "linux", target_arch = "x86_64"))]

use linden_desktop_tools::DesktopTools;
use linden_tool_api::NeverCancel;
use linden_tool_router::{BackendFailure, LocalBackend};
use serde_json::{json, Value};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Command;

fn git(root: &Path, args: &[&str]) {
    let output = Command::new("git")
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

fn status(tools: &mut DesktopTools, root: &Path) -> Result<Value, BackendFailure> {
    tools.invoke(
        "git_status",
        json!({"path":"."}).as_object().unwrap(),
        Some(root),
        &NeverCancel,
    )
}

#[test]
fn git_status_reports_bounded_changes_from_exact_work_root() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("work");
    repository(&root);
    std::fs::write(root.join("tracked.txt"), "after\n").unwrap();
    std::fs::write(root.join("new.txt"), "new\n").unwrap();
    let mut tools = DesktopTools::from_workspace_roots([root.clone()]).unwrap();
    let result = status(&mut tools, &root).unwrap();
    assert_eq!(
        result,
        json!({"files":[
            {"path":"new.txt","status":"??"},
            {"path":"tracked.txt","status":" M"}
        ]})
    );
    std::fs::create_dir(root.join("subdir")).unwrap();
    assert_eq!(
        tools.invoke(
            "git_status",
            json!({"path":"subdir"}).as_object().unwrap(),
            Some(&root.join("subdir")),
            &NeverCancel,
        ),
        Err(BackendFailure::Denied)
    );
}

#[test]
fn git_status_rejects_replaced_root_and_excessive_output() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("work");
    repository(&root);
    let mut tools = DesktopTools::from_workspace_roots([root.clone()]).unwrap();
    std::fs::rename(&root, temp.path().join("retired")).unwrap();
    repository(&root);
    std::fs::write(root.join("new.txt"), "new\n").unwrap();
    assert_eq!(status(&mut tools, &root), Err(BackendFailure::Denied));

    let mut tools = DesktopTools::from_workspace_roots([root.clone()]).unwrap();
    for index in 0..201 {
        std::fs::write(root.join(format!("file-{index:03}.txt")), "fixture").unwrap();
    }
    assert_eq!(
        status(&mut tools, &root),
        Err(BackendFailure::Reported("git_status_too_many_files"))
    );
}

#[test]
fn git_status_ignores_hostile_git_environment() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("work");
    let other = temp.path().join("other");
    repository(&root);
    repository(&other);
    std::fs::write(root.join("only-work.txt"), "fixture").unwrap();
    std::fs::write(other.join("only-other.txt"), "fixture").unwrap();
    let fake_bin = temp.path().join("fake-bin");
    std::fs::create_dir(&fake_bin).unwrap();
    let fake_git = fake_bin.join("git");
    std::fs::write(&fake_git, "#!/bin/sh\n: > fake-git-invoked\nexit 77\n").unwrap();
    std::fs::set_permissions(&fake_git, std::fs::Permissions::from_mode(0o755)).unwrap();
    let output = Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("git_status_environment_probe")
        .env("LINDEN_GIT_STATUS_PROBE_ROOT", &root)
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
fn git_status_environment_probe() {
    let Some(root) = std::env::var_os("LINDEN_GIT_STATUS_PROBE_ROOT") else {
        return;
    };
    let root = std::path::PathBuf::from(root);
    let mut tools = DesktopTools::from_workspace_roots([root.clone()]).unwrap();
    assert_eq!(
        status(&mut tools, &root).unwrap(),
        json!({"files":[{"path":"only-work.txt","status":"??"}]})
    );
}

#[test]
fn git_status_rejects_repository_outside_authorized_root() {
    let temp = tempfile::tempdir().unwrap();
    let repository_root = temp.path().join("repo");
    repository(&repository_root);
    let selected = repository_root.join("selected-subdirectory");
    std::fs::create_dir(&selected).unwrap();
    std::fs::write(repository_root.join("outside.txt"), "not granted").unwrap();
    let mut tools = DesktopTools::from_workspace_roots([selected.clone()]).unwrap();
    assert_eq!(status(&mut tools, &selected), Err(BackendFailure::Denied));
}
