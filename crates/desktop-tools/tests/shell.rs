#![cfg(all(target_os = "linux", target_arch = "x86_64"))]

use linden_desktop_tools::shell::{
    ShellEnvironment, ShellLeaseRegistry, ShellRunner, MAX_COMMAND_BYTES, MAX_OUTPUT_BYTES,
    MAX_TIMEOUT, SCRIPT_OUTPUT_BYTES,
};
use linden_tool_api::{Cancellation, NeverCancel};
use serde_json::json;
use std::fs;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::{symlink, MetadataExt, PermissionsExt};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::thread;
use std::time::{Duration, Instant};

fn environment() -> ShellEnvironment {
    ShellEnvironment::from_host_snapshot_with_git("{}", std::path::Path::new("/usr/bin/git"))
        .unwrap()
}

fn write_executable(path: &std::path::Path, content: &str) {
    fs::write(path, content).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

#[test]
fn strict_host_snapshot_and_engine_environment_isolation() {
    for invalid in [
        "",
        "null",
        "[]",
        "{",
        r#"{"A":1}"#,
        r#"{"PATH":"/usr/bin:/bin"}"#,
        r#"{"HOST_MARKER":"harmless-looking"}"#,
        r#"{"OPENAI_API_KEY":"synthetic-value"}"#,
        r#"{"GH_TOKEN":"synthetic-value"}"#,
        r#"{"LINDEN_HTTP_PASSWORD":""}"#,
        r#"{"HTTP_PROXY":""}"#,
        r#"{"BASH_ENV":""}"#,
        r#"{"LD_PRELOAD":""}"#,
    ] {
        let error = ShellEnvironment::from_host_snapshot_with_git(
            invalid,
            std::path::Path::new("/usr/bin/git"),
        )
        .err()
        .unwrap();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(error.to_string(), "invalid shell configuration");
    }
    assert!(ShellEnvironment::from_host_snapshot_with_git(
        &" ".repeat(1025),
        std::path::Path::new("/usr/bin/git")
    )
    .is_err());
    let root = tempfile::tempdir().unwrap();
    let runner = ShellRunner::new(root.path(), environment()).unwrap();
    let result = runner
        .run(
            "printf '%s|%s|%s|%s|%s|%s' \"$PATH\" \"${HOME-unset}\" \"${OPENAI_API_KEY-unset}\" \"${GH_TOKEN-unset}\" \"$GIT_TERMINAL_PROMPT\" \"${GIT_CONFIG_GLOBAL-unset}\"",
            Duration::from_secs(2),
            &NeverCancel,
        )
        .unwrap();
    assert_eq!(
        result.output,
        "/run/linden-git:/usr/bin:/bin|unset|unset|unset|0|unset"
    );
    assert_eq!(result.exit, Some(0));
    assert!(!result.truncated);
    assert!(!result.timeout);
}

#[test]
fn system_git_is_selected_inside_sandbox() {
    let root = tempfile::tempdir().unwrap();
    let runner = ShellRunner::new(root.path(), environment()).unwrap();
    let result = runner
        .run(
            r#"git --version; printf '|%s|%s' "$npm_config_git" "$PATH""#,
            Duration::from_secs(2),
            &NeverCancel,
        )
        .unwrap();
    assert_eq!(result.exit, Some(0));
    assert!(result.output.starts_with("git version "));
    assert!(result
        .output
        .ends_with("|/usr/bin/git|/run/linden-git:/usr/bin:/bin"));
}

#[test]
fn component_launcher_sees_only_its_selected_install_root() {
    let fixture = tempfile::tempdir().unwrap();
    let work = fixture.path().join("work");
    let root = fixture.path().join("components/git/2.56.0");
    fs::create_dir_all(root.join("launcher")).unwrap();
    fs::create_dir_all(root.join("bin")).unwrap();
    fs::create_dir_all(root.join("libexec/git-core")).unwrap();
    fs::create_dir_all(root.join("share/git-core/templates")).unwrap();
    fs::create_dir(&work).unwrap();
    fs::write(
        root.join("manifest.json"),
        r#"{"components":{"git":{"version":"2.56.0"}}}"#,
    )
    .unwrap();
    fs::write(root.join("share/git-core/templates/marker"), "template").unwrap();
    write_executable(
        &root.join("launcher/git"),
        r#"#!/bin/sh
root=${0%/launcher/git}
export PATH="$root/bin:$root/libexec/git-core:$PATH"
export GIT_EXEC_PATH="$root/libexec/git-core"
export GIT_TEMPLATE_DIR="$root/share/git-core/templates"
exec "$root/bin/git" "$@"
"#,
    );
    write_executable(
        &root.join("bin/git"),
        r#"#!/bin/sh
printf 'component:%s:%s' "$(cat "$GIT_TEMPLATE_DIR/marker")" "$GIT_EXEC_PATH"
"#,
    );
    let selected = root.join("launcher/git");
    let env = ShellEnvironment::from_host_snapshot_with_git("{}", &selected).unwrap();
    let runner = ShellRunner::new(&work, env).unwrap();
    let result = runner
        .run("git --version", Duration::from_secs(2), &NeverCancel)
        .unwrap();
    assert_eq!(result.exit, Some(0), "{}", result.output);
    assert_eq!(
        result.output,
        format!(
            "component:template:{}",
            root.join("libexec/git-core").display()
        )
    );
    let write = runner
        .run(
            "printf unsafe > \"${npm_config_git%/launcher/git}/bin/created\"",
            Duration::from_secs(2),
            &NeverCancel,
        )
        .unwrap();
    assert_ne!(write.exit, Some(0));
    assert!(!root.join("bin/created").exists());
}

#[test]
fn selected_component_and_work_folder_can_overlap() {
    for component_inside_work in [true, false] {
        let fixture = tempfile::tempdir().unwrap();
        let (work, component) = if component_inside_work {
            let work = fixture.path().join("work");
            let component = work.join("components/git/2.56.0");
            (work, component)
        } else {
            let component = fixture.path().join("components/git/2.56.0");
            let work = component.join("work");
            (work, component)
        };
        fs::create_dir_all(component.join("launcher")).unwrap();
        fs::create_dir_all(component.join("bin")).unwrap();
        fs::create_dir_all(&work).unwrap();
        write_executable(
            &component.join("launcher/git"),
            "#!/bin/sh\nroot=${0%/launcher/git}\nexec \"$root/bin/git\" \"$@\"\n",
        );
        write_executable(
            &component.join("bin/git"),
            "#!/bin/sh\nprintf selected-component\n",
        );
        let selected = component.join("launcher/git");
        let environment = ShellEnvironment::from_host_snapshot_with_git("{}", &selected).unwrap();
        let runner = ShellRunner::new(&work, environment).unwrap();
        let result = runner
            .run(
                "git --version; printf writable > marker",
                Duration::from_secs(2),
                &NeverCancel,
            )
            .unwrap();
        assert_eq!(result.exit, Some(0), "{}", result.output);
        assert_eq!(result.output, "selected-component");
        assert_eq!(fs::read_to_string(work.join("marker")).unwrap(), "writable");
    }
}

#[test]
fn custom_git_mount_is_one_file_and_does_not_fall_back() {
    let fixture = tempfile::tempdir().unwrap();
    let work = fixture.path().join("work");
    let custom = fixture.path().join("custom:with space");
    fs::create_dir(&work).unwrap();
    fs::create_dir(&custom).unwrap();
    let selected = custom.join("chosen git's binary");
    write_executable(&selected, "#!/bin/sh\nprintf custom-selected\n");
    fs::write(custom.join("unrelated-user-file"), "private").unwrap();
    let env = ShellEnvironment::from_host_snapshot_with_git("{}", &selected).unwrap();
    let runner = ShellRunner::new(&work, env).unwrap();
    let result = runner
        .run(
            "npm_config_git=/usr/bin/git git --version",
            Duration::from_secs(2),
            &NeverCancel,
        )
        .unwrap();
    assert_eq!(result.exit, Some(0));
    assert_eq!(result.output, "custom-selected");
    let unrelated = runner
        .run(
            "cat \"${npm_config_git%/chosen git's binary}/unrelated-user-file\"",
            Duration::from_secs(2),
            &NeverCancel,
        )
        .unwrap();
    assert_ne!(unrelated.exit, Some(0));
    assert!(!unrelated.output.contains("private"));

    fs::remove_file(&selected).unwrap();
    let error = runner
        .run("git --version", Duration::from_secs(2), &NeverCancel)
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::NotFound);
}

#[test]
fn custom_launcher_path_outside_component_layout_mounts_only_one_file() {
    let fixture = tempfile::tempdir().unwrap();
    let work = fixture.path().join("work");
    let custom = fixture.path().join("custom/launcher");
    fs::create_dir(&work).unwrap();
    fs::create_dir_all(&custom).unwrap();
    let selected = custom.join("git");
    write_executable(&selected, "#!/bin/sh\nprintf custom-launcher\n");
    fs::write(custom.join("unrelated-user-file"), "private").unwrap();
    let env = ShellEnvironment::from_host_snapshot_with_git("{}", &selected).unwrap();
    let runner = ShellRunner::new(&work, env).unwrap();
    let result = runner
        .run("git --version", Duration::from_secs(2), &NeverCancel)
        .unwrap();
    assert_eq!(result.exit, Some(0));
    assert_eq!(result.output, "custom-launcher");
    let unrelated = runner
        .run(
            "cat \"${npm_config_git%/git}/unrelated-user-file\"",
            Duration::from_secs(2),
            &NeverCancel,
        )
        .unwrap();
    assert_ne!(unrelated.exit, Some(0));
    assert!(!unrelated.output.contains("private"));
}

#[test]
fn broken_component_launcher_does_not_use_system_git() {
    let fixture = tempfile::tempdir().unwrap();
    let work = fixture.path().join("work");
    let launcher = fixture.path().join("components/git/2.56.0/launcher");
    fs::create_dir(&work).unwrap();
    fs::create_dir_all(&launcher).unwrap();
    let selected = launcher.join("git");
    write_executable(
        &selected,
        "#!/bin/sh\nroot=${0%/launcher/git}\nexec \"$root/bin/git\" \"$@\"\n",
    );
    let env = ShellEnvironment::from_host_snapshot_with_git("{}", &selected).unwrap();
    let runner = ShellRunner::new(&work, env).unwrap();
    let result = runner
        .run("git --version", Duration::from_secs(2), &NeverCancel)
        .unwrap();
    assert_ne!(result.exit, Some(0));
    assert!(!result.output.contains("git version"));
}

#[test]
fn invalid_host_git_selection_is_rejected() {
    let fixture = tempfile::tempdir().unwrap();
    let not_executable = fixture.path().join("git");
    fs::write(&not_executable, "#!/bin/sh\nexit 0\n").unwrap();
    let missing = fixture.path().join("missing/git");
    for selected in [
        std::path::Path::new(""),
        std::path::Path::new("relative/git"),
        not_executable.as_path(),
        missing.as_path(),
    ] {
        assert!(ShellEnvironment::from_host_snapshot_with_git("{}", selected).is_err());
    }
}

#[test]
fn missing_host_git_environment_is_rejected() {
    if std::env::var_os("LINDEN_SHELL_GIT_TEST_CHILD").is_some() {
        let error = ShellEnvironment::from_host_snapshot("{}").err().unwrap();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(error.to_string(), "host Git executable is not configured");
        return;
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("missing_host_git_environment_is_rejected")
        .env("LINDEN_SHELL_GIT_TEST_CHILD", "1")
        .env_remove("npm_config_git")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn shell_command_text_is_absent_from_host_argv() {
    let fixture = tempfile::tempdir().unwrap();
    let command_marker = format!("script-synthetic-private-{}", std::process::id());
    let runner = ShellRunner::new(fixture.path(), environment()).unwrap();
    let command = format!("printf '%s' '{command_marker}' > marker; /bin/sleep 1");
    let task = thread::spawn(move || {
        runner
            .run(&command, Duration::from_secs(3), &NeverCancel)
            .unwrap()
    });
    let marker = fixture.path().join("marker");
    let started = Instant::now();
    while !marker.exists() && started.elapsed() < Duration::from_secs(1) {
        thread::sleep(Duration::from_millis(5));
    }
    assert!(marker.exists(), "the shell did not start in time");
    // The synthetic script text is passed by a sealed descriptor, not by argv.
    for entry in fs::read_dir("/proc").unwrap().flatten() {
        if entry.file_name().to_string_lossy().parse::<u32>().is_err() {
            continue;
        }
        let cmdline = fs::read(entry.path().join("cmdline")).unwrap_or_default();
        assert!(
            !cmdline
                .windows(command_marker.len())
                .any(|part| part == command_marker.as_bytes()),
            "synthetic shell content appeared in process argv"
        );
    }
    let output = task.join().unwrap();
    assert_eq!(output.exit, Some(0));
    assert_eq!(fs::read_to_string(&marker).unwrap(), command_marker);
}

#[test]
fn special_host_filesystems_are_not_work_roots() {
    for root in ["/proc", "/sys", "/dev", "/run"] {
        if !std::path::Path::new(root).is_dir() {
            continue;
        }
        let error = ShellRunner::new(std::path::Path::new(root), environment())
            .err()
            .unwrap();
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied, "{root}");
    }
}

#[test]
fn registry_rejects_shell_root_inode_mismatches_in_both_directions() {
    let fixture = tempfile::tempdir().unwrap();
    let work = fixture.path().join("work");
    let saved = fixture.path().join("saved");
    let replacement = fixture.path().join("replacement");
    fs::create_dir(&work).unwrap();
    fs::create_dir(&replacement).unwrap();
    let original = fs::metadata(&work).unwrap();
    let original_identity = (original.dev(), original.ino());
    let other = fs::metadata(&replacement).unwrap();
    let replacement_identity = (other.dev(), other.ino());
    assert_ne!(original_identity, replacement_identity);

    // The host pins the original inode; the pathname is replaced before
    // ShellLeaseRegistry opens it. No lease for the replacement may appear.
    fs::rename(&work, &saved).unwrap();
    fs::rename(&replacement, &work).unwrap();
    let registry = ShellLeaseRegistry::default();
    let error = registry
        .grant("original-host", &work, original_identity)
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    assert!(registry.lease_for("original-host", &work).is_none());

    // In the reverse ordering, a host identity for the replacement must not
    // authorize the original directory when the pathname is restored.
    fs::rename(&work, &replacement).unwrap();
    fs::rename(&saved, &work).unwrap();
    let error = registry
        .grant("replacement-host", &work, replacement_identity)
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    assert!(registry.lease_for("replacement-host", &work).is_none());

    registry
        .grant("matching-host", &work, original_identity)
        .unwrap();
    assert!(registry.lease_for("matching-host", &work).is_some());
    registry.revoke_and_wait("matching-host");
}

#[test]
fn replaced_work_root_revokes_shell_runner() {
    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path().join("approved");
    let moved = fixture.path().join("approved-moved");
    let outside = fixture.path().join("outside");
    fs::create_dir(&root).unwrap();
    fs::create_dir(&outside).unwrap();
    let runner = ShellRunner::new(&root, environment()).unwrap();
    fs::rename(&root, &moved).unwrap();
    symlink(&outside, &root).unwrap();
    let error = runner
        .run(
            "printf unsafe > marker.txt",
            Duration::from_secs(2),
            &NeverCancel,
        )
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    assert!(!moved.join("marker.txt").exists());
    assert!(!outside.join("marker.txt").exists());
}

#[test]
fn approval_payload_binds_exact_command_timeout_root_and_lease() {
    let root = tempfile::tempdir().unwrap();
    let runner = ShellRunner::new(root.path(), environment()).unwrap();
    let command = "printf approved > marker";
    let timeout = Duration::from_secs(2);
    let approved = runner.approval_payload(command, timeout).unwrap();
    assert_eq!(approved["action"], "shell");
    assert_eq!(approved["shellCommand"], command);
    assert_eq!(approved["shellTimeoutMs"], 2000);
    assert_eq!(
        approved["shellRoot"],
        root.path()
            .canonicalize()
            .unwrap()
            .to_string_lossy()
            .as_ref()
    );
    assert_eq!(approved["shellLeaseID"], runner.lease().id());
    assert!(runner
        .run_approved("printf changed > marker", timeout, &approved, &NeverCancel,)
        .is_err());
    assert!(runner
        .run_approved(command, Duration::from_secs(1), &approved, &NeverCancel)
        .is_err());
    assert!(!root.path().join("marker").exists());

    // A new host grant of the same directory is not the old approval.
    let regranted = ShellRunner::new(root.path(), environment()).unwrap();
    assert_ne!(regranted.lease().id(), runner.lease().id());
    assert_eq!(
        regranted
            .run_approved(command, timeout, &approved, &NeverCancel)
            .unwrap_err()
            .kind(),
        io::ErrorKind::PermissionDenied
    );
    assert!(!root.path().join("marker").exists());

    let output = runner
        .run_approved(command, timeout, &approved, &NeverCancel)
        .unwrap();
    assert_eq!(output.exit, Some(0));
    assert_eq!(
        fs::read_to_string(root.path().join("marker")).unwrap(),
        "approved"
    );
    runner.lease().revoke();
    assert_eq!(
        runner
            .run_approved(command, timeout, &approved, &NeverCancel)
            .unwrap_err()
            .kind(),
        io::ErrorKind::PermissionDenied
    );
}

#[test]
fn revoking_lease_cancels_and_joins_all_parallel_commands() {
    let root = tempfile::tempdir().unwrap();
    let runner = Arc::new(ShellRunner::new(root.path(), environment()).unwrap());
    let lease = runner.lease();
    let mut runs = Vec::new();
    for index in 0..2 {
        let runner = runner.clone();
        runs.push(thread::spawn(move || {
            runner.run(
                &format!(
                    "printf started > started-{index}; /bin/sleep 5; printf late > late-{index}"
                ),
                Duration::from_secs(6),
                &NeverCancel,
            )
        }));
    }
    let began = Instant::now();
    while !(root.path().join("started-0").exists() && root.path().join("started-1").exists())
        && began.elapsed() < Duration::from_secs(2)
    {
        thread::sleep(Duration::from_millis(5));
    }
    assert!(root.path().join("started-0").exists());
    assert!(root.path().join("started-1").exists());
    let revoked_at = Instant::now();
    lease.revoke();
    assert!(revoked_at.elapsed() < Duration::from_secs(2));
    for run in runs {
        assert_eq!(
            run.join().unwrap().unwrap_err().kind(),
            io::ErrorKind::Interrupted
        );
    }
    thread::sleep(Duration::from_millis(250));
    assert!(!root.path().join("late-0").exists());
    assert!(!root.path().join("late-1").exists());
    assert_eq!(
        runner
            .run("printf after > after", Duration::from_secs(1), &NeverCancel)
            .unwrap_err()
            .kind(),
        io::ErrorKind::PermissionDenied
    );
    assert!(!root.path().join("after").exists());
}

#[test]
fn sandbox_confines_reads_and_writes_to_work_root() {
    let fixture = tempfile::tempdir().unwrap();
    let work = fixture.path().join("work");
    let outside = fixture.path().join("outside");
    fs::create_dir(&work).unwrap();
    fs::create_dir(&outside).unwrap();
    let target = outside.join("synthetic.txt");
    fs::write(&target, "synthetic outside").unwrap();
    symlink(&target, work.join("escape")).unwrap();
    // The target path is synthetic test data stored inside the approved root;
    // the shell environment remains the same fixed minimal set as production.
    fs::write(
        work.join("target-path"),
        target.to_string_lossy().as_bytes(),
    )
    .unwrap();
    let runner = ShellRunner::new(&work, environment()).unwrap();

    let inside = runner
        .run(
            "printf inside > marker.txt; /usr/bin/cat marker.txt",
            Duration::from_secs(2),
            &NeverCancel,
        )
        .unwrap();
    assert_eq!(inside.exit, Some(0));
    assert_eq!(inside.output, "inside");
    assert_eq!(
        fs::read_to_string(work.join("marker.txt")).unwrap(),
        "inside"
    );

    for command in [
        r#"TARGET=$(/usr/bin/cat target-path); /usr/bin/cat "$TARGET" >/dev/null"#,
        "/usr/bin/cat escape >/dev/null",
        r#"TARGET=$(/usr/bin/cat target-path); printf changed > "$TARGET""#,
        "printf changed > escape",
        "printf changed > /tmp/sandbox-escape",
    ] {
        let result = runner
            .run(command, Duration::from_secs(2), &NeverCancel)
            .unwrap();
        assert_ne!(result.exit, Some(0), "{command}");
    }
    assert_eq!(fs::read_to_string(target).unwrap(), "synthetic outside");
    assert!(!fixture.path().join("sandbox-escape").exists());
}

#[test]
fn sandbox_denies_socket_creation_without_contacting_network() {
    // Python is used only to ask the kernel for a local AF_UNIX socket. No
    // address is bound or contacted.
    if !std::path::Path::new("/usr/bin/python3").is_file() {
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let runner = ShellRunner::new(root.path(), environment()).unwrap();
    let result = runner
        .run(
            r#"/usr/bin/python3 -c 'import socket; socket.socket(socket.AF_UNIX)' >/dev/null"#,
            Duration::from_secs(2),
            &NeverCancel,
        )
        .unwrap();
    assert_ne!(result.exit, Some(0));
    assert!(result.output.contains("Operation not permitted"));
}

#[test]
fn sandbox_does_not_inherit_unrelated_host_file_descriptors() {
    if !std::path::Path::new("/usr/bin/python3").is_file() {
        return;
    }
    let fixture = tempfile::tempdir().unwrap();
    let work = fixture.path().join("work");
    fs::create_dir(&work).unwrap();
    let outside = fixture.path().join("synthetic-outside.txt");
    fs::write(&outside, "synthetic outside fd").unwrap();
    let source = fs::File::open(&outside).unwrap();
    // A deliberately inheritable high-numbered fd tests the close_range
    // boundary without depending on any real host file or secret.
    let raw = unsafe { libc::fcntl(source.as_raw_fd(), libc::F_DUPFD, 200) };
    assert!(raw >= 200);
    let inherited = unsafe { OwnedFd::from_raw_fd(raw) };
    let runner = ShellRunner::new(&work, environment()).unwrap();
    let result = runner
        .run(
            &format!("/usr/bin/python3 -c 'import os; os.read({raw}, 64)'"),
            Duration::from_secs(2),
            &NeverCancel,
        )
        .unwrap();
    assert_ne!(result.exit, Some(0));
    assert!(result.output.contains("Bad file descriptor"));
    drop(inherited);
}

#[test]
fn sandboxed_command_has_no_launcher_file_descriptors() {
    if !std::path::Path::new("/usr/bin/python3").is_file() {
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let runner = ShellRunner::new(root.path(), environment()).unwrap();
    let result = runner
        .run(
            "/usr/bin/python3 -c 'import os\nfor fd in range(3, 256):\n    try:\n        os.fstat(fd)\n        print(fd)\n    except OSError:\n        pass'",
            Duration::from_secs(2),
            &NeverCancel,
        )
        .unwrap();
    assert_eq!(result.exit, Some(0));
    assert_eq!(result.output, "");
}

#[test]
fn rejects_unbounded_request_before_side_effect() {
    let root = tempfile::tempdir().unwrap();
    let runner = ShellRunner::new(root.path(), environment()).unwrap();
    for (command, timeout) in [
        ("printf bad > marker.txt", Duration::ZERO),
        (
            "printf bad > marker.txt",
            MAX_TIMEOUT + Duration::from_millis(1),
        ),
        ("", Duration::from_secs(1)),
    ] {
        assert_eq!(
            runner
                .run(command, timeout, &NeverCancel)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }
    let long_command = "x".repeat(MAX_COMMAND_BYTES + 1);
    assert_eq!(
        runner
            .run(&long_command, Duration::from_secs(1), &NeverCancel)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );
    assert!(!root.path().join("marker.txt").exists());
    assert_eq!(
        ShellRunner::new(std::path::Path::new("relative"), environment())
            .err()
            .unwrap()
            .kind(),
        io::ErrorKind::InvalidInput
    );
}

#[test]
fn a_script_runner_keeps_up_to_its_larger_limit() {
    let root = tempfile::tempdir().unwrap();
    let runner = ShellRunner::new(root.path(), environment())
        .unwrap()
        .with_output_limit(SCRIPT_OUTPUT_BYTES);
    let whole = runner
        .run("seq 1 300000", Duration::from_secs(5), &NeverCancel)
        .unwrap();
    assert!(!whole.truncated);
    assert!(whole.output.ends_with("\n299999\n300000\n"));
    let long = runner
        .run(
            "yes x | head -c 5000000",
            Duration::from_secs(5),
            &NeverCancel,
        )
        .unwrap();
    assert!(long.truncated);
    assert!(long.output.len() <= SCRIPT_OUTPUT_BYTES + 64);
}

#[test]
fn caps_output_and_times_out_without_blocking_on_child() {
    let root = tempfile::tempdir().unwrap();
    let runner = ShellRunner::new(root.path(), environment()).unwrap();
    let output = runner
        .run(
            "yes x | head -c 70000",
            Duration::from_secs(2),
            &NeverCancel,
        )
        .unwrap();
    assert_eq!(output.exit, Some(0));
    assert!(output.truncated);
    assert!(output.output.len() <= MAX_OUTPUT_BYTES + 64);
    assert!(output.output.contains("[... "));
    let output = runner
        .run("seq 1 30000", Duration::from_secs(2), &NeverCancel)
        .unwrap();
    assert!(output.truncated);
    assert!(output.output.starts_with("1\n2\n3\n"));
    assert!(output.output.ends_with("\n29999\n30000\n"));
    let omitted = 168_894 - (MAX_OUTPUT_BYTES as u64);
    assert!(output
        .output
        .contains(&format!("\n[... {omitted} bytes of output omitted ...]\n")));
    let started = Instant::now();
    let output = runner
        .run("/bin/sleep 5", Duration::from_millis(60), &NeverCancel)
        .unwrap();
    assert!(output.timeout);
    assert!(started.elapsed() < Duration::from_secs(2));
}

struct Flag(Arc<AtomicBool>);
impl Cancellation for Flag {
    fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

#[test]
fn cancellation_terminates_process_group() {
    let root = tempfile::tempdir().unwrap();
    let runner = ShellRunner::new(root.path(), environment()).unwrap();
    let flag = Arc::new(AtomicBool::new(false));
    let notifier = flag.clone();
    let thread = thread::spawn(move || {
        thread::sleep(Duration::from_millis(80));
        notifier.store(true, Ordering::Release);
    });
    let started = Instant::now();
    let error = runner
        .run("/bin/sleep 5 & wait", Duration::from_secs(2), &Flag(flag))
        .unwrap_err();
    thread.join().unwrap();
    assert_eq!(error.kind(), io::ErrorKind::Interrupted);
    assert!(started.elapsed() < Duration::from_secs(2));
}

#[test]
fn generic_router_entry_is_fail_closed_even_after_approval() {
    use linden_tool_api::RequestKind;
    use linden_tool_api::{ResolvedRequest, ToolCall, ToolExecutor, ToolOutcome};
    use linden_tool_router::{
        ApprovalContext, ApprovalPolicy, BackendFailure, InvocationTicket, LocalBackend,
        McpBackend, PolicyDecision, ToolRouter, WorkspaceAccess,
    };
    use serde_json::{Map, Value};

    struct Ask;
    impl ApprovalPolicy for Ask {
        fn decide(&self, context: ApprovalContext<'_>) -> PolicyDecision {
            assert_eq!(context.tool.action, "shell");
            PolicyDecision::Ask
        }
    }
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
            panic!("MCP must not be invoked")
        }
    }
    let root = tempfile::tempdir().unwrap();
    let backend = ShellRunner::new(root.path(), environment()).unwrap();
    assert!(backend.requires_attempt_guard("shell"));
    assert!(!backend.requires_attempt_guard("read"));
    let mut router = ToolRouter::with_policy(backend, NoMcp, Ask);
    // This registration exists only in the test. Production local tool
    // assembly deliberately does not expose shell to the model.
    router
        .register_local("shell", "shell", "shell", WorkspaceAccess::None)
        .unwrap();
    let call = ToolCall {
        id: "fixture-call".into(),
        name: "shell".into(),
        input: json!({"command":"printf approved > marker.txt"}),
    };
    assert!(router.requires_attempt_guard(&call));
    let ToolOutcome::Pause { kind, payload } = router.execute(&call, None, &NeverCancel).unwrap()
    else {
        panic!("shell needs approval");
    };
    assert_eq!(kind, RequestKind::Permission);
    assert_eq!(payload["action"], "shell");
    assert!(!root.path().join("marker.txt").exists());
    let denied = ResolvedRequest {
        kind,
        request_payload: payload.clone(),
        response: json!({"decision":"reject"}),
    };
    assert_eq!(
        router.execute(&call, Some(&denied), &NeverCancel).unwrap(),
        ToolOutcome::Failed("approval_denied".into())
    );
    assert!(!root.path().join("marker.txt").exists());
    for unsupported in [
        json!({"command":"printf bad > marker.txt", "background":true}),
        json!({"command":"printf bad > marker.txt", "workdir":"."}),
        json!({"command":"printf bad > marker.txt", "timeout":0}),
    ] {
        let mut backend = ShellRunner::new(root.path(), environment()).unwrap();
        assert_eq!(
            backend.invoke(
                "shell",
                unsupported.as_object().unwrap(),
                None,
                &NeverCancel
            ),
            Err(BackendFailure::Denied)
        );
        assert!(!root.path().join("marker.txt").exists());
    }
    let approved = ResolvedRequest {
        response: json!({"decision":"once"}),
        ..denied
    };
    assert_eq!(
        router
            .execute(&call, Some(&approved), &NeverCancel)
            .unwrap(),
        ToolOutcome::Failed("tool_access_denied".into())
    );
    assert!(!root.path().join("marker.txt").exists());
}

#[test]
fn completed_or_timed_out_shell_cannot_leave_background_group_writing() {
    let root = tempfile::tempdir().unwrap();
    let runner = ShellRunner::new(root.path(), environment()).unwrap();
    let completed = runner
        .run(
            "(/bin/sleep 0.2; printf escaped > completed-marker) & exit 0",
            Duration::from_secs(2),
            &NeverCancel,
        )
        .unwrap();
    assert_eq!(completed.exit, Some(0));
    let timed_out = runner
        .run(
            "(/bin/sleep 0.2; printf escaped > timeout-marker) & /bin/sleep 5",
            Duration::from_millis(40),
            &NeverCancel,
        )
        .unwrap();
    assert!(timed_out.timeout);
    if std::path::Path::new("/usr/bin/setsid").is_file() {
        let detached = runner
            .run(
                "(/usr/bin/setsid /bin/sh -c '/bin/sleep 0.2; printf escaped > detached-marker' >/dev/null 2>&1) & exit 0",
                Duration::from_secs(2),
                &NeverCancel,
            )
            .unwrap();
        assert_eq!(detached.exit, Some(0));
    }
    thread::sleep(Duration::from_millis(300));
    assert!(!root.path().join("completed-marker").exists());
    assert!(!root.path().join("timeout-marker").exists());
    assert!(!root.path().join("detached-marker").exists());
}
