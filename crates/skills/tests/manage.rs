use linden_skills::{discover, import_skills, remove_skill, ImportStatus, RemoveStatus};
use std::fs;
use std::path::{Path, PathBuf};
use tempfile::tempdir;

fn skill(path: &Path, body: &str) {
    fs::create_dir_all(path).unwrap();
    fs::write(path.join("SKILL.md"), body).unwrap();
}

#[test]
fn import_and_remove_keep_source() {
    let temp = tempdir().unwrap();
    let source = temp.path().join("library/one");
    let account = temp.path().join("config/linden/skills");
    skill(&source, "---\nname: One\n---\nDo one.");
    fs::create_dir_all(&account).unwrap();
    assert_eq!(
        import_skills(&account, std::slice::from_ref(&source))[0].status,
        ImportStatus::Imported
    );
    assert_eq!(remove_skill(&account, "../library"), RemoveStatus::Invalid);
    assert_eq!(remove_skill(&account, "missing"), RemoveStatus::Missing);
    assert_eq!(remove_skill(&account, "one"), RemoveStatus::Removed);
    assert_eq!(remove_skill(&account, "one"), RemoveStatus::Missing);
    assert!(source.join("SKILL.md").exists());
}

#[test]
fn copies_only_selected_skills_and_keeps_sources() {
    let temp = tempdir().unwrap();
    let source = temp.path().join("library/one");
    let other = temp.path().join("other/not-selected");
    let account = temp.path().join("account/skills");
    skill(&source, "---\nname: One\n---\nDo one.");
    fs::create_dir_all(source.join("references")).unwrap();
    fs::write(source.join("references/example.txt"), b"example").unwrap();
    skill(&other, "Do not import.");
    fs::create_dir_all(&account).unwrap();

    let result = import_skills(&account, std::slice::from_ref(&source));
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].status, ImportStatus::Imported);
    assert_eq!(result[0].source, source);
    assert_eq!(
        result[0].target.as_deref(),
        Some(account.join("one").as_path())
    );
    assert_eq!(
        fs::read_to_string(account.join("one/SKILL.md")).unwrap(),
        "---\nname: One\n---\nDo one."
    );
    assert_eq!(
        fs::read(account.join("one/references/example.txt")).unwrap(),
        b"example"
    );
    assert!(source.join("SKILL.md").exists());
    assert!(!account.join("not-selected").exists());
    let catalog = discover(&account, &[]);
    assert_eq!(catalog.skills.len(), 1);
    assert_eq!(catalog.skills[0].id, "one");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(account.join("one"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
        assert_eq!(
            fs::metadata(account.join("one/SKILL.md"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }
}

#[test]
fn collision_does_not_overwrite_and_later_sources_continue() {
    let temp = tempdir().unwrap();
    let first = temp.path().join("first/one");
    let second = temp.path().join("second/two");
    let account = temp.path().join("account");
    skill(&first, "First");
    skill(&second, "Second");
    skill(&account.join("one"), "Existing");
    let report = import_skills(&account, &[first, second]);
    assert_eq!(
        report.iter().map(|r| r.status).collect::<Vec<_>>(),
        [ImportStatus::Collision, ImportStatus::Imported]
    );
    assert_eq!(
        fs::read_to_string(account.join("one/SKILL.md")).unwrap(),
        "Existing"
    );
    assert_eq!(
        fs::read_to_string(account.join("two/SKILL.md")).unwrap(),
        "Second"
    );
}

#[test]
fn invalid_paths_content_and_links_are_isolated_per_source() {
    let temp = tempdir().unwrap();
    let account = temp.path().join("account");
    fs::create_dir_all(&account).unwrap();
    let no_skill = temp.path().join("old/no-skill");
    fs::create_dir_all(&no_skill).unwrap();
    let malformed = temp.path().join("old/malformed");
    skill(&malformed, "---\nname: [invalid]\n---\nBody");
    let valid = temp.path().join("old/valid");
    skill(&valid, "Valid");
    let missing = temp.path().join("old/missing");
    let relative = PathBuf::from("relative/skill");
    let parent = temp.path().join("old/../old/valid");
    let report = import_skills(
        &account,
        &[no_skill, malformed, missing, relative, parent, valid],
    );
    assert_eq!(
        report.iter().map(|r| r.status).collect::<Vec<_>>(),
        [
            ImportStatus::Invalid,
            ImportStatus::Invalid,
            ImportStatus::Path,
            ImportStatus::Path,
            ImportStatus::Path,
            ImportStatus::Imported
        ]
    );
    #[cfg(unix)]
    {
        let linked_source = temp.path().join("old/linked-source");
        std::os::unix::fs::symlink(temp.path().join("old/valid"), &linked_source).unwrap();
        let linked_asset = temp.path().join("old/linked-asset");
        skill(&linked_asset, "Linked asset");
        std::os::unix::fs::symlink(
            temp.path().join("old/valid/SKILL.md"),
            linked_asset.join("ref.md"),
        )
        .unwrap();
        let linked_account = temp.path().join("linked-account");
        std::os::unix::fs::symlink(&account, &linked_account).unwrap();
        let report = import_skills(&account, &[linked_source, linked_asset]);
        assert_eq!(
            report.iter().map(|r| r.status).collect::<Vec<_>>(),
            [ImportStatus::Path, ImportStatus::Invalid]
        );
        let report = import_skills(&linked_account, &[temp.path().join("old/valid")]);
        assert_eq!(report[0].status, ImportStatus::Invalid);
        assert!(!account.join("linked-source").exists());
        assert!(!account.join("linked-asset").exists());
    }
}

#[cfg(unix)]
#[test]
fn unreadable_file_is_reported_without_blocking_next_skill() {
    use std::os::unix::fs::PermissionsExt;
    let temp = tempdir().unwrap();
    let account = temp.path().join("account");
    fs::create_dir_all(&account).unwrap();
    let bad = temp.path().join("old/unreadable");
    skill(&bad, "Cannot read");
    fs::set_permissions(bad.join("SKILL.md"), fs::Permissions::from_mode(0o000)).unwrap();
    let good = temp.path().join("old/good");
    skill(&good, "Good");
    let report = import_skills(&account, &[bad.clone(), good]);
    if unsafe { libc::geteuid() } != 0 {
        assert_eq!(report[0].status, ImportStatus::Unreadable);
        assert!(!account.join("unreadable").exists());
    }
    assert_eq!(report[1].status, ImportStatus::Imported);
    fs::set_permissions(bad.join("SKILL.md"), fs::Permissions::from_mode(0o600)).unwrap();
}

#[cfg(unix)]
#[test]
fn concurrent_symlink_replacement_never_copies_outside_content() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    let temp = tempdir().unwrap();
    let live = temp.path().join("old/live");
    let parked = temp.path().join("old/parked");
    let outside = temp.path().join("outside");
    skill(&live, "Original skill");
    skill(&outside, "Forbidden outside content");
    let stop = Arc::new(AtomicBool::new(false));
    let done = Arc::clone(&stop);
    let move_live = live.clone();
    let move_parked = parked.clone();
    let move_outside = outside.clone();
    let mover = std::thread::spawn(move || {
        while !done.load(Ordering::Relaxed) {
            if fs::rename(&move_live, &move_parked).is_ok() {
                std::os::unix::fs::symlink(&move_outside, &move_live).unwrap();
                fs::remove_file(&move_live).unwrap();
                fs::rename(&move_parked, &move_live).unwrap();
            }
        }
    });
    for n in 0..100 {
        let account = temp.path().join(format!("account-{n}"));
        fs::create_dir_all(&account).unwrap();
        let result = import_skills(&account, std::slice::from_ref(&live));
        assert!(matches!(
            result[0].status,
            ImportStatus::Path | ImportStatus::Invalid | ImportStatus::Imported
        ));
        let copied = account.join("live/SKILL.md");
        if let Ok(content) = fs::read_to_string(copied) {
            assert!(matches!(
                content.as_str(),
                "Original skill" | "---\nname: [\n---\n"
            ));
            if result[0].status == ImportStatus::Imported {
                assert_eq!(content, "Original skill");
            }
        }
    }
    stop.store(true, Ordering::Relaxed);
    mover.join().unwrap();
}

#[test]
fn partial_directory_does_not_expose_nested_skill() {
    let temp = tempdir().unwrap();
    let account = temp.path().join("account");
    let partial = account.join("partial");
    skill(&partial.join("nested"), "Nested skill");
    fs::write(partial.join("SKILL.md"), "---\nname: [\n---\n").unwrap();
    let found = discover(&account, &[]);
    assert!(found.skills.is_empty());
    assert_eq!(found.invalid_files, 1);
}

#[test]
fn hidden_incomplete_marker_is_not_discovered_before_atomic_publish() {
    let temp = tempdir().unwrap();
    let account = temp.path().join("account");
    let partial = account.join("partial");
    fs::create_dir_all(&partial).unwrap();
    let pending = partial.join(".linden-import-pending-test.md");
    for prefix in ["", "-", "--", "---"] {
        fs::write(&pending, prefix).unwrap();
        assert!(discover(&account, &[]).skills.is_empty());
    }
    fs::write(&pending, "---\nname: [\n---\n").unwrap();
    fs::rename(&pending, partial.join("SKILL.md")).unwrap();
    skill(&partial.join("nested"), "Nested skill");
    let found = discover(&account, &[]);
    assert!(found.skills.is_empty());
    assert_eq!(found.invalid_files, 1);
}

#[test]
fn oversize_asset_is_rejected_before_target_creation() {
    let temp = tempdir().unwrap();
    let source = temp.path().join("old/too-large");
    let account = temp.path().join("account");
    skill(&source, "Valid skill");
    fs::write(source.join("large.bin"), vec![0_u8; 2 * 1024 * 1024 + 1]).unwrap();
    fs::create_dir_all(&account).unwrap();
    let result = import_skills(&account, &[source]);
    assert_eq!(result[0].status, ImportStatus::TooLarge);
    assert!(!account.join("too-large").exists());
}

#[cfg(unix)]
#[test]
fn concurrent_account_root_link_replacement_does_not_write_into_link_target() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    let temp = tempdir().unwrap();
    let account = temp.path().join("account");
    let parked = temp.path().join("parked-account");
    let outside = temp.path().join("outside");
    let sources = temp.path().join("old");
    fs::create_dir_all(&account).unwrap();
    fs::create_dir_all(&outside).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let done = Arc::clone(&stop);
    let move_account = account.clone();
    let move_parked = parked.clone();
    let move_outside = outside.clone();
    let mover = std::thread::spawn(move || {
        while !done.load(Ordering::Relaxed) {
            if fs::rename(&move_account, &move_parked).is_ok() {
                std::os::unix::fs::symlink(&move_outside, &move_account).unwrap();
                fs::remove_file(&move_account).unwrap();
                fs::rename(&move_parked, &move_account).unwrap();
            }
        }
    });
    for n in 0..100 {
        let name = format!("skill-{n}");
        let source = sources.join(&name);
        skill(&source, "Only local data");
        let result = import_skills(&account, &[source]);
        assert!(matches!(
            result[0].status,
            ImportStatus::Invalid | ImportStatus::Imported
        ));
        assert!(
            !outside.join(&name).exists(),
            "destination symlink was followed"
        );
    }
    stop.store(true, Ordering::Relaxed);
    mover.join().unwrap();
}
