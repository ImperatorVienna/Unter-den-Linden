use linden_skills::{discover, parse_skill};
use std::fs;
use std::path::Path;
use tempfile::tempdir;

fn write_skill(root: &Path, name: &str, body: &str) {
    let folder = root.join(name);
    fs::create_dir_all(&folder).unwrap();
    fs::write(folder.join("SKILL.md"), body).unwrap();
}

#[test]
fn only_linden_managed_and_authorized_project_roots_are_scanned() {
    let dir = tempdir().unwrap();
    let account = dir.path().join("account/skills");
    let project = dir.path().join("project");
    let other = dir.path().join("other");
    fs::create_dir_all(&project).unwrap();
    write_skill(
        &account,
        "account-skill",
        "---\nname: Account\ndescription: Shared account skill\n---\nUse account instructions.",
    );
    write_skill(
        &project.join(".linden/skills"),
        "project-skill",
        "---\nname: Project\n---\nUse project instructions.",
    );
    write_skill(&project.join(".claude/skills"), "claude-skill", "Not ours");
    write_skill(&other.join(".linden/skills"), "other-skill", "Unauthorized");
    let result = discover(&account, &[project]);
    let ids: Vec<_> = result
        .skills
        .iter()
        .map(|skill| skill.id.as_str())
        .collect();
    assert_eq!(ids, ["account-skill", "project-skill"]);
    assert_eq!(result.skills[0].name, "Account");
    assert_eq!(result.skills[1].description, None);
}

#[test]
fn symlinks_cannot_escape_managed_roots() {
    let dir = tempdir().unwrap();
    let account = dir.path().join("account/skills");
    let project = dir.path().join("project");
    let outside = dir.path().join("outside");
    write_skill(&outside, "secret", "Do not scan");
    fs::create_dir_all(&account).unwrap();
    fs::create_dir_all(&project).unwrap();
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(outside.join("secret"), account.join("linked-skill")).unwrap();
        std::os::unix::fs::symlink(&outside, project.join(".linden")).unwrap();
    }
    let result = discover(&account, &[project]);
    assert!(result.skills.is_empty());
    #[cfg(unix)]
    {
        assert_eq!(result.skipped_symlinks, 1);
        assert_eq!(result.rejected_project_roots, 1);
    }
}

#[test]
fn duplicate_id_project_wins_and_invalid_metadata_is_skipped() {
    let dir = tempdir().unwrap();
    let account = dir.path().join("account/skills");
    let project = dir.path().join("project");
    fs::create_dir_all(&project).unwrap();
    write_skill(&account, "common", "---\nname: Account\n---\nAccount body");
    write_skill(
        &project.join(".linden/skills"),
        "common",
        "---\nname: Project\ndisable-model-invocation: true\n---\nProject body",
    );
    write_skill(&account, "broken", "---\nname: [one, two]\n---\nBad");
    let result = discover(&account, &[project]);
    assert_eq!(result.skills.len(), 1);
    assert_eq!(result.skills[0].id, "common");
    assert_eq!(result.skills[0].name, "Project");
    assert_eq!(result.skills[0].autoinvoke, Some(false));
    assert_eq!(result.invalid_files, 1);
}

#[test]
fn authorized_projects_merge_in_host_order_and_later_project_wins() {
    let dir = tempdir().unwrap();
    let account = dir.path().join("config/linden/skills");
    let first = dir.path().join("first-project");
    let second = dir.path().join("second-project");
    write_skill(&account, "shared", "---\nname: Account\n---\nAccount body");
    write_skill(
        &first.join(".linden/skills"),
        "shared",
        "---\nname: First\n---\nFirst project body",
    );
    write_skill(
        &second.join(".linden/skills"),
        "shared",
        "---\nname: Second\n---\nSecond project body",
    );
    write_skill(
        &second.join(".linden/skills"),
        "second-only",
        "---\nname: Second Only\n---\nSecond only body",
    );

    let forward = discover(&account, &[first.clone(), second.clone()]);
    assert_eq!(
        forward
            .skills
            .iter()
            .map(|skill| skill.id.as_str())
            .collect::<Vec<_>>(),
        ["second-only", "shared"]
    );
    assert_eq!(forward.skills[1].name, "Second");
    assert!(forward.skills[1].content.contains("Second project body"));

    let reverse = discover(&account, &[second, first]);
    assert_eq!(reverse.skills[1].name, "First");
    assert!(reverse.skills[1].content.contains("First project body"));
}

#[test]
fn only_skill_md_directories_and_valid_yaml_are_discovered() {
    let dir = tempdir().unwrap();
    let account = dir.path().join("account/skills");
    fs::create_dir_all(&account).unwrap();
    let file = account.join("direct.md");
    fs::write(&file, "---\nname: Direct\ndescription: valid\n---\nBody").unwrap();
    fs::write(account.join("SKILL.md"), "---\nname: Container\n---\nBody").unwrap();
    write_skill(
        &account,
        "valid",
        "---\nname: Valid\ndescription: 'includes: a colon'\n---\nBody",
    );
    write_skill(
        &account,
        "invalid",
        "---\nname: Invalid\ndescription: includes: a colon\n---\nBody",
    );
    let result = discover(&account, &[]);
    assert_eq!(result.skills.len(), 1);
    assert_eq!(result.skills[0].id, "valid");
    assert_eq!(
        result.skills[0].description.as_deref(),
        Some("includes: a colon")
    );
    assert_eq!(result.invalid_files, 1);
    assert!(parse_skill(&account, &file, "---\nname: [1, 2]\n---\nBody").is_none());
    assert!(parse_skill(
        &account,
        &account.join("SKILL.md"),
        "---\nname: Container\n---\nBody"
    )
    .is_none());
}

#[cfg(unix)]
#[test]
fn concurrent_project_link_replacement_never_imports_outside_skill() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    let dir = tempdir().unwrap();
    let account = dir.path().join("account/skills");
    let project = dir.path().join("project");
    let outside = dir.path().join("outside");
    fs::create_dir_all(&account).unwrap();
    fs::create_dir_all(&project).unwrap();
    write_skill(
        &project.join(".linden/skills"),
        "inside",
        "---\nname: Inside\n---\nAllowed content",
    );
    write_skill(
        &outside.join("skills"),
        "outside",
        "---\nname: Outside\n---\nForbidden content",
    );
    let live = project.join(".linden");
    let parked = project.join("parked");
    let stopped = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&stopped);
    let mover = std::thread::spawn(move || {
        while !flag.load(Ordering::Relaxed) {
            if fs::rename(&live, &parked).is_ok() {
                std::os::unix::fs::symlink(&outside, &live).unwrap();
                fs::remove_file(&live).unwrap();
                fs::rename(&parked, &live).unwrap();
            }
        }
    });

    for _ in 0..300 {
        let result = discover(&account, std::slice::from_ref(&project));
        assert!(
            result
                .skills
                .iter()
                .all(|skill| skill.id != "outside" && !skill.content.contains("Forbidden content")),
            "a skill outside the authorized project was imported"
        );
    }
    stopped.store(true, Ordering::Relaxed);
    mover.join().unwrap();
}

#[cfg(unix)]
#[test]
fn explicitly_authorized_project_symlink_alias_still_discovers_skills() {
    let temp = tempdir().unwrap();
    let account = temp.path().join("account");
    let project = temp.path().join("real-project");
    let alias = temp.path().join("selected-project-alias");
    fs::create_dir_all(&account).unwrap();
    write_skill(
        &project.join(".linden/skills"),
        "aliased",
        "Alias is authorized",
    );
    std::os::unix::fs::symlink(&project, &alias).unwrap();
    let found = discover(&account, &[alias]);
    assert_eq!(found.skills.len(), 1);
    assert_eq!(found.skills[0].id, "aliased");
    assert_eq!(found.rejected_project_roots, 0);
}

#[cfg(unix)]
#[test]
fn concurrent_account_root_symlink_replacement_never_discovers_outside() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    let temp = tempdir().unwrap();
    let account = temp.path().join("account");
    let parked = temp.path().join("parked");
    let outside = temp.path().join("outside");
    write_skill(&account, "inside", "Safe");
    write_skill(&outside, "outside", "Forbidden outside content");
    let stopped = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&stopped);
    let moved_account = account.clone();
    let moved_parked = parked.clone();
    let moved_outside = outside.clone();
    let mover = std::thread::spawn(move || {
        while !flag.load(Ordering::Relaxed) {
            if fs::rename(&moved_account, &moved_parked).is_ok() {
                std::os::unix::fs::symlink(&moved_outside, &moved_account).unwrap();
                fs::remove_file(&moved_account).unwrap();
                fs::rename(&moved_parked, &moved_account).unwrap();
            }
        }
    });
    for _ in 0..300 {
        let found = discover(&account, &[]);
        assert!(found
            .skills
            .iter()
            .all(|skill| skill.id != "outside"
                && !skill.content.contains("Forbidden outside content")));
    }
    stopped.store(true, Ordering::Relaxed);
    mover.join().unwrap();
}

#[cfg(unix)]
#[test]
fn concurrent_skill_file_link_replacement_never_reads_outside_content() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    let temp = tempdir().unwrap();
    let account = temp.path().join("account");
    let skill_dir = account.join("inside");
    let live = skill_dir.join("SKILL.md");
    let parked = skill_dir.join("parked.md");
    let outside = temp.path().join("outside.md");
    write_skill(&account, "inside", "Safe content");
    fs::write(&outside, "Forbidden outside content").unwrap();
    let stopped = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&stopped);
    let moved_live = live.clone();
    let moved_parked = parked.clone();
    let moved_outside = outside.clone();
    let mover = std::thread::spawn(move || {
        while !flag.load(Ordering::Relaxed) {
            if fs::rename(&moved_live, &moved_parked).is_ok() {
                std::os::unix::fs::symlink(&moved_outside, &moved_live).unwrap();
                fs::remove_file(&moved_live).unwrap();
                fs::rename(&moved_parked, &moved_live).unwrap();
            }
        }
    });
    for _ in 0..300 {
        let found = discover(&account, &[]);
        assert!(found
            .skills
            .iter()
            .all(|skill| !skill.content.contains("Forbidden outside content")));
    }
    stopped.store(true, Ordering::Relaxed);
    mover.join().unwrap();
}
