use chrono::NaiveDate;
use linden_feature_memory::{
    memory_markdown, parse_memories, MemoryAction, MemoryCandidate, MemoryItem, MemoryStore,
    SplitMode,
};
use std::fs;
use tempfile::tempdir;

fn candidate(title: &str, text: &str) -> MemoryCandidate {
    MemoryCandidate {
        title: title.into(),
        text: text.into(),
    }
}

#[test]
fn existing_untitled_memory_keeps_fallback_until_explicit_title() {
    let dir = tempdir().unwrap();
    fs::write(dir.path().join("linden-memory.json"), r#"{"items":[{"id":"0123456789abcdef","text":"Prefer concise answers with the conclusion first","created":1,"updated":1}]}"#).unwrap();
    let store = MemoryStore::new(dir.path());
    let view = store.list().unwrap();
    assert_eq!(view.data[0].label, "Prefer concise a…");
    assert!(view.data[0].item.title.is_none());
    let view = store
        .action(
            MemoryAction::Update {
                id: "01234567".into(),
                title: None,
                text: "Prefer concise answers".into(),
            },
            2,
        )
        .unwrap();
    assert!(view.data[0].item.title.is_none());
    assert_eq!(view.data[0].item.text, "Prefer concise answers");
    let instructions = store.instruction_text().unwrap().unwrap();
    assert!(instructions.contains("linden_memory_lookup"));
    assert!(!instructions.contains("Prefer concise answers"));
    assert_eq!(
        store.lookup(None, Some("01234567")).unwrap()[0].item.text,
        "Prefer concise answers"
    );
    let view = store
        .action(
            MemoryAction::Update {
                id: "01234567".into(),
                title: Some("Answer style".into()),
                text: "Prefer concise answers".into(),
            },
            3,
        )
        .unwrap();
    assert_eq!(view.data[0].item.title.as_deref(), Some("Answer style"));
    assert_eq!(
        store
            .action(
                MemoryAction::Add {
                    title: "x".repeat(41),
                    text: "text".into()
                },
                4
            )
            .err()
            .unwrap()
            .code(),
        "memory-title"
    );
}

#[test]
fn import_is_all_or_nothing_and_updates_native_instructions() {
    let dir = tempdir().unwrap();
    let store = MemoryStore::new(dir.path());
    let items = vec![
        candidate("回答风格", "先说结论，再给依据。"),
        candidate("Too long", &"x".repeat(501)),
    ];
    assert_eq!(
        store
            .action(MemoryAction::Import { items }, 1)
            .err()
            .unwrap()
            .code(),
        "memory-text"
    );
    assert!(store.list().unwrap().data.is_empty());
    assert!(!dir.path().join("linden-memory.json").exists());
    let view = store
        .action(
            MemoryAction::Import {
                items: vec![
                    candidate("回答风格", "先说结论，再给依据。"),
                    candidate("Language", "Reply in English."),
                ],
            },
            10,
        )
        .unwrap();
    assert_eq!(view.data.len(), 2);
    assert!(store
        .instruction_text()
        .unwrap()
        .unwrap()
        .contains("linden_memory_lookup"));
    let instructions = store.instruction_text().unwrap().unwrap();
    assert!(!instructions.contains("先说结论，再给依据。"));
    assert_eq!(
        store.lookup(Some("回答风格"), None).unwrap()[0].item.text,
        "先说结论，再给依据。"
    );
    let data = fs::read_to_string(dir.path().join("linden-memory.json")).unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&data).unwrap()["items"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    for item in view.data {
        store
            .action(MemoryAction::Remove { id: item.item.id }, 11)
            .unwrap();
    }
    assert!(store.lookup(None, None).unwrap().is_empty());
    assert!(store
        .instruction_text()
        .unwrap()
        .unwrap()
        .contains("linden_memory_lookup"));
}

#[test]
fn ambiguous_short_id_is_rejected_and_sync_preserves_timestamps() {
    let dir = tempdir().unwrap();
    let first = MemoryItem {
        id: "12345678-aaaa".into(),
        title: Some("a".into()),
        text: "first".into(),
        created: 1,
        updated: 2,
    };
    let second = MemoryItem {
        id: "12345678-bbbb".into(),
        title: Some("b".into()),
        text: "second".into(),
        created: 3,
        updated: 4,
    };
    fs::write(
        dir.path().join("linden-memory.json"),
        serde_json::to_string(&serde_json::json!({ "items": [first, second] })).unwrap(),
    )
    .unwrap();
    let store = MemoryStore::new(dir.path());
    assert_eq!(
        store
            .action(
                MemoryAction::Remove {
                    id: "12345678".into()
                },
                5
            )
            .err()
            .unwrap()
            .code(),
        "memory-not-found"
    );
    let replacement = MemoryItem {
        id: "12345678-aaaa".into(),
        title: Some("new".into()),
        text: "replaced".into(),
        created: 1,
        updated: 99,
    };
    let view = store
        .synced(&replacement.id, Some(replacement.clone()))
        .unwrap();
    assert!(view.data.last().unwrap().item == replacement);
    assert_eq!(view.data.len(), 2);
}

#[test]
fn exported_list_and_external_shapes_match_legacy_examples() {
    let items = vec![
        candidate("回答风格", "先说结论，再给依据。"),
        candidate("Language", "Reply in English: short sentences."),
    ];
    let at = NaiveDate::from_ymd_opt(2026, 11, 13)
        .unwrap()
        .and_hms_opt(15, 20, 0)
        .unwrap();
    let markdown = memory_markdown(&items, at);
    assert_eq!(markdown, ["# Unter den Linden memories", "", "Exported: 2026-11-13 15:20. Each item is one memory: a short title, a colon, then the memory.", "", "- 回答风格: 先说结论，再给依据。", "- Language: Reply in English: short sentences.", ""].join("\n"));
    let parsed = parse_memories(&markdown, SplitMode::Auto);
    assert_eq!(parsed.mode, "list");
    assert_eq!(parsed.items, items);
    let pasted = "Here is what I remember about you:\n\n1. **Name**: Alex\n2. Prefers metric units\n   and 24-hour time\n• 职业：设计师\n- See https://example.com for details";
    assert_eq!(
        parse_memories(pasted, SplitMode::Auto).items,
        vec![
            candidate("Name", "Alex"),
            candidate("Prefers metric u…", "Prefers metric units and 24-hour time"),
            candidate("职业", "设计师"),
            candidate("See https://exam…", "See https://example.com for details")
        ]
    );
}

#[test]
fn headings_frontmatter_and_forced_modes_match_legacy_examples() {
    let notes = "# My notes\n\nIntro that is not a memory.\n\n## Work\nI build desktop apps.\n\n## Food\n- Vegetarian\n- Allergy: peanuts\n";
    assert_eq!(
        parse_memories(notes, SplitMode::Auto).items,
        vec![
            candidate("Work", "I build desktop apps."),
            candidate("Food", "Vegetarian"),
            candidate("Allergy", "peanuts")
        ]
    );
    let file = "---\nname: answer-style\ndescription: How to answer\nmetadata:\n  type: feedback\n---\n\nLead with the conclusion.\n**Why:** saves time.\n";
    let parsed = parse_memories(file, SplitMode::Auto);
    assert_eq!(parsed.mode, "frontmatter");
    assert_eq!(
        parsed.items,
        vec![candidate(
            "answer-style",
            "Lead with the conclusion. Why: saves time."
        )]
    );
    assert_eq!(
        parse_memories(
            "Likes tea.\nWorks remotely.\n\nHas two cats.",
            SplitMode::Auto
        )
        .items,
        vec![
            candidate("Likes tea", "Likes tea. Works remotely."),
            candidate("Has two cats", "Has two cats.")
        ]
    );
    assert_eq!(
        parse_memories("## A\n- one\n- two", SplitMode::List).items,
        vec![candidate("one", "one"), candidate("two", "two")]
    );
}

#[test]
fn automatic_candidates_are_bounded_and_idempotent() {
    let dir = tempdir().unwrap();
    let store = MemoryStore::new(dir.path());
    let candidates = vec![
        candidate("Answer style", "Lead with the conclusion."),
        candidate("Temporary", &"x".repeat(501)),
    ];
    assert_eq!(store.remember_candidates(&candidates, 10).unwrap(), 1);
    assert_eq!(store.remember_candidates(&candidates, 11).unwrap(), 0);
    assert_eq!(store.list().unwrap().data.len(), 1);
    assert_eq!(
        store.lookup(Some("conclusion"), None).unwrap()[0].item.text,
        "Lead with the conclusion."
    );
    assert_eq!(
        store
            .lookup(Some("preferred conclusion style"), None)
            .unwrap()[0]
            .item
            .text,
        "Lead with the conclusion."
    );
}
