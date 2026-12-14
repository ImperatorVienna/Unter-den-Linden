use linden_session_store::{
    hash_instruction_value, AdmitInbox, CompleteCompaction, CompleteTrim, CreateSession, Delivery,
    ForkCoreSession, InboxKind, NewMessage, SessionStore, SessionWorkspace, StoreError,
};
use serde_json::{json, Value};

fn create(store: &mut SessionStore, id: &str) {
    store
        .create_core_session(
            CreateSession {
                id: id.into(),
                parent_id: None,
                directory: Some("/tmp/linden-instruction-state-test".into()),
                title: None,
                permissions: None,
                metadata: None,
                now_ms: 1,
            },
            Some((&SessionWorkspace::default(), &json!([]))),
        )
        .unwrap();
}

fn user(store: &mut SessionStore, session: &str, id: &str, now: i64) {
    store
        .record_message(
            NewMessage {
                id: id.into(),
                session_id: session.into(),
                kind: "user".into(),
                body: json!({"text": id}),
                created_at_ms: now,
            },
            now,
        )
        .unwrap();
}

fn observe(store: &mut SessionStore, session: &str, value: Value, now: i64) {
    store
        .observe_instruction_sources(session, vec![("api/policy".into(), value)], now)
        .unwrap();
}

#[test]
fn canonical_hash_and_initial_epoch_are_durable() {
    let value = json!({"z": 1, "a": 2});
    assert_eq!(
        hash_instruction_value(&value).unwrap().as_str(),
        "c2985c5ba6f7d2a55e768f92490ca09388e95bc4cccb9fdf11b15f4d42f93e73"
    );
    assert_eq!(
        hash_instruction_value(&json!(1.5)).unwrap(),
        hash_instruction_value(&serde_json::from_str::<Value>("1.5").unwrap()).unwrap()
    );

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&path).unwrap();
    create(&mut store, "ses_state");
    assert!(store.instruction_state("ses_state").unwrap().is_none());
    let first = store
        .observe_instruction_sources("ses_state", vec![("api/policy".into(), value.clone())], 2)
        .unwrap();
    assert!(first.notice.is_none());
    assert_eq!(first.state.epoch_start, 0);
    assert_eq!(first.state.through_seq, 0);
    assert_eq!(first.state.initial_values, first.state.current_values);
    assert_eq!(store.messages("ses_state").unwrap().len(), 0);
    let hash = &first.state.initial_values["api/policy"];
    assert_eq!(store.instruction_blob(hash).unwrap().unwrap().value, value);
    drop(store);
    let reopened = SessionStore::open(&path).unwrap();
    assert_eq!(
        reopened
            .instruction_epoch_initial_values("ses_state")
            .unwrap()
            .unwrap()["api/policy"],
        json!({"a": 2, "z": 1})
    );
}

#[test]
fn full_observation_distinguishes_null_from_missing_and_writes_one_notice() {
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_observe");
    let first = store
        .observe_instruction_sources("ses_observe", vec![], 2)
        .unwrap();
    assert!(first.notice.is_none());
    assert!(first.state.initial_values.is_empty());
    assert_eq!(
        store.render_instruction_initial("ses_observe").unwrap(),
        Some(String::new())
    );
    let cursor = store.journal_since(None, 8).unwrap().cursor;
    let changed = store
        .observe_instruction_sources("ses_observe", vec![("api/policy".into(), Value::Null)], 3)
        .unwrap();
    let notice = changed.notice.unwrap();
    assert_eq!(notice.seq, 1);
    assert_eq!(notice.sources, ["api/policy"]);
    let events = store.journal_since(Some(&cursor), 8).unwrap().events;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].kind, "session");
    assert_eq!(events[0].session_id, "ses_observe");
    assert!(changed.state.current_values.contains_key("api/policy"));
    assert!(changed.state.initial_values.is_empty());
    assert_eq!(
        store.messages("ses_observe").unwrap()[0].body["linden_instruction_notice"],
        1
    );
    let unchanged = store
        .observe_instruction_sources("ses_observe", vec![("api/policy".into(), Value::Null)], 4)
        .unwrap();
    assert!(unchanged.notice.is_none());
    assert_eq!(unchanged.state.through_seq, 1);
    let removed = store
        .observe_instruction_sources("ses_observe", vec![], 5)
        .unwrap();
    assert_eq!(removed.notice.unwrap().seq, 2);
    assert!(removed.state.current_values.is_empty());
    assert_eq!(
        store.render_instruction_initial("ses_observe").unwrap(),
        Some(String::new())
    );
    assert_eq!(store.messages("ses_observe").unwrap().len(), 2);
    assert!(matches!(
        store.observe_instruction_sources(
            "ses_observe",
            vec![
                ("api/policy".into(), json!(1)),
                ("api/policy".into(), json!(2))
            ],
            6
        ),
        Err(StoreError::Invalid(_))
    ));
    assert_eq!(store.messages("ses_observe").unwrap().len(), 2);
}

#[test]
fn api_entry_renderer_uses_bare_key_and_distinguishes_null_from_removal() {
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_api_renderer");
    let key = "api/review-notes";
    let first = store
        .observe_instruction_sources("ses_api_renderer", vec![(key.into(), Value::Null)], 2)
        .unwrap();
    assert!(first.notice.is_none());
    assert_eq!(
        store
            .render_instruction_initial("ses_api_renderer")
            .unwrap(),
        Some("<context key=\"review-notes\">\nnull\n</context>".into())
    );

    let changed = store
        .observe_instruction_sources("ses_api_renderer", vec![(key.into(), json!("revised"))], 3)
        .unwrap();
    assert_eq!(
        changed.notice.unwrap().text,
        "The context under \"review-notes\" changed and supersedes the previous value:\n<context key=\"review-notes\">\nrevised\n</context>"
    );
    assert!(store
        .observe_instruction_sources("ses_api_renderer", vec![(key.into(), json!("revised"))], 4,)
        .unwrap()
        .notice
        .is_none());

    let removed = store
        .observe_instruction_sources("ses_api_renderer", vec![], 5)
        .unwrap();
    assert_eq!(
        removed.notice.unwrap().text,
        "The context under \"review-notes\" no longer applies. Disregard it."
    );
}

#[test]
fn compaction_resets_epoch_initial_values_atomically() {
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_compact");
    user(&mut store, "ses_compact", "msg_user", 2);
    observe(&mut store, "ses_compact", json!("first"), 3);
    observe(&mut store, "ses_compact", json!("second"), 4);
    assert_eq!(
        store
            .instruction_state("ses_compact")
            .unwrap()
            .unwrap()
            .through_seq,
        2
    );
    store
        .admit_inbox(AdmitInbox {
            id: "msg_control".into(),
            session_id: "ses_compact".into(),
            kind: InboxKind::Compaction,
            payload: json!({}),
            delivery: Delivery::Steer,
            now_ms: 5,
        })
        .unwrap();
    let summary = store
        .complete_compaction(CompleteCompaction {
            session_id: "ses_compact",
            control_id: "msg_control",
            summary_id: "msg_summary",
            summary: "summary",
            summarized_through_seq: 1,
            source_last_seq: 2,
            usage: None,
            now_ms: 6,
        })
        .unwrap();
    let state = store.instruction_state("ses_compact").unwrap().unwrap();
    assert_eq!(state.epoch_start, summary.seq);
    assert_eq!(state.through_seq, summary.seq);
    assert_eq!(state.initial_values, state.current_values);
    assert_eq!(
        store
            .instruction_epoch_initial_values("ses_compact")
            .unwrap()
            .unwrap()["api/policy"],
        "second"
    );
}

#[test]
fn fork_uses_parent_latest_values_even_before_earlier_message() {
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_parent");
    user(&mut store, "ses_parent", "msg_one", 2);
    observe(&mut store, "ses_parent", json!("first"), 3);
    user(&mut store, "ses_parent", "msg_two", 4);
    observe(&mut store, "ses_parent", json!("latest"), 5);
    store
        .fork_core_session(ForkCoreSession {
            source_id: "ses_parent".into(),
            target_id: "ses_fork".into(),
            before: Some("msg_two".into()),
            turn: false,
            now_ms: 6,
        })
        .unwrap();
    let fork = store.instruction_state("ses_fork").unwrap().unwrap();
    assert_eq!(fork.epoch_start, 1);
    assert_eq!(fork.initial_values, fork.current_values);
    assert_eq!(store.messages("ses_fork").unwrap().len(), 1);
    assert_eq!(
        store
            .instruction_epoch_initial_values("ses_fork")
            .unwrap()
            .unwrap()["api/policy"],
        "latest"
    );
    store
        .fork_core_session(ForkCoreSession {
            source_id: "ses_parent".into(),
            target_id: "ses_fork_through".into(),
            before: None,
            turn: false,
            now_ms: 7,
        })
        .unwrap();
    assert_eq!(store.messages("ses_fork_through").unwrap().len(), 3);
    assert_eq!(
        store
            .instruction_model_messages("ses_fork_through")
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn rewind_discards_changed_state_and_next_observation_establishes_new_baseline() {
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_rewind");
    user(&mut store, "ses_rewind", "msg_one", 2);
    observe(&mut store, "ses_rewind", json!("first"), 3);
    user(&mut store, "ses_rewind", "msg_two", 4);
    observe(&mut store, "ses_rewind", json!("second"), 5);
    user(&mut store, "ses_rewind", "msg_three", 6);
    store.stage_core_revert("ses_rewind", "msg_two", 7).unwrap();
    assert_eq!(
        store.commit_core_revert("ses_rewind", 8).unwrap(),
        Some("msg_two".into())
    );
    assert!(store.instruction_state("ses_rewind").unwrap().is_none());
    let next = store
        .observe_instruction_sources("ses_rewind", vec![("api/policy".into(), json!("fresh"))], 9)
        .unwrap();
    assert!(next.notice.is_none());
    assert_eq!(next.state.initial_values, next.state.current_values);
    assert_eq!(store.messages("ses_rewind").unwrap().len(), 1);
}

#[test]
fn rewind_after_instruction_notice_retains_current_state() {
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_retain_notice");
    user(&mut store, "ses_retain_notice", "msg_first", 2);
    observe(&mut store, "ses_retain_notice", json!("first"), 3);
    user(&mut store, "ses_retain_notice", "msg_second", 4);
    observe(&mut store, "ses_retain_notice", json!("second"), 5);
    user(&mut store, "ses_retain_notice", "msg_third", 6);
    store
        .stage_core_revert("ses_retain_notice", "msg_third", 7)
        .unwrap();
    assert_eq!(
        store.commit_core_revert("ses_retain_notice", 8).unwrap(),
        Some("msg_third".into())
    );
    let state = store
        .instruction_state("ses_retain_notice")
        .unwrap()
        .unwrap();
    assert_eq!(state.through_seq, 3);
    assert_eq!(store.messages("ses_retain_notice").unwrap().len(), 3);
}

#[test]
fn rebaseline_filters_retained_older_notice_from_model_history() {
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_rebaseline");
    user(&mut store, "ses_rebaseline", "msg_first", 2);
    observe(&mut store, "ses_rebaseline", json!("initial"), 3);
    user(&mut store, "ses_rebaseline", "msg_second", 4);
    observe(&mut store, "ses_rebaseline", json!("older update"), 5);
    user(&mut store, "ses_rebaseline", "msg_third", 6);
    observe(&mut store, "ses_rebaseline", json!("discarded update"), 7);
    store
        .stage_core_revert("ses_rebaseline", "msg_third", 8)
        .unwrap();
    store.commit_core_revert("ses_rebaseline", 9).unwrap();
    assert!(store.instruction_state("ses_rebaseline").unwrap().is_none());
    assert_eq!(store.messages("ses_rebaseline").unwrap().len(), 3);
    assert_eq!(
        store
            .instruction_model_messages("ses_rebaseline")
            .unwrap()
            .len(),
        2
    );
    let first = store
        .observe_instruction_sources(
            "ses_rebaseline",
            vec![("api/policy".into(), json!("fresh baseline"))],
            10,
        )
        .unwrap();
    assert!(first.notice.is_none());
    assert_eq!(first.state.epoch_start, 3);
    assert_eq!(store.messages("ses_rebaseline").unwrap().len(), 3);
    assert_eq!(
        store
            .instruction_model_messages("ses_rebaseline")
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        store
            .render_instruction_initial("ses_rebaseline")
            .unwrap()
            .unwrap(),
        "<context key=\"policy\">\nfresh baseline\n</context>"
    );
}

#[test]
fn ordered_initial_renderer_preserves_trusted_source_order() {
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_order");
    store
        .observe_instruction_sources(
            "ses_order",
            vec![
                ("api/z".into(), json!("last alphabetically")),
                ("api/a".into(), json!("first alphabetically")),
            ],
            2,
        )
        .unwrap();
    let ordered = store
        .render_instruction_initial_for_sources("ses_order", &["api/z".into(), "api/a".into()])
        .unwrap()
        .unwrap();
    let sorted = store
        .render_instruction_initial("ses_order")
        .unwrap()
        .unwrap();
    assert!(ordered.find("key=\"z\"").unwrap() < ordered.find("key=\"a\"").unwrap());
    assert!(sorted.find("key=\"a\"").unwrap() < sorted.find("key=\"z\"").unwrap());
    assert!(matches!(
        store.render_instruction_initial_for_sources("ses_order", &["api/z".into()]),
        Err(StoreError::Invalid(_))
    ));
}

#[test]
fn core_instruction_discovery_renders_old_file_wording() {
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_discovery");
    let initial = json!([
        {"path": "/synthetic/A.md", "content": "alpha"},
        {"path": "/synthetic/B.md", "content": "bravo"}
    ]);
    let first = store
        .observe_instruction_sources(
            "ses_discovery",
            vec![("core/instructions".into(), initial)],
            2,
        )
        .unwrap();
    assert!(first.notice.is_none());
    assert_eq!(
        store.render_instruction_initial("ses_discovery").unwrap(),
        Some(
            "Instructions from: /synthetic/A.md\nalpha\n\n\
             Instructions from: /synthetic/B.md\nbravo"
                .into()
        )
    );
    let updated = store
        .observe_instruction_sources(
            "ses_discovery",
            vec![(
                "core/instructions".into(),
                json!([
                    {"path": "/synthetic/B.md", "content": "bravo revised"},
                    {"path": "/synthetic/C.md", "content": "charlie"}
                ]),
            )],
            3,
        )
        .unwrap();
    let notice = updated.notice.unwrap();
    assert_eq!(notice.sources, ["core/instructions"]);
    assert_eq!(
        notice.text,
        "The instructions from /synthetic/A.md no longer apply.\n\n\
         New instructions apply from:\nInstructions from: /synthetic/C.md\ncharlie\n\n\
         The instructions changed:\nInstructions from: /synthetic/B.md\nbravo revised"
    );
    assert_eq!(
        store.messages("ses_discovery").unwrap()[0].body["text"],
        notice.text
    );

    let removed = store
        .observe_instruction_sources("ses_discovery", vec![], 4)
        .unwrap();
    assert_eq!(
        removed.notice.unwrap().text,
        "Previously loaded instructions no longer apply."
    );
    assert_eq!(
        store.render_instruction_initial("ses_discovery").unwrap(),
        Some(String::new())
    );
    let added = store
        .observe_instruction_sources(
            "ses_discovery",
            vec![(
                "core/instructions".into(),
                json!([{"path": "/synthetic/C.md", "content": "charlie"}]),
            )],
            5,
        )
        .unwrap();
    assert_eq!(
        added.notice.unwrap().text,
        "Instructions from: /synthetic/C.md\ncharlie"
    );
}

#[test]
fn core_date_renders_initial_and_only_changed_day_notice_in_source_order() {
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_date");
    let files = json!([{"path": "/synthetic/AGENTS.md", "content": "read me"}]);
    let sources = |date: &str| {
        vec![
            ("core/instructions".into(), files.clone()),
            ("core/date".into(), json!(date)),
        ]
    };
    let first = store
        .observe_instruction_sources("ses_date", sources("Mon Nov 16 2026"), 2)
        .unwrap();
    assert!(first.notice.is_none());
    let keys = ["core/instructions".into(), "core/date".into()];
    assert_eq!(
        store
            .render_instruction_initial_for_sources("ses_date", &keys)
            .unwrap(),
        Some(
            "Instructions from: /synthetic/AGENTS.md\nread me\n\nToday's date: Mon Nov 16 2026"
                .into()
        )
    );
    let same_day = store
        .observe_instruction_sources("ses_date", sources("Mon Nov 16 2026"), 3)
        .unwrap();
    assert!(same_day.notice.is_none());
    let changed = store
        .observe_instruction_sources("ses_date", sources("Tue Nov 17 2026"), 4)
        .unwrap();
    let notice = changed.notice.unwrap();
    assert_eq!(notice.sources, ["core/date"]);
    assert_eq!(notice.text, "Today's date is now: Tue Nov 17 2026");
    assert_eq!(store.messages("ses_date").unwrap().len(), 1);
    assert_eq!(
        store
            .render_instruction_initial_for_sources("ses_date", &keys)
            .unwrap(),
        Some(
            "Instructions from: /synthetic/AGENTS.md\nread me\n\nToday's date: Mon Nov 16 2026"
                .into()
        )
    );
    assert_eq!(
        store
            .instruction_state("ses_date")
            .unwrap()
            .unwrap()
            .current_values
            .len(),
        2
    );
    assert!(matches!(
        store.observe_instruction_sources("ses_date", vec![("core/date".into(), json!(null))], 5),
        Err(StoreError::Invalid(_))
    ));
}

#[test]
fn core_instruction_discovery_uses_shorter_legacy_diff_for_small_change() {
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_discovery_diff");
    let mut lines = (1..=20)
        .map(|number| format!("instruction line {number:02}: keep this long sentence"))
        .collect::<Vec<_>>();
    let before = format!("{}\n", lines.join("\n"));
    store
        .observe_instruction_sources(
            "ses_discovery_diff",
            vec![(
                "core/instructions".into(),
                json!([{"path": "/synthetic/A.md", "content": before}]),
            )],
            2,
        )
        .unwrap();

    lines[9] = "instruction line 10: use the revised sentence".into();
    let after = format!("{}\n", lines.join("\n"));
    let notice = store
        .observe_instruction_sources(
            "ses_discovery_diff",
            vec![(
                "core/instructions".into(),
                json!([{"path": "/synthetic/A.md", "content": after}]),
            )],
            3,
        )
        .unwrap()
        .notice
        .unwrap();
    let expected_patch = [
        "@@ -7,7 +7,7 @@",
        " instruction line 07: keep this long sentence",
        " instruction line 08: keep this long sentence",
        " instruction line 09: keep this long sentence",
        "-instruction line 10: keep this long sentence",
        "+instruction line 10: use the revised sentence",
        " instruction line 11: keep this long sentence",
        " instruction line 12: keep this long sentence",
        " instruction line 13: keep this long sentence",
    ]
    .join("\n");
    assert_eq!(
        notice.text,
        format!(
            "The instructions from /synthetic/A.md changed. Here's the diff:\n```diff\n{expected_patch}\n```"
        )
    );
    assert_eq!(
        store.messages("ses_discovery_diff").unwrap()[0].body["text"],
        notice.text
    );
}

#[test]
fn core_instruction_discovery_preserves_separate_legacy_hunks() {
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_discovery_hunks");
    let mut lines = (1..=24)
        .map(|number| format!("instruction line {number:02}: keep this long sentence"))
        .collect::<Vec<_>>();
    let before = format!("{}\n", lines.join("\n"));
    store
        .observe_instruction_sources(
            "ses_discovery_hunks",
            vec![(
                "core/instructions".into(),
                json!([{"path": "/synthetic/A.md", "content": before}]),
            )],
            2,
        )
        .unwrap();

    lines[3] = "instruction line 04: use the revised sentence".into();
    lines[19] = "instruction line 20: use the revised sentence".into();
    let after = format!("{}\n", lines.join("\n"));
    let notice = store
        .observe_instruction_sources(
            "ses_discovery_hunks",
            vec![(
                "core/instructions".into(),
                json!([{"path": "/synthetic/A.md", "content": after}]),
            )],
            3,
        )
        .unwrap()
        .notice
        .unwrap();
    let expected_patch = [
        "@@ -1,7 +1,7 @@",
        " instruction line 01: keep this long sentence",
        " instruction line 02: keep this long sentence",
        " instruction line 03: keep this long sentence",
        "-instruction line 04: keep this long sentence",
        "+instruction line 04: use the revised sentence",
        " instruction line 05: keep this long sentence",
        " instruction line 06: keep this long sentence",
        " instruction line 07: keep this long sentence",
        "@@ -17,7 +17,7 @@",
        " instruction line 17: keep this long sentence",
        " instruction line 18: keep this long sentence",
        " instruction line 19: keep this long sentence",
        "-instruction line 20: keep this long sentence",
        "+instruction line 20: use the revised sentence",
        " instruction line 21: keep this long sentence",
        " instruction line 22: keep this long sentence",
        " instruction line 23: keep this long sentence",
    ]
    .join("\n");
    assert_eq!(
        notice.text,
        format!(
            "The instructions from /synthetic/A.md changed. Here's the diff:\n```diff\n{expected_patch}\n```"
        )
    );
}

#[test]
fn core_instruction_discovery_uses_full_replacement_when_patch_is_not_shorter_or_bounded() {
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_discovery_short");
    store
        .observe_instruction_sources(
            "ses_discovery_short",
            vec![(
                "core/instructions".into(),
                json!([{"path": "/synthetic/short.md", "content": "one\ntwo\n"}]),
            )],
            2,
        )
        .unwrap();
    let notice = store
        .observe_instruction_sources(
            "ses_discovery_short",
            vec![(
                "core/instructions".into(),
                json!([{"path": "/synthetic/short.md", "content": "one\nTWO\n"}]),
            )],
            3,
        )
        .unwrap()
        .notice
        .unwrap();
    assert_eq!(
        notice.text,
        "The instructions changed:\nInstructions from: /synthetic/short.md\none\nTWO\n"
    );

    create(&mut store, "ses_discovery_large");
    let before = "same\n".repeat(513);
    store
        .observe_instruction_sources(
            "ses_discovery_large",
            vec![(
                "core/instructions".into(),
                json!([{"path": "/synthetic/large.md", "content": before}]),
            )],
            4,
        )
        .unwrap();
    let after = format!("changed\n{}", "same\n".repeat(512));
    let notice = store
        .observe_instruction_sources(
            "ses_discovery_large",
            vec![(
                "core/instructions".into(),
                json!([{"path": "/synthetic/large.md", "content": after}]),
            )],
            5,
        )
        .unwrap()
        .notice
        .unwrap();
    assert_eq!(
        notice.text,
        format!("The instructions changed:\nInstructions from: /synthetic/large.md\n{after}")
    );
}

#[test]
fn core_instruction_discovery_rejects_malformed_or_empty_file_sets() {
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_discovery_invalid");
    for value in [
        json!([]),
        json!([{"path": "/synthetic/A.md"}]),
        json!([{"path": "/synthetic/A.md", "content": 1}]),
        json!([
            {"path": "/synthetic/A.md", "content": "one"},
            {"path": "/synthetic/A.md", "content": "two"}
        ]),
    ] {
        assert!(matches!(
            store.observe_instruction_sources(
                "ses_discovery_invalid",
                vec![("core/instructions".into(), value)],
                2
            ),
            Err(StoreError::Invalid(_))
        ));
    }
    assert!(store
        .instruction_state("ses_discovery_invalid")
        .unwrap()
        .is_none());
    assert!(store.messages("ses_discovery_invalid").unwrap().is_empty());
}

#[test]
fn mcp_guidance_renders_direct_tool_instructions_and_incremental_changes() {
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_mcp");
    let first = json!([
        {"server": "alpha_1", "instructions": "Use the search tool.\nCite the result."},
        {"server": "beta-2", "instructions": "Check project issues."}
    ]);
    let baseline = store
        .observe_instruction_sources(
            "ses_mcp",
            vec![("core/mcp-guidance".into(), first.clone())],
            2,
        )
        .unwrap();
    assert!(baseline.notice.is_none());
    let initial = store
        .render_instruction_initial_for_sources("ses_mcp", &["core/mcp-guidance".into()])
        .unwrap()
        .unwrap();
    assert_eq!(
        initial,
        [
            "<mcp_instructions>",
            "  <server name=\"alpha_1\">",
            "    Use the search tool.",
            "    Cite the result.",
            "  </server>",
            "  <server name=\"beta-2\">",
            "    Check project issues.",
            "  </server>",
            "</mcp_instructions>",
        ]
        .join("\n")
    );
    assert!(!initial.contains("execute"));
    assert!(!initial.contains("tools["));
    assert!(store
        .observe_instruction_sources("ses_mcp", vec![("core/mcp-guidance".into(), first)], 3,)
        .unwrap()
        .notice
        .is_none());

    let changed = json!([
        {"server": "alpha_1", "instructions": "Use direct search tools."},
        {"server": "gamma", "instructions": "Inspect the repository."}
    ]);
    let notice = store
        .observe_instruction_sources("ses_mcp", vec![("core/mcp-guidance".into(), changed)], 4)
        .unwrap()
        .notice
        .unwrap();
    assert_eq!(notice.sources, ["core/mcp-guidance"]);
    assert_eq!(
        notice.text,
        [
            "New MCP server instructions are available in addition to those previously listed:",
            "  <server name=\"gamma\">",
            "    Inspect the repository.",
            "  </server>",
            "The following MCP server instructions have changed. Each entry replaces the previously listed server with the same name:",
            "  <server name=\"alpha_1\">",
            "    Use direct search tools.",
            "  </server>",
            "Instructions for the following MCP servers are no longer available: beta-2.",
        ]
        .join("\n")
    );
    assert!(!notice.text.contains("execute"));
    assert!(!notice.text.contains("tools["));
    assert_eq!(
        store.messages("ses_mcp").unwrap()[0].body["text"],
        notice.text
    );

    let removed = store
        .observe_instruction_sources("ses_mcp", vec![], 5)
        .unwrap()
        .notice
        .unwrap();
    assert_eq!(
        removed.text,
        "MCP server instructions are no longer available."
    );
    assert_eq!(removed.sources, ["core/mcp-guidance"]);
}

#[test]
fn mcp_guidance_rejects_malformed_values_before_state_or_message_writes() {
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_mcp_invalid");
    let baseline = json!([{"server": "valid", "instructions": "Use direct tools."}]);
    store
        .observe_instruction_sources(
            "ses_mcp_invalid",
            vec![("core/mcp-guidance".into(), baseline.clone())],
            2,
        )
        .unwrap();
    let state = store.instruction_state("ses_mcp_invalid").unwrap().unwrap();
    let invalid = vec![
        json!([]),
        json!({}),
        json!([{"server": "", "instructions": "text"}]),
        json!([{"server": "a/b", "instructions": "text"}]),
        json!([{"server": "é", "instructions": "text"}]),
        json!([{"server": "a".repeat(65), "instructions": "text"}]),
        json!([{"server": "valid", "instructions": ""}]),
        json!([{"server": "valid", "instructions": " \n "}]),
        json!([{"server": "valid", "instructions": 1}]),
        json!([{"server": "valid", "instructions": "text", "codemode": false}]),
        json!([
            {"server": "same", "instructions": "first"},
            {"server": "same", "instructions": "second"}
        ]),
    ];
    for value in invalid {
        assert!(matches!(
            store.observe_instruction_sources(
                "ses_mcp_invalid",
                vec![("core/mcp-guidance".into(), value)],
                3
            ),
            Err(StoreError::Invalid(_))
        ));
        assert_eq!(
            store.instruction_state("ses_mcp_invalid").unwrap().unwrap(),
            state
        );
        assert!(store.messages("ses_mcp_invalid").unwrap().is_empty());
    }
    assert!(store
        .observe_instruction_sources(
            "ses_mcp_invalid",
            vec![(
                "core/mcp-guidance".into(),
                json!([{"server": "-_A09", "instructions": "Valid ID."}]),
            )],
            4,
        )
        .unwrap()
        .notice
        .is_some());
}

fn tool(name: &str, description: &str) -> Value {
    json!({"name": name, "description": description, "input_schema": {"type": "object"}})
}

#[test]
fn declared_tools_carry_new_definitions_in_the_notice_and_survive_a_fork() {
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_tools");
    user(&mut store, "ses_tools", "msg_one", 2);
    let sources = |tools: Vec<Value>, unavailable: Option<Value>| {
        let mut sources = vec![
            (
                "core/agent".to_owned(),
                json!({"name": "engineering", "system": ["Build things."]}),
            ),
            (
                "core/environment".to_owned(),
                json!({"harness": true, "directory": "/work"}),
            ),
            ("core/tools".to_owned(), Value::Array(tools)),
        ];
        if let Some(unavailable) = unavailable {
            sources.push(("core/tool-availability".to_owned(), unavailable));
        }
        sources
    };
    store
        .observe_instruction_sources("ses_tools", sources(vec![tool("read", "Read.")], None), 3)
        .unwrap();
    let initial = store
        .render_instruction_initial("ses_tools")
        .unwrap()
        .unwrap();
    assert!(initial.starts_with("Build things."), "{initial}");
    assert!(initial.contains("Working directory: /work"));
    assert!(!initial.contains("Read."), "tools are not prompt text");

    user(&mut store, "ses_tools", "msg_two", 4);
    let observed = store
        .observe_instruction_sources(
            "ses_tools",
            sources(
                vec![tool("read", "Read, v2."), tool("write", "Write.")],
                Some(json!(["read"])),
            ),
            5,
        )
        .unwrap();
    let notice = observed.notice.unwrap();
    assert!(notice.text.contains("New tools are now available: write."));
    assert!(notice.text.contains("replace the earlier ones: read."));
    assert!(notice
        .text
        .contains("declared but unavailable right now. Do not call them: read."));
    let record = store.messages("ses_tools").unwrap().pop().unwrap();
    assert_eq!(
        record.body["metadata"]["toolAdditions"],
        json!([tool("read", "Read, v2."), tool("write", "Write.")])
    );

    user(&mut store, "ses_tools", "msg_three", 6);
    let moved = store
        .observe_instruction_sources(
            "ses_tools",
            vec![
                (
                    "core/agent".to_owned(),
                    json!({"name": "chat", "system": []}),
                ),
                (
                    "core/environment".to_owned(),
                    json!({"harness": false, "directory": null}),
                ),
                (
                    "core/tools".to_owned(),
                    json!([tool("read", "Read, v2."), tool("write", "Write.")]),
                ),
            ],
            7,
        )
        .unwrap()
        .notice
        .unwrap();
    assert!(moved
        .text
        .contains("The active agent is now chat. The earlier agent instructions no longer apply."));
    assert!(moved
        .text
        .contains("You no longer have an authorized folder."));
    assert!(moved
        .text
        .contains("All declared tools are available again."));
    assert!(
        store.messages("ses_tools").unwrap().last().unwrap().body["metadata"]
            .get("toolAdditions")
            .is_none()
    );

    // A fork copies the notices as native instruction notices.
    store
        .fork_core_session(ForkCoreSession {
            source_id: "ses_tools".into(),
            target_id: "ses_tools_fork".into(),
            before: None,
            turn: false,
            now_ms: 8,
        })
        .unwrap();
    assert_eq!(store.messages("ses_tools_fork").unwrap().len(), 5);
}

#[test]
fn declared_tools_reject_unsorted_or_malformed_definitions() {
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_bad_tools");
    for value in [
        json!([tool("write", "Write."), tool("read", "Read.")]),
        json!([{"name": "read", "description": "Read."}]),
        json!({"name": "read"}),
    ] {
        assert!(store
            .observe_instruction_sources("ses_bad_tools", vec![("core/tools".into(), value)], 2)
            .is_err());
    }
}

#[test]
fn trim_starts_a_new_epoch_like_a_summary() {
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store, "ses_trim");
    user(&mut store, "ses_trim", "msg_user", 2);
    observe(&mut store, "ses_trim", json!("first"), 3);
    observe(&mut store, "ses_trim", json!("second"), 4);
    assert_eq!(
        store.instruction_model_messages("ses_trim").unwrap().len(),
        2
    );
    store
        .admit_inbox(AdmitInbox {
            id: "msg_control".into(),
            session_id: "ses_trim".into(),
            kind: InboxKind::Compaction,
            payload: json!({}),
            delivery: Delivery::Steer,
            now_ms: 5,
        })
        .unwrap();
    let marker = store
        .complete_trim(CompleteTrim {
            session_id: "ses_trim",
            control_id: "msg_control",
            marker_id: "msg_trim",
            notice: "trimmed",
            source_last_seq: 2,
            now_ms: 6,
        })
        .unwrap();
    let state = store.instruction_state("ses_trim").unwrap().unwrap();
    assert_eq!(state.epoch_start, marker.seq);
    assert_eq!(state.initial_values, state.current_values);
    // The notice is now part of the baseline, so it leaves the model view.
    assert_eq!(
        store
            .instruction_model_messages("ses_trim")
            .unwrap()
            .iter()
            .map(|message| message.kind.as_str())
            .collect::<Vec<_>>(),
        ["user", "compaction"]
    );
}
