use linden_feature_compaction::{
    capacity, chunks, estimate_tokens, plan_compaction, summary_prompt, transcript,
    CompactionError, CompactionModel, CompactionTarget, ExternalSummaryOverride, RollingSummary,
    TranscriptContent, TranscriptMessage, TranscriptPart,
};
use serde_json::json;

fn model(id: &str, context: u64) -> CompactionModel {
    CompactionModel {
        provider_id: "linden".into(),
        id: id.into(),
        name: id.into(),
        context,
        output: 4_096,
    }
}

#[test]
fn default_plan_uses_only_the_current_conversation_model() {
    let conversation = model("current", 64_000);
    let tiny = model("tiny", 8_000);
    let normal = plan_compaction(30_000, &conversation, None).unwrap();
    assert!(
        matches!(normal.target, CompactionTarget::Conversation(ref model) if model.id == "current")
    );
    assert!(!normal.chunked);
    let rolling = plan_compaction(500_000, &conversation, None).unwrap();
    assert!(
        matches!(rolling.target, CompactionTarget::Conversation(ref model) if model.id == "current")
    );
    assert!(rolling.chunked);
    assert_eq!(capacity(&tiny), 1_904);
}

#[test]
fn a_model_without_room_for_summary_reservations_is_rejected() {
    let mut tiny = model("tiny", 512);
    tiny.output = 128;
    assert_eq!(capacity(&tiny), 0);
    assert_eq!(
        plan_compaction(1, &tiny, None).err(),
        Some(CompactionError::BudgetTooSmall)
    );
}

#[test]
fn external_override_is_exclusive_and_requires_a_budget() {
    let conversation = model("current", 64_000);
    assert_eq!(
        plan_compaction(
            1_000,
            &conversation,
            Some(ExternalSummaryOverride {
                input_budget_tokens: 0
            })
        )
        .err(),
        Some(CompactionError::BudgetTooSmall)
    );
    let plan = plan_compaction(
        50_000,
        &conversation,
        Some(ExternalSummaryOverride {
            input_budget_tokens: 8_000,
        }),
    )
    .unwrap();
    assert!(matches!(plan.target, CompactionTarget::External));
    assert_eq!(plan.input_budget_tokens, 8_000);
    assert!(plan.chunked);
}
#[test]
fn chunks_cover_every_byte_without_exceeding_the_budget() {
    let source = (0..40)
        .map(|number| format!("line {number} {}\n", "word ".repeat(30)))
        .collect::<String>();
    let parts = chunks(&source, 200).unwrap();
    assert!(parts.len() > 1);
    assert_eq!(parts.concat(), source);
    assert!(parts.iter().all(|part| estimate_tokens(part) <= 200));
    let long = format!("{}中间🌲{}", "x".repeat(1_000), "尾".repeat(200));
    let pieces = chunks(&long, 100).unwrap();
    assert_eq!(pieces.concat(), long);
    assert!(pieces.iter().all(|piece| estimate_tokens(piece) <= 100));
    assert_eq!(chunks("🌲", 1).err(), Some(CompactionError::BudgetTooSmall));
}

#[test]
fn transcript_and_prompt_keep_tool_activity_and_previous_summary() {
    let input = json!({"command":"bun test"});
    let result = json!("1 fail");
    let messages = [
        TranscriptMessage {
            role: "user",
            content: TranscriptContent::Text("Fix the build"),
        },
        TranscriptMessage {
            role: "assistant",
            content: TranscriptContent::Parts(&[TranscriptPart {
                kind: "tool-call",
                text: None,
                name: Some("shell"),
                input: Some(&input),
                result: None,
                value: None,
            }]),
        },
        TranscriptMessage {
            role: "tool",
            content: TranscriptContent::Parts(&[TranscriptPart {
                kind: "tool-result",
                text: None,
                name: Some("shell"),
                input: None,
                result: Some(&result),
                value: None,
            }]),
        },
    ];
    assert_eq!(
        transcript(&messages),
        "User: Fix the build\n\nAssistant: [tool call shell] {\"command\":\"bun test\"}\n\ntool: [tool result shell] 1 fail"
    );
    let prompt = summary_prompt("User: hi", Some("## Goal\nShip it"), Some((1, 3)));
    assert!(prompt.contains("## Goal\nShip it"));
    assert!(prompt.contains("part 2 of 3"));
}

#[test]
fn rolling_cursor_requires_nonempty_summary_for_every_chunk() {
    let conversation = model("small", 8_000);
    let plan = plan_compaction(50_000, &conversation, None).unwrap();
    let source = "long line with a decision\n".repeat(600);
    let mut rolling = RollingSummary::new(&source, &plan).unwrap();
    assert_eq!(rolling.source_pieces().concat(), source);
    assert!(rolling.source_pieces().len() > 1);
    assert_eq!(rolling.accept("  "), Err(CompactionError::EmptySummary));
    let count = rolling.source_pieces().len();
    for index in 0..count {
        let prompt = rolling.prompt().unwrap().unwrap();
        if index > 0 {
            assert!(prompt.contains("## Goal\nsummary"));
        }
        rolling.accept("## Goal\nsummary").unwrap();
    }
    assert!(rolling.prompt().unwrap().is_none());
    assert_eq!(rolling.finish().unwrap(), "## Goal\nsummary");
}

#[test]
fn oversized_rolling_summary_is_rejected_before_the_next_model_call() {
    let conversation = model("large", 64_000);
    let plan = plan_compaction(
        2_000,
        &conversation,
        Some(ExternalSummaryOverride {
            input_budget_tokens: 1_000,
        }),
    )
    .unwrap();
    let source = "original transcript line\n".repeat(150);
    let mut rolling = RollingSummary::new(&source, &plan).unwrap();
    assert!(rolling.prompt().unwrap().is_some());
    rolling.accept(&"long summary".repeat(300)).unwrap();
    assert_eq!(rolling.prompt(), Err(CompactionError::BudgetTooSmall));
}
