use linden_executor::{
    compaction::{run_compaction, CompactionRequest, CompactionRunError, SummaryGenerator},
    Cancellation, ModelFailure, NeverCancel,
};
use linden_feature_compaction::CompactionModel;
use linden_session_store::{
    Admission, AdmitInbox, CreateSession, Delivery, InboxItem, InboxKind, NewMessage, SessionStore,
};
use serde_json::json;

struct FakeSummary {
    calls: usize,
    fail: bool,
}

impl SummaryGenerator for FakeSummary {
    fn summarize(
        &mut self,
        prompt: &str,
        _cancel: &dyn Cancellation,
    ) -> Result<linden_executor::compaction::GeneratedSummary, ModelFailure> {
        assert!(prompt.contains("old request"));
        assert!(prompt.contains("old answer"));
        assert!(prompt.contains("visible reasoning"));
        assert!(!prompt.contains("OPAQUE_CONTINUATION"));
        assert!(!prompt.contains("OPAQUE_REDACTED"));
        assert!(!prompt.contains("data:image/png"));
        self.calls += 1;
        if self.fail {
            Err(ModelFailure::Failed("fake generator failure".into()))
        } else {
            Ok(linden_executor::compaction::GeneratedSummary::from_host(
                "Old request was answered.",
            ))
        }
    }
}

fn setup_with_old_body(old_body: serde_json::Value) -> (SessionStore, InboxItem) {
    let mut store = SessionStore::in_memory().unwrap();
    store
        .create_session(CreateSession {
            id: "ses_compaction".into(),
            parent_id: None,
            directory: Some("/tmp/compaction-test".into()),
            title: None,
            permissions: None,
            metadata: None,
            now_ms: 1,
        })
        .unwrap();
    for (id, kind, body) in [
        ("msg_old", "user", old_body),
        (
            "msg_answer",
            "assistant",
            json!({"executor":{"version":1},"parts":[
                {"type":"text","id":"t1","text":"old answer"},
                {"type":"reasoning","text":"visible reasoning","continuation":{"type":"responses","item":{"type":"reasoning","id":"rs_1","encrypted_content":"OPAQUE_CONTINUATION"}}},
                {"type":"redacted_thinking","data":"OPAQUE_REDACTED"}
            ],"finish_reason":"stop"}),
        ),
        (
            "msg_recent",
            "user",
            json!({"executor":{"version":1},"text":"new request","parts":[{"type":"text","text":"new request"},{"type":"media","kind":"image","mime_type":"image/png","location":"data:image/png;base64,aA=="}]}),
        ),
    ] {
        store
            .record_message(
                NewMessage {
                    id: id.into(),
                    session_id: "ses_compaction".into(),
                    kind: kind.into(),
                    body,
                    created_at_ms: 2,
                },
                2,
            )
            .unwrap();
    }
    let control = match store
        .admit_inbox(AdmitInbox {
            id: "msg_compact".into(),
            session_id: "ses_compaction".into(),
            kind: InboxKind::Compaction,
            payload: json!({}),
            delivery: Delivery::Steer,
            now_ms: 3,
        })
        .unwrap()
    {
        Admission::Enqueued(item) => item,
        other => panic!("unexpected admission: {other:?}"),
    };
    (store, control)
}

fn setup() -> (SessionStore, InboxItem) {
    setup_with_old_body(json!({"text":"old request"}))
}

struct RecordingSummary {
    prompts: Vec<String>,
}

impl SummaryGenerator for RecordingSummary {
    fn summarize(
        &mut self,
        prompt: &str,
        _cancel: &dyn Cancellation,
    ) -> Result<linden_executor::compaction::GeneratedSummary, ModelFailure> {
        self.prompts.push(prompt.to_owned());
        Ok(linden_executor::compaction::GeneratedSummary::from_host(
            "Earlier text exchange was completed. The old attachment contents are unknown.",
        ))
    }
}

fn model() -> CompactionModel {
    CompactionModel {
        provider_id: "mock".into(),
        id: "mock-model".into(),
        name: "Mock Model".into(),
        context: 8_192,
        output: 1_024,
    }
}

#[test]
fn compaction_keeps_recent_media_and_consumes_control_after_summary() {
    let (mut store, control) = setup();
    let mut generator = FakeSummary {
        calls: 0,
        fail: false,
    };
    let record = run_compaction(
        &mut store,
        CompactionRequest {
            control: &control,
            summary_id: "msg_summary",
            current_model: &model(),
            external: None,
            now_ms: 4,
        },
        &mut generator,
        &NeverCancel,
    )
    .unwrap();
    assert_eq!(generator.calls, 1);
    assert_eq!(record.body["checkpoint"]["through_seq"], 2);
    assert_eq!(record.body["checkpoint"]["source_last_seq"], 3);
    assert_eq!(record.body["resume_pending"], true);
    assert!(store.inbox("ses_compaction").unwrap().is_empty());
    let history = store.messages("ses_compaction").unwrap();
    assert_eq!(history.len(), 4);
    assert_eq!(
        history[2].body["parts"][1]["location"],
        "data:image/png;base64,aA=="
    );
}

#[test]
fn generator_failure_leaves_history_and_control_untouched() {
    let (mut store, control) = setup();
    let mut generator = FakeSummary {
        calls: 0,
        fail: true,
    };
    assert!(matches!(
        run_compaction(
            &mut store,
            CompactionRequest {
                control: &control,
                summary_id: "msg_summary",
                current_model: &model(),
                external: None,
                now_ms: 4,
            },
            &mut generator,
            &NeverCancel,
        ),
        Err(CompactionRunError::Generator(ModelFailure::Failed(_)))
    ));
    assert_eq!(generator.calls, 1);
    assert_eq!(store.messages("ses_compaction").unwrap().len(), 3);
    assert_eq!(store.inbox("ses_compaction").unwrap().len(), 1);
}

#[test]
fn older_multimodal_parts_use_bounded_placeholders_and_exact_inventory() {
    let huge_image = format!("data:image/png;base64,{}", "A".repeat(200_000));
    let old_body = json!({
        "executor":{"version":1},
        "text":"old request",
        "parts":[
            {"type":"text","text":"old request"},
            {"type":"media","kind":"image","mime_type":"image/png","location":huge_image,"filename":"secret-photo.png"},
            {"type":"media","kind":"audio","mime_type":"audio/wav","location":"data:audio/wav;base64,SECRET_AUDIO"},
            {"type":"media","kind":"video","mime_type":"video/mp4","location":"https://secret.example/video.mp4"},
            {"type":"media","kind":"document","mime_type":"application/pdf","location":"data:application/pdf;base64,SECRET_FILE"}
        ]
    });
    let (mut store, control) = setup_with_old_body(old_body.clone());
    let mut generator = RecordingSummary {
        prompts: Vec::new(),
    };
    let summary = run_compaction(
        &mut store,
        CompactionRequest {
            control: &control,
            summary_id: "msg_summary",
            current_model: &model(),
            external: None,
            now_ms: 4,
        },
        &mut generator,
        &NeverCancel,
    )
    .unwrap();
    assert_eq!(
        generator.prompts.len(),
        1,
        "attachment bytes must not force chunking"
    );
    let prompt = &generator.prompts[0];
    assert!(
        prompt.len() < 8_000,
        "media bytes must not enter the token budget"
    );
    for marker in [
        "secret-photo",
        "SECRET_AUDIO",
        "SECRET_FILE",
        "secret.example",
        "AAAA",
    ] {
        assert!(!prompt.contains(marker), "media content leaked: {marker}");
    }
    for class in ["image", "audio", "video", "file"] {
        assert!(prompt.contains(&format!(
            "[older {class} attachment omitted; content unavailable]"
        )));
    }
    assert!(prompt.contains("do not infer or describe it"));
    assert!(summary.body["text"].as_str().unwrap().ends_with(
        "[Older attachment inventory: images=1, audio=1, video=1, files=1, unknown=0. Attachment contents were omitted from this summary; ask for reattachment if needed.]"
    ));
    let history = store.messages("ses_compaction").unwrap();
    assert_eq!(history[0].body, old_body, "raw history remains available");
    assert_eq!(
        history[2].body["parts"][1]["location"],
        "data:image/png;base64,aA=="
    );
    assert_eq!(summary.body["checkpoint"]["through_seq"], 2);
    assert_eq!(summary.body["checkpoint"]["source_last_seq"], 3);
}

#[test]
fn repeated_compaction_recounts_all_older_media_without_stale_inventory_in_prompt() {
    let old_body = json!({"parts":[
        {"type":"text","text":"old request"},
        {"type":"media","kind":"image","mime_type":"image/png","location":"data:image/png;base64,b2xk"}
    ]});
    let (mut store, control) = setup_with_old_body(old_body);
    let mut generator = RecordingSummary {
        prompts: Vec::new(),
    };
    let first = run_compaction(
        &mut store,
        CompactionRequest {
            control: &control,
            summary_id: "msg_summary_1",
            current_model: &model(),
            external: None,
            now_ms: 4,
        },
        &mut generator,
        &NeverCancel,
    )
    .unwrap();
    assert!(first.body["text"].as_str().unwrap().contains("images=1"));
    store
        .record_message(
            NewMessage {
                id: "msg_next".into(),
                session_id: "ses_compaction".into(),
                kind: "user".into(),
                body: json!({"text":"newer request"}),
                created_at_ms: 5,
            },
            5,
        )
        .unwrap();
    let second_control = match store
        .admit_inbox(AdmitInbox {
            id: "msg_compact_2".into(),
            session_id: "ses_compaction".into(),
            kind: InboxKind::Compaction,
            payload: json!({}),
            delivery: Delivery::Steer,
            now_ms: 6,
        })
        .unwrap()
    {
        Admission::Enqueued(item) => item,
        other => panic!("unexpected admission: {other:?}"),
    };
    let mut generator = RecordingSummary {
        prompts: Vec::new(),
    };
    let second = run_compaction(
        &mut store,
        CompactionRequest {
            control: &second_control,
            summary_id: "msg_summary_2",
            current_model: &model(),
            external: None,
            now_ms: 7,
        },
        &mut generator,
        &NeverCancel,
    )
    .unwrap();
    assert_eq!(generator.prompts.len(), 1);
    assert!(!generator.prompts[0].contains("Older attachment inventory:"));
    assert!(generator.prompts[0].contains("[older image attachment omitted; content unavailable]"));
    let text = second.body["text"].as_str().unwrap();
    assert!(text.contains("images=2"));
    assert_eq!(text.matches("Older attachment inventory:").count(), 1);
}

struct TierSummary {
    prompts: Vec<String>,
}

impl SummaryGenerator for TierSummary {
    fn summarize(
        &mut self,
        prompt: &str,
        _: &dyn Cancellation,
    ) -> Result<linden_executor::compaction::GeneratedSummary, ModelFailure> {
        self.prompts.push(prompt.to_owned());
        let text = if prompt.contains("From the following aging conversation summary") {
            r#"[{"title":"Answer style","text":"The user prefers direct answers."}]"#.to_owned()
        } else if prompt.contains("Newly aging context:") {
            "The user prefers direct answers.".to_owned()
        } else if prompt.contains("also being archived") {
            "The current task and its recent details are still active.".to_owned()
        } else {
            "The user prefers direct answers.".to_owned()
        };
        Ok(linden_executor::compaction::GeneratedSummary::from_host(
            text,
        ))
    }
}

#[test]
fn older_context_enters_fixed_tier_once_and_only_then_suggests_memory() {
    let (mut store, control) = setup();
    let mut generator = TierSummary {
        prompts: Vec::new(),
    };
    let large_model = CompactionModel {
        context: 100_000,
        output: 4_096,
        ..model()
    };
    let first = run_compaction(
        &mut store,
        CompactionRequest {
            control: &control,
            summary_id: "msg_tier_1",
            current_model: &large_model,
            external: None,
            now_ms: 4,
        },
        &mut generator,
        &NeverCancel,
    )
    .unwrap();
    assert_eq!(first.body["layers"]["archive"], "");
    assert_eq!(first.body["layers"]["suggested_memories"], json!([]));
    assert_eq!(generator.prompts.len(), 1);
    for (id, kind, text) in [
        ("msg_tier_u2", "user", "Continue".to_owned()),
        ("msg_tier_a2", "assistant", "x".repeat(25_000)),
        ("msg_tier_u3", "user", "Still working".to_owned()),
        ("msg_tier_a3", "assistant", "Still active".to_owned()),
        ("msg_tier_u4", "user", "Next step".to_owned()),
    ] {
        let body = if kind == "assistant" {
            json!({"parts":[{"type":"text","text":text}]})
        } else {
            json!({"text":text})
        };
        store
            .record_message(
                NewMessage {
                    id: id.into(),
                    session_id: "ses_compaction".into(),
                    kind: kind.into(),
                    body,
                    created_at_ms: 5,
                },
                5,
            )
            .unwrap();
    }
    let control = match store
        .admit_inbox(AdmitInbox {
            id: "msg_tier_control_2".into(),
            session_id: "ses_compaction".into(),
            kind: InboxKind::Compaction,
            payload: json!({}),
            delivery: Delivery::Steer,
            now_ms: 6,
        })
        .unwrap()
    {
        Admission::Enqueued(item) => item,
        other => panic!("{other:?}"),
    };
    let second = run_compaction(
        &mut store,
        CompactionRequest {
            control: &control,
            summary_id: "msg_tier_2",
            current_model: &large_model,
            external: None,
            now_ms: 7,
        },
        &mut generator,
        &NeverCancel,
    )
    .unwrap();
    assert_eq!(
        second.body["layers"]["archive"],
        "The user prefers direct answers."
    );
    assert_eq!(
        second.body["layers"]["recent"],
        "The current task and its recent details are still active."
    );
    assert_eq!(
        second.body["layers"]["suggested_memories"][0]["title"],
        "Answer style"
    );
    assert!(second.body["text"]
        .as_str()
        .unwrap()
        .contains("## Older context"));
    assert_eq!(
        generator
            .prompts
            .iter()
            .filter(|prompt| prompt.contains("From the following aging conversation summary"))
            .count(),
        1
    );
}
