//! Version 3 transfer: a core session's own records, with message IDs, times
//! and tool records, carried to another database and back.

use linden_session_store::{
    CoreRecordAppend, CoreRecordBoundary, CreateSession, NewMessage, SessionStore,
    SessionWorkspace, StoreError,
};
use serde_json::{json, Value};
use std::path::Path;

fn open(path: &Path) -> SessionStore {
    SessionStore::open(path).unwrap()
}

fn create(store: &mut SessionStore, id: &str, directory: &Path) {
    store
        .create_core_session(
            CreateSession {
                id: id.into(),
                parent_id: None,
                directory: Some(directory.to_str().unwrap().into()),
                title: Some("Carried".into()),
                permissions: None,
                metadata: None,
                now_ms: 1,
            },
            Some((&SessionWorkspace::default(), &json!([]))),
        )
        .unwrap();
}

fn record(store: &mut SessionStore, session: &str, id: &str, kind: &str, at: i64, body: Value) {
    store
        .record_message(
            NewMessage {
                id: id.into(),
                session_id: session.into(),
                kind: kind.into(),
                body,
                created_at_ms: at,
            },
            at,
        )
        .unwrap();
}

fn user(id: &str, text: &str, at: i64) -> Value {
    json!({"id":id,"type":"user","text":text,"files":[],"agents":[],"skills":[],
        "time":{"created":at},"metadata":{"lindenText":text}})
}

fn answer(text: &str, at: i64) -> Value {
    json!({"executor":{"version":1,"model_id":"fixture-model","provider_id":"linden"},
        "parts":[{"type":"text","id":"text-0","text":text}],
        "finish_reason":"stop","usage":null,"cost":0.0,"time":{"completed":at}})
}

/// A history with a tool group, a reasoning proof and an instruction notice.
fn history(store: &mut SessionStore, session: &str) {
    record(
        store,
        session,
        "msg_u1",
        "user",
        2,
        user("msg_u1", "run it", 2),
    );
    record(
        store,
        session,
        "msg_a1",
        "assistant",
        3,
        json!({"executor":{"version":1,"model_id":"fixture-model","provider_id":"linden",
                "reasoning_binding":"a".repeat(64)},
            "parts":[
                {"type":"reasoning","id":"r-0","text":"thinking",
                 "continuation":{"type":"responses","item":{"encrypted_content":"OPAQUE"}}},
                {"type":"tool_call","id":"call_1","name":"shell","input":{"command":"pwd"}}],
            "finish_reason":"tool_calls","usage":null,"cost":0.0,"time":{"completed":3}}),
    );
    record(
        store,
        session,
        "msg_t1",
        "tool",
        4,
        json!({"executor":{"version":1},"tool_call_id":"call_1","name":"shell",
            "result":{"output":"/work"},"is_error":false,"time":{"completed":4}}),
    );
    record(store, session, "msg_a2", "assistant", 5, answer("done", 5));
}

fn append(
    after: Option<&str>,
    tail: Option<&str>,
    messages: Vec<linden_session_store::CoreRecord>,
) -> CoreRecordAppend {
    CoreRecordAppend {
        version: 3,
        after: CoreRecordBoundary(after.map(str::to_owned)),
        expected_tail: CoreRecordBoundary(tail.map(str::to_owned)),
        messages,
    }
}

#[test]
fn records_carry_ids_times_and_tools_and_read_the_same_after_import() {
    let temp = tempfile::tempdir().unwrap();
    let mut here = open(&temp.path().join("here.sqlite"));
    create(&mut here, "ses_here", temp.path());
    history(&mut here, "ses_here");
    // State that stays on this device does not block a transfer.
    here.create_core_session(
        CreateSession {
            id: "ses_child".into(),
            parent_id: Some("ses_here".into()),
            directory: None,
            title: None,
            permissions: None,
            metadata: None,
            now_ms: 6,
        },
        None,
    )
    .unwrap();

    let exported = here.export_core_records("ses_here", |_| false).unwrap();
    assert_eq!(exported.version, 3);
    assert_eq!(exported.title.as_deref(), Some("Carried"));
    let ids = exported
        .messages
        .iter()
        .map(|m| m.id.as_str())
        .collect::<Vec<_>>();
    assert_eq!(ids, ["msg_u1", "msg_a1", "msg_t1", "msg_a2"]);
    assert_eq!(exported.messages[2].created_at_ms, 4);
    assert_eq!(exported.messages[2].kind, "tool");
    // The reasoning text stays; its provider proof and binding do not.
    let step = &exported.messages[1].body;
    assert_eq!(step["parts"][0]["text"], "thinking");
    assert_eq!(step["parts"][0]["continuation"], Value::Null);
    assert!(step["executor"].get("reasoning_binding").is_none());

    let mut there = open(&temp.path().join("there.sqlite"));
    let imported = there
        .import_core_records(
            "ses_there",
            temp.path().to_str().unwrap(),
            &exported,
            (&SessionWorkspace::default(), &json!([])),
            10,
        )
        .unwrap();
    assert_eq!(imported.title.as_deref(), Some("Carried"));
    let stored = there.messages("ses_there").unwrap();
    assert_eq!(
        stored.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
        ids
    );
    assert_eq!(stored[2].kind, "tool");
    assert_eq!(
        there.export_core_records("ses_there", |_| false).unwrap(),
        exported
    );

    // The same records cannot be imported twice into one database.
    assert!(matches!(
        here.import_core_records(
            "ses_again",
            temp.path().to_str().unwrap(),
            &exported,
            (&SessionWorkspace::default(), &json!([])),
            10,
        ),
        Err(StoreError::Conflict(_))
    ));
}

#[test]
fn append_takes_the_other_history_after_the_last_shared_message() {
    let temp = tempfile::tempdir().unwrap();
    let mut here = open(&temp.path().join("here.sqlite"));
    create(&mut here, "ses_here", temp.path());
    history(&mut here, "ses_here");
    let shared = here.export_core_records("ses_here", |_| false).unwrap();
    let mut there = open(&temp.path().join("there.sqlite"));
    there
        .import_core_records(
            "ses_there",
            temp.path().to_str().unwrap(),
            &shared,
            (&SessionWorkspace::default(), &json!([])),
            10,
        )
        .unwrap();
    record(
        &mut there,
        "ses_there",
        "msg_u2",
        "user",
        11,
        user("msg_u2", "again", 11),
    );
    record(
        &mut there,
        "ses_there",
        "msg_a3",
        "assistant",
        12,
        answer("again done", 12),
    );
    let moved = there.export_core_records("ses_there", |_| false).unwrap();

    // A stale tail is refused.
    assert!(matches!(
        here.append_core_records(
            "ses_here",
            &append(Some("msg_a2"), Some("msg_a1"), vec![]),
            20,
            |_| false
        ),
        Err(StoreError::Conflict(_))
    ));
    let (_, changed) = here
        .append_core_records(
            "ses_here",
            &append(Some("msg_a2"), Some("msg_a2"), moved.messages[4..].to_vec()),
            20,
            |_| false,
        )
        .unwrap();
    assert!(changed);
    assert_eq!(
        here.export_core_records("ses_here", |_| false)
            .unwrap()
            .messages,
        moved.messages
    );

    // A branch made here is replaced from the shared message on.
    record(
        &mut here,
        "ses_here",
        "msg_local",
        "user",
        21,
        user("msg_local", "local", 21),
    );
    let (_, changed) = here
        .append_core_records(
            "ses_here",
            &append(
                Some("msg_a2"),
                Some("msg_local"),
                moved.messages[4..].to_vec(),
            ),
            22,
            |_| false,
        )
        .unwrap();
    assert!(changed);
    assert_eq!(
        here.export_core_records("ses_here", |_| false)
            .unwrap()
            .messages,
        moved.messages
    );
}

#[test]
fn records_not_in_their_carried_form_or_with_authority_are_refused() {
    let temp = tempfile::tempdir().unwrap();
    let mut here = open(&temp.path().join("here.sqlite"));
    create(&mut here, "ses_here", temp.path());
    history(&mut here, "ses_here");
    let exported = here.export_core_records("ses_here", |_| false).unwrap();
    let import = |store: &mut SessionStore, data| {
        store.import_core_records(
            "ses_bad",
            temp.path().to_str().unwrap(),
            data,
            (&SessionWorkspace::default(), &json!([])),
            10,
        )
    };
    let mut there = open(&temp.path().join("there.sqlite"));
    // A reasoning proof, an instruction notice and a tool result without its call.
    let mut proof = exported.clone();
    proof.messages[1].body["parts"][0]["continuation"] = json!({"type":"responses","item":{}});
    assert!(import(&mut there, &proof).is_err());
    let mut notice = exported.clone();
    notice.messages[0].kind = "system".into();
    assert!(import(&mut there, &notice).is_err());
    let mut orphan = exported.clone();
    orphan.messages.remove(1);
    assert!(import(&mut there, &orphan).is_err());
    assert!(there.get_session("ses_bad").unwrap().is_none());
}

#[test]
fn layered_checkpoint_round_trips_with_the_conversation() {
    let temp = tempfile::tempdir().unwrap();
    let mut here = open(&temp.path().join("here.sqlite"));
    create(&mut here, "ses_here", temp.path());
    record(
        &mut here,
        "ses_here",
        "msg_u1",
        "user",
        2,
        user("msg_u1", "old", 2),
    );
    record(
        &mut here,
        "ses_here",
        "msg_a1",
        "assistant",
        3,
        answer("done", 3),
    );
    record(
        &mut here,
        "ses_here",
        "msg_u2",
        "user",
        4,
        user("msg_u2", "continue", 4),
    );
    record(
        &mut here,
        "ses_here",
        "msg_cached",
        "compaction",
        5,
        json!({
            "text":"## Older context\nOld facts\n\n## Recent context\nCurrent work",
            "reason":"auto", "checkpoint":{"version":1,"through_seq":2,"source_last_seq":3},
            "usage":{"source":"host"}, "resume_pending":false, "time":{"completed":5},
            "layers":{"version":1,"archive":"Old facts","recent":"Current work","promoted":"Earlier context","promoted_through_seq":2,"suggested_memories":[{"title":"Style","text":"Be brief."}]}
        }),
    );
    let exported = here.export_core_records("ses_here", |_| false).unwrap();
    assert_eq!(exported.messages[3].body["layers"]["archive"], "Old facts");
    let mut there = open(&temp.path().join("there.sqlite"));
    there
        .import_core_records(
            "ses_there",
            temp.path().to_str().unwrap(),
            &exported,
            (&SessionWorkspace::default(), &json!([])),
            6,
        )
        .unwrap();
    assert_eq!(
        there
            .export_core_records("ses_there", |_| false)
            .unwrap()
            .messages,
        exported.messages
    );
    let mut mismatched = exported.clone();
    mismatched.messages[3].body["layers"]["recent"] = json!("Unrelated summary");
    assert!(there
        .import_core_records(
            "ses_mismatched",
            temp.path().to_str().unwrap(),
            &mismatched,
            (&SessionWorkspace::default(), &json!([])),
            6,
        )
        .is_err());
    assert!(there.get_session("ses_mismatched").unwrap().is_none());

    let mut summary_only = exported.clone();
    summary_only.messages[3]
        .body
        .as_object_mut()
        .unwrap()
        .remove("layers");
    let mut third = open(&temp.path().join("summary-only.sqlite"));
    third
        .import_core_records(
            "ses_summary_only",
            temp.path().to_str().unwrap(),
            &summary_only,
            (&SessionWorkspace::default(), &json!([])),
            6,
        )
        .unwrap();

    let mut raw_only = exported.clone();
    raw_only
        .messages
        .retain(|message| message.kind != "compaction");
    let mut fourth = open(&temp.path().join("raw-only.sqlite"));
    fourth
        .import_core_records(
            "ses_raw_only",
            temp.path().to_str().unwrap(),
            &raw_only,
            (&SessionWorkspace::default(), &json!([])),
            6,
        )
        .unwrap();
    assert_eq!(
        fourth
            .export_core_records("ses_raw_only", |_| false)
            .unwrap()
            .messages,
        raw_only.messages
    );
}
