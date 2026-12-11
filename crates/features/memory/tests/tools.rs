use linden_feature_memory::{
    model_tool_definitions, register_tools, MemoryStore, MemoryToolBackend, TOOL_DELETE,
    TOOL_LOOKUP, TOOL_SAVE, TOOL_UPDATE,
};
use linden_tool_api::RequestKind;
use linden_tool_api::{NeverCancel, ResolvedRequest, ToolCall, ToolExecutor, ToolOutcome};
use linden_tool_router::{
    ApprovalContext, ApprovalPolicy, AskEveryTime, BackendFailure, InvocationTicket, McpBackend,
    PolicyDecision, ToolRouter,
};
use serde_json::{json, Map, Value};
use tempfile::tempdir;

struct NoMcp;
impl McpBackend for NoMcp {
    fn invoke(
        &mut self,
        _server_id: &str,
        _tool_name: &str,
        _input: &Map<String, Value>,
        _ticket: &InvocationTicket,
        _cancel: &dyn linden_tool_api::Cancellation,
    ) -> Result<Value, BackendFailure> {
        Err(BackendFailure::Denied)
    }
}

struct Allow;
impl ApprovalPolicy for Allow {
    fn decide(&self, _context: ApprovalContext<'_>) -> PolicyDecision {
        PolicyDecision::Allow
    }
}

fn call(name: &str, input: Value) -> ToolCall {
    ToolCall {
        id: format!("call-{name}"),
        name: name.into(),
        input,
    }
}

fn output(result: ToolOutcome) -> Value {
    match result {
        ToolOutcome::Complete(value) => value,
        other => panic!("expected completed tool, got {other:?}"),
    }
}

#[test]
fn memory_tools_keep_legacy_names_action_schemas_and_results() {
    let directory = tempdir().unwrap();
    let backend = MemoryToolBackend::with_clock(directory.path(), || 1234);
    let mut router = ToolRouter::with_policy(backend, NoMcp, Allow);
    register_tools(&mut router).unwrap();
    for name in [TOOL_SAVE, TOOL_UPDATE, TOOL_DELETE] {
        assert!(router.requires_attempt_guard(&call(name, json!({}))));
    }
    let definitions = model_tool_definitions();
    assert_eq!(definitions.len(), 4);
    assert_eq!(
        definitions
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<Vec<_>>(),
        vec![TOOL_LOOKUP, TOOL_SAVE, TOOL_UPDATE, TOOL_DELETE]
    );
    assert_eq!(router.definitions().count(), 4);
    assert!(router
        .definitions()
        .all(|tool| tool.action == "linden_memory"));

    let saved = output(
        router
            .execute(
                &call(
                    TOOL_SAVE,
                    json!({"title":"Answer style","text":"Keep it brief."}),
                ),
                None,
                &NeverCancel,
            )
            .unwrap(),
    );
    let id = saved
        .pointer("/metadata/id")
        .and_then(Value::as_str)
        .unwrap()
        .to_string();
    let index = output(
        router
            .execute(&call(TOOL_LOOKUP, json!({})), None, &NeverCancel)
            .unwrap(),
    );
    assert_eq!(index["items"][0]["title"], "Answer style");
    assert!(index["items"][0].get("text").is_none());
    let found = output(
        router
            .execute(
                &call(TOOL_LOOKUP, json!({"query":"brief"})),
                None,
                &NeverCancel,
            )
            .unwrap(),
    );
    assert_eq!(found["items"][0]["text"], "Keep it brief.");
    assert_eq!(
        saved["content"],
        format!("Saved memory [{}] Answer style: Keep it brief.", &id[..8])
    );
    let updated = output(
        router
            .execute(
                &call(
                    TOOL_UPDATE,
                    json!({"id": &id[..8], "text":"Start with the result."}),
                ),
                None,
                &NeverCancel,
            )
            .unwrap(),
    );
    assert_eq!(updated["metadata"]["id"], id);
    assert_eq!(
        updated["content"],
        format!(
            "Updated memory [{}] Answer style: Start with the result.",
            &id[..8]
        )
    );
    let deleted = output(
        router
            .execute(
                &call(TOOL_DELETE, json!({"id": &id[..8]})),
                None,
                &NeverCancel,
            )
            .unwrap(),
    );
    assert_eq!(
        deleted["content"],
        format!("Deleted memory [{}].", &id[..8])
    );
    assert!(MemoryStore::new(directory.path())
        .list()
        .unwrap()
        .data
        .is_empty());
}

#[test]
fn memory_write_waits_for_permission_and_rejects_unknown_fields() {
    let directory = tempdir().unwrap();
    let backend = MemoryToolBackend::with_clock(directory.path(), || 1234);
    let mut router = ToolRouter::with_policy(backend, NoMcp, AskEveryTime);
    register_tools(&mut router).unwrap();
    let save = call(TOOL_SAVE, json!({"title":"Language","text":"Use Chinese."}));
    let pending = router.execute(&save, None, &NeverCancel).unwrap();
    let ToolOutcome::Pause { kind, payload } = pending else {
        panic!("approval expected")
    };
    assert_eq!(kind, RequestKind::Permission);
    assert_eq!(payload["action"], "linden_memory");
    assert!(MemoryStore::new(directory.path())
        .list()
        .unwrap()
        .data
        .is_empty());
    let answer = ResolvedRequest {
        kind,
        response: json!({"decision":"once"}),
        request_payload: payload,
    };
    output(router.execute(&save, Some(&answer), &NeverCancel).unwrap());
    assert_eq!(
        MemoryStore::new(directory.path())
            .list()
            .unwrap()
            .data
            .len(),
        1
    );
    assert!(
        matches!(router.execute(&call(TOOL_SAVE, json!({"title":"Bad","text":"x","extra":true})), Some(&answer), &NeverCancel).unwrap(), ToolOutcome::Failed(code) if code == "invalid_tool_input")
    );
    assert_eq!(
        MemoryStore::new(directory.path())
            .list()
            .unwrap()
            .data
            .len(),
        1
    );
    assert!(matches!(
        router.execute(
            &call(TOOL_SAVE, json!({"title": "x".repeat(41), "text": "valid"})),
            Some(&answer),
            &NeverCancel,
        ).unwrap(),
        ToolOutcome::Failed(message) if message == "Memory title must be 1 to 40 characters."
    ));
}
