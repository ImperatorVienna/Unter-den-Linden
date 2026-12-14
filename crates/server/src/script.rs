//! The Engineering mode's script tool (`docs/code-mode-design.zh-CN.md`): a
//! JavaScript function body that calls shell, read, grep and glob through the
//! same tool router as direct calls, and hands only its small return value to
//! the model. The user approves the whole script once (its code and timeout);
//! what its calls would ask is covered by that approval, while rules that
//! deny still deny. Each call is kept as a step for display, never sent to
//! the model.

use linden_code_mode::{CodeError, CodeMode, HostError, ToolHost};
use linden_protocol::ToolDefinition;
use linden_tool_api::{
    Cancellation, RequestKind, ResolvedRequest, ToolCall, ToolExecutor, ToolFailure, ToolOutcome,
};
use serde_json::{json, Value};
use std::{
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

pub(crate) const TOOL: &str = "script";
/// The tools a script may call, by their direct names.
pub(crate) const SCRIPT_TOOLS: [&str; 4] = ["shell", "read", "grep", "glob"];
/// The script's own result, the only part the model sees.
const RESULT_BYTES: usize = 16 * 1024;
const MAX_TIMEOUT_MS: u64 = 300_000;
/// Steps kept for display; later calls only count.
const MAX_STEPS: usize = 200;
/// Kept from the start and from the end of each step's output, for display.
const STEP_EXCERPT_BYTES: usize = 2 * 1024;
/// Approval rounds one call may need (an outside folder, then the file).
const MAX_APPROVAL_ROUNDS: usize = 4;

pub(crate) fn definition() -> ToolDefinition {
    ToolDefinition {
        name: TOOL.into(),
        description: "Run a JavaScript async function body when you need only a summary of command output (builds, tests, logs). Call await tools.shell, tools.read, tools.grep or tools.glob with the direct tools' arguments; shell output is kept up to 4 MiB and cannot run in the background. Return a small JSON value, at most 16 KiB: it is all you see. The user approves the script once. timeout is in milliseconds, at most 300000.".into(),
        input_schema: json!({
            "type":"object",
            "properties":{
                "code":{"type":"string"},
                "timeout":{"type":"integer","minimum":1,"maximum":MAX_TIMEOUT_MS}
            },
            "required":["code","timeout"],
            "additionalProperties":false
        }),
    }
}

/// Reports a finished step while the script runs.
pub(crate) type StepObserver = dyn Fn(&str, &Value) + Send + Sync;

pub(crate) struct ScriptTool {
    tools: Arc<Mutex<Box<dyn ToolExecutor + Send>>>,
    names: Vec<String>,
    observer: Arc<StepObserver>,
}

impl ScriptTool {
    /// `tools` holds this turn's script tools (`SCRIPT_TOOLS`, built for a
    /// script); `names` are the ones it has.
    pub(crate) fn new(
        tools: Box<dyn ToolExecutor + Send>,
        names: Vec<String>,
        observer: Arc<StepObserver>,
    ) -> Self {
        Self {
            tools: Arc::new(Mutex::new(tools)),
            names,
            observer,
        }
    }
}

/// The approval card: the exact code and timeout. It can only be given once,
/// since another script would be different code.
fn approval_payload(code: &str, timeout: u64) -> Value {
    json!({
        "action": TOOL,
        "tool": TOOL,
        "resources": [format!("local:{TOOL}")],
        "scriptCode": code,
        "scriptTimeoutMs": timeout,
        "onceOnly": true,
    })
}

impl ToolExecutor for ScriptTool {
    // A script may run commands with side effects; an interrupted one is
    // never run again by itself.
    fn requires_attempt_guard(&self, _call: &ToolCall) -> bool {
        true
    }

    fn execute(
        &mut self,
        call: &ToolCall,
        response: Option<&ResolvedRequest>,
        cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        if call.name != TOOL {
            return Ok(ToolOutcome::Failed("tool_not_registered".into()));
        }
        let (Some(code), Some(timeout)) = (
            call.input.get("code").and_then(Value::as_str),
            call.input
                .get("timeout")
                .and_then(Value::as_u64)
                .filter(|timeout| (1..=MAX_TIMEOUT_MS).contains(timeout)),
        ) else {
            return Ok(ToolOutcome::Failed("invalid_tool_input".into()));
        };
        let payload = approval_payload(code, timeout);
        let Some(answer) = response else {
            return Ok(ToolOutcome::Pause {
                kind: RequestKind::Permission,
                payload,
            });
        };
        if answer.kind != RequestKind::Permission || answer.request_payload != payload {
            return Ok(ToolOutcome::Failed("stale_script_approval".into()));
        }
        if answer.response.get("decision").and_then(Value::as_str) != Some("once") {
            return Ok(ToolOutcome::Failed("approval_denied".into()));
        }
        let mode = match CodeMode::new(
            self.names.iter().cloned(),
            Duration::from_millis(timeout),
            RESULT_BYTES,
        ) {
            Ok(mode) => mode,
            Err(error) => return Ok(ToolOutcome::Failed(error.to_string())),
        };
        let flag = Arc::new(AtomicBool::new(cancel.is_cancelled()));
        let host = Arc::new(ScriptHost {
            tools: Arc::clone(&self.tools),
            observer: Arc::clone(&self.observer),
            call_id: call.id.clone(),
            cancel: Arc::clone(&flag),
            calls: AtomicUsize::new(0),
            steps: Mutex::new(Vec::new()),
        });
        // The script runs on its own thread so this one can pass a stop on
        // to it; the tools it calls see the same async runtime.
        let runtime = tokio::runtime::Handle::try_current().ok();
        let outcome = std::thread::scope(|scope| {
            let running = scope.spawn(|| {
                let _entered = runtime.as_ref().map(tokio::runtime::Handle::enter);
                mode.execute(
                    code,
                    &json!({}),
                    Arc::clone(&host) as Arc<dyn ToolHost>,
                    Arc::clone(&flag),
                )
            });
            while !running.is_finished() {
                if cancel.is_cancelled() {
                    flag.store(true, Ordering::Release);
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            running.join()
        });
        let detail = json!({
            "steps": host.steps.lock().map(|steps| steps.clone()).unwrap_or_default(),
            "calls": host.calls.load(Ordering::Acquire),
        });
        match outcome {
            Ok(Ok(result)) => Ok(ToolOutcome::Detailed {
                result,
                detail,
                is_error: false,
            }),
            Ok(Err(CodeError::Cancelled)) => Err(ToolFailure::Cancelled),
            Ok(Err(error)) => Ok(ToolOutcome::Detailed {
                result: json!({"error": error.to_string()}),
                detail,
                is_error: true,
            }),
            Err(_) => Ok(ToolOutcome::Detailed {
                result: json!({"error": "script failed"}),
                detail,
                is_error: true,
            }),
        }
    }
}

struct ScriptHost {
    tools: Arc<Mutex<Box<dyn ToolExecutor + Send>>>,
    observer: Arc<StepObserver>,
    call_id: String,
    cancel: Arc<AtomicBool>,
    calls: AtomicUsize,
    steps: Mutex<Vec<Value>>,
}

struct FlagCancel(Arc<AtomicBool>);
impl Cancellation for FlagCancel {
    fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

impl ToolHost for ScriptHost {
    fn call(&self, tool: &str, input: Value) -> Result<Value, HostError> {
        let number = self.calls.fetch_add(1, Ordering::AcqRel) + 1;
        if tool == "shell" && input.get("background").and_then(Value::as_bool) == Some(true) {
            return Err(HostError::Failed(
                "background commands are not available in a script".into(),
            ));
        }
        let call = ToolCall {
            id: format!("{}:{number}", self.call_id),
            name: tool.to_owned(),
            input,
        };
        let started = Instant::now();
        let cancel = FlagCancel(Arc::clone(&self.cancel));
        let outcome = {
            let Ok(mut tools) = self.tools.lock() else {
                return Err(HostError::Failed("tool_failed".into()));
            };
            // The script's approval answers what the call asks, once per
            // round, as the user would for the direct call.
            let mut outcome = tools.execute(&call, None, &cancel);
            for _ in 0..MAX_APPROVAL_ROUNDS {
                let Ok(ToolOutcome::Pause {
                    kind: RequestKind::Permission,
                    payload,
                }) = outcome
                else {
                    break;
                };
                let answer = ResolvedRequest {
                    kind: RequestKind::Permission,
                    response: json!({"decision":"once"}),
                    request_payload: payload,
                };
                outcome = tools.execute(&call, Some(&answer), &cancel);
            }
            outcome
        };
        let elapsed = started.elapsed().as_millis() as u64;
        let (reply, step) = match outcome {
            Ok(ToolOutcome::Complete(value) | ToolOutcome::Detailed { result: value, .. }) => {
                let step = step_record(&call, elapsed, Some(&value), None);
                (Ok(value), step)
            }
            Ok(ToolOutcome::Failed(error)) => {
                let step = step_record(&call, elapsed, None, Some(&error));
                (Err(HostError::Failed(error)), step)
            }
            // Anything else (a question) cannot be answered inside a script.
            Ok(ToolOutcome::Pause { .. }) => {
                let reason = format!(
                    "call {number} ({tool}) needs the user and did not run; call it directly"
                );
                let step = step_record(&call, elapsed, None, Some("needs the user"));
                (Err(HostError::Stop(reason)), step)
            }
            Err(ToolFailure::Cancelled) => {
                let step = step_record(&call, elapsed, None, Some("cancelled"));
                (Err(HostError::Cancelled), step)
            }
            Err(ToolFailure::Failed(error)) => {
                let step = step_record(&call, elapsed, None, Some(&error));
                (Err(HostError::Failed(error)), step)
            }
        };
        (self.observer)(&self.call_id, &step);
        if let Ok(mut steps) = self.steps.lock() {
            if steps.len() < MAX_STEPS {
                steps.push(step);
            }
        }
        reply
    }
}

/// What the script card shows for one call: the tool, what it was asked,
/// its exit code for a command, and the start and end of its output.
fn step_record(call: &ToolCall, ms: u64, result: Option<&Value>, error: Option<&str>) -> Value {
    let mut step = json!({"tool": call.name, "input": call.input, "ms": ms});
    if let Some(error) = error {
        step["error"] = json!(excerpt(error));
    }
    if let Some(result) = result {
        if call.name == "shell" {
            step["exit"] = result.get("exit").cloned().unwrap_or(Value::Null);
            if result.get("timeout").and_then(Value::as_bool) == Some(true) {
                step["timeout"] = json!(true);
            }
            let output = result.get("output").and_then(Value::as_str).unwrap_or("");
            step["output"] = json!(excerpt(output));
            step["bytes"] = json!(output.len());
        } else {
            let text = result
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| result.to_string());
            step["output"] = json!(excerpt(&text));
            step["bytes"] = json!(text.len());
        }
    }
    step
}

fn excerpt(text: &str) -> String {
    if text.len() <= STEP_EXCERPT_BYTES * 2 {
        return text.to_owned();
    }
    let mut head = STEP_EXCERPT_BYTES;
    while !text.is_char_boundary(head) {
        head -= 1;
    }
    let mut tail = text.len() - STEP_EXCERPT_BYTES;
    while !text.is_char_boundary(tail) {
        tail += 1;
    }
    format!(
        "{}\n[... {} bytes omitted ...]\n{}",
        &text[..head],
        tail - head,
        &text[tail..]
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn excerpts_keep_both_ends_on_character_boundaries() {
        let text = "é".repeat(STEP_EXCERPT_BYTES * 2);
        let short = excerpt(&text);
        assert!(short.len() < text.len());
        assert!(!short.contains('\u{FFFD}'));
        assert!(short.starts_with('é') && short.ends_with('é'));
        assert_eq!(excerpt("short"), "short");
    }
}
