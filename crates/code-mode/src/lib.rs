//! Bounded JavaScript execution with an explicit, deny-by-default tool bridge.
//! QuickJS receives no filesystem, process, or network host APIs from this crate.

use rquickjs::{Context, Ctx, Function, Runtime, Value as JsValue};
use serde_json::Value;
use std::{
    collections::BTreeSet,
    fmt,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

const MAX_SCRIPT_BYTES: usize = 64 * 1024;
const MAX_INPUT_BYTES: usize = 1024 * 1024;
const MAX_TOOL_ARGUMENT_BYTES: usize = 128 * 1024;
/// A tool result handed into the script. It never reaches the model, so it
/// may be larger than the script's own result (shell output up to 4 MiB,
/// escaped as JSON).
const MAX_HOST_REPLY_BYTES: usize = 12 * 1024 * 1024;
/// The largest result limit a host may configure.
pub const MAX_RESULT_BYTES: usize = 1024 * 1024;
const MAX_JS_MEMORY_BYTES: usize = 64 * 1024 * 1024;
const MAX_ERROR_MESSAGE_BYTES: usize = 2 * 1024;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HostError {
    /// The call failed; the script sees an Error with this message and may
    /// handle it.
    Failed(String),
    /// The call was not run and the whole script ends, for example because
    /// it needs the user's approval. The message says why.
    Stop(String),
    Cancelled,
}

/// The host must route each call through its normal approval and capability
/// boundary. An allowed name alone does not grant access to local resources.
pub trait ToolHost: Send + Sync {
    fn call(&self, tool: &str, input: Value) -> Result<Value, HostError>;
}

pub struct DenyAll;
impl ToolHost for DenyAll {
    fn call(&self, _tool: &str, _input: Value) -> Result<Value, HostError> {
        Err(HostError::Failed("denied".into()))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CodeError {
    InvalidConfiguration,
    ScriptTooLarge,
    InputTooLarge,
    RuntimeUnavailable,
    /// The script threw; the message is the thrown error's message.
    ScriptFailed(String),
    /// A tool call ended the script (`HostError::Stop`).
    Stopped(String),
    TimedOut,
    Cancelled,
    OutputTooLarge {
        actual: usize,
        limit: usize,
    },
    NonJsonResult,
}

impl fmt::Display for CodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfiguration => f.write_str("invalid code mode tool declaration"),
            Self::ScriptTooLarge => f.write_str("script is too large"),
            Self::InputTooLarge => f.write_str("script input is too large"),
            Self::RuntimeUnavailable => f.write_str("JavaScript runtime unavailable"),
            Self::ScriptFailed(message) if message.is_empty() => f.write_str("script failed"),
            Self::ScriptFailed(message) => write!(f, "script failed: {message}"),
            Self::Stopped(message) => write!(f, "script stopped: {message}"),
            Self::TimedOut => f.write_str("script timed out"),
            Self::Cancelled => f.write_str("script cancelled"),
            Self::OutputTooLarge { actual, limit } => write!(
                f,
                "script result is {actual} bytes, over the {limit}-byte limit; return less"
            ),
            Self::NonJsonResult => f.write_str("script result is not JSON"),
        }
    }
}
impl std::error::Error for CodeError {}

/// A fresh JavaScript runtime is created for every execution. Each declared
/// name is checked again in Rust for every call, including direct attempts to
/// invoke the private host bridge. No tool is available by default.
pub struct CodeMode {
    allowed_tools: BTreeSet<String>,
    timeout: Duration,
    max_result_bytes: usize,
}

impl CodeMode {
    /// `tools` become `tools.<name>(args)` in the script.
    pub fn new(
        tools: impl IntoIterator<Item = String>,
        timeout: Duration,
        max_result_bytes: usize,
    ) -> Result<Self, CodeError> {
        if timeout.is_zero()
            || timeout > Duration::from_secs(300)
            || max_result_bytes == 0
            || max_result_bytes > MAX_RESULT_BYTES
        {
            return Err(CodeError::InvalidConfiguration);
        }
        let mut allowed = BTreeSet::new();
        for tool in tools {
            if !valid_name(&tool) || !allowed.insert(tool) {
                return Err(CodeError::InvalidConfiguration);
            }
        }
        Ok(Self {
            allowed_tools: allowed,
            timeout,
            max_result_bytes,
        })
    }

    pub fn deny_all(timeout: Duration) -> Result<Self, CodeError> {
        Self::new([], timeout, MAX_RESULT_BYTES)
    }

    /// Evaluate an async function body. `await tools.<name>({...})` is
    /// supported, but the host callback itself is synchronous. It must check
    /// its own cancellation and enforce approval before side effects.
    pub fn execute(
        &self,
        script: &str,
        input: &Value,
        host: Arc<dyn ToolHost>,
        cancel: Arc<AtomicBool>,
    ) -> Result<Value, CodeError> {
        if script.len() > MAX_SCRIPT_BYTES {
            return Err(CodeError::ScriptTooLarge);
        }
        let input_json = serde_json::to_vec(input).map_err(|_| CodeError::NonJsonResult)?;
        if input_json.len() > MAX_INPUT_BYTES {
            return Err(CodeError::InputTooLarge);
        }
        if cancel.load(Ordering::Acquire) {
            return Err(CodeError::Cancelled);
        }
        let deadline = Instant::now() + self.timeout;
        let stopped: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let stop_flag = Arc::new(AtomicBool::new(false));
        let runtime = Runtime::new().map_err(|_| CodeError::RuntimeUnavailable)?;
        runtime.set_memory_limit(MAX_JS_MEMORY_BYTES);
        runtime.set_max_stack_size(512 * 1024);
        let interrupt_cancel = Arc::clone(&cancel);
        let interrupt_stop = Arc::clone(&stop_flag);
        runtime.set_interrupt_handler(Some(Box::new(move || {
            interrupt_cancel.load(Ordering::Acquire)
                || interrupt_stop.load(Ordering::Acquire)
                || Instant::now() >= deadline
        })));
        let context = Context::full(&runtime).map_err(|_| CodeError::RuntimeUnavailable)?;
        let outcome = context.with(|ctx| {
            let allowed = Arc::new(self.allowed_tools.clone());
            let callable = Arc::clone(&allowed);
            let host_cancel = Arc::clone(&cancel);
            let host_stop = Arc::clone(&stop_flag);
            let host_stopped = Arc::clone(&stopped);
            let callback = Function::new(
                ctx.clone(),
                move |tool: String, arguments: String| -> String {
                    let failure = |message: &str| {
                        serde_json::json!({"ok":false,"error":message}).to_string()
                    };
                    if host_stop.load(Ordering::Acquire) {
                        return failure("stopped");
                    }
                    if host_cancel.load(Ordering::Acquire) || Instant::now() >= deadline {
                        return failure("cancelled");
                    }
                    if arguments.len() > MAX_TOOL_ARGUMENT_BYTES {
                        return failure("tool arguments are too large");
                    }
                    if !callable.contains(&tool) {
                        return failure("denied");
                    }
                    let Ok(input) = serde_json::from_str::<Value>(&arguments) else {
                        return failure("invalid tool arguments");
                    };
                    if !input.is_object() {
                        return failure("tool arguments must be an object");
                    }
                    let outcome = host.call(&tool, input);
                    if host_cancel.load(Ordering::Acquire) || Instant::now() >= deadline {
                        return failure("cancelled");
                    }
                    match outcome {
                        Ok(value) => {
                            let reply = serde_json::json!({"ok":true,"value":value}).to_string();
                            if reply.len() > MAX_HOST_REPLY_BYTES {
                                failure("tool result is too large")
                            } else {
                                reply
                            }
                        }
                        Err(HostError::Failed(message)) => failure(&message),
                        Err(HostError::Stop(message)) => {
                            if let Ok(mut slot) = host_stopped.lock() {
                                slot.get_or_insert(message);
                            }
                            host_stop.store(true, Ordering::Release);
                            failure("stopped")
                        }
                        Err(HostError::Cancelled) => {
                            host_cancel.store(true, Ordering::Release);
                            failure("cancelled")
                        }
                    }
                },
            )
            .map_err(|_| CodeError::RuntimeUnavailable)?;
            ctx.globals()
                .set("__lindenHostCall", callback)
                .map_err(|_| CodeError::RuntimeUnavailable)?;
            let allowed_json =
                serde_json::to_vec(&*allowed).map_err(|_| CodeError::InvalidConfiguration)?;
            let allowed_js = ctx
                .json_parse(allowed_json)
                .map_err(|_| CodeError::RuntimeUnavailable)?;
            ctx.globals()
                .set("__lindenAllowedTools", allowed_js)
                .map_err(|_| CodeError::RuntimeUnavailable)?;
            let input_js = ctx
                .json_parse(input_json)
                .map_err(|_| CodeError::NonJsonResult)?;
            ctx.globals()
                .set("__lindenInput", input_js)
                .map_err(|_| CodeError::RuntimeUnavailable)?;
            ctx.eval::<(), _>(BOOTSTRAP)
                .map_err(|_| CodeError::RuntimeUnavailable)?;
            let source = format!(
                "(async function(input, tools) {{ 'use strict';\n{script}\n}})(__lindenInput, tools)"
            );
            let result = ctx
                .eval::<rquickjs::Promise<'_>, _>(source)
                .and_then(|promise| promise.finish::<JsValue<'_>>())
                .map_err(|_| thrown_message(&ctx))?;
            let output = ctx
                .json_stringify(result)
                .map_err(|_| CodeError::NonJsonResult)?
                .ok_or(CodeError::NonJsonResult)?;
            let output = output.to_string().map_err(|_| CodeError::NonJsonResult)?;
            if output.len() > self.max_result_bytes {
                return Err(CodeError::OutputTooLarge {
                    actual: output.len(),
                    limit: self.max_result_bytes,
                });
            }
            serde_json::from_str(&output).map_err(|_| CodeError::NonJsonResult)
        });
        // A stop, a cancellation or the deadline decide the outcome even if
        // the script caught the error and went on.
        if let Some(reason) = stopped.lock().ok().and_then(|mut slot| slot.take()) {
            return Err(CodeError::Stopped(reason));
        }
        if cancel.load(Ordering::Acquire) {
            return Err(CodeError::Cancelled);
        }
        match outcome {
            Err(CodeError::ScriptFailed(_)) if Instant::now() >= deadline => {
                Err(CodeError::TimedOut)
            }
            other => other,
        }
    }
}

/// The message of what the script threw, bounded. Runtime internals such as
/// stack traces are not included.
fn thrown_message(ctx: &Ctx<'_>) -> CodeError {
    let thrown = ctx.catch();
    let message = thrown
        .as_exception()
        .and_then(|exception| exception.message())
        .or_else(|| thrown.as_string().and_then(|text| text.to_string().ok()))
        .unwrap_or_default();
    let mut end = message.len().min(MAX_ERROR_MESSAGE_BYTES);
    while !message.is_char_boundary(end) {
        end -= 1;
    }
    CodeError::ScriptFailed(message[..end].to_owned())
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || character == '_')
}

const BOOTSTRAP: &str = r#"
const tools = Object.create(null);
for (const name of __lindenAllowedTools) {
    tools[name] = async (args = {}) => {
        const response = JSON.parse(__lindenHostCall(name, JSON.stringify(args)));
        if (!response.ok) throw new Error(response.error);
        return response.value;
    };
}
Object.freeze(tools);
"#;
