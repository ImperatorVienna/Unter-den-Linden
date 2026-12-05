//! Bounded JavaScript execution with an explicit, deny-by-default tool bridge.
//! QuickJS receives no filesystem, process, or network host APIs from this crate.

use rquickjs::{Context, Function, Runtime, Value as JsValue};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

const MAX_SCRIPT_BYTES: usize = 64 * 1024;
const MAX_TOOL_ARGUMENT_BYTES: usize = 128 * 1024;
const MAX_RESULT_BYTES: usize = 1024 * 1024;
const MAX_JS_MEMORY_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HostError {
    Denied,
    Failed,
    Cancelled,
}

/// The host must route each call through its normal approval and capability
/// boundary. An allowed name alone does not grant access to local resources.
pub trait ToolHost: Send + Sync {
    fn call(&self, service: &str, tool: &str, input: Value) -> Result<Value, HostError>;
}

pub struct DenyAll;
impl ToolHost for DenyAll {
    fn call(&self, _service: &str, _tool: &str, _input: Value) -> Result<Value, HostError> {
        Err(HostError::Denied)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CodeError {
    InvalidConfiguration,
    Disabled,
    ScriptTooLarge,
    InputTooLarge,
    RuntimeUnavailable,
    ScriptFailed,
    TimedOut,
    Cancelled,
    OutputTooLarge,
    NonJsonResult,
}

impl fmt::Display for CodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfiguration => f.write_str("invalid code mode tool declaration"),
            Self::Disabled => f.write_str("code mode is disabled"),
            Self::ScriptTooLarge => f.write_str("code mode script is too large"),
            Self::InputTooLarge => f.write_str("code mode input is too large"),
            Self::RuntimeUnavailable => f.write_str("JavaScript runtime unavailable"),
            Self::ScriptFailed => f.write_str("code mode script failed"),
            Self::TimedOut => f.write_str("code mode execution timed out"),
            Self::Cancelled => f.write_str("code mode execution cancelled"),
            Self::OutputTooLarge => f.write_str("code mode output is too large"),
            Self::NonJsonResult => f.write_str("code mode result is not JSON"),
        }
    }
}
impl std::error::Error for CodeError {}

/// A fresh JavaScript runtime is created for every execution. Each declared
/// name is checked again in Rust for every call, including direct attempts to
/// invoke the private host bridge. No tool is available by default.
pub struct CodeMode {
    allowed_tools: BTreeMap<String, BTreeSet<String>>,
    timeout: Duration,
    enabled: Arc<AtomicBool>,
}

impl CodeMode {
    pub fn new(
        allowed_tools: impl IntoIterator<Item = (String, Vec<String>)>,
        timeout: Duration,
    ) -> Result<Self, CodeError> {
        if timeout.is_zero() || timeout > Duration::from_secs(300) {
            return Err(CodeError::InvalidConfiguration);
        }
        let mut allowed = BTreeMap::new();
        for (service, tools) in allowed_tools {
            if !valid_name(&service) || tools.is_empty() || allowed.contains_key(&service) {
                return Err(CodeError::InvalidConfiguration);
            }
            let mut names = BTreeSet::new();
            for tool in tools {
                if !valid_name(&tool) || !names.insert(tool) {
                    return Err(CodeError::InvalidConfiguration);
                }
            }
            allowed.insert(service, names);
        }
        Ok(Self {
            allowed_tools: allowed,
            timeout,
            enabled: Arc::new(AtomicBool::new(true)),
        })
    }

    pub fn deny_all(timeout: Duration) -> Result<Self, CodeError> {
        Self::new([], timeout)
    }

    /// Applies to new calls immediately and interrupts active JS execution.
    /// A tool call already inside a host callback may have completed its side effect.
    pub fn set_enabled(&self, enabled: bool) {
        self.enabled.store(enabled, Ordering::Release);
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }

    /// Evaluate an async function body. `await tools.service.tool({...})` is
    /// supported, but the host callback itself is synchronous. It must check
    /// its own cancellation and enforce approval before side effects.
    pub fn execute(
        &self,
        script: &str,
        input: &Value,
        host: Arc<dyn ToolHost>,
        cancel: Arc<AtomicBool>,
    ) -> Result<Value, CodeError> {
        if !self.is_enabled() {
            return Err(CodeError::Disabled);
        }
        if script.len() > MAX_SCRIPT_BYTES {
            return Err(CodeError::ScriptTooLarge);
        }
        let input_json = serde_json::to_vec(input).map_err(|_| CodeError::NonJsonResult)?;
        if input_json.len() > MAX_RESULT_BYTES {
            return Err(CodeError::InputTooLarge);
        }
        if cancel.load(Ordering::Acquire) {
            return Err(CodeError::Cancelled);
        }
        let deadline = Instant::now() + self.timeout;
        let runtime = Runtime::new().map_err(|_| CodeError::RuntimeUnavailable)?;
        runtime.set_memory_limit(MAX_JS_MEMORY_BYTES);
        runtime.set_max_stack_size(512 * 1024);
        let interrupt_cancel = Arc::clone(&cancel);
        let interrupt_enabled = Arc::clone(&self.enabled);
        runtime.set_interrupt_handler(Some(Box::new(move || {
            interrupt_cancel.load(Ordering::Acquire)
                || !interrupt_enabled.load(Ordering::Acquire)
                || Instant::now() >= deadline
        })));
        let context = Context::full(&runtime).map_err(|_| CodeError::RuntimeUnavailable)?;
        context.with(|ctx| {
            let allowed = Arc::new(self.allowed_tools.clone());
            let callable = Arc::clone(&allowed);
            let host_cancel = Arc::clone(&cancel);
            let host_enabled = Arc::clone(&self.enabled);
            let callback = Function::new(
                ctx.clone(),
                move |service: String, tool: String, arguments: String| -> String {
                    let failure = |code| serde_json::json!({"ok":false,"error":code}).to_string();
                    if !host_enabled.load(Ordering::Acquire) {
                        return failure("disabled");
                    }
                    if host_cancel.load(Ordering::Acquire) || Instant::now() >= deadline {
                        return failure("cancelled");
                    }
                    if arguments.len() > MAX_TOOL_ARGUMENT_BYTES {
                        return failure("invalid_input");
                    }
                    if !callable.get(&service).is_some_and(|names| names.contains(&tool)) {
                        return failure("denied");
                    }
                    let Ok(input) = serde_json::from_str::<Value>(&arguments) else {
                        return failure("invalid_input");
                    };
                    if !input.is_object() {
                        return failure("invalid_input");
                    }
                    let outcome = host.call(&service, &tool, input);
                    if !host_enabled.load(Ordering::Acquire) {
                        return failure("disabled");
                    }
                    if host_cancel.load(Ordering::Acquire) || Instant::now() >= deadline {
                        return failure("cancelled");
                    }
                    match outcome {
                        Ok(value) => {
                            let reply = serde_json::json!({"ok":true,"value":value}).to_string();
                            if reply.len() > MAX_RESULT_BYTES {
                                failure("output_too_large")
                            } else {
                                reply
                            }
                        }
                        Err(HostError::Denied) => failure("denied"),
                        Err(HostError::Failed) => failure("failed"),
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
            let allowed_json = serde_json::to_vec(&*allowed)
                .map_err(|_| CodeError::InvalidConfiguration)?;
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
                .map_err(|_| failure_kind(&cancel, &self.enabled, deadline))?;
            let output = ctx
                .json_stringify(result)
                .map_err(|_| CodeError::NonJsonResult)?
                .ok_or(CodeError::NonJsonResult)?;
            let output = output.to_string().map_err(|_| CodeError::NonJsonResult)?;
            if output.len() > MAX_RESULT_BYTES {
                return Err(CodeError::OutputTooLarge);
            }
            if !self.is_enabled() {
                return Err(CodeError::Disabled);
            }
            serde_json::from_str(&output).map_err(|_| CodeError::NonJsonResult)
        })
    }
}

fn failure_kind(cancel: &AtomicBool, enabled: &AtomicBool, deadline: Instant) -> CodeError {
    if cancel.load(Ordering::Acquire) {
        CodeError::Cancelled
    } else if !enabled.load(Ordering::Acquire) {
        CodeError::Disabled
    } else if Instant::now() >= deadline {
        CodeError::TimedOut
    } else {
        CodeError::ScriptFailed
    }
}

fn valid_name(name: &str) -> bool {
    !name.is_empty() && name.len() <= 128 && !name.chars().any(char::is_control)
}

const BOOTSTRAP: &str = r#"
const tools = Object.create(null);
for (const [service, names] of Object.entries(__lindenAllowedTools)) {
    const group = Object.create(null);
    for (const tool of names) {
        group[tool] = async (args = {}) => {
            const response = JSON.parse(__lindenHostCall(service, tool, JSON.stringify(args)));
            if (!response.ok) throw new Error(response.error);
            return response.value;
        };
    }
    tools[service] = Object.freeze(group);
}
Object.freeze(tools);
"#;
