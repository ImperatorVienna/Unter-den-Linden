use linden_code_mode::{CodeError, CodeMode, DenyAll, HostError, ToolHost};
use serde_json::{json, Value};
use std::{
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

fn cancel() -> Arc<AtomicBool> {
    Arc::new(AtomicBool::new(false))
}

struct ArithmeticHost {
    calls: AtomicUsize,
}

impl ToolHost for ArithmeticHost {
    fn call(&self, tool: &str, input: Value) -> Result<Value, HostError> {
        assert_eq!(tool, "add");
        self.calls.fetch_add(1, Ordering::SeqCst);
        let failed = || HostError::Failed("not a number".into());
        let a = input["a"].as_i64().ok_or_else(failed)?;
        let b = input["b"].as_i64().ok_or_else(failed)?;
        Ok(json!({"sum":a+b}))
    }
}

#[test]
fn pure_code_has_input_but_no_ambient_io() {
    let mode = CodeMode::deny_all(Duration::from_secs(1)).unwrap();
    let result = mode.execute(
        "return {sum: input.a + input.b, fetch: typeof fetch, process: typeof process, require: typeof require, std: typeof std, os: typeof os};",
        &json!({"a":2,"b":3}),
        Arc::new(DenyAll),
        cancel(),
    );
    assert_eq!(
        result.unwrap(),
        json!({"sum":5,"fetch":"undefined","process":"undefined","require":"undefined","std":"undefined","os":"undefined"})
    );
}

#[test]
fn declared_tool_can_be_awaited_once_via_host() {
    let mode = CodeMode::new(["add".into()], Duration::from_secs(1), 1024).unwrap();
    let host = Arc::new(ArithmeticHost {
        calls: AtomicUsize::new(0),
    });
    let result = mode.execute(
        "return await tools.add({a: input.a, b: input.b});",
        &json!({"a":8,"b":9}),
        host.clone(),
        cancel(),
    );
    assert_eq!(result.unwrap(), json!({"sum":17}));
    assert_eq!(host.calls.load(Ordering::SeqCst), 1);
}

#[test]
fn undeclared_tool_and_direct_host_bridge_cannot_escape_allowlist() {
    let mode = CodeMode::new(["add".into()], Duration::from_secs(1), 1024).unwrap();
    let host = Arc::new(ArithmeticHost {
        calls: AtomicUsize::new(0),
    });
    let result = mode.execute(
        "return {missing: typeof tools.read, direct: JSON.parse(__lindenHostCall('read', '{}')).error};",
        &json!({}),
        host.clone(),
        cancel(),
    );
    assert_eq!(
        result.unwrap(),
        json!({"missing":"undefined","direct":"denied"})
    );
    assert_eq!(host.calls.load(Ordering::SeqCst), 0);
}

#[test]
fn default_host_denies_even_declared_tools() {
    let mode = CodeMode::new(["add".into()], Duration::from_secs(1), 1024).unwrap();
    assert_eq!(
        mode.execute(
            "return await tools.add({a:1,b:2});",
            &json!({}),
            Arc::new(DenyAll),
            cancel(),
        ),
        Err(CodeError::ScriptFailed("denied".into()))
    );
}

#[test]
fn infinite_loop_times_out_and_precancelled_run_does_not_start() {
    let mode = CodeMode::deny_all(Duration::from_millis(20)).unwrap();
    assert_eq!(
        mode.execute("while (true) {}", &json!({}), Arc::new(DenyAll), cancel()),
        Err(CodeError::TimedOut)
    );
    let stopped = Arc::new(AtomicBool::new(true));
    assert_eq!(
        mode.execute("return 1;", &json!({}), Arc::new(DenyAll), stopped),
        Err(CodeError::Cancelled)
    );
}

#[test]
fn invalid_names_and_non_json_results_fail_closed() {
    assert!(matches!(
        CodeMode::new(["bad\nname".into()], Duration::from_secs(1), 1024),
        Err(CodeError::InvalidConfiguration)
    ));
    let mode = CodeMode::deny_all(Duration::from_secs(1)).unwrap();
    assert_eq!(
        mode.execute("return undefined;", &json!({}), Arc::new(DenyAll), cancel()),
        Err(CodeError::NonJsonResult)
    );
}

#[test]
fn oversized_input_is_rejected_before_js_execution() {
    let mode = CodeMode::deny_all(Duration::from_secs(1)).unwrap();
    let large = json!({"text":"x".repeat(1024 * 1024)});
    assert_eq!(
        mode.execute("return 1;", &large, Arc::new(DenyAll), cancel()),
        Err(CodeError::InputTooLarge)
    );
}

#[test]
fn module_import_has_no_filesystem_loader() {
    let mode = CodeMode::deny_all(Duration::from_secs(1)).unwrap();
    assert!(matches!(
        mode.execute(
            "await import('file:///etc/passwd'); return 1;",
            &json!({}),
            Arc::new(DenyAll),
            cancel()
        ),
        Err(CodeError::ScriptFailed(_))
    ));
}

struct CancelledHost;
impl ToolHost for CancelledHost {
    fn call(&self, _tool: &str, _input: Value) -> Result<Value, HostError> {
        Err(HostError::Cancelled)
    }
}

#[test]
fn host_cancellation_is_reported_as_cancelled() {
    let mode = CodeMode::new(["add".into()], Duration::from_secs(1), 1024).unwrap();
    assert_eq!(
        mode.execute(
            "return await tools.add({a:1,b:2});",
            &json!({}),
            Arc::new(CancelledHost),
            cancel(),
        ),
        Err(CodeError::Cancelled)
    );
}

struct StoppingHost {
    calls: AtomicUsize,
}
impl ToolHost for StoppingHost {
    fn call(&self, _tool: &str, _input: Value) -> Result<Value, HostError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err(HostError::Stop("needs approval".into()))
    }
}

#[test]
fn a_stopping_call_ends_the_script_even_when_it_catches_the_error() {
    let mode = CodeMode::new(["add".into()], Duration::from_secs(1), 1024).unwrap();
    let host = Arc::new(StoppingHost {
        calls: AtomicUsize::new(0),
    });
    assert_eq!(
        mode.execute(
            "try { await tools.add({}); } catch (e) {} try { await tools.add({}); } catch (e) {} return 1;",
            &json!({}),
            host.clone(),
            cancel(),
        ),
        Err(CodeError::Stopped("needs approval".into()))
    );
    assert_eq!(host.calls.load(Ordering::SeqCst), 1);
}

#[test]
fn tool_failures_and_thrown_errors_reach_the_script_and_the_caller() {
    let mode = CodeMode::new(["add".into()], Duration::from_secs(1), 1024).unwrap();
    let host = Arc::new(ArithmeticHost {
        calls: AtomicUsize::new(0),
    });
    assert_eq!(
        mode.execute(
            "try { await tools.add({a: 'x'}); } catch (e) { return e.message; }",
            &json!({}),
            host,
            cancel(),
        ),
        Ok(json!("not a number"))
    );
    assert_eq!(
        mode.execute(
            "throw new Error('no tests found');",
            &json!({}),
            Arc::new(DenyAll),
            cancel()
        ),
        Err(CodeError::ScriptFailed("no tests found".into()))
    );
}

#[test]
fn an_oversized_result_reports_its_size_and_the_limit() {
    let mode = CodeMode::new([], Duration::from_secs(1), 16).unwrap();
    assert_eq!(
        mode.execute(
            "return 'x'.repeat(20);",
            &json!({}),
            Arc::new(DenyAll),
            cancel()
        ),
        Err(CodeError::OutputTooLarge {
            actual: 22,
            limit: 16
        })
    );
}

#[test]
fn cancelling_interrupts_active_js_execution() {
    let mode = Arc::new(CodeMode::deny_all(Duration::from_secs(2)).unwrap());
    let flag = cancel();
    let running = (Arc::clone(&mode), Arc::clone(&flag));
    let thread = std::thread::spawn(move || {
        running
            .0
            .execute("while (true) {}", &json!({}), Arc::new(DenyAll), running.1)
    });
    std::thread::sleep(Duration::from_millis(20));
    flag.store(true, Ordering::Release);
    assert_eq!(thread.join().unwrap(), Err(CodeError::Cancelled));
}
