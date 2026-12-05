//! Background tasks of a session (`docs/background-tasks-design.zh-CN.md`):
//! durable records, the notice that wakes the session when a task ends, the
//! model tools that read and stop tasks, and the host routes. Every kind of
//! task shares them; background shell commands are the first kind.
//!
//! A task that ends by itself (completed, failed or time limit) wakes an idle
//! session, like a background subagent. A task that was stopped, or
//! interrupted by a folder revocation or an engine stop, only leaves a notice
//! for the next turn: nobody is waiting for it, and starting a model turn
//! would spend money the user did not ask for.

use super::{lock_store, new_id, now_ms, turn, ApiError, ServerState};
use axum::extract::{Path, Query, State};
use axum::Json;
use linden_desktop_tools::jobs::{validate_task_id, JobEnd, JobObserver, JobStarted, ShellJobs};
use linden_protocol::ToolDefinition;
use linden_session_store::{
    Admission, AdmitInbox, Delivery, InboxKind, NewTask, TaskEnd, TaskKind, TaskRecord, TaskState,
};
use linden_tool_api::{
    Cancellation, ResolvedRequest, ToolCall, ToolExecutor, ToolFailure, ToolOutcome,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::io;
use std::sync::Arc;
use tokio::runtime::Handle;

pub(super) const OUTPUT_TOOL: &str = "task_output";
pub(super) const STOP_TOOL: &str = "task_stop";
/// Lines of output quoted in the notice when a task ends.
const NOTICE_TAIL_LINES: usize = 20;
const NOTICE_TAIL_BYTES: usize = 4 * 1024;

pub(super) fn definitions() -> Vec<ToolDefinition> {
    vec![
        ToolDefinition {
            name: OUTPUT_TOOL.into(),
            description: "Read a background task's output, state and exit code. Without after: the last tail lines (default 50); with after: continue from the previous next.".into(),
            input_schema: json!({
                "type":"object",
                "properties":{
                    "task":{"type":"string"},
                    "after":{"type":"integer","minimum":0},
                    "tail":{"type":"integer","minimum":1,"maximum":1000}
                },
                "required":["task"],
                "additionalProperties":false
            }),
        },
        ToolDefinition {
            name: STOP_TOOL.into(),
            description: "Stop a running background task.".into(),
            input_schema: json!({
                "type":"object",
                "properties":{"task":{"type":"string"}},
                "required":["task"],
                "additionalProperties":false
            }),
        },
    ]
}

pub(super) fn record_json(record: &TaskRecord) -> Value {
    json!({
        "id": record.id,
        "kind": record.kind.as_str(),
        "label": record.label,
        "timeoutMs": record.timeout_ms,
        "state": record.state.as_str(),
        "exit": record.exit_code,
        "signal": record.signal,
        "time": {"started": record.started_at_ms, "finished": record.finished_at_ms},
    })
}

fn ended_text(record: &TaskRecord) -> String {
    match record.state {
        TaskState::Completed | TaskState::Failed => match (record.exit_code, record.signal) {
            (Some(code), _) => format!("exited with code {code}"),
            (None, Some(signal)) => format!("ended by signal {signal}"),
            (None, None) if record.state == TaskState::Completed => "completed".to_owned(),
            (None, None) => "failed".to_owned(),
        },
        TaskState::Cancelled => "was stopped".to_owned(),
        TaskState::Timeout => format!(
            "reached its time limit of {} ms and was stopped",
            record.timeout_ms
        ),
        TaskState::Interrupted => {
            "was interrupted: the work folder was revoked or the engine stopped".to_owned()
        }
        TaskState::Running => "is running".to_owned(),
    }
}

/// Records background shell commands as tasks and tells the session when one
/// ends.
struct StoreObserver {
    state: ServerState,
    jobs: ShellJobs,
    handle: Handle,
}

impl JobObserver for StoreObserver {
    fn started(&self, job: &JobStarted<'_>) -> io::Result<()> {
        let record = lock_store(&self.state)
            .map_err(|_| io::Error::other("session store unavailable"))?
            .record_task_start(NewTask {
                id: job.task,
                session_id: job.session_id,
                kind: TaskKind::Shell,
                label: job.command,
                timeout_ms: job.timeout_ms,
                now_ms: now_ms(),
            })
            .map_err(io::Error::other)?;
        self.state.publish(
            "session.task.started",
            json!({"sessionID": job.session_id, "task": record_json(&record)}),
        );
        Ok(())
    }

    fn finished(&self, task: &str, session_id: &str, end: JobEnd) {
        let end = match end {
            JobEnd::Exited { exit, signal } => TaskEnd {
                state: if exit == Some(0) {
                    TaskState::Completed
                } else {
                    TaskState::Failed
                },
                exit_code: exit,
                signal,
            },
            JobEnd::Killed => ended(TaskState::Cancelled),
            JobEnd::Timeout => ended(TaskState::Timeout),
            JobEnd::Interrupted => ended(TaskState::Interrupted),
        };
        let record = match lock_store(&self.state) {
            Ok(mut store) => store.finish_task(task, end, now_ms()),
            Err(_) => return,
        };
        let Ok(Some(record)) = record else { return };
        self.state.publish(
            "session.task.finished",
            json!({"sessionID": session_id, "task": record_json(&record)}),
        );
        let wake = record.state.ended_by_itself();
        notify(&self.state, &self.jobs, &record, wake, &self.handle);
    }
}

fn ended(state: TaskState) -> TaskEnd {
    TaskEnd {
        state,
        exit_code: None,
        signal: None,
    }
}

/// Leaves a notice for the session that the task ended; with `wake`, also
/// starts a turn once the session is idle.
fn notify(state: &ServerState, jobs: &ShellJobs, record: &TaskRecord, wake: bool, handle: &Handle) {
    let mut tail = jobs
        .output(&record.id, None, Some(NOTICE_TAIL_LINES))
        .map(|output| output.output)
        .unwrap_or_default();
    if tail.len() > NOTICE_TAIL_BYTES {
        let mut cut = tail.len() - NOTICE_TAIL_BYTES;
        while !tail.is_char_boundary(cut) {
            cut += 1;
        }
        tail = tail[cut..].to_owned();
    }
    let mut text = format!(
        "Background task {} {}.\nCommand: {}",
        record.id,
        ended_text(record),
        record.label
    );
    if tail.trim().is_empty() {
        text.push_str("\nIt printed no output.");
    } else {
        text.push_str(&format!(
            "\nLast output (read more with task_output):\n{}",
            tail.trim_end()
        ));
    }
    let id = new_id("msg_");
    let created = now_ms();
    let admitted = lock_store(state).ok().map(|mut store| {
        store.admit_inbox(AdmitInbox {
            id: id.clone(),
            session_id: record.session_id.clone(),
            kind: InboxKind::Synthetic,
            payload: json!({"id": id, "text": text, "type": "synthetic", "time": {"created": created}}),
            delivery: Delivery::Steer,
            now_ms: created,
        })
    });
    let queued = matches!(
        admitted,
        Some(Ok(Admission::Enqueued(_) | Admission::AlreadyPending(_)))
    );
    if wake && queued {
        let state = state.clone();
        let session_id = record.session_id.clone();
        handle.spawn(turn::wake_when_idle(state, session_id, id));
    }
}

impl ServerState {
    /// Allow background shell commands. Call `start_shell_jobs` once the
    /// state is complete.
    #[must_use]
    /// Office mode's conversation folders live under `root`
    /// (`docs/office-document-tools-design.zh-CN.md` §13).
    pub fn with_conversation_files(mut self, root: std::path::PathBuf) -> Self {
        self.conversation_files = Some(super::conversation::files::ConversationFiles::new(root));
        self
    }

    pub fn with_shell_jobs(mut self, jobs: ShellJobs) -> Self {
        self.shell_jobs = Some(jobs);
        self
    }

    /// Connects the job registry to this state and settles tasks a previous
    /// engine left running: each gets an `interrupted` record and a notice
    /// for its session's next turn. Returns how many were settled.
    pub fn start_shell_jobs(&self, handle: Handle) -> usize {
        let Some(jobs) = self.shell_jobs.clone() else {
            return 0;
        };
        jobs.set_observer(Arc::new(StoreObserver {
            state: self.clone(),
            jobs: jobs.clone(),
            handle: handle.clone(),
        }));
        let settled = match lock_store(self) {
            Ok(mut store) => store.interrupt_running_tasks(now_ms()).unwrap_or_default(),
            Err(_) => return 0,
        };
        for record in &settled {
            notify(self, &jobs, record, false, &handle);
        }
        // Logs of tasks whose session was deleted.
        for task in jobs.logged_jobs() {
            let known =
                lock_store(self).is_ok_and(|store| store.task_exists(&task).unwrap_or(true));
            if !known {
                let _ = jobs.remove_log(&task);
            }
        }
        settled.len()
    }

    pub(crate) fn shell_jobs(&self) -> Option<&ShellJobs> {
        self.shell_jobs.as_ref()
    }
}

/// `task_output` and `task_stop` for one session, attached next to `shell`.
pub(super) struct TaskTools {
    state: ServerState,
    session_id: String,
}

impl TaskTools {
    pub(super) fn new(state: ServerState, session_id: String) -> Self {
        Self { state, session_id }
    }

    fn record(&self, task: &str) -> Result<Option<TaskRecord>, ToolFailure> {
        if validate_task_id(task).is_err() {
            return Ok(None);
        }
        lock_store(&self.state)
            .map_err(|_| ToolFailure::Failed("session store unavailable".into()))?
            .task(&self.session_id, task)
            .map_err(|_| ToolFailure::Failed("session store unavailable".into()))
    }
}

impl ToolExecutor for TaskTools {
    fn execute(
        &mut self,
        call: &ToolCall,
        _response: Option<&ResolvedRequest>,
        cancel: &dyn Cancellation,
    ) -> Result<ToolOutcome, ToolFailure> {
        if cancel.is_cancelled() {
            return Err(ToolFailure::Cancelled);
        }
        let Some(input) = call.input.as_object() else {
            return Ok(ToolOutcome::Failed("invalid_input".into()));
        };
        let task = input
            .get("task")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let Some(record) = self.record(task)? else {
            return Ok(ToolOutcome::Failed(format!(
                "No background task {task} in this conversation"
            )));
        };
        let Some(jobs) = self.state.shell_jobs() else {
            return Ok(ToolOutcome::Failed(
                "Background tasks are unavailable".into(),
            ));
        };
        match call.name.as_str() {
            OUTPUT_TOOL => {
                let allowed = ["task", "after", "tail"];
                if input.keys().any(|key| !allowed.contains(&key.as_str())) {
                    return Ok(ToolOutcome::Failed("invalid_input".into()));
                }
                let after = input.get("after").and_then(Value::as_u64);
                let tail = input
                    .get("tail")
                    .and_then(Value::as_u64)
                    .map(|lines| lines.clamp(1, 1000) as usize);
                let output = match jobs.output(task, after, tail) {
                    Ok(output) => output,
                    Err(_) => {
                        return Ok(ToolOutcome::Failed(
                            "The output of this task is no longer available".into(),
                        ))
                    }
                };
                Ok(ToolOutcome::Complete(json!({
                    "state": record.state.as_str(),
                    "exit": record.exit_code,
                    "signal": record.signal,
                    "output": output.output,
                    "next": output.next,
                    "skipped": output.skipped,
                })))
            }
            STOP_TOOL => {
                if input.len() != 1 {
                    return Ok(ToolOutcome::Failed("invalid_input".into()));
                }
                if record.state != TaskState::Running || !jobs.stop(&self.session_id, task) {
                    return Ok(ToolOutcome::Complete(json!({
                        "state": record.state.as_str(),
                        "stopped": false,
                    })));
                }
                Ok(ToolOutcome::Complete(
                    json!({"state": "running", "stopped": true}),
                ))
            }
            _ => Ok(ToolOutcome::Failed("tool_not_registered".into())),
        }
    }
}

// Host routes.

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct OutputQuery {
    after: Option<u64>,
    tail: Option<usize>,
}

fn tasks_unavailable() -> ApiError {
    ApiError::unavailable_reason("Background tasks are unavailable")
}

fn host_record(state: &ServerState, session_id: &str, task: &str) -> Result<TaskRecord, ApiError> {
    if validate_task_id(task).is_err() {
        return Err(ApiError::invalid("Invalid task ID"));
    }
    let store = lock_store(state)?;
    if store.get_session(session_id)?.is_none() {
        return Err(ApiError::session_not_found(session_id.to_owned()));
    }
    store
        .task(session_id, task)?
        .ok_or_else(|| ApiError::not_found_reason("Background task not found"))
}

pub(super) async fn list(
    State(state): State<ServerState>,
    Path(session_id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let store = lock_store(&state)?;
    if store.get_session(&session_id)?.is_none() {
        return Err(ApiError::session_not_found(session_id));
    }
    let tasks = store.tasks(&session_id)?;
    Ok(Json(
        json!({"data": tasks.iter().map(record_json).collect::<Vec<_>>()}),
    ))
}

pub(super) async fn output(
    State(state): State<ServerState>,
    Path((session_id, task)): Path<(String, String)>,
    Query(query): Query<OutputQuery>,
) -> Result<Json<Value>, ApiError> {
    let record = host_record(&state, &session_id, &task)?;
    let jobs = state.shell_jobs().ok_or_else(tasks_unavailable)?;
    let output = jobs
        .output(
            &task,
            query.after,
            query.tail.map(|lines| lines.clamp(1, 1000)),
        )
        .map_err(|_| ApiError::not_found_reason("Background task output not found"))?;
    Ok(Json(json!({"data": {
        "task": record_json(&record),
        "output": output.output,
        "next": output.next,
        "skipped": output.skipped,
    }})))
}

pub(super) async fn stop(
    State(state): State<ServerState>,
    Path((session_id, task)): Path<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    let record = host_record(&state, &session_id, &task)?;
    let jobs = state.shell_jobs().ok_or_else(tasks_unavailable)?;
    let stopped = record.state == TaskState::Running && jobs.stop(&session_id, &task);
    Ok(Json(
        json!({"data": {"stopped": stopped, "task": record_json(&record)}}),
    ))
}

#[cfg(all(test, target_os = "linux", target_arch = "x86_64"))]
mod tests {
    use super::*;
    use crate::PreSessionWorkGrants;
    use axum::body::{to_bytes, Body};
    use axum::http::{header, Method, Request, StatusCode};
    use base64::Engine;
    use linden_desktop_tools::jobs::SessionJobs;
    use linden_desktop_tools::shell::{ShellEnvironment, ShellLeaseRegistry, ShellRunner};
    use linden_session_store::{CreateSession, SessionStore, SessionWorkspace};
    use linden_tool_api::ToolCall;
    use serde_json::Map;
    use std::time::Duration;
    use tower::ServiceExt;

    struct NeverCancel;
    impl Cancellation for NeverCancel {
        fn is_cancelled(&self) -> bool {
            false
        }
    }

    struct Fixture {
        _temp: tempfile::TempDir,
        work: std::path::PathBuf,
        state: ServerState,
        runner: ShellRunner,
        registry: ShellLeaseRegistry,
        host_id: String,
        _guard: crate::PreSessionWorkGrant,
    }

    fn fixture() -> Fixture {
        let temp = tempfile::tempdir().unwrap();
        let work = temp.path().join("work");
        std::fs::create_dir(&work).unwrap();
        let mut store = SessionStore::open(temp.path().join("sessions.sqlite")).unwrap();
        store
            .create_core_session(
                CreateSession {
                    id: "ses_jobs".into(),
                    parent_id: None,
                    directory: Some(work.to_str().unwrap().into()),
                    title: Some("Jobs".into()),
                    permissions: None,
                    metadata: None,
                    now_ms: 1,
                },
                Some((
                    &SessionWorkspace {
                        folders: vec![work.to_str().unwrap().into()],
                        ..SessionWorkspace::default()
                    },
                    &json!([]),
                )),
            )
            .unwrap();
        let jobs = ShellJobs::new(temp.path().join("tasks"));
        let state = ServerState::new(store, "fixture-only".into(), "http://127.0.0.1:0".into())
            .unwrap()
            .with_shell_jobs(jobs.clone());
        state.start_shell_jobs(Handle::current());
        let grants = PreSessionWorkGrants::default();
        let host = uuid::Uuid::new_v4();
        let guard = grants.grant_with_id(&work, host).unwrap();
        let registry = ShellLeaseRegistry::default();
        registry
            .grant(&host.to_string(), &work, guard.directory_identity())
            .unwrap();
        let lease = registry.lease_for(&host.to_string(), &work).unwrap();
        let runner = ShellRunner::from_lease(
            lease,
            ShellEnvironment::from_host_snapshot_with_git(
                "{}",
                std::path::Path::new("/usr/bin/git"),
            )
            .unwrap(),
        )
        .with_jobs(SessionJobs::new(jobs, "ses_jobs"));
        Fixture {
            _temp: temp,
            work,
            state,
            runner,
            registry,
            host_id: host.to_string(),
            _guard: guard,
        }
    }

    fn start(fixture: &Fixture, command: &str, timeout: u64) -> String {
        let input: Map<String, Value> =
            serde_json::from_value(json!({"command":command,"timeout":timeout,"background":true}))
                .unwrap();
        let mut payload = fixture
            .runner
            .model_approval_payload(&input, &fixture.work)
            .unwrap();
        assert_eq!(payload["shellBackground"], true);
        payload["workspaceLeaseID"] = json!(fixture.host_id);
        let result = fixture
            .runner
            .run_model_approved(&input, &fixture.work, &payload, &NeverCancel)
            .unwrap();
        assert_eq!(result["status"], "running");
        result["task"].as_str().unwrap().to_owned()
    }

    async fn settled(state: &ServerState, task: &str) -> TaskRecord {
        for _ in 0..400 {
            let record = lock_store(state)
                .unwrap()
                .task("ses_jobs", task)
                .unwrap()
                .unwrap();
            if record.state != TaskState::Running {
                return record;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("task {task} did not finish");
    }

    fn notices(state: &ServerState) -> Vec<String> {
        lock_store(state)
            .unwrap()
            .inbox("ses_jobs")
            .unwrap()
            .into_iter()
            .filter_map(|item| item.payload["text"].as_str().map(str::to_owned))
            .collect()
    }

    fn tool(state: &ServerState, name: &str, input: Value) -> ToolOutcome {
        TaskTools::new(state.clone(), "ses_jobs".into())
            .execute(
                &ToolCall {
                    id: format!("call-{name}"),
                    name: name.into(),
                    input,
                },
                None,
                &NeverCancel,
            )
            .unwrap()
    }

    async fn get(state: &ServerState, path: &str) -> (StatusCode, Value) {
        let credential = base64::engine::general_purpose::STANDARD.encode("linden:fixture-only");
        let response = crate::router(state.clone())
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(path)
                    .header(header::AUTHORIZATION, format!("Basic {credential}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
        (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn background_command_is_recorded_announced_and_readable() {
        let fixture = fixture();
        let job = start(
            &fixture,
            "printf 'line one\\nline two\\n'; printf done > marker; exit 3",
            60_000,
        );
        let record = settled(&fixture.state, &job).await;
        assert_eq!(record.state, TaskState::Failed);
        assert_eq!(record.exit_code, Some(3));
        assert_eq!(
            std::fs::read_to_string(fixture.work.join("marker")).unwrap(),
            "done"
        );

        let mut notice = None;
        for _ in 0..400 {
            notice = notices(&fixture.state)
                .into_iter()
                .find(|text| text.contains(&job));
            if notice.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let notice = notice.expect("the session is told that the command ended");
        assert!(notice.contains("exited with code 3"), "{notice}");
        assert!(notice.contains("line two"), "{notice}");

        let ToolOutcome::Complete(output) = tool(&fixture.state, OUTPUT_TOOL, json!({"task":job}))
        else {
            panic!("task_output reads the log");
        };
        assert_eq!(output["state"], "failed");
        assert_eq!(output["exit"], 3);
        assert_eq!(output["output"], "line one\nline two\n");
        let ToolOutcome::Complete(more) =
            tool(&fixture.state, OUTPUT_TOOL, json!({"task":job,"after":9}))
        else {
            panic!("task_output continues from an offset");
        };
        assert_eq!(more["output"], "line two\n");
        assert!(matches!(
            tool(&fixture.state, OUTPUT_TOOL, json!({"task":"task_unknown"})),
            ToolOutcome::Failed(_)
        ));

        let (status, list) = get(&fixture.state, "/api/linden/session/ses_jobs/tasks").await;
        assert_eq!(status, StatusCode::OK, "{list}");
        assert_eq!(list["data"][0]["id"], job);
        assert_eq!(list["data"][0]["state"], "failed");
        assert_eq!(list["data"][0]["kind"], "shell");
        let (status, read) = get(
            &fixture.state,
            &format!("/api/linden/session/ses_jobs/tasks/{job}/output?tail=1"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{read}");
        assert_eq!(read["data"]["output"], "line two\n");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn stopping_or_revoking_ends_the_command_without_waking_the_session() {
        let fixture = fixture();
        let stopped = start(&fixture, "sleep 30", 60_000);
        let ToolOutcome::Complete(result) =
            tool(&fixture.state, STOP_TOOL, json!({"task":stopped}))
        else {
            panic!("task_stop answers");
        };
        assert_eq!(result["stopped"], true);
        assert_eq!(
            settled(&fixture.state, &stopped).await.state,
            TaskState::Cancelled
        );
        for _ in 0..400 {
            if notices(&fixture.state)
                .iter()
                .any(|text| text.contains(&stopped) && text.contains("was stopped"))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(notices(&fixture.state)
            .iter()
            .any(|text| text.contains(&stopped) && text.contains("was stopped")));

        let revoked = start(&fixture, "sleep 30", 60_000);
        fixture.registry.revoke_and_wait(&fixture.host_id);
        assert_eq!(
            settled(&fixture.state, &revoked).await.state,
            TaskState::Interrupted
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn time_limit_and_engine_restart_settle_running_jobs() {
        let fixture = fixture();
        let job = start(&fixture, "sleep 30", 300);
        assert_eq!(
            settled(&fixture.state, &job).await.state,
            TaskState::Timeout
        );

        assert!(fixture._temp.path().join("tasks").join(&job).exists());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn engine_restart_interrupts_leftover_jobs_and_removes_orphan_logs() {
        let temp = tempfile::tempdir().unwrap();
        let database = temp.path().join("sessions.sqlite");
        {
            let mut store = SessionStore::open(&database).unwrap();
            store
                .create_core_session(
                    CreateSession {
                        id: "ses_jobs".into(),
                        parent_id: None,
                        directory: Some(temp.path().to_str().unwrap().into()),
                        title: None,
                        permissions: None,
                        metadata: None,
                        now_ms: 1,
                    },
                    Some((
                        &SessionWorkspace {
                            folders: vec![temp.path().to_str().unwrap().into()],
                            ..SessionWorkspace::default()
                        },
                        &json!([]),
                    )),
                )
                .unwrap();
            store
                .record_task_start(NewTask {
                    id: "task_left",
                    session_id: "ses_jobs",
                    kind: TaskKind::Shell,
                    label: "sleep 1",
                    timeout_ms: 1000,
                    now_ms: 5,
                })
                .unwrap();
        }
        let orphan = temp.path().join("tasks/task_orphan");
        let kept = temp.path().join("tasks/task_left");
        std::fs::create_dir_all(&orphan).unwrap();
        std::fs::create_dir_all(&kept).unwrap();
        let restarted = ServerState::new(
            SessionStore::open(&database).unwrap(),
            "fixture-only".into(),
            "http://127.0.0.1:0".into(),
        )
        .unwrap()
        .with_shell_jobs(ShellJobs::new(temp.path().join("tasks")));
        assert_eq!(restarted.start_shell_jobs(Handle::current()), 1);
        let record = lock_store(&restarted)
            .unwrap()
            .task("ses_jobs", "task_left")
            .unwrap()
            .unwrap();
        assert_eq!(record.state, TaskState::Interrupted);
        let notice = lock_store(&restarted).unwrap().inbox("ses_jobs").unwrap();
        assert!(notice.iter().any(|item| item.payload["text"]
            .as_str()
            .is_some_and(|text| text.contains("task_left"))));
        assert!(!orphan.exists());
        assert!(kept.exists());
    }
}
