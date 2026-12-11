//! Local, disposable crash recovery fixtures. The fake gateway never reaches
//! a public model service or an account database.

use axum::body::Body;
use axum::http::{header, HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use linden_session_store::{
    AdmitInbox, CreateSession, Delivery, ExclusiveDatabaseOwner, InboxKind, SessionStore,
};
use serde_json::{json, Value};
use sha1::{Digest, Sha1};
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn fake_gateway() -> (String, Arc<AtomicUsize>) {
    fake_gateway_with_delay(Duration::ZERO).await
}

async fn fake_gateway_with_delay(delay: Duration) -> (String, Arc<AtomicUsize>) {
    let posts = Arc::new(AtomicUsize::new(0));
    let app = Router::new()
        .route("/v1/models", get(|| async { Json(json!({"data":[{"id":"fixture-model","name":"Fixture Model","category":"text_generation","provider":"linden","protocol":"chat_completions","context_limit":32768,"output_limit":4096,"tools":true,"input_modalities":["text"]}]})) }))
        .route(
            "/v1/chat/completions",
            post({
                let posts = posts.clone();
                move |headers: HeaderMap, Json(body): Json<Value>| {
                    let posts = posts.clone();
                    async move {
                        assert_eq!(headers[header::AUTHORIZATION], "Bearer fixture-token");
                        assert_eq!(body["model"], "fixture-model");
                        posts.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(delay).await;
                        (
                            [(header::CONTENT_TYPE, "text/event-stream")],
                            Body::from(concat!(
                                "data: {\"choices\":[{\"delta\":{\"content\":\"recovered\"},\"finish_reason\":\"stop\"}]}\n\n",
                                "data: [DONE]\n\n"
                            )),
                        )
                    }
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (origin, posts)
}

fn host_config(origin: &str) -> String {
    json!({
        "model":"linden/fixture-model",
        "providers": {"linden": {
            "name":"Unter den Linden",
            "package":"@opencode/ai/providers/openai-compatible",
            "settings":{"baseURL":format!("{origin}v1"),"apiKey":"fixture-token"},
            "models":{"fixture-model":{
                "name":"Fixture Model",
                "capabilities":{"tools":false,"input":["text"],"output":["text"]},
                "limit":{"context":32768,"output":4096}
            }}
        }}
    })
    .to_string()
}

fn seed(store: &mut SessionStore, id: &str, parent_id: Option<&str>, project: &Path) {
    store
        .create_core_session(
            CreateSession {
                id: id.into(),
                parent_id: parent_id.map(str::to_owned),
                directory: Some(project.to_string_lossy().into_owned()),
                title: None,
                permissions: None,
                metadata: None,
                now_ms: 1,
            },
            parent_id.is_none().then_some((
                &linden_session_store::SessionWorkspace::default(),
                &json!([]),
            )),
        )
        .unwrap();
}

fn enqueue(store: &mut SessionStore, id: &str, message: &str) {
    store
        .admit_inbox(AdmitInbox {
            id: message.into(),
            session_id: id.into(),
            kind: InboxKind::User,
            payload: json!({"text":"hello"}),
            delivery: Delivery::Queue,
            now_ms: 2,
        })
        .unwrap();
}

async fn launch(database: &Path, cwd: &Path, config: String, data: &Path) -> (ChildGuard, String) {
    let config: Value = serde_json::from_str(&config).unwrap();
    let origin = config["providers"]["linden"]["settings"]["baseURL"]
        .as_str()
        .unwrap()
        .strip_suffix("v1")
        .unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_linden-core"))
        .args([
            "serve",
            "--hostname",
            "127.0.0.1",
            "--port",
            "0",
            "--database",
        ])
        .arg(database)
        .args([
            "--model-origin",
            origin,
            "--model-id",
            "fixture-model",
            "--model-protocol",
            "chat_completions",
        ])
        .current_dir(cwd)
        .env_clear()
        .env("XDG_DATA_HOME", data)
        .env("LINDEN_HTTP_PASSWORD", "fixture-password")
        .env("LINDEN_MODEL_BEARER", "fixture-token")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let line = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::task::spawn_blocking(move || {
            let mut line = String::new();
            BufReader::new(stdout).read_line(&mut line).unwrap();
            line
        }),
    )
    .await
    .expect("CLI readiness deadline")
    .unwrap();
    let base = line
        .trim()
        .strip_prefix("linden-core listening on ")
        .expect("CLI readiness line")
        .to_owned();
    (ChildGuard(child), base)
}

fn client() -> reqwest::Client {
    reqwest::Client::builder().no_proxy().build().unwrap()
}

async fn next_event(stream: &mut reqwest::Response, buffer: &mut String) -> Value {
    loop {
        if let Some(end) = buffer.find("\n\n") {
            let frame = buffer.drain(..end + 2).collect::<String>();
            if let Some(data) = frame.lines().find_map(|line| line.strip_prefix("data: ")) {
                return serde_json::from_str(data.trim()).unwrap();
            }
        }
        let chunk = tokio::time::timeout(Duration::from_secs(5), stream.chunk())
            .await
            .expect("timely SSE event")
            .unwrap()
            .expect("open SSE stream");
        buffer.push_str(std::str::from_utf8(&chunk).unwrap());
    }
}

async fn run_status(client: &reqwest::Client, base: &str, id: &str) -> Value {
    client
        .get(format!("{base}/api/linden/session/ses_root/run/{id}"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_resumes_root_claim_and_preserves_prior_run() {
    let temp = TempDir::new().unwrap();
    let project = temp.path().join("project");
    std::fs::create_dir(&project).unwrap();
    let database = temp.path().join("sessions.sqlite");
    let (origin, posts) = fake_gateway().await;
    {
        let mut old_owner = ExclusiveDatabaseOwner::open(&database).unwrap();
        let old_id = old_owner.register_new_run_owner().unwrap();
        let store = old_owner.store_mut();
        seed(store, "ses_root", None, &project);
        enqueue(store, "ses_root", "msg_first");
        store
            .accept_run("ses_root", "run_before_crash", &old_id, 3)
            .unwrap();
        store.claim_execution("ses_root", 4).unwrap();
    }
    let (_child, base) = launch(
        &database,
        &project,
        host_config(&origin),
        &temp.path().join("data"),
    )
    .await;
    let client = client();
    let mut finished = false;
    for _ in 0..200 {
        let store = SessionStore::open(&database).unwrap();
        if !store.has_execution_claim("ses_root").unwrap()
            && store.messages("ses_root").unwrap().len() == 2
        {
            finished = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(finished, "recovered root turn did not finish");
    assert_eq!(posts.load(Ordering::SeqCst), 1);
    let old = run_status(&client, &base, "run_before_crash").await;
    assert_eq!(old["data"]["status"], "failed");
    assert_eq!(old["data"]["failureCode"], "internal");
    assert!(old["data"].get("ownerID").is_none());
    let store = SessionStore::open(&database).unwrap();
    assert!(store.recoverable_claims().unwrap().is_empty());
    drop(store);

    let response = client
        .post(format!("{base}/api/linden/session/ses_root/inbox"))
        .basic_auth("linden", Some("fixture-password"))
        .json(
            &json!({"id":"msg_second","kind":"user","payload":{"text":"again"},"delivery":"queue"}),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let response = client
        .post(format!("{base}/api/linden/session/ses_root/turn"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let accepted: Value = response.json().await.unwrap();
    let run_id = accepted["runID"].as_str().unwrap();
    let mut completed = false;
    for _ in 0..200 {
        let record = run_status(&client, &base, run_id).await;
        if record["data"]["status"] == "completed" {
            completed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(completed, "ordinary successor did not finish");
    assert_eq!(posts.load(Ordering::SeqCst), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_exhausts_eleventh_attempt_before_model_work() {
    let temp = TempDir::new().unwrap();
    let project = temp.path().join("project");
    std::fs::create_dir(&project).unwrap();
    let database = temp.path().join("sessions.sqlite");
    let (origin, posts) = fake_gateway().await;
    {
        let mut old_owner = ExclusiveDatabaseOwner::open(&database).unwrap();
        let old_id = old_owner.register_new_run_owner().unwrap();
        let store = old_owner.store_mut();
        seed(store, "ses_root", None, &project);
        enqueue(store, "ses_root", "msg_first");
        store
            .accept_run("ses_root", "run_before_crash", &old_id, 3)
            .unwrap();
        store.claim_execution("ses_root", 4).unwrap();
        for _ in 0..10 {
            store.increment_resume_attempts("ses_root").unwrap();
        }
    }
    let (_child, base) = launch(
        &database,
        &project,
        host_config(&origin),
        &temp.path().join("data"),
    )
    .await;
    let store = SessionStore::open(&database).unwrap();
    assert!(!store.has_execution_claim("ses_root").unwrap());
    assert_eq!(store.messages("ses_root").unwrap().len(), 0);
    assert_eq!(posts.load(Ordering::SeqCst), 0);
    drop(store);
    let old = run_status(&client(), &base, "run_before_crash").await;
    assert_eq!(old["data"]["status"], "failed");
    assert_eq!(old["data"]["failureCode"], "internal");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_settles_claimless_accepted_run_and_allows_successor() {
    let temp = TempDir::new().unwrap();
    let project = temp.path().join("project");
    std::fs::create_dir(&project).unwrap();
    let database = temp.path().join("sessions.sqlite");
    let (origin, posts) = fake_gateway().await;
    let old_id = {
        let mut owner = ExclusiveDatabaseOwner::open(&database).unwrap();
        let old_id = owner.register_new_run_owner().unwrap();
        let store = owner.store_mut();
        seed(store, "ses_root", None, &project);
        enqueue(store, "ses_root", "msg_first");
        store
            .accept_run("ses_root", "run_without_claim", &old_id, 3)
            .unwrap();
        old_id
    };
    let (mut child, base) = launch(
        &database,
        &project,
        host_config(&origin),
        &temp.path().join("data"),
    )
    .await;
    let mut diagnostic = String::new();
    BufReader::new(child.0.stderr.take().unwrap())
        .read_line(&mut diagnostic)
        .unwrap();
    assert!(diagnostic.contains("1 proven orphaned claimless run(s) settled as failed/internal"));
    let store = SessionStore::open(&database).unwrap();
    assert_eq!(store.unclaimed_accepted_run_count().unwrap(), 0);
    let old = store.run("ses_root", "run_without_claim").unwrap().unwrap();
    assert_eq!(old.status, "failed");
    assert_eq!(old.failure_code.as_deref(), Some("internal"));
    assert_eq!(old.owner_id, old_id);
    assert!(old.finished_at_ms.is_some());
    assert_eq!(store.inbox("ses_root").unwrap().len(), 1);
    assert_eq!(posts.load(Ordering::SeqCst), 0);
    drop(store);
    let client = client();
    let old = run_status(&client, &base, "run_without_claim").await;
    assert_eq!(old["data"]["status"], "failed");
    assert_eq!(old["data"]["failureCode"], "internal");
    let response = client
        .post(format!("{base}/api/linden/session/ses_root/turn"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let accepted: Value = response.json().await.unwrap();
    let successor_id = accepted["runID"].as_str().unwrap();
    assert_ne!(successor_id, "run_without_claim");
    let mut completed = false;
    for _ in 0..200 {
        let record = run_status(&client, &base, successor_id).await;
        if record["data"]["status"] == "completed" {
            completed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(completed, "successor did not finish");
    assert_eq!(posts.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_defers_root_with_claimed_descendant_without_changing_either_claim() {
    let temp = TempDir::new().unwrap();
    let project = temp.path().join("project");
    std::fs::create_dir(&project).unwrap();
    let database = temp.path().join("sessions.sqlite");
    let (origin, posts) = fake_gateway().await;
    {
        let mut store = SessionStore::open(&database).unwrap();
        seed(&mut store, "ses_root", None, &project);
        seed(&mut store, "ses_child", Some("ses_root"), &project);
        seed(&mut store, "ses_grandchild", Some("ses_child"), &project);
        enqueue(&mut store, "ses_root", "msg_first");
        store
            .accept_run("ses_root", "run_before_crash", "dead-owner", 3)
            .unwrap();
        store.claim_execution("ses_root", 4).unwrap();
        store.claim_execution("ses_grandchild", 5).unwrap();
        assert!(store.has_claimed_descendant("ses_root").unwrap());
    }
    let (_child, base) = launch(
        &database,
        &project,
        host_config(&origin),
        &temp.path().join("data"),
    )
    .await;
    let store = SessionStore::open(&database).unwrap();
    assert!(store.has_execution_claim("ses_root").unwrap());
    assert!(store.has_execution_claim("ses_grandchild").unwrap());
    assert_eq!(store.recoverable_claims().unwrap()[0].resume_attempts, 0);
    assert_eq!(posts.load(Ordering::SeqCst), 0);
    drop(store);
    let old = run_status(&client(), &base, "run_before_crash").await;
    assert_eq!(old["data"]["status"], "indeterminate");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn live_database_lock_prevents_claim_transfer_and_attempt_spend() {
    use std::fs::OpenOptions;

    let temp = TempDir::new().unwrap();
    let project = temp.path().join("project");
    std::fs::create_dir(&project).unwrap();
    let database = temp.path().join("sessions.sqlite");
    let (origin, posts) = fake_gateway().await;
    {
        let mut store = SessionStore::open(&database).unwrap();
        seed(&mut store, "ses_root", None, &project);
        store
            .accept_run("ses_root", "run_live_owner", "live-owner", 3)
            .unwrap();
        store.claim_execution("ses_root", 4).unwrap();
    }
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(temp.path().join("sessions.sqlite.lock"))
        .unwrap();
    lock.try_lock().unwrap();
    let mut contender = ChildGuard(
        Command::new(env!("CARGO_BIN_EXE_linden-core"))
            .args([
                "serve",
                "--hostname",
                "127.0.0.1",
                "--port",
                "0",
                "--database",
            ])
            .arg(&database)
            .args([
                "--model-origin",
                &origin,
                "--model-id",
                "fixture-model",
                "--model-protocol",
                "chat_completions",
            ])
            .current_dir(&project)
            .env_clear()
            .env("XDG_DATA_HOME", temp.path().join("data"))
            .env("LINDEN_HTTP_PASSWORD", "fixture-password")
            .env("LINDEN_MODEL_BEARER", "fixture-token")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let mut exit = None;
    for _ in 0..100 {
        if let Some(status) = contender.0.try_wait().unwrap() {
            exit = Some(status);
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(!exit.expect("contender exits on held lock").success());
    let store = SessionStore::open(&database).unwrap();
    assert_eq!(store.recoverable_claims().unwrap()[0].resume_attempts, 0);
    assert_eq!(
        store
            .run("ses_root", "run_live_owner")
            .unwrap()
            .unwrap()
            .status,
        "accepted"
    );
    assert_eq!(posts.load(Ordering::SeqCst), 0);
}

fn host_tool_config(origin: &str) -> String {
    let mut value: Value = serde_json::from_str(&host_config(origin)).unwrap();
    value["providers"]["linden"]["models"]["fixture-model"]["capabilities"]["tools"] = json!(true);
    value.to_string()
}

fn seed_subagent_crash(
    store: &mut SessionStore,
    project: &Path,
    background: bool,
    child_claimed: bool,
    old_owner_id: &str,
) {
    seed_subagent_crash_with_sibling(
        store,
        project,
        background,
        child_claimed,
        false,
        old_owner_id,
    );
}

fn seed_subagent_crash_with_sibling(
    store: &mut SessionStore,
    project: &Path,
    background: bool,
    child_claimed: bool,
    sibling: bool,
    old_owner_id: &str,
) {
    use linden_session_store::{CreateSubagentJob, NewMessage, SessionWorkspace};
    store
        .create_core_session(
            CreateSession {
                id: "ses_root".into(),
                parent_id: None,
                directory: Some(project.to_string_lossy().into_owned()),
                title: None,
                permissions: Some(json!([{"action":"subagent","resource":"*","effect":"allow"}])),
                metadata: None,
                now_ms: 1,
            },
            Some((&SessionWorkspace::default(), &json!([]))),
        )
        .unwrap();
    // The fixture resumes a durable subagent call, which belongs to Engineering mode.
    store.switch_agent("ses_root", "engineering", 1).unwrap();
    let tool_input = json!({"agent":"general","description":"Child",
        "prompt":"CHILD_WAIT","background":background});
    let sibling_input = json!({"agent":"general","description":"Sibling",
        "prompt":"SIBLING_WAIT","background":background});
    let mut parts = vec![json!({"type":"tool_call","id":"call_child",
        "name":"subagent","input":tool_input})];
    if sibling {
        parts.push(json!({"type":"tool_call","id":"call_sibling",
            "name":"subagent","input":sibling_input}));
    }
    store
        .accept_run("ses_root", "run_parent_before_crash", old_owner_id, 2)
        .unwrap();
    store.claim_execution("ses_root", 3).unwrap();
    store
        .record_message(
            NewMessage {
                id: "msg_parent_call".into(),
                session_id: "ses_root".into(),
                kind: "assistant".into(),
                body: json!({"executor":{"version":1},"parts":parts,
                    "finish_reason":"tool_calls"}),
                created_at_ms: 4,
            },
            4,
        )
        .unwrap();
    store
        .begin_tool_attempt("ses_root", "req:msg_parent_call:call_child", None)
        .unwrap();
    store
        .create_subagent_job(CreateSubagentJob {
            attempt_id: "req:msg_parent_call:call_child".into(),
            parent_id: "ses_root".into(),
            child: CreateSession {
                id: "ses_child".into(),
                parent_id: Some("ses_root".into()),
                directory: Some(project.to_string_lossy().into_owned()),
                title: Some("Child".into()),
                permissions: Some(json!([])),
                metadata: None,
                now_ms: 5,
            },
            agent: "general".into(),
            reuse_existing_child: false,
            input: tool_input,
            background,
            prompt_id: "msg_child_prompt".into(),
            prompt: json!({"id":"msg_child_prompt","text":"CHILD_WAIT",
            "type":"user","files":[],"agents":[],"skills":[],"time":{"created":5}}),
            notification_id: "msg_child_notice".into(),
            now_ms: 5,
        })
        .unwrap();
    if sibling {
        store
            .begin_tool_attempt("ses_root", "req:msg_parent_call:call_sibling", None)
            .unwrap();
        store
            .create_subagent_job(CreateSubagentJob {
                attempt_id: "req:msg_parent_call:call_sibling".into(),
                parent_id: "ses_root".into(),
                child: CreateSession {
                    id: "ses_sibling".into(),
                    parent_id: Some("ses_root".into()),
                    directory: Some(project.to_string_lossy().into_owned()),
                    title: Some("Sibling".into()),
                    permissions: Some(json!([])),
                    metadata: None,
                    now_ms: 6,
                },
                agent: "general".into(),
                reuse_existing_child: false,
                input: sibling_input,
                background,
                prompt_id: "msg_sibling_prompt".into(),
                prompt: json!({"id":"msg_sibling_prompt","text":"SIBLING_WAIT",
                    "type":"user","files":[],"agents":[],"skills":[],"time":{"created":6}}),
                notification_id: "msg_sibling_notice".into(),
                now_ms: 6,
            })
            .unwrap();
    }
    if background {
        store
            .record_message(
                NewMessage {
                    id: "msg_parent_tool".into(),
                    session_id: "ses_root".into(),
                    kind: "tool".into(),
                    body: json!({"executor":{"version":1},"tool_call_id":"call_child",
                "name":"subagent","result":{"sessionID":"ses_child","status":"running","output":""},
                "is_error":false}),
                    created_at_ms: 6,
                },
                6,
            )
            .unwrap();
        store
            .finish_run(
                "ses_root",
                "run_parent_before_crash",
                old_owner_id,
                linden_session_store::RunTerminalStatus::Completed,
                None,
                7,
            )
            .unwrap();
        store
            .end_execution("ses_root", linden_session_store::ExecutionEnd::Completed)
            .unwrap();
    }
    if child_claimed {
        store
            .accept_run("ses_child", "run_child_before_crash", old_owner_id, 8)
            .unwrap();
        store.claim_execution("ses_child", 9).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn claimless_sibling_run_is_settled_before_existing_job_resumes_parent() {
    use linden_session_store::{ExecutionEnd, NewMessage, PromotionScope};
    let temp = TempDir::new().unwrap();
    let project = temp.path().join("project");
    std::fs::create_dir(&project).unwrap();
    let database = temp.path().join("sessions.sqlite");
    let (origin, posts) = fake_gateway().await;
    {
        let mut owner = ExclusiveDatabaseOwner::open(&database).unwrap();
        let old_id = owner.register_new_run_owner().unwrap();
        let store = owner.store_mut();
        seed_subagent_crash_with_sibling(store, &project, false, false, true, &old_id);
        store.claim_execution("ses_child", 7).unwrap();
        store.promote("ses_child", PromotionScope::Input).unwrap();
        store
            .record_message(
                NewMessage {
                    id: "msg_first_result".into(),
                    session_id: "ses_child".into(),
                    kind: "assistant".into(),
                    body: json!({"executor":{"version":1},"parts":[
                        {"type":"text","text":"already settled"}
                    ],"finish_reason":"stop"}),
                    created_at_ms: 8,
                },
                8,
            )
            .unwrap();
        store
            .end_execution("ses_child", ExecutionEnd::Completed)
            .unwrap();
        store
            .accept_run("ses_sibling", "run_sibling_before_crash", &old_id, 9)
            .unwrap();
        assert!(!store.has_claimed_descendant("ses_root").unwrap());
        assert!(store.has_unfinished_descendant_work("ses_root").unwrap());
    }
    let (_child, _) = launch(
        &database,
        &project,
        host_tool_config(&origin),
        &temp.path().join("data"),
    )
    .await;
    // The orphaned sibling run is terminalized without replaying its own
    // accepted record. The existing durable job then owns the new child
    // admission, and the parent waits for both children before it resumes.
    let mut finished = false;
    for _ in 0..200 {
        let store = SessionStore::open(&database).unwrap();
        let root = store.latest_run("ses_root").unwrap().unwrap();
        let sibling = store.latest_run("ses_sibling").unwrap().unwrap();
        if root.status == "completed"
            && sibling.status == "completed"
            && !store.has_execution_claim("ses_root").unwrap()
            && !store.has_execution_claim("ses_sibling").unwrap()
        {
            finished = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(finished, "existing sibling job and parent did not settle");
    let store = SessionStore::open(&database).unwrap();
    assert_eq!(
        store
            .run("ses_sibling", "run_sibling_before_crash")
            .unwrap()
            .unwrap()
            .status,
        "failed"
    );
    assert_eq!(
        store
            .run("ses_root", "run_parent_before_crash")
            .unwrap()
            .unwrap()
            .status,
        "failed"
    );
    assert_eq!(store.subagent_jobs().unwrap().len(), 2);
    assert_eq!(posts.load(Ordering::SeqCst), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn linked_child_waits_for_recovered_grandchild_job() {
    use linden_session_store::{CreateSubagentJob, NewMessage};
    let temp = TempDir::new().unwrap();
    let project = temp.path().join("project");
    std::fs::create_dir(&project).unwrap();
    let database = temp.path().join("sessions.sqlite");
    let (origin, posts) = fake_gateway().await;
    {
        let mut owner = ExclusiveDatabaseOwner::open(&database).unwrap();
        let old_id = owner.register_new_run_owner().unwrap();
        let store = owner.store_mut();
        seed_subagent_crash(store, &project, false, true, &old_id);
        let input = json!({"agent":"general","description":"Grandchild",
            "prompt":"GRANDCHILD_WAIT","background":false});
        store
            .record_message(
                NewMessage {
                    id: "msg_child_call".into(),
                    session_id: "ses_child".into(),
                    kind: "assistant".into(),
                    body: json!({"executor":{"version":1},"parts":[
                        {"type":"tool_call","id":"call_grandchild",
                         "name":"subagent","input":input}
                    ],"finish_reason":"tool_calls"}),
                    created_at_ms: 10,
                },
                10,
            )
            .unwrap();
        store
            .begin_tool_attempt("ses_child", "req:msg_child_call:call_grandchild", None)
            .unwrap();
        store
            .create_subagent_job(CreateSubagentJob {
                attempt_id: "req:msg_child_call:call_grandchild".into(),
                parent_id: "ses_child".into(),
                child: CreateSession {
                    id: "ses_grandchild".into(),
                    parent_id: Some("ses_child".into()),
                    directory: Some(project.to_string_lossy().into_owned()),
                    title: Some("Grandchild".into()),
                    permissions: Some(json!([])),
                    metadata: None,
                    now_ms: 11,
                },
                agent: "general".into(),
                reuse_existing_child: false,
                input,
                background: false,
                prompt_id: "msg_grandchild_prompt".into(),
                prompt: json!({"id":"msg_grandchild_prompt","text":"GRANDCHILD_WAIT",
                    "type":"user","files":[],"agents":[],"skills":[],"time":{"created":11}}),
                notification_id: "msg_grandchild_notice".into(),
                now_ms: 11,
            })
            .unwrap();
        store
            .accept_run("ses_grandchild", "run_grandchild_before_crash", &old_id, 12)
            .unwrap();
        assert!(store.has_unfinished_descendant_work("ses_child").unwrap());
    }
    let (_child, _) = launch(
        &database,
        &project,
        host_tool_config(&origin),
        &temp.path().join("data"),
    )
    .await;
    let mut finished = false;
    for _ in 0..200 {
        let store = SessionStore::open(&database).unwrap();
        let grandchild = store.latest_run("ses_grandchild").unwrap().unwrap();
        let child = store.latest_run("ses_child").unwrap().unwrap();
        if grandchild.status == "completed"
            && child.status == "completed"
            && !store.has_execution_claim("ses_grandchild").unwrap()
            && !store.has_execution_claim("ses_child").unwrap()
        {
            finished = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(finished, "grandchild job and linked child did not settle");
    let store = SessionStore::open(&database).unwrap();
    assert_eq!(
        store
            .run("ses_grandchild", "run_grandchild_before_crash")
            .unwrap()
            .unwrap()
            .status,
        "failed"
    );
    assert_eq!(
        store
            .run("ses_child", "run_child_before_crash")
            .unwrap()
            .unwrap()
            .status,
        "failed"
    );
    assert_eq!(store.subagent_jobs().unwrap().len(), 2);
    assert!(posts.load(Ordering::SeqCst) >= 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn linked_foreground_child_resumes_then_parent_consumes_existing_job_once() {
    let temp = TempDir::new().unwrap();
    let project = temp.path().join("project");
    std::fs::create_dir(&project).unwrap();
    let database = temp.path().join("sessions.sqlite");
    let (origin, posts) = fake_gateway().await;
    {
        let mut old_owner = ExclusiveDatabaseOwner::open(&database).unwrap();
        let old_id = old_owner.register_new_run_owner().unwrap();
        let store = old_owner.store_mut();
        seed_subagent_crash(store, &project, false, true, &old_id);
    }
    let (_child, _) = launch(
        &database,
        &project,
        host_tool_config(&origin),
        &temp.path().join("data"),
    )
    .await;
    let mut completed = false;
    for _ in 0..300 {
        let store = SessionStore::open(&database).unwrap();
        let root = store.messages("ses_root").unwrap();
        if !store.has_execution_claim("ses_root").unwrap()
            && !store.has_execution_claim("ses_child").unwrap()
            && root.iter().any(|message| {
                message.kind == "tool"
                    && message.body["result"]["output"].as_str() == Some("recovered")
            })
        {
            completed = true;
            assert_eq!(
                root.iter().filter(|message| message.kind == "tool").count(),
                1
            );
            assert_eq!(store.subagent_jobs().unwrap().len(), 1);
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        completed,
        "linked child or foreground parent remained stuck"
    );
    assert_eq!(
        posts.load(Ordering::SeqCst),
        2,
        "child and parent each call fake model once"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn background_child_completion_rebuilds_one_notification_and_wakes_parent() {
    let temp = TempDir::new().unwrap();
    let project = temp.path().join("project");
    std::fs::create_dir(&project).unwrap();
    let database = temp.path().join("sessions.sqlite");
    let (origin, posts) = fake_gateway().await;
    {
        let mut old_owner = ExclusiveDatabaseOwner::open(&database).unwrap();
        let old_id = old_owner.register_new_run_owner().unwrap();
        let store = old_owner.store_mut();
        seed_subagent_crash(store, &project, true, true, &old_id);
    }
    let (child, _) = launch(
        &database,
        &project,
        host_tool_config(&origin),
        &temp.path().join("data"),
    )
    .await;
    let mut completed = false;
    for _ in 0..300 {
        let store = SessionStore::open(&database).unwrap();
        let root = store.messages("ses_root").unwrap();
        if !store.has_execution_claim("ses_child").unwrap()
            && root.iter().any(|message| message.id == "msg_child_notice")
            && root.iter().any(|message| {
                message.kind == "assistant"
                    && message.body["parts"].to_string().contains("recovered")
            })
        {
            completed = true;
            assert_eq!(
                root.iter()
                    .filter(|message| message.id == "msg_child_notice")
                    .count(),
                1
            );
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(completed, "background child completion was not delivered");
    assert_eq!(posts.load(Ordering::SeqCst), 2);
    drop(child);
    let (_restarted, _) = launch(
        &database,
        &project,
        host_tool_config(&origin),
        &temp.path().join("data"),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let store = SessionStore::open(&database).unwrap();
    assert_eq!(
        store
            .messages("ses_root")
            .unwrap()
            .iter()
            .filter(|message| message.id == "msg_child_notice")
            .count(),
        1
    );
    assert_eq!(
        posts.load(Ordering::SeqCst),
        2,
        "restart must not re-run settled child or parent"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn linked_child_without_run_starts_once_after_job_commit_crash() {
    let temp = TempDir::new().unwrap();
    let project = temp.path().join("project");
    std::fs::create_dir(&project).unwrap();
    let database = temp.path().join("sessions.sqlite");
    let (origin, posts) = fake_gateway().await;
    {
        let mut old_owner = ExclusiveDatabaseOwner::open(&database).unwrap();
        let old_id = old_owner.register_new_run_owner().unwrap();
        let store = old_owner.store_mut();
        seed_subagent_crash(store, &project, false, false, &old_id);
        assert!(store
            .has_unscheduled_subagent_descendant("ses_root")
            .unwrap());
    }
    let (_child, _) = launch(
        &database,
        &project,
        host_tool_config(&origin),
        &temp.path().join("data"),
    )
    .await;
    let mut completed = false;
    for _ in 0..300 {
        let store = SessionStore::open(&database).unwrap();
        if !store.has_execution_claim("ses_root").unwrap()
            && !store.has_execution_claim("ses_child").unwrap()
            && store.messages("ses_root").unwrap().iter().any(|message| {
                message.kind == "tool"
                    && message.body["result"]["output"].as_str() == Some("recovered")
            })
        {
            completed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        completed,
        "child prompt committed before crash did not start"
    );
    assert_eq!(posts.load(Ordering::SeqCst), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn linked_child_eleventh_attempt_fails_without_replaying_model_then_wakes_parent() {
    let temp = TempDir::new().unwrap();
    let project = temp.path().join("project");
    std::fs::create_dir(&project).unwrap();
    let database = temp.path().join("sessions.sqlite");
    let (origin, posts) = fake_gateway().await;
    {
        let mut old_owner = ExclusiveDatabaseOwner::open(&database).unwrap();
        let old_id = old_owner.register_new_run_owner().unwrap();
        let store = old_owner.store_mut();
        seed_subagent_crash(store, &project, false, true, &old_id);
        for _ in 0..10 {
            store.increment_resume_attempts("ses_child").unwrap();
        }
    }
    let (_child, _) = launch(
        &database,
        &project,
        host_tool_config(&origin),
        &temp.path().join("data"),
    )
    .await;
    let mut completed = false;
    for _ in 0..300 {
        let store = SessionStore::open(&database).unwrap();
        let root = store.messages("ses_root").unwrap();
        if !store.has_execution_claim("ses_root").unwrap()
            && !store.has_execution_claim("ses_child").unwrap()
            && root.iter().any(|message| {
                message.kind == "tool" && message.body["result"]["status"] == "failed"
            })
        {
            completed = true;
            assert_eq!(
                store
                    .session_state("ses_child")
                    .unwrap()
                    .idle_outcome
                    .as_deref(),
                Some("failed")
            );
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        completed,
        "exhausted child did not fail closed and wake parent"
    );
    assert_eq!(
        posts.load(Ordering::SeqCst),
        1,
        "only parent may call fake model"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn child_completion_exhausts_parent_eleventh_attempt_without_replaying_parent() {
    let temp = TempDir::new().unwrap();
    let project = temp.path().join("project");
    std::fs::create_dir(&project).unwrap();
    let database = temp.path().join("sessions.sqlite");
    // Keep the recovered child in flight until a client can subscribe.
    let (origin, posts) = fake_gateway_with_delay(Duration::from_secs(2)).await;
    {
        let mut old_owner = ExclusiveDatabaseOwner::open(&database).unwrap();
        let old_id = old_owner.register_new_run_owner().unwrap();
        let store = old_owner.store_mut();
        seed_subagent_crash(store, &project, false, true, &old_id);
        for _ in 0..10 {
            store.increment_resume_attempts("ses_root").unwrap();
        }
    }
    let (_child, base) = launch(
        &database,
        &project,
        host_tool_config(&origin),
        &temp.path().join("data"),
    )
    .await;
    let mut stream = client()
        .get(format!("{base}/api/linden/event"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    let mut buffer = String::new();
    assert_eq!(
        next_event(&mut stream, &mut buffer).await["type"],
        "server.connected"
    );
    let mut terminal = None;
    for _ in 0..16 {
        let event = next_event(&mut stream, &mut buffer).await;
        if event["type"] == "session.execution.failed" && event["data"]["sessionID"] == "ses_root" {
            terminal = Some(event);
            break;
        }
    }
    let terminal = terminal.expect("parent recovery limit must publish a terminal SSE event");
    assert_eq!(terminal["data"]["error"]["type"], "aborted");
    let store = SessionStore::open(&database).unwrap();
    assert!(!store.has_execution_claim("ses_child").unwrap());
    assert!(!store.has_execution_claim("ses_root").unwrap());
    assert_eq!(
        posts.load(Ordering::SeqCst),
        1,
        "child may finish, but exhausted parent must not call the model"
    );
    let old = run_status(&client(), &base, "run_parent_before_crash").await;
    assert_eq!(old["data"]["status"], "failed");
    assert_eq!(old["data"]["failureCode"], "internal");
}

fn ordinary_project_id(directory: &Path) -> String {
    format!(
        "{:x}",
        Sha1::digest(format!("directory:{}", directory.display()).as_bytes())
    )
}

fn seed_move_session(database: &Path, source: &Path) {
    let mut store = SessionStore::open(database).unwrap();
    store
        .create_core_session(
            CreateSession {
                id: "ses_move_recovery".into(),
                parent_id: None,
                directory: Some(source.to_str().unwrap().into()),
                title: None,
                permissions: None,
                metadata: None,
                now_ms: 1,
            },
            Some((
                &linden_session_store::SessionWorkspace {
                    folders: vec![source.to_str().unwrap().into()],
                    ..Default::default()
                },
                &json!([]),
            )),
        )
        .unwrap();
}

#[cfg(feature = "coding")]
fn persist_move_in_old_process(database: &Path, target: &Path) {
    SessionStore::open(database)
        .unwrap()
        .admit_inbox(AdmitInbox {
            id: "msg_move_after_crash".into(),
            session_id: "ses_move_recovery".into(),
            kind: InboxKind::Move,
            payload: json!({
                "location":{"directory":target.to_str().unwrap()},
                "projectID":ordinary_project_id(target)
            }),
            delivery: Delivery::Steer,
            now_ms: 2,
        })
        .unwrap();
}

#[cfg(feature = "coding")]
async fn wait_for_move(base: &str) -> reqwest::Response {
    client()
        .post(format!("{base}/api/linden/session/ses_move_recovery/wait"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap()
}

// Moving a conversation between folders is a coding feature.
#[cfg(feature = "coding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_recovers_lone_unclaimed_move_without_model_or_work_root_grant() {
    let temp = TempDir::new().unwrap();
    let source = temp.path().join("source");
    let target = temp.path().join("target");
    std::fs::create_dir(&source).unwrap();
    std::fs::create_dir(&target).unwrap();
    std::fs::write(target.join("private.txt"), b"not granted").unwrap();
    let database = temp.path().join("sessions.sqlite");
    seed_move_session(&database, &source);
    let (origin, posts) = fake_gateway().await;
    let data = temp.path().join("data");
    {
        let (_old, _) = launch(&database, &source, host_config(&origin), &data).await;
        persist_move_in_old_process(&database, &target);
    }
    let before = SessionStore::open(&database).unwrap();
    assert!(!before.has_execution_claim("ses_move_recovery").unwrap());
    assert_eq!(before.inbox("ses_move_recovery").unwrap().len(), 1);
    drop(before);

    for restart in 0..2 {
        let (_new, base) = launch(&database, &source, host_config(&origin), &data).await;
        assert_eq!(wait_for_move(&base).await.status(), StatusCode::NO_CONTENT);
        let response = client()
            .get(format!("{base}/api/linden/session/ses_move_recovery"))
            .basic_auth("linden", Some("fixture-password"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let info: Value = response.json().await.unwrap();
        assert_eq!(info["data"]["directory"], target.to_str().unwrap());
        let store = SessionStore::open(&database).unwrap();
        assert!(store.inbox("ses_move_recovery").unwrap().is_empty());
        assert!(store.messages("ses_move_recovery").unwrap().is_empty());
        assert!(store.latest_run("ses_move_recovery").unwrap().is_none());
        assert!(!store.has_execution_claim("ses_move_recovery").unwrap());
        drop(store);
        assert_eq!(posts.load(Ordering::SeqCst), 0, "restart {restart}");

        // A metadata move never signs a host work-root lease for the new
        // directory. Even an authenticated caller cannot read its file here.
        let query = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("location[directory]", target.to_str().unwrap())
            .finish();
        let response = client()
            .get(format!("{base}/api/linden/fs/read/private.txt?{query}"))
            .basic_auth("linden", Some("fixture-password"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }
}

// Moving a conversation between folders is a coding feature.
#[cfg(feature = "coding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_reports_invalid_unclaimed_move_without_replaying_model() {
    let temp = TempDir::new().unwrap();
    let source = temp.path().join("source");
    let target = temp.path().join("target");
    std::fs::create_dir(&source).unwrap();
    std::fs::create_dir(&target).unwrap();
    let database = temp.path().join("sessions.sqlite");
    seed_move_session(&database, &source);
    let (origin, posts) = fake_gateway().await;
    let data = temp.path().join("data");
    {
        let (_old, _) = launch(&database, &source, host_config(&origin), &data).await;
        persist_move_in_old_process(&database, &target);
    }
    std::fs::remove_dir(&target).unwrap();
    for _ in 0..2 {
        let (_new, base) = launch(&database, &source, host_config(&origin), &data).await;
        let response = tokio::time::timeout(Duration::from_secs(2), wait_for_move(&base))
            .await
            .expect("invalid move must report immediately");
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let diagnostic: Value = response.json().await.unwrap();
        assert!(diagnostic
            .to_string()
            .contains("destination is no longer valid"));
        let store = SessionStore::open(&database).unwrap();
        assert_eq!(
            store
                .get_session("ses_move_recovery")
                .unwrap()
                .unwrap()
                .directory,
            source.to_str().unwrap()
        );
        assert_eq!(store.inbox("ses_move_recovery").unwrap().len(), 1);
        assert!(store.latest_run("ses_move_recovery").unwrap().is_none());
        assert!(!store.has_execution_claim("ses_move_recovery").unwrap());
        drop(store);
        assert_eq!(posts.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_defers_move_when_earlier_queued_input_needs_model_work() {
    let temp = TempDir::new().unwrap();
    let source = temp.path().join("source");
    let target = temp.path().join("target");
    std::fs::create_dir(&source).unwrap();
    std::fs::create_dir(&target).unwrap();
    let database = temp.path().join("sessions.sqlite");
    seed_move_session(&database, &source);
    {
        let mut store = SessionStore::open(&database).unwrap();
        store
            .admit_inbox(AdmitInbox {
                id: "msg_queued_before_move".into(),
                session_id: "ses_move_recovery".into(),
                kind: InboxKind::User,
                payload: json!({"text":"work in the original directory"}),
                delivery: Delivery::Queue,
                now_ms: 2,
            })
            .unwrap();
        store
            .admit_inbox(AdmitInbox {
                id: "msg_move_after_queued_input".into(),
                session_id: "ses_move_recovery".into(),
                kind: InboxKind::Move,
                payload: json!({
                    "location":{"directory":target.to_str().unwrap()},
                    "projectID":ordinary_project_id(&target)
                }),
                delivery: Delivery::Queue,
                now_ms: 3,
            })
            .unwrap();
    }
    let (origin, posts) = fake_gateway().await;
    let (_new, _) = launch(
        &database,
        &source,
        host_config(&origin),
        &temp.path().join("data"),
    )
    .await;
    let store = SessionStore::open(&database).unwrap();
    assert_eq!(
        store
            .get_session("ses_move_recovery")
            .unwrap()
            .unwrap()
            .directory,
        source.to_str().unwrap()
    );
    assert_eq!(store.inbox("ses_move_recovery").unwrap().len(), 2);
    assert!(store.latest_run("ses_move_recovery").unwrap().is_none());
    assert!(!store.has_execution_claim("ses_move_recovery").unwrap());
    assert_eq!(posts.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_defers_unclaimed_move_while_descendant_keeps_old_claim() {
    let temp = TempDir::new().unwrap();
    let source = temp.path().join("source");
    let target = temp.path().join("target");
    std::fs::create_dir(&source).unwrap();
    std::fs::create_dir(&target).unwrap();
    let database = temp.path().join("sessions.sqlite");
    seed_move_session(&database, &source);
    {
        let mut store = SessionStore::open(&database).unwrap();
        seed(&mut store, "ses_child", Some("ses_move_recovery"), &source);
        store
            .admit_inbox(AdmitInbox {
                id: "msg_wait_for_child".into(),
                session_id: "ses_move_recovery".into(),
                kind: InboxKind::Move,
                payload: json!({
                    "location":{"directory":target.to_str().unwrap()},
                    "projectID":ordinary_project_id(&target)
                }),
                delivery: Delivery::Steer,
                now_ms: 2,
            })
            .unwrap();
        store
            .accept_run("ses_child", "run_child_before_crash", "dead-owner", 3)
            .unwrap();
        store.claim_execution("ses_child", 4).unwrap();
    }
    let (origin, posts) = fake_gateway().await;
    let (_new, _) = launch(
        &database,
        &source,
        host_config(&origin),
        &temp.path().join("data"),
    )
    .await;
    let store = SessionStore::open(&database).unwrap();
    assert_eq!(
        store
            .get_session("ses_move_recovery")
            .unwrap()
            .unwrap()
            .directory,
        source.to_str().unwrap()
    );
    assert_eq!(store.inbox("ses_move_recovery").unwrap().len(), 1);
    assert!(store.has_execution_claim("ses_child").unwrap());
    assert!(store.latest_run("ses_move_recovery").unwrap().is_none());
    assert_eq!(posts.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_does_not_replay_unmarked_ordinary_host_claim() {
    let temp = TempDir::new().unwrap();
    let project = temp.path().join("project");
    std::fs::create_dir(&project).unwrap();
    let database = temp.path().join("sessions.sqlite");
    let (origin, posts) = fake_gateway().await;
    let mut ordinary_host = SessionStore::open(&database).unwrap();
    seed(&mut ordinary_host, "ses_root", None, &project);
    enqueue(&mut ordinary_host, "ses_root", "msg_first");
    ordinary_host
        .accept_run("ses_root", "run_ordinary", "unmarked-host", 3)
        .unwrap();
    ordinary_host.claim_execution("ses_root", 4).unwrap();
    let before = ordinary_host.journal_since(None, 100).unwrap().cursor;

    let (_cli, _) = launch(
        &database,
        &project,
        host_config(&origin),
        &temp.path().join("data"),
    )
    .await;
    let mut store = SessionStore::open(&database).unwrap();
    assert_eq!(posts.load(Ordering::SeqCst), 0);
    assert_eq!(
        store
            .run("ses_root", "run_ordinary")
            .unwrap()
            .unwrap()
            .status,
        "accepted"
    );
    assert!(store.has_execution_claim("ses_root").unwrap());
    assert_eq!(store.recoverable_claims().unwrap()[0].resume_attempts, 0);
    assert!(store
        .journal_since(Some(&before), 100)
        .unwrap()
        .events
        .is_empty());
    drop(ordinary_host);
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replaced_sidecar_does_not_replay_a_still_live_old_cli_claim() {
    let temp = TempDir::new().unwrap();
    let project = temp.path().join("project");
    std::fs::create_dir(&project).unwrap();
    let database = temp.path().join("sessions.sqlite");
    let (origin, posts) = fake_gateway().await;
    let mut old_cli = ExclusiveDatabaseOwner::open(&database).unwrap();
    let old_id = old_cli.register_new_run_owner().unwrap();
    let old_store = old_cli.store_mut();
    seed(old_store, "ses_root", None, &project);
    enqueue(old_store, "ses_root", "msg_first");
    old_store
        .accept_run("ses_root", "run_old_live", &old_id, 3)
        .unwrap();
    old_store.claim_execution("ses_root", 4).unwrap();
    let before = old_store.journal_since(None, 100).unwrap().cursor;
    std::fs::remove_file(temp.path().join("sessions.sqlite.lock")).unwrap();

    let (_new_cli, _) = launch(
        &database,
        &project,
        host_config(&origin),
        &temp.path().join("data"),
    )
    .await;
    let mut store = SessionStore::open(&database).unwrap();
    assert_eq!(posts.load(Ordering::SeqCst), 0);
    assert_eq!(
        store
            .run("ses_root", "run_old_live")
            .unwrap()
            .unwrap()
            .status,
        "accepted"
    );
    assert!(store.has_execution_claim("ses_root").unwrap());
    assert_eq!(store.recoverable_claims().unwrap()[0].resume_attempts, 0);
    assert!(store
        .journal_since(Some(&before), 100)
        .unwrap()
        .events
        .is_empty());
    assert!(!old_cli.into_parts().0.is_current());
}
