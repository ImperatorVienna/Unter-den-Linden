// Work-session tests need the coding build; their helpers sit idle without it.
#![cfg_attr(not(feature = "coding"), allow(dead_code, unused_imports))]
use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::routing::post;
use axum::{Json, Router};
use base64::Engine;
use linden_feature_memory::{MemoryAction, MemoryStore};
use linden_model_adapter::ModelSettings;
use linden_protocol::TextProtocol;
use linden_server::{router, ModelRuntimeConfig, PreSessionWorkGrants, ServerState};
use linden_session_store::{CoreSessionMode, CreateSession, SessionStore};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicI64, Ordering},
    Arc, Mutex,
};
use std::time::Duration;
use tokio::net::TcpListener;
use tower::ServiceExt;

const SESSION: &str = "ses_instruction_runtime";

fn request(method: Method, path: &str, body: Option<Value>) -> Request<Body> {
    let auth = base64::engine::general_purpose::STANDARD.encode("linden:fixture-password");
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Basic {auth}"));
    let body = if let Some(body) = body {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
        Body::from(body.to_string())
    } else {
        Body::empty()
    };
    builder.body(body).unwrap()
}

async fn send(
    app: &Router,
    method: Method,
    path: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(request(method, path, body))
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 128 * 1024).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn gateway(requests: Arc<Mutex<Vec<Value>>>) -> String {
    let app = Router::new().route(
        "/v1/chat/completions",
        post(move |Json(input): Json<Value>| {
            let requests = requests.clone();
            async move {
                let call = {
                    let mut requests = requests.lock().unwrap();
                    requests.push(input);
                    requests.len()
                };
                let frame = json!({"choices":[{"delta":{"content":format!("fixture reply {call}")},"finish_reason":"stop"}]});
                (
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    Body::from(format!("data: {frame}\n\ndata: [DONE]\n\n")),
                )
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    origin
}

fn make_app(
    database: &Path,
    origin: &str,
    snapshot: &Value,
    config_directory: Option<&Path>,
) -> Router {
    make_app_with_clock(database, origin, snapshot, config_directory, None)
}

fn make_app_with_clock(
    database: &Path,
    origin: &str,
    snapshot: &Value,
    config_directory: Option<&Path>,
    clock: Option<Arc<AtomicI64>>,
) -> Router {
    let mut state = ServerState::new(
        SessionStore::open(database).unwrap(),
        "fixture-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_agent_snapshot(&snapshot.to_string())
    .unwrap()
    .with_memory_directory(database.parent().unwrap().join("memory"));
    if let Some(directory) = config_directory {
        state = state
            .with_agent_config_directory(directory.to_path_buf())
            .unwrap();
    }
    let mut model = ModelRuntimeConfig::new(
        origin,
        "fixture-local-token",
        ModelSettings {
            protocol: TextProtocol::ChatCompletions,
            model_id: "fixture-model".into(),
            system: vec!["FIXTURE_STATIC_SYSTEM".into()],
            tools: Vec::new(),
            max_output_tokens: Some(64),
        },
    )
    .unwrap()
    .with_tool_support(false)
    .with_context_limit(8_192)
    .unwrap()
    .with_output_limit(1_024)
    .unwrap()
    .with_auto_compaction(false);
    if let Some(clock) = clock {
        model = model.with_instruction_clock(move || clock.load(Ordering::SeqCst));
    }
    router(state.with_model(model))
}

async fn create_session(app: &Router, directory: &Path) {
    let (status, body) = send(
        app,
        Method::POST,
        "/api/linden/session",
        Some(json!({

            "id":SESSION,
            "location":{"directory":directory.to_string_lossy()}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

async fn turn(
    app: &Router,
    input_id: &str,
    expected_call: usize,
    requests: &Arc<Mutex<Vec<Value>>>,
) {
    turn_for(app, SESSION, input_id, expected_call, requests).await;
}

async fn turn_for(
    app: &Router,
    session_id: &str,
    input_id: &str,
    expected_call: usize,
    requests: &Arc<Mutex<Vec<Value>>>,
) {
    let (status, body) = send(
        app,
        Method::POST,
        &format!("/api/linden/session/{session_id}/inbox"),
        Some(json!({
            "id":input_id,
            "kind":"user",
            "payload":{"text":format!("prompt {expected_call}")},
            "delivery":"queue"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    run_queued(app, session_id, expected_call, requests).await;
}

async fn run_queued(
    app: &Router,
    session_id: &str,
    expected_call: usize,
    requests: &Arc<Mutex<Vec<Value>>>,
) {
    let (status, accepted) = send(
        app,
        Method::POST,
        &format!("/api/linden/session/{session_id}/turn"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{accepted}");
    let run = accepted["runID"].as_str().expect("accepted run ID");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let (status, result) = send(
            app,
            Method::GET,
            &format!("/api/linden/session/{session_id}/run/{run}"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{result}");
        match result["data"]["status"].as_str() {
            Some("completed") => break,
            Some("failed" | "cancelled" | "awaiting_request") => {
                panic!(
                    "turn did not complete: {result}; gateway={:?}",
                    requests.lock().unwrap()
                )
            }
            _ => {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "turn timed out: {result}"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }
    assert_eq!(requests.lock().unwrap().len(), expected_call);
}

fn system_with_marker(request: &Value, marker: &str) -> usize {
    request["messages"]
        .as_array()
        .expect("chat-completions messages")
        .iter()
        .filter(|message| {
            message["role"] == "system" && message["content"].to_string().contains(marker)
        })
        .count()
}

fn chronological_update_with_marker(request: &Value, marker: &str) -> usize {
    request["messages"]
        .as_array()
        .expect("chat-completions messages")
        .iter()
        .filter(|message| {
            message["role"] == "user"
                && message["content"].to_string().contains("<system-update>")
                && message["content"].to_string().contains(marker)
        })
        .count()
}

fn notice_count(database: &Path) -> usize {
    notice_count_for(database, SESSION)
}

fn notice_count_for(database: &Path, session_id: &str) -> usize {
    SessionStore::open(database)
        .unwrap()
        .messages(session_id)
        .unwrap()
        .iter()
        .filter(|message| {
            message.kind == "system" && message.body["linden_instruction_notice"] == 1
        })
        .count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn date_source_is_present_without_files_and_changes_only_on_new_local_day() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = gateway(requests.clone()).await;
    let first_ms = chrono::DateTime::parse_from_rfc3339("2026-11-16T12:00:00Z")
        .unwrap()
        .timestamp_millis();
    let clock = Arc::new(AtomicI64::new(first_ms));
    let app = make_app_with_clock(&database, &origin, &json!({}), None, Some(clock.clone()));
    create_session(&app, temp.path()).await;

    let local_date = |now_ms| {
        chrono::DateTime::<chrono::Utc>::from_timestamp_millis(now_ms)
            .unwrap()
            .with_timezone(&chrono::Local)
            .format("%a %b %-d %Y")
            .to_string()
    };
    let initial = format!("Today's date: {}", local_date(first_ms));
    turn(&app, "msg_date_first", 1, &requests).await;
    assert_eq!(
        system_with_marker(&requests.lock().unwrap()[0], &initial),
        1
    );
    assert_eq!(notice_count(&database), 0);

    clock.store(first_ms + 1, Ordering::SeqCst);
    turn(&app, "msg_date_same_day", 2, &requests).await;
    assert_eq!(
        system_with_marker(&requests.lock().unwrap()[1], &initial),
        1
    );
    assert_eq!(notice_count(&database), 0);

    let next_ms = first_ms + 48 * 60 * 60 * 1000;
    clock.store(next_ms, Ordering::SeqCst);
    let changed = format!("Today's date is now: {}", local_date(next_ms));
    turn(&app, "msg_date_new_day", 3, &requests).await;
    let requests = requests.lock().unwrap();
    assert_eq!(system_with_marker(&requests[2], &initial), 1);
    assert_eq!(chronological_update_with_marker(&requests[2], &changed), 1);
    assert_eq!(notice_count(&database), 1);
}

// Work folders and moves are coding features.
#[cfg(feature = "coding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn core_work_environment_tracks_lease_and_move_without_exposing_chat_location() {
    let temp = tempfile::tempdir().unwrap();
    let first = temp.path().join("first-work");
    let second = temp.path().join("second-work");
    let chat = temp.path().join("private-chat");
    for directory in [&first, &second, &chat] {
        std::fs::create_dir(directory).unwrap();
    }
    let database = temp.path().join("sessions.sqlite");
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = gateway(requests.clone()).await;
    let mut store = SessionStore::open(&database).unwrap();
    for (id, mode, directory, permissions) in [
        ("ses_env_work", CoreSessionMode::Work, &first, None),
        (
            "ses_env_denied",
            CoreSessionMode::Work,
            &first,
            Some(json!([
                {"action":"read","resource":"*.txt","effect":"allow"},
                {"action":"r?ad","resource":"*","effect":"deny"}
            ])),
        ),
        (
            "ses_env_partial",
            CoreSessionMode::Work,
            &first,
            Some(json!([
                {"action":"*","resource":"*","effect":"deny"},
                {"action":"read","resource":"*.txt","effect":"allow"}
            ])),
        ),
        ("ses_env_chat", CoreSessionMode::Chat, &chat, None),
    ] {
        store
            .create_core_session(
                CreateSession {
                    id: id.into(),
                    parent_id: None,
                    directory: Some(directory.to_str().unwrap().into()),
                    title: None,
                    permissions: None,
                    metadata: None,
                    now_ms: 1,
                },
                Some((
                    &linden_session_store::SessionWorkspace {
                        folders: if mode == CoreSessionMode::Work {
                            vec![directory.to_str().unwrap().to_owned()]
                        } else {
                            Vec::new()
                        },
                        ..Default::default()
                    },
                    &permissions.unwrap_or_else(|| json!([])),
                )),
            )
            .unwrap();
    }
    for id in ["ses_env_work", "ses_env_partial"] {
        store.switch_agent(id, "engineering", 1).unwrap();
    }
    drop(store);
    let grants = PreSessionWorkGrants::default();
    let callback_grants = grants.clone();
    let state = ServerState::new(
        SessionStore::open(&database).unwrap(),
        "fixture-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_pre_session_work_grants(grants.clone())
    .with_prompt_attachment_roots(move |session| {
        let directory = PathBuf::from(&session.directory);
        callback_grants
            .current_grant(&directory)
            .map(|_| vec![directory])
            .unwrap_or_default()
    });
    let model = ModelRuntimeConfig::new(
        &origin,
        "fixture-local-token",
        ModelSettings {
            protocol: TextProtocol::ChatCompletions,
            model_id: "fixture-model".into(),
            system: Vec::new(),
            tools: Vec::new(),
            max_output_tokens: Some(64),
        },
    )
    .unwrap()
    .with_tool_support(false)
    .with_auto_compaction(false);
    let app = router(state.with_model(model));

    let (status, body) = send(
        &app,
        Method::POST,
        "/api/linden/session/ses_env_work/turn",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(requests.lock().unwrap().is_empty());

    let _first_grant = grants.grant(&first).unwrap();
    let _second_grant = grants.grant(&second).unwrap();
    turn_for(&app, "ses_env_work", "msg_env_work_first", 1, &requests).await;
    {
        let seen = requests.lock().unwrap();
        assert_eq!(
            system_with_marker(&seen[0], &format!("Working directory: {}", first.display())),
            1
        );
    }

    let (status, moved) = send(
        &app,
        Method::PUT,
        "/api/linden/session/ses_env_work/workspace",
        Some(json!({"folders":[first, second],"current":second})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{moved}");
    turn_for(&app, "ses_env_work", "msg_env_work_second", 2, &requests).await;
    {
        let seen = requests.lock().unwrap();
        // The prompt the provider already saw stays as it was; the move is
        // an appended notice that replaces the earlier environment.
        assert_eq!(
            system_with_marker(&seen[1], &format!("Working directory: {}", first.display())),
            1
        );
        assert_eq!(
            chronological_update_with_marker(
                &seen[1],
                &format!("Working directory: {}", second.display())
            ),
            1
        );
        assert_eq!(
            chronological_update_with_marker(&seen[1], "The environment changed."),
            1
        );
    }

    turn_for(&app, "ses_env_chat", "msg_env_chat", 3, &requests).await;
    {
        let seen = requests.lock().unwrap();
        assert_eq!(system_with_marker(&seen[2], "Working directory:"), 0);
        assert!(!seen[2].to_string().contains(chat.to_str().unwrap()));
    }

    turn_for(&app, "ses_env_denied", "msg_env_denied", 4, &requests).await;
    {
        let seen = requests.lock().unwrap();
        assert_eq!(system_with_marker(&seen[3], "Working directory:"), 0);
    }
    turn_for(&app, "ses_env_partial", "msg_env_partial", 5, &requests).await;
    {
        let seen = requests.lock().unwrap();
        assert_eq!(
            system_with_marker(&seen[4], &format!("Working directory: {}", first.display())),
            1
        );
    }
}

#[cfg(feature = "coding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn chat_agent_with_a_folder_does_not_require_a_work_lease() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&database).unwrap();
    store
        .create_core_session(
            CreateSession {
                id: "ses_chat_with_folder".into(),
                parent_id: None,
                directory: Some(temp.path().to_string_lossy().into_owned()),
                title: None,
                permissions: None,
                metadata: None,
                now_ms: 1,
            },
            Some((
                &linden_session_store::SessionWorkspace {
                    folders: vec![temp.path().to_string_lossy().into_owned()],
                    ..Default::default()
                },
                &json!([]),
            )),
        )
        .unwrap();
    drop(store);
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = gateway(requests.clone()).await;
    let app = make_app(&database, &origin, &json!({}), None);
    turn_for(
        &app,
        "ses_chat_with_folder",
        "msg_chat_with_folder",
        1,
        &requests,
    )
    .await;
    assert_eq!(
        system_with_marker(&requests.lock().unwrap()[0], "Working directory:"),
        0
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn trusted_file_baseline_change_and_restart_keep_one_chronological_notice() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let instruction = temp.path().join("trusted-instructions.md");
    std::fs::write(&instruction, "TRUSTED_INITIAL_INSTRUCTION").unwrap();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = gateway(requests.clone()).await;
    let snapshot = json!({"instructions":[instruction]});
    let app = make_app(&database, &origin, &snapshot, None);
    create_session(&app, temp.path()).await;

    turn(&app, "msg_instruction_first", 1, &requests).await;
    {
        let requests = requests.lock().unwrap();
        assert_eq!(
            system_with_marker(&requests[0], "TRUSTED_INITIAL_INSTRUCTION"),
            1
        );
        assert_eq!(
            system_with_marker(&requests[0], "TRUSTED_CHANGED_INSTRUCTION"),
            0
        );
    }
    assert_eq!(
        notice_count(&database),
        0,
        "first observation is an epoch baseline"
    );
    assert_eq!(
        SessionStore::open(&database)
            .unwrap()
            .instruction_epoch_initial_values(SESSION)
            .unwrap()
            .unwrap()
            .len(),
        // agent, environment, instruction files, date, memory access policy;
        // this model takes no tools, so none are declared
        5
    );

    std::fs::write(&instruction, "TRUSTED_CHANGED_INSTRUCTION").unwrap();
    turn(&app, "msg_instruction_second", 2, &requests).await;
    {
        let requests = requests.lock().unwrap();
        assert_eq!(
            system_with_marker(&requests[1], "TRUSTED_INITIAL_INSTRUCTION"),
            1
        );
        assert_eq!(
            chronological_update_with_marker(&requests[1], "TRUSTED_CHANGED_INSTRUCTION"),
            1
        );
    }
    assert_eq!(notice_count(&database), 1);
    let messages = SessionStore::open(&database)
        .unwrap()
        .messages(SESSION)
        .unwrap();
    let notice = messages
        .iter()
        .find(|message| message.body["linden_instruction_notice"] == 1)
        .unwrap();
    assert_eq!(notice.kind, "system");
    assert!(notice.body["text"]
        .as_str()
        .unwrap()
        .contains("TRUSTED_CHANGED_INSTRUCTION"));

    drop(app);
    let app = make_app(&database, &origin, &snapshot, None);
    turn(&app, "msg_instruction_after_restart", 3, &requests).await;
    let requests = requests.lock().unwrap();
    assert_eq!(
        system_with_marker(&requests[2], "TRUSTED_INITIAL_INSTRUCTION"),
        1
    );
    assert_eq!(
        chronological_update_with_marker(&requests[2], "TRUSTED_CHANGED_INSTRUCTION"),
        1
    );
    assert_eq!(
        notice_count(&database),
        1,
        "unchanged file does not replay notice"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removing_native_memory_never_replays_deleted_content() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let memory = MemoryStore::new(temp.path().join("memory"));
    let saved = memory
        .action(
            MemoryAction::Add {
                title: "Rule".into(),
                text: "HOST_MEMORY_BEFORE_REMOVAL".into(),
            },
            1,
        )
        .unwrap();
    let id = saved.data[0].item.id.clone();
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = gateway(requests.clone()).await;
    let app = make_app(&database, &origin, &json!({}), None);
    create_session(&app, temp.path()).await;
    turn(&app, "msg_memory_first", 1, &requests).await;
    assert_eq!(
        system_with_marker(&requests.lock().unwrap()[0], "HOST_MEMORY_BEFORE_REMOVAL"),
        0
    );
    assert_eq!(
        system_with_marker(&requests.lock().unwrap()[0], "linden_memory_lookup"),
        1
    );
    assert_eq!(notice_count(&database), 0);

    memory.action(MemoryAction::Remove { id }, 2).unwrap();
    turn(&app, "msg_memory_second", 2, &requests).await;
    let requests = requests.lock().unwrap();
    assert_eq!(
        system_with_marker(&requests[1], "HOST_MEMORY_BEFORE_REMOVAL"),
        0,
        "a removed source cannot retain its former baseline authority"
    );
    assert!(!requests[1]["messages"]
        .to_string()
        .contains("no longer applies"));
    assert_eq!(notice_count(&database), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fork_inherits_current_instruction_once_and_keeps_old_notice_for_display() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let instruction = temp.path().join("trusted-instructions.md");
    std::fs::write(&instruction, "FORK_BASELINE_OLD").unwrap();
    let snapshot = json!({"instructions":[instruction]});
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = gateway(requests.clone()).await;
    let app = make_app(&database, &origin, &snapshot, None);
    create_session(&app, temp.path()).await;
    turn(&app, "msg_fork_first", 1, &requests).await;
    std::fs::write(&instruction, "FORK_BASELINE_CURRENT").unwrap();
    turn(&app, "msg_fork_second", 2, &requests).await;
    assert_eq!(notice_count(&database), 1);

    let (status, forked) = send(
        &app,
        Method::POST,
        &format!("/api/linden/session/{SESSION}/fork"),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{forked}");
    let child = forked["data"]["id"].as_str().unwrap().to_owned();
    assert_eq!(
        notice_count_for(&database, &child),
        1,
        "display history is copied"
    );
    turn_for(&app, &child, "msg_fork_child_first", 3, &requests).await;
    {
        let requests = requests.lock().unwrap();
        assert_eq!(system_with_marker(&requests[2], "FORK_BASELINE_OLD"), 0);
        assert_eq!(system_with_marker(&requests[2], "FORK_BASELINE_CURRENT"), 1);
        assert_eq!(
            chronological_update_with_marker(&requests[2], "FORK_BASELINE_CURRENT"),
            0,
            "inherited baseline must not replay a copied notice"
        );
    }
    assert_eq!(notice_count_for(&database, &child), 1);

    drop(app);
    let app = make_app(&database, &origin, &snapshot, None);
    turn_for(&app, &child, "msg_fork_child_restarted", 4, &requests).await;
    let requests = requests.lock().unwrap();
    assert_eq!(system_with_marker(&requests[3], "FORK_BASELINE_CURRENT"), 1);
    assert_eq!(
        chronological_update_with_marker(&requests[3], "FORK_BASELINE_CURRENT"),
        0
    );
    assert_eq!(notice_count_for(&database, &child), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compaction_freezes_latest_instruction_and_restart_does_not_replay_notice() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let instruction = temp.path().join("trusted-instructions.md");
    std::fs::write(&instruction, "COMPACT_BASELINE_OLD").unwrap();
    let snapshot = json!({"instructions":[instruction]});
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = gateway(requests.clone()).await;
    let app = make_app(&database, &origin, &snapshot, None);
    create_session(&app, temp.path()).await;
    turn(&app, "msg_compact_first", 1, &requests).await;
    std::fs::write(&instruction, "COMPACT_BASELINE_CURRENT").unwrap();
    turn(&app, "msg_compact_second", 2, &requests).await;
    assert_eq!(notice_count(&database), 1);

    let (status, queued) = send(
        &app,
        Method::POST,
        &format!("/api/linden/session/{SESSION}/inbox"),
        Some(
            json!({"id":"msg_compact_control","kind":"compaction","payload":{},"delivery":"steer"}),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{queued}");
    run_queued(&app, SESSION, 3, &requests).await;
    let store = SessionStore::open(&database).unwrap();
    let history = store.messages(SESSION).unwrap();
    assert_eq!(
        history
            .iter()
            .filter(|item| item.kind == "compaction")
            .count(),
        1
    );
    assert_eq!(notice_count(&database), 1, "raw history remains available");
    let initial = store
        .instruction_epoch_initial_values(SESSION)
        .unwrap()
        .unwrap();
    assert!(initial
        .values()
        .any(|value| value.as_array().is_some_and(|files| files
            .iter()
            .any(|file| file["content"] == "COMPACT_BASELINE_CURRENT"))));
    drop(store);

    drop(app);
    let app = make_app(&database, &origin, &snapshot, None);
    turn(&app, "msg_compact_after_restart", 4, &requests).await;
    let requests = requests.lock().unwrap();
    assert_eq!(system_with_marker(&requests[3], "COMPACT_BASELINE_OLD"), 0);
    assert_eq!(
        system_with_marker(&requests[3], "COMPACT_BASELINE_CURRENT"),
        1
    );
    assert_eq!(
        chronological_update_with_marker(&requests[3], "COMPACT_BASELINE_CURRENT"),
        0,
        "the checkpoint folded the earlier notice into the baseline"
    );
    assert_eq!(notice_count(&database), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reverting_changed_turn_removes_notice_and_reestablishes_current_baseline() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let instruction = temp.path().join("trusted-instructions.md");
    std::fs::write(&instruction, "REVERT_BASELINE_OLD").unwrap();
    let snapshot = json!({"instructions":[instruction]});
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = gateway(requests.clone()).await;
    let app = make_app(&database, &origin, &snapshot, None);
    create_session(&app, temp.path()).await;
    turn(&app, "msg_revert_first", 1, &requests).await;
    std::fs::write(&instruction, "REVERT_BASELINE_CURRENT").unwrap();
    turn(&app, "msg_revert_second", 2, &requests).await;
    assert_eq!(notice_count(&database), 1);

    let (status, staged) = send(
        &app,
        Method::POST,
        &format!("/api/linden/session/{SESSION}/revert/stage"),
        Some(json!({"messageID":"msg_revert_second","files":false})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{staged}");
    let (status, committed) = send(
        &app,
        Method::POST,
        &format!("/api/linden/session/{SESSION}/revert/commit"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{committed}");
    assert_eq!(notice_count(&database), 0);
    assert!(SessionStore::open(&database)
        .unwrap()
        .instruction_state(SESSION)
        .unwrap()
        .is_none());

    drop(app);
    let app = make_app(&database, &origin, &snapshot, None);
    turn(&app, "msg_revert_after_restart", 3, &requests).await;
    let requests = requests.lock().unwrap();
    assert_eq!(system_with_marker(&requests[2], "REVERT_BASELINE_OLD"), 0);
    assert_eq!(
        system_with_marker(&requests[2], "REVERT_BASELINE_CURRENT"),
        1
    );
    assert_eq!(
        chronological_update_with_marker(&requests[2], "REVERT_BASELINE_CURRENT"),
        0
    );
    assert_eq!(notice_count(&database), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn api_instruction_entries_flow_through_steps_restart_and_fork() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = gateway(requests.clone()).await;
    let app = make_app(&database, &origin, &json!({}), None);
    create_session(&app, temp.path()).await;
    let base = format!("/api/linden/session/{SESSION}/instructions/entries");
    let policy = format!("{base}/review-notes");
    let metrics = format!("/api/linden/session/{SESSION}/instructions/entries/metrics");

    let (status, body) = send(&app, Method::PUT, &policy, Some(json!({"value":"alpha"}))).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    let (status, body) = send(
        &app,
        Method::PUT,
        &metrics,
        Some(json!({"value":{"rate":1.5}})),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    let (status, listed) = send(&app, Method::GET, &base, None).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(
        listed["data"],
        json!([
            {"key":"metrics","value":{"rate":1.5}},
            {"key":"review-notes","value":"alpha"}
        ])
    );

    turn(&app, "msg_entry_first", 1, &requests).await;
    {
        let seen = requests.lock().unwrap();
        let initial = seen[0]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|message| message["role"] == "system")
            .map(|message| message["content"].as_str().unwrap_or_default())
            .collect::<Vec<_>>()
            .join("\n");
        assert!(initial.contains("<context key=\"review-notes\">\nalpha\n</context>"));
        assert!(initial.contains("<context key=\"metrics\">"));
        assert!(
            initial.find("<context key=\"metrics\">").unwrap()
                < initial.find("<context key=\"review-notes\">").unwrap()
        );
        assert!(!initial.contains("key=\"api/"));
    }
    assert_eq!(notice_count(&database), 0);

    let (status, body) = send(&app, Method::PUT, &policy, Some(json!({"value":"alpha"}))).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    turn(&app, "msg_entry_noop", 2, &requests).await;
    assert_eq!(notice_count(&database), 0);

    let (status, body) = send(&app, Method::PUT, &policy, Some(json!({"value":"beta"}))).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    turn(&app, "msg_entry_changed", 3, &requests).await;
    {
        let seen = requests.lock().unwrap();
        assert_eq!(
            chronological_update_with_marker(
                &seen[2],
                "The context under \\\"review-notes\\\" changed"
            ),
            1
        );
        assert_eq!(
            chronological_update_with_marker(
                &seen[2],
                "&lt;context key=\\\"review-notes\\\"&gt;\\nbeta"
            ),
            1
        );
    }
    assert_eq!(notice_count(&database), 1);

    let (status, body) = send(&app, Method::DELETE, &policy, None).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    let (status, listed) = send(&app, Method::GET, &base, None).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(
        listed["data"],
        json!([{"key":"metrics","value":{"rate":1.5}}])
    );
    turn(&app, "msg_entry_removed", 4, &requests).await;
    {
        let seen = requests.lock().unwrap();
        assert_eq!(
            chronological_update_with_marker(
                &seen[3],
                "The context under \\\"review-notes\\\" no longer applies. Disregard it."
            ),
            1
        );
    }
    assert_eq!(notice_count(&database), 2);

    let (status, body) = send(&app, Method::DELETE, &policy, None).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    turn(&app, "msg_entry_removed_noop", 5, &requests).await;
    assert_eq!(notice_count(&database), 2);

    let (status, forked) = send(
        &app,
        Method::POST,
        &format!("/api/linden/session/{SESSION}/fork"),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{forked}");
    let child = forked["data"]["id"].as_str().unwrap().to_owned();
    let child_base = format!("/api/linden/session/{child}/instructions/entries");
    let (status, listed) = send(&app, Method::GET, &child_base, None).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(
        listed["data"],
        json!([{"key":"metrics","value":{"rate":1.5}}])
    );
    turn_for(&app, &child, "msg_entry_fork", 6, &requests).await;
    {
        let seen = requests.lock().unwrap();
        assert_eq!(system_with_marker(&seen[5], "review-notes"), 0);
        assert_eq!(system_with_marker(&seen[5], "metrics"), 1);
    }
    assert_eq!(notice_count_for(&database, &child), 2);

    let (status, body) = send(&app, Method::PUT, &policy, Some(json!({"value":null}))).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    let (status, listed) = send(&app, Method::GET, &base, None).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(
        listed["data"][1],
        json!({"key":"review-notes","value":null})
    );
    turn(&app, "msg_entry_null", 7, &requests).await;
    {
        let seen = requests.lock().unwrap();
        assert_eq!(
            chronological_update_with_marker(
                &seen[6],
                "&lt;context key=\\\"review-notes\\\"&gt;\\nnull\\n&lt;/context&gt;"
            ),
            1
        );
    }
    assert_eq!(notice_count(&database), 3);

    drop(app);
    let app = make_app(&database, &origin, &json!({}), None);
    turn(&app, "msg_entry_restarted", 8, &requests).await;
    assert_eq!(
        notice_count(&database),
        3,
        "restart must not replay an entry change"
    );
    let (status, listed) = send(&app, Method::GET, &base, None).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(
        listed["data"][1],
        json!({"key":"review-notes","value":null})
    );
}

#[tokio::test]
async fn api_instruction_entry_http_validates_required_value_key_size_and_work_lease() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = gateway(requests).await;
    let app = make_app(&database, &origin, &json!({}), None);
    create_session(&app, temp.path()).await;
    let base = format!("/api/linden/session/{SESSION}/instructions/entries");

    let (status, _) = send(
        &app,
        Method::PUT,
        &format!("{base}/missing"),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = send(
        &app,
        Method::PUT,
        &format!("{base}/BadKey"),
        Some(json!({"value":"x"})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, body) = send(
        &app,
        Method::PUT,
        &format!("{base}/large"),
        Some(json!({"value":"x".repeat(262_144)})),
    )
    .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{body}");
    assert_eq!(body["_tag"], "InstructionEntryValueTooLargeError");
    let (status, listed) = send(&app, Method::GET, &base, None).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["data"], json!([]));

    SessionStore::open(&database)
        .unwrap()
        .create_core_session(
            CreateSession {
                id: "ses_entry_work".into(),
                parent_id: None,
                directory: Some(temp.path().to_str().unwrap().into()),
                title: None,
                permissions: None,
                metadata: None,
                now_ms: 1,
            },
            Some((
                &linden_session_store::SessionWorkspace {
                    folders: vec![String::from(temp.path().to_str().unwrap())],
                    ..Default::default()
                },
                &serde_json::json!([]),
            )),
        )
        .unwrap();
    let work = "/api/linden/session/ses_entry_work/instructions/entries/work-note";
    let (status, _) = send(&app, Method::PUT, work, Some(json!({"value":"private"}))).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);

    let grants = PreSessionWorkGrants::default();
    let active_lease = grants.grant(temp.path()).unwrap();
    let callback_grants = grants.clone();
    let state = ServerState::new(
        SessionStore::open(&database).unwrap(),
        "fixture-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_pre_session_work_grants(grants)
    .with_prompt_attachment_roots(move |session| {
        let root = PathBuf::from(&session.directory);
        callback_grants
            .current_grant(&root)
            .map(|_| vec![root])
            .unwrap_or_default()
    });
    let leased_app = router(state);
    let (status, body) = send(
        &leased_app,
        Method::PUT,
        work,
        Some(json!({"value":"leased"})),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    drop(active_lease);
    let (status, _) = send(
        &leased_app,
        Method::GET,
        "/api/linden/session/ses_entry_work/instructions/entries",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
}

fn tool_names(request: &Value) -> std::collections::BTreeSet<String> {
    request["tools"]
        .as_array()
        .map(|tools| {
            tools
                .iter()
                .filter_map(|tool| tool["function"]["name"].as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

/// A mode switch starts a fresh instruction epoch (`switch_agent`): the next
/// request declares only the new mode's tools instead of keeping the earlier
/// mode's tools in an append-only set.
#[cfg(feature = "coding")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_mode_switch_declares_only_the_new_modes_tools() {
    let temp = tempfile::tempdir().unwrap();
    let work = temp.path().join("work");
    std::fs::create_dir(&work).unwrap();
    let database = temp.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&database).unwrap();
    store
        .create_core_session(
            CreateSession {
                id: SESSION.into(),
                parent_id: None,
                directory: Some(work.to_str().unwrap().into()),
                title: None,
                permissions: None,
                metadata: None,
                now_ms: 1,
            },
            Some((
                &linden_session_store::SessionWorkspace {
                    folders: vec![work.to_str().unwrap().to_owned()],
                    ..Default::default()
                },
                &json!([]),
            )),
        )
        .unwrap();
    store.switch_agent(SESSION, "engineering", 1).unwrap();
    drop(store);
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = gateway(requests.clone()).await;
    let grants = PreSessionWorkGrants::default();
    let callback_grants = grants.clone();
    let state = ServerState::new(
        SessionStore::open(&database).unwrap(),
        "fixture-password".into(),
        "http://127.0.0.1:0".into(),
    )
    .unwrap()
    .with_agent_snapshot("{}")
    .unwrap()
    .with_pre_session_work_grants(grants.clone())
    .with_prompt_attachment_roots(move |session| {
        let directory = PathBuf::from(&session.directory);
        callback_grants
            .current_grant(&directory)
            .map(|_| vec![directory])
            .unwrap_or_default()
    });
    let model = ModelRuntimeConfig::new(
        &origin,
        "fixture-local-token",
        ModelSettings {
            protocol: TextProtocol::ChatCompletions,
            model_id: "fixture-model".into(),
            system: Vec::new(),
            tools: Vec::new(),
            max_output_tokens: Some(64),
        },
    )
    .unwrap()
    .with_tool_support(true)
    .with_auto_compaction(false);
    let app = router(state.with_model(model));
    let _grant = grants.grant(&work).unwrap();
    let switch = |agent: &'static str| {
        let app = app.clone();
        async move {
            let (status, body) = send(
                &app,
                Method::POST,
                &format!("/api/linden/session/{SESSION}/agent"),
                Some(json!({"agent": agent})),
            )
            .await;
            assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
        }
    };

    turn(&app, "msg_switch_engineering", 1, &requests).await;
    switch("chat").await;
    turn(&app, "msg_switch_chat", 2, &requests).await;
    switch("engineering").await;
    turn(&app, "msg_switch_back", 3, &requests).await;

    let seen = requests.lock().unwrap();
    let (engineering, chat, back) = (
        tool_names(&seen[0]),
        tool_names(&seen[1]),
        tool_names(&seen[2]),
    );
    assert!(engineering.contains("subagent"), "{engineering:?}");
    assert!(!chat.contains("subagent"), "{chat:?}");
    assert!(chat.is_subset(&engineering) && chat.len() < engineering.len());
    let request = seen[1].to_string();
    assert!(!request.contains("declared but unavailable"), "{request}");
    assert!(!request.contains("The active agent is now"), "{request}");
    // Switching back is a fresh epoch too: no notice, Engineering's tools again.
    assert_eq!(back, engineering);
    let request = seen[2].to_string();
    assert!(!request.contains("The active agent is now"), "{request}");
}

/// A conversation whose mode no longer exists shows and runs as Chat, and
/// keeps Chat from then on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_conversation_in_a_mode_that_no_longer_exists_falls_back_to_chat() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("sessions.sqlite");
    let mut store = SessionStore::open(&database).unwrap();
    store
        .create_core_session(
            CreateSession {
                id: SESSION.into(),
                parent_id: None,
                directory: Some(temp.path().to_string_lossy().into_owned()),
                title: None,
                permissions: None,
                metadata: None,
                now_ms: 1,
            },
            Some((
                &linden_session_store::SessionWorkspace::default(),
                &json!([]),
            )),
        )
        .unwrap();
    store.switch_agent(SESSION, "retired", 1).unwrap();
    drop(store);
    let requests = Arc::new(Mutex::new(Vec::new()));
    let origin = gateway(requests.clone()).await;
    let app = make_app(&database, &origin, &json!({}), None);
    let (status, session) = send(
        &app,
        Method::GET,
        &format!("/api/linden/session/{SESSION}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{session}");
    assert_eq!(session["data"]["agent"], "chat");
    turn(&app, "msg_retired_mode", 1, &requests).await;
    let state = SessionStore::open(&database)
        .unwrap()
        .session_state(SESSION)
        .unwrap();
    assert_eq!(state.agent.as_deref(), Some("chat"));
}
