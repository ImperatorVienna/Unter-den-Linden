use axum::body::Body;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{json, Value};
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_models_are_discovered_and_routed_without_cloud_fallback() {
    let local_posts = Arc::new(AtomicUsize::new(0));
    let cloud_posts = Arc::new(AtomicUsize::new(0));
    let local_online = Arc::new(AtomicBool::new(true));
    let local_mode = Arc::new(AtomicUsize::new(0));
    let mock = Router::new()
        .route(
            "/local/v1/models",
            get({
                let local_online = local_online.clone();
                move |headers: HeaderMap| {
                    let local_online = local_online.clone();
                    async move {
                        assert_eq!(headers[header::AUTHORIZATION], "Bearer local-secret");
                        if !local_online.load(Ordering::SeqCst) {
                            return StatusCode::SERVICE_UNAVAILABLE.into_response();
                        }
                        Json(json!({"data":[
                            {"id":"qwen3-1.7b-q8","name":"Qwen local","category":"text_generation",
                             "provider":"local","protocol":"chat_completions","context_limit":16384,
                             "output_limit":4096,"tools":true,"input_modalities":["text"],"component_ready":true},
                            {"id":"not-ready","name":"Not ready","category":"text_generation",
                             "provider":"local","protocol":"chat_completions","context_limit":16384,
                             "output_limit":4096,"tools":true,"input_modalities":["text"],"component_ready":false}
                        ]})).into_response()
                    }
                }
            }),
        )
        .route(
            "/local/v1/chat/completions",
            post({
                let local_posts = local_posts.clone();
                let local_mode = local_mode.clone();
                move |headers: HeaderMap, Json(body): Json<Value>| {
                    let local_posts = local_posts.clone();
                    let local_mode = local_mode.clone();
                    async move {
                        assert_eq!(headers[header::AUTHORIZATION], "Bearer local-secret");
                        assert_eq!(body["model"], "qwen3-1.7b-q8");
                        local_posts.fetch_add(1, Ordering::SeqCst);
                        match local_mode.load(Ordering::SeqCst) {
                            1 => (
                                StatusCode::BAD_GATEWAY,
                                [("x-should-retry", "false")],
                                Json(json!({"error":{"type":"local_engine_failed","message":"local_engine_failed"}})),
                            ).into_response(),
                            2 => (
                                StatusCode::BAD_REQUEST,
                                Json(json!({"error":{"type":"exceed_context_size_error","message":"the request exceeds the available context size"}})),
                            ).into_response(),
                            _ => (
                                [(header::CONTENT_TYPE, "text/event-stream")],
                                Body::from(concat!(
                                    "data: {\"choices\":[{\"delta\":{\"content\":\"local answer\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":5,\"total_tokens\":15}}\n\n",
                                    "data: [DONE]\n\n"
                                )),
                            ).into_response(),
                        }
                    }
                }
            }),
        )
        .route(
            "/v1/models",
            get(|| async {
                Json(json!({"data":[{"id":"linden-preview","name":"Preview","category":"text_generation","provider":"linden","protocol":"chat_completions","context_limit":32768,"output_limit":4096,"tools":true,"input_modalities":["text"]}]}))
            }),
        )
        .route(
            "/v1/chat/completions",
            post({
                let cloud_posts = cloud_posts.clone();
                move |headers: HeaderMap, Json(body): Json<Value>| {
                    let cloud_posts = cloud_posts.clone();
                    async move {
                        assert_eq!(headers[header::AUTHORIZATION], "Bearer cloud-secret");
                        assert_eq!(body["model"], "linden-preview");
                        cloud_posts.fetch_add(1, Ordering::SeqCst);
                        (
                            [(header::CONTENT_TYPE, "text/event-stream")],
                            Body::from(concat!(
                                "data: {\"choices\":[{\"delta\":{\"content\":\"cloud answer\"},\"finish_reason\":\"stop\"}]}\n\n",
                                "data: [DONE]\n\n"
                            )),
                        )
                    }
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });

    let temp = TempDir::new().unwrap();
    let project = temp.path().join("project");
    std::fs::create_dir(&project).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_linden-core"))
        .args([
            "serve",
            "--hostname",
            "127.0.0.1",
            "--port",
            "0",
            "--model-origin",
            &proxy,
            "--model-id",
            "linden-preview",
            "--model-protocol",
            "chat_completions",
            "--local-model-origin",
            &proxy,
        ])
        .current_dir(&project)
        .env("XDG_DATA_HOME", temp.path().join("data"))
        .env("LINDEN_HTTP_PASSWORD", "local-fixture-password")
        .env("LINDEN_MODEL_BEARER", "cloud-secret")
        .env("LINDEN_LOCAL_MODEL_BEARER", "local-secret")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let _child = ChildGuard(child);
    let line = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::task::spawn_blocking(move || {
            let mut line = String::new();
            BufReader::new(stdout).read_line(&mut line).unwrap();
            line
        }),
    )
    .await
    .unwrap()
    .unwrap();
    let base = line
        .trim()
        .strip_prefix("linden-core listening on ")
        .expect("host model configuration starts server");
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    let listed = client
        .get(format!("{base}/api/linden/model"))
        .basic_auth("linden", Some("local-fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(listed.status(), StatusCode::OK);
    let listed: Value = listed.json().await.unwrap();
    let models = listed["data"].as_array().unwrap();
    assert!(models
        .iter()
        .any(|model| model["providerID"] == "local" && model["modelID"] == "qwen3-1.7b-q8"));
    assert!(!models.iter().any(|model| model["modelID"] == "not-ready"));

    let missing_session = client
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some("local-fixture-password"))
        .json(&json!({"id":"ses_missing_local","location":{"directory":project}}))
        .send()
        .await
        .unwrap();
    assert_eq!(missing_session.status(), StatusCode::OK);
    let missing = client
        .post(format!("{base}/api/linden/session/ses_missing_local/model"))
        .basic_auth("linden", Some("local-fixture-password"))
        .json(&json!({"id":"not-ready","providerID":"local"}))
        .send()
        .await
        .unwrap();
    // A local model the service does not list is a model outside the catalog.
    assert_eq!(missing.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(local_posts.load(Ordering::SeqCst), 0);

    let created = client
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some("local-fixture-password"))
        .json(&json!({"id":"ses_local","location":{"directory":project}}))
        .send()
        .await
        .unwrap();
    let created_status = created.status();
    let created_body = created.text().await.unwrap();
    assert_eq!(created_status, StatusCode::OK, "{created_body}");
    let selected = client
        .post(format!("{base}/api/linden/session/ses_local/model"))
        .basic_auth("linden", Some("local-fixture-password"))
        .json(&json!({"id":"qwen3-1.7b-q8","providerID":"local"}))
        .send()
        .await
        .unwrap();
    assert_eq!(selected.status(), StatusCode::OK);
    let prompt = client
        .post(format!("{base}/api/linden/session/ses_local/prompt"))
        .basic_auth("linden", Some("local-fixture-password"))
        .json(&json!({"id":"msg_local_input","text":"hello"}))
        .send()
        .await
        .unwrap();
    assert_eq!(prompt.status(), StatusCode::OK);
    let mut assistant = None;
    for _ in 0..200 {
        let response = client
            .get(format!("{base}/api/linden/session/ses_local/message"))
            .basic_auth("linden", Some("local-fixture-password"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = response.json().await.unwrap();
        if let Some(message) = body["data"]
            .as_array()
            .and_then(|items| items.iter().find(|item| item["kind"] == "assistant"))
        {
            assistant = Some(message.clone());
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let assistant = assistant.expect("local model response persisted");
    assert_eq!(assistant["body"]["parts"][0]["text"], "local answer");
    assert_eq!(assistant["body"]["executor"]["model_id"], "qwen3-1.7b-q8");
    assert_eq!(assistant["body"]["executor"]["provider_id"], "local");
    assert_eq!(local_posts.load(Ordering::SeqCst), 1);
    assert_eq!(cloud_posts.load(Ordering::SeqCst), 0);

    local_mode.store(1, Ordering::SeqCst);
    let crash_prompt = client
        .post(format!("{base}/api/linden/session/ses_local/prompt"))
        .basic_auth("linden", Some("local-fixture-password"))
        .json(&json!({"id":"msg_local_crash","text":"again"}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        crash_prompt.status(),
        StatusCode::OK,
        "{}",
        crash_prompt.text().await.unwrap()
    );
    for _ in 0..200 {
        let latest: Value = client
            .get(format!("{base}/api/linden/session/ses_local/run/latest"))
            .basic_auth("linden", Some("local-fixture-password"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if latest["data"]["status"] == "failed" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let after_failure = client
        .get(format!("{base}/api/linden/session/ses_local"))
        .basic_auth("linden", Some("local-fixture-password"))
        .send()
        .await
        .unwrap();
    let after_failure_status = after_failure.status();
    let after_failure_body = after_failure.text().await.unwrap();
    assert_eq!(after_failure_status, StatusCode::OK, "{after_failure_body}");
    local_mode.store(2, Ordering::SeqCst);
    let switch = client
        .post(format!("{base}/api/linden/session/ses_local/model"))
        .basic_auth("linden", Some("local-fixture-password"))
        .json(&json!({"id":"qwen3-1.7b-q8","providerID":"local"}))
        .send()
        .await
        .unwrap();
    let switch_status = switch.status();
    let switch_body = switch.text().await.unwrap();
    assert_eq!(switch_status, StatusCode::OK, "{switch_body}");
    let overflow_prompt = client
        .post(format!("{base}/api/linden/session/ses_local/prompt"))
        .basic_auth("linden", Some("local-fixture-password"))
        .json(&json!({"id":"msg_local_overflow","text":"Long question ".repeat(50)}))
        .send()
        .await
        .unwrap();
    let overflow_status = overflow_prompt.status();
    let overflow_body = overflow_prompt.text().await.unwrap();
    assert_eq!(overflow_status, StatusCode::OK, "{overflow_body}");
    let mut overflow_run = Value::Null;
    for _ in 0..200 {
        let latest: Value = client
            .get(format!("{base}/api/linden/session/ses_local/run/latest"))
            .basic_auth("linden", Some("local-fixture-password"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        overflow_run = latest["data"].clone();
        if overflow_run["status"] == "awaiting_request" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(overflow_run["status"], "awaiting_request", "{overflow_run}");
    let pending = client
        .get(format!("{base}/api/linden/session/ses_local/request"))
        .basic_auth("linden", Some("local-fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(pending.status(), StatusCode::OK);
    let pending: Value = pending.json().await.unwrap();
    let requests = pending["data"].as_array().unwrap();
    assert_eq!(requests.len(), 1, "{pending}");
    assert_eq!(requests[0]["kind"], "question");
    assert_eq!(requests[0]["status"], "pending");
    assert_eq!(requests[0]["payload"]["owner"], "compaction");
    assert_eq!(requests[0]["payload"]["backend"]["type"], "current");
    assert_eq!(
        requests[0]["payload"]["backend"]["modelID"],
        "qwen3-1.7b-q8"
    );
    assert_eq!(requests[0]["payload"]["backend"]["localRoute"], true);
    let control_id = requests[0]["payload"]["controlID"].as_str().unwrap();
    let controls = client
        .get(format!("{base}/api/linden/session/ses_local/inbox"))
        .basic_auth("linden", Some("local-fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(controls.status(), StatusCode::OK);
    let controls: Value = controls.json().await.unwrap();
    let items = controls["data"].as_array().unwrap();
    assert_eq!(items.len(), 1, "{controls}");
    assert_eq!(items[0]["id"], control_id);
    assert_eq!(items[0]["kind"], "compaction");
    let forms = client
        .get(format!("{base}/api/linden/session/ses_local/form"))
        .basic_auth("linden", Some("local-fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(forms.status(), StatusCode::OK);
    let forms: Value = forms.json().await.unwrap();
    assert_eq!(forms["data"][0]["metadata"]["kind"], "compaction");
    // The local summary request overflowed the local window too.
    assert_eq!(
        forms["data"][0]["metadata"]["failure"],
        json!({"reason":"context"})
    );
    assert_eq!(cloud_posts.load(Ordering::SeqCst), 0);

    local_online.store(false, Ordering::SeqCst);
    let offline_list = client
        .get(format!("{base}/api/linden/model"))
        .basic_auth("linden", Some("local-fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(offline_list.status(), StatusCode::OK);
    let offline_list: Value = offline_list.json().await.unwrap();
    assert_eq!(offline_list["localStatus"], "unavailable");
    assert!(offline_list["data"]
        .as_array()
        .unwrap()
        .iter()
        .any(|model| model["providerID"] == "linden"));
    assert!(!offline_list["data"]
        .as_array()
        .unwrap()
        .iter()
        .any(|model| model["providerID"] == "local"));
    let offline_session = client
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some("local-fixture-password"))
        .json(&json!({"id":"ses_offline_local","location":{"directory":project}}))
        .send()
        .await
        .unwrap();
    assert_eq!(offline_session.status(), StatusCode::OK);
    let offline_local = client
        .post(format!("{base}/api/linden/session/ses_offline_local/model"))
        .basic_auth("linden", Some("local-fixture-password"))
        .json(&json!({"id":"qwen3-1.7b-q8","providerID":"local"}))
        .send()
        .await
        .unwrap();
    assert_eq!(offline_local.status(), StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_only_core_uses_direct_loopback_service_without_cloud_default() {
    let local_posts = Arc::new(AtomicUsize::new(0));
    let mock = Router::new()
        .route(
            "/v1/models",
            get(|headers: HeaderMap| async move {
                assert_eq!(headers[header::AUTHORIZATION], "Bearer direct-local");
                Json(json!({"data":[{
                    "id":"qwen-direct","name":"Qwen direct","category":"text_generation",
                    "provider":"local","protocol":"chat_completions","context_limit":16384,
                    "output_limit":4096,"tools":true,"input_modalities":["text"],"component_ready":true
                }]}))
            }),
        )
        .route(
            "/v1/chat/completions",
            post({
                let local_posts = local_posts.clone();
                move |headers: HeaderMap, Json(body): Json<Value>| {
                    let local_posts = local_posts.clone();
                    async move {
                        assert_eq!(headers[header::AUTHORIZATION], "Bearer direct-local");
                        assert_eq!(body["model"], "qwen-direct");
                        local_posts.fetch_add(1, Ordering::SeqCst);
                        (
                            [(header::CONTENT_TYPE, "text/event-stream")],
                            Body::from(concat!(
                                "data: {\"choices\":[{\"delta\":{\"content\":\"direct local answer\"},\"finish_reason\":\"stop\"}]}\n\n",
                                "data: [DONE]\n\n"
                            )),
                        )
                    }
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, mock).await.unwrap() });

    let temp = TempDir::new().unwrap();
    let project = temp.path().join("project");
    std::fs::create_dir(&project).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_linden-core"))
        .args([
            "serve",
            "--hostname",
            "127.0.0.1",
            "--port",
            "0",
            "--local-model-origin",
            &format!("{proxy}v1"),
        ])
        .current_dir(&project)
        .env("XDG_DATA_HOME", temp.path().join("data"))
        .env("LINDEN_HTTP_PASSWORD", "local-only-fixture-password")
        .env("LINDEN_LOCAL_MODEL_BEARER", "direct-local")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let _child = ChildGuard(child);
    let line = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::task::spawn_blocking(move || {
            let mut line = String::new();
            BufReader::new(stdout).read_line(&mut line).unwrap();
            line
        }),
    )
    .await
    .unwrap()
    .unwrap();
    let base = line
        .trim()
        .strip_prefix("linden-core listening on ")
        .expect("local-only host starts without a cloud default");
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let listed = client
        .get(format!("{base}/api/linden/model"))
        .basic_auth("linden", Some("local-only-fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(listed.status(), StatusCode::OK);
    let listed: Value = listed.json().await.unwrap();
    assert_eq!(listed["localStatus"], "available");
    assert_eq!(listed["data"].as_array().unwrap().len(), 1);
    assert_eq!(listed["data"][0]["providerID"], "local");

    let created = client
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some("local-only-fixture-password"))
        .json(&json!({"id":"ses_direct_local","location":{"directory":project}}))
        .send()
        .await
        .unwrap();
    let created_status = created.status();
    let created_body = created.text().await.unwrap();
    assert_eq!(created_status, StatusCode::OK, "{created_body}");
    let selected = client
        .post(format!("{base}/api/linden/session/ses_direct_local/model"))
        .basic_auth("linden", Some("local-only-fixture-password"))
        .json(&json!({"id":"qwen-direct","providerID":"local"}))
        .send()
        .await
        .unwrap();
    assert_eq!(selected.status(), StatusCode::OK);
    let prompt = client
        .post(format!("{base}/api/linden/session/ses_direct_local/prompt"))
        .basic_auth("linden", Some("local-only-fixture-password"))
        .json(&json!({"id":"msg_local_only","text":"hello"}))
        .send()
        .await
        .unwrap();
    assert_eq!(prompt.status(), StatusCode::OK);
    let mut assistant = None;
    for _ in 0..200 {
        let response = client
            .get(format!(
                "{base}/api/linden/session/ses_direct_local/message"
            ))
            .basic_auth("linden", Some("local-only-fixture-password"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = response.json().await.unwrap();
        if let Some(message) = body["data"]
            .as_array()
            .and_then(|items| items.iter().find(|item| item["kind"] == "assistant"))
        {
            assistant = Some(message.clone());
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let assistant = assistant.expect("direct local model response persisted");
    assert_eq!(assistant["body"]["parts"][0]["text"], "direct local answer");
    assert_eq!(assistant["body"]["executor"]["model_id"], "qwen-direct");
    assert_eq!(assistant["body"]["executor"]["provider_id"], "local");
    assert_eq!(local_posts.load(Ordering::SeqCst), 1);
}
