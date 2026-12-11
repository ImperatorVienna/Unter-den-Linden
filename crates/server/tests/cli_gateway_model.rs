use axum::body::Body;
use axum::http::{header, HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{json, Value};
use std::io::{BufRead, BufReader};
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_gateway_catalog_exposes_and_runs_a_secondary_protocol_model() {
    let catalog_gets = Arc::new(AtomicUsize::new(0));
    let response_posts = Arc::new(AtomicUsize::new(0));
    let gateway = Router::new()
        .route(
            "/v1/models",
            get({
                let catalog_gets = catalog_gets.clone();
                move |headers: HeaderMap| {
                    let catalog_gets = catalog_gets.clone();
                    async move {
                        assert_eq!(headers[header::AUTHORIZATION], "Bearer fixture-bearer");
                        catalog_gets.fetch_add(1, Ordering::SeqCst);
                        Json(json!({"data":[
                            {
                                "id":"chat-default","name":"Chat Default",
                                "category":"text_generation","provider":"linden",
                                "protocol":"chat_completions","context_limit":32768,
                                "output_limit":4096,"tools":true,
                                "input_modalities":["text"]
                            },
                            {
                                "id":"responses-second","name":"Responses Second",
                                "category":"text_generation","provider":"linden",
                                "protocol":"responses","context_limit":65536,
                                "output_limit":8192,"tools":false,
                                "input_modalities":["text"]
                            },
                            {
                                "id":"image-outside-core","name":"Image Outside Core",
                                "category":"image_generation","provider":"linden"
                            }
                        ]}))
                    }
                }
            }),
        )
        .route(
            "/v1/responses",
            post({
                let response_posts = response_posts.clone();
                move |headers: HeaderMap, Json(body): Json<Value>| {
                    let response_posts = response_posts.clone();
                    async move {
                        assert_eq!(headers[header::AUTHORIZATION], "Bearer fixture-bearer");
                        assert_eq!(body["model"], "responses-second");
                        assert!(body.get("stop").is_none());
                        assert!(body.get("tool_choice").is_none());
                        response_posts.fetch_add(1, Ordering::SeqCst);
                        (
                            [(header::CONTENT_TYPE, "text/event-stream")],
                            Body::from(concat!(
                                "data: {\"type\":\"response.output_text.delta\",\"item_id\":\"m1\",\"delta\":\"secondary model ready\"}\n\n",
                                "data: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n"
                            )),
                        )
                    }
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, gateway).await.unwrap() });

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
            "--database",
        ])
        .arg(temp.path().join("sessions.sqlite"))
        .args([
            "--model-origin",
            &origin,
            "--model-id",
            "chat-default",
            "--model-protocol",
            "chat_completions",
            "--model-stop",
            "HALT",
            "--model-tool-choice",
            "auto",
        ])
        .env_clear()
        .env("LINDEN_HTTP_PASSWORD", "fixture-password")
        .env("LINDEN_MODEL_BEARER", "fixture-bearer")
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
    .expect("explicit catalog startup deadline")
    .unwrap();
    let base = line
        .trim()
        .strip_prefix("linden-core listening on ")
        .expect("explicit gateway catalog starts the server");
    assert_eq!(catalog_gets.load(Ordering::SeqCst), 1);

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let listed = client
        .get(format!("{base}/api/linden/model"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(listed.status(), StatusCode::OK);
    let listed: Value = listed.json().await.unwrap();
    let ids = listed["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["modelID"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(ids, ["chat-default", "responses-second"]);

    let created = client
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({
            "id":"ses_explicit_secondary",
            "location":{"directory":project.to_string_lossy()}
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::OK);
    let selected = client
        .post(format!(
            "{base}/api/linden/session/ses_explicit_secondary/model"
        ))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"id":"responses-second","providerID":"linden"}))
        .send()
        .await
        .unwrap();
    assert_eq!(selected.status(), StatusCode::OK);
    let prompt = client
        .post(format!(
            "{base}/api/linden/session/ses_explicit_secondary/prompt"
        ))
        .basic_auth("linden", Some("fixture-password"))
        .json(&json!({"id":"msg_secondary_input","text":"hello"}))
        .send()
        .await
        .unwrap();
    assert_eq!(prompt.status(), StatusCode::OK);
    let mut found = false;
    let mut last_messages = Value::Null;
    for _ in 0..200 {
        let messages: Value = client
            .get(format!(
                "{base}/api/linden/session/ses_explicit_secondary/message"
            ))
            .basic_auth("linden", Some("fixture-password"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        found = messages["data"].as_array().is_some_and(|data| {
            data.iter().any(|message| {
                message["kind"] == "assistant"
                    && message["body"]["executor"]["model_id"] == "responses-second"
                    && message["body"]["parts"][0]["text"] == "secondary model ready"
            })
        });
        last_messages = messages;
        if found {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let run: Value = client
        .get(format!(
            "{base}/api/linden/session/ses_explicit_secondary/run/latest"
        ))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        found,
        "secondary gateway model response was not persisted: {last_messages}; run={run}; posts={}",
        response_posts.load(Ordering::SeqCst)
    );
    assert_eq!(response_posts.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gateway_catalog_changes_apply_without_restart() {
    let catalog = Arc::new(std::sync::Mutex::new(vec!["linden-preview"]));
    let entry = |id: &str| {
        json!({
            "id": id, "name": id, "category": "text_generation", "provider": "linden",
            "protocol": "chat_completions", "context_limit": 32768, "output_limit": 4096,
            // The gateway's name for native Office input; the core calls it `office`.
            "tools": true, "input_modalities": ["text", "pdf", "file"]
        })
    };
    let router = Router::new()
        .route(
            "/v1/models",
            get({
                let catalog = catalog.clone();
                move |headers: HeaderMap| {
                    let catalog = catalog.clone();
                    async move {
                        assert_eq!(headers[header::AUTHORIZATION], "Bearer local-fixture-secret");
                        let ids = catalog.lock().unwrap().clone();
                        Json(json!({ "data": ids.iter().map(|id| entry(id)).collect::<Vec<_>>() }))
                    }
                }
            }),
        )
        .route(
            "/v1/chat/completions",
            post(|| async {
                (
                    [(header::CONTENT_TYPE, "text/event-stream")],
                    Body::from(concat!(
                        "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n",
                        "data: [DONE]\n\n"
                    )),
                )
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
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
            &origin,
            "--model-id",
            "linden-preview",
            "--model-protocol",
            "chat_completions",
        ])
        .current_dir(&project)
        .env("XDG_DATA_HOME", temp.path().join("data"))
        .env("LINDEN_HTTP_PASSWORD", "local-fixture-password")
        .env("LINDEN_MODEL_BEARER", "local-fixture-secret")
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let _child = ChildGuard(child);
    let line = tokio::task::spawn_blocking(move || {
        let mut line = String::new();
        BufReader::new(stdout).read_line(&mut line).unwrap();
        line
    })
    .await
    .unwrap();
    let base = line
        .trim()
        .strip_prefix("linden-core listening on ")
        .unwrap()
        .to_owned();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let create = |id: &str| {
        client
            .post(format!("{base}/api/linden/session"))
            .basic_auth("linden", Some("local-fixture-password"))
            .json(&json!({
                "id": id,
                "location": { "directory": project.to_string_lossy() }
            }))
            .send()
    };
    let created = create("ses_catalog_added").await.unwrap();
    assert_eq!(created.status(), StatusCode::OK);
    let select = |model: &str| {
        client
            .post(format!("{base}/api/linden/session/ses_catalog_added/model"))
            .basic_auth("linden", Some("local-fixture-password"))
            .json(&json!({ "id": model, "providerID": "linden" }))
            .send()
    };
    // Added after startup: absent from the startup snapshot.
    let missing = select("added-model").await.unwrap();
    assert_eq!(missing.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let body: Value = missing.json().await.unwrap();
    assert_eq!(body["_tag"], "ModelUnavailableError");
    *catalog.lock().unwrap() = vec!["added-model"];
    tokio::time::sleep(Duration::from_millis(5_100)).await;
    let added = select("added-model").await.unwrap();
    assert_eq!(added.status(), StatusCode::OK);
    // Removed from the gateway: a switch back is refused with the same error.
    let switched = select("linden-preview").await.unwrap();
    assert_eq!(switched.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let body: Value = switched.json().await.unwrap();
    assert_eq!(body["_tag"], "ModelUnavailableError");
}

#[tokio::test]
async fn core_effort_levels_follow_the_catalog() {
    // A core session selects the same published levels: the selection reads
    // the gateway's current catalogue, not the startup configuration.
    let bodies = Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
    let router = Router::new()
        .route(
            "/v1/models",
            get(|| async {
                Json(json!({ "data": [{
                    "id": "linden-preview", "name": "Preview", "category": "text_generation",
                    "provider": "linden", "protocol": "chat_completions", "context_limit": 32768,
                    "output_limit": 4096, "tools": true, "input_modalities": ["text"],
                    // Older gateways also sent the provider default level; it is ignored.
                    "reasoning_default": "medium",
                    "reasoning_levels": [
                        { "id": "low", "params": { "reasoning_effort": "low" } },
                        { "id": "high", "params": { "reasoning_effort": "high" } }
                    ],
                    "speed_levels": [
                        { "id": "fast", "params": { "service_tier": "priority" } }
                    ]
                }]}))
            }),
        )
        .route(
            "/v1/chat/completions",
            post({
                let bodies = bodies.clone();
                move |Json(body): Json<Value>| {
                    let bodies = bodies.clone();
                    async move {
                        bodies.lock().unwrap().push(body);
                        (
                            [(header::CONTENT_TYPE, "text/event-stream")],
                            Body::from(concat!(
                                "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n",
                                "data: [DONE]\n\n"
                            )),
                        )
                    }
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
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
            &origin,
            "--model-id",
            "linden-preview",
            "--model-protocol",
            "chat_completions",
        ])
        .current_dir(&project)
        .env("XDG_DATA_HOME", temp.path().join("data"))
        .env("LINDEN_HTTP_PASSWORD", "local-fixture-password")
        .env("LINDEN_MODEL_BEARER", "local-fixture-secret")
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let _child = ChildGuard(child);
    let line = tokio::task::spawn_blocking(move || {
        let mut line = String::new();
        BufReader::new(stdout).read_line(&mut line).unwrap();
        line
    })
    .await
    .unwrap();
    let base = line
        .trim()
        .strip_prefix("linden-core listening on ")
        .unwrap()
        .to_owned();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let created = client
        .post(format!("{base}/api/linden/session"))
        .basic_auth("linden", Some("local-fixture-password"))
        .json(&json!({
            "id": "ses_effort",
            "location": { "directory": project.to_string_lossy() }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), StatusCode::OK);
    let prompt = |id: &'static str| {
        client
            .post(format!("{base}/api/linden/session/ses_effort/prompt"))
            .basic_auth("linden", Some("local-fixture-password"))
            .json(&json!({ "id": id, "text": "hello" }))
            .send()
    };
    let wait_for = |count: usize| {
        let bodies = bodies.clone();
        async move {
            for _ in 0..200 {
                if bodies.lock().unwrap().len() >= count {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            panic!("model request {count} was not sent");
        }
    };
    let switch_to = |variant: &'static str, speed: Option<&'static str>| {
        let client = client.clone();
        let base = base.clone();
        async move {
            for _ in 0..200 {
                let mut selection =
                    json!({ "id": "linden-preview", "providerID": "linden", "variant": variant });
                if let Some(speed) = speed {
                    selection["speed"] = json!(speed);
                }
                let response = client
                    .post(format!("{base}/api/linden/session/ses_effort/model"))
                    .basic_auth("linden", Some("local-fixture-password"))
                    .json(&selection)
                    .send()
                    .await
                    .unwrap();
                if response.status() != StatusCode::CONFLICT {
                    return response;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            panic!("run did not settle before the switch");
        }
    };
    let switch = |variant: &'static str| switch_to(variant, None);
    assert_eq!(switch("high").await.status(), StatusCode::OK);
    assert_eq!(
        prompt("msg_effort_high").await.unwrap().status(),
        StatusCode::OK
    );
    wait_for(1).await;
    assert_eq!(bodies.lock().unwrap()[0]["reasoning_effort"], "high");

    assert_eq!(switch("default").await.status(), StatusCode::OK);
    assert_eq!(
        prompt("msg_effort_default").await.unwrap().status(),
        StatusCode::OK
    );
    wait_for(2).await;
    assert!(bodies.lock().unwrap()[1].get("reasoning_effort").is_none());

    let refused = switch("max").await;
    assert_eq!(refused.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let body: Value = refused.json().await.unwrap();
    assert_eq!(body["_tag"], "EffortUnavailableError");

    // Speed is chosen alongside effort; both levels' fields reach the request.
    assert_eq!(
        switch_to("high", Some("fast")).await.status(),
        StatusCode::OK
    );
    assert_eq!(
        prompt("msg_speed_fast").await.unwrap().status(),
        StatusCode::OK
    );
    wait_for(3).await;
    assert_eq!(bodies.lock().unwrap()[2]["reasoning_effort"], "high");
    assert_eq!(bodies.lock().unwrap()[2]["service_tier"], "priority");
    let refused = switch_to("high", Some("ultrafast")).await;
    assert_eq!(refused.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let body: Value = refused.json().await.unwrap();
    assert_eq!(body["_tag"], "SpeedUnavailableError");
}
