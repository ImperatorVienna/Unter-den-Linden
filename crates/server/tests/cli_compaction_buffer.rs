use axum::http::{header, HeaderMap, StatusCode};
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{json, Value};
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};
use std::time::Duration;
use tempfile::TempDir;

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn catalog_gateway() -> (String, tokio::task::JoinHandle<()>) {
    let router = Router::new().route(
        "/v1/models",
        get(|headers: HeaderMap| async move {
            assert_eq!(
                headers[header::AUTHORIZATION],
                "Bearer fixture-model-bearer"
            );
            Json(json!({"data":[{
                "id":"fixture-model", "name":"Fixture Model", "category":"text_generation",
                "provider":"linden", "protocol":"chat_completions",
                "context_limit":8192, "output_limit":64, "tools":false,
                "input_modalities":["text"]
            }]}))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}/", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (origin, server)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_cli_buffer_changes_budget_and_invalid_window_buffer_uses_default() {
    let (origin, gateway) = catalog_gateway().await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    for (buffer, expected_ceiling) in [
        (None, 6_964),
        (Some(0), 8_192),
        (Some(2_048), 6_144),
        (Some(8_192), 6_964),
        (Some(16_384), 6_964),
    ] {
        let temp = TempDir::new().unwrap();
        let database = temp.path().join("sessions.sqlite");
        let mut command = Command::new(env!("CARGO_BIN_EXE_linden-core"));
        command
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
            .env("LINDEN_HTTP_PASSWORD", "fixture-only-password")
            .env("LINDEN_MODEL_BEARER", "fixture-model-bearer")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if let Some(buffer) = buffer {
            command.args(["--model-compaction-buffer", &buffer.to_string()]);
        }
        let mut child = command.spawn().unwrap();
        let stdout = child.stdout.take().unwrap();
        let child = ChildGuard(child);
        let line = tokio::time::timeout(
            Duration::from_secs(5),
            tokio::task::spawn_blocking(move || {
                let mut line = String::new();
                BufReader::new(stdout).read_line(&mut line).unwrap();
                line
            }),
        )
        .await
        .expect("CLI startup deadline")
        .unwrap();
        let base = line
            .trim()
            .strip_prefix("linden-core listening on ")
            .expect("fixture catalog loaded before server readiness");
        let created = client
            .post(format!("{base}/api/linden/session"))
            .basic_auth("linden", Some("fixture-only-password"))
            .json(&json!({

                "id":"ses_cli_budget",
                "location":{"directory":temp.path().to_string_lossy()}
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(created.status(), StatusCode::OK, "buffer={buffer:?}");
        let response = client
            .get(format!("{base}/api/linden/session/ses_cli_budget/budget"))
            .basic_auth("linden", Some("fixture-only-password"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "buffer={buffer:?}");
        let budget: Value = response.json().await.unwrap();
        assert_eq!(budget["data"]["window"], 8_192);
        assert_eq!(
            budget["data"]["ceiling"], expected_ceiling,
            "buffer={buffer:?}"
        );
        drop(child);
    }
    gateway.abort();
}

#[test]
fn malformed_or_unpaired_cli_buffer_fails_before_database_creation() {
    for (buffer_values, with_model, expected) in [
        (vec!["-1"], true, "must be a nonnegative integer"),
        (vec!["1.5"], true, "must be a nonnegative integer"),
        (
            vec!["18446744073709551616"],
            true,
            "must be a nonnegative integer",
        ),
        (vec!["2048", "4096"], true, "duplicate option"),
        (
            vec!["2048"],
            false,
            "model origin, ID and protocol must be supplied together",
        ),
    ] {
        let temp = TempDir::new().unwrap();
        let database = temp.path().join("sessions.sqlite");
        let mut command = Command::new(env!("CARGO_BIN_EXE_linden-core"));
        command.args(["serve", "--database"]).arg(&database);
        if with_model {
            command.args([
                "--model-origin",
                "http://127.0.0.1:1/",
                "--model-id",
                "fixture-model",
                "--model-protocol",
                "chat_completions",
            ]);
        } else {
            command.args(["--model-id", "fixture-model"]);
        }
        for value in &buffer_values {
            command.args(["--model-compaction-buffer", value]);
        }
        let output = command
            .env("LINDEN_HTTP_PASSWORD", "fixture-only-password")
            .env("LINDEN_MODEL_BEARER", "fixture-model-bearer")
            .output()
            .unwrap();
        assert!(!output.status.success(), "values={buffer_values:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(expected),
            "values={buffer_values:?}; stderr={}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!database.exists());
    }
}
