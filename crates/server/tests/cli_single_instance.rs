//! A sessions database belongs to one engine process at a time. The lock
//! remains on disk across restarts and resolves directory aliases.

use axum::http::StatusCode;
use std::io::{BufRead, BufReader, Read};
use std::path::Path;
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

struct Running {
    process: ChildGuard,
    base: String,
}

fn launch(database: &Path, cwd: &Path, capture_stderr: bool) -> ChildGuard {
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
        .arg(database)
        .current_dir(cwd)
        .env_clear()
        .env("LINDEN_HTTP_PASSWORD", "fixture-password")
        .stdout(Stdio::piped())
        .stderr(if capture_stderr {
            Stdio::piped()
        } else {
            Stdio::null()
        });
    ChildGuard(command.spawn().unwrap())
}

async fn start(database: &Path, cwd: &Path) -> Running {
    let mut process = launch(database, cwd, false);
    let stdout = process.0.stdout.take().unwrap();
    let line = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::task::spawn_blocking(move || {
            let mut line = String::new();
            BufReader::new(stdout).read_line(&mut line).unwrap();
            line
        }),
    )
    .await
    .expect("engine announces readiness")
    .unwrap();
    let base = line
        .trim()
        .strip_prefix("linden-core listening on ")
        .expect("engine readiness line")
        .to_owned();
    Running { process, base }
}

async fn assert_ready(base: &str) {
    let response = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap()
        .get(format!("{base}/api/linden/info"))
        .basic_auth("linden", Some("fixture-password"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

async fn assert_locked(database: &Path, cwd: &Path) {
    let mut contender = launch(database, cwd, true);
    let status = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if let Some(status) = contender.0.try_wait().unwrap() {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("competing engine must fail promptly");
    assert!(!status.success());
    let mut stderr = String::new();
    contender
        .0
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    assert!(stderr.contains("database is already in use"), "{stderr}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_database_excludes_second_process_but_other_databases_and_restarts_work() {
    let temp = TempDir::new().unwrap();
    let store = temp.path().join("store");
    std::fs::create_dir_all(&store).unwrap();
    let database = store.join("sessions.sqlite");
    let other_database = temp.path().join("other/sessions.sqlite");
    let mut first = start(&database, temp.path()).await;
    assert_ready(&first.base).await;
    assert_locked(&database, temp.path()).await;
    assert_ready(&first.base).await;

    #[cfg(unix)]
    {
        use std::os::unix::fs::{symlink, PermissionsExt};
        let alias = temp.path().join("store-alias");
        symlink(&store, &alias).unwrap();
        assert_locked(&alias.join("sessions.sqlite"), temp.path()).await;
        let lock_file = store.join("sessions.sqlite.lock");
        assert_eq!(
            std::fs::metadata(lock_file).unwrap().permissions().mode() & 0o077,
            0
        );
    }

    let other = start(&other_database, temp.path()).await;
    assert_ready(&other.base).await;
    assert_ready(&first.base).await;
    drop(other);

    first.process.0.kill().unwrap();
    first.process.0.wait().unwrap();
    let restarted = start(&database, temp.path()).await;
    assert_ready(&restarted.base).await;
    assert_locked(&database, temp.path()).await;
}
