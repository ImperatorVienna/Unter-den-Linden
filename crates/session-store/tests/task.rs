//! Background task records, and the version 31 to 32 migration that turned
//! background shell commands into tasks.

use linden_session_store::{CreateSession, NewTask, SessionStore, TaskEnd, TaskKind, TaskState};
use rusqlite::Connection;

const SESSION: &str = "ses_task";

fn create(store: &mut SessionStore) {
    store
        .create_session(CreateSession {
            id: SESSION.into(),
            parent_id: None,
            directory: Some("/tmp/task-test".into()),
            title: None,
            permissions: None,
            metadata: None,
            now_ms: 1,
        })
        .unwrap();
}

fn start<'a>(id: &'a str, label: &'a str, now_ms: i64) -> NewTask<'a> {
    NewTask {
        id,
        session_id: SESSION,
        kind: TaskKind::Shell,
        label,
        timeout_ms: 60_000,
        now_ms,
    }
}

#[test]
fn a_task_settles_once_and_an_engine_start_interrupts_running_ones() {
    let mut store = SessionStore::in_memory().unwrap();
    create(&mut store);
    let first = store
        .record_task_start(start("task_one", "make", 2))
        .unwrap();
    assert_eq!(first.state, TaskState::Running);
    assert_eq!(first.kind, TaskKind::Shell);
    store
        .record_task_start(start("task_two", "sleep 9", 3))
        .unwrap();
    assert!(store.record_task_start(start("job_old", "x", 3)).is_err());

    let done = TaskEnd {
        state: TaskState::Completed,
        exit_code: Some(0),
        signal: None,
    };
    let settled = store.finish_task("task_one", done, 4).unwrap().unwrap();
    assert_eq!(settled.state, TaskState::Completed);
    assert_eq!(settled.finished_at_ms, Some(4));
    let again = TaskEnd {
        state: TaskState::Failed,
        exit_code: Some(1),
        signal: None,
    };
    assert!(store.finish_task("task_one", again, 5).unwrap().is_none());

    let interrupted = store.interrupt_running_tasks(6).unwrap();
    assert_eq!(interrupted.len(), 1);
    assert_eq!(interrupted[0].id, "task_two");
    assert_eq!(interrupted[0].state, TaskState::Interrupted);
    let states = store
        .tasks(SESSION)
        .unwrap()
        .into_iter()
        .map(|task| task.state)
        .collect::<Vec<_>>();
    assert_eq!(states, [TaskState::Completed, TaskState::Interrupted]);
}

#[test]
fn a_version_31_database_keeps_its_background_commands_as_tasks() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("sessions.sqlite");
    {
        let mut store = SessionStore::open(&path).unwrap();
        create(&mut store);
    }
    // Turn the fresh file back into the version 31 shape with old records.
    let conn = Connection::open(&path).unwrap();
    conn.execute_batch(
        "DROP TABLE linden_session_task;
         CREATE TABLE linden_session_job (
           id TEXT PRIMARY KEY,
           session_id TEXT NOT NULL REFERENCES linden_session(id) ON DELETE CASCADE,
           command TEXT NOT NULL,
           timeout_ms INTEGER NOT NULL,
           state TEXT NOT NULL
             CHECK(state IN ('running','exited','killed','timeout','interrupted')),
           exit_code INTEGER,
           signal INTEGER,
           started_at_ms INTEGER NOT NULL,
           finished_at_ms INTEGER,
           CHECK((state='running') = (finished_at_ms IS NULL))
         );
         CREATE INDEX linden_session_job_session ON linden_session_job(session_id, started_at_ms);
         INSERT INTO linden_session_job VALUES
           ('job_ok','ses_task','true',1000,'exited',0,NULL,2,3),
           ('job_bad','ses_task','false',1000,'exited',1,NULL,4,5),
           ('job_sig','ses_task','sleep 9',1000,'exited',NULL,9,6,7),
           ('job_stop','ses_task','sleep 9',1000,'killed',NULL,NULL,8,9),
           ('job_run','ses_task','make',1000,'running',NULL,NULL,10,NULL);
         PRAGMA user_version = 31;",
    )
    .unwrap();
    drop(conn);

    let store = SessionStore::open(&path).unwrap();
    let tasks = store.tasks(SESSION).unwrap();
    let summary = tasks
        .iter()
        .map(|task| (task.id.as_str(), task.label.as_str(), task.state))
        .collect::<Vec<_>>();
    assert_eq!(
        summary,
        [
            ("task_ok", "true", TaskState::Completed),
            ("task_bad", "false", TaskState::Failed),
            ("task_sig", "sleep 9", TaskState::Failed),
            ("task_stop", "sleep 9", TaskState::Cancelled),
            ("task_run", "make", TaskState::Running),
        ]
    );
    assert_eq!(tasks[2].signal, Some(9));
    assert!(tasks.iter().all(|task| task.kind == TaskKind::Shell));
    let version: i64 = Connection::open(&path)
        .unwrap()
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, 34);
}

/// Version 32 to 33: Plan mode merged into Office mode, so a conversation that
/// had selected it continues in Office mode.
#[test]
fn a_version_32_database_moves_plan_conversations_to_office() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("sessions.sqlite");
    {
        let mut store = SessionStore::open(&path).unwrap();
        create(&mut store);
    }
    Connection::open(&path)
        .unwrap()
        .execute_batch(&format!(
            "UPDATE linden_session SET agent = 'plan' WHERE id = '{SESSION}';
             PRAGMA user_version = 32;"
        ))
        .unwrap();
    let store = SessionStore::open(&path).unwrap();
    assert_eq!(
        store.session_state(SESSION).unwrap().agent.as_deref(),
        Some("office")
    );
}

/// Version 33 to 34: runs can fail with a relay refusal. The run table is
/// rebuilt with the longer failure code list; its rows and change events stay.
#[test]
fn a_version_33_database_accepts_relay_failures() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("sessions.sqlite");
    {
        let mut store = SessionStore::open(&path).unwrap();
        create(&mut store);
    }
    // A version 33 run table: the old failure code list.
    Connection::open(&path)
        .unwrap()
        .execute_batch(&format!(
            "DROP TABLE linden_run;
             CREATE TABLE linden_run (
               id TEXT PRIMARY KEY,
               session_id TEXT NOT NULL REFERENCES linden_session(id) ON DELETE CASCADE,
               owner_id TEXT NOT NULL,
               status TEXT NOT NULL,
               failure_code TEXT CHECK(failure_code IN ('internal','provider.auth')),
               accepted_at_ms INTEGER NOT NULL,
               finished_at_ms INTEGER);
             INSERT INTO linden_run VALUES ('run_old','{SESSION}','owner','failed','provider.auth',1,2);
             PRAGMA user_version = 33;"
        ))
        .unwrap();
    drop(SessionStore::open(&path).unwrap());
    let conn = Connection::open(&path).unwrap();
    let version: i64 = conn
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, 34);
    let kept: String = conn
        .query_row(
            "SELECT failure_code FROM linden_run WHERE id='run_old'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(kept, "provider.auth");
    let events = |conn: &Connection| -> i64 {
        conn.query_row(
            "SELECT COUNT(*) FROM linden_event_journal WHERE kind='run'",
            [],
            |row| row.get(0),
        )
        .unwrap()
    };
    let before = events(&conn);
    conn.execute(
        &format!("INSERT INTO linden_run VALUES ('run_new','{SESSION}','owner','failed','provider.relay-off',3,4)"),
        [],
    )
    .unwrap();
    assert_eq!(events(&conn), before + 1);
    assert!(conn
        .execute(
            &format!("INSERT INTO linden_run VALUES ('run_bad','{SESSION}','owner','failed','provider.other',5,6)"),
            [],
        )
        .is_err());
}
