use linden_session_store::{
    CreateSession, ExclusiveDatabaseOwner, RunTerminalStatus, SessionStore, SessionWorkspace,
    StoreError,
};

fn seed(store: &mut SessionStore, id: &str) {
    store
        .create_core_session(
            CreateSession {
                id: id.into(),
                parent_id: None,
                directory: Some("/tmp/run-status-test".into()),
                title: None,
                permissions: None,
                metadata: None,
                now_ms: 10,
            },
            Some((&SessionWorkspace::default(), &serde_json::json!([]))),
        )
        .unwrap();
    store
        .switch_core_model_when_idle(id, "fixture-model", 10)
        .unwrap();
}

#[test]
fn accepted_and_terminal_runs_are_durable_session_scoped_and_safe() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("runs.sqlite");
    let mut store = SessionStore::open(&path).unwrap();
    seed(&mut store, "ses_one");
    seed(&mut store, "ses_two");

    store
        .accept_run("ses_one", "run_done", "owner-A", 20)
        .unwrap();
    let pending = store.run("ses_one", "run_done").unwrap().unwrap();
    assert_eq!(pending.status, "accepted");
    assert_eq!(pending.accepted_at_ms, 20);
    assert!(pending.finished_at_ms.is_none());
    assert!(store.run("ses_two", "run_done").unwrap().is_none());
    assert!(matches!(
        store.finish_run(
            "ses_one",
            "run_done",
            "owner-B",
            RunTerminalStatus::Completed,
            None,
            21
        ),
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        store.finish_run(
            "ses_one",
            "run_done",
            "owner-A",
            RunTerminalStatus::Failed,
            Some("provider.raw-secret"),
            21
        ),
        Err(StoreError::Invalid(_))
    ));
    assert_eq!(
        store.run("ses_one", "run_done").unwrap().unwrap().status,
        "accepted"
    );
    store
        .finish_run(
            "ses_one",
            "run_done",
            "owner-A",
            RunTerminalStatus::Completed,
            None,
            22,
        )
        .unwrap();
    assert!(matches!(
        store.finish_run(
            "ses_one",
            "run_done",
            "owner-A",
            RunTerminalStatus::Failed,
            Some("internal"),
            23
        ),
        Err(StoreError::Conflict(_))
    ));
    for (index, (terminal, expected)) in [
        (RunTerminalStatus::AwaitingRequest, "awaiting_request"),
        (RunTerminalStatus::AwaitingControl, "awaiting_control"),
        (RunTerminalStatus::StepLimit, "step_limit"),
        (RunTerminalStatus::Interrupted, "interrupted"),
    ]
    .into_iter()
    .enumerate()
    {
        let id = format!("run_terminal_{index}");
        store.accept_run("ses_one", &id, "owner-A", 23).unwrap();
        store
            .finish_run("ses_one", &id, "owner-A", terminal, None, 24)
            .unwrap();
        assert_eq!(store.run("ses_one", &id).unwrap().unwrap().status, expected);
    }
    store
        .accept_run("ses_one", "run_failed", "owner-A", 23)
        .unwrap();
    store
        .finish_run(
            "ses_one",
            "run_failed",
            "owner-A",
            RunTerminalStatus::Failed,
            Some("provider.timeout"),
            24,
        )
        .unwrap();
    drop(store);

    let store = SessionStore::open(&path).unwrap();
    let done = store.run("ses_one", "run_done").unwrap().unwrap();
    assert_eq!(done.status, "completed");
    assert_eq!(done.finished_at_ms, Some(22));
    assert_eq!(done.failure_code, None);
    let failed = store.run("ses_one", "run_failed").unwrap().unwrap();
    assert_eq!(failed.status, "failed");
    assert_eq!(failed.failure_code.as_deref(), Some("provider.timeout"));
    assert!(store.run("ses_two", "run_failed").unwrap().is_none());
}

#[test]
fn failed_acceptance_does_not_create_a_run_in_another_session() {
    let mut store = SessionStore::in_memory().unwrap();
    seed(&mut store, "ses_one");
    seed(&mut store, "ses_two");
    store
        .accept_run("ses_one", "run_same", "owner-A", 20)
        .unwrap();
    assert!(matches!(
        store.accept_run("ses_two", "run_same", "owner-B", 21),
        Err(StoreError::Database(_))
    ));
    assert!(store.run("ses_two", "run_same").unwrap().is_none());
}

#[test]
fn claimless_recovery_settles_only_proven_old_owner_without_touching_claimed_work() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("claimless.sqlite");
    let mut old_owner = ExclusiveDatabaseOwner::open(&path).unwrap();
    let old_id = old_owner.register_new_run_owner().unwrap();
    let store = old_owner.store_mut();
    seed(store, "ses_orphan");
    seed(store, "ses_parent");
    store
        .create_core_session(
            CreateSession {
                id: "ses_child".into(),
                parent_id: Some("ses_parent".into()),
                directory: Some("/tmp/run-status-test".into()),
                title: None,
                permissions: None,
                metadata: None,
                now_ms: 10,
            },
            None,
        )
        .unwrap();
    store
        .accept_run("ses_orphan", "run_orphan", &old_id, 90)
        .unwrap();
    store
        .accept_run("ses_parent", "run_parent", &old_id, 91)
        .unwrap();
    store.claim_execution("ses_parent", 92).unwrap();
    store
        .accept_run("ses_child", "run_child", &old_id, 93)
        .unwrap();
    assert_eq!(store.unclaimed_accepted_run_count().unwrap(), 2);
    drop(old_owner);

    let mut current_owner = ExclusiveDatabaseOwner::open(&path).unwrap();
    let current_id = current_owner.register_new_run_owner().unwrap();
    let (lock, mut store) = current_owner.into_parts();
    assert!(matches!(
        store.settle_claimless_accepted_runs_after_exclusive_lock(&lock, &current_id, -1),
        Err(StoreError::Invalid(_))
    ));
    assert_eq!(
        store
            .settle_claimless_accepted_runs_after_exclusive_lock(&lock, &current_id, 50)
            .unwrap(),
        2
    );
    assert_eq!(store.unclaimed_accepted_run_count().unwrap(), 0);
    for (session_id, run_id, accepted_at_ms) in [
        ("ses_orphan", "run_orphan", 90),
        ("ses_child", "run_child", 93),
    ] {
        let record = store.run(session_id, run_id).unwrap().unwrap();
        assert_eq!(record.status, "failed");
        assert_eq!(record.failure_code.as_deref(), Some("internal"));
        assert_eq!(record.finished_at_ms, Some(accepted_at_ms));
        assert_eq!(record.owner_id, old_id);
    }
    assert_eq!(
        store
            .run("ses_parent", "run_parent")
            .unwrap()
            .unwrap()
            .status,
        "accepted"
    );
    assert!(store.has_execution_claim("ses_parent").unwrap());
    assert_eq!(
        store
            .settle_claimless_accepted_runs_after_exclusive_lock(&lock, &current_id, 100)
            .unwrap(),
        0
    );
    store
        .accept_run("ses_orphan", "run_successor", &current_id, 101)
        .unwrap();
}

#[test]
fn reopening_store_does_not_settle_claimless_run() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("not-coordinated.sqlite");
    {
        let mut store = SessionStore::open(&path).unwrap();
        seed(&mut store, "ses_unclaimed");
        store
            .accept_run("ses_unclaimed", "run_unclaimed", "owner-old", 20)
            .unwrap();
    }
    let store = SessionStore::open(&path).unwrap();
    assert_eq!(store.unclaimed_accepted_run_count().unwrap(), 1);
    assert_eq!(
        store
            .run("ses_unclaimed", "run_unclaimed")
            .unwrap()
            .unwrap()
            .status,
        "accepted"
    );
}

#[test]
fn claimless_recovery_waits_for_concurrent_claim_commit() {
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("run-race.sqlite");
    {
        let mut old_owner = ExclusiveDatabaseOwner::open(&path).unwrap();
        let old_id = old_owner.register_new_run_owner().unwrap();
        let store = old_owner.store_mut();
        seed(store, "ses_race");
        store
            .accept_run("ses_race", "run_race", &old_id, 20)
            .unwrap();
    }
    let (claim_ready, wait_claim) = mpsc::channel();
    let (release_claim, wait_release) = mpsc::channel();
    let claim_path = path.clone();
    let claimant = thread::spawn(move || {
        let connection = rusqlite::Connection::open(claim_path).unwrap();
        connection.execute_batch("BEGIN IMMEDIATE").unwrap();
        connection
            .execute(
                "UPDATE linden_session SET claimed_at_ms=21 WHERE id='ses_race'",
                [],
            )
            .unwrap();
        claim_ready.send(()).unwrap();
        wait_release.recv().unwrap();
        connection.execute_batch("COMMIT").unwrap();
    });
    wait_claim.recv().unwrap();

    let (settled_tx, settled_rx) = mpsc::channel();
    let settle_path = path.clone();
    let settler = thread::spawn(move || {
        let mut owner = ExclusiveDatabaseOwner::open(&settle_path).unwrap();
        let current_id = owner.register_new_run_owner().unwrap();
        let (lock, mut store) = owner.into_parts();
        settled_tx
            .send(store.settle_claimless_accepted_runs_after_exclusive_lock(&lock, &current_id, 30))
            .unwrap();
    });
    assert!(matches!(
        settled_rx.recv_timeout(Duration::from_millis(80)),
        Err(mpsc::RecvTimeoutError::Timeout)
    ));
    release_claim.send(()).unwrap();
    claimant.join().unwrap();
    assert_eq!(
        settled_rx
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap(),
        0
    );
    settler.join().unwrap();
    let store = SessionStore::open(path).unwrap();
    assert!(store.has_execution_claim("ses_race").unwrap());
    assert_eq!(
        store.run("ses_race", "run_race").unwrap().unwrap().status,
        "accepted"
    );
}

#[test]
fn simultaneous_connections_admit_only_one_unfinished_run() {
    use std::sync::{Arc, Barrier};

    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("concurrent.sqlite");
    {
        let mut store = SessionStore::open(&path).unwrap();
        seed(&mut store, "ses_shared");
    }
    let barrier = Arc::new(Barrier::new(3));
    let handles = ["owner-A", "owner-B"].map(|owner| {
        let path = path.clone();
        let barrier = barrier.clone();
        std::thread::spawn(move || {
            let mut store = SessionStore::open(path).unwrap();
            barrier.wait();
            store.accept_run("ses_shared", &format!("run_{owner}"), owner, 20)
        })
    });
    barrier.wait();
    let outcomes = handles.map(|handle| handle.join().unwrap());
    assert_eq!(outcomes.iter().filter(|outcome| outcome.is_ok()).count(), 1);
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, Err(StoreError::Conflict(_))))
            .count(),
        1
    );
    let conn = rusqlite::Connection::open(path).unwrap();
    let count: i64 = conn
        .query_row("SELECT COUNT(*) FROM linden_run", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 1);
}

#[test]
fn retained_claim_requires_same_owner_and_no_orphan_recovery() {
    use linden_session_store::ExecutionEnd;

    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("ownership.sqlite");
    let mut first = SessionStore::open(&path).unwrap();
    seed(&mut first, "ses_orphan");
    first.claim_execution("ses_orphan", 20).unwrap();
    let mut second = SessionStore::open(&path).unwrap();
    assert!(matches!(
        second.accept_run("ses_orphan", "run_orphan", "owner-B", 21),
        Err(StoreError::Conflict(_))
    ));
    assert!(second.has_execution_claim("ses_orphan").unwrap());
    assert!(second.run("ses_orphan", "run_orphan").unwrap().is_none());

    seed(&mut first, "ses_resume");
    first
        .accept_run("ses_resume", "run_first", "owner-A", 30)
        .unwrap();
    first.claim_execution("ses_resume", 31).unwrap();
    first
        .finish_run(
            "ses_resume",
            "run_first",
            "owner-A",
            RunTerminalStatus::AwaitingRequest,
            None,
            32,
        )
        .unwrap();
    assert!(matches!(
        second.accept_run("ses_resume", "run_stolen", "owner-B", 33),
        Err(StoreError::Conflict(_))
    ));
    for (id, terminal) in [
        ("run_second", RunTerminalStatus::AwaitingControl),
        ("run_third", RunTerminalStatus::StepLimit),
    ] {
        first.accept_run("ses_resume", id, "owner-A", 34).unwrap();
        first
            .finish_run("ses_resume", id, "owner-A", terminal, None, 35)
            .unwrap();
    }
    first
        .accept_run("ses_resume", "run_complete", "owner-A", 36)
        .unwrap();
    first
        .end_execution("ses_resume", ExecutionEnd::Completed)
        .unwrap();
    first
        .finish_run(
            "ses_resume",
            "run_complete",
            "owner-A",
            RunTerminalStatus::Completed,
            None,
            37,
        )
        .unwrap();
    assert!(!second.has_execution_claim("ses_resume").unwrap());
    second
        .accept_run("ses_resume", "run_new_owner", "owner-B", 38)
        .unwrap();
}

#[test]
fn exclusive_startup_recovery_is_bounded_and_preserves_prior_run_audit() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("recovery.sqlite");
    let mut old_owner = ExclusiveDatabaseOwner::open(&path).unwrap();
    let old_id = old_owner.register_new_run_owner().unwrap();
    let store = old_owner.store_mut();
    seed(store, "ses_recover");
    store
        .accept_run("ses_recover", "run_original", &old_id, 20)
        .unwrap();
    store.claim_execution("ses_recover", 21).unwrap();
    drop(old_owner);

    let mut current_owner = ExclusiveDatabaseOwner::open(&path).unwrap();
    let current_id = current_owner.register_new_run_owner().unwrap();
    let (_, mut successor) = current_owner.into_parts();
    assert!(matches!(
        successor.accept_run("ses_recover", "run_stolen", &current_id, 22),
        Err(StoreError::Conflict(_))
    ));
    assert!(successor
        .accept_recovery_run_with_core_model_selection(
            "ses_recover",
            "run_resume_1",
            &current_id,
            23,
            Some("fixture-model"),
            None,
        )
        .unwrap());
    let prior = successor
        .run("ses_recover", "run_original")
        .unwrap()
        .unwrap();
    assert_eq!(prior.owner_id, old_id);
    assert_eq!(prior.status, "failed");
    assert_eq!(prior.failure_code.as_deref(), Some("internal"));
    assert_eq!(prior.finished_at_ms, Some(23));
    assert_eq!(
        successor.recoverable_claims().unwrap()[0].resume_attempts,
        1
    );
    assert!(matches!(
        successor.accept_run("ses_recover", "run_busy", &current_id, 24),
        Err(StoreError::Conflict(_))
    ));

    for attempt in 2..=10 {
        assert!(successor
            .accept_recovery_run_with_core_model_selection(
                "ses_recover",
                &format!("run_resume_{attempt}"),
                &current_id,
                23 + attempt,
                Some("fixture-model"),
                None,
            )
            .unwrap());
        assert_eq!(
            successor.recoverable_claims().unwrap()[0].resume_attempts,
            attempt
        );
    }
    assert!(!successor
        .accept_recovery_run_with_core_model_selection(
            "ses_recover",
            "run_exhausted",
            &current_id,
            40,
            Some("fixture-model"),
            None
        )
        .unwrap());
    assert!(successor.recoverable_claims().unwrap().is_empty());
    assert!(successor
        .run("ses_recover", "run_exhausted")
        .unwrap()
        .is_none());
    let last = successor
        .run("ses_recover", "run_resume_10")
        .unwrap()
        .unwrap();
    assert_eq!(last.status, "failed");
    assert_eq!(last.failure_code.as_deref(), Some("internal"));
    assert_eq!(
        successor
            .run("ses_recover", "run_original")
            .unwrap()
            .unwrap(),
        prior
    );
    successor
        .accept_run("ses_recover", "run_fresh", &current_id, 41)
        .unwrap();
}

#[test]
fn failed_recovery_admission_does_not_spend_an_attempt() {
    let mut store = SessionStore::in_memory().unwrap();
    seed(&mut store, "ses_recover");
    seed(&mut store, "ses_other");
    store
        .accept_run("ses_other", "run_duplicate", "owner", 10)
        .unwrap();
    store.claim_execution("ses_recover", 11).unwrap();
    assert!(store
        .accept_recovery_run_with_core_model_selection(
            "ses_recover",
            "run_duplicate",
            "owner",
            12,
            Some("fixture-model"),
            None
        )
        .is_err());
    assert_eq!(store.recoverable_claims().unwrap()[0].resume_attempts, 0);
    assert!(store.run("ses_recover", "run_duplicate").unwrap().is_none());
}

#[test]
fn claimless_accepted_run_is_not_replayed_by_recovery_admission_or_store_open() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("claimless.sqlite");
    {
        let mut store = SessionStore::open(&path).unwrap();
        seed(&mut store, "ses_claimless");
        store
            .accept_run("ses_claimless", "run_old", "old-owner", 10)
            .unwrap();
    }
    let mut store = SessionStore::open(&path).unwrap();
    assert_eq!(store.unclaimed_accepted_run_count().unwrap(), 1);
    assert!(matches!(
        store.accept_recovery_run_with_core_model_selection(
            "ses_claimless",
            "run_replay",
            "new-owner",
            11,
            Some("fixture-model"),
            None
        ),
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(
        store
            .run("ses_claimless", "run_old")
            .unwrap()
            .unwrap()
            .status,
        "accepted"
    );
    assert!(store.run("ses_claimless", "run_replay").unwrap().is_none());
    assert_eq!(store.unclaimed_accepted_run_count().unwrap(), 1);
}

#[test]
fn latest_run_finds_recovery_successor_with_equal_timestamp_after_reopen() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("latest-run.sqlite");
    let mut old_owner = ExclusiveDatabaseOwner::open(&path).unwrap();
    let old_id = old_owner.register_new_run_owner().unwrap();
    let store = old_owner.store_mut();
    seed(store, "ses_one");
    seed(store, "ses_two");
    assert!(store.latest_run("ses_one").unwrap().is_none());
    store
        .accept_run("ses_one", "run_first", &old_id, 20)
        .unwrap();
    store.claim_execution("ses_one", 20).unwrap();
    drop(old_owner);

    let mut current_owner = ExclusiveDatabaseOwner::open(&path).unwrap();
    let current_id = current_owner.register_new_run_owner().unwrap();
    let (_, mut restarted) = current_owner.into_parts();
    assert!(restarted
        .accept_recovery_run_with_core_model_selection(
            "ses_one",
            "run_second",
            &current_id,
            20,
            Some("fixture-model"),
            None,
        )
        .unwrap());
    drop(restarted);

    let reopened = SessionStore::open(&path).unwrap();
    let latest = reopened.latest_run("ses_one").unwrap().unwrap();
    assert_eq!(latest.id, "run_second");
    assert_eq!(latest.status, "accepted");
    let prior = reopened.run("ses_one", "run_first").unwrap().unwrap();
    assert_eq!(prior.status, "failed");
    assert_eq!(prior.failure_code.as_deref(), Some("internal"));
    assert!(reopened.latest_run("ses_two").unwrap().is_none());
}

#[cfg(unix)]
#[test]
fn replaced_sidecar_cannot_settle_old_live_claimless_run() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("replaced-sidecar.sqlite");
    let mut old_owner = ExclusiveDatabaseOwner::open(&path).unwrap();
    let old_id = old_owner.register_new_run_owner().unwrap();
    let old_store = old_owner.store_mut();
    seed(old_store, "ses_live_claimless");
    old_store
        .accept_run("ses_live_claimless", "run_live", &old_id, 20)
        .unwrap();
    std::fs::remove_file(temp.path().join("replaced-sidecar.sqlite.lock")).unwrap();

    // The new process can lock a different inode while the old process still
    // has the original sidecar open. Matching only the lock path is unsafe.
    let mut new_owner = ExclusiveDatabaseOwner::open(&path).unwrap();
    let new_id = new_owner.register_new_run_owner().unwrap();
    let (new_lock, mut new_store) = new_owner.into_parts();
    assert_eq!(
        new_store
            .settle_claimless_accepted_runs_after_exclusive_lock(&new_lock, &new_id, 30)
            .unwrap(),
        0
    );
    assert_eq!(
        new_store
            .run("ses_live_claimless", "run_live")
            .unwrap()
            .unwrap()
            .status,
        "accepted"
    );
    assert!(!old_owner.into_parts().0.is_current());
}

#[test]
fn unmarked_claimless_run_is_not_silently_settled() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("unmarked-claimless.sqlite");
    let mut store = SessionStore::open(&path).unwrap();
    seed(&mut store, "ses_unmarked_claimless");
    store
        .accept_run("ses_unmarked_claimless", "run_fixture", "fixture-owner", 20)
        .unwrap();
    drop(store);
    let mut owner = ExclusiveDatabaseOwner::open(&path).unwrap();
    let current_id = owner.register_new_run_owner().unwrap();
    let (lock, mut store) = owner.into_parts();
    assert_eq!(
        store
            .settle_claimless_accepted_runs_after_exclusive_lock(&lock, &current_id, 30)
            .unwrap(),
        0
    );
    assert_eq!(store.unclaimed_accepted_run_count().unwrap(), 1);
    assert_eq!(
        store
            .run("ses_unmarked_claimless", "run_fixture")
            .unwrap()
            .unwrap()
            .status,
        "accepted"
    );
}
