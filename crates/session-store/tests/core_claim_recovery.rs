//! Disposable SQLite fixtures; no real account or provider is accessed.

use linden_session_store::{
    CoreClaimRecoveryCandidate, CreateSession, ExclusiveDatabaseOwner, SessionStore, StoreError,
};
use rusqlite::{params, Connection};
use std::path::Path;

const SESSION: &str = "ses_core_orphan";
const OLD_MODEL: &str = "removed-model";

fn seed_claim(path: &Path) -> String {
    let mut owner = ExclusiveDatabaseOwner::open(path).unwrap();
    let owner_id = owner.register_new_run_owner().unwrap();
    let store = owner.store_mut();
    store
        .create_session(CreateSession {
            id: SESSION.into(),
            parent_id: None,
            directory: Some(path.parent().unwrap().to_string_lossy().into_owned()),
            title: None,
            permissions: None,
            metadata: None,
            now_ms: 1,
        })
        .unwrap();
    store
        .switch_core_model_when_idle(SESSION, OLD_MODEL, 2)
        .unwrap();
    store
        .accept_run_with_core_model_selection(
            SESSION,
            "run_old",
            &owner_id,
            3,
            Some(OLD_MODEL),
            None,
        )
        .unwrap();
    store.claim_execution(SESSION, 4).unwrap();
    owner_id
}

fn current_owner(
    path: &Path,
) -> (
    linden_session_store::ExclusiveDatabaseLock,
    SessionStore,
    String,
) {
    let mut owner = ExclusiveDatabaseOwner::open(path).unwrap();
    let owner_id = owner.register_new_run_owner().unwrap();
    let (lock, store) = owner.into_parts();
    (lock, store, owner_id)
}

#[test]
fn explicit_abandon_is_atomic_and_allows_later_model_selection() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("session.sqlite");
    let previous_owner = seed_claim(&path);
    let (lock, mut store, owner_id) = current_owner(&path);
    assert_ne!(owner_id, previous_owner);
    let candidate = store
        .core_claim_recovery_candidate(SESSION, &owner_id)
        .unwrap()
        .unwrap();
    assert_eq!(
        candidate,
        CoreClaimRecoveryCandidate {
            model_id: OLD_MODEL.into(),
            run_id: "run_old".into(),
            claimed_at_ms: 4,
            resume_attempts: 0,
        }
    );
    let before = store.journal_since(None, 100).unwrap().cursor;
    store
        .abandon_orphaned_core_model_claim(&lock, SESSION, &owner_id, &candidate, 10)
        .unwrap();
    let run = store.run(SESSION, "run_old").unwrap().unwrap();
    assert_eq!(run.status, "failed");
    assert_eq!(run.failure_code.as_deref(), Some("internal"));
    assert_eq!(run.finished_at_ms, Some(10));
    assert!(!store.has_execution_claim(SESSION).unwrap());
    let event = store.journal_since(Some(&before), 100).unwrap();
    assert!(event.events.iter().any(|event| {
        event.kind == "run" && event.session_id == SESSION && event.record_id == "run_old"
    }));
    assert!(matches!(
        store.abandon_orphaned_core_model_claim(&lock, SESSION, &owner_id, &candidate, 11),
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(
        store
            .switch_core_model_when_idle(SESSION, "replacement", 12)
            .unwrap(),
        Some(OLD_MODEL.into())
    );
    assert_eq!(
        store.core_model_id(SESSION).unwrap().as_deref(),
        Some("replacement")
    );
}

#[test]
fn stale_claim_generation_and_transaction_failure_leave_old_run_untouched() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("session.sqlite");
    seed_claim(&path);
    let (lock, mut store, owner_id) = current_owner(&path);
    let stale = store
        .core_claim_recovery_candidate(SESSION, &owner_id)
        .unwrap()
        .unwrap();
    store.increment_resume_attempts(SESSION).unwrap();
    assert!(matches!(
        store.abandon_orphaned_core_model_claim(&lock, SESSION, &owner_id, &stale, 10),
        Err(StoreError::Conflict(_))
    ));
    let current = store
        .core_claim_recovery_candidate(SESSION, &owner_id)
        .unwrap()
        .unwrap();
    assert_eq!(current.resume_attempts, 1);
    let before = store.journal_since(None, 100).unwrap().cursor;
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_claim_clear BEFORE UPDATE OF claimed_at_ms ON linden_session
         WHEN NEW.claimed_at_ms IS NULL BEGIN SELECT RAISE(ABORT, 'fixture failure'); END;",
    )
    .unwrap();
    assert!(matches!(
        store.abandon_orphaned_core_model_claim(&lock, SESSION, &owner_id, &current, 10),
        Err(StoreError::Database(_))
    ));
    assert_eq!(
        store.run(SESSION, "run_old").unwrap().unwrap().status,
        "accepted"
    );
    assert!(store.has_execution_claim(SESSION).unwrap());
    assert!(store
        .journal_since(Some(&before), 100)
        .unwrap()
        .events
        .is_empty());
    db.execute_batch("DROP TRIGGER reject_claim_clear").unwrap();
    store
        .abandon_orphaned_core_model_claim(&lock, SESSION, &owner_id, &current, 11)
        .unwrap();
}

#[test]
fn ordinary_store_owner_cannot_gain_recovery_proof() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("session.sqlite");
    let mut store = SessionStore::open(&path).unwrap();
    store
        .create_session(CreateSession {
            id: SESSION.into(),
            parent_id: None,
            directory: Some(temp.path().to_string_lossy().into_owned()),
            title: None,
            permissions: None,
            metadata: None,
            now_ms: 1,
        })
        .unwrap();
    store
        .switch_core_model_when_idle(SESSION, OLD_MODEL, 2)
        .unwrap();
    store
        .accept_run_with_core_model_selection(
            SESSION,
            "run_old",
            "ordinary",
            3,
            Some(OLD_MODEL),
            None,
        )
        .unwrap();
    store.claim_execution(SESSION, 4).unwrap();
    drop(store);
    let (_, store, owner_id) = current_owner(&path);
    assert!(matches!(
        store.core_claim_recovery_candidate(SESSION, &owner_id),
        Err(StoreError::Unavailable(_))
    ));
    assert_eq!(
        store.run(SESSION, "run_old").unwrap().unwrap().status,
        "accepted"
    );
    assert!(store.has_execution_claim(SESSION).unwrap());
}

#[cfg(unix)]
#[test]
fn replacing_sidecar_while_old_owner_lives_does_not_prove_orphan() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("session.sqlite");
    let mut old = ExclusiveDatabaseOwner::open(&path).unwrap();
    let old_id = old.register_new_run_owner().unwrap();
    let store = old.store_mut();
    store
        .create_session(CreateSession {
            id: SESSION.into(),
            parent_id: None,
            directory: Some(temp.path().to_string_lossy().into_owned()),
            title: None,
            permissions: None,
            metadata: None,
            now_ms: 1,
        })
        .unwrap();
    store
        .switch_core_model_when_idle(SESSION, OLD_MODEL, 2)
        .unwrap();
    store
        .accept_run_with_core_model_selection(SESSION, "run_old", &old_id, 3, Some(OLD_MODEL), None)
        .unwrap();
    store.claim_execution(SESSION, 4).unwrap();
    let sidecar = temp.path().join("session.sqlite.lock");
    std::fs::remove_file(&sidecar).unwrap();
    let (new_lock, mut newer, new_id) = current_owner(&path);
    assert!(!old.into_parts().0.is_current());
    assert!(new_lock.is_current());
    assert!(matches!(
        newer.core_claim_recovery_candidate(SESSION, &new_id),
        Err(StoreError::Unavailable(_))
    ));
    // The automatic recovery admission must also refuse the marked old owner
    // before terminalizing its run or incrementing the retry counter.
    assert!(matches!(
        newer.accept_recovery_run_with_core_model_selection(
            SESSION,
            "run_new",
            &new_id,
            5,
            Some(OLD_MODEL),
            None
        ),
        Err(StoreError::Unavailable(_))
    ));
    assert_eq!(
        newer.run(SESSION, "run_old").unwrap().unwrap().status,
        "accepted"
    );
    assert!(matches!(
        newer.core_claim_recovery_candidate(SESSION, &new_id),
        Err(StoreError::Unavailable(
            "Old run has no continuous exclusive-owner proof"
        ))
    ));
}

#[test]
fn every_pending_or_dependent_shape_blocks_without_mutation() {
    let cases = [
        "inbox", "request", "tool", "child", "job", "snapshot", "revert", "form", "fork",
    ];
    for case in cases {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("session.sqlite");
        seed_claim(&path);
        let db = Connection::open(&path).unwrap();
        match case {
            "inbox" => {
                db.execute("INSERT INTO linden_inbox(id,session_id,kind,payload_json,delivery,enqueued_seq,created_at_ms) VALUES ('msg_pending',?1,'user','{}','queue',1,5)", [SESSION]).unwrap();
            }
            "request" => {
                db.execute("INSERT INTO linden_request(id,session_id,kind,payload_json,status,created_at_ms) VALUES ('req_pending',?1,'question','{}','pending',5)", [SESSION]).unwrap();
            }
            "tool" => {
                db.execute("INSERT INTO linden_tool_attempt(id,session_id,state) VALUES ('tool_started',?1,'started')", [SESSION]).unwrap();
            }
            "child" => {
                db.execute("INSERT INTO linden_session(id,parent_id,directory,created_at_ms,updated_at_ms) VALUES ('ses_child',?1,?2,5,5)", params![SESSION,temp.path().to_string_lossy()]).unwrap();
            }
            "job" => {
                db.execute("INSERT INTO linden_tool_attempt(id,session_id,state) VALUES ('tool_job',?1,'started')", [SESSION]).unwrap();
                db.execute("INSERT INTO linden_session(id,parent_id,directory,created_at_ms,updated_at_ms) VALUES ('ses_child',?1,?2,5,5)", params![SESSION,temp.path().to_string_lossy()]).unwrap();
                db.execute("INSERT INTO linden_subagent_job(attempt_id,parent_id,child_id,input_json,background,prompt_id,notification_id,created_at_ms) VALUES ('tool_job',?1,'ses_child','{}',0,'msg_prompt','msg_notice',5)", [SESSION]).unwrap();
            }
            "snapshot" => {
                db.execute("INSERT INTO linden_session_git_snapshot(session_id,message_id,directory,before_json) VALUES (?1,'msg_snapshot',?2,'{}')", params![SESSION,temp.path().to_string_lossy()]).unwrap();
            }
            "revert" => {
                db.execute("INSERT INTO linden_session_revert(session_id,message_id,staged_at_ms) VALUES (?1,'msg_revert',5)", [SESSION]).unwrap();
            }
            "form" => {
                db.execute("INSERT INTO linden_form(id,session_id,form_json,state_json,created_at_ms) VALUES ('form_pending',?1,'{}','{}',5)", [SESSION]).unwrap();
            }
            "fork" => {
                db.execute("INSERT INTO linden_session_core_fork(session_id,source_session_id,boundary_type,boundary_message_id) VALUES (?1,'ses_else','before','msg_else')", [SESSION]).unwrap();
            }
            _ => unreachable!(),
        }
        drop(db);
        let (_, store, owner_id) = current_owner(&path);
        assert!(
            matches!(
                store.core_claim_recovery_candidate(SESSION, &owner_id),
                Err(StoreError::Unavailable(_))
            ),
            "case {case}"
        );
        assert!(store.has_execution_claim(SESSION).unwrap(), "case {case}");
        assert_eq!(
            store.run(SESSION, "run_old").unwrap().unwrap().status,
            "accepted",
            "case {case}"
        );
    }
}

#[cfg(unix)]
#[test]
fn replaced_database_inode_cannot_recover_even_with_original_sidecar() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("session.sqlite");
    seed_claim(&path);
    let moved = temp.path().join("session-original.sqlite");
    std::fs::rename(&path, &moved).unwrap();
    std::fs::copy(&moved, &path).unwrap();
    let (lock, mut store, owner_id) = current_owner(&path);
    assert!(lock.is_current());
    assert!(matches!(
        store.core_claim_recovery_candidate(SESSION, &owner_id),
        Err(StoreError::Unavailable(
            "Old run has no continuous exclusive-owner proof"
        ))
    ));
    let expected = CoreClaimRecoveryCandidate {
        model_id: OLD_MODEL.into(),
        run_id: "run_old".into(),
        claimed_at_ms: 4,
        resume_attempts: 0,
    };
    assert!(matches!(
        store.abandon_orphaned_core_model_claim(&lock, SESSION, &owner_id, &expected, 10),
        Err(StoreError::Unavailable(_))
    ));
    assert!(store.has_execution_claim(SESSION).unwrap());
}
