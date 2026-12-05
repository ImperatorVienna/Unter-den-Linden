use linden_session_store::{
    CreateSession, GoalStatus, SessionStore, SetGoal, StoreError, GOAL_KEY,
    MAX_GOAL_OBJECTIVE_CHARS,
};
use serde_json::json;

const SESSION: &str = "ses_goal";

fn setup() -> SessionStore {
    let mut store = SessionStore::in_memory().unwrap();
    store
        .create_session(CreateSession {
            id: SESSION.into(),
            parent_id: None,
            directory: Some("/tmp/goal-test".into()),
            title: None,
            permissions: None,
            metadata: None,
            now_ms: 1,
        })
        .unwrap();
    store
}

fn goal<'a>(id: &'a str, objective: &'a str, tokens_now: Option<u64>, now_ms: i64) -> SetGoal<'a> {
    SetGoal {
        goal_id: id,
        objective,
        token_budget: Some(1000),
        time_budget_ms: Some(60_000),
        tokens_now,
        now_ms,
    }
}

#[test]
fn a_new_goal_is_active_and_validated() {
    let mut store = setup();
    assert!(store.goal(SESSION).unwrap().is_none());
    let set = store
        .set_goal(SESSION, &goal("goal_a", "  ship it  ", Some(500), 10))
        .unwrap();
    assert_eq!(set.objective, "ship it");
    assert_eq!(set.status, GoalStatus::Active);
    assert_eq!((set.tokens_used, set.continuations), (0, 0));

    for objective in ["   ", &"x".repeat(MAX_GOAL_OBJECTIVE_CHARS + 1)] {
        assert!(matches!(
            store.set_goal(SESSION, &goal("goal_b", objective, None, 11)),
            Err(StoreError::Invalid(_))
        ));
    }
    let zero = SetGoal {
        token_budget: Some(0),
        ..goal("goal_b", "x", None, 11)
    };
    assert!(matches!(
        store.set_goal(SESSION, &zero),
        Err(StoreError::Invalid(_))
    ));
    assert!(matches!(
        store.set_goal("ses_missing", &goal("goal_b", "x", None, 11)),
        Err(StoreError::NotFound(_))
    ));
    assert_eq!(store.goal(SESSION).unwrap().unwrap().goal_id, "goal_a");
}

#[test]
fn usage_counts_from_the_goal_start_and_ignores_a_replaced_goal() {
    let mut store = setup();
    store
        .set_goal(SESSION, &goal("goal_a", "a", Some(500), 10))
        .unwrap();
    let used = store
        .record_goal_usage(SESSION, "goal_a", Some(800), 1010)
        .unwrap()
        .unwrap();
    assert_eq!(used.tokens_used, 300);
    assert_eq!(used.time_used_at(1010), 1000);
    assert!(!used.over_budget(1010));
    // Unknown usage keeps the last known count.
    let kept = store
        .record_goal_usage(SESSION, "goal_a", None, 2010)
        .unwrap()
        .unwrap();
    assert_eq!(kept.tokens_used, 300);
    assert_eq!(kept.time_used_at(2010), 2000);
    let over = store
        .record_goal_usage(SESSION, "goal_a", Some(1500), 3010)
        .unwrap()
        .unwrap();
    assert!(over.over_budget(3010));

    // Replacing the goal starts its accounting again; late accounting for the
    // old goal is ignored.
    let replaced = store
        .set_goal(SESSION, &goal("goal_b", "b", Some(1500), 4000))
        .unwrap();
    assert_eq!((replaced.tokens_used, replaced.time_used_at(4000)), (0, 0));
    assert!(store
        .record_goal_usage(SESSION, "goal_a", Some(9000), 4100)
        .unwrap()
        .is_none());
    assert_eq!(store.goal(SESSION).unwrap().unwrap().tokens_used, 0);
}

#[test]
fn an_unknown_starting_total_makes_the_first_known_total_the_baseline() {
    let mut store = setup();
    store
        .set_goal(SESSION, &goal("goal_a", "a", None, 10))
        .unwrap();
    let first = store
        .record_goal_usage(SESSION, "goal_a", Some(700), 20)
        .unwrap()
        .unwrap();
    assert_eq!(first.tokens_used, 0);
    let second = store
        .record_goal_usage(SESSION, "goal_a", Some(750), 30)
        .unwrap()
        .unwrap();
    assert_eq!(second.tokens_used, 50);
}

#[test]
fn settling_banks_time_and_only_paused_goals_resume() {
    let mut store = setup();
    store
        .set_goal(SESSION, &goal("goal_a", "a", None, 0))
        .unwrap();
    assert!(matches!(
        store.settle_goal(SESSION, None, GoalStatus::Active, None, None, 5),
        Err(StoreError::Invalid(_))
    ));
    // A stale goal ID does not settle the current goal.
    assert!(store
        .settle_goal(SESSION, Some("goal_old"), GoalStatus::Paused, None, None, 5)
        .unwrap()
        .is_none());
    let paused = store
        .settle_goal(
            SESSION,
            None,
            GoalStatus::Paused,
            Some("Paused by the user."),
            None,
            100,
        )
        .unwrap()
        .unwrap();
    assert_eq!(paused.status, GoalStatus::Paused);
    assert_eq!(paused.reason.as_deref(), Some("Paused by the user."));
    // Paused time does not count.
    assert_eq!(paused.time_used_at(10_000), 100);
    assert!(store
        .settle_goal(SESSION, None, GoalStatus::Complete, None, Some("x"), 200)
        .unwrap()
        .is_none());

    store
        .count_goal_continuation(SESSION, "goal_a", 150)
        .unwrap();
    let resumed = store.resume_goal(SESSION, 1000).unwrap().unwrap();
    assert_eq!(resumed.status, GoalStatus::Active);
    assert_eq!(
        (resumed.continuations, resumed.reason.as_deref()),
        (0, None)
    );
    assert_eq!(resumed.time_used_at(1500), 600);

    let complete = store
        .settle_goal(
            SESSION,
            Some("goal_a"),
            GoalStatus::Complete,
            None,
            Some("tests pass"),
            2000,
        )
        .unwrap()
        .unwrap();
    assert_eq!(complete.evidence.as_deref(), Some("tests pass"));
    assert!(store.resume_goal(SESSION, 3000).unwrap().is_none());
    assert!(store.clear_goal(SESSION).unwrap());
    assert!(!store.clear_goal(SESSION).unwrap());
    assert!(store.goal(SESSION).unwrap().is_none());
}

#[test]
fn continuations_count_per_goal_and_reset_when_the_user_writes() {
    let mut store = setup();
    store
        .set_goal(SESSION, &goal("goal_a", "a", None, 0))
        .unwrap();
    store
        .count_goal_continuation(SESSION, "goal_a", 10)
        .unwrap();
    store
        .count_goal_continuation(SESSION, "goal_a", 20)
        .unwrap();
    store
        .count_goal_continuation(SESSION, "goal_old", 30)
        .unwrap();
    let counted = store.goal(SESSION).unwrap().unwrap();
    assert_eq!(
        (counted.continuations, counted.last_continued_at_ms),
        (2, Some(20))
    );
    store.reset_goal_continuations(SESSION, 40).unwrap();
    let reset = store.goal(SESSION).unwrap().unwrap();
    assert_eq!((reset.continuations, reset.last_continued_at_ms), (0, None));
}

#[test]
fn the_goal_reaches_the_model_as_an_instruction_source() {
    let mut store = setup();
    let active = json!({"objective": "ship it", "status": "active"});
    store
        .observe_instruction_sources(SESSION, vec![(GOAL_KEY.into(), active)], 1)
        .unwrap();
    let initial = store.render_instruction_initial(SESSION).unwrap().unwrap();
    assert!(initial.contains("ship it"), "{initial}");
    assert!(initial.contains("goal_complete"), "{initial}");

    let complete = json!({"objective": "ship it", "status": "complete"});
    let notice = store
        .observe_instruction_sources(SESSION, vec![(GOAL_KEY.into(), complete)], 2)
        .unwrap()
        .notice
        .unwrap();
    assert_eq!(notice.sources, vec![GOAL_KEY.to_owned()]);

    let removed = store
        .observe_instruction_sources(SESSION, vec![], 3)
        .unwrap()
        .notice
        .unwrap();
    assert!(
        removed.text.contains("cleared the goal"),
        "{}",
        removed.text
    );

    for invalid in [
        json!({"objective": "", "status": "active"}),
        json!({"objective": "x", "status": "done"}),
        json!({"objective": "x", "status": "active", "extra": 1}),
    ] {
        assert!(store
            .observe_instruction_sources(SESSION, vec![(GOAL_KEY.into(), invalid)], 4)
            .is_err());
    }
}
