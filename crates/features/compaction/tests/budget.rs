use linden_feature_compaction::budget::{
    compaction_ceiling, session_budget, working_ceiling, BudgetSettings, ModelWindow,
    PromptTokenEstimate,
};
use serde_json::json;

fn limits(input: u64, context: u64) -> ModelWindow {
    ModelWindow { input, context }
}

#[test]
fn input_limit_wins_and_estimate_includes_the_measured_prompt_and_new_tail() {
    let budget = session_budget(
        PromptTokenEstimate {
            measured: 80_000,
            estimated: 20_000,
        },
        limits(200_000, 256_000),
        BudgetSettings::default(),
    );
    assert_eq!(budget.used, 100_000);
    assert_eq!(budget.window, 200_000);
    assert_eq!(budget.ceiling, Some(170_000));
    assert!(!budget.at_auto_compaction_threshold());
    assert_eq!(
        serde_json::to_value(budget).unwrap(),
        json!({
            "used": 100_000, "window": 200_000, "ceiling": 170_000,
        })
    );
}

#[test]
fn unknown_input_limit_falls_back_to_context_then_unknown_stays_unbounded() {
    let known = session_budget(
        PromptTokenEstimate {
            measured: 0,
            estimated: 48_000,
        },
        limits(0, 64_000),
        BudgetSettings::default(),
    );
    assert_eq!(known.window, 64_000);
    assert_eq!(known.ceiling, Some(48_000));
    assert!(known.at_auto_compaction_threshold());

    let unknown = session_budget(
        PromptTokenEstimate {
            measured: 4_000,
            estimated: 1_000,
        },
        limits(0, 0),
        BudgetSettings::default(),
    );
    assert_eq!(unknown.window, 0);
    assert_eq!(unknown.ceiling, None);
    assert!(!unknown.at_auto_compaction_threshold());
    assert_eq!(
        serde_json::to_value(unknown).unwrap(),
        json!({
            "used": 5_000, "window": 0,
        })
    );
}

#[test]
fn automatic_compaction_off_hides_threshold_but_preserves_usage() {
    let budget = session_budget(
        PromptTokenEstimate {
            measured: 20_000,
            estimated: 1,
        },
        limits(24_000, 24_000),
        BudgetSettings {
            auto: false,
            buffer: Some(100),
            width_permille: None,
        },
    );
    assert_eq!(budget.used, 20_001);
    assert_eq!(budget.window, 24_000);
    assert_eq!(budget.ceiling, None);
    assert!(!budget.at_auto_compaction_threshold());
}

#[test]
fn default_reserve_matches_small_and_large_window_boundaries() {
    // Below 32k, the reserve is 15%; from 32k onward it is at least 16k.
    assert_eq!(compaction_ceiling(limits(1_000, 0), None), Some(850));
    assert_eq!(compaction_ceiling(limits(31_999, 0), None), Some(27_200));
    assert_eq!(compaction_ceiling(limits(32_000, 0), None), Some(16_000));
    assert_eq!(compaction_ceiling(limits(64_000, 0), None), Some(48_000));
    assert_eq!(compaction_ceiling(limits(200_000, 0), None), Some(170_000));
}

#[test]
fn explicit_buffer_overrides_default_unless_it_leaves_no_room() {
    let model = limits(64_000, 0);
    assert_eq!(compaction_ceiling(model, Some(2_000)), Some(62_000));
    assert_eq!(compaction_ceiling(model, Some(0)), Some(64_000));
    assert_eq!(compaction_ceiling(model, Some(64_000)), Some(48_000));
    assert_eq!(compaction_ceiling(model, Some(80_000)), Some(48_000));
}

#[test]
fn threshold_is_inclusive_and_token_totals_do_not_overflow() {
    let near = session_budget(
        PromptTokenEstimate {
            measured: 39_999,
            estimated: 8_000,
        },
        limits(64_000, 0),
        BudgetSettings::default(),
    );
    assert!(!near.at_auto_compaction_threshold());
    let due = session_budget(
        PromptTokenEstimate {
            measured: 40_000,
            estimated: 8_000,
        },
        limits(64_000, 0),
        BudgetSettings::default(),
    );
    assert!(due.at_auto_compaction_threshold());
    let saturated = session_budget(
        PromptTokenEstimate {
            measured: u64::MAX,
            estimated: 1,
        },
        limits(u64::MAX, 0),
        BudgetSettings::default(),
    );
    assert_eq!(saturated.used, u64::MAX);
    assert_eq!(saturated.ceiling, Some(15_679_732_462_653_118_873));
    assert!(saturated.at_auto_compaction_threshold());
}

#[test]
fn working_window_compacts_at_85_percent_of_its_share_and_never_later() {
    let wide = limits(400_000, 400_000);
    assert_eq!(working_ceiling(wide, None, Some(600)), Some(204_000));
    assert_eq!(working_ceiling(wide, None, Some(200)), Some(68_000));
    // The whole window keeps the model's own rule, including its reserve.
    assert_eq!(working_ceiling(wide, None, Some(1_000)), Some(340_000));
    assert_eq!(working_ceiling(wide, None, None), Some(340_000));
    // A share above the model's own threshold never delays compaction.
    let small = limits(32_000, 32_000);
    assert_eq!(working_ceiling(small, None, Some(800)), Some(16_000));
    let budget = session_budget(
        PromptTokenEstimate {
            measured: 70_000,
            estimated: 0,
        },
        wide,
        BudgetSettings {
            auto: true,
            buffer: None,
            width_permille: Some(200),
        },
    );
    assert_eq!(budget.ceiling, Some(68_000));
    assert!(budget.at_auto_compaction_threshold());
}
