//! Read-only context budget arithmetic shared by `session.budget` and the
//! automatic-compaction threshold. The caller projects model-specific history
//! and supplies the provider count plus tokens estimated since that count.

use serde::Serialize;

const RESERVE_MIN: u64 = 16_000;
const RESERVE_SHARE_PERCENT: u64 = 15;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PromptTokenEstimate {
    /// The latest successful count reported by the current model, including its
    /// input, cache read/write, output and reasoning tokens. Zero without an anchor.
    pub measured: u64,
    /// Tokens added since that count, or the whole projected request without an anchor.
    pub estimated: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ModelWindow {
    /// Model input limit. Zero means unknown and falls back to `context`.
    pub input: u64,
    /// Model context limit. Zero means unknown.
    pub context: u64,
}

impl ModelWindow {
    pub fn input_window(self) -> u64 {
        if self.input > 0 {
            self.input
        } else {
            self.context
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BudgetSettings {
    pub auto: bool,
    /// Explicit token reserve. A value at least as large as the window is
    /// ignored, matching the old engine's behavior.
    pub buffer: Option<u64>,
    /// Working window: the share of the model window, in thousandths
    /// (1..=1000), that automatic compaction works in. See `working_ceiling`.
    pub width_permille: Option<u16>,
}

impl Default for BudgetSettings {
    fn default() -> Self {
        Self {
            auto: true,
            buffer: None,
            width_permille: None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct SessionBudget {
    /// Estimated tokens in the next model request.
    pub used: u64,
    /// Effective input window; zero when both supplied limits are unknown.
    pub window: u64,
    /// Automatic compaction threshold. Absent with unknown window or auto disabled.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ceiling: Option<u64>,
}

impl SessionBudget {
    /// The numerical threshold only. The runner must also suppress compaction
    /// immediately after a completed compaction or before measuring a native window.
    pub fn at_auto_compaction_threshold(self) -> bool {
        self.ceiling.is_some_and(|ceiling| self.used >= ceiling)
    }
}

/// Reproduces the old engine's `calculateCeiling` for a known model window.
/// Unknown windows do not produce an automatic threshold.
pub fn compaction_ceiling(limits: ModelWindow, buffer: Option<u64>) -> Option<u64> {
    let window = limits.input_window();
    if window == 0 {
        return None;
    }
    if let Some(buffer) = buffer.filter(|buffer| *buffer < window) {
        return Some(window - buffer);
    }
    let reserve_share =
        (window / 100) * RESERVE_SHARE_PERCENT + ((window % 100) * RESERVE_SHARE_PERCENT) / 100;
    let reserve = reserve_share.max(if window >= 2 * RESERVE_MIN {
        RESERVE_MIN
    } else {
        0
    });
    Some(window - reserve)
}

/// The automatic threshold with a working window: compaction starts at 85%
/// of the window's share (the same reserve share as a whole window), and
/// never later than the model's own threshold. A narrower window makes each
/// step cheaper; the model window itself is unchanged.
pub fn working_ceiling(
    limits: ModelWindow,
    buffer: Option<u64>,
    width_permille: Option<u16>,
) -> Option<u64> {
    let ceiling = compaction_ceiling(limits, buffer)?;
    let Some(width) = width_permille.filter(|width| (1..1000).contains(width)) else {
        return Some(ceiling);
    };
    let share = u128::from(limits.input_window()) * u128::from(width) * 85 / 100_000;
    Some(ceiling.min(u64::try_from(share).unwrap_or(u64::MAX)))
}

/// Pure `session.budget` calculation. The caller must derive `measured` and
/// `estimated` from the same projected request that automatic compaction uses;
/// this function neither loads a session nor changes it.
pub fn session_budget(
    tokens: PromptTokenEstimate,
    limits: ModelWindow,
    settings: BudgetSettings,
) -> SessionBudget {
    SessionBudget {
        used: tokens.measured.saturating_add(tokens.estimated),
        window: limits.input_window(),
        ceiling: settings
            .auto
            .then(|| working_ceiling(limits, settings.buffer, settings.width_permille))
            .flatten(),
    }
}
