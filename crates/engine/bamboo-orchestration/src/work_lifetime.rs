//! A managed Work owns its execution lifetime; a generic Child default is not
//! an implicit Work quota. The Host must prove the current Native execution.

/// A delegating caller may tighten an ordinary Child's per-run limit. Keep
/// this separate from Host overrides, which can also constrain managed Work.
pub const REQUESTED_CHILD_TOTAL_SECS: &str = "child_watchdog.requested_max_total_secs";

/// Safe to return without exposing the selected backend or its configuration.
pub const UNSUPPORTED_CHILD_TOTAL: &str = "max_total_secs requires a built-in local Bamboo Worker";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChildTotalLimit {
    Default(i64),
    Explicit(i64),
}

impl ChildTotalLimit {
    /// Explicit owner limits remain effective even when equal to the default.
    /// Missing/stale/remote execution evidence retains ordinary Child policy.
    pub fn enforced_seconds(self, current_native_work: bool) -> Option<i64> {
        match self {
            Self::Default(_) if current_native_work => None,
            Self::Default(seconds) | Self::Explicit(seconds) => Some(seconds),
        }
    }
}
