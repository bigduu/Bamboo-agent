//! Content-free engine request fingerprints for the local usage journal.
//! These describe the input to provider lowering, never a provider cache key.

use crate::{ModelContextResetReason, ReasoningEffort};
use serde::{Deserialize, Serialize};

pub const PROMPT_FRAME_VERSION: u8 = 1;

/// Closed labels prevent arbitrary block identifiers from entering reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FrameSection {
    Tools,
    Base,
    CoreDirectives,
    PacedLoop,
    System,
    StableMessage,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrameFingerprint {
    pub section: FrameSection,
    pub bytes: usize,
    pub sha256: String,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FramePolicy {
    pub reasoning_effort: Option<ReasoningEffort>,
    pub continuation: bool,
    pub parallel_tool_calls: Option<bool>,
    pub required_tool_sha256: Option<String>,
    pub cache_tools: bool,
    pub cache_system: bool,
    pub extended_ttl: bool,
    pub stable_breakpoints: usize,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PromptFrame {
    pub schema_version: u8,
    pub session_birth_us: i64,
    /// Logical order. Providers may lower tools and messages differently.
    pub sections: Vec<FrameFingerprint>,
    pub policy: FramePolicy,
}

#[derive(Debug, Serialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Transition {
    FirstObservation,
    ScopeChanged,
    EpochChanged,
    PrefixChanged,
    PolicyChanged,
    UnexplainedReadDrop,
    Unchanged,
    MissingEvidence,
}

/// Internal evidence shared by live inspection and journal replay. Only the
/// comparison is safe to expose over the diagnostics API.
#[derive(Clone, Copy)]
pub struct FrameSample<'a> {
    pub frame: Option<&'a PromptFrame>,
    pub epoch: Option<u64>,
    pub reset: Option<ModelContextResetReason>,
    pub read: Option<u64>,
}

#[derive(Debug, Serialize)]
pub struct FrameChange {
    pub transition: Transition,
    pub reset: Option<ModelContextResetReason>,
    pub first_changed_section: Option<FrameSection>,
    pub policy_changed: Option<bool>,
    pub effort_changed: Option<bool>,
    pub read_drop: Option<u64>,
}

impl FrameSample<'_> {
    /// Callers compare route and session identity within their own authority.
    pub fn compare(self, prior: Option<Self>, same_scope: bool) -> FrameChange {
        let mut result = FrameChange {
            transition: Transition::MissingEvidence,
            reset: None,
            first_changed_section: None,
            policy_changed: None,
            effort_changed: None,
            read_drop: None,
        };
        let (Some(frame), Some(epoch)) = (self.frame, self.epoch) else {
            return result;
        };
        let Some(old) = prior else {
            result.transition = Transition::FirstObservation;
            return result;
        };
        let (Some(before), Some(old_epoch)) = (old.frame, old.epoch) else {
            return result;
        };
        if !same_scope || before.session_birth_us != frame.session_birth_us {
            result.transition = Transition::ScopeChanged;
            return result;
        }
        let matched = before
            .sections
            .iter()
            .zip(&frame.sections)
            .take_while(|(a, b)| a == b)
            .count();
        result.first_changed_section = frame
            .sections
            .get(matched)
            .or_else(|| before.sections.get(matched))
            .map(|p| p.section);
        let policy_changed = before.policy != frame.policy;
        result.policy_changed = Some(policy_changed);
        result.effort_changed =
            Some(before.policy.reasoning_effort != frame.policy.reasoning_effort);
        result.read_drop = old.read.zip(self.read).map(|(a, b)| a.saturating_sub(b));
        // last_reset_reason persists on later rows. Only an epoch transition is a reset.
        let reset = epoch != old_epoch;
        result.transition = if reset {
            result.reset = self.reset;
            Transition::EpochChanged
        } else if result.first_changed_section.is_some() {
            Transition::PrefixChanged
        } else if policy_changed {
            Transition::PolicyChanged
        } else if result.read_drop.is_some_and(|drop| drop > 0) {
            Transition::UnexplainedReadDrop
        } else {
            Transition::Unchanged
        };

        result
    }
}
