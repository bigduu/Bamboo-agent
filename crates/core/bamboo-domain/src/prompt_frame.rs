//! Content-free engine request fingerprints for the local usage journal.
//! These describe the input to provider lowering, never a provider cache key.

use crate::ReasoningEffort;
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
