//! Core types for token budget management.
//!
//! TokenBudget, BudgetStrategy, TokenUsageBreakdown, and TokenBudgetUsage
//! are re-exported from bamboo-domain-session.
//! This file keeps PreparedContext and BudgetError in the facade for Phase 1.

// Re-exported from domain crate
pub use bamboo_domain::budget_types::{
    BudgetStrategy, TokenBudget, TokenBudgetUsage, TokenUsageBreakdown,
};

use thiserror::Error;

/// Result of context preparation with budget enforcement.
#[derive(Debug, Clone)]
pub struct PreparedContext {
    /// Messages prepared for LLM (may be truncated)
    pub messages: Vec<bamboo_domain::Message>,
    /// Token usage breakdown
    pub token_usage: TokenUsageBreakdown,
    /// Whether truncation occurred
    pub truncation_occurred: bool,
    /// Number of message segments removed
    pub segments_removed: usize,
    /// Message IDs newly archived by this preparation pass.
    pub compressed_message_ids: Vec<String>,
    /// Number of long tool outputs replaced with prompt-side cached summaries.
    pub prompt_cached_tool_outputs: usize,
    /// Tokens saved by prompt-side tool output compaction in this preparation pass.
    pub prompt_cached_tool_tokens_saved: u32,
}

impl PreparedContext {
    /// A context whose messages have not been truncated, compressed or cached.
    pub fn unmodified(
        messages: Vec<bamboo_domain::Message>,
        token_usage: TokenUsageBreakdown,
    ) -> Self {
        Self {
            messages,
            token_usage,
            truncation_occurred: false,
            segments_removed: 0,
            compressed_message_ids: Vec::new(),
            prompt_cached_tool_outputs: 0,
            prompt_cached_tool_tokens_saved: 0,
        }
    }
}

/// Errors that can occur during budget management.
#[derive(Debug, Error)]
pub enum BudgetError {
    #[error("System prompt ({system_tokens} tokens) exceeds available budget ({available_tokens} tokens)")]
    SystemPromptTooLarge {
        system_tokens: u32,
        available_tokens: u32,
    },

    #[error("Single message ({message_tokens} tokens) exceeds available budget ({available_tokens} tokens). Consider splitting the message or attaching as a file.")]
    SingleMessageTooLarge {
        message_tokens: u32,
        available_tokens: u32,
    },

    #[error("Failed to count tokens: {0}")]
    TokenCountError(String),

    #[error("Context summarization failed: {0}")]
    SummaryGenerationError(String),

    #[error("The Messages route for summary model '{model}' requires a known output limit")]
    SummaryOutputLimitMissing { model: String },

    #[error(
        "The model returned an empty summary during {stage} stage {stage_index}/{stage_count}"
    )]
    EmptySummaryResponse {
        stage: String,
        stage_index: usize,
        stage_count: usize,
    },

    #[error(
        "The model returned a truncated summary during {stage} stage {stage_index}/{stage_count}"
    )]
    IncompleteSummaryResponse {
        stage: String,
        stage_index: usize,
        stage_count: usize,
    },

    #[error("Failed to segment messages: {0}")]
    SegmentationError(String),
}
