//! Token budget management for LLM conversations.
//!
//! This module provides token budget management to prevent context window overflow
//! while maintaining conversation continuity. It implements a hybrid approach
//! combining rolling summary with recent message windowing.
//!
//! # Key Components
//!
//! - [`types`]: Core types like `TokenBudget`, `BudgetStrategy`, `PreparedContext`
//! - [`counter`]: Token counting via BPE tokenizer (tiktoken) or heuristic estimation
//! - [`segmenter`]: Message segmentation preserving tool-call atomicity
//! - [`limits`]: Model context window limits registry
//! - [`preparation`]: Context preparation with budget enforcement
//! - [`summarizer`]: Conversation summarization for context preservation

pub mod compression_tooling;
pub mod counter;
mod file_change_projection;
pub mod history_terms;
pub mod limits;
#[cfg(any(test, feature = "local-minilm"))]
pub mod minilm;
pub mod preparation;
pub mod retrieval_window;
pub mod segmenter;
mod skill_history;
pub mod summarizer;
pub mod threshold_sweep;
pub mod types;

pub use compression_tooling::{
    active_messages_for_budget, apply_compression_plan, build_compression_plan_with_summary,
    build_forced_compression_candidate_plan,
    build_forced_compression_candidate_plan_with_fixed_tokens,
    build_forced_compression_candidate_plan_with_input_costs,
    build_forced_compression_plan_with_summary,
    build_message_summary_candidate_plan_with_fixed_tokens,
    build_message_summary_candidate_plan_with_input_costs, build_summary_prompt,
    compression_summary_message, context_window_usage_percent,
    estimate_context_compression_exposure, estimate_context_compression_exposure_with_fixed_tokens,
    finalize_compression_candidate_plan, normalized_summary_target_ratio,
    normalized_trigger_percent, summary_source_messages, CompressionCandidatePlan, CompressionPlan,
    CompressionPlanError, ContextCompressionExposure, DEFAULT_SUMMARY_TARGET_RATIO,
};
pub use counter::{
    clear_token_count_cache, token_count_cache_stats, HeuristicTokenCounter,
    ProviderVisibleToolEstimate, TiktokenTokenCounter, TokenCountCacheStats, TokenCounter,
};
pub use file_change_projection::project_file_change_results;
pub use limits::{create_budget_for_model, ModelLimitsRegistry};
pub use preparation::{
    estimate_prompt_cache_savings, estimate_prompt_cache_savings_with_fixed_tokens,
    prepare_hybrid_context, prepare_hybrid_context_with_fixed_tokens,
};
pub use retrieval_window::build_retrieval_window_full_archive_plan_with_token_accounting as build_retrieval_window_critical_overflow_plan_with_token_accounting;
pub use retrieval_window::{
    apply_retrieval_window_plan, apply_retrieval_window_plan_with_trigger,
    build_retrieval_window_candidate_plan, build_retrieval_window_candidate_plan_with_fixed_tokens,
    build_retrieval_window_candidate_plan_with_token_accounting,
    build_retrieval_window_full_archive_plan_with_token_accounting,
    effective_retrieval_window_target_tokens, RetrievalWindowApplyError,
    RetrievalWindowApplyResult, RetrievalWindowCandidatePlan, RetrievalWindowPlanError,
    RetrievalWindowPolicy, RetrievalWindowTokenAccounting,
};
pub use segmenter::MessageSegmenter;
pub use summarizer::{HeuristicSummarizer, Summarizer, SummaryManager, SummaryTrigger};
pub use types::{BudgetError, BudgetStrategy, PreparedContext, TokenBudget, TokenUsageBreakdown};
