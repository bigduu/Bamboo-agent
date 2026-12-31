//! Token-usage estimation shared by the LLM-compatibility surfaces
//! (anthropic / openai / gemini). Previously triplicated as a per-surface
//! `usage.rs`; unified here since the bodies were byte-identical.

use bamboo_agent_core::Message;
use bamboo_compression::{TiktokenTokenCounter, TokenCounter};
use bamboo_llm::types::ProviderUsageSnapshot;
use bamboo_metrics::types::{ForwardTokenDetails, TokenUsage as MetricsTokenUsage};

pub(crate) fn estimate_prompt_tokens(messages: &[Message]) -> u64 {
    let counter = TiktokenTokenCounter::default();
    u64::from(counter.count_messages(messages))
}

pub(crate) fn estimate_text_tokens(text: &str) -> u64 {
    let counter = TiktokenTokenCounter::default();
    u64::from(counter.count_text(text))
}

pub(crate) fn build_estimated_usage(
    prompt_tokens: u64,
    completion_tokens: u64,
) -> MetricsTokenUsage {
    MetricsTokenUsage {
        prompt_tokens,
        completion_tokens,
        total_tokens: prompt_tokens.saturating_add(completion_tokens),
    }
}

/// Prefer reported counts independently. Missing totals fall back to a
/// saturating sum, without adding estimated fields to the client response.
pub(in crate::handlers) fn forward_usage(
    usage: ProviderUsageSnapshot,
    estimated_prompt: u64,
    estimate_completion: impl FnOnce() -> u64,
) -> (MetricsTokenUsage, Option<ForwardTokenDetails>) {
    let mut counts = build_estimated_usage(
        usage.input_tokens.unwrap_or(estimated_prompt),
        usage.output_tokens.unwrap_or_else(estimate_completion),
    );
    if let Some(total) = usage.total_tokens {
        counts.total_tokens = total;
    }
    let details = ForwardTokenDetails {
        cache_creation_input_tokens: usage.cache_creation_input_tokens,
        cache_read_input_tokens: usage.cache_read_input_tokens,
        cache_write_input_tokens: usage.cache_write_input_tokens,
        reasoning_output_tokens: usage.reasoning_tokens,
    };
    (counts, (!details.is_empty()).then_some(details))
}
