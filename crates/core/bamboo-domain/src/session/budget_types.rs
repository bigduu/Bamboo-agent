//! Budget types needed by the session domain.

use serde::{Deserialize, Serialize};

/// Planning window when neither the model nor the user supplies one.
pub const DEFAULT_MAX_CONTEXT_TOKENS: u32 = 475_000;

/// Token budget configuration for a conversation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenBudget {
    /// Joint input/output window used for planning.
    pub max_context_tokens: u32,
    /// The window is a planning estimate. Enforce any independent limits only.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub context_window_is_estimate: bool,
    /// Maximum tokens available for model output. Use `u32::MAX` when unknown.
    pub max_output_tokens: u32,
    /// An independently reported input ceiling, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_input_tokens: Option<u32>,
    /// Amount to reserve during prompt preparation. An absent reserve uses the
    /// full output ceiling and keeps the fixed budget contract.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_reserve_tokens: Option<u32>,
    /// Budget enforcement strategy
    pub strategy: BudgetStrategy,
    /// Safety margin for tokenizer estimation errors
    #[serde(default = "default_safety_margin")]
    pub safety_margin: u32,
    /// Proactive compression trigger as a percentage of the compression window.
    ///
    /// Combined with the request input ceiling and dynamically reserved working space.
    #[serde(default = "default_compression_trigger_percent")]
    pub compression_trigger_percent: u8,
    /// Compression target as a percentage of the compression window.
    #[serde(default = "default_compression_target_percent")]
    pub compression_target_percent: u8,
    /// Optional legacy reserve measured from the compression window.
    ///
    /// A non-zero value can tighten the dynamically calculated trigger, but
    /// never postpone a configured percentage or consume reserved output space.
    #[serde(default = "default_working_reserve_tokens")]
    pub working_reserve_tokens: u32,
    /// Fallback percentage trigger when the context window is too small for the fixed
    /// reserve (i.e. `compression_window_tokens() < working_reserve_tokens * 2`).
    #[serde(default = "default_fallback_trigger_percent")]
    pub fallback_trigger_percent: u8,
    /// Minimum tool output character length required before prompt-side cache compaction.
    #[serde(default = "default_prompt_cache_min_tool_output_chars")]
    pub prompt_cache_min_tool_output_chars: u32,
    /// Leading excerpt length (chars) kept in cached tool output summaries.
    #[serde(default = "default_prompt_cache_head_chars")]
    pub prompt_cache_head_chars: u32,
    /// Trailing excerpt length (chars) kept in cached tool output summaries.
    #[serde(default = "default_prompt_cache_tail_chars")]
    pub prompt_cache_tail_chars: u32,
    /// Number of latest user turns protected from prompt-side cache compaction.
    #[serde(default = "default_prompt_cache_recent_user_turns")]
    pub prompt_cache_recent_user_turns: u8,
    /// Number of latest tool call chains protected from prompt-side cache compaction.
    #[serde(default = "default_prompt_cache_recent_tool_chains")]
    pub prompt_cache_recent_tool_chains: u8,
    /// Maximum tokens allowed per single tool output. 0 = use byte-based fallback only.
    #[serde(default)]
    pub max_tool_output_tokens: u32,
}

fn default_safety_margin() -> u32 {
    1000
}

fn default_compression_trigger_percent() -> u8 {
    80
}

fn default_compression_target_percent() -> u8 {
    25
}

fn default_working_reserve_tokens() -> u32 {
    0
}

fn default_fallback_trigger_percent() -> u8 {
    75
}

fn default_prompt_cache_min_tool_output_chars() -> u32 {
    1_200
}

fn default_prompt_cache_head_chars() -> u32 {
    280
}

fn default_prompt_cache_tail_chars() -> u32 {
    180
}

fn default_prompt_cache_recent_user_turns() -> u8 {
    2
}

fn default_prompt_cache_recent_tool_chains() -> u8 {
    2
}

/// Effective compression range for one resolved model budget.
///
/// Targets retain a whole compression-window percentage so retrieval receipts
/// reproduce the exact token arithmetic. A zero trigger/target means no
/// positive range is feasible.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CompressionThresholds {
    pub input_limit: u32,
    pub headroom: u32,
    pub trigger_tokens: u32,
    pub target_tokens: u32,
    pub target_usage_percent: u8,
}

impl TokenBudget {
    pub fn new(max_context_tokens: u32, max_output_tokens: u32, strategy: BudgetStrategy) -> Self {
        let safety_margin = calculate_safety_margin(max_context_tokens);
        Self {
            max_context_tokens,
            context_window_is_estimate: false,
            max_output_tokens,
            max_input_tokens: None,
            output_reserve_tokens: None,
            strategy,
            safety_margin,
            compression_trigger_percent: default_compression_trigger_percent(),
            compression_target_percent: default_compression_target_percent(),
            working_reserve_tokens: default_working_reserve_tokens(),
            fallback_trigger_percent: default_fallback_trigger_percent(),
            prompt_cache_min_tool_output_chars: default_prompt_cache_min_tool_output_chars(),
            prompt_cache_head_chars: default_prompt_cache_head_chars(),
            prompt_cache_tail_chars: default_prompt_cache_tail_chars(),
            prompt_cache_recent_user_turns: default_prompt_cache_recent_user_turns(),
            prompt_cache_recent_tool_chains: default_prompt_cache_recent_tool_chains(),
            max_tool_output_tokens: 0,
        }
    }

    pub fn with_safety_margin(
        max_context_tokens: u32,
        max_output_tokens: u32,
        strategy: BudgetStrategy,
        safety_margin: u32,
    ) -> Self {
        Self {
            max_context_tokens,
            context_window_is_estimate: false,
            max_output_tokens,
            max_input_tokens: None,
            output_reserve_tokens: None,
            strategy,
            safety_margin,
            compression_trigger_percent: default_compression_trigger_percent(),
            compression_target_percent: default_compression_target_percent(),
            working_reserve_tokens: default_working_reserve_tokens(),
            fallback_trigger_percent: default_fallback_trigger_percent(),
            prompt_cache_min_tool_output_chars: default_prompt_cache_min_tool_output_chars(),
            prompt_cache_head_chars: default_prompt_cache_head_chars(),
            prompt_cache_tail_chars: default_prompt_cache_tail_chars(),
            prompt_cache_recent_user_turns: default_prompt_cache_recent_user_turns(),
            prompt_cache_recent_tool_chains: default_prompt_cache_recent_tool_chains(),
            max_tool_output_tokens: 0,
        }
    }

    /// Maximum estimated input tokens that may be sent in one model request.
    ///
    /// Prompt preparation reserves working space and the counting margin, then
    /// intersects the result with any independent input ceiling.
    pub fn max_request_input_tokens(&self) -> u32 {
        if self.context_window_is_estimate && self.max_input_tokens.is_some() {
            return self.input_ceiling();
        }
        self.max_context_tokens
            .saturating_sub(self.output_reserve())
            .saturating_sub(self.safety_margin)
            .min(self.input_ceiling())
    }

    pub fn joint_context_limit(&self) -> Option<u32> {
        (!self.context_window_is_estimate).then_some(self.max_context_tokens)
    }

    pub fn output_token_limit(&self) -> Option<u32> {
        (self.max_output_tokens != u32::MAX).then_some(self.max_output_tokens)
    }

    pub fn output_reserve(&self) -> u32 {
        self.output_reserve_tokens
            .unwrap_or_else(|| {
                self.output_token_limit()
                    .unwrap_or(self.safety_margin.max(1))
            })
            .min(self.max_output_tokens)
    }

    pub fn input_ceiling(&self) -> u32 {
        self.max_input_tokens
            .map_or(u32::MAX, |limit| limit.saturating_sub(self.safety_margin))
    }

    /// Capacity used for input pressure and compression percentages.
    pub fn compression_window_tokens(&self) -> u32 {
        self.max_context_tokens
            .min(self.max_input_tokens.unwrap_or(u32::MAX))
    }

    pub fn context_pressure(&self, estimated_input_tokens: u32) -> Option<ContextPressureUsage> {
        let window_tokens = self.compression_window_tokens();
        (window_tokens > 0).then(|| ContextPressureUsage {
            estimated_input_tokens,
            window_tokens,
            usage_percent: f64::from(estimated_input_tokens) / f64::from(window_tokens) * 100.0,
            trigger_tokens: self.compression_trigger_context_tokens(),
        })
    }

    /// Maximum output that fits the measured request and this model's window.
    pub fn output_limit_for_input(&self, input_tokens: u32) -> u32 {
        if input_tokens > self.input_ceiling() {
            return 0;
        }
        let joint_limit = self.joint_context_limit().map_or(u32::MAX, |context| {
            context
                .saturating_sub(input_tokens)
                .saturating_sub(self.safety_margin)
        });
        joint_limit.min(self.max_output_tokens)
    }

    /// Resolve one range shared by summarization, archival and prompt fitting.
    ///
    /// Besides output and tokenizer reserves already removed from the input
    /// ceiling, leave up to another fifth of that input ceiling for work between
    /// checks. The reserve scales with the actual output/safety allowances;
    /// fixed legacy settings may only move the trigger earlier.
    pub fn compression_thresholds(&self) -> CompressionThresholds {
        let window = self.compression_window_tokens();
        let input_limit = self.max_request_input_tokens();
        let headroom = self
            .output_reserve()
            .max(self.safety_margin)
            .max(1)
            .min((input_limit / 5).max(1));
        let unavailable = CompressionThresholds {
            input_limit,
            headroom,
            ..CompressionThresholds::default()
        };
        if window == 0 || input_limit <= 1 {
            return unavailable;
        }
        let percentage_tokens =
            |percent: u32| ((u64::from(window) * u64::from(percent)) / 100) as u32;
        let mut trigger =
            percentage_tokens(normalize_trigger_percent(self.compression_trigger_percent))
                .min(input_limit.saturating_sub(headroom));
        if self.working_reserve_tokens > 0 {
            let legacy_trigger = if window >= self.working_reserve_tokens.saturating_mul(2) {
                window.saturating_sub(self.working_reserve_tokens)
            } else {
                percentage_tokens(normalize_trigger_percent(self.fallback_trigger_percent))
            };
            trigger = trigger.min(legacy_trigger);
        }
        if trigger <= 1 {
            return unavailable;
        }
        let largest_target_percent = (u64::from(trigger - 1) * 100 / u64::from(window)) as u32;
        let target_usage_percent = normalize_target_percent(self.compression_target_percent)
            .min(largest_target_percent) as u8;
        let target_tokens = percentage_tokens(u32::from(target_usage_percent));
        if target_usage_percent == 0 || target_tokens == 0 {
            return unavailable;
        }
        CompressionThresholds {
            input_limit,
            headroom,
            trigger_tokens: trigger,
            target_tokens,
            target_usage_percent,
        }
    }

    pub fn compression_trigger_context_tokens(&self) -> u32 {
        self.compression_thresholds().trigger_tokens
    }

    pub fn compression_target_context_tokens(&self) -> u32 {
        self.compression_thresholds().target_tokens
    }

    pub fn for_model(max_context_tokens: u32) -> Self {
        let mut budget = Self::new(max_context_tokens, u32::MAX, BudgetStrategy::default());
        budget.output_reserve_tokens = Some(budget.safety_margin.max(1));
        budget
    }
}

fn calculate_safety_margin(max_context_tokens: u32) -> u32 {
    let margin = (max_context_tokens as f64 * 0.01) as u32;
    margin.clamp(100, 2000)
}

fn normalize_trigger_percent(value: u8) -> u32 {
    match value {
        0 => 100,
        1..=100 => value as u32,
        _ => 100,
    }
}

fn normalize_target_percent(value: u8) -> u32 {
    let raw = match value {
        0 => 25u32,
        1..=100 => value as u32,
        _ => 25u32,
    };
    raw.clamp(1, 99)
}

impl Default for TokenBudget {
    fn default() -> Self {
        Self {
            context_window_is_estimate: true,
            ..Self::for_model(DEFAULT_MAX_CONTEXT_TOKENS)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BudgetStrategy {
    Window {
        size: usize,
    },
    Hybrid {
        window_size: usize,
        enable_summarization: bool,
    },
}

impl Default for BudgetStrategy {
    fn default() -> Self {
        Self::Hybrid {
            window_size: 20,
            enable_summarization: true,
        }
    }
}

/// Detailed token usage breakdown.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenUsageBreakdown {
    pub system_tokens: u32,
    pub summary_tokens: u32,
    pub window_tokens: u32,
    pub total_tokens: u32,
    pub budget_limit: u32,
}

impl TokenUsageBreakdown {
    pub fn usage_percentage(&self) -> f64 {
        if self.budget_limit == 0 {
            return 0.0;
        }
        (self.total_tokens as f64 / self.budget_limit as f64) * 100.0
    }
}

/// Provider-reported prompt usage for one completed LLM call.
///
/// `input_tokens` is the normalized fresh (non-cached) input. Together with
/// cache reads and cache creation it forms the disjoint prompt total used for
/// an exact prefix-cache hit rate.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ProviderPromptUsage {
    #[serde(default)]
    pub input_tokens: u64,
    #[serde(default)]
    pub cache_creation_input_tokens: u64,
    #[serde(default)]
    pub cache_read_input_tokens: u64,
    /// True when a prompt-preparation/compression snapshot is carrying the
    /// previous completed call forward while the next provider result is not
    /// available yet.
    #[serde(default)]
    pub retained_from_previous_call: bool,
}

impl ProviderPromptUsage {
    pub fn total_input_tokens(&self) -> u64 {
        self.input_tokens
            .saturating_add(self.cache_creation_input_tokens)
            .saturating_add(self.cache_read_input_tokens)
    }

    pub fn cache_hit_rate(&self) -> Option<f64> {
        let total = self.total_input_tokens();
        if total == 0 {
            return None;
        }
        Some(self.cache_read_input_tokens as f64 / total as f64)
    }
}

/// Estimated input pressure against the model's effective compression window.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct ContextPressureUsage {
    pub estimated_input_tokens: u32,
    pub window_tokens: u32,
    /// Preflight may raise this estimate using the last observed pressure.
    pub usage_percent: f64,
    pub trigger_tokens: u32,
}

/// Token budget usage information sent to frontend.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TokenBudgetUsage {
    pub system_tokens: u32,
    pub summary_tokens: u32,
    pub window_tokens: u32,
    pub total_tokens: u32,
    #[serde(default)]
    pub max_context_tokens: u32,
    pub budget_limit: u32,
    pub truncation_occurred: bool,
    pub segments_removed: usize,
    #[serde(default)]
    pub prompt_cached_tool_outputs: usize,
    #[serde(default)]
    pub prompt_cached_tool_tokens_saved: u32,
    #[serde(default)]
    pub thinking_tokens: u32,
    #[serde(default)]
    pub cache_read_input_tokens: u32,
    /// Exact provider-side prompt/cache split for the latest completed call.
    /// `None` means this snapshot was prepared before the provider completed,
    /// or the provider did not report usable prompt usage.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_prompt_usage: Option<ProviderPromptUsage>,
    /// Provider-visible request estimate, separate from the legacy message
    /// breakdown and the provider's reported usage and cache counters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_pressure: Option<ContextPressureUsage>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_rate_distinguishes_empty_prompts_from_zero_hits() {
        let mut usage = ProviderPromptUsage::default();
        assert_eq!(usage.cache_hit_rate(), None);
        usage.input_tokens = 2;
        usage.cache_creation_input_tokens = 1;
        assert_eq!(usage.cache_hit_rate(), Some(0.0));
        usage.cache_read_input_tokens = 1;
        assert_eq!(usage.cache_hit_rate(), Some(0.25));
    }

    #[test]
    fn dynamic_compression_range_reserves_real_output_and_scales_with_window() {
        for (window, output, safety, trigger, target) in [
            (1_000_000, 32_000, 10_000, 800_000, 250_000),
            (200_000, 32_000, 2_000, 134_000, 50_000),
            (32_000, 8_000, 1_000, 18_400, 8_000),
        ] {
            let budget =
                TokenBudget::with_safety_margin(window, output, BudgetStrategy::default(), safety);
            assert_eq!(budget.compression_trigger_context_tokens(), trigger);
            assert_eq!(budget.compression_target_context_tokens(), target);
            assert!(target < trigger);
            assert!(trigger < budget.max_request_input_tokens());
        }
    }

    #[test]
    fn dynamic_compression_range_never_promotes_a_tight_explicit_trigger() {
        let mut budget =
            TokenBudget::with_safety_margin(1_000_000, 32_000, BudgetStrategy::default(), 10_000);
        budget.compression_trigger_percent = 35;
        budget.compression_target_percent = 10;
        budget.working_reserve_tokens = 50_000;
        assert_eq!(budget.compression_trigger_context_tokens(), 350_000);
        assert_eq!(budget.compression_target_context_tokens(), 100_000);
    }

    #[test]
    fn dynamic_compression_range_retains_a_feasible_higher_explicit_target() {
        let mut budget =
            TokenBudget::with_safety_margin(1_000_000, 32_000, BudgetStrategy::default(), 10_000);
        budget.compression_trigger_percent = 90;
        budget.compression_target_percent = 75;
        let thresholds = budget.compression_thresholds();
        assert_eq!(thresholds.trigger_tokens, 900_000);
        assert_eq!(thresholds.target_tokens, 750_000);
        assert_eq!(thresholds.target_usage_percent, 75);
    }

    #[test]
    fn dynamic_compression_range_marks_an_unrepresentable_input_ceiling_unavailable() {
        let budget = TokenBudget::with_safety_margin(1_000, 990, BudgetStrategy::default(), 0);
        let thresholds = budget.compression_thresholds();
        assert_eq!(thresholds.input_limit, 10);
        assert_eq!(thresholds.trigger_tokens, 0);
        assert_eq!(thresholds.target_tokens, 0);
        assert_eq!(thresholds.target_usage_percent, 0);
    }

    #[test]
    fn dynamic_compression_range_handles_the_full_u32_window_without_overflow() {
        let budget =
            TokenBudget::with_safety_margin(u32::MAX, u32::MAX / 2, BudgetStrategy::default(), 1);
        let thresholds = budget.compression_thresholds();
        assert!(thresholds.target_tokens > 1_000_000_000);
        assert!(thresholds.target_tokens < thresholds.trigger_tokens);
        assert!(thresholds.trigger_tokens < thresholds.input_limit);
    }

    #[test]
    fn fixed_reserve_takes_effect_at_twice_the_reserve() {
        // Below 100k the configured fallback applies. At and above 100k reserve 50k,
        // without postponing an earlier dynamic trigger.
        for (window, fallback, expected) in [
            (60_000, 75, 45_000),
            (99_000, 75, 74_250),
            (99_000, 63, 62_370),
            (99_999, 75, 74_999),
            (100_000, 75, 50_000),
            (100_001, 75, 50_001),
            (200_000, 75, 150_000),
            (1_000_000, 75, 800_000),
        ] {
            let mut budget = TokenBudget::for_model(window);
            budget.working_reserve_tokens = 50_000;
            budget.fallback_trigger_percent = fallback;
            assert_eq!(
                budget.compression_trigger_context_tokens(),
                expected,
                "window {window}, fallback {fallback}%"
            );
        }
    }

    #[test]
    fn zero_context_window_returns_zero_trigger() {
        let budget = TokenBudget {
            max_context_tokens: 0,
            working_reserve_tokens: 50_000,
            ..TokenBudget::for_model(1)
        };
        assert_eq!(budget.compression_trigger_context_tokens(), 0);
    }

    #[test]
    fn legacy_percentage_mode_when_reserve_is_zero() {
        let mut budget = TokenBudget::for_model(200_000);
        budget.working_reserve_tokens = 0;
        budget.compression_trigger_percent = 85;
        assert_eq!(budget.compression_trigger_context_tokens(), 170_000);
    }

    #[test]
    fn model_budget_uses_default_compression_and_cache_policy() {
        let budget = TokenBudget::for_model(128_000);
        assert_eq!(budget.compression_trigger_percent, 80);
        assert_eq!(budget.compression_target_percent, 25);
        assert_eq!(budget.prompt_cache_min_tool_output_chars, 1_200);
        assert_eq!(budget.prompt_cache_head_chars, 280);
        assert_eq!(budget.prompt_cache_tail_chars, 180);
        assert_eq!(budget.prompt_cache_recent_user_turns, 2);
        assert_eq!(budget.prompt_cache_recent_tool_chains, 2);
    }

    #[test]
    fn small_window_limits_target_below_the_effective_trigger() {
        for (trigger, target, expected) in [
            (50, 25, (500, 250)),
            (80, 50, (560, 500)),
            (80, 10, (560, 100)),
            (30, 50, (300, 290)),
            (0, 25, (560, 250)),
        ] {
            let mut budget = TokenBudget::with_safety_margin(
                1000,
                200,
                BudgetStrategy::Window { size: 20 },
                100,
            );
            budget.working_reserve_tokens = 0;
            budget.compression_trigger_percent = trigger;
            budget.compression_target_percent = target;
            assert_eq!(
                (
                    budget.compression_trigger_context_tokens(),
                    budget.compression_target_context_tokens()
                ),
                expected,
                "trigger {trigger}, target {target}"
            );
        }
    }

    #[test]
    fn request_input_limit_reserves_output_and_safety_margin() {
        let budget =
            TokenBudget::with_safety_margin(100_000, 30_000, BudgetStrategy::default(), 2_000);

        assert_eq!(budget.max_request_input_tokens(), 68_000);
    }

    #[test]
    fn request_input_limit_saturates_when_reserves_exceed_context() {
        let budget =
            TokenBudget::with_safety_margin(10_000, 9_500, BudgetStrategy::default(), 1_000);

        assert_eq!(budget.max_request_input_tokens(), 0);
        assert_eq!(budget.compression_trigger_context_tokens(), 0);
        assert_eq!(budget.compression_target_context_tokens(), 0);
    }

    #[test]
    fn compression_trigger_never_consumes_reserved_output_capacity() {
        let mut budget =
            TokenBudget::with_safety_margin(200_000, 80_000, BudgetStrategy::default(), 5_000);
        budget.working_reserve_tokens = 50_000;

        assert_eq!(budget.max_request_input_tokens(), 115_000);
        assert_eq!(budget.compression_trigger_context_tokens(), 92_000);
    }

    #[test]
    fn legacy_budget_defaults_and_explicit_reserve_overrides() {
        let mut wire = serde_json::json!({
            "max_context_tokens": 200000, "max_output_tokens": 8192,
            "strategy": {"hybrid": {"window_size": 20, "enable_summarization": true}},
            "safety_margin": 1000, "compression_trigger_percent": 85, "compression_target_percent": 40
        });
        let legacy: TokenBudget = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(legacy.working_reserve_tokens, 0);
        assert_eq!(legacy.fallback_trigger_percent, 75);
        wire["working_reserve_tokens"] = 50_000.into();
        wire["fallback_trigger_percent"] = 63.into();
        let budget: TokenBudget = serde_json::from_value(wire).unwrap();
        assert_eq!(budget.working_reserve_tokens, 50_000);
        assert_eq!(budget.fallback_trigger_percent, 63);
        let encoded = serde_json::to_value(budget).unwrap();
        assert_eq!(encoded["working_reserve_tokens"], 50_000);
        assert_eq!(encoded["fallback_trigger_percent"], 63);
    }

    #[test]
    fn usage_percentage_includes_zero_and_over_budget() {
        for (budget_limit, expected) in [(0, 0.0), (10_000, 65.0), (5_000, 130.0)] {
            let breakdown = TokenUsageBreakdown {
                system_tokens: 1000,
                summary_tokens: 500,
                window_tokens: 5000,
                total_tokens: 6500,
                budget_limit,
            };
            assert!(
                (breakdown.usage_percentage() - expected).abs() < 0.01,
                "{budget_limit}"
            );
        }
    }

    #[test]
    fn safety_margin_scales_between_clamps() {
        for (window, margin) in [
            (100, 100),
            (10_100, 101),
            (199_999, 1999),
            (1_000_000, 2000),
        ] {
            assert_eq!(calculate_safety_margin(window), margin, "{window}");
        }
    }

    #[test]
    fn trigger_and_target_percentages_have_distinct_bounds() {
        for (input, trigger, target) in [
            (0, 100, 25),
            (1, 1, 1),
            (10, 10, 10),
            (40, 40, 40),
            (50, 50, 50),
            (80, 80, 80),
            (85, 85, 85),
            (100, 100, 99),
            (101, 100, 25),
        ] {
            assert_eq!(normalize_trigger_percent(input), trigger, "{input}");
            assert_eq!(normalize_target_percent(input), target, "{input}");
        }
    }

    #[test]
    fn default_budget_fits_input_within_estimated_context_without_a_wire_limit() {
        let budget = TokenBudget::default();
        assert_eq!(budget.max_context_tokens, DEFAULT_MAX_CONTEXT_TOKENS);
        assert!(budget.max_request_input_tokens() < DEFAULT_MAX_CONTEXT_TOKENS);
        assert_eq!(budget.joint_context_limit(), None);
        assert_eq!(budget.output_token_limit(), None);
    }
}
