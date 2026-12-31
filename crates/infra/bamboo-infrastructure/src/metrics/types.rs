//! Metrics types for tracking agent performance and usage
//!
//! This module provides data structures for collecting and aggregating
//! metrics about agent sessions, token usage, tool calls, and performance.

use std::collections::HashMap;

use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Serialize};

/// Re-exported shared token usage type.
///
/// See [`bamboo_domain::TokenUsage`] for the canonical definition.
pub use bamboo_domain::TokenUsage;

/// Round execution status
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RoundStatus {
    /// Round is currently running
    Running,
    /// Round completed successfully
    Success,
    /// Round ended with an error
    Error,
    /// Round was cancelled by user
    Cancelled,
}

impl RoundStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Success => "success",
            Self::Error => "error",
            Self::Cancelled => "cancelled",
        }
    }

    pub fn from_db(value: &str) -> Option<Self> {
        match value {
            "running" => Some(Self::Running),
            "success" => Some(Self::Success),
            "error" => Some(Self::Error),
            "cancelled" => Some(Self::Cancelled),
            _ => None,
        }
    }
}

/// Session execution status
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SessionStatus {
    /// Session is currently active
    Running,
    /// Session execution is paused awaiting an external response or resume trigger
    AwaitingResponse,
    /// Session completed successfully
    Completed,
    /// Session ended with an error
    Error,
    /// Session was cancelled by user
    Cancelled,
}

impl SessionStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::AwaitingResponse => "awaiting_response",
            Self::Completed => "completed",
            Self::Error => "error",
            Self::Cancelled => "cancelled",
        }
    }

    pub fn from_db(value: &str) -> Option<Self> {
        match value {
            "running" => Some(Self::Running),
            "awaiting_response" => Some(Self::AwaitingResponse),
            "completed" => Some(Self::Completed),
            "error" => Some(Self::Error),
            "cancelled" => Some(Self::Cancelled),
            _ => None,
        }
    }
}

/// A handled decision with a receipt and no executor start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolDecision {
    DiscoverySucceeded,
    DiscoveryFailed,
    RefusedBeforeDispatch,
    Skipped,
}

impl ToolDecision {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::DiscoverySucceeded => "discovery_succeeded",
            Self::DiscoveryFailed => "discovery_failed",
            Self::RefusedBeforeDispatch => "refused_before_dispatch",
            Self::Skipped => "skipped",
        }
    }
}

/// These decisions never contribute to the started-call count or its success rate.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolDecisionCounts {
    pub successful_discoveries: u64,
    pub failed_discoveries: u64,
    pub refused_before_dispatch: u64,
    pub skipped: u64,
}

/// Counts apply only to measured rounds, attributed by round start and model.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolDecisionSummary {
    #[serde(flatten)]
    pub counts: ToolDecisionCounts,
    pub measured_rounds: u64,
    pub unmeasured_rounds: u64,
}

/// Metrics for a single tool call
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ToolCallMetrics {
    /// Unique identifier for the tool call
    pub tool_call_id: String,
    /// Name of the tool that was called
    pub tool_name: String,
    /// When the tool call started
    pub started_at: DateTime<Utc>,
    /// When the tool call completed
    pub completed_at: Option<DateTime<Utc>>,
    /// Whether the call succeeded
    pub success: Option<bool>,
    /// Error message if the call failed
    pub error: Option<String>,
    /// Duration of the call in milliseconds
    pub duration_ms: Option<u64>,
}

/// Metrics for a single conversation round
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RoundMetrics {
    /// Unique round identifier
    pub round_id: String,
    /// Session this round belongs to
    pub session_id: String,
    /// Model used for this round
    pub model: String,
    /// When the round started
    pub started_at: DateTime<Utc>,
    /// When the round completed
    pub completed_at: Option<DateTime<Utc>>,
    /// Token usage for this round
    pub token_usage: TokenUsage,
    /// Tool calls made during this round
    pub tool_calls: Vec<ToolCallMetrics>,
    /// None for a round recorded before decision coverage was available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_decisions: Option<ToolDecisionCounts>,
    /// Round execution status
    pub status: RoundStatus,
    /// Error message if round failed
    pub error: Option<String>,
    /// Round duration in milliseconds
    pub duration_ms: Option<u64>,
    /// Number of tool outputs compacted into prompt-side cache summaries in this round.
    #[serde(default)]
    pub prompt_cached_tool_outputs: u32,
    /// Tokens saved by prompt-side tool output compaction in this round.
    #[serde(default)]
    pub prompt_cached_tool_tokens_saved: u32,
    /// Number of context compression events applied during this round.
    #[serde(default)]
    pub compression_count: u32,
    /// Tokens saved by context compression during this round.
    #[serde(default)]
    pub tokens_saved: u32,
}

/// Metrics for an entire session
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SessionMetrics {
    /// Unique session identifier
    pub session_id: String,
    /// Model used for this session
    pub model: String,
    /// When the session started
    pub started_at: DateTime<Utc>,
    /// When the session completed
    pub completed_at: Option<DateTime<Utc>>,
    /// Total number of rounds in the session
    pub total_rounds: u32,
    /// Total token usage across all rounds
    pub total_token_usage: TokenUsage,
    /// Total number of tool calls
    pub tool_call_count: u32,
    /// Breakdown of tool calls by tool name
    pub tool_breakdown: HashMap<String, u32>,
    /// Session execution status
    pub status: SessionStatus,
    /// Total number of messages exchanged
    pub message_count: u32,
    /// Session duration in milliseconds
    pub duration_ms: Option<u64>,
    /// Total number of prompt-side cached tool outputs observed across rounds.
    #[serde(default)]
    pub prompt_cached_tool_outputs: u64,
    /// Total tokens saved by prompt-side tool output compaction across all rounds.
    #[serde(default)]
    pub prompt_cached_tool_tokens_saved: u64,
    /// Total number of context compression events across all rounds.
    #[serde(default)]
    pub total_compression_events: u64,
    /// Total tokens saved by context compression across all rounds.
    #[serde(default)]
    pub total_tokens_saved: u64,
}

/// One provider report with a known total prompt size and cache-read count.
#[derive(Debug, Clone)]
pub struct ModelCallPrefixCacheUsage {
    pub call_id: String,
    pub session_id: String,
    pub completed_at: DateTime<Utc>,
    pub input_tokens: u64,
    pub cache_read_input_tokens: u64,
}

/// Paired token totals for calls with a complete prefix-cache report.
#[derive(Debug, Default, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SessionPrefixCacheUsage {
    pub input_tokens: u128,
    pub cache_read_input_tokens: u128,
    pub measured_calls: u64,
}

/// Successful read-only command polls with a recognized result.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SessionCommandPollUsage {
    pub polls: u64,
    pub empty_running_polls: u64,
    /// Fraction of polls with no output, omitted bytes or observed exit.
    pub empty_poll_ratio: f64,
}

/// Detailed session metrics with round information
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SessionDetail {
    /// Session-level metrics
    pub session: SessionMetrics,
    /// Metrics for each round in the session
    pub rounds: Vec<RoundMetrics>,
    /// None when no retained calls report both input and cache reads.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix_cache_usage: Option<SessionPrefixCacheUsage>,
    /// Absent for sessions without measured polls, including legacy data.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command_poll_usage: Option<SessionCommandPollUsage>,
}

/// Outcome of Bamboo's automatic compact-memory recall at the prompt boundary.
///
/// This describes host-side selection only. It does not claim that a provider
/// processed the request or that the model adopted any recalled fact.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PromptMemoryRecallOutcome {
    /// Automatic relevant-memory recall was disabled for this round.
    Disabled,
    /// Recall was enabled, but there was no user query to search with.
    NoQuery,
    /// Recall completed successfully and found no candidate.
    NoMatch,
    /// The canonical memory lookup failed.
    LookupError,
    /// Deterministic lexical selection was used.
    Lexical,
    /// Model reranking selected the final compact records.
    Reranked,
    /// Model reranking failed and lexical selection was used instead.
    RerankFallback,
}

impl PromptMemoryRecallOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::NoQuery => "no_query",
            Self::NoMatch => "no_match",
            Self::LookupError => "lookup_error",
            Self::Lexical => "lexical",
            Self::Reranked => "reranked",
            Self::RerankFallback => "rerank_fallback",
        }
    }

    pub fn from_db(value: &str) -> Option<Self> {
        match value {
            "disabled" => Some(Self::Disabled),
            "no_query" => Some(Self::NoQuery),
            "no_match" => Some(Self::NoMatch),
            "lookup_error" => Some(Self::LookupError),
            "lexical" => Some(Self::Lexical),
            "reranked" => Some(Self::Reranked),
            "rerank_fallback" => Some(Self::RerankFallback),
            _ => None,
        }
    }
}

/// One Project-scoped compact memory included in an observed provider request.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PromptMemoryExposureItem {
    /// Opaque canonical Jiandu record identity.
    pub memory_id: String,
    /// Scope at observation time. Schema v1 accepts only `project` items.
    pub scope: String,
    /// Coarse lifecycle status at observation time.
    pub status_at_observation: String,
    /// One-based position in the final compact-memory request ordering.
    pub rank: u32,
    /// Characters in this item's final rendered compact representation.
    pub rendered_chars: u32,
}

/// First successfully bootstrapped compact-memory prompt observation for one
/// execution-scoped logical round.
///
/// Metrics delivery remains best-effort. A row proves only that Bamboo reached
/// its provider-stream bootstrap boundary with these compact records; it is not
/// a durable delivery acknowledgement or evidence of model adoption.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PromptMemoryExposureObservation {
    pub schema_version: u32,
    pub round_id: String,
    pub session_id: String,
    /// Server-resolved Project identity, absent for an unbound round.
    pub project_id: Option<String>,
    pub observed_at: DateTime<Utc>,
    pub recall_enabled: bool,
    pub query_present: bool,
    pub recall_outcome: PromptMemoryRecallOutcome,
    /// All final compact relevant-memory records, including Global fallback.
    pub all_compact_exposed_count: u32,
    /// Final Project records persisted in `project_items`.
    pub project_exposed_count: u32,
    /// True when the final compact set was non-empty but contained no Project item.
    pub out_of_project_only: bool,
    /// Characters in the final rendered relevant-memory section.
    pub compact_section_chars: u32,
    /// Project-only opaque identities. Global identities are never persisted.
    pub project_items: Vec<PromptMemoryExposureItem>,
}

/// Aggregated metrics for a single day
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct DailyMetrics {
    /// Date for these metrics
    pub date: NaiveDate,
    /// Sessions whose session-level `started_at` falls on this date.
    ///
    /// Round and tool usage below use their own occurrence dates, so a later
    /// day can legitimately report zero sessions with non-zero usage.
    pub total_sessions: u32,
    /// Rounds whose round-level `started_at` falls on this date.
    pub total_rounds: u32,
    /// Token usage from rounds attributed to this date.
    pub total_token_usage: TokenUsage,
    /// Tool calls whose tool-level `started_at` falls on this date.
    pub total_tool_calls: u32,
    /// Round token usage attributed by each round's own model.
    pub model_breakdown: HashMap<String, TokenUsage>,
    /// Tool call breakdown by tool name
    pub tool_breakdown: HashMap<String, u32>,
    /// Total number of prompt-side cached tool outputs observed on this day.
    #[serde(default)]
    pub prompt_cached_tool_outputs: u64,
}

/// Overall metrics summary
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MetricsSummary {
    /// None when the reporting backend predates decision coverage.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_decisions: Option<ToolDecisionSummary>,
    /// Total number of sessions
    pub total_sessions: u64,
    /// Total token usage
    pub total_tokens: TokenUsage,
    /// Total number of tool calls
    pub total_tool_calls: u64,
    /// Number of currently active sessions
    pub active_sessions: u64,
    /// Total number of prompt-side cached tool outputs.
    #[serde(default)]
    pub prompt_cached_tool_outputs: u64,
    /// Total tokens saved by prompt-side tool output compaction.
    #[serde(default)]
    pub tool_context_tokens_saved: u64,
    /// Total number of context compression events.
    #[serde(default)]
    pub total_compression_events: u64,
    /// Total tokens saved by context compression.
    #[serde(default)]
    pub total_tokens_saved: u64,
    /// Total tokens saved by non-tool context compression.
    #[serde(default)]
    pub non_tool_compression_tokens_saved: u64,
    /// Number of completed sessions in the selected range.
    #[serde(default)]
    pub completed_sessions: u64,
    /// Number of sessions currently paused awaiting an external response.
    #[serde(default)]
    pub awaiting_response_sessions: u64,
    /// Number of sessions that ended with an error.
    #[serde(default)]
    pub error_sessions: u64,
    /// Number of sessions cancelled by the user.
    #[serde(default)]
    pub cancelled_sessions: u64,
    /// Total number of execute sync mismatches observed for the filtered period.
    #[serde(default)]
    pub total_sync_mismatches: u64,
    /// Breakdown of execute sync mismatches by stable reason label.
    #[serde(default)]
    pub sync_mismatch_breakdown: HashMap<String, u64>,
}

/// Metrics aggregated by model
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ModelMetrics {
    /// Model name
    pub model: String,
    /// Sessions whose session-level model and start date match this bucket.
    pub sessions: u64,
    /// Rounds whose own model and start date match this bucket.
    pub rounds: u64,
    /// Token usage from those round rows.
    pub tokens: TokenUsage,
    /// Tool calls attributed through the model on their owning round.
    pub tool_calls: u64,
    /// Number of prompt-side cached tool outputs for this model.
    #[serde(default)]
    pub prompt_cached_tool_outputs: u64,
}

/// Date filter for metrics queries
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct MetricsDateFilter {
    /// Start date (inclusive)
    pub start_date: Option<NaiveDate>,
    /// End date (inclusive)
    pub end_date: Option<NaiveDate>,
}

/// Date and model filter for model-aware aggregate metrics queries.
///
/// This is intentionally separate from [`MetricsDateFilter`] so adding model
/// filtering does not break downstream code that constructs the original
/// public type with a complete struct literal.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct ModelMetricsDateFilter {
    /// Start date (inclusive)
    pub start_date: Option<NaiveDate>,
    /// End date (inclusive)
    pub end_date: Option<NaiveDate>,
    /// Filter by model name. Blank values are treated as no filter.
    pub model: Option<String>,
}

impl From<MetricsDateFilter> for ModelMetricsDateFilter {
    fn from(filter: MetricsDateFilter) -> Self {
        Self {
            start_date: filter.start_date,
            end_date: filter.end_date,
            model: None,
        }
    }
}

/// Filter for session metrics queries
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct SessionMetricsFilter {
    /// Start date filter
    pub start_date: Option<NaiveDate>,
    /// End date filter
    pub end_date: Option<NaiveDate>,
    /// Filter by model name
    pub model: Option<String>,
    /// Limit number of results
    pub limit: Option<u32>,
}

/// Status of a forwarded request
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ForwardStatus {
    /// Request has been recorded but not yet completed
    Pending,
    /// Request succeeded
    Success,
    /// Request failed
    Error,
}

impl ForwardStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Success => "success",
            Self::Error => "error",
        }
    }

    pub fn from_db(value: &str) -> Option<Self> {
        match value {
            "pending" => Some(Self::Pending),
            "success" => Some(Self::Success),
            "error" => Some(Self::Error),
            _ => None,
        }
    }
}

/// Provider token details that are not safely interchangeable with the base
/// prompt/completion totals.
///
/// The fields stay optional so a missing provider value is distinct from an
/// authoritative zero. In particular, OpenAI cache writes are not Anthropic
/// cache creations and must never be folded into that counter.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ForwardTokenDetails {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_creation_input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_read_input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write_input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_output_tokens: Option<u64>,
}

impl ForwardTokenDetails {
    pub fn is_empty(&self) -> bool {
        self.cache_creation_input_tokens.is_none()
            && self.cache_read_input_tokens.is_none()
            && self.cache_write_input_tokens.is_none()
            && self.reasoning_output_tokens.is_none()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ForwardRequestMetrics {
    pub forward_id: String,
    pub endpoint: String,
    pub model: String,
    pub is_stream: bool,
    pub started_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
    pub status_code: Option<u16>,
    pub status: Option<ForwardStatus>,
    pub token_usage: Option<TokenUsage>,
    #[serde(default, skip_serializing_if = "ForwardTokenDetails::is_empty")]
    pub token_details: ForwardTokenDetails,
    pub error: Option<String>,
    pub duration_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ForwardMetricsSummary {
    pub total_requests: u64,
    pub successful_requests: u64,
    pub failed_requests: u64,
    pub total_tokens: TokenUsage,
    #[serde(default, skip_serializing_if = "ForwardTokenDetails::is_empty")]
    pub token_details: ForwardTokenDetails,
    pub avg_duration_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ForwardEndpointMetrics {
    pub endpoint: String,
    pub requests: u64,
    pub successful: u64,
    pub failed: u64,
    pub tokens: TokenUsage,
    #[serde(default, skip_serializing_if = "ForwardTokenDetails::is_empty")]
    pub token_details: ForwardTokenDetails,
    pub avg_duration_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct ForwardMetricsFilter {
    pub start_date: Option<NaiveDate>,
    pub end_date: Option<NaiveDate>,
    pub endpoint: Option<String>,
    pub model: Option<String>,
    pub limit: Option<u32>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};

    #[test]
    fn statuses_agree_across_database_and_json() {
        macro_rules! check {
            ($ty:ident, $($variant:ident => $label:literal),+ $(,)?) => {{
                for (status, label) in [$(($ty::$variant, $label)),+] {
                    assert_eq!(status.as_str(), label);
                    assert_eq!($ty::from_db(label), Some(status));
                    assert_eq!(serde_json::to_value(status).unwrap(), label);
                    assert_eq!(serde_json::from_value::<$ty>(json!(label)).unwrap(), status);
                }
                assert_eq!($ty::from_db("invalid"), None);
            }};
        }
        check!(RoundStatus, Running => "running", Success => "success", Error => "error", Cancelled => "cancelled");
        check!(SessionStatus, Running => "running", AwaitingResponse => "awaiting_response",
            Completed => "completed", Error => "error", Cancelled => "cancelled");
        check!(ForwardStatus, Pending => "pending", Success => "success", Error => "error");
    }

    #[test]
    fn model_metrics_date_filter_from_legacy_filter_defaults_to_all_models() {
        let start_date = NaiveDate::from_ymd_opt(2025, 1, 1);
        let end_date = NaiveDate::from_ymd_opt(2025, 2, 1);
        let filter = ModelMetricsDateFilter::from(MetricsDateFilter {
            start_date,
            end_date,
        });
        assert_eq!(
            filter,
            ModelMetricsDateFilter {
                start_date,
                end_date,
                model: None
            }
        );
    }

    fn usage() -> Value {
        json!({"prompt_tokens": 100, "completion_tokens": 50, "total_tokens": 150})
    }

    #[test]
    fn legacy_round_preserves_tool_calls_and_defaults_compression_counts() {
        let mut wire = json!({
            "round_id":"r1", "session_id":"s1", "model":"gpt-4", "started_at":"2026-01-01T00:00:00Z",
            "completed_at":null, "token_usage":usage(), "status":"running", "error":null, "duration_ms":null,
            "prompt_cached_tool_outputs":2,
            "tool_calls":[{"tool_call_id":"call-123", "tool_name":"bash", "started_at":"2026-01-01T00:00:00Z",
                "completed_at":null, "success":true, "error":null, "duration_ms":150}]
        });
        let round: RoundMetrics = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(round.token_usage.total_tokens, 150);
        assert_eq!(round.tool_calls[0].tool_name, "bash");
        wire["compression_count"] = 0.into();
        wire["tokens_saved"] = 0.into();
        wire["prompt_cached_tool_tokens_saved"] = 0.into();
        assert_eq!(serde_json::to_value(round).unwrap(), wire);
    }

    #[test]
    fn legacy_session_and_summary_default_only_missing_counters() {
        let mut session = json!({
            "session_id":"s1", "model":"m", "started_at":"2026-01-01T00:00:00Z", "completed_at":null,
            "total_rounds":5, "total_token_usage":usage(), "tool_call_count":10, "tool_breakdown":{"bash":10},
            "status":"running", "message_count":15, "duration_ms":null, "prompt_cached_tool_outputs":2
        });
        let mut summary = json!({"total_sessions":100,"total_tokens":usage(),"total_tool_calls":500,"active_sessions":5});
        let old_session: SessionMetrics = serde_json::from_value(session.clone()).unwrap();
        let old_summary: MetricsSummary = serde_json::from_value(summary.clone()).unwrap();
        for field in ["total_compression_events", "total_tokens_saved"] {
            session[field] = 0.into();
            summary[field] = 0.into();
        }
        session["prompt_cached_tool_tokens_saved"] = 0.into();
        for field in [
            "prompt_cached_tool_outputs",
            "tool_context_tokens_saved",
            "non_tool_compression_tokens_saved",
            "completed_sessions",
            "awaiting_response_sessions",
            "error_sessions",
            "cancelled_sessions",
            "total_sync_mismatches",
        ] {
            summary[field] = 0.into();
        }
        summary["sync_mismatch_breakdown"] = json!({});
        assert_eq!(serde_json::to_value(old_session).unwrap(), session);
        assert_eq!(serde_json::to_value(old_summary).unwrap(), summary);
    }

    fn check_wire<T: serde::de::DeserializeOwned + Serialize>(wire: Value) {
        let metrics: T = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(metrics).unwrap(), wire);
    }

    #[test]
    fn aggregate_metrics_preserve_counts_and_breakdowns() {
        check_wire::<DailyMetrics>(json!({
            "date":"2024-01-15","total_sessions":10,"total_rounds":50,"total_token_usage":usage(),
            "total_tool_calls":100,"prompt_cached_tool_outputs":3,
            "model_breakdown":{"gpt-4":usage()},"tool_breakdown":{"bash":100}
        }));
        check_wire::<ModelMetrics>(json!({
            "model":"gpt-4","sessions":10,"rounds":50,"tokens":usage(),
            "tool_calls":100,"prompt_cached_tool_outputs":3
        }));
    }

    #[test]
    fn forward_metrics_omit_empty_details_and_preserve_cache_counts() {
        check_wire::<ForwardRequestMetrics>(json!({
            "forward_id":"fwd-123","endpoint":"/api/chat","model":"gpt-4","is_stream":true,
            "started_at":"2026-01-01T00:00:00Z","completed_at":null,"status_code":200,
            "status":"success","token_usage":null,"error":null,"duration_ms":250,
            "token_details":{"cache_read_input_tokens":32,"cache_write_input_tokens":48,"reasoning_output_tokens":5}
        }));
        check_wire::<ForwardMetricsSummary>(json!({
            "total_requests":1000,"successful_requests":950,"failed_requests":50,
            "total_tokens":usage(),"avg_duration_ms":200
        }));
    }
}
