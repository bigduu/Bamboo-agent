use actix_web::{http::StatusCode, HttpResponse};

mod compression_sweep;
pub(crate) use compression_sweep::SweepCache;
pub use compression_sweep::{compression_threshold_sweep, SweepQuery};
mod core_handlers;
mod types;
mod unified_handlers;

pub use core_handlers::{
    by_model, daily, forward_by_endpoint, forward_requests, forward_summary, memory_summary,
    memory_timeline, persistence, session_detail, sessions, summary, usage_breakdown,
};
pub use types::{
    CombinedSummary, ForwardMetricsQuery, McpServerUsageItem, McpToolUsageItem, MemoryMetricsQuery,
    MemoryMetricsSummary, MemoryTimelinePoint, MetricsDailyQuery, MetricsSessionsQuery,
    MetricsSummaryQuery, MetricsUsageBreakdownResponse, MetricsUsageQuery,
    PromptMemoryMetricsSummary, SkillUsageItem, UnifiedSummary, UnifiedTimelinePoint,
    UsageCountItem,
};
pub use unified_handlers::{v2_unified_summary, v2_unified_timeline};

fn internal_error(error: impl std::fmt::Display) -> HttpResponse {
    crate::error::json_error(StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
}
