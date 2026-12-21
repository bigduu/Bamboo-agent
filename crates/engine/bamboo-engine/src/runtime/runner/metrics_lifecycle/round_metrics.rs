use chrono::{DateTime, Utc};

use bamboo_metrics::{
    MetricsCollector, RoundStatus as MetricsRoundStatus, SessionStatus as MetricsSessionStatus,
    TokenUsage as MetricsTokenUsage,
};

pub(in crate::runtime::runner) fn record_round_started(
    metrics_collector: Option<&MetricsCollector>,
    round_id: &str,
    session_id: &str,
    model_name: &str,
) {
    record_round_started_at(
        metrics_collector,
        round_id,
        session_id,
        model_name,
        Utc::now(),
    );
}

pub(in crate::runtime::runner) fn record_round_started_at(
    metrics_collector: Option<&MetricsCollector>,
    round_id: &str,
    session_id: &str,
    model_name: &str,
    started_at: DateTime<Utc>,
) {
    let Some(metrics) = metrics_collector else {
        return;
    };
    let started = bamboo_metrics::storage::metrics_timing_enabled()
        .then(std::time::Instant::now);
    metrics.round_started(
        round_id.to_string(),
        session_id.to_string(),
        model_name.to_string(),
        started_at,
    );
    trace_round_metrics("foreground_round_start", round_id, started);
}

#[allow(clippy::too_many_arguments)]
pub(in crate::runtime::runner) fn record_round_completed(
    metrics_collector: Option<&MetricsCollector>,
    round_id: &str,
    session_id: &str,
    message_count: u32,
    round_status: MetricsRoundStatus,
    round_usage: MetricsTokenUsage,
    prompt_cached_tool_outputs: u32,
    prompt_cached_tool_tokens_saved: u32,
    round_error: Option<String>,
) {
    record_round_completed_at(
        metrics_collector,
        round_id,
        session_id,
        message_count,
        round_status,
        round_usage,
        prompt_cached_tool_outputs,
        prompt_cached_tool_tokens_saved,
        round_error,
        Utc::now(),
    );
}

#[allow(clippy::too_many_arguments)]
pub(in crate::runtime::runner) fn record_round_completed_at(
    metrics_collector: Option<&MetricsCollector>,
    round_id: &str,
    session_id: &str,
    message_count: u32,
    round_status: MetricsRoundStatus,
    round_usage: MetricsTokenUsage,
    prompt_cached_tool_outputs: u32,
    prompt_cached_tool_tokens_saved: u32,
    round_error: Option<String>,
    completed_at: DateTime<Utc>,
) {
    let Some(metrics) = metrics_collector else {
        return;
    };
    let started = bamboo_metrics::storage::metrics_timing_enabled()
        .then(std::time::Instant::now);
    metrics.round_completed(
        round_id.to_string(),
        completed_at,
        round_status,
        round_usage,
        prompt_cached_tool_outputs,
        prompt_cached_tool_tokens_saved,
        round_error,
    );
    metrics.session_message_count(session_id.to_string(), message_count, completed_at);
    trace_round_metrics("foreground_round_complete", round_id, started);
}

fn trace_round_metrics(
    phase: &'static str,
    round_id: &str,
    started: Option<std::time::Instant>,
) {
    if let Some(started) = started {
        tracing::debug!(
            target: "bamboo.metrics_sqlite",
            phase, origin = "runner", items = 1,
            elapsed_ns = started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            ok = true, round_id = %round_id,
            "metrics timing"
        );
    }
}

#[allow(clippy::too_many_arguments)]
pub(in crate::runtime::runner) fn record_round_and_session_error(
    metrics_collector: Option<&MetricsCollector>,
    round_id: &str,
    session_id: &str,
    message_count: u32,
    round_status: MetricsRoundStatus,
    round_usage: MetricsTokenUsage,
    round_error: Option<String>,
    session_status: MetricsSessionStatus,
) {
    let Some(metrics) = metrics_collector else {
        return;
    };

    metrics.round_completed(
        round_id.to_string(),
        Utc::now(),
        round_status,
        round_usage,
        0,
        0,
        round_error,
    );
    metrics.session_message_count(session_id.to_string(), message_count, Utc::now());
    metrics.session_completed(session_id.to_string(), session_status, Utc::now());
}
