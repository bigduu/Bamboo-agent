use actix_web::{web, HttpResponse, Responder};

use super::super::{internal_error, MetricsDailyQuery, MetricsSessionsQuery, MetricsSummaryQuery};
use super::filters::{
    build_chat_timeline_filter, build_sessions_filter, build_summary_filter,
    resolve_timeline_granularity, TimelineGranularity,
};
use super::metrics_response;
use crate::app_state::AppState;

/// Gets chat metrics summary
///
/// # HTTP Route
/// `GET /metrics/summary`
pub async fn summary(
    state: web::Data<AppState>,
    query: web::Query<MetricsSummaryQuery>,
) -> impl Responder {
    let filter = build_summary_filter(&query);
    metrics_response(state.metrics_service.summary_filtered(filter).await)
}

/// Gets metrics grouped by model
///
/// # HTTP Route
/// `GET /metrics/by-model`
pub async fn by_model(
    state: web::Data<AppState>,
    query: web::Query<MetricsSummaryQuery>,
) -> impl Responder {
    let filter = build_summary_filter(&query);
    metrics_response(state.metrics_service.by_model_filtered(filter).await)
}

/// Lists sessions with optional filters
///
/// # HTTP Route
/// `GET /metrics/sessions`
pub async fn sessions(
    state: web::Data<AppState>,
    query: web::Query<MetricsSessionsQuery>,
) -> impl Responder {
    let filter = build_sessions_filter(&query);
    metrics_response(state.metrics_service.sessions(filter).await)
}

/// Gets detailed metrics for a specific session
///
/// # HTTP Route
/// `GET /metrics/sessions/{session_id}`
pub async fn session_detail(state: web::Data<AppState>, path: web::Path<String>) -> impl Responder {
    let session_id = path.into_inner();
    match state.metrics_service.session_detail(&session_id).await {
        Ok(Some(detail)) => HttpResponse::Ok().json(detail),
        Ok(None) => HttpResponse::NotFound().json(serde_json::json!({
            "error": crate::error::error_value("Metrics for session not found"),
            "session_id": session_id,
        })),
        Err(error) => internal_error(error),
    }
}

/// Gets daily/weekly/monthly metrics timeline
///
/// # HTTP Route
/// `GET /metrics/daily`
pub async fn daily(
    state: web::Data<AppState>,
    query: web::Query<MetricsDailyQuery>,
) -> impl Responder {
    let filter = build_chat_timeline_filter(&query);

    let metrics = &state.metrics_service;
    match resolve_timeline_granularity(query.granularity.as_deref()) {
        TimelineGranularity::Weekly => metrics_response(
            metrics
                .weekly_for_model(filter.days, filter.end_date, filter.model)
                .await,
        ),
        TimelineGranularity::Monthly => metrics_response(
            metrics
                .monthly_for_model(filter.days, filter.end_date, filter.model)
                .await,
        ),
        TimelineGranularity::Daily => metrics_response(
            metrics
                .daily_for_model(filter.days, filter.end_date, filter.model)
                .await,
        ),
    }
}
