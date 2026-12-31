use actix_web::{web, Responder};

use super::super::ForwardMetricsQuery;
use super::filters::{build_forward_filter, build_forward_grouped_filter};
use super::metrics_response;
use crate::app_state::AppState;

/// Gets forward proxy metrics summary
///
/// # HTTP Route
/// `GET /metrics/forward/summary`
pub async fn forward_summary(
    state: web::Data<AppState>,
    query: web::Query<ForwardMetricsQuery>,
) -> impl Responder {
    let filter = build_forward_filter(&query);
    metrics_response(state.metrics_service.forward_summary(filter).await)
}

/// Gets forward metrics grouped by endpoint
///
/// # HTTP Route
/// `GET /metrics/forward/by-endpoint`
pub async fn forward_by_endpoint(
    state: web::Data<AppState>,
    query: web::Query<ForwardMetricsQuery>,
) -> impl Responder {
    let filter = build_forward_grouped_filter(&query);
    metrics_response(state.metrics_service.forward_by_endpoint(filter).await)
}

/// Lists individual forward proxy requests
///
/// # HTTP Route
/// `GET /metrics/forward/requests`
pub async fn forward_requests(
    state: web::Data<AppState>,
    query: web::Query<ForwardMetricsQuery>,
) -> impl Responder {
    let filter = build_forward_filter(&query);
    metrics_response(state.metrics_service.forward_requests(filter).await)
}
