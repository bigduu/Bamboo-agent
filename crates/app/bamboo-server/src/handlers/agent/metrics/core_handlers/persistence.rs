use actix_web::{web, HttpResponse, Responder};

use crate::app_state::AppState;

/// Gets bounded, aggregate session-persistence latency, queue, and provider
/// transcript footprint metrics.
///
/// Session ids are never metric labels. Operators can correlate an individual
/// slow save through the `bamboo.session_persistence` structured trace target.
/// Each store samples the first eligible full save and then one every
/// `sample_every` eligible saves. Repeated saves of the same session count
/// individually. Only the latest `sample_window` measurements contribute
/// to the distributions. Runtime-only saves and empty transcripts are excluded.
/// Only counts and sizes are retained, and the series resets on store restart.
///
/// # HTTP Route
/// `GET /api/v1/metrics/persistence`
pub async fn persistence(state: web::Data<AppState>) -> impl Responder {
    HttpResponse::Ok().json(state.session_store.persistence_metrics())
}
