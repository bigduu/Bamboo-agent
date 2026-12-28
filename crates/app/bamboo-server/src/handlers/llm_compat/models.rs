use bamboo_metrics::types::ForwardStatus;

use crate::app_state::AppState;

pub(crate) fn start_model_list(state: &AppState, endpoint: &'static str) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    state.metrics_service.collector().forward_started(
        id.clone(),
        endpoint,
        "models",
        false,
        chrono::Utc::now(),
    );
    id
}

pub(crate) fn finish_model_list(state: &AppState, id: String, error: Option<String>) {
    let (code, status) = match error {
        None => (Some(200), ForwardStatus::Success),
        Some(_) => (None, ForwardStatus::Error),
    };
    state.metrics_service.collector().forward_completed(
        id,
        chrono::Utc::now(),
        code,
        status,
        None,
        error,
    );
}
