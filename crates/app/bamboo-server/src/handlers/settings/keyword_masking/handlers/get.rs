use crate::{app_state::AppState, error::AppError};
use actix_web::{web, HttpResponse};

use crate::handlers::agent::actor_snapshot::host_owner_for_config;

/// Gets keyword masking configuration.
pub async fn get_keyword_masking_config(
    app_state: web::Data<AppState>,
    request: actix_web::HttpRequest,
) -> Result<HttpResponse, AppError> {
    let _io = app_state.config_io_lock.lock().await;
    let config = app_state.config.read().await;
    if !host_owner_for_config(&config, &request) {
        return Err(AppError::Unauthorized(
            "host_authentication_required".into(),
        ));
    }
    let version = if app_state.config_facade.is_some() {
        2
    } else {
        1
    };
    let runtime = app_state
        .config_application
        .read()
        .unwrap_or_else(|p| p.into_inner())
        .masking_runtime(&config);
    Ok(HttpResponse::Ok()
        .insert_header(("Cache-Control", "no-store"))
        .json(serde_json::json!({
            "entries":config.keyword_masking.entries,
            "policy_version":version,
            "activity":app_state.provider_registry.masking_activity(),
            "provider_runtime":runtime
        })))
}
