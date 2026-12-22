use actix_web::{web, HttpResponse};

use crate::{app_state::AppState, error::AppError};

/// Resets (deletes) the Bamboo configuration file.
pub async fn reset_bamboo_config(
    req: actix_web::HttpRequest,
    app_state: web::Data<AppState>,
) -> Result<HttpResponse, AppError> {
    let io = app_state.config_io_lock.clone().lock_owned().await;
    if app_state.config_facade.is_none() {
        super::super::sections::require_policy_owner(
            &app_state,
            &req,
            bamboo_config::SectionId::ModelPolicy,
        )
        .await?;
    }
    app_state.reset_legacy_config_under_lock(io).await?;

    Ok(HttpResponse::Ok().json(serde_json::json!({ "success": true })))
}
