use actix_web::{web, HttpResponse};

use crate::{app_state::AppState, error::AppError};

use super::common::{config_file_path, redacted_config_json};

#[derive(serde::Deserialize)]
pub struct ConfigReadOptions {
    #[serde(default)]
    effective_context_strategy: bool,
}

pub async fn get_bamboo_config(
    app_state: web::Data<AppState>,
    options: web::Query<ConfigReadOptions>,
) -> Result<HttpResponse, AppError> {
    let path = config_file_path(&app_state.app_data_dir);
    let empty = !path.exists()
        && !bamboo_config::modular_authority_boundary_present(&app_state.app_data_dir)
            .map_err(|error| AppError::InternalError(anyhow::anyhow!(error.to_string())))?;

    let config = app_state.config.read().await.clone();
    let mut response = if empty {
        serde_json::json!({})
    } else {
        redacted_config_json(&config, &app_state).await?
    };
    if options.effective_context_strategy {
        // The default may be omitted from persisted settings.
        response["effective_context_strategy"] =
            serde_json::to_value(config.context_management.strategy)?;
    }
    Ok(HttpResponse::Ok().json(response))
}
