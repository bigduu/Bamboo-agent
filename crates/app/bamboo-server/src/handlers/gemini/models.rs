use actix_web::{web, HttpResponse};
use anyhow::anyhow;
use serde_json::json;

use crate::handlers::llm_compat::models::{finish_model_list, start_model_list};
use crate::{app_state::AppState, error::AppError};

/// List available models.
pub async fn list_models(state: web::Data<AppState>) -> Result<HttpResponse, AppError> {
    let forward_id = start_model_list(&state, "gemini.models");

    let provider = state.get_provider().await;
    let models = match provider.list_models().await {
        Ok(models) => {
            finish_model_list(&state, forward_id, None);
            models
        }
        Err(error) => {
            finish_model_list(
                &state,
                forward_id,
                Some(format!("Failed to list models: {error}")),
            );
            return Err(AppError::InternalError(anyhow!(
                "Failed to list models: {error}"
            )));
        }
    };

    let gemini_models: Vec<_> = models
        .into_iter()
        .map(|name| {
            json!({
                "name": format!("models/{}", name),
                "displayName": name,
                "supportedGenerationMethods": [
                    "generateContent",
                    "streamGenerateContent"
                ],
            })
        })
        .collect();

    Ok(HttpResponse::Ok().json(json!({
        "models": gemini_models
    })))
}
