use actix_web::{web, HttpResponse};

use crate::handlers::llm_compat::models::{finish_model_list, start_model_list};
use crate::{app_state::AppState, error::AppError};
use bamboo_llm::providers::anthropic::{
    api_types::{AnthropicListModelsResponse, AnthropicModel},
    format_model_display_name,
};

pub async fn get_models(app_state: web::Data<AppState>) -> Result<HttpResponse, AppError> {
    let forward_id = start_model_list(&app_state, "anthropic.models");

    let provider = app_state.get_provider_for_endpoint("anthropic").await?;
    let model_ids = match provider.list_models().await {
        Ok(model_ids) => {
            finish_model_list(&app_state, forward_id, None);
            model_ids
        }
        Err(error) => {
            let message = error.to_string();
            let failure = if message.contains("proxy") || message.contains("407") {
                AppError::ProxyAuthRequired
            } else {
                AppError::InternalError(anyhow::anyhow!("Failed to fetch models: {message}"))
            };
            finish_model_list(&app_state, forward_id, Some(message));
            return Err(failure);
        }
    };

    let models: Vec<AnthropicModel> = model_ids
        .into_iter()
        .map(|id| {
            let display_name = format_model_display_name(&id);
            AnthropicModel {
                model_type: "model".to_string(),
                id,
                display_name,
                created_at: "2024-01-01T00:00:00Z".to_string(),
            }
        })
        .collect();

    let first_id = models.first().map(|model| model.id.clone());
    let last_id = models.last().map(|model| model.id.clone());

    let response = AnthropicListModelsResponse {
        data: models,
        has_more: false,
        first_id,
        last_id,
    };

    Ok(HttpResponse::Ok().json(response))
}
