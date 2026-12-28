use actix_web::{web, HttpResponse};

use crate::handlers::llm_compat::models::{finish_model_list, start_model_list};
use crate::{app_state::AppState, error::AppError};

use super::types::{ListModelsResponse, Model};

/// Keep Nova on the explicitly selected Vision account, even if a chat
/// or fast model advertises image input. Do not invent a provider alias.
pub(super) fn vision_target(
    config: &bamboo_config::Config,
) -> Option<bamboo_domain::ProviderModelRef> {
    bamboo_engine::runner::image_fallback::configured_vision_target(config)
        .ok()
        .filter(|target| !target.provider.contains('/'))
}

pub async fn get_models(app_state: web::Data<AppState>) -> Result<HttpResponse, AppError> {
    let forward_id = start_model_list(&app_state, "openai.models");

    let catalog = app_state.model_catalog.get_catalog().await;
    let configured = vision_target(&*app_state.config.read().await);
    let mut bamboo_vision_model = None;
    let mut models = Vec::with_capacity(catalog.models.len());
    for entry in catalog.models {
        let id = entry.reference.to_string();
        if entry.capabilities.supports_vision
            && configured
                .as_ref()
                .is_some_and(|target| target.to_pair() == entry.reference.to_pair())
        {
            bamboo_vision_model = Some(id.clone());
        }
        models.push(Model {
            id,
            object: "model".to_string(),
            created: 1626777600,
            owned_by: entry.reference.provider,
            supported_endpoint_types: vec!["openai".to_string()],
        });
    }

    finish_model_list(&app_state, forward_id, None);

    Ok(HttpResponse::Ok().json(ListModelsResponse {
        success: true,
        object: "list".to_string(),
        data: models,
        bamboo_vision_model,
    }))
}
