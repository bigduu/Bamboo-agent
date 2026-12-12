//! Provider catalog API — aggregated view of all providers and their models.

use actix_web::{http::StatusCode, web, HttpResponse};

use bamboo_llm::model_catalog::ProviderFetchResult;

use crate::{
    app_state::AppState,
    error::{json_error_with_code, AppError},
};

/// Return the aggregated provider catalog.
pub async fn get_provider_catalog(
    app_state: web::Data<AppState>,
) -> Result<HttpResponse, AppError> {
    let catalog = app_state.model_catalog.get_catalog().await;
    Ok(HttpResponse::Ok().json(catalog))
}

/// Fetch model lists from one or all providers.
///
/// A named provider retries a cached network failure on the next request.
/// If omitted, fetches models from all configured providers.
#[derive(Debug, serde::Deserialize)]
pub struct FetchModelsRequest {
    pub provider: Option<String>,
}

#[derive(Debug, serde::Serialize)]
pub struct FetchModelsResponse {
    pub fetched: Vec<ProviderFetchResult>,
}

pub async fn fetch_catalog_models(
    app_state: web::Data<AppState>,
    body: web::Json<FetchModelsRequest>,
) -> Result<HttpResponse, AppError> {
    let results = match &body.provider {
        Some(provider_name) => {
            let models = match app_state
                .model_catalog
                .refresh_models_for_provider(provider_name)
                .await
            {
                Ok(models) => models,
                Err(error) => {
                    return Ok(json_error_with_code(
                        StatusCode::BAD_REQUEST,
                        error.to_string(),
                        Some(error.code()),
                    ))
                }
            };
            vec![ProviderFetchResult {
                provider: provider_name.clone(),
                models: Some(models),
                error: None,
                error_code: None,
            }]
        }
        None => {
            app_state
                .model_catalog
                .fetch_models_for_all_providers()
                .await
        }
    };

    Ok(HttpResponse::Ok().json(FetchModelsResponse { fetched: results }))
}
