use actix_web::{web, HttpRequest, HttpResponse};

use crate::{app_state::AppState, error::AppError};
use bamboo_llm::providers::anthropic::api_types::AnthropicCompleteRequest;

use super::conversion::convert_complete_request;
use super::errors::anthropic_error_response;
use super::forward::Endpoint;
use super::resolution::resolve_model;

pub async fn complete(
    app_state: web::Data<AppState>,
    req: web::Json<AnthropicCompleteRequest>,
    http: HttpRequest,
) -> Result<HttpResponse, AppError> {
    if crate::handlers::llm_compat::activation::requested(&http) {
        return Ok(crate::handlers::llm_compat::activation::unsupported());
    }
    let stream = req.stream.unwrap_or(false);
    let request = req.into_inner();
    let forward_id = uuid::Uuid::new_v4().to_string();

    let resolution = {
        let config = app_state.config.read().await;
        resolve_model(&config.anthropic_model_mapping, &request.model)
    };

    let openai_request = match convert_complete_request(request) {
        Ok(request) => request,
        Err(error) => return Ok(anthropic_error_response(error)),
    };
    Endpoint::Complete
        .forward(app_state, openai_request, resolution, forward_id, stream)
        .await
}
