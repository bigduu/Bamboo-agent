use actix_web::{http::StatusCode, web, HttpRequest, HttpResponse};
use anyhow::anyhow;

use crate::services::gemini_model_mapping_service::resolve_model;
use crate::{app_state::AppState, error::AppError};
use bamboo_metrics::types::ForwardStatus;

use super::conversion::prepare_forward;
use super::{request::GeminiHttpRequest, selected};
use crate::handlers::llm_compat::{
    activation,
    selected_output::MODEL,
    usage::{build_estimated_usage, estimate_completion_tokens},
};

mod collect;
mod response;

#[cfg(test)]
mod tests;

use collect::collect_response_chunks;
use response::build_gemini_response;

/// Generate content (non-streaming).
pub async fn generate_content(
    path: web::Path<String>,
    request: GeminiHttpRequest,
    state: web::Data<AppState>,
    http: HttpRequest,
) -> Result<HttpResponse, AppError> {
    let gemini_model = path.into_inner();
    let request = match request {
        GeminiHttpRequest::Receipt(body) => {
            if gemini_model != MODEL || !body.contents.is_empty() || !body.tools.is_empty() {
                return Ok(activation::error(StatusCode::BAD_REQUEST,
                    "unsupported_bamboo_activation_body",
                    "Receipt activation requires URL model=bamboo-agent, empty contents and optional empty tools"));
            }
            // Preserve the original HTTP identity and use the existing Native
            // User gate, selected-input claim and actual Root lifecycle.
            return Ok(activation::activate(state, http).await);
        }
        GeminiHttpRequest::Completion(body) => {
            return Ok(selected::complete(state, http, &gemini_model, body, false).await);
        }
        GeminiHttpRequest::Forward(request) => request,
    };
    let forward_id = uuid::Uuid::new_v4().to_string();

    let resolution = {
        let config = state.config.read().await;
        resolve_model(&config.gemini_model_mapping, &gemini_model)
    };

    tracing::info!(
        "Gemini generateContent: requested='{}', mapped='{}'",
        gemini_model,
        if resolution.mapped_model.is_empty() {
            "(default)"
        } else {
            &resolution.mapped_model
        }
    );

    let prepared = prepare_forward(&state, &resolution.mapped_model, request).await?;

    state.metrics_service.collector().forward_started(
        forward_id.clone(),
        "gemini.generate_content",
        prepared.model.clone(),
        false,
        chrono::Utc::now(),
    );

    let provider = state.get_provider_for_endpoint("gemini").await?;
    let mut stream = match provider
        .chat_stream(&prepared.messages, &prepared.tools, None, &prepared.model)
        .await
    {
        Ok(stream) => stream,
        Err(error) => {
            state.metrics_service.collector().forward_completed(
                forward_id,
                chrono::Utc::now(),
                None,
                ForwardStatus::Error,
                None,
                Some(format!("Provider error: {error}")),
            );
            return Err(AppError::InternalError(anyhow!("Provider error: {error}")));
        }
    };

    let collected = match collect_response_chunks(&mut stream).await {
        Ok(collected) => collected,
        Err(error) => {
            state.metrics_service.collector().forward_completed(
                forward_id.clone(),
                chrono::Utc::now(),
                None,
                ForwardStatus::Error,
                None,
                Some(format!("Stream error: {error}")),
            );
            return Err(AppError::InternalError(anyhow!("Stream error: {error}")));
        }
    };

    let completion_tokens = estimate_completion_tokens(&collected.full_content);
    let gemini_response = build_gemini_response(collected.full_content, collected.tool_calls);
    state.metrics_service.collector().forward_completed(
        forward_id,
        chrono::Utc::now(),
        Some(200),
        ForwardStatus::Success,
        Some(build_estimated_usage(
            prepared.estimated_prompt_tokens,
            completion_tokens,
        )),
        None,
    );

    Ok(HttpResponse::Ok().json(gemini_response))
}
