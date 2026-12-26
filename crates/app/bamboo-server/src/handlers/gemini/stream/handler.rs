use actix_web::{web, HttpRequest, HttpResponse};
use anyhow::anyhow;

use crate::services::gemini_model_mapping_service::resolve_model;
use crate::{app_state::AppState, error::AppError};
use bamboo_metrics::types::ForwardStatus;

use super::super::conversion::prepare_forward;
use super::super::{request::GeminiHttpRequest, selected};
use super::runtime::{build_gemini_event_stream, StreamRuntimeContext};
use crate::handlers::llm_compat::activation;

/// Stream generate content.
pub async fn stream_generate_content(
    path: web::Path<String>,
    request: GeminiHttpRequest,
    state: web::Data<AppState>,
    http: HttpRequest,
) -> Result<HttpResponse, AppError> {
    let gemini_model = path.into_inner();
    let request = match request {
        GeminiHttpRequest::Completion(body) => {
            return Ok(selected::complete(state, http, &gemini_model, body, true).await);
        }
        GeminiHttpRequest::Forward(request) if !activation::requested(&http) => request,
        _ => return Ok(activation::unsupported()),
    };
    let forward_id = uuid::Uuid::new_v4().to_string();

    let resolution = {
        let config = state.config.read().await;
        resolve_model(&config.gemini_model_mapping, &gemini_model)
    };

    tracing::info!(
        "Gemini streamGenerateContent: requested='{}', mapped='{}'",
        gemini_model,
        if resolution.mapped_model.is_empty() {
            "(default)"
        } else {
            &resolution.mapped_model
        }
    );

    let prepared = prepare_forward(&state, &resolution.mapped_model, request).await?;

    let metrics = state.metrics_service.collector();
    metrics.forward_started(
        forward_id.clone(),
        "gemini.stream_generate_content",
        prepared.model.clone(),
        true,
        chrono::Utc::now(),
    );

    let stream = match state
        .get_provider()
        .await
        .chat_stream(&prepared.messages, &prepared.tools, None, &prepared.model)
        .await
    {
        Ok(stream) => stream,
        Err(error) => {
            metrics.forward_completed(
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

    let runtime = StreamRuntimeContext {
        metrics,
        forward_id,
        estimated_prompt_tokens: prepared.estimated_prompt_tokens,
    };
    let gemini_stream = build_gemini_event_stream(stream, runtime);

    Ok(HttpResponse::Ok()
        .content_type("text/event-stream")
        .streaming(gemini_stream))
}
