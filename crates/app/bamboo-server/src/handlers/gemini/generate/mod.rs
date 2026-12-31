use actix_web::{web, HttpRequest, HttpResponse};

use crate::services::gemini_model_mapping_service::resolve_model;
use crate::{app_state::AppState, error::AppError};

use super::conversion::prepare_forward;
use super::{request::GeminiHttpRequest, selected};
use crate::handlers::llm_compat::{
    activation,
    selected_output::MODEL,
    usage::{build_estimated_usage, estimate_text_tokens},
};

mod collect;
use super::response;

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
    respond(path.into_inner(), request, state, http, false).await
}

/// Stream generate content.
pub async fn stream_generate_content(
    path: web::Path<String>,
    request: GeminiHttpRequest,
    state: web::Data<AppState>,
    http: HttpRequest,
) -> Result<HttpResponse, AppError> {
    respond(path.into_inner(), request, state, http, true).await
}

async fn respond(
    gemini_model: String,
    request: GeminiHttpRequest,
    state: web::Data<AppState>,
    http: HttpRequest,
    streaming: bool,
) -> Result<HttpResponse, AppError> {
    let request = match request {
        GeminiHttpRequest::Receipt(body) if !streaming => {
            if gemini_model != MODEL || !body.contents.is_empty() || !body.tools.is_empty() {
                return Ok(activation::invalid_body("Receipt activation requires URL model=bamboo-agent, empty contents and optional empty tools"));
            }
            // Preserve the original HTTP identity and use the existing Native
            // User gate, selected-input claim and actual Root lifecycle.
            return Ok(activation::activate(state, http).await);
        }
        GeminiHttpRequest::Completion(body) => {
            return Ok(selected::complete(state, http, &gemini_model, body, streaming).await);
        }
        GeminiHttpRequest::Forward(request) if !streaming || !activation::requested(&http) => {
            request
        }
        _ => return Ok(activation::unsupported()),
    };
    let forward_id = uuid::Uuid::new_v4().to_string();

    let resolution = {
        let config = state.config.read().await;
        resolve_model(&config.gemini_model_mapping, &gemini_model)
    };

    let (method, endpoint) = if streaming {
        ("streamGenerateContent", "gemini.stream_generate_content")
    } else {
        ("generateContent", "gemini.generate_content")
    };
    tracing::info!(
        "Gemini {method}: requested='{}', mapped='{}'",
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
        endpoint,
        prepared.model.clone(),
        streaming,
        chrono::Utc::now(),
    );

    // The streaming route uses the reloadable default handle. Only generateContent
    // consults the endpoint-specific provider registry.
    let provider = if streaming {
        state.get_provider().await
    } else {
        state.get_provider_for_endpoint("gemini").await?
    };
    let failed = |message: String| {
        metrics.forward_failed(forward_id.clone(), message.clone());
        AppError::InternalError(anyhow::Error::msg(message))
    };
    let mut stream = provider
        .chat_stream(&prepared.messages, &prepared.tools, None, &prepared.model)
        .await
        .map_err(|error| failed(format!("Provider error: {error}")))?;
    if streaming {
        return Ok(super::stream::response(
            stream,
            metrics,
            forward_id,
            prepared.estimated_prompt_tokens,
        ));
    }
    let collected = collect_response_chunks(&mut stream)
        .await
        .map_err(|error| failed(format!("Stream error: {error}")))?;
    let completion_tokens = estimate_text_tokens(&collected.full_content);
    let gemini_response = build_gemini_response(collected.full_content, collected.tool_calls);
    metrics.forward_succeeded(
        forward_id,
        build_estimated_usage(prepared.estimated_prompt_tokens, completion_tokens),
    );

    Ok(HttpResponse::Ok().json(gemini_response))
}
