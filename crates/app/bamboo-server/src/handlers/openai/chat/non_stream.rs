use actix_web::{web, HttpResponse};

use crate::handlers::openai::forward::ForwardedRequest;
use crate::{app_state::AppState, error::AppError};

use crate::handlers::llm_compat::completion::{build_completion_response, collect_message};
use crate::handlers::llm_compat::usage::{build_estimated_usage, estimate_text_tokens};

pub(super) async fn respond(
    app_state: web::Data<AppState>,
    mut forwarded: ForwardedRequest,
) -> Result<HttpResponse, AppError> {
    let (content, tool_calls) = match collect_message(&mut forwarded.chunks).await {
        Ok(message) => message,
        Err(error) => {
            app_state
                .metrics_service
                .collector()
                .forward_failed(forwarded.forward_id, error.to_string());
            return Err(AppError::InternalError(anyhow::anyhow!(
                "Stream error: {}",
                error
            )));
        }
    };

    let completion_tokens = estimate_text_tokens(&content);
    let response = build_completion_response(content, tool_calls, &forwarded.display_model);
    let usage = build_estimated_usage(forwarded.estimated_prompt_tokens, completion_tokens);
    app_state
        .metrics_service
        .collector()
        .forward_succeeded(forwarded.forward_id, usage);
    Ok(HttpResponse::Ok().json(response))
}
