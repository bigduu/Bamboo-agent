use actix_web::{
    body::{EitherBody, MessageBody},
    dev::{HttpServiceFactory, ServiceRequest, ServiceResponse},
    http::{Method, StatusCode},
    middleware::{from_fn, Next},
    web, Error, Scope,
};

use crate::handlers::llm_compat::{activation, forward_headers};
use crate::handlers::{anthropic, gemini, openai, settings};

fn selected_error_body(request: &ServiceRequest) -> Option<activation::VendorErrorBody> {
    if request.method() != Method::POST || !activation::completion_requested(request.request()) {
        return None;
    }
    match request.path() {
        "/openai/v1/responses" => Some(openai::selected_error_body),
        "/anthropic/v1/messages" => Some(anthropic::selected_error_body),
        path if path.starts_with("/gemini/v1beta/models/")
            && (path.ends_with(":generateContent") || path.ends_with(":streamGenerateContent")) =>
        {
            Some(gemini::selected_error_body)
        }
        _ => None,
    }
}

async fn selected_access_errors<B: MessageBody + 'static>(
    request: ServiceRequest,
    next: Next<B>,
) -> Result<ServiceResponse<EitherBody<B>>, Error> {
    let render = selected_error_body(&request);
    let response = next.call(request).await?;
    let (Some(render), StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) =
        (render, response.status())
    else {
        return Ok(response.map_into_left_body());
    };
    let (request, response) = response.into_parts();
    let response = activation::format_admission_error(response.map_into_boxed_body(), render).await;
    Ok(ServiceResponse::new(request, response).map_into_right_body())
}

fn provider_scope(scope: Scope) -> impl HttpServiceFactory {
    scope
        .wrap(from_fn(forward_headers::forward))
        .wrap(from_fn(settings::enforce_access_password_middleware))
        .wrap(from_fn(selected_access_errors))
}

/// Configure OpenAI-compatible API routes with an explicit prefix (/openai/v1/*)
///
/// This mirrors the provider-specific prefixes used by Anthropic (/anthropic/v1/*)
/// and Gemini (/gemini/v1beta/*), making it easier to configure OpenAI clients with a base URL
/// like `http://localhost:9562/openai`.
pub fn openai_prefixed_routes(cfg: &mut web::ServiceConfig) {
    cfg.service(provider_scope(
        web::scope("/openai/v1")
            .route(
                "/chat/completions",
                web::post().to(openai::chat_completions),
            )
            .route("/responses", web::post().to(openai::responses_create))
            .route("/models", web::get().to(openai::get_models)),
    ));
}

/// Configure Anthropic API routes (/anthropic/v1/*)
pub fn anthropic_routes(cfg: &mut web::ServiceConfig) {
    cfg.service(provider_scope(
        web::scope("/anthropic/v1")
            .route("/messages", web::post().to(anthropic::messages))
            .route("/complete", web::post().to(anthropic::complete))
            .route("/models", web::get().to(anthropic::get_models)),
    ));
}

/// Configure Gemini API routes (/gemini/v1beta/*)
pub fn gemini_routes(cfg: &mut web::ServiceConfig) {
    cfg.service(provider_scope(
        web::scope("/gemini/v1beta")
            .route("/models", web::get().to(gemini::list_models))
            .route(
                "/models/{model}:generateContent",
                web::post().to(gemini::generate_content),
            )
            .route(
                "/models/{model}:streamGenerateContent",
                web::post().to(gemini::stream_generate_content),
            ),
    ));
}
