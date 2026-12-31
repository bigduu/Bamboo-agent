mod non_stream;
mod output;
mod prepare;
mod selected;
mod stream;
mod usage;

use actix_web::{web, FromRequest, HttpMessage, HttpRequest, HttpResponse};

use crate::handlers::llm_compat::{activation, selected_output::MODEL};
use crate::{app_state::AppState, error::AppError};

use super::types::{ResponsesCreateRequest, ResponsesToolParam};

pub(crate) use selected::error_body as selected_error_body;

/// Only explicit activation selectors choose the strict extension schema.
/// Ordinary Responses retain the original DTO, JSON limits and auth context.
pub enum ResponsesHttpRequest {
    Activation {
        body: ResponsesActivationBody,
        completion: bool,
    },
    Forward(ResponsesCreateRequest),
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResponsesActivationBody {
    model: String,
    input: Vec<serde_json::Value>,
    #[serde(default)]
    stream: bool,
    #[serde(default)]
    tools: Vec<ResponsesToolParam>,
}

impl FromRequest for ResponsesHttpRequest {
    type Error = actix_web::Error;
    type Future = activation::RequestFuture<Self>;
    fn from_request(http: &HttpRequest, payload: &mut actix_web::dev::Payload) -> Self::Future {
        if activation::requested(http) {
            let completion = activation::completion_requested(http);
            let invalid: fn() -> HttpResponse = if completion {
                selected::invalid_body
            } else {
                || {
                    activation::invalid_body("Receipt activation allows only model=bamboo-agent, empty input/tools and optional stream:false; null and other fields are rejected")
                }
            };
            activation::json(
                http,
                payload,
                move |body| Self::Activation { body, completion },
                Some(invalid),
            )
        } else {
            activation::json(http, payload, Self::Forward, None)
        }
    }
}

pub async fn responses_create(
    app_state: web::Data<AppState>,
    http_request: HttpRequest,
    req: ResponsesHttpRequest,
) -> Result<HttpResponse, AppError> {
    let request = match req {
        ResponsesHttpRequest::Activation { body, completion } => {
            if body.model != MODEL
                || !body.input.is_empty()
                || (!completion && body.stream)
                || !body.tools.is_empty()
            {
                return Ok(if completion {
                    selected::invalid_body()
                } else {
                    activation::invalid_body(
                        "Receipt activation requires model=bamboo-agent, empty input/tools and optional stream:false",
                    )
                });
            }
            if completion {
                return Ok(selected::complete(app_state, http_request, body.stream).await);
            }
            // Keep the original HTTP extensions: a Responses model-proxy
            // credential must still fail the neutral verified User gate.
            return Ok(activation::activate(app_state, http_request).await);
        }
        ResponsesHttpRequest::Forward(request) => request,
    };
    let stream = request.stream.unwrap_or(false);
    let forward_id = uuid::Uuid::new_v4().to_string();

    let mut prepared = prepare::prepare_request(&app_state, request).await?;
    prepared.options.session_id = http_request
        .extensions()
        .get::<crate::codex_run_tokens::CodexRunAuthContext>()
        .map(|context| context.session_id.clone());

    let forwarded = prepared.start(&app_state, forward_id, stream).await?;
    if stream {
        Ok(stream::respond(app_state, forwarded))
    } else {
        non_stream::respond(app_state, forwarded).await
    }
}
