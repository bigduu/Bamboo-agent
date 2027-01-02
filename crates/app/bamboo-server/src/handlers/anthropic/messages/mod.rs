mod selected;

use std::num::NonZeroU32;

use actix_web::{http::StatusCode, web, FromRequest, HttpRequest, HttpResponse};

use crate::{
    app_state::AppState,
    error::AppError,
    handlers::llm_compat::{activation, selected_output::MODEL},
};
use bamboo_llm::providers::anthropic::api_types::{
    AnthropicMessage, AnthropicMessagesRequest, AnthropicTool,
};

use super::conversion::convert_messages_request;
use super::errors::{anthropic_error_response, AnthropicError};
use super::forward::Endpoint;
use super::resolution::resolve_model;

pub(crate) use selected::error_body as selected_error_body;

/// Keep selected requests on the exact Native run and ordinary requests on
/// the original Messages extractor and provider path.
pub enum MessagesHttpRequest {
    Activation(ReceiptActivationBody),
    Completion(CompletionActivationBody),
    Forward(AnthropicMessagesRequest),
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiptActivationBody {
    model: String,
    messages: Vec<AnthropicMessage>,
    #[serde(default)]
    stream: bool,
    #[serde(default)]
    tools: Vec<AnthropicTool>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompletionActivationBody {
    model: String,
    messages: Vec<AnthropicMessage>,
    // Required by the Messages request shape. The accepted Root owns its budget.
    #[serde(rename = "max_tokens")]
    _max_tokens: NonZeroU32,
    #[serde(default)]
    stream: bool,
    #[serde(default)]
    tools: Vec<AnthropicTool>,
}

impl FromRequest for MessagesHttpRequest {
    type Error = actix_web::Error;
    type Future = activation::RequestFuture<Self>;
    fn from_request(http: &HttpRequest, payload: &mut actix_web::dev::Payload) -> Self::Future {
        if activation::completion_requested(http) {
            activation::json(
                http,
                payload,
                Self::Completion,
                Some(selected::invalid_body),
            )
        } else if activation::requested(http) {
            activation::json(
                http,
                payload,
                Self::Activation,
                Some(|| {
                    activation::invalid_body("Receipt activation allows only model=bamboo-agent, empty messages/tools and optional stream:false; null and other fields are rejected")
                }),
            )
        } else {
            activation::json(http, payload, Self::Forward, None)
        }
    }
}

pub async fn messages(
    app_state: web::Data<AppState>,
    req: MessagesHttpRequest,
    http: HttpRequest,
) -> Result<HttpResponse, AppError> {
    let request = match req {
        MessagesHttpRequest::Activation(body) => {
            if body.model != MODEL
                || !body.messages.is_empty()
                || body.stream
                || !body.tools.is_empty()
            {
                return Ok(activation::invalid_body(
                    "Receipt activation requires model=bamboo-agent, empty messages/tools and optional stream:false"));
            }
            return Ok(activation::activate(app_state, http).await);
        }
        MessagesHttpRequest::Completion(body) => {
            if body.model != MODEL || !body.messages.is_empty() || !body.tools.is_empty() {
                return Ok(selected::invalid_body());
            }
            return Ok(selected::complete(app_state, http, body.stream).await);
        }
        MessagesHttpRequest::Forward(request) => request,
    };
    let stream = request.stream.unwrap_or(false);
    let forward_id = uuid::Uuid::new_v4().to_string();

    let resolution = {
        let config = app_state.config.read().await;
        resolve_model(&config.anthropic_model_mapping, &request.model)
    };

    let openai_request = match convert_messages_request(request) {
        Ok(request) => request,
        Err(err) => return Ok(anthropic_error_response(err)),
    };
    if resolution.mapped_model.trim().is_empty() {
        return Ok(anthropic_error_response(AnthropicError::new(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "model is required (no default model fallback)".to_string(),
        )));
    }

    Endpoint::Messages
        .forward(app_state, openai_request, resolution, forward_id, stream)
        .await
}
