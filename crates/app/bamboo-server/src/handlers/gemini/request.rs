use std::{future::Future, pin::Pin};

use actix_web::{dev::Payload, http::StatusCode, web, Error, FromRequest, HttpRequest};
use bamboo_llm::protocol::gemini::{GeminiContent, GeminiRequest, GeminiTool};

use crate::handlers::llm_compat::activation;

use super::selected;

/// Keep vendor DTO parsing for ordinary calls and use narrow schemas for exact runs.
pub enum GeminiHttpRequest {
    Receipt(GeminiReceiptActivationBody),
    Completion(GeminiCompletionBody),
    Forward(GeminiRequest),
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GeminiReceiptActivationBody {
    pub(super) contents: Vec<GeminiContent>,
    #[serde(default)]
    pub(super) tools: Vec<GeminiTool>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GeminiCompletionBody {
    pub(super) contents: Vec<EmptyUserContent>,
    #[serde(default, rename = "tools")]
    _tools: [(); 0],
}

/// The SDK requires a Content object. Its empty parts cannot supply input.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct EmptyUserContent {
    #[serde(rename = "role")]
    _role: UserRole,
    #[serde(rename = "parts")]
    _parts: [(); 0],
}

#[derive(serde::Deserialize)]
enum UserRole {
    #[serde(rename = "user")]
    User,
}

impl FromRequest for GeminiHttpRequest {
    type Error = Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self, Self::Error>>>>;

    fn from_request(http: &HttpRequest, payload: &mut Payload) -> Self::Future {
        if activation::completion_requested(http) {
            let parsed = web::Json::<GeminiCompletionBody>::from_request(http, payload);
            Box::pin(async move {
                let body = parsed.await.map_err(|error| {
                    if error.as_response_error().status_code() != StatusCode::BAD_REQUEST {
                        return error;
                    }
                    actix_web::error::InternalError::from_response(error, selected::invalid_body())
                        .into()
                })?;
                Ok(Self::Completion(body.into_inner()))
            })
        } else if activation::requested(http) && !http.path().ends_with(":streamGenerateContent") {
            let parsed = web::Json::<GeminiReceiptActivationBody>::from_request(http, payload);
            Box::pin(async move {
                let body = parsed.await.map_err(|error| {
                    if error.as_response_error().status_code() != StatusCode::BAD_REQUEST {
                        return error;
                    }
                    actix_web::error::InternalError::from_response(error,
                        activation::error(StatusCode::BAD_REQUEST,
                            "unsupported_bamboo_activation_body",
                            "Receipt activation allows only present empty contents and optional empty tools; null and other fields are rejected"))
                        .into()
                })?;
                Ok(Self::Receipt(body.into_inner()))
            })
        } else {
            // Legacy streaming receipt requests reach the existing unsupported response
            // after the ordinary extractor, as they did before completion mode.
            let parsed = web::Json::<GeminiRequest>::from_request(http, payload);
            Box::pin(async move { Ok(Self::Forward(parsed.await?.into_inner())) })
        }
    }
}
