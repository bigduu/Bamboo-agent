use actix_web::{dev::Payload, Error, FromRequest, HttpRequest};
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
    type Future = activation::RequestFuture<Self>;
    fn from_request(http: &HttpRequest, payload: &mut Payload) -> Self::Future {
        if activation::completion_requested(http) {
            activation::json(
                http,
                payload,
                Self::Completion,
                Some(selected::invalid_body),
            )
        } else if activation::requested(http) && !http.path().ends_with(":streamGenerateContent") {
            activation::json(
                http,
                payload,
                Self::Receipt,
                Some(|| {
                    activation::invalid_body("Receipt activation allows only present empty contents and optional empty tools; null and other fields are rejected")
                }),
            )
        } else {
            activation::json(http, payload, Self::Forward, None)
        }
    }
}
