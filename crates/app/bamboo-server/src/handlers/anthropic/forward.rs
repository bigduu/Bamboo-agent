//! Shared provider request path. Routing and output protocols stay endpoint-specific.

mod complete;
mod messages;
mod non_stream;

use actix_web::{http::StatusCode, web, HttpResponse};
use bamboo_agent_core::storage::AttachmentReader;
use bamboo_llm::{api::models::ChatCompletionRequest, LLMRequestOptions};
use bamboo_metrics::{types::ForwardStatus, MetricsCollector};

use super::conversion::{convert_messages, convert_tools};
use super::errors::{anthropic_error_response, AnthropicError};
use crate::{
    app_state::AppState,
    error::AppError,
    handlers::llm_compat::{parse_reasoning_effort, usage},
    services::model_mapping::ModelResolution,
};

#[derive(Clone, Copy)]
pub(super) enum Endpoint {
    Messages,
    Complete,
}

struct Forward {
    metrics: MetricsCollector,
    forward_id: String,
    response_model: String,
    estimated_prompt_tokens: u64,
}

impl Endpoint {
    pub(super) async fn forward(
        self,
        app_state: web::Data<AppState>,
        request: ChatCompletionRequest,
        resolution: ModelResolution,
        forward_id: String,
        streaming: bool,
    ) -> Result<HttpResponse, AppError> {
        // Messages resolves its configured provider before any hook. The legacy
        // Complete endpoint obtains the current default only after forward_started.
        let (label, configured) = match self {
            Self::Messages => (
                "anthropic.messages",
                Some(app_state.get_provider_for_endpoint("anthropic").await?),
            ),
            Self::Complete => ("anthropic.complete", None),
        };

        let ModelResolution {
            mapped_model,
            response_model,
        } = resolution;
        let mut messages = convert_messages(request.messages)?;
        let config = app_state.config.read().await.clone();
        if let Err(error) = bamboo_engine::message_hooks::apply_message_preflight_hooks(
            Some(app_state.session_store.as_ref() as &dyn AttachmentReader),
            &config,
            &mapped_model,
            &mut messages,
        )
        .await
        {
            return Ok(anthropic_error_response(AnthropicError::new(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                error.to_string(),
            )));
        }

        let tools = convert_tools(request.tools)?;
        let max_tokens = request
            .parameters
            .get("max_tokens")
            .and_then(|value| value.as_u64())
            .map(|value| value as u32);
        let options = LLMRequestOptions {
            reasoning_effort: parse_reasoning_effort(&request.parameters),
            request_purpose: Some("anthropic_compat".into()),
            ..Default::default()
        };
        let forward = Forward {
            metrics: app_state.metrics_service.collector(),
            forward_id,
            response_model,
            estimated_prompt_tokens: usage::estimate_prompt_tokens(&messages),
        };
        forward.metrics.forward_started(
            forward.forward_id.clone(),
            label,
            mapped_model.clone(),
            streaming,
            chrono::Utc::now(),
        );
        let provider = match configured {
            Some(provider) => provider,
            None => app_state.get_provider().await,
        };
        let stream = match provider
            .chat_stream_with_options(&messages, &tools, max_tokens, &mapped_model, Some(&options))
            .await
        {
            Ok(stream) => stream,
            Err(error) => {
                let message = format!("Upstream API error: {error}");
                forward.failed(message.clone());
                if streaming {
                    return Ok(anthropic_error_response(AnthropicError::new(
                        StatusCode::BAD_GATEWAY,
                        "api_error",
                        message,
                    )));
                }
                return Err(AppError::InternalError(anyhow::anyhow!(message)));
            }
        };
        if streaming {
            return Ok(match self {
                Self::Complete => complete::stream(forward, stream),
                Self::Messages => messages::stream(forward, stream),
            });
        }
        forward.collect(self, stream, mapped_model).await
    }
}

impl Forward {
    fn failed(self, message: String) {
        self.metrics.forward_completed(
            self.forward_id,
            chrono::Utc::now(),
            None,
            ForwardStatus::Error,
            None,
            Some(message),
        );
    }
}
