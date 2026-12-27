use std::collections::HashMap;
use std::sync::Arc;

use bamboo_agent_core::{tools::ToolSchema, Message};
use bamboo_engine::message_hooks::{apply_message_preflight_hooks, HookError};
use bamboo_llm::{provider::LLMStream, Config, LLMProvider, LLMRequestOptions};
use serde_json::Value;

use super::helpers::{parse_parallel_tool_calls, parse_reasoning_effort};
use crate::{app_state::AppState, error::AppError};

pub(super) enum Endpoint {
    Chat {
        // Keep the validated account across a concurrent settings reload.
        vision_provider: Option<Arc<dyn LLMProvider>>,
    },
    Responses,
}

pub(super) struct PreparedRequest {
    pub(super) endpoint: Endpoint,
    pub(super) resolved_model: String,
    pub(super) provider_name: Option<String>,
    pub(super) internal_messages: Vec<Message>,
    pub(super) internal_tools: Vec<ToolSchema>,
    pub(super) max_tokens: Option<u32>,
    pub(super) options: LLMRequestOptions,
    pub(super) estimated_prompt_tokens: u64,
}

pub(super) struct ForwardedRequest {
    pub(super) chunks: LLMStream,
    pub(super) display_model: String,
    pub(super) forward_id: String,
    pub(super) estimated_prompt_tokens: u64,
    // Buffered handlers retain the provider until the response has been read.
    _provider: Arc<dyn LLMProvider>,
}

pub(super) fn parse_model(model: &str) -> Result<(Option<String>, String), AppError> {
    let model = model.trim();
    if model.is_empty() || model == "default" {
        return Err(AppError::BadRequest(
            "model is required (do not use 'default')".to_string(),
        ));
    }
    Ok(match model.split_once('/') {
        Some((provider, name)) if !provider.is_empty() && !name.is_empty() => {
            (Some(provider.to_owned()), name.to_owned())
        }
        _ => (None, model.to_owned()),
    })
}

pub(super) fn request_options(parameters: &HashMap<String, Value>) -> LLMRequestOptions {
    LLMRequestOptions {
        reasoning_effort: parse_reasoning_effort(parameters),
        parallel_tool_calls: parse_parallel_tool_calls(parameters),
        request_purpose: Some("openai_compat".to_owned()),
        ..Default::default()
    }
}

pub(super) async fn preflight(
    state: &AppState,
    config: &Config,
    model: &str,
    messages: &mut [Message],
) -> Result<(), AppError> {
    apply_message_preflight_hooks(
        Some(state.session_store.as_ref() as &dyn bamboo_agent_core::storage::AttachmentReader),
        config,
        model,
        messages,
    )
    .await
    .map_err(|error| match error {
        HookError::Unsupported(message) => AppError::BadRequest(message),
        HookError::InvalidConfig(message) => AppError::InternalError(anyhow::anyhow!(message)),
    })
}

impl PreparedRequest {
    pub(super) async fn start(
        self,
        state: &AppState,
        forward_id: String,
        stream: bool,
    ) -> Result<ForwardedRequest, AppError> {
        let display_model = match &self.provider_name {
            Some(name) => format!("{name}/{}", self.resolved_model),
            None => self.resolved_model.clone(),
        };
        let endpoint = match &self.endpoint {
            Endpoint::Chat { .. } => "openai.chat_completions",
            Endpoint::Responses => "openai.responses",
        };
        state.metrics_service.collector().forward_started(
            forward_id.clone(),
            endpoint,
            display_model.clone(),
            stream,
            chrono::Utc::now(),
        );

        let provider = match (self.endpoint, self.provider_name) {
            (
                Endpoint::Chat {
                    vision_provider: Some(provider),
                },
                _,
            ) => provider,
            (_, Some(name)) => {
                let model_ref = bamboo_domain::ProviderModelRef::new(name, &self.resolved_model);
                state.get_provider_for_model_ref(&model_ref)?
            }
            (Endpoint::Chat { .. }, None) => state.get_provider_for_endpoint("openai").await?,
            (Endpoint::Responses, None) => state.get_provider().await,
        };
        let chunks = provider
            .chat_stream_with_options(
                &self.internal_messages,
                &self.internal_tools,
                self.max_tokens,
                &self.resolved_model,
                Some(&self.options),
            )
            .await
            .map_err(map_provider_error)?;

        Ok(ForwardedRequest {
            chunks,
            display_model,
            forward_id,
            estimated_prompt_tokens: self.estimated_prompt_tokens,
            _provider: provider,
        })
    }
}

pub(super) fn map_provider_error(error: impl std::fmt::Display) -> AppError {
    let message = error.to_string();
    if message.contains("proxy") || message.contains("407") {
        AppError::ProxyAuthRequired
    } else {
        AppError::InternalError(anyhow::anyhow!("LLM error: {}", message))
    }
}
