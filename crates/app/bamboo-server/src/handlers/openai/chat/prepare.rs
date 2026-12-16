use actix_web::web;

use crate::{app_state::AppState, error::AppError};
use bamboo_llm::api::models::ChatCompletionRequest;

use super::PreparedChatRequest;
use crate::handlers::llm_compat::usage::estimate_prompt_tokens;
use crate::handlers::openai::helpers::{
    convert_messages, convert_tools, parse_parallel_tool_calls, parse_reasoning_effort,
};

pub(super) async fn prepare_chat_request(
    app_state: &web::Data<AppState>,
    request: ChatCompletionRequest,
) -> Result<PreparedChatRequest, AppError> {
    let stream = request.stream.unwrap_or(false);
    let requested_model = request.model.trim().to_string();
    if requested_model.is_empty() || requested_model == "default" {
        return Err(AppError::BadRequest(
            "model is required (do not use 'default')".to_string(),
        ));
    }

    // Parse "provider/model" format for cross-provider routing.
    let (provider_name, resolved_model) = match requested_model.split_once('/') {
        Some((p, m)) if !p.is_empty() && !m.is_empty() => (Some(p.to_string()), m.to_string()),
        _ => (None, requested_model),
    };

    let mut internal_messages = convert_messages(request.messages)?;
    let config_snapshot = app_state.config.read().await.clone();
    let require_vision = match request.parameters.get("bamboo_require_vision") {
        None | Some(serde_json::Value::Bool(false)) => false,
        Some(serde_json::Value::Bool(true)) => true,
        _ => {
            return Err(AppError::BadRequest(
                "bamboo_require_vision must be boolean".into(),
            ))
        }
    };
    let vision_provider = if require_vision {
        if stream || request.tools.is_some() || request.tool_choice.is_some() {
            return Err(AppError::BadRequest(
                "Vision decisions require non-streaming requests without tools".into(),
            ));
        }
        let target = super::super::models::vision_target(&config_snapshot)
            .filter(|target| {
                Some(&target.provider) == provider_name.as_ref() && target.model == resolved_model
            })
            .ok_or_else(|| {
                AppError::BadRequest("Configured Vision target changed or is unavailable".into())
            })?;
        let provider = app_state
            .provider_registry
            .provider_for_configured_model(&config_snapshot, &target)
            .map_err(|_| AppError::BadRequest("Configured Vision account is unavailable".into()))?;
        if !provider.supports_vision(&resolved_model).await {
            return Err(AppError::BadRequest(
                "Configured model does not support images".into(),
            ));
        }
        Some(provider)
    } else {
        None
    };
    bamboo_engine::message_hooks::apply_message_preflight_hooks(
        Some(app_state.session_store.as_ref() as &dyn bamboo_agent_core::storage::AttachmentReader),
        &config_snapshot,
        resolved_model.as_str(),
        &mut internal_messages,
    )
    .await
    .map_err(|error| match error {
        bamboo_engine::message_hooks::HookError::Unsupported(message) => {
            AppError::BadRequest(message)
        }
        bamboo_engine::message_hooks::HookError::InvalidConfig(message) => {
            AppError::InternalError(anyhow::anyhow!(message))
        }
    })?;

    // A placeholder/OCR-only fallback is not suitable for a pixel action.
    if require_vision
        && !internal_messages.iter().any(|message| {
            message
                .content_parts
                .iter()
                .flatten()
                .any(|part| matches!(part, bamboo_domain::MessagePart::ImageUrl { .. }))
        })
    {
        return Err(AppError::BadRequest(
            "Vision request requires an image after preflight".into(),
        ));
    }
    let internal_tools = convert_tools(request.tools)?;
    let max_tokens = request
        .parameters
        .get("max_tokens")
        .and_then(|value| value.as_u64())
        .map(|value| value as u32);
    let reasoning_effort = parse_reasoning_effort(&request.parameters);
    let parallel_tool_calls = parse_parallel_tool_calls(&request.parameters);
    let estimated_prompt_tokens = estimate_prompt_tokens(&internal_messages);

    Ok(PreparedChatRequest {
        stream,
        vision_provider,
        resolved_model,
        provider_name,
        internal_messages,
        internal_tools,
        max_tokens,
        reasoning_effort,
        parallel_tool_calls,
        estimated_prompt_tokens,
    })
}
