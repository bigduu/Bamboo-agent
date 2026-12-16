mod non_stream;
mod prepare;
mod selected;
mod stream;

use actix_web::{http::StatusCode, web, HttpRequest, HttpResponse};

use crate::{app_state::AppState, error::AppError, handlers::llm_compat::activation};
use bamboo_agent_core::{tools::ToolSchema, Message};
use bamboo_llm::api::models::ChatCompletionRequest;

pub async fn chat_completions(
    app_state: web::Data<AppState>,
    http: HttpRequest,
    req: web::Json<ChatCompletionRequest>,
) -> Result<HttpResponse, AppError> {
    if activation::requested(&http) {
        let completion = activation::completion_requested(&http);
        let stream = req.stream.unwrap_or(false);
        let include_usage = req
            .stream_options
            .as_ref()
            .is_some_and(|options| options.include_usage);
        if req.model != "bamboo-agent"
            || !req.messages.is_empty()
            || req.tools.as_ref().is_some_and(|tools| !tools.is_empty())
            || req.tool_choice.is_some()
            || (stream && !completion)
            || (req.stream_options.is_some() && (!completion || !stream))
            || !req.parameters.is_empty()
        {
            let message = if completion {
                "Completion activation requires model=bamboo-agent, empty messages/tools and stream=true for stream options"
            } else {
                "Receipt activation requires model=bamboo-agent, empty messages/tools and no generation or streaming options"
            };
            return Ok(activation::error(
                StatusCode::BAD_REQUEST,
                "unsupported_bamboo_activation_body",
                message,
            ));
        }
        if completion {
            return Ok(selected::complete(app_state, http, stream, include_usage).await);
        }
        return Ok(activation::activate(app_state, http).await);
    }
    let forward_id = uuid::Uuid::new_v4().to_string();
    let prepared = prepare::prepare_chat_request(&app_state, req.into_inner()).await?;

    if prepared.stream {
        stream::handle_streaming_chat(app_state, prepared, forward_id).await
    } else {
        non_stream::handle_non_streaming_chat(app_state, prepared, forward_id).await
    }
}

pub(super) fn map_provider_error(error: impl std::fmt::Display) -> AppError {
    let err_msg = error.to_string();
    if err_msg.contains("proxy") || err_msg.contains("407") {
        AppError::ProxyAuthRequired
    } else {
        AppError::InternalError(anyhow::anyhow!("LLM error: {}", err_msg))
    }
}

pub(super) struct PreparedChatRequest {
    pub(super) stream: bool,
    // Never re-resolve a validated account after a concurrent settings reload.
    pub(super) vision_provider: Option<std::sync::Arc<dyn bamboo_llm::LLMProvider>>,
    /// Raw model string — may be "provider/model" or plain "model".
    pub(super) resolved_model: String,
    /// Parsed provider name when model is in "provider/model" format.
    pub(super) provider_name: Option<String>,
    pub(super) internal_messages: Vec<Message>,
    pub(super) internal_tools: Vec<ToolSchema>,
    pub(super) max_tokens: Option<u32>,
    pub(super) reasoning_effort: Option<bamboo_domain::reasoning::ReasoningEffort>,
    pub(super) parallel_tool_calls: Option<bool>,
    pub(super) estimated_prompt_tokens: u64,
}
