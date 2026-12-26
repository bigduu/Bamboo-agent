use crate::{
    app_state::AppState, error::AppError, handlers::llm_compat::usage::estimate_prompt_tokens,
};
use bamboo_agent_core::{tools::ToolSchema, Message};
use bamboo_llm::protocol::gemini::{GeminiRequest, GeminiTool};

pub(super) struct PreparedForward {
    pub(super) model: String,
    pub(super) messages: Vec<Message>,
    pub(super) tools: Vec<ToolSchema>,
    pub(super) estimated_prompt_tokens: u64,
}

pub(super) async fn prepare_forward(
    state: &AppState,
    mapped_model: &str,
    request: GeminiRequest,
) -> Result<PreparedForward, AppError> {
    let tools = convert_gemini_tools(&request.tools)?;
    let mut messages = request
        .into_messages()
        .map_err(|error| AppError::BadRequest(error.to_string()))?;

    let model = mapped_model.trim().to_string();
    if model.is_empty() {
        return Err(AppError::BadRequest(
            "No Gemini model mapping configured for requested model. Please configure gemini_model_mapping.".to_string(),
        ));
    }

    let config_snapshot = state.config.read().await.clone();
    bamboo_engine::message_hooks::apply_message_preflight_hooks(
        Some(state.session_store.as_ref() as &dyn bamboo_agent_core::storage::AttachmentReader),
        &config_snapshot,
        &model,
        &mut messages,
    )
    .await
    .map_err(|error| AppError::BadRequest(error.to_string()))?;
    Ok(PreparedForward {
        estimated_prompt_tokens: estimate_prompt_tokens(&messages),
        model,
        messages,
        tools,
    })
}

/// Convert Gemini tools to internal tool schemas.
pub(super) fn convert_gemini_tools(
    tools: &Option<Vec<GeminiTool>>,
) -> Result<Vec<ToolSchema>, AppError> {
    match tools {
        Some(tools) => {
            let mut all_schemas = Vec::new();
            for tool in tools {
                for function_declaration in &tool.function_declarations {
                    let schema = ToolSchema {
                        schema_type: "function".to_string(),
                        function: bamboo_agent_core::tools::FunctionSchema {
                            name: function_declaration.name.clone(),
                            description: function_declaration
                                .description
                                .clone()
                                .unwrap_or_default(),
                            parameters: function_declaration
                                .parameters_json_schema
                                .clone()
                                .or(function_declaration.parameters.clone())
                                .unwrap_or(serde_json::Value::Null),
                        },
                    };
                    all_schemas.push(schema);
                }
            }
            Ok(all_schemas)
        }
        None => Ok(vec![]),
    }
}
