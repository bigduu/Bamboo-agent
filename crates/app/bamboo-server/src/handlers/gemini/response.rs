use bamboo_agent_core::ToolCall;
use bamboo_llm::protocol::gemini::{
    GeminiCandidate, GeminiContent, GeminiFunctionCall, GeminiPart, GeminiResponse,
};
use serde_json::Value;

pub(super) fn build_gemini_response(
    full_content: String,
    tool_calls: Option<Vec<ToolCall>>,
) -> GeminiResponse {
    let mut parts = Vec::new();
    // With no tool batch, even an empty answer must have one text part.
    if !full_content.is_empty() || tool_calls.is_none() {
        parts.push(text_part(full_content));
    }
    if let Some(calls) = tool_calls {
        parts.extend(calls.into_iter().map(tool_call_part));
    }
    model_response(parts, true)
}

pub(super) fn text_part(text: String) -> GeminiPart {
    GeminiPart {
        text: Some(text),
        ..Default::default()
    }
}

pub(super) fn model_response(parts: Vec<GeminiPart>, finished: bool) -> GeminiResponse {
    GeminiResponse {
        candidates: vec![GeminiCandidate {
            content: GeminiContent {
                role: "model".to_string(),
                parts,
            },
            finish_reason: finished.then(|| "STOP".to_string()),
        }],
    }
}

pub(super) fn parse_tool_call_arguments(arguments: &str) -> Value {
    serde_json::from_str(arguments).unwrap_or_else(|_| Value::Object(serde_json::Map::new()))
}

pub(super) fn tool_call_part(tool_call: ToolCall) -> GeminiPart {
    let args = parse_tool_call_arguments(&tool_call.function.arguments);
    GeminiPart {
        function_call: Some(GeminiFunctionCall {
            id: Some(tool_call.id),
            name: tool_call.function.name,
            args,
        }),
        ..Default::default()
    }
}
