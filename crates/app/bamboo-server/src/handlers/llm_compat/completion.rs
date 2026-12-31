use bamboo_llm::api::models::{
    ChatCompletionResponse, ChatMessage, Content, FunctionCall, ResponseChoice, Role, ToolCall,
    Usage,
};

use bamboo_llm::{LLMChunk, LLMError, LLMStream};
use futures::StreamExt;

fn api_call(call: bamboo_agent_core::tools::ToolCall) -> ToolCall {
    ToolCall {
        id: call.id,
        tool_type: call.tool_type,
        function: FunctionCall {
            name: call.function.name,
            arguments: call.function.arguments,
        },
    }
}

// Unlike SSE, a buffered response keeps the last complete tool batch. Indexes
// identify fragments only on the wire, not positions in the buffered result.
pub(in crate::handlers) async fn collect_message(
    stream: &mut LLMStream,
) -> Result<(String, Option<Vec<ToolCall>>), LLMError> {
    let mut content = String::new();
    let mut tool_calls = None;
    while let Some(chunk) = stream.next().await {
        match chunk? {
            LLMChunk::Token(text) => content.push_str(&text),
            LLMChunk::ToolCalls(calls) => {
                tool_calls = Some(calls.into_iter().map(api_call).collect())
            }
            LLMChunk::ToolCallsIndexed(calls) => {
                tool_calls = Some(calls.into_iter().map(|(_, call)| api_call(call)).collect());
            }
            LLMChunk::Done => break,
            LLMChunk::ResponseId(_)
            | LLMChunk::ReasoningToken(_)
            | LLMChunk::TransportActivity
            | LLMChunk::ResponsesEvent { .. }
            | LLMChunk::ProviderTranscriptItem(_)
            | LLMChunk::CacheUsage { .. }
            | LLMChunk::ProviderUsage { .. }
            | LLMChunk::ProviderUsageReplace(_)
            | LLMChunk::UsageSummary { .. }
            | LLMChunk::ReasoningSignature(_) => {}
        }
    }
    Ok((content, tool_calls))
}

pub(in crate::handlers) fn build_completion_response(
    content: String,
    tool_calls: Option<Vec<ToolCall>>,
    model: impl Into<String>,
) -> ChatCompletionResponse {
    ChatCompletionResponse {
        id: format!("chatcmpl-{}", uuid::Uuid::new_v4()),
        object: Some("chat.completion".to_string()),
        created: Some(chrono::Utc::now().timestamp() as u64),
        model: Some(model.into()),
        choices: vec![ResponseChoice {
            index: 0,
            message: ChatMessage {
                tool_calls,
                ..ChatMessage::new(Role::Assistant, Content::Text(content))
            },
            finish_reason: Some("stop".to_string()),
        }],
        // Compat responses use zeroes. The estimates belong only in forward metrics.
        usage: Some(Usage {
            prompt_tokens: 0,
            completion_tokens: 0,
            total_tokens: 0,
        }),
        system_fingerprint: None,
    }
}
