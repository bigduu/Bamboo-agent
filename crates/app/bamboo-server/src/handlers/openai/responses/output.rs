use super::usage::ResponsesUsageAccumulator;
use crate::handlers::llm_compat::usage::estimate_text_tokens;
use bamboo_agent_core::tools::{ToolCall, ToolCallAccumulator};
use bamboo_llm::types::LLMChunk;

use super::super::types::{
    ResponsesCreateResponse, ResponsesFunctionCallOutputItem, ResponsesMessageOutputItem,
    ResponsesOutputItem, ResponsesTextContent, ResponsesUsage,
};

/// Both transports build the same answer. Streaming additionally needs to
/// announce tool calls and forward each text delta as soon as it arrives.
#[derive(Default)]
pub(super) struct ResponseOutput {
    content: String,
    reasoning: String,
    calls: ToolCallAccumulator,
    pub(super) usage: ResponsesUsageAccumulator,
}

pub(super) enum Update {
    Native {
        event_type: String,
        data: Box<serde_json::Value>,
    },
    Id(String),
    Text(String),
    ToolCall,
    Done,
    None,
}

impl ResponseOutput {
    pub(super) fn push(&mut self, chunk: LLMChunk) -> Update {
        match chunk {
            LLMChunk::ResponsesEvent { event_type, data } => {
                return Update::Native { event_type, data }
            }
            LLMChunk::ResponseId(id) => return Update::Id(id),
            LLMChunk::Token(text) => {
                self.content.push_str(&text);
                return Update::Text(text);
            }
            // Native events preserve reasoning structure. Neutral reasoning
            // contributes only to the estimate, never to assistant text.
            LLMChunk::ReasoningToken(text) => self.reasoning.push_str(&text),
            LLMChunk::ToolCalls(calls) => {
                self.calls.extend(calls);
                return Update::ToolCall;
            }
            LLMChunk::ToolCallsIndexed(calls) => {
                self.calls.extend_indexed(calls);
                return Update::ToolCall;
            }
            LLMChunk::Done => return Update::Done,
            LLMChunk::ProviderUsageReplace(_) | LLMChunk::ProviderUsage { .. } => {
                self.usage.record(&chunk)
            }
            LLMChunk::TransportActivity
            | LLMChunk::ProviderTranscriptItem(_)
            | LLMChunk::CacheUsage { .. }
            | LLMChunk::UsageSummary { .. }
            | LLMChunk::ReasoningSignature(_) => {}
        }
        Update::None
    }

    pub(super) fn completion_tokens(&self) -> u64 {
        estimate_text_tokens(&self.content).saturating_add(estimate_text_tokens(&self.reasoning))
    }

    pub(super) fn into_items(self, message_id: &str) -> Vec<ResponsesOutputItem> {
        // Merge by index or call id first. Incomplete groups with no name
        // cannot be represented as function calls (#236, #525).
        let groups = self.calls.parts().len();
        let calls = self.calls.finalize();
        if calls.len() < groups {
            tracing::warn!(
                dropped = groups - calls.len(),
                "Dropping incomplete streamed tool call(s) whose name never arrived"
            );
        }
        build_output_items(message_id, self.content, calls)
    }
}

pub(super) fn build_output_items(
    message_id: &str,
    content: String,
    tool_calls: Vec<ToolCall>,
) -> Vec<ResponsesOutputItem> {
    let mut output: Vec<ResponsesOutputItem> = Vec::new();
    // A tool-only response must not grow a synthetic empty message item. Keep
    // one empty assistant message only for a truly empty no-tool completion so
    // legacy clients still receive a representable response.
    if !content.is_empty() || tool_calls.is_empty() {
        output.push(ResponsesOutputItem::Message(ResponsesMessageOutputItem {
            id: message_id.to_string(),
            item_type: "message".to_string(),
            role: "assistant".to_string(),
            content: vec![ResponsesTextContent::output_text(content)],
            status: Some("completed".to_string()),
        }));
    }

    for (idx, tool_call) in tool_calls.into_iter().enumerate() {
        output.push(ResponsesOutputItem::FunctionCall(
            ResponsesFunctionCallOutputItem {
                id: format!("fc_{}_{}", message_id, idx),
                item_type: "function_call".to_string(),
                call_id: tool_call.id,
                name: tool_call.function.name,
                arguments: tool_call.function.arguments,
                status: Some("completed".to_string()),
            },
        ));
    }

    output
}

pub(super) fn build_completed_response(
    response_id: String,
    created_at: u64,
    model: String,
    output: Vec<ResponsesOutputItem>,
    usage: Option<ResponsesUsage>,
) -> ResponsesCreateResponse {
    ResponsesCreateResponse {
        id: response_id,
        object: "response".to_string(),
        created_at,
        model,
        status: "completed".to_string(),
        output,
        usage,
    }
}
