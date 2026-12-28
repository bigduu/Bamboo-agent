use actix_web::HttpResponse;
use bamboo_llm::{
    api::models::{
        ChatCompletionResponse, ChatMessage, Content, FunctionCall, ResponseChoice, Role, ToolCall,
        Usage,
    },
    LLMChunk, LLMError, LLMStream,
};
use bamboo_metrics::types::ForwardStatus;
use futures::StreamExt;
use serde::Serialize;

use super::super::conversion::{convert_complete_response, convert_messages_response};
use super::super::errors::{anthropic_error_response, AnthropicError};
use super::{usage, Endpoint, Forward};
use crate::error::AppError;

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
async fn collect_message(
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

impl Forward {
    pub(super) async fn collect(
        self,
        endpoint: Endpoint,
        mut stream: LLMStream,
        model: String,
    ) -> Result<HttpResponse, AppError> {
        let (content, tool_calls) = match collect_message(&mut stream).await {
            Ok(message) => message,
            Err(error) => {
                let error = format!("Stream error: {error}");
                self.failed(error.clone());
                return Err(AppError::InternalError(anyhow::anyhow!(error)));
            }
        };
        let completion_tokens = usage::estimate_completion_tokens(&content);
        let message = ChatMessage {
            role: Role::Assistant,
            content: Content::Text(content),
            phase: None,
            tool_calls,
            tool_call_id: None,
        };
        let completion = ChatCompletionResponse {
            id: format!("chatcmpl-{}", uuid::Uuid::new_v4()),
            object: Some("chat.completion".to_string()),
            created: Some(chrono::Utc::now().timestamp() as u64),
            model: Some(model),
            choices: vec![ResponseChoice {
                index: 0,
                message,
                finish_reason: Some("stop".to_string()),
            }],
            // Compat responses use zeroes. The estimates belong only in forward metrics.
            usage: Some(Usage {
                prompt_tokens: 0,
                completion_tokens: 0,
                total_tokens: 0,
            }),
            system_fingerprint: None,
        };
        Ok(match endpoint {
            Endpoint::Complete => {
                let reply = convert_complete_response(completion, &self.response_model);
                self.respond(reply, completion_tokens)
            }
            Endpoint::Messages => {
                let reply = convert_messages_response(completion, &self.response_model);
                self.respond(reply, completion_tokens)
            }
        })
    }

    fn respond<T: Serialize>(
        self,
        response: Result<T, AnthropicError>,
        completion_tokens: u64,
    ) -> HttpResponse {
        match response {
            Err(error) => {
                self.failed(error.message.clone());
                anthropic_error_response(error)
            }
            Ok(reply) => {
                self.metrics.forward_completed(
                    self.forward_id,
                    chrono::Utc::now(),
                    Some(200),
                    ForwardStatus::Success,
                    Some(usage::build_estimated_usage(
                        self.estimated_prompt_tokens,
                        completion_tokens,
                    )),
                    None,
                );
                HttpResponse::Ok().json(reply)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_agent_core::tools::{FunctionCall as Function, ToolCall as Call};

    fn tool(id: &str) -> Call {
        Call {
            id: id.into(),
            tool_type: "function".into(),
            function: Function {
                name: "echo".into(),
                arguments: r#"{"n":1}"#.into(),
            },
        }
    }

    #[tokio::test]
    async fn buffered_calls_replace_the_previous_batch_in_arrival_order_until_done() {
        let mut stream: LLMStream = Box::pin(futures::stream::iter([
            Ok(LLMChunk::Token("before".into())),
            Ok(LLMChunk::ToolCalls(vec![tool("old")])),
            Ok(LLMChunk::ReasoningToken("hidden".into())),
            Ok(LLMChunk::ToolCallsIndexed(vec![
                (7, tool("second")),
                (2, tool("first")),
            ])),
            Ok(LLMChunk::Token(" after".into())),
            Ok(LLMChunk::Done),
            Err(LLMError::Stream("after completion".into())),
        ]));
        let (text, calls) = collect_message(&mut stream).await.unwrap();
        assert_eq!(text, "before after");
        let calls = calls.unwrap();
        assert_eq!(
            calls
                .iter()
                .map(|call| call.id.as_str())
                .collect::<Vec<_>>(),
            ["second", "first"]
        );
        assert_eq!(calls[0].function.arguments, r#"{"n":1}"#);
        assert!(matches!(stream.next().await, Some(Err(_))));
    }

    #[tokio::test]
    async fn empty_tool_batch_is_distinct_from_no_batch_and_errors_are_terminal() {
        let mut empty: LLMStream = Box::pin(futures::stream::empty());
        assert!(collect_message(&mut empty).await.unwrap().1.is_none());
        let mut stream: LLMStream = Box::pin(futures::stream::iter([
            Ok(LLMChunk::ToolCalls(vec![])),
            Ok(LLMChunk::Done),
            Ok(LLMChunk::Token("partial".into())),
            Err(LLMError::Stream("lost".into())),
        ]));
        assert!(collect_message(&mut stream)
            .await
            .unwrap()
            .1
            .unwrap()
            .is_empty());
        assert!(matches!(collect_message(&mut stream).await,Err(LLMError::Stream(e)) if e=="lost"));
    }
}
