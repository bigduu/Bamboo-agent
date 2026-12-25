mod answer;
mod calls;
mod reasoning;

use crate::provider::{LLMError, Result};
use crate::providers::common::sse::sse_error_is_present;
use crate::types::LLMChunk;
use bamboo_domain::{
    ProviderFamily, ProviderProtocol, ProviderTranscriptAuthor, ProviderTranscriptGroup,
    ProviderTranscriptItem, ProviderTranscriptOrigin, ReasoningEffort,
};
use serde_json::Value;

#[derive(Clone, Copy)]
enum Wire {
    Json,
    #[cfg(feature = "litellm-wire-types")]
    LiteLlm,
}

fn item_id(event: &Value) -> Option<&str> {
    event["item_id"]
        .as_str()
        .or_else(|| event["item"]["id"].as_str())
        .filter(|id| !id.is_empty())
}

/// Converts Responses SSE events into chunks, including terminal-only output.
pub struct ResponsesSseParser {
    wire: Wire,
    answer: answer::Answer,
    calls: calls::Calls,
    reasoning: reasoning::Reasoning,
    provider_label: String,
    model: String,
    requested_reasoning_effort: Option<ReasoningEffort>,
    emitted_response_id: Option<String>,
    retain_protocol_events: bool,
    collect_output_limit: bool,
    terminal_seen: bool,
}

impl Default for ResponsesSseParser {
    fn default() -> Self {
        Self::new()
    }
}

impl ResponsesSseParser {
    pub fn new() -> Self {
        Self::new_with_context("Responses", "", None)
    }

    pub fn new_with_context(
        provider_label: &str,
        model: &str,
        requested_reasoning_effort: Option<ReasoningEffort>,
    ) -> Self {
        Self {
            wire: Wire::Json,
            answer: answer::Answer::default(),
            calls: calls::Calls::default(),
            reasoning: reasoning::Reasoning::default(),
            provider_label: provider_label.to_string(),
            model: model.to_string(),
            requested_reasoning_effort,
            emitted_response_id: None,
            retain_protocol_events: false,
            collect_output_limit: crate::provider::current_completion_diagnostics()
                .is_some_and(|diagnostics| diagnostics.is_agent_round()),
            terminal_seen: false,
        }
    }

    pub fn with_protocol_events(mut self, retain_protocol_events: bool) -> Self {
        self.retain_protocol_events = retain_protocol_events;
        self
    }

    #[cfg(feature = "litellm-wire-types")]
    pub(crate) fn with_litellm_wire_types(mut self) -> Self {
        self.wire = Wire::LiteLlm;
        self
    }

    fn decode_event(&self, event: &str, data: &str) -> Option<(String, Value)> {
        #[cfg(feature = "litellm-wire-types")]
        if matches!(self.wire, Wire::LiteLlm) {
            use bamboo_litellm_llms_types::formats::responses::streaming::ResponsesStreamEvent;
            if let Ok(typed) = serde_json::from_str::<ResponsesStreamEvent>(data) {
                let kind = typed.event_type.to_string();
                let mut payload = typed.data;
                payload.insert("type".into(), Value::String(kind.clone()));
                return Some((kind, Value::Object(payload)));
            }
        }
        // Some gateways omit the JSON type and supply only an SSE event name.
        let value: Value = serde_json::from_str(data).ok()?;
        let kind = value.get("type").and_then(Value::as_str).unwrap_or(event);
        Some((kind.to_owned(), value))
    }

    fn streaming_chunk(&mut self, kind: &str, event: &Value) -> Option<LLMChunk> {
        match kind {
            "response.output_text.delta" | "response.output_text.done" => {
                self.answer.part(event, event, kind.ends_with(".done"))
            }
            "response.content_part.added" | "response.content_part.done" => {
                let part = event.get("part").or_else(|| event.get("content_part"))?;
                if part["type"] != "output_text" {
                    return None;
                }
                self.answer.part(event, part, kind.ends_with(".done"))
            }
            "response.output_item.added" => {
                self.calls.added(event, self.wire);
                None
            }
            "response.function_call_arguments.delta" => {
                self.calls.delta(event);
                None
            }
            "response.output_item.done" => {
                let item = &event["item"];
                let id = item_id(event);
                let index = event["output_index"].as_i64();
                match item["type"].as_str() {
                    Some("reasoning") => self.reasoning.fallback(item, id),
                    Some("message") => self.answer.message(item, id, index),
                    Some("function_call") => self.calls.completed(item, id, index, self.wire),
                    _ => self.calls.finish(id?.to_owned(), index, None),
                }
            }
            _ => self.reasoning.event(kind, event),
        }
    }

    fn completed_output(&mut self, output: &[Value], chunks: &mut Vec<LLMChunk>) {
        chunks.extend(self.completed_provider_transcript_items(output));
        for (index, item) in output.iter().enumerate() {
            let Ok(index) = i64::try_from(index) else {
                continue;
            };
            let chunk = match item["type"].as_str() {
                Some("message") => self.answer.message(
                    item,
                    item["id"].as_str().filter(|id| !id.is_empty()),
                    Some(index),
                ),
                Some("function_call") => self.calls.completed(item, None, Some(index), self.wire),
                _ => None,
            };
            chunks.extend(chunk);
        }
    }

    fn completed_provider_transcript_items(&self, output: &[Value]) -> Vec<LLMChunk> {
        if !output.iter().any(|item| {
            matches!(
                item.get("type").and_then(Value::as_str),
                Some("tool_search_call" | "tool_search_output")
            )
        }) {
            return Vec::new();
        }

        let family = if self.provider_label.eq_ignore_ascii_case("copilot") {
            ProviderFamily::Copilot
        } else {
            ProviderFamily::OpenAi
        };
        let mut items = Vec::with_capacity(output.len());
        for payload in output {
            let author = match payload.get("type").and_then(Value::as_str) {
                Some("tool_search_output") => ProviderTranscriptAuthor::ToolResult,
                Some("message" | "reasoning" | "function_call" | "tool_search_call") => {
                    ProviderTranscriptAuthor::Model
                }
                _ => return Vec::new(),
            };
            let Ok(item) = ProviderTranscriptItem::try_from_payload(
                family,
                ProviderProtocol::OpenAiResponsesV1,
                ProviderTranscriptOrigin::Provider,
                author,
                payload.clone(),
            ) else {
                tracing::warn!(
                    target: super::LOG_TARGET,
                    "{} Responses discovery transcript failed closed during validation",
                    self.provider_label
                );
                return Vec::new();
            };
            items.push(item);
        }
        if ProviderTranscriptGroup::validate_items(&items).is_err() {
            tracing::warn!(
                target: super::LOG_TARGET,
                "{} Responses discovery transcript failed closed during atomic validation",
                self.provider_label
            );
            return Vec::new();
        }
        items
            .into_iter()
            .map(LLMChunk::ProviderTranscriptItem)
            .collect()
    }

    fn maybe_emit_response_id(&mut self, event_type: &str, value: &Value) -> Option<LLMChunk> {
        if !matches!(
            event_type,
            "response.created" | "response.in_progress" | "response.completed"
        ) {
            return None;
        }
        let response_id = value["response"]["id"]
            .as_str()
            .or_else(|| value["response_id"].as_str())?;
        if self.emitted_response_id.as_deref() == Some(response_id) {
            return None;
        }
        self.emitted_response_id = Some(response_id.to_string());
        Some(LLMChunk::ResponseId(response_id.to_string()))
    }

    fn terminal_error_message(event_type: &str, value: &Value) -> String {
        let response = value.get("response").unwrap_or(value);
        let error = response
            .get("error")
            .or_else(|| value.get("error"))
            .unwrap_or(response);
        let message = error
            .get("message")
            .and_then(Value::as_str)
            .or_else(|| error.as_str())
            .or_else(|| value.get("message").and_then(Value::as_str));
        let code = error
            .get("code")
            .and_then(Value::as_str)
            .or_else(|| response.get("status").and_then(Value::as_str));
        let incomplete_reason = response
            .get("incomplete_details")
            .or_else(|| value.get("incomplete_details"))
            .and_then(|details| details.get("reason"))
            .and_then(Value::as_str);

        let detail = message
            .or(incomplete_reason)
            .or(code)
            .unwrap_or("upstream returned no error details");
        format!("OpenAI Responses {event_type}: {detail}")
    }

    /// Parse one Responses SSE event into every logical downstream chunk it carries.
    ///
    /// Most events produce zero or one chunk. `response.completed` can carry a
    /// response ID, several output items, provider usage, and terminal completion
    /// in the same frame; returning a vector keeps all of them without deferring
    /// state to a later event that may never arrive.
    pub fn handle_event_multi(&mut self, event: &str, data: &str) -> Result<Vec<LLMChunk>> {
        self.handle_with_diagnostics(event, data, None)
    }

    pub(crate) fn handle_with_diagnostics(
        &mut self,
        event: &str,
        data: &str,
        diagnostics: Option<&crate::provider::CompletionDiagnostics>,
    ) -> Result<Vec<LLMChunk>> {
        let Some((event_type, v)) = self.decode_event(event, data) else {
            // Be lenient: some upstreams occasionally send non-JSON keepalives.
            return Ok(Vec::new());
        };

        if let Some(diagnostics) = diagnostics {
            diagnostics.observe_event(event, &v);
        }

        if self.terminal_seen {
            return Ok(Vec::new());
        }

        let response = v.get("response").unwrap_or(&v);
        let response_status = response.get("status").and_then(Value::as_str);
        let top_level_error = v.get("error").is_some_and(sse_error_is_present);
        let output_limited = self.collect_output_limit
            && !self.retain_protocol_events
            && !top_level_error
            && !response.get("error").is_some_and(sse_error_is_present)
            && matches!(
                (event_type.as_str(), response_status),
                ("response.incomplete", None | Some("incomplete"))
                    | ("response.completed", Some("incomplete"))
            )
            && response
                .pointer("/incomplete_details/reason")
                .and_then(Value::as_str)
                == Some("max_output_tokens");
        if !output_limited
            && (top_level_error
                || matches!(response_status, Some("failed" | "incomplete" | "cancelled"))
                || matches!(
                    event_type.as_str(),
                    "response.failed"
                        | "response.incomplete"
                        | "response.cancelled"
                        | "response.error"
                        | "error"
                ))
        {
            self.terminal_seen = true;
            let terminal_type = if event_type.is_empty() {
                "error"
            } else {
                event_type.as_str()
            };
            return Err(LLMError::Stream(Self::terminal_error_message(
                terminal_type,
                &v,
            )));
        }

        let mut chunks = Vec::new();
        if self.retain_protocol_events && event_type.starts_with("response.") {
            chunks.push(LLMChunk::ResponsesEvent {
                event_type: event_type.clone(),
                data: Box::new(v.clone()),
            });
        }
        let id_event = if output_limited {
            "response.completed"
        } else {
            event_type.as_str()
        };
        if let Some(chunk) = self.maybe_emit_response_id(id_event, &v) {
            chunks.push(chunk);
        }

        if output_limited || event_type == "response.completed" {
            self.terminal_seen = true;
            if let Some(output) = response
                .get("output")
                .or_else(|| v.get("output"))
                .and_then(Value::as_array)
            {
                self.completed_output(output, &mut chunks);
            }
            let usage = v
                .get("response")
                .and_then(|response| response.get("usage"))
                .or_else(|| v.get("usage"));
            self.reasoning.log_summary(
                &self.provider_label,
                &self.model,
                self.requested_reasoning_effort,
                usage,
            );
            if let Some(usage_chunk) =
                usage.and_then(crate::cache::provider_usage_from_openai_usage)
            {
                chunks.push(usage_chunk);
            }
            chunks.push(LLMChunk::Done);
            return Ok(chunks);
        }

        if let Some(chunk) = self.streaming_chunk(&event_type, &v) {
            chunks.push(chunk);
        }
        Ok(chunks)
    }

    /// Backward-compatible helper for callers that only accept one chunk per event.
    ///
    /// Responses provider streams use [`Self::handle_event_multi`]. Returning an
    /// explicit error here prevents a multi-output terminal frame from being
    /// silently truncated by legacy callers.
    pub fn handle_event(&mut self, event: &str, data: &str) -> Result<Option<LLMChunk>> {
        let mut chunks = self.handle_event_multi(event, data)?;
        match chunks.len() {
            0 => Ok(None),
            1 => Ok(chunks.pop()),
            count => Err(LLMError::Stream(format!(
                "Responses SSE event produced {count} chunks; use handle_event_multi"
            ))),
        }
    }
}
