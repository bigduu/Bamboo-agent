use super::{chat_retry, CompletionDiagnostics};
use serde_json::Value;

impl CompletionDiagnostics {
    pub(crate) fn observe_sse(&self, event: &str, data: &str) {
        if let Ok(value) = serde_json::from_str(data) {
            self.observe_event(event, &value);
        }
    }

    /// Observe a protocol event without retaining its payload.
    pub fn observe_event(&self, event: &str, value: &Value) {
        if self.allows_private_stream_retry() {
            if let Some(reason) = chat_retry::chat_frame_block(value) {
                self.state().chat_retry_block.get_or_insert(reason);
            }
        }
        let event = value.get("type").and_then(Value::as_str).unwrap_or(event);
        if self.observes_single_answer() {
            self.state().answer.observe(event, value);
        }
        // Responses can announce a tool before producing a normalized call
        // or transcript item. Its pending work takes priority over a cutoff
        // even if the next frame contains only reasoning.
        if matches!(
            event,
            "response.output_item.added" | "response.output_item.done"
        ) {
            if let Some(kind) = value
                .pointer("/item/type")
                .and_then(Value::as_str)
                .filter(|kind| kind.ends_with("_call"))
            {
                self.record_response_progress();
                if kind != "function_call"
                    && value.pointer("/item/execution").and_then(Value::as_str) != Some("client")
                {
                    self.record_provider_tool();
                }
            }
        }
        let reason = [
            "/choices/0/finish_reason",
            "/delta/stop_reason",
            "/candidates/0/finishReason",
            "/promptFeedback/blockReason",
            "/response/incomplete_details/reason",
            "/incomplete_details/reason",
        ]
        .into_iter()
        .find_map(|path| {
            value
                .pointer(path)
                .and_then(Value::as_str)
                .filter(|reason| !reason.is_empty())
        })
        .or_else(|| (event == "response.completed").then_some("completed"));
        if let Some(reason) = reason {
            let safe = FINISH_REASONS
                .iter()
                .copied()
                .find(|&known| known == reason)
                .unwrap_or("other");
            let mut state = self.state();
            state.finish_reason = Some(safe);
            if safe == "max_output_tokens" {
                let response = value.get("response").unwrap_or(value);
                let status = response.get("status").and_then(Value::as_str);
                // Terminal snapshots can include outputs with no preceding item event.
                state.responses_incomplete_with_client_items_only = matches!(
                    (event, status),
                    ("response.incomplete", None | Some("incomplete"))
                        | ("response.completed", Some("incomplete"))
                ) && response
                    .get("output")
                    .or_else(|| value.get("output"))
                    .is_none_or(|output| {
                        output.as_array().is_some_and(|items| {
                            items.iter().all(|item| {
                                matches!(
                                    item.get("type").and_then(Value::as_str),
                                    Some("message" | "reasoning" | "function_call")
                                )
                            })
                        })
                    });
            }
        }
    }
}

const FINISH_REASONS: &[&str] = &[
    "stop",
    "length",
    "content_filter",
    "tool_calls",
    "function_call",
    "end_turn",
    "max_tokens",
    "stop_sequence",
    "tool_use",
    "pause_turn",
    "refusal",
    "model_context_window_exceeded",
    "STOP",
    "MAX_TOKENS",
    "SAFETY",
    "RECITATION",
    "LANGUAGE",
    "OTHER",
    "BLOCKLIST",
    "PROHIBITED_CONTENT",
    "SPII",
    "MALFORMED_FUNCTION_CALL",
    "IMAGE_SAFETY",
    "UNEXPECTED_TOOL_CALL",
    "max_output_tokens",
    "completed",
];
