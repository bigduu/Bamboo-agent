use super::{CompletionDiagnostics, Mode};
use serde_json::Value;

impl CompletionDiagnostics {
    /// Only unfinished Chat with no answer or provider-side action is
    /// eligible. This does not grant a physical resend.
    pub fn allows_private_stream_retry(&self) -> bool {
        self.private_stream_retry_block().is_none()
    }

    /// Payload-free first barrier observed by the protocol adapter.
    pub fn private_stream_retry_block(&self) -> Option<&'static str> {
        if !matches!(
            self.mode,
            Mode::AgentRound {
                private_retry: true,
                ..
            }
        ) {
            return Some("scope");
        }
        let state = self.state();
        if state.endpoint
            != Some(crate::providers::common::request_overrides::ENDPOINT_CHAT_COMPLETIONS)
            || state.changed_protocol
        {
            Some("protocol")
        } else if state.provider_tool_seen {
            Some("provider_tool")
        } else if state.finish_reason.is_some() {
            Some("terminal")
        } else {
            state.chat_retry_block
        }
    }
}
// These fields accompany several gateway envelopes. They never authorize
// a retry on their own. The stream consumer must independently identify
// an exact disconnect before any answer or tool dispatch.
fn transport_cause(field: &Value) -> bool {
    field.is_null()
        || matches!(field.as_u64(), Some(500 | 502 | 503 | 504))
        || matches!(
            field.as_str(),
            Some(
                "" | "server_error"
                    | "stream_error"
                    | "connection_error"
                    | "unexpected_eof"
                    | "connection_reset"
                    | "upstream_error"
                    | "api_error"
                    | "gateway_error"
                    | "bad_gateway"
                    | "500"
                    | "502"
                    | "503"
                    | "504"
            )
        )
}

// The request already restricts tools to client functions. Only accept
// their indexed Chat deltas, including argument fragments without a type.
fn client_function_delta(call: &Value) -> bool {
    call["index"].as_u64().is_some()
        && (call["type"].is_null() || call["type"] == "function")
        && call["function"].as_object().is_some_and(|function| {
            function.iter().all(|(key, value)| {
                matches!(key.as_str(), "name" | "arguments")
                    && (value.is_null() || value.is_string())
            })
        })
        && call.as_object().is_some_and(|fields| {
            fields
                .keys()
                .all(|key| matches!(key.as_str(), "index" | "id" | "type" | "function"))
        })
}

// Inspect the raw frame before normalization can discard a second
// choice, a legacy call, a typed rejection or provider-side progress.
// Persist only a constant reason, never gateway-supplied field values.
pub(super) fn chat_frame_block(value: &Value) -> Option<&'static str> {
    let error = &value["error"];
    if !error.is_null() {
        if !error.is_object()
            || !transport_cause(&error["type"])
            || !(value["type"] == "error" || transport_cause(&value["type"]))
        {
            return Some("error_type");
        }
        for (key, reason) in [
            ("code", "error_code"),
            ("status", "error_status"),
            ("status_code", "error_status"),
        ] {
            if !transport_cause(&error[key]) || !transport_cause(&value[key]) {
                return Some(reason);
            }
        }
        if !error["param"].is_null() {
            return Some("error_param");
        }
    }
    let Some(choices) = value.get("choices") else {
        return error.is_null().then_some("unknown_frame");
    };
    let Some(choices) = choices.as_array() else {
        return Some("invalid_choices");
    };
    let choice = choices.first()?;
    if choices.len() != 1 || (!choice["index"].is_null() && choice["index"] != 0) {
        return Some("multiple_choices");
    }
    if !choice["message"].is_null() || !choice["text"].is_null() {
        return Some("message");
    }
    let Some(delta) = choice["delta"].as_object() else {
        return Some("invalid_delta");
    };
    for (field, data) in delta {
        if data.is_null() {
            continue;
        }
        match field.as_str() {
            "role" if data == "assistant" || data == "" => {}
            "reasoning_content" | "reasoning" if data.is_string() => {}
            "content" if data == "" => {}
            "tool_calls"
                if data
                    .as_array()
                    .is_some_and(|calls| calls.iter().all(client_function_delta)) => {}
            "content" => return Some("answer"),
            "tool_calls" | "function_call" => return Some("tool_delta"),
            _ => return Some("unknown_delta"),
        }
    }
    None
}
