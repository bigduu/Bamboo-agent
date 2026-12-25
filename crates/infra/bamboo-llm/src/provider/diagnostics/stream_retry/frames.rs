use super::{gateway_disconnect, Replay};
use crate::providers::common::request_overrides::{
    ENDPOINT_CHAT_COMPLETIONS, ENDPOINT_MESSAGES, ENDPOINT_RESPONSES,
    ENDPOINT_STREAM_GENERATE_CONTENT,
};
use crate::providers::common::sse::sse_error_is_present;
use serde_json::Value;

pub(super) fn observe(endpoint: Option<&str>, event: &str, frame: &Value) -> Replay {
    let block = match endpoint {
        Some(ENDPOINT_CHAT_COMPLETIONS) => chat_frame_block(frame),
        Some(ENDPOINT_RESPONSES) => responses_frame_block(event, frame),
        Some(ENDPOINT_STREAM_GENERATE_CONTENT) => gemini_frame_block(frame),
        Some(ENDPOINT_MESSAGES) => messages_frame_block(event, frame),
        _ => Some("protocol"),
    };
    if let Some(reason) = block {
        return Replay::Blocked(reason);
    }
    let responses = endpoint == Some(ENDPOINT_RESPONSES);
    let nested = &frame["response"];
    let (error, flat) = if responses && sse_error_is_present(&nested["error"]) {
        (&nested["error"], false)
    } else if sse_error_is_present(&frame["error"]) {
        (&frame["error"], false)
    } else if responses && matches!(event, "error" | "response.error" | "response.failed") {
        (frame, true)
    } else {
        return Replay::Private;
    };
    if !error.is_object() || (!flat && !transport_cause(&error["type"])) {
        return Replay::Blocked("error_type");
    }
    for node in [frame, nested, error] {
        if !node["param"].is_null() {
            return Replay::Blocked("error_param");
        }
        if !transport_cause(&node["code"]) {
            return Replay::Blocked("error_code");
        }
        if !transport_cause(&node["status_code"]) || !transport_cause(&node["http_status"]) {
            return Replay::Blocked("error_status");
        }
    }
    if !transport_cause(&error["status"]) || !transport_cause(&frame["status"]) {
        return Replay::Blocked("error_status");
    }
    if error["message"]
        .as_str()
        .is_some_and(|s| gateway_disconnect(s.trim()))
    {
        Replay::Disconnected
    } else {
        Replay::Blocked("not_disconnect")
    }
}

fn transport_cause(field: &Value) -> bool {
    field.is_null()
        || matches!(field.as_u64(), Some(500 | 502 | 503 | 504))
        || matches!(
            field.as_str(),
            Some(
                "" | "UNAVAILABLE"
                    | "INTERNAL"
                    | "DEADLINE_EXCEEDED"
                    | "server_error"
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
fn chat_frame_block(value: &Value) -> Option<&'static str> {
    let error = &value["error"];
    if !error.is_null() && value["type"] != "error" && !transport_cause(&value["type"]) {
        return Some("error_type");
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

fn responses_frame_block(event: &str, frame: &Value) -> Option<&'static str> {
    let response = &frame["response"];
    for envelope in [frame, response] {
        if envelope.get("output").is_some_and(|items| {
            !items
                .as_array()
                .is_some_and(|items| items.iter().all(|item| item["type"] == "reasoning"))
        }) || envelope.get("output_text").is_some_and(|text| text != "")
        {
            return Some("response_output");
        }
    }
    if sse_error_is_present(&response["error"]) && sse_error_is_present(&frame["error"]) {
        return Some("conflicting_error");
    }
    match event {
        "response.created" | "response.in_progress" | "response.queued"
            if !sse_error_is_present(&response["error"])
                && !sse_error_is_present(&frame["error"])
                && (response["status"].is_null()
                    || matches!(response["status"].as_str(), Some("in_progress" | "queued"))) =>
        {
            None
        }
        "response.failed" | "response.error" | "error"
            if response["status"].is_null() || response["status"] == "failed" =>
        {
            None
        }
        "response.output_item.added" | "response.output_item.done"
            if frame["item"]["type"] == "reasoning" =>
        {
            None
        }
        "response.reasoning_summary_part.added"
        | "response.reasoning_summary_part.done"
        | "response.reasoning_summary_text.delta"
        | "response.reasoning_summary_text.done"
        | "response.reasoning_text.delta"
        | "response.reasoning_text.done"
        | "response.reasoning.delta"
        | "response.reasoning.done" => None,
        _ => Some("response_event"),
    }
}

fn messages_frame_block(event: &str, frame: &Value) -> Option<&'static str> {
    match event {
        "message_start"
            if frame
                .pointer("/message/content")
                .is_none_or(|v| v.as_array().is_some_and(Vec::is_empty)) =>
        {
            None
        }
        "content_block_start" if frame["content_block"]["type"] == "thinking" => None,
        "content_block_delta" if frame["delta"]["type"] == "thinking_delta" => None,
        "content_block_stop" | "message_delta" | "error" | "ping" => None,
        _ => Some("message_event"),
    }
}

fn gemini_frame_block(frame: &Value) -> Option<&'static str> {
    if !frame["promptFeedback"].is_null() {
        return Some("prompt_feedback");
    }
    let candidates = frame.get("candidates")?;
    let Some(candidates) = candidates.as_array() else {
        return Some("invalid_candidates");
    };
    let candidate = candidates.first()?;
    if candidates.len() != 1 || candidate.get("index").is_some_and(|i| i != 0) {
        return Some("multiple_choices");
    }
    let only_thoughts = candidate
        .pointer("/content/parts")
        .and_then(Value::as_array)
        .is_some_and(|parts| {
            parts.iter().all(|part| {
                part["thought"] == true
                    && part["text"].is_string()
                    && part.as_object().is_some_and(|map| map.len() == 2)
            })
        });
    (!only_thoughts
        || candidate.get("groundingMetadata").is_some()
        || candidate.get("urlContextMetadata").is_some())
    .then_some("candidate_output")
}
