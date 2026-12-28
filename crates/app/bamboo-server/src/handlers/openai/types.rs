use bamboo_llm::api::models::Tool;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Serialize)]
pub(super) struct ListModelsResponse {
    pub(super) success: bool,
    pub(super) object: &'static str,
    pub(super) data: Vec<Model>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) bamboo_vision_model: Option<String>,
}

#[derive(Debug, Serialize)]
pub(super) struct Model {
    pub(super) id: String,
    pub(super) object: &'static str,
    pub(super) created: u64,
    pub(super) owned_by: String,
    pub(super) supported_endpoint_types: [&'static str; 1],
}

// ============================================================================
// OpenAI Responses API (v1/responses) - Minimal compatibility layer
// ============================================================================

/// Maximum caller-supplied Responses tool entries, including unsupported types.
/// Bounds conversion work/output reservation after body-limited JSON parsing.
pub(super) const MAX_RESPONSES_TOOLS: usize = 128;

/// OpenAI Responses API request (subset).
///
/// We intentionally accept a subset of the spec to support common SDK usage:
/// - `model`
/// - `input` (string or array of message-like objects)
/// - `instructions` (forwarded as top-level Responses API instructions)
/// - `previous_response_id` (passed via flattened parameters for stateful continuation)
/// - `tools` (up to 128 entries; Responses flat tools and legacy nested shape)
/// - `stream`
/// - `max_output_tokens` (mapped to provider max tokens)
#[derive(Debug, Deserialize, Clone, Default)]
pub struct ResponsesCreateRequest {
    pub(super) model: String,
    #[serde(default)]
    pub(super) input: serde_json::Value,
    #[serde(default)]
    pub(super) instructions: Option<String>,
    #[serde(default)]
    pub(super) tools: Option<Vec<ResponsesToolParam>>,
    #[serde(default)]
    pub(super) stream: Option<bool>,
    #[serde(default)]
    pub(super) max_output_tokens: Option<u32>,
    #[serde(flatten)]
    pub(super) parameters: HashMap<String, serde_json::Value>,
}

/// A Responses-API function tool declaration — FLAT, per the spec:
/// `{"type":"function","name":"…","description":"…","parameters":{…},"strict":false}`.
///
/// The nested `{type, function:{name,…}}` shape belongs to the Chat Completions
/// wire format; reusing that model here made every tools-bearing /responses
/// request fail with `missing field 'function'` (#525).
#[derive(Debug, Deserialize, Clone)]
pub(super) struct ResponsesFunctionToolParam {
    #[serde(rename = "type")]
    pub(super) tool_type: String,
    pub(super) name: String,
    #[serde(default)]
    pub(super) description: Option<String>,
    #[serde(default)]
    pub(super) parameters: serde_json::Value,
    /// Accepted and ignored — bamboo does not enforce strict schemas upstream.
    /// Kept as a real field (read in tests) to document the wire shape.
    #[serde(default)]
    #[allow(dead_code)]
    pub(super) strict: Option<bool>,
}

/// A `tools[]` entry on POST /responses.
///
/// Untagged, tried in order: the nested Chat-Completions shape FIRST (legacy
/// clients that already worked against this endpoint — and hybrid entries
/// carrying both a top-level `name` and a `function` object must keep their
/// real schema from `function.parameters`, which Flat would silently drop),
/// then the flat Responses shape (spec), then a raw catch-all so non-function
/// tool types (`web_search`, …) can be skipped instead of failing the whole
/// request. A pure flat entry has no `function` key, so it cleanly falls
/// through Nested. #525.
#[derive(Debug, Deserialize, Clone)]
#[serde(untagged)]
pub(super) enum ResponsesToolParam {
    Nested(Tool),
    Flat(ResponsesFunctionToolParam),
    Other(serde_json::Value),
}

#[derive(Debug, Serialize, Clone)]
pub(super) struct ResponsesUsage {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) input_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) input_tokens_details: Option<ResponsesInputTokensDetails>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) output_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) output_tokens_details: Option<ResponsesOutputTokensDetails>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) total_tokens: Option<u64>,
}

#[derive(Debug, Serialize, Clone)]
pub(super) struct ResponsesInputTokensDetails {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) cached_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) cache_write_tokens: Option<u64>,
}

#[derive(Debug, Serialize, Clone)]
pub(super) struct ResponsesOutputTokensDetails {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) reasoning_tokens: Option<u64>,
}

#[derive(Debug, Serialize, Clone)]
pub(super) struct ResponsesTextContent {
    #[serde(rename = "type")]
    pub(super) content_type: String, // "output_text"
    pub(super) text: String,
    /// Synthetic output has no citations, but the Responses `output_text`
    /// object still requires the annotations collection.
    pub(super) annotations: Vec<serde_json::Value>,
}

impl ResponsesTextContent {
    pub(super) fn output_text(text: String) -> Self {
        Self {
            content_type: "output_text".to_string(),
            text,
            annotations: Vec::new(),
        }
    }
}

#[derive(Debug, Serialize, Clone)]
pub(super) struct ResponsesMessageOutputItem {
    pub(super) id: String,
    #[serde(rename = "type")]
    pub(super) item_type: String, // "message"
    pub(super) role: String, // "assistant"
    pub(super) content: Vec<ResponsesTextContent>,
    /// "in_progress" while streaming, "completed" in final output (#525).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) status: Option<String>,
}

#[derive(Debug, Serialize, Clone)]
pub(super) struct ResponsesFunctionCallOutputItem {
    pub(super) id: String,
    #[serde(rename = "type")]
    pub(super) item_type: String, // "function_call"
    pub(super) call_id: String,
    pub(super) name: String,
    pub(super) arguments: String,
    /// "in_progress" while streaming, "completed" in final output. Clients
    /// (Codex) read the completed item off `response.output_item.done`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) status: Option<String>,
}

#[derive(Debug, Serialize, Clone)]
#[serde(untagged)]
pub(super) enum ResponsesOutputItem {
    Message(ResponsesMessageOutputItem),
    FunctionCall(ResponsesFunctionCallOutputItem),
}

#[derive(Debug, Serialize, Clone)]
pub(super) struct ResponsesCreateResponse {
    pub(super) id: String,
    pub(super) object: String, // "response"
    pub(super) created_at: u64,
    pub(super) model: String,
    pub(super) status: String, // "completed" | "in_progress"
    pub(super) output: Vec<ResponsesOutputItem>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) usage: Option<ResponsesUsage>,
}

#[derive(Debug, Serialize)]
pub(super) struct ResponsesStreamEvent<T> {
    #[serde(rename = "type")]
    pub(super) event_type: String,
    pub(super) sequence_number: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) response: Option<T>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) response_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) item_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) output_index: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) content_index: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) delta: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) logprobs: Option<Vec<serde_json::Value>>,
    /// Content part for `response.content_part.added` / `.done`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) part: Option<ResponsesTextContent>,
    /// Full text for `response.output_text.done`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) text: Option<String>,
    /// Full item object for `response.output_item.added` / `.done` (#525).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) item: Option<ResponsesOutputItem>,
    /// Complete arguments for `response.function_call_arguments.done` (#525).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) arguments: Option<String>,
    /// Function name for `response.function_call_arguments.done`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) name: Option<String>,
}

impl<T> ResponsesStreamEvent<T> {
    pub(super) fn lifecycle(event_type: &str, response: T) -> Self {
        Self {
            event_type: event_type.into(),
            response: Some(response),
            ..Self::default()
        }
    }
}

/// Manual impl (not derived) so it doesn't require `T: Default` — event
/// constructors set only the fields their event type carries. #525.
impl<T> Default for ResponsesStreamEvent<T> {
    fn default() -> Self {
        Self {
            event_type: String::new(),
            sequence_number: 0,
            response: None,
            response_id: None,
            item_id: None,
            output_index: None,
            content_index: None,
            delta: None,
            logprobs: None,
            part: None,
            text: None,
            item: None,
            arguments: None,
            name: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_list_models_response_serialization() {
        let response = ListModelsResponse {
            bamboo_vision_model: None,
            success: true,
            object: "list",
            data: vec![Model {
                id: "gpt-4".to_string(),
                object: "model",
                created: 1234567890,
                owned_by: "openai".to_string(),
                supported_endpoint_types: ["chat"],
            }],
        };

        assert_eq!(
            serde_json::to_value(response).unwrap(),
            json!({
                "success": true, "object": "list",
                "data": [{"id": "gpt-4", "object": "model", "created": 1234567890,
                          "owned_by": "openai", "supported_endpoint_types": ["chat"]}]
            })
        );
    }

    #[test]
    fn test_responses_create_request_minimal() {
        let json = r#"{"model":"gpt-4"}"#;
        let req: ResponsesCreateRequest = serde_json::from_str(json).unwrap();
        assert_eq!(req.model, "gpt-4");
        assert!(req.input.is_null());
        assert!(req.instructions.is_none());
        assert!(req.tools.is_none());
        assert!(req.stream.is_none());
        assert!(req.max_output_tokens.is_none());
    }

    #[test]
    fn test_responses_create_request_with_all_fields() {
        let json = r#"{
            "model":"gpt-4",
            "input":"Hello",
            "instructions":"Be helpful",
            "stream":true,
            "max_output_tokens":100
        }"#;
        let req: ResponsesCreateRequest = serde_json::from_str(json).unwrap();
        assert_eq!(req.model, "gpt-4");
        assert_eq!(req.input.as_str().unwrap(), "Hello");
        assert_eq!(req.instructions, Some("Be helpful".to_string()));
        assert_eq!(req.stream, Some(true));
        assert_eq!(req.max_output_tokens, Some(100));
    }

    #[test]
    fn test_responses_usage_serialization() {
        let usage = ResponsesUsage {
            input_tokens: Some(100),
            input_tokens_details: Some(ResponsesInputTokensDetails {
                cached_tokens: Some(25),
                cache_write_tokens: Some(64),
            }),
            output_tokens: Some(50),
            output_tokens_details: Some(ResponsesOutputTokensDetails {
                reasoning_tokens: Some(10),
            }),
            total_tokens: Some(150),
        };

        assert_eq!(
            serde_json::to_value(usage).unwrap(),
            json!({
                "input_tokens": 100, "input_tokens_details": {"cached_tokens": 25, "cache_write_tokens": 64},
                "output_tokens": 50, "output_tokens_details": {"reasoning_tokens": 10}, "total_tokens": 150
            })
        );
    }

    #[test]
    fn test_responses_usage_minimal() {
        let usage = ResponsesUsage {
            input_tokens: None,
            input_tokens_details: None,
            output_tokens: None,
            output_tokens_details: None,
            total_tokens: None,
        };

        assert_eq!(serde_json::to_value(usage).unwrap(), json!({}));
    }

    #[test]
    fn test_responses_create_response() {
        let response = ResponsesCreateResponse {
            id: "resp-123".to_string(),
            object: "response".to_string(),
            created_at: 1700000000,
            model: "gpt-4".to_string(),
            status: "completed".to_string(),
            output: vec![],
            usage: None,
        };

        let mut wire = json!({
            "id": "resp-123", "object": "response", "created_at": 1700000000,
            "model": "gpt-4", "status": "completed", "output": []
        });
        assert_eq!(serde_json::to_value(&response).unwrap(), wire);

        let response = ResponsesCreateResponse {
            output: vec![
                ResponsesOutputItem::Message(ResponsesMessageOutputItem {
                    id: "msg-123".into(),
                    item_type: "message".into(),
                    role: "assistant".into(),
                    content: vec![ResponsesTextContent {
                        content_type: "output_text".into(),
                        text: "Hello world".into(),
                        annotations: vec![],
                    }],
                    status: None,
                }),
                ResponsesOutputItem::FunctionCall(ResponsesFunctionCallOutputItem {
                    id: "fc-456".into(),
                    item_type: "function_call".into(),
                    call_id: "call-789".into(),
                    name: "get_weather".into(),
                    arguments: r#"{"location":"NYC"}"#.into(),
                    status: None,
                }),
            ],
            usage: Some(ResponsesUsage {
                input_tokens: Some(100),
                output_tokens: Some(50),
                total_tokens: Some(150),
                input_tokens_details: None,
                output_tokens_details: None,
            }),
            ..response
        };
        wire["output"] = json!([
            {"id": "msg-123", "type": "message", "role": "assistant",
             "content": [{"type": "output_text", "text": "Hello world", "annotations": []}]},
            {"id": "fc-456", "type": "function_call", "call_id": "call-789",
             "name": "get_weather", "arguments": r#"{"location":"NYC"}"#}
        ]);
        wire["usage"] = json!({"input_tokens": 100, "output_tokens": 50, "total_tokens": 150});
        assert_eq!(serde_json::to_value(response).unwrap(), wire);
    }

    #[test]
    fn test_responses_stream_event_minimal() {
        let event: ResponsesStreamEvent<String> = ResponsesStreamEvent {
            event_type: "response.created".to_string(),
            ..Default::default()
        };

        let json = serde_json::to_string(&event).unwrap();
        assert!(json.contains("\"type\":\"response.created\""));
    }

    #[test]
    fn test_responses_stream_event_with_delta() {
        let event: ResponsesStreamEvent<String> = ResponsesStreamEvent {
            event_type: "response.output_item.text.delta".to_string(),
            response_id: Some("resp-123".to_string()),
            item_id: Some("item-456".to_string()),
            output_index: Some(0),
            content_index: Some(0),
            delta: Some("Hello".to_string()),
            ..Default::default()
        };

        let json = serde_json::to_string(&event).unwrap();
        assert!(json.contains("\"delta\":\"Hello\""));
        assert!(json.contains("\"response_id\":\"resp-123\""));
    }

    #[test]
    fn test_responses_create_request_with_extra_parameters() {
        let json =
            r#"{"model":"gpt-4","temperature":0.7,"top_p":0.9,"previous_response_id":"resp_123"}"#;
        let req: ResponsesCreateRequest = serde_json::from_str(json).unwrap();
        assert_eq!(req.model, "gpt-4");
        assert_eq!(
            req.parameters.get("temperature").unwrap(),
            &serde_json::json!(0.7)
        );
        assert_eq!(
            req.parameters.get("top_p").unwrap(),
            &serde_json::json!(0.9)
        );
        assert_eq!(
            req.parameters.get("previous_response_id").unwrap(),
            &serde_json::json!("resp_123")
        );
    }

    // #525: the Responses API sends function tools FLAT (name/parameters at the
    // top level, `strict` present). This exact shape used to 400 with
    // "missing field `function`" because the field reused the nested
    // Chat-Completions Tool model.
    #[test]
    fn test_responses_create_request_with_flat_tools() {
        let json = r#"{
            "model":"gpt-5",
            "input":"hi",
            "tools":[{
                "type":"function",
                "name":"get_weather",
                "description":"Get weather",
                "strict":false,
                "parameters":{"type":"object","properties":{"location":{"type":"string"}}}
            }]
        }"#;
        let req: ResponsesCreateRequest = serde_json::from_str(json).unwrap();
        let tools = req.tools.expect("tools parsed");
        assert_eq!(tools.len(), 1);
        match &tools[0] {
            ResponsesToolParam::Flat(flat) => {
                assert_eq!(flat.tool_type, "function");
                assert_eq!(flat.name, "get_weather");
                assert_eq!(flat.description.as_deref(), Some("Get weather"));
                assert_eq!(flat.strict, Some(false));
                assert!(flat.parameters.get("properties").is_some());
            }
            other => panic!("expected flat tool param, got {other:?}"),
        }
    }

    // Legacy clients that already sent the nested Chat-Completions shape to
    // this endpoint must keep working.
    #[test]
    fn test_responses_create_request_with_nested_tools_still_parses() {
        let json = r#"{
            "model":"gpt-5",
            "tools":[{
                "type":"function",
                "function":{"name":"get_weather","parameters":{"type":"object"}}
            }]
        }"#;
        let req: ResponsesCreateRequest = serde_json::from_str(json).unwrap();
        let tools = req.tools.expect("tools parsed");
        match &tools[0] {
            ResponsesToolParam::Nested(tool) => {
                assert_eq!(tool.function.name, "get_weather");
            }
            other => panic!("expected nested tool param, got {other:?}"),
        }
    }

    // Non-function tool types (web_search, …) must not fail the request; they
    // land in the catch-all and are skipped at conversion time.
    #[test]
    fn test_responses_create_request_tolerates_non_function_tools() {
        let json = r#"{"model":"gpt-5","tools":[{"type":"web_search"}]}"#;
        let req: ResponsesCreateRequest = serde_json::from_str(json).unwrap();
        let tools = req.tools.expect("tools parsed");
        assert!(matches!(&tools[0], ResponsesToolParam::Other(_)));
    }

    // A hybrid entry carrying BOTH a top-level `name` and a nested `function`
    // object must resolve as Nested — matching Flat would silently drop the
    // real schema living in function.parameters.
    #[test]
    fn test_responses_hybrid_tool_entry_prefers_nested_schema() {
        let json = r#"{
            "model":"gpt-5",
            "tools":[{
                "type":"function",
                "name":"search",
                "function":{"name":"search","parameters":{"type":"object","properties":{"q":{"type":"string"}}}}
            }]
        }"#;
        let req: ResponsesCreateRequest = serde_json::from_str(json).unwrap();
        let tools = req.tools.expect("tools parsed");
        match &tools[0] {
            ResponsesToolParam::Nested(tool) => {
                assert!(tool.function.parameters.get("properties").is_some());
            }
            other => panic!("hybrid entry must prefer nested, got {other:?}"),
        }
    }
}
