use crate::providers::common::tool_schema::sanitize_openai_function_parameters_schema;
use bamboo_domain::{
    CapabilityLoadingClass, CapabilityLoadingMode, ClassifiedToolSchema, ToolSchema,
};
use serde_json::{json, Value};
use std::collections::HashSet;

/// Who executes OpenAI's native Responses tool-search gateway.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResponsesToolSearchExecution {
    Client,
    Server,
}

impl ResponsesToolSearchExecution {
    pub fn from_config(value: &str) -> Option<Self> {
        if value.eq_ignore_ascii_case("client") {
            Some(Self::Client)
        } else if value.eq_ignore_ascii_case("server") {
            Some(Self::Server)
        } else {
            None
        }
    }
}

/// Convert internal tool schemas to a Responses API `tools` array JSON.
pub fn tools_to_responses_json(tools: &[ToolSchema]) -> Vec<Value> {
    tools
        .iter()
        .map(|tool| function_definition(tool, CapabilityLoadingClass::Core))
        .collect()
}

// Optional routing fields depend on omission. Without strict=false, upstreams
// may normalize unspecified strictness into required fields.
fn function_definition(tool: &ToolSchema, loading_class: CapabilityLoadingClass) -> Value {
    let mut value = json!({
        "type": tool.schema_type,
        "name": tool.function.name,
        "description": tool.function.description,
        "parameters": sanitize_openai_function_parameters_schema(&tool.function.parameters),
        "strict": false,
    });
    if loading_class == CapabilityLoadingClass::Deferred {
        value["defer_loading"] = Value::Bool(true);
    }
    value
}

/// Lower one discovered Bamboo function into the complete definition required
/// by a client-executed `tool_search_output` item.
pub fn loaded_tool_to_responses_json(tool: &ToolSchema) -> Value {
    function_definition(tool, CapabilityLoadingClass::Deferred)
}

fn responses_tool_search_json(execution: ResponsesToolSearchExecution) -> Value {
    match execution {
        ResponsesToolSearchExecution::Server => json!({
            "type": "tool_search",
            "execution": "server",
        }),
        ResponsesToolSearchExecution::Client => json!({
            "type": "tool_search",
            "execution": "client",
            "description": "Search the current eligible Deferred tools by name, description, and parameter metadata.",
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {
                        "type": "string",
                        "maxLength": bamboo_domain::MAX_DISCOVERY_QUERY_CHARS,
                        "description": "Short tool capability query, such as git status or browser testing."
                    },
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": bamboo_domain::MAX_DISCOVERY_RESULTS
                    }
                },
                "required": ["query"],
                "additionalProperties": false
            }
        }),
    }
}

/// Project Bamboo's classified catalog into OpenAI Responses progressive
/// loading. Hosted search receives the full eligible catalog with Deferred
/// functions marked; client search receives only Core functions. The search
/// gateway itself is always present and never deferred.
pub fn tools_to_progressive_responses_json(
    tools: &[ToolSchema],
    execution: ResponsesToolSearchExecution,
) -> Vec<Value> {
    let mut projected = tools
        .iter()
        .filter_map(|tool| {
            let classified = ClassifiedToolSchema::new(tool.clone())?;
            let loading_class = classified.loading_class();
            let visible = match execution {
                ResponsesToolSearchExecution::Client => {
                    loading_class == CapabilityLoadingClass::Core
                }
                ResponsesToolSearchExecution::Server => {
                    loading_class != CapabilityLoadingClass::HostOnly
                }
            };
            visible.then(|| function_definition(tool, loading_class))
        })
        .collect::<Vec<_>>();
    projected.push(responses_tool_search_json(execution));
    projected
}

/// Return the complete progressive Responses definitions inserted into the
/// model's initial prefix. Hosted deferred functions retain a separate visible
/// name/description descriptor, returned by
/// [`tools_to_progressive_responses_deferred_descriptors_json`].
pub fn tools_to_progressive_responses_footprint_json(
    tools: &[ToolSchema],
    execution: ResponsesToolSearchExecution,
) -> Vec<Value> {
    tools_to_progressive_responses_json(tools, execution)
        .into_iter()
        .filter(|tool| tool.get("defer_loading").and_then(Value::as_bool) != Some(true))
        .collect()
}

/// Return the descriptor-only surface retained for server-hosted deferred
/// functions. OpenAI keeps function names and descriptions visible while the
/// potentially large parameter schemas stay deferred. Client search receives
/// no deferred functions in the initial request and therefore has no matching
/// descriptor segment.
pub fn tools_to_progressive_responses_deferred_descriptors_json(
    tools: &[ToolSchema],
    execution: ResponsesToolSearchExecution,
) -> Vec<Value> {
    if execution == ResponsesToolSearchExecution::Client {
        return Vec::new();
    }
    tools_to_progressive_responses_json(tools, execution)
        .into_iter()
        .filter_map(|mut tool| {
            (tool.get("defer_loading").and_then(Value::as_bool) == Some(true)).then(|| {
                if let Some(object) = tool.as_object_mut() {
                    object.remove("parameters");
                }
                tool
            })
        })
        .collect()
}

/// A resumed search may reference functions removed from the current agent
/// catalog. Keep the protocol's call/output pairing while excluding those
/// definitions from replay, including a request constrained to named tools.
pub(crate) fn scope_agent_tool_search_history(
    body: &mut Value,
    eligible_tools: &[ToolSchema],
    mode: CapabilityLoadingMode,
) {
    let Some(input) = body.get_mut("input").and_then(Value::as_array_mut) else {
        return;
    };
    let allowed = eligible_tools
        .iter()
        .map(|tool| tool.function.name.as_str())
        .collect::<HashSet<_>>();
    input.retain_mut(|item| match item["type"].as_str() {
        Some("tool_search_call") => mode == CapabilityLoadingMode::Progressive,
        Some("tool_search_output" | "additional_tools") => {
            if mode != CapabilityLoadingMode::Progressive {
                return false;
            }
            if let Some(tools) = item.get_mut("tools").and_then(Value::as_array_mut) {
                tools.retain(|tool| {
                    tool["type"] == "function"
                        && tool["name"]
                            .as_str()
                            .is_some_and(|name| allowed.contains(name))
                });
            }
            item["type"] != "additional_tools"
                || item["tools"]
                    .as_array()
                    .is_some_and(|tools| !tools.is_empty())
        }
        _ => true,
    });
}
