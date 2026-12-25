use super::super::{
    build_responses_body_with_capability_loading, loaded_tool_to_responses_json,
    scope_agent_tool_search_history, tools_to_progressive_responses_deferred_descriptors_json,
    tools_to_progressive_responses_footprint_json, tools_to_progressive_responses_json,
    tools_to_responses_json, ResponsesToolSearchExecution,
};
use bamboo_domain::{CapabilityLoadingMode, FunctionSchema, Message, ToolSchema};
use serde_json::json;

#[test]
fn replay_preserves_native_pairs_and_filters_search_results_by_exact_identity() {
    let mut body = json!({"input":[
        {"type":"tool_search_call","call_id":"search","execution":"server"},
        {"type":"tool_search_output","call_id":"search","execution":"server","tools":[
            {"type":"function","name":"Glob"},
            {"type":"function","name":"browser"},
            {"type":"function","name":"vendor::Glob"}
        ]},
        {"type":"additional_tools","tools":[{"type":"function","name":"browser"}]},
        {"type":"message","role":"assistant"}
    ]});
    let eligible = vec![ToolSchema {
        schema_type: "function".into(),
        function: bamboo_domain::FunctionSchema {
            name: "Glob".into(),
            description: "Find paths".into(),
            parameters: json!({"type":"object"}),
        },
    }];
    scope_agent_tool_search_history(&mut body, &eligible, CapabilityLoadingMode::Progressive);
    let retained = body["input"].as_array().unwrap();
    assert_eq!(retained.len(), 3);
    assert_eq!(retained[0]["call_id"], retained[1]["call_id"]);
    assert_eq!(
        retained[1]["tools"],
        json!([{"type":"function","name":"Glob"}])
    );
    scope_agent_tool_search_history(
        &mut body,
        &eligible,
        CapabilityLoadingMode::LegacyFullCatalog,
    );
    assert_eq!(
        body["input"],
        json!([{"type":"message","role":"assistant"}])
    );
}
#[test]
fn tools_to_responses_json_flattens_function_schema() {
    let tools = vec![ToolSchema {
        schema_type: "function".to_string(),
        function: FunctionSchema {
            name: "search".to_string(),
            description: "Search things".to_string(),
            parameters: json!({
                "type": "object",
                "properties": { "q": { "type": "string" } },
                "required": ["q"]
            }),
        },
    }];

    let out = tools_to_responses_json(&tools);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0]["type"], "function");
    assert_eq!(out[0]["name"], "search");
    assert_eq!(out[0]["description"], "Search things");
    assert!(out[0].get("function").is_none());
    assert!(out[0].get("parameters").is_some());
    assert_eq!(out[0]["strict"], false);
}

#[test]
fn ordinary_responses_tools_preserve_optional_delegation_fields() {
    let tools = vec![ToolSchema {
        schema_type: "function".to_string(),
        function: FunctionSchema {
            name: "SubAgent".to_string(),
            description: "Delegate a task; omit unused routing fields".to_string(),
            parameters: json!({
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "intent": {"type": "string", "enum": ["chat", "inspect", "control", "ask_parent"]},
                    "target": {"type": "string"},
                    "role": {"type": "string"},
                    "message": {"type": "string"},
                    "reply_to": {"type": "string"}
                }
            }),
        },
    }];
    let out = tools_to_responses_json(&tools);
    assert_eq!(out[0]["strict"], false);
    assert!(out[0]["parameters"].get("required").is_none());
    assert_eq!(
        out[0]["parameters"]["properties"]
            .as_object()
            .unwrap()
            .len(),
        5
    );
    assert_eq!(out[0]["parameters"]["additionalProperties"], false);
}

fn loading_schema(name: &str) -> ToolSchema {
    ToolSchema {
        schema_type: "function".to_string(),
        function: FunctionSchema {
            name: name.to_string(),
            description: format!("Use {name}"),
            parameters: json!({
                "type": "object",
                "properties": {"value": {"type": "string"}}
            }),
        },
    }
}

#[test]
fn codex_client_search_schema_is_tools_only_with_bounded_query_and_limit() {
    let search = tools_to_progressive_responses_json(&[], ResponsesToolSearchExecution::Client)
        .pop()
        .unwrap();
    assert_eq!(search["execution"], "client");
    assert!(search["parameters"]["properties"].get("kinds").is_none());
    assert_eq!(
        search["parameters"]["properties"]["query"]["maxLength"],
        bamboo_domain::MAX_DISCOVERY_QUERY_CHARS
    );
    assert_eq!(
        search["parameters"]["properties"]["limit"]["maximum"],
        bamboo_domain::MAX_DISCOVERY_RESULTS
    );
    assert_eq!(search["parameters"]["additionalProperties"], false);
}

#[test]
fn progressive_server_tools_keep_full_eligible_catalog_and_defer_non_core() {
    let tools = vec![
        loading_schema("Read"),
        loading_schema("Glob"),
        loading_schema("Workspace"),
    ];
    let out = tools_to_progressive_responses_json(&tools, ResponsesToolSearchExecution::Server);

    assert_eq!(out.len(), 3, "Read + Glob + non-deferred search");
    assert_eq!(out[0]["name"], "Read");
    assert!(out[0].get("defer_loading").is_none());
    assert_eq!(out[1]["name"], "Glob");
    assert_eq!(out[1]["description"], "Use Glob");
    assert!(out[1]["parameters"].is_object());
    assert_eq!(out[1]["strict"], false);
    assert_eq!(out[1]["defer_loading"], true);
    assert_eq!(out[2]["type"], "tool_search");
    assert_eq!(out[2]["execution"], "server");
    assert!(out[2].get("description").is_none());
    assert!(out[2].get("parameters").is_none());
    assert!(out[2].get("defer_loading").is_none());
    assert!(out.iter().all(|tool| tool["name"] != "Workspace"));

    let footprint =
        tools_to_progressive_responses_footprint_json(&tools, ResponsesToolSearchExecution::Server);
    assert_eq!(footprint.len(), 2, "Read + hosted search only");
    assert_eq!(footprint[0]["name"], "Read");
    assert_eq!(footprint[1]["type"], "tool_search");
    assert!(footprint.iter().all(|tool| tool["name"] != "Glob"));
}

#[test]
fn hosted_deferred_descriptor_counts_names_but_not_hidden_parameter_size() {
    let small = loading_schema("Glob");
    let mut huge = small.clone();
    huge.function.parameters = json!({
        "type":"object",
        "properties":{
            "payload":{
                "type":"string",
                "description":"x".repeat(32_000)
            }
        }
    });
    let small_descriptor = tools_to_progressive_responses_deferred_descriptors_json(
        std::slice::from_ref(&small),
        ResponsesToolSearchExecution::Server,
    );
    let huge_descriptor = tools_to_progressive_responses_deferred_descriptors_json(
        std::slice::from_ref(&huge),
        ResponsesToolSearchExecution::Server,
    );
    assert_eq!(small_descriptor, huge_descriptor);
    assert!(!serde_json::to_string(&huge_descriptor)
        .unwrap()
        .contains(&"x".repeat(128)));

    let named = loading_schema("much_longer_deferred_function_name");
    let named_descriptor = tools_to_progressive_responses_deferred_descriptors_json(
        &[named],
        ResponsesToolSearchExecution::Server,
    );
    assert!(
        serde_json::to_string(&named_descriptor).unwrap().len()
            > serde_json::to_string(&small_descriptor).unwrap().len()
    );
    assert!(tools_to_progressive_responses_deferred_descriptors_json(
        &[small],
        ResponsesToolSearchExecution::Client,
    )
    .is_empty());
}

#[test]
fn progressive_client_tools_are_sticky_core_plus_search_only() {
    let tools = vec![
        loading_schema("Read"),
        loading_schema("Glob"),
        loading_schema("Workspace"),
    ];
    let body = build_responses_body_with_capability_loading(
        "gpt-5.6",
        &[Message::user("find files")],
        &tools,
        None,
        None,
        None,
        None,
        None,
        CapabilityLoadingMode::Progressive,
        ResponsesToolSearchExecution::Client,
    );
    let projected = body["tools"].as_array().unwrap();

    assert_eq!(projected.len(), 2);
    assert_eq!(projected[0]["name"], "Read");
    assert_eq!(projected[1]["type"], "tool_search");
    assert_eq!(projected[1]["execution"], "client");
    assert!(projected[1]["description"].is_string());
    assert_eq!(projected[1]["parameters"]["required"], json!(["query"]));
    assert_eq!(
        projected[1]["parameters"]["properties"]["query"]["maxLength"],
        bamboo_domain::MAX_DISCOVERY_QUERY_CHARS
    );
    assert_eq!(
        projected[1]["parameters"]["properties"]["limit"]["maximum"],
        bamboo_domain::MAX_DISCOVERY_RESULTS
    );
    assert!(projected.iter().all(|tool| tool["name"] != "Glob"));
    assert!(projected.iter().all(|tool| tool["name"] != "Workspace"));
}

#[test]
fn sticky_fallback_lowers_supplied_core_plus_discovery_without_native_search_flags() {
    let tools = vec![
        loading_schema("Read"),
        bamboo_domain::discovery_control_fallback_schema(),
    ];
    let body = build_responses_body_with_capability_loading(
        "chat-model",
        &[Message::user("find files")],
        &tools,
        None,
        None,
        None,
        None,
        None,
        CapabilityLoadingMode::StickyFallback,
        ResponsesToolSearchExecution::Server,
    );
    let projected = body["tools"].as_array().unwrap();

    assert_eq!(projected.len(), 2);
    assert_eq!(projected[0]["name"], "Read");
    assert_eq!(projected[1]["name"], "discover_capabilities");
    assert!(projected.iter().all(|tool| tool["type"] == "function"));
    assert!(projected
        .iter()
        .all(|tool| tool.get("defer_loading").is_none()));
}

#[test]
fn discovered_client_function_definition_is_complete_and_remains_deferred() {
    let loaded = loaded_tool_to_responses_json(&loading_schema("Glob"));
    assert_eq!(loaded["type"], "function");
    assert_eq!(loaded["name"], "Glob");
    assert_eq!(loaded["strict"], false);
    assert_eq!(loaded["defer_loading"], true);
    assert!(loaded["parameters"].is_object());
}

#[test]
fn tools_to_responses_json_sanitizes_top_level_combinators() {
    let tools = vec![ToolSchema {
        schema_type: "function".to_string(),
        function: FunctionSchema {
            name: "edit".to_string(),
            description: "Edit file".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "file_path": { "type": "string" },
                    "patch": { "type": "string" }
                },
                "oneOf": [
                    { "required": ["patch"] },
                    { "required": ["old_string", "new_string"] }
                ]
            }),
        },
    }];

    let out = tools_to_responses_json(&tools);
    assert!(out[0]["parameters"]["oneOf"].is_null());
    assert_eq!(out[0]["parameters"]["type"], "object");
}
