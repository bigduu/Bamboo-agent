use super::fixtures::*;
use crate::prompt_ir::PromptIR;
use crate::provider::{LLMProvider, ProviderVisibleToolSegmentKind};
use bamboo_domain::{FunctionCall, Message, ToolCall};
use serde_json::{json, Value};

#[tokio::test]
async fn progressive_footprint_keeps_initial_array_and_each_reference_occurrence_ordered() {
    let mut tools = vec![
        tool_schema("Read"),
        tool_schema("alpha_tool"),
        tool_schema("beta_tool"),
        tool_schema("Workspace"),
    ];
    tools[2].function.parameters = json!({
        "type": "object",
        "allOf": [{"properties": {"query": {"type": "string"}}, "required": ["query"]}]
    });
    let ir = anthropic_ir_with_reference_groups(&[
        ("search_1", &["beta_tool", "Read", "alpha_tool"]),
        ("search_2", &["beta_tool"]),
    ]);
    let footprint = super::AnthropicProvider::new("k")
        .provider_visible_tool_footprint(&ir, &tools, "claude-sonnet-4-6", None)
        .await
        .unwrap();

    assert_eq!(footprint.segments.len(), 6);
    assert_eq!(
        footprint.segments[0].kind,
        ProviderVisibleToolSegmentKind::InitialFullDefinition
    );
    let initial: Value = serde_json::from_str(&footprint.segments[0].serialized).unwrap();
    assert_eq!(initial.as_array().unwrap().len(), 2, "Read + search");
    assert_eq!(initial[0]["name"], "Read");
    assert_eq!(initial[1]["type"], super::ANTHROPIC_TOOL_SEARCH_TYPE);
    assert!(initial.as_array().unwrap().iter().all(|tool| {
        tool["name"] != "alpha_tool" && tool["name"] != "beta_tool" && tool["name"] != "Workspace"
    }));
    assert_eq!(
        footprint.segments[1].kind,
        ProviderVisibleToolSegmentKind::ProviderLateBound
    );
    assert!(footprint.segments[1].serialized.is_empty());

    let expanded = footprint.segments[2..]
        .iter()
        .map(|segment| {
            assert_eq!(
                segment.kind,
                ProviderVisibleToolSegmentKind::AnthropicToolReferenceExpansion
            );
            serde_json::from_str::<Value>(&segment.serialized).unwrap()["name"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        expanded,
        vec!["beta_tool", "Read", "alpha_tool", "beta_tool"]
    );
    let beta: Value = serde_json::from_str(&footprint.segments[2].serialized).unwrap();
    assert_eq!(
        beta["input_schema"],
        json!({
            "type": "object",
            "properties": {"query": {"type": "string"}},
            "required": ["query"]
        })
    );
}

#[tokio::test]
async fn progressive_footprint_rejects_a_reference_missing_from_the_frozen_catalog() {
    let ir = anthropic_ir_with_reference_groups(&[("search_missing", &["missing_tool"])]);
    let error = super::AnthropicProvider::new("k")
        .provider_visible_tool_footprint(&ir, &[tool_schema("Read")], "claude-sonnet-4-6", None)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("missing_tool"));
    assert!(error.to_string().contains("eligible catalog"));
}

#[tokio::test]
async fn unreferenced_deferred_tools_do_not_change_the_initial_footprint() {
    let provider = super::AnthropicProvider::new("k");
    let baseline_tools = vec![tool_schema("Read")];
    let baseline = provider
        .provider_visible_tool_footprint(
            &PromptIR::default(),
            &baseline_tools,
            "claude-sonnet-4-6",
            None,
        )
        .await
        .unwrap();

    let mut expanded_tools = baseline_tools.clone();
    expanded_tools.extend((0..100).map(|index| {
        let mut tool = tool_schema(&format!("deferred_tool_{index}"));
        tool.function.parameters = json!({
            "type": "object",
            "description": "hidden".repeat(1_000),
        });
        tool
    }));
    let expanded = provider
        .provider_visible_tool_footprint(
            &PromptIR::default(),
            &expanded_tools,
            "claude-sonnet-4-6",
            None,
        )
        .await
        .unwrap();

    assert_eq!(expanded.segments, baseline.segments);
    let baseline_transport =
        super::tools_to_anthropic_json(&baseline_tools, super::CapabilityLoadingMode::Progressive);
    let expanded_transport =
        super::tools_to_anthropic_json(&expanded_tools, super::CapabilityLoadingMode::Progressive);
    assert_eq!(expanded_transport.len(), baseline_transport.len() + 100);
    assert_eq!(
        expanded_transport
            .iter()
            .filter(|tool| tool["defer_loading"] == true)
            .count(),
        100
    );
}

#[tokio::test]
async fn legacy_footprint_matches_the_complete_anthropic_tools_lowering() {
    let tools = vec![tool_schema("Read"), tool_schema("Glob")];
    let footprint = super::AnthropicProvider::new("k")
        .provider_visible_tool_footprint(
            &PromptIR::default(),
            &tools,
            "claude-sonnet-4-6",
            Some("Read"),
        )
        .await
        .unwrap();

    assert_eq!(footprint.segments.len(), 1);
    assert_eq!(
        footprint.segments[0].kind,
        ProviderVisibleToolSegmentKind::InitialFullDefinition
    );
    assert_eq!(
        footprint.segments[0].serialized,
        serde_json::to_string(&super::tools_to_anthropic_json(
            &tools,
            super::CapabilityLoadingMode::LegacyFullCatalog,
        ))
        .unwrap()
    );
}

#[test]
fn discovery_blocks_are_reassembled_and_replayed_at_their_message_anchor() {
    let mut state = super::AnthropicStreamState::default();
    let events = [
        (
            "content_block_start",
            json!({"index":0,"content_block":{"type":"server_tool_use","id":"srv_1","name":"tool_search_tool_regex","input":{}}}),
        ),
        (
            "content_block_delta",
            json!({"index":0,"delta":{"type":"input_json_delta","partial_json":"{\"pattern\":\"weather\"}"}}),
        ),
        ("content_block_stop", json!({"index":0})),
        (
            "content_block_start",
            json!({"index":1,"content_block":{"type":"tool_search_tool_result","tool_use_id":"srv_1","content":{"type":"tool_search_tool_search_result","tool_references":[{"type":"tool_reference","tool_name":"get_weather"}]}}}),
        ),
        ("content_block_stop", json!({"index":1})),
        (
            "content_block_start",
            json!({"index":2,"content_block":{"type":"tool_use","id":"tool_1","name":"get_weather","input":{}}}),
        ),
        (
            "content_block_delta",
            json!({"index":2,"delta":{"type":"input_json_delta","partial_json":"{\"city\":\"Paris\"}"}}),
        ),
        ("content_block_stop", json!({"index":2})),
        ("message_stop", json!({"type":"message_stop"})),
    ];
    let mut items = Vec::new();
    for (event, payload) in events {
        items.extend(
            super::parse_anthropic_sse_event_multi(&mut state, event, &payload.to_string())
                .unwrap()
                .into_iter()
                .filter_map(|chunk| match chunk {
                    super::LLMChunk::ProviderTranscriptItem(item) => Some(item),
                    _ => None,
                }),
        );
    }
    assert_eq!(items.len(), 3);
    assert_eq!(items[0].payload()["input"]["pattern"], "weather");
    assert_eq!(items[2].payload()["input"]["city"], "Paris");

    let expected = items
        .iter()
        .map(|item| item.payload().clone())
        .collect::<Vec<_>>();
    let mut session = bamboo_domain::Session::new("native-anthropic", "claude");
    session.add_message(Message::user("weather"));
    let assistant = Message::assistant("normalized", None);
    let anchor = assistant.id.clone();
    session.add_message(assistant);
    session
        .activate_provider_transcript_route(
            super::ProviderFamily::Anthropic,
            super::ProviderProtocol::AnthropicMessages2023_06_01,
            TEST_PROVIDER_BOUNDARY,
        )
        .unwrap();
    session
        .append_provider_transcript_group(&anchor, None, items)
        .unwrap();
    let session: bamboo_domain::Session =
        serde_json::from_str(&serde_json::to_string(&session).unwrap()).unwrap();
    let groups = session
        .provider_transcript
        .replayable_groups(
            super::ProviderFamily::Anthropic,
            super::ProviderProtocol::AnthropicMessages2023_06_01,
            TEST_PROVIDER_BOUNDARY,
        )
        .into_iter()
        .cloned()
        .collect::<Vec<_>>();
    let tools = vec![tool_schema("get_weather")];
    let body = super::MessagesPrompt {
        native_groups: &groups,
        mode: super::CapabilityLoadingMode::Progressive,
        ..super::MessagesPrompt::new(&session.messages, &tools)
    }
    .body("claude-sonnet-4-6", 4096, true, None);
    assert_eq!(body["messages"][1]["content"], json!(expected));
}

#[test]
fn progressive_tools_keep_full_catalog_defer_only_non_core_and_cache_search() {
    let mut tools = [
        "exec_command",
        "Read",
        "Glob",
        "Exec_Command",
        "Workspace",
        "discover_capabilities",
        "Bash",
    ]
    .into_iter()
    .map(tool_schema)
    .collect::<Vec<_>>();
    tools[2].function.parameters = json!({
        "type": "object",
        "anyOf": [
            {"properties": {"pattern": {"type": "string"}}, "required": ["pattern"]},
            {"properties": {"prefix": {"type": "string"}}, "required": ["prefix"]}
        ]
    });
    let body = super::MessagesPrompt {
        mode: super::CapabilityLoadingMode::Progressive,
        ..super::MessagesPrompt::new(&[Message::user("inspect")], &tools)
    }
    .body("claude-sonnet-4-6", 4096, true, None);
    let rendered = body["tools"].as_array().unwrap();
    assert_eq!(
        rendered.len(),
        5,
        "HostOnly is replaced by one search entry"
    );
    assert_eq!(rendered[0]["name"], "exec_command");
    assert!(rendered.iter().all(|tool| tool["name"] != "Bash"));
    assert_eq!(rendered[1]["name"], "Read");
    assert_eq!(rendered[2]["name"], "Glob");
    assert_eq!(rendered[2]["defer_loading"], true);
    assert_eq!(
        rendered[2]["input_schema"],
        json!({
            "type": "object",
            "properties": {"pattern": {"type": "string"}, "prefix": {"type": "string"}}
        })
    );
    assert_eq!(rendered[3]["name"], "Exec_Command");
    assert_eq!(
        rendered[3]["defer_loading"], true,
        "a custom exact case variant must not inherit Core policy"
    );
    assert!(rendered[0].get("defer_loading").is_none());
    assert!(rendered[1].get("defer_loading").is_none());
    assert!(rendered[2].get("cache_control").is_none());
    assert!(rendered[3].get("cache_control").is_none());
    assert_eq!(rendered[4]["type"], super::ANTHROPIC_TOOL_SEARCH_TYPE);
    assert_eq!(rendered[4]["name"], super::ANTHROPIC_TOOL_SEARCH_NAME);
    assert!(rendered[4].get("defer_loading").is_none());
    assert_eq!(rendered[4]["cache_control"]["type"], "ephemeral");

    let legacy = super::build_anthropic_request(
        &[Message::user("inspect")],
        &tools,
        "claude-sonnet-4-6",
        4096,
        true,
        None,
        None,
    );
    assert_eq!(legacy["tools"].as_array().unwrap().len(), tools.len());
    assert_eq!(legacy["tools"][5]["name"], "discover_capabilities");
    assert_eq!(
        legacy["tools"][2]["input_schema"],
        rendered[2]["input_schema"]
    );
    assert!(legacy.to_string().find("defer_loading").is_none());
    assert!(legacy
        .to_string()
        .find(super::ANTHROPIC_TOOL_SEARCH_TYPE)
        .is_none());
}

#[test]
fn progressive_cache_can_be_disabled_without_changing_deferred_catalog() {
    let tools = vec![
        tool_schema("exec_command"),
        tool_schema("Bash"),
        tool_schema("Glob"),
    ];
    let plan = crate::cache::PromptCachePlan {
        cache_tools: false,
        ..Default::default()
    };
    let body = super::MessagesPrompt {
        mode: super::CapabilityLoadingMode::Progressive,
        cache: Some(&plan),
        ..super::MessagesPrompt::new(&[Message::user("inspect")], &tools)
    }
    .body("claude-sonnet-4-6", 4096, true, None);
    let rendered = body["tools"].as_array().unwrap();
    assert_eq!(rendered[0]["name"], "exec_command");
    assert!(rendered.iter().all(|tool| tool["name"] != "Bash"));
    assert_eq!(rendered[1]["defer_loading"], true);
    assert!(rendered
        .iter()
        .all(|tool| tool.get("cache_control").is_none()));
}

#[test]
fn custom_tool_reference_replays_at_tool_result_anchor_and_loads_exact_name() {
    let tools = vec![tool_schema("custom_search"), tool_schema("get_weather")];
    let mut session = bamboo_domain::Session::new("custom-search", "claude");
    session.add_message(Message::user("weather"));
    session.add_message(Message::assistant(
        "",
        Some(vec![ToolCall {
            id: "toolu_search".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "custom_search".to_string(),
                arguments: "{}".to_string(),
            },
        }]),
    ));
    let normalized_result = Message::tool_result("toolu_search", "normalized search result");
    let anchor = normalized_result.id.clone();
    session.add_message(normalized_result);
    activate_native_route(&mut session);
    let item = super::ProviderTranscriptItem::try_from_payload(
        super::ProviderFamily::Anthropic,
        super::ProviderProtocol::AnthropicMessages2023_06_01,
        super::ProviderTranscriptOrigin::HostToolSearch,
        super::ProviderTranscriptAuthor::ToolResult,
        json!({
            "type":"tool_result","tool_use_id":"toolu_search","is_error":false,
            "content":[{"type":"tool_reference","tool_name":"get_weather"}]
        }),
    )
    .unwrap();
    let expected = item.payload().clone();
    session
        .append_provider_transcript_group(&anchor, None, vec![item])
        .unwrap();
    let groups = replayable_native_groups(&session);

    assert_eq!(
        super::validated_anthropic_loaded_tool_names(groups.iter(), &tools),
        vec!["get_weather"]
    );
    let body = super::MessagesPrompt {
        native_groups: &groups,
        mode: super::CapabilityLoadingMode::Progressive,
        ..super::MessagesPrompt::new(&session.messages, &tools)
    }
    .body("claude-sonnet-4-6", 4096, true, None);
    assert_eq!(body["messages"][2]["content"], json!([expected]));
    assert!(!body.to_string().contains("normalized search result"));
}

#[test]
fn missing_custom_reference_is_not_loaded_or_replayed() {
    let tools = vec![tool_schema("custom_search")];
    let mut session = bamboo_domain::Session::new("missing-custom-search", "claude");
    session.add_message(Message::assistant(
        "",
        Some(vec![ToolCall {
            id: "toolu_search".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "custom_search".to_string(),
                arguments: "{}".to_string(),
            },
        }]),
    ));
    let normalized_result = Message::tool_result("toolu_search", "normalized missing result");
    let anchor = normalized_result.id.clone();
    session.add_message(normalized_result);
    activate_native_route(&mut session);
    let item = super::ProviderTranscriptItem::try_from_payload(
        super::ProviderFamily::Anthropic,
        super::ProviderProtocol::AnthropicMessages2023_06_01,
        super::ProviderTranscriptOrigin::HostToolSearch,
        super::ProviderTranscriptAuthor::ToolResult,
        json!({
            "type":"tool_result","tool_use_id":"toolu_search",
            "content":[{"type":"tool_reference","tool_name":"missing_tool"}]
        }),
    )
    .unwrap();
    session
        .append_provider_transcript_group(&anchor, None, vec![item])
        .unwrap();
    let groups = replayable_native_groups(&session);
    assert!(super::validated_anthropic_loaded_tool_names(groups.iter(), &tools).is_empty());

    for mode in [
        super::CapabilityLoadingMode::Progressive,
        super::CapabilityLoadingMode::LegacyFullCatalog,
    ] {
        let body = super::MessagesPrompt {
            native_groups: &groups,
            mode,
            ..super::MessagesPrompt::new(&session.messages, &tools)
        }
        .body("claude-sonnet-4-6", 4096, true, None);
        assert!(body.to_string().contains("normalized missing result"));
        assert!(!body.to_string().contains("missing_tool"));
    }
}

#[test]
fn native_replacements_run_back_to_front_across_coalesced_assistant_sources() {
    let item = |author, payload| {
        super::ProviderTranscriptItem::try_from_payload(
            super::ProviderFamily::Anthropic,
            super::ProviderProtocol::AnthropicMessages2023_06_01,
            super::ProviderTranscriptOrigin::Provider,
            author,
            payload,
        )
        .unwrap()
    };
    let first_items = vec![
        item(
            super::ProviderTranscriptAuthor::Model,
            json!({"type":"text","text":"first preamble"}),
        ),
        item(
            super::ProviderTranscriptAuthor::Model,
            json!({
                "type":"server_tool_use","id":"srv_1",
                "name":"tool_search_tool_regex","input":{"pattern":"first"}
            }),
        ),
        item(
            super::ProviderTranscriptAuthor::ToolResult,
            json!({
                "type":"tool_search_tool_result","tool_use_id":"srv_1",
                "content":{"type":"tool_search_tool_search_result","tool_references":[
                    {"type":"tool_reference","tool_name":"get_first"}
                ]}
            }),
        ),
        item(
            super::ProviderTranscriptAuthor::Model,
            json!({
                "type":"tool_use","id":"tool_1","name":"get_first","input":{}
            }),
        ),
    ];
    let second_items = vec![
        item(
            super::ProviderTranscriptAuthor::Model,
            json!({"type":"text","text":"second preamble"}),
        ),
        item(
            super::ProviderTranscriptAuthor::Model,
            json!({
                "type":"server_tool_use","id":"srv_2",
                "name":"tool_search_tool_regex","input":{"pattern":"second"}
            }),
        ),
        item(
            super::ProviderTranscriptAuthor::ToolResult,
            json!({
                "type":"tool_search_tool_result","tool_use_id":"srv_2",
                "content":{"type":"tool_search_tool_search_result","tool_references":[
                    {"type":"tool_reference","tool_name":"get_second"}
                ]}
            }),
        ),
        item(
            super::ProviderTranscriptAuthor::Model,
            json!({
                "type":"tool_use","id":"tool_2","name":"get_second","input":{}
            }),
        ),
    ];
    let expected = first_items
        .iter()
        .chain(second_items.iter())
        .map(|item| item.payload().clone())
        .collect::<Vec<_>>();

    let mut session = bamboo_domain::Session::new("native-coalesced", "claude");
    session.add_message(Message::user("search twice"));
    let first = Message::assistant("normalized first", None);
    let first_anchor = first.id.clone();
    session.add_message(first);
    let second = Message::assistant("normalized second", None);
    let second_anchor = second.id.clone();
    session.add_message(second);
    session
        .activate_provider_transcript_route(
            super::ProviderFamily::Anthropic,
            super::ProviderProtocol::AnthropicMessages2023_06_01,
            TEST_PROVIDER_BOUNDARY,
        )
        .unwrap();
    session
        .append_provider_transcript_group(&first_anchor, None, first_items)
        .unwrap();
    session
        .append_provider_transcript_group(&second_anchor, None, second_items)
        .unwrap();
    let groups = session
        .provider_transcript
        .replayable_groups(
            super::ProviderFamily::Anthropic,
            super::ProviderProtocol::AnthropicMessages2023_06_01,
            TEST_PROVIDER_BOUNDARY,
        )
        .into_iter()
        .cloned()
        .collect::<Vec<_>>();

    let tools = vec![tool_schema("get_first"), tool_schema("get_second")];
    let body = super::MessagesPrompt {
        native_groups: &groups,
        mode: super::CapabilityLoadingMode::Progressive,
        ..super::MessagesPrompt::new(&session.messages, &tools)
    }
    .body("claude-sonnet-4-6", 4096, true, None);
    assert_eq!(body["messages"][1]["content"], json!(expected));
}
