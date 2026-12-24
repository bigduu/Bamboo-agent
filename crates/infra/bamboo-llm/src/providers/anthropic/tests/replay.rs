use super::fixtures::*;
use bamboo_domain::{FunctionCall, Message, ToolCall};
use serde_json::{json, Value};

#[test]
fn invalid_native_group_preserves_the_complete_normalized_fallback() {
    let events = vec![
        (
            "content_block_start",
            json!({"index":0,"content_block":{"type":"thinking","thinking":"","signature":""}}),
        ),
        (
            "content_block_delta",
            json!({"index":0,"delta":{"type":"thinking_delta","thinking":"reason"}}),
        ),
        (
            "content_block_delta",
            json!({"index":0,"delta":{"type":"signature_delta","signature":"signed"}}),
        ),
        ("content_block_stop", json!({"index":0})),
        (
            "content_block_start",
            json!({"index":1,"content_block":{"type":"text","text":""}}),
        ),
        (
            "content_block_delta",
            json!({"index":1,"delta":{"type":"text_delta","text":"hello"}}),
        ),
        ("content_block_stop", json!({"index":1})),
        (
            "content_block_start",
            json!({"index":2,"content_block":{"type":"server_tool_use","id":"srv_1","name":"tool_search_tool_regex","input":{"pattern":"weather"}}}),
        ),
        ("content_block_stop", json!({"index":2})),
        (
            "content_block_start",
            json!({"index":3,"content_block":{"type":"tool_search_tool_result","tool_use_id":"srv_missing","content":{"type":"tool_search_tool_search_result","tool_references":[{"type":"tool_reference","tool_name":"get_weather"}]}}}),
        ),
        ("content_block_stop", json!({"index":3})),
        (
            "content_block_start",
            json!({"index":4,"content_block":{"type":"tool_use","id":"tool_1","name":"get_weather","input":{}}}),
        ),
        (
            "content_block_delta",
            json!({"index":4,"delta":{"type":"input_json_delta","partial_json":"{\"city\":\"Paris\"}"}}),
        ),
        ("content_block_stop", json!({"index":4})),
        ("message_stop", json!({"type":"message_stop"})),
    ];
    let native = parse_native_events(&events);
    assert!(native
        .iter()
        .all(|chunk| !matches!(chunk, super::LLMChunk::ProviderTranscriptItem(_))));

    let mut normalized_state = super::AnthropicStreamState::default();
    let normalized = events
        .iter()
        .filter_map(|(event, payload)| {
            super::parse_anthropic_sse_event(&mut normalized_state, event, &payload.to_string())
                .unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(format!("{native:?}"), format!("{normalized:?}"));
    let diagnostic = format!("{native:?}");
    assert!(diagnostic.contains("ReasoningToken(\"reason\")"));
    assert!(diagnostic.contains("Token(\"hello\")"));
    assert!(diagnostic.contains("ToolCalls"));
    assert!(diagnostic.contains("Done"));
}

#[test]
fn native_replay_is_assistant_only_and_supports_empty_assistant_anchors() {
    for anchored in [
        Message::user("normalized user"),
        Message::tool_result("tool_1", "normalized tool result"),
        Message::system("normalized system"),
    ] {
        let anchor = anchored.id.clone();
        let expected_role = anchored.role.clone();
        let mut session = bamboo_domain::Session::new("native-role-boundary", "claude");
        session.add_message(anchored.clone());
        activate_native_route(&mut session);
        session
            .append_provider_transcript_group(&anchor, None, discovery_items())
            .unwrap();
        let groups = replayable_native_groups(&session);
        let body = super::MessagesPrompt {
            native_groups: &groups,
            mode: super::CapabilityLoadingMode::Progressive,
            ..super::MessagesPrompt::new(&session.messages, &[])
        }
        .body("claude-sonnet-4-6", 4096, true, None);
        let serialized = body.to_string();
        assert!(!serialized.contains("server_tool_use"));
        assert!(!serialized.contains("tool_search_tool_result"));
        assert_eq!(session.messages[0].role, expected_role);
        assert!(serialized.contains(&anchored.content));
    }

    let mut session = bamboo_domain::Session::new("native-empty-assistant", "claude");
    session.add_message(Message::user("search"));
    let assistant = Message::assistant("", None);
    let anchor = assistant.id.clone();
    session.add_message(assistant);
    activate_native_route(&mut session);
    let items = discovery_items();
    let expected = items
        .iter()
        .map(|item| item.payload().clone())
        .collect::<Vec<_>>();
    session
        .append_provider_transcript_group(&anchor, None, items)
        .unwrap();
    let groups = replayable_native_groups(&session);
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
fn coalesced_empty_native_anchors_keep_source_order() {
    let search_items = |suffix: &str| {
        let server_id = format!("srv_{suffix}");
        vec![
            native_item(
                super::ProviderTranscriptAuthor::Model,
                json!({
                    "type":"server_tool_use","id":server_id.clone(),
                    "name":"tool_search_tool_regex","input":{"pattern":suffix}
                }),
            ),
            native_item(
                super::ProviderTranscriptAuthor::ToolResult,
                json!({
                    "type":"tool_search_tool_result","tool_use_id":server_id,
                    "content":{"type":"tool_search_tool_search_result","tool_references":[]}
                }),
            ),
        ]
    };

    for second_content in ["normalized second", ""] {
        let mut session = bamboo_domain::Session::new("native-coalesced-empty", "claude");
        session.add_message(Message::user("search"));
        let first = Message::assistant("", None);
        let first_anchor = first.id.clone();
        session.add_message(first);
        let second = Message::assistant(second_content, None);
        let second_anchor = second.id.clone();
        session.add_message(second);
        activate_native_route(&mut session);

        let first_items = search_items("first");
        let second_items = search_items("second");
        let expected = first_items
            .iter()
            .chain(&second_items)
            .map(|item| item.payload().clone())
            .collect::<Vec<_>>();
        session
            .append_provider_transcript_group(&first_anchor, None, first_items)
            .unwrap();
        session
            .append_provider_transcript_group(&second_anchor, None, second_items)
            .unwrap();
        let groups = replayable_native_groups(&session);
        let body = super::MessagesPrompt {
            native_groups: &groups,
            mode: super::CapabilityLoadingMode::Progressive,
            ..super::MessagesPrompt::new(&session.messages, &[])
        }
        .body("claude-sonnet-4-6", 4096, true, None);

        assert_eq!(body["messages"][1]["content"], json!(expected));
    }
}

#[test]
fn native_thinking_replay_preserves_effort_and_signature_fences() {
    let mut items = vec![native_item(
        super::ProviderTranscriptAuthor::Model,
        json!({"type":"thinking","thinking":"private","signature":"signed"}),
    )];
    items.extend(discovery_items());

    let mut session = bamboo_domain::Session::new("native-thinking", "claude");
    session.add_message(Message::user("search"));
    let assistant = Message::assistant(
        "normalized",
        Some(vec![ToolCall {
            id: "tool_1".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "get_weather".to_string(),
                arguments: "{}".to_string(),
            },
        }]),
    );
    let anchor = assistant.id.clone();
    session.add_message(assistant);
    session.add_message(Message::tool_result("tool_1", "sunny"));
    activate_native_route(&mut session);
    session
        .append_provider_transcript_group(&anchor, None, items)
        .unwrap();
    let groups = replayable_native_groups(&session);

    let tools = vec![tool_schema("get_weather")];
    let enabled = super::MessagesPrompt {
        native_groups: &groups,
        mode: super::CapabilityLoadingMode::Progressive,
        ..super::MessagesPrompt::new(&session.messages, &tools)
    }
    .body(
        "claude-sonnet-4-6",
        4096,
        true,
        Some(bamboo_domain::ReasoningEffort::Medium),
    );
    assert_eq!(enabled["output_config"]["effort"], "medium");
    assert_eq!(enabled["messages"][1]["content"][0]["type"], "thinking");
    assert_eq!(
        enabled["messages"][1]["content"][1]["type"],
        "server_tool_use"
    );

    let disabled = super::MessagesPrompt {
        native_groups: &groups,
        ..super::MessagesPrompt::new(&session.messages, &[])
    }
    .body("claude-sonnet-4-6", 4096, true, None);
    assert!(disabled.get("thinking").is_none());
    assert!(disabled["messages"][1]["content"]
        .as_array()
        .unwrap()
        .iter()
        .all(|block| !matches!(
            block.get("type").and_then(Value::as_str),
            Some("thinking" | "redacted_thinking" | "server_tool_use")
        )));
}

#[test]
fn interior_native_thinking_cannot_change_effort_or_bypass_replay_fences() {
    for prior_has_native_group in [false, true] {
        let mut items = vec![native_item(
            super::ProviderTranscriptAuthor::Model,
            json!({"type":"thinking","thinking":"private","signature":"signed"}),
        )];
        items.extend(discovery_items());

        let mut session = bamboo_domain::Session::new("native-interior-thinking", "claude");
        session.add_message(Message::user("search"));
        let prior = Message::assistant("", None);
        let prior_anchor = prior.id.clone();
        session.add_message(prior);
        let mut assistant = Message::assistant(
            "normalized",
            Some(vec![ToolCall {
                id: "tool_1".to_string(),
                tool_type: "function".to_string(),
                function: FunctionCall {
                    name: "get_weather".to_string(),
                    arguments: "{}".to_string(),
                },
            }]),
        );
        assistant.reasoning = Some("normalized private".to_string());
        assistant.reasoning_signature = Some("normalized signed".to_string());
        let anchor = assistant.id.clone();
        session.add_message(assistant);
        session.add_message(Message::tool_result("tool_1", "sunny"));
        activate_native_route(&mut session);
        if prior_has_native_group {
            session
                .append_provider_transcript_group(
                    &prior_anchor,
                    None,
                    vec![
                        native_item(
                            super::ProviderTranscriptAuthor::Model,
                            json!({"type":"server_tool_use","id":"srv_prior","name":"tool_search_tool_regex","input":{"pattern":"prior"}}),
                        ),
                        native_item(
                            super::ProviderTranscriptAuthor::ToolResult,
                            json!({"type":"tool_search_tool_result","tool_use_id":"srv_prior","content":{"type":"tool_search_tool_search_result","tool_references":[]}}),
                        ),
                    ],
                )
                .unwrap();
        }
        session
            .append_provider_transcript_group(&anchor, None, items)
            .unwrap();
        let groups = replayable_native_groups(&session);

        let body = super::MessagesPrompt {
            native_groups: &groups,
            ..super::MessagesPrompt::new(&session.messages, &[])
        }
        .body(
            "claude-sonnet-4-6",
            4096,
            true,
            Some(bamboo_domain::ReasoningEffort::Medium),
        );
        assert_eq!(body["output_config"]["effort"], "medium");
        assert_eq!(body["thinking"]["type"], "adaptive");
        let content = body["messages"][1]["content"].as_array().unwrap();
        assert!(content.iter().all(|block| !matches!(
            block.get("type").and_then(Value::as_str),
            Some("thinking" | "redacted_thinking")
        )));
        assert!(content
            .iter()
            .all(|block| block.get("id").and_then(Value::as_str) != Some("srv_1")));
        assert!(body.to_string().contains("normalized"));
    }
}

#[test]
fn native_replay_cannot_remove_normalized_signed_thinking() {
    let mut session = bamboo_domain::Session::new("native-preserve-thinking", "claude");
    session.add_message(Message::user("search"));
    let mut assistant = Message::assistant(
        "normalized",
        Some(vec![ToolCall {
            id: "tool_1".to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: "get_weather".to_string(),
                arguments: "{}".to_string(),
            },
        }]),
    );
    assistant.reasoning = Some("normalized private".to_string());
    assistant.reasoning_signature = Some("normalized signed".to_string());
    let anchor = assistant.id.clone();
    session.add_message(assistant);
    session.add_message(Message::tool_result("tool_1", "sunny"));
    activate_native_route(&mut session);
    session
        .append_provider_transcript_group(&anchor, None, discovery_items())
        .unwrap();
    let groups = replayable_native_groups(&session);

    let body = super::MessagesPrompt {
        native_groups: &groups,
        ..super::MessagesPrompt::new(&session.messages, &[])
    }
    .body(
        "claude-sonnet-4-6",
        4096,
        true,
        Some(bamboo_domain::ReasoningEffort::Medium),
    );

    assert_eq!(body["output_config"]["effort"], "medium");
    assert_eq!(body["messages"][1]["content"][0]["type"], "thinking");
    assert_eq!(
        body["messages"][1]["content"][0]["thinking"],
        "normalized private"
    );
    assert_eq!(
        body["messages"][1]["content"][0]["signature"],
        "normalized signed"
    );
    assert!(body["messages"][1]["content"]
        .as_array()
        .unwrap()
        .iter()
        .all(|block| block.get("type").and_then(Value::as_str) != Some("server_tool_use")));
}
