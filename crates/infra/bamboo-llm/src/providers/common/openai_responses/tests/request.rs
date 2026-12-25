use super::super::{build_responses_body, select_responses_input_messages, ResponsesInputSource};
use crate::provider::ResponsesRequestOptions;
use bamboo_domain::{FunctionCall, Message, ReasoningEffort, Role, ToolCall};

#[test]
fn build_responses_body_includes_input_and_stream() {
    let body = build_responses_body("gpt-5.3-codex", &[], &[], Some(123), None, None, None, None);
    assert_eq!(body["model"], "gpt-5.3-codex");
    assert_eq!(body["stream"], true);
    assert_eq!(body["max_output_tokens"], 123);
    assert_eq!(body["store"], false);
    assert!(body.get("input").is_some());
}

#[test]
fn build_responses_body_applies_responses_options() {
    let body = build_responses_body(
        "gpt-5.4",
        &[],
        &[],
        None,
        Some(ReasoningEffort::High),
        Some(&ResponsesRequestOptions {
            instructions: Some("You are helpful".to_string()),
            input_messages: None,
            provider_transcript_groups: Vec::new(),
            reasoning_summary: Some("detailed".to_string()),
            include: Some(vec!["reasoning.encrypted_content".to_string()]),
            store: Some(true),
            previous_response_id: Some("resp_123".to_string()),
            truncation: Some("auto".to_string()),
            text_verbosity: Some("high".to_string()),
            prompt_cache_key: None,
            prompt_cache_options: None,
            raw_input_with_cache_breakpoints: None,
            retain_protocol_events: false,
            prefix_epoch: None,
            prefix_reset_reason: None,
        }),
        None,
        None,
    );
    assert_eq!(body["reasoning"]["effort"], "high");
    assert_eq!(body["reasoning"]["summary"], "detailed");
    assert_eq!(body["instructions"], "You are helpful");
    assert_eq!(
        body["include"],
        serde_json::json!(["reasoning.encrypted_content"])
    );
    assert_eq!(body["store"], true);
    assert_eq!(body["previous_response_id"], "resp_123");
    assert_eq!(body["truncation"], "auto");
    assert_eq!(body["text"]["verbosity"], "high");
}

#[test]
fn build_responses_body_sends_explicit_reasoning_effort_and_limit() {
    use bamboo_domain::ReasoningEffort;
    for (model, limit, effort, expected) in [
        ("gpt-5.6-sol", 32_000, ReasoningEffort::Max, "max"),
        ("gpt-5.6-sol", 32_000, ReasoningEffort::Disabled, "none"),
        ("gpt-4o", 16_384, ReasoningEffort::Max, "max"),
    ] {
        let body =
            build_responses_body(model, &[], &[], Some(limit), Some(effort), None, None, None);
        assert_eq!(body["reasoning"]["effort"], expected, "{model}");
        assert_eq!(body["max_output_tokens"], limit, "{model}");
    }
}

#[test]
fn build_responses_body_with_parallel_tool_calls() {
    let body = build_responses_body("gpt-5.4", &[], &[], None, None, None, Some(false), None);
    assert_eq!(body["parallel_tool_calls"], false);
}

#[test]
fn build_responses_body_deduplicates_matching_leading_system_message() {
    let messages = vec![
        Message::system("Stable instructions"),
        Message::user("Current task snapshot"),
    ];
    let body = build_responses_body(
        "gpt-5.4",
        &messages,
        &[],
        None,
        None,
        Some(&ResponsesRequestOptions {
            instructions: Some("Stable instructions".to_string()),
            ..Default::default()
        }),
        None,
        None,
    );

    assert_eq!(body["instructions"], "Stable instructions");
    let input = body["input"].as_array().expect("input array");
    assert_eq!(input.len(), 1);
    assert_eq!(input[0]["role"], "user");
    assert_eq!(input[0]["content"], "Current task snapshot");
}

#[test]
fn build_responses_body_prefers_explicit_input_messages_over_generic_messages() {
    let generic_messages = vec![
        Message::system("Stable instructions"),
        Message::user("Generic conversation"),
    ];
    let explicit_input_messages = vec![Message::user("Responses-specific input")];

    let body = build_responses_body(
        "gpt-5.4",
        &generic_messages,
        &[],
        None,
        None,
        Some(&ResponsesRequestOptions {
            instructions: Some("Stable instructions".to_string()),
            input_messages: Some(explicit_input_messages),
            ..Default::default()
        }),
        None,
        None,
    );

    assert_eq!(body["instructions"], "Stable instructions");
    let input = body["input"].as_array().expect("input array");
    assert_eq!(input.len(), 1);
    assert_eq!(input[0]["role"], "user");
    assert_eq!(input[0]["content"], "Responses-specific input");
}

#[test]
fn build_responses_body_continuation_keeps_explicit_input_messages_with_previous_response_id() {
    let generic_messages = vec![
        Message::system("Stable instructions"),
        Message::user("Generic conversation should not become responses input"),
    ];
    let explicit_input_messages = vec![
        Message::user("Dynamic context block"),
        Message::user("Latest continuation turn"),
    ];

    let body = build_responses_body(
        "gpt-5.4",
        &generic_messages,
        &[],
        None,
        None,
        Some(&ResponsesRequestOptions {
            instructions: Some("Stable instructions".to_string()),
            input_messages: Some(explicit_input_messages),
            previous_response_id: Some("resp_123".to_string()),
            ..Default::default()
        }),
        None,
        None,
    );

    assert_eq!(body["instructions"], "Stable instructions");
    assert_eq!(body["previous_response_id"], "resp_123");
    let input = body["input"].as_array().expect("input array");
    assert_eq!(input.len(), 2);
    assert_eq!(input[0]["role"], "user");
    assert_eq!(input[0]["content"], "Dynamic context block");
    assert_eq!(input[1]["role"], "user");
    assert_eq!(input[1]["content"], "Latest continuation turn");
    assert!(input.iter().all(|item| item["role"] != "system"));
}

#[test]
fn build_responses_body_continuation_preserves_tool_loop_items_from_explicit_input_messages() {
    let generic_messages = vec![
        Message::system("Stable instructions"),
        Message::user("Generic turn should not be used"),
    ];
    let explicit_input_messages = vec![
        Message::user("Dynamic context"),
        Message::assistant(
            "calling tool",
            Some(vec![ToolCall {
                id: "call_1".to_string(),
                tool_type: "function".to_string(),
                function: FunctionCall {
                    name: "search".to_string(),
                    arguments: r#"{"q":"zenith"}"#.to_string(),
                },
            }]),
        ),
        Message::tool_result("call_1", "tool output"),
        Message::user("Continue after tool"),
    ];

    let body = build_responses_body(
        "gpt-5.4",
        &generic_messages,
        &[],
        None,
        None,
        Some(&ResponsesRequestOptions {
            instructions: Some("Stable instructions".to_string()),
            input_messages: Some(explicit_input_messages),
            previous_response_id: Some("resp_tool".to_string()),
            ..Default::default()
        }),
        None,
        None,
    );

    assert_eq!(body["previous_response_id"], "resp_tool");
    let input = body["input"].as_array().expect("input array");
    assert_eq!(input.len(), 5);
    assert_eq!(input[0]["type"], "message");
    assert_eq!(input[0]["role"], "user");
    assert_eq!(input[1]["type"], "message");
    assert_eq!(input[1]["role"], "assistant");
    assert_eq!(input[2]["type"], "function_call");
    assert_eq!(input[2]["call_id"], "call_1");
    assert_eq!(input[3]["type"], "function_call_output");
    assert_eq!(input[3]["call_id"], "call_1");
    assert_eq!(input[4]["type"], "message");
    assert_eq!(input[4]["role"], "user");
    assert_eq!(input[4]["content"], "Continue after tool");
}

#[test]
fn select_responses_input_messages_only_uses_duplicate_system_fallback_for_generic_messages() {
    let generic_messages = vec![
        Message::system("Stable instructions"),
        Message::user("Generic conversation"),
    ];
    let explicit_input_messages = vec![
        Message::system("Stable instructions"),
        Message::user("Explicit responses input"),
    ];

    let generic_options = ResponsesRequestOptions {
        instructions: Some("Stable instructions".to_string()),
        ..Default::default()
    };
    let generic_selection =
        select_responses_input_messages(&generic_messages, Some(&generic_options));
    assert_eq!(generic_selection.source, ResponsesInputSource::Generic);
    assert!(generic_selection.fallback_removed_duplicate_system);
    assert_eq!(generic_selection.original_len, 2);
    assert_eq!(generic_selection.effective_len, 1);
    assert_eq!(
        generic_selection.input_messages[0].content,
        "Generic conversation"
    );

    let explicit_options = ResponsesRequestOptions {
        instructions: Some("Stable instructions".to_string()),
        input_messages: Some(explicit_input_messages),
        ..Default::default()
    };
    let explicit_selection =
        select_responses_input_messages(&generic_messages, Some(&explicit_options));
    assert_eq!(explicit_selection.source, ResponsesInputSource::Explicit);
    assert!(
        !explicit_selection.fallback_removed_duplicate_system,
        "explicit input_messages should be treated as already-curated Responses input"
    );
    assert_eq!(explicit_selection.original_len, 2);
    assert_eq!(explicit_selection.effective_len, 2);
    assert_eq!(explicit_selection.input_messages[0].role, Role::System);
}
