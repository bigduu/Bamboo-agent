use bamboo_domain::Message;

#[test]
fn empty_messages_list() {
    let messages: Vec<Message> = vec![];
    let out = super::build_anthropic_request(&messages, &[], "claude-test", 64, false, None, None);

    assert!(out["system"].is_null());
    assert_eq!(out["messages"].as_array().unwrap().len(), 0);
}

#[test]
fn only_system_messages() {
    let messages = vec![Message::system("Be helpful")];
    let out = super::build_anthropic_request(&messages, &[], "claude-test", 64, false, None, None);

    let system = out["system"].as_array().expect("system should be blocks");
    assert_eq!(system[0]["text"], "Be helpful");
    assert_eq!(out["messages"].as_array().unwrap().len(), 0);
}

#[test]
fn multiple_system_messages_joined() {
    let messages = vec![
        Message::system("Be helpful"),
        Message::system("Be concise"),
        Message::system("Be safe"),
    ];
    let out = super::build_anthropic_request(&messages, &[], "claude-test", 64, false, None, None);

    let system = out["system"].as_array().expect("system should be blocks");
    assert_eq!(system[0]["text"], "Be helpful\n\nBe concise\n\nBe safe");
}

#[test]
fn assistant_message_with_both_content_and_tool_calls() {
    use bamboo_domain::{FunctionCall, ToolCall};

    let tool_call = ToolCall {
        id: "call_1".to_string(),
        tool_type: "function".to_string(),
        function: FunctionCall {
            name: "search".to_string(),
            arguments: r#"{"q":"test"}"#.to_string(),
        },
    };

    let messages = vec![Message::assistant(
        "Let me search for that.",
        Some(vec![tool_call]),
    )];
    let out = super::build_anthropic_request(&messages, &[], "claude-test", 64, false, None, None);

    assert_eq!(out["messages"][0]["role"], "assistant");
    assert_eq!(out["messages"][0]["content"].as_array().unwrap().len(), 2);
    assert_eq!(out["messages"][0]["content"][0]["type"], "text");
    assert_eq!(
        out["messages"][0]["content"][0]["text"],
        "Let me search for that."
    );
    assert_eq!(out["messages"][0]["content"][1]["type"], "tool_use");
}

#[test]
fn tool_call_with_invalid_json_arguments_falls_back_to_object() {
    use bamboo_domain::{FunctionCall, ToolCall};
    let tool_call = ToolCall {
        id: "call_1".to_string(),
        tool_type: "function".to_string(),
        function: FunctionCall {
            name: "search".to_string(),
            arguments: "not valid json".to_string(),
        },
    };

    let messages = vec![Message::assistant("", Some(vec![tool_call]))];
    let out = super::build_anthropic_request(&messages, &[], "claude-test", 64, false, None, None);

    // Invalid JSON must fall back to an OBJECT, not a bare string: Anthropic
    // requires `tool_use.input` to be an object and 400s a string input,
    // which would then poison every subsequent request in the session.
    let input = &out["messages"][0]["content"][0]["input"];
    assert!(input.is_object(), "input must be an object, got {input}");
    assert_eq!(input["_raw"], "not valid json");
}

#[test]
fn stream_parameter_set_correctly() {
    let messages = vec![Message::user("Hello")];

    let out_stream_true =
        super::build_anthropic_request(&messages, &[], "claude-test", 64, true, None, None);
    assert_eq!(out_stream_true["stream"], true);

    let out_stream_false =
        super::build_anthropic_request(&messages, &[], "claude-test", 64, false, None, None);
    assert_eq!(out_stream_false["stream"], false);
}

#[test]
fn max_tokens_included_in_request() {
    let messages = vec![Message::user("Hello")];
    let out =
        super::build_anthropic_request(&messages, &[], "claude-test", 2048, false, None, None);

    assert_eq!(out["max_tokens"], 2048);
}

/// Issue #520: by default (real Anthropic, `thinking_replay_always = false`)
/// a `thinking` block is NEVER replayed from history, even when the current
/// request has thinking enabled and the reasoning text is non-empty — bamboo
/// never captures the signature Anthropic requires on a replayed `thinking`
/// block, so sending one back unconditionally 400s. This is the direct
/// regression test for root cause 1's "pure-Anthropic multi-round" variant.
#[test]
fn assistant_reasoning_omitted_by_default_even_with_thinking_enabled() {
    let messages = vec![Message::assistant_with_reasoning(
        "Here is the answer.",
        None,
        Some("I thought about it.".to_string()),
    )];
    let out = super::build_anthropic_request_with_cache_blocks(
        &messages,
        &[],
        &[],
        "claude-test",
        2048,
        false,
        Some(bamboo_domain::ReasoningEffort::Medium),
        None,
        None,
        false, // thinking_replay_always = false: the real-Anthropic default
    );

    let content = out["messages"][0]["content"].as_array().unwrap();
    assert_eq!(
        content.len(),
        1,
        "no thinking block is replayed without a captured signature"
    );
    assert_eq!(content[0]["type"], "text");
    assert_eq!(content[0]["text"], "Here is the answer.");
}

/// Issue #520's named repro: history containing reasoning minted by a
/// DIFFERENT provider (e.g. a GPT Responses reasoning summary, persisted
/// into the same `Message.reasoning` field bamboo uses for every provider)
/// must never be replayed as an Anthropic `thinking` block after a
/// mid-session model switch to Claude — that block would carry text
/// Anthropic never signed, and real Anthropic 400s on it.
#[test]
fn foreign_reasoning_never_replayed_as_thinking_block_after_provider_switch() {
    let messages = vec![Message::assistant_with_reasoning(
        "Done reading the repo.",
        None,
        Some("GPT's own reasoning summary text.".to_string()),
    )];
    let out = super::build_anthropic_request_with_cache_blocks(
        &messages,
        &[],
        &[],
        "claude-fable-5",
        2048,
        false,
        Some(bamboo_domain::ReasoningEffort::Medium),
        None,
        None,
        false,
    );

    let content = out["messages"][0]["content"].as_array().unwrap();
    assert!(
        content
            .iter()
            .all(|b| b.get("type").and_then(|t| t.as_str()) != Some("thinking")),
        "foreign reasoning must never surface as a `thinking` block: {content:?}"
    );
}

/// Compat upstreams (e.g. GLM's anthropic-compat endpoint) require the
/// `thinking` block to be present unconditionally and don't validate its
/// signature — `thinking_replay_always = true` preserves that legacy
/// behavior for them.
#[test]
fn assistant_reasoning_included_as_thinking_block_in_compat_mode() {
    let messages = vec![Message::assistant_with_reasoning(
        "Here is the answer.",
        None,
        Some("I thought about it.".to_string()),
    )];
    let out = super::build_anthropic_request_with_cache_blocks(
        &messages,
        &[],
        &[],
        "claude-test",
        2048,
        false,
        Some(bamboo_domain::ReasoningEffort::Medium),
        None,
        None,
        true, // thinking_replay_always = true: compat mode
    );

    let content = out["messages"][0]["content"].as_array().unwrap();
    assert_eq!(content.len(), 2);
    // Thinking block must come first
    assert_eq!(content[0]["type"], "thinking");
    assert_eq!(content[0]["thinking"], "I thought about it.");
    // Followed by the text block
    assert_eq!(content[1]["type"], "text");
    assert_eq!(content[1]["text"], "Here is the answer.");
}

#[test]
fn assistant_reasoning_included_with_tool_calls_in_compat_mode() {
    use bamboo_domain::{FunctionCall, ToolCall};
    let tool_call = ToolCall {
        id: "call_1".to_string(),
        tool_type: "function".to_string(),
        function: FunctionCall {
            name: "search".to_string(),
            arguments: r#"{"q":"test"}"#.to_string(),
        },
    };
    let messages = vec![Message::assistant_with_reasoning(
        "",
        Some(vec![tool_call]),
        Some("Planning the search.".to_string()),
    )];
    let out = super::build_anthropic_request_with_cache_blocks(
        &messages,
        &[],
        &[],
        "claude-test",
        2048,
        false,
        Some(bamboo_domain::ReasoningEffort::Medium),
        None,
        None,
        true, // thinking_replay_always = true: compat mode
    );

    let content = out["messages"][0]["content"].as_array().unwrap();
    assert_eq!(content.len(), 2);
    // Thinking block first
    assert_eq!(content[0]["type"], "thinking");
    assert_eq!(content[0]["thinking"], "Planning the search.");
    // Tool use block second (no text because content is empty)
    assert_eq!(content[1]["type"], "tool_use");
}

/// Even in compat mode, a thinking block must never be sent when the
/// CURRENT request has thinking disabled — Anthropic (and Anthropic-style
/// upstreams) reject a thinking block in that case too (#520).
#[test]
fn assistant_reasoning_omitted_in_compat_mode_when_thinking_disabled() {
    let messages = vec![Message::assistant_with_reasoning(
        "Here is the answer.",
        None,
        Some("I thought about it.".to_string()),
    )];
    let out = super::build_anthropic_request_with_cache_blocks(
        &messages,
        &[],
        &[],
        "claude-test",
        64,
        false,
        None, // reasoning_effort = None -> thinking disabled for this request
        None,
        None,
        true, // thinking_replay_always = true
    );

    let content = out["messages"][0]["content"].as_array().unwrap();
    assert_eq!(
        content.len(),
        1,
        "thinking disabled for this request always wins over compat mode"
    );
    assert_eq!(content[0]["type"], "text");
}

#[test]
fn assistant_empty_reasoning_omits_thinking_block() {
    let messages = vec![Message::assistant_with_reasoning(
        "Hello",
        None,
        Some(String::new()),
    )];
    let out = super::build_anthropic_request(&messages, &[], "claude-test", 64, false, None, None);

    let content = out["messages"][0]["content"].as_array().unwrap();
    // Only text block, no thinking block for empty reasoning
    assert_eq!(content.len(), 1);
    assert_eq!(content[0]["type"], "text");
}

#[test]
fn model_included_in_request() {
    let messages = vec![Message::user("Hello")];
    let out = super::build_anthropic_request(
        &messages,
        &[],
        "claude-3-opus-20240229",
        64,
        false,
        None,
        None,
    );

    assert_eq!(out["model"], "claude-3-opus-20240229");
}

/// #520 follow-up: a turn whose thinking was captured WITH its
/// provider-minted signature is replayed as a fully signed `thinking`
/// block — this is what keeps pure-Claude extended-thinking tool loops
/// working under the signed-only default.
#[test]
fn signed_reasoning_replayed_as_signed_thinking_block() {
    let messages = vec![Message::assistant_with_reasoning(
        "Here is the answer.",
        None,
        Some("I thought about it.".to_string()),
    )
    .with_reasoning_signature(Some("sig_abc123".to_string()))];
    let out = super::build_anthropic_request_with_cache_blocks(
        &messages,
        &[],
        &[],
        "claude-fable-5",
        2048,
        false,
        Some(bamboo_domain::ReasoningEffort::Medium),
        None,
        None,
        false, // signed-only default: the signature makes it replayable
    );

    let content = out["messages"][0]["content"].as_array().unwrap();
    assert_eq!(content.len(), 2);
    assert_eq!(content[0]["type"], "thinking");
    assert_eq!(content[0]["thinking"], "I thought about it.");
    assert_eq!(content[0]["signature"], "sig_abc123");
    assert_eq!(content[1]["type"], "text");
}

/// A signed block must still never be sent when the CURRENT request has
/// thinking disabled — Anthropic rejects thinking blocks in that case.
#[test]
fn signed_reasoning_omitted_when_thinking_disabled() {
    let messages = vec![Message::assistant_with_reasoning(
        "Here is the answer.",
        None,
        Some("I thought about it.".to_string()),
    )
    .with_reasoning_signature(Some("sig_abc123".to_string()))];
    let out = super::build_anthropic_request_with_cache_blocks(
        &messages,
        &[],
        &[],
        "claude-fable-5",
        64,
        false,
        None, // thinking disabled for this request
        None,
        None,
        false,
    );

    let content = out["messages"][0]["content"].as_array().unwrap();
    assert_eq!(content.len(), 1);
    assert_eq!(content[0]["type"], "text");
}

fn tool_loop_messages(signature: Option<&str>) -> Vec<Message> {
    use bamboo_domain::{FunctionCall, ToolCall};
    vec![
        Message::user("run a tool"),
        Message::assistant_with_reasoning(
            "",
            Some(vec![ToolCall {
                id: "call_1".to_string(),
                tool_type: "function".to_string(),
                function: FunctionCall {
                    name: "search".to_string(),
                    arguments: r#"{"q":"test"}"#.to_string(),
                },
            }]),
            Some("Planning the search.".to_string()),
        )
        .with_reasoning_signature(signature.map(str::to_string)),
        Message::tool_result("call_1", r#"{"ok":true}"#),
    ]
}

/// Unsigned history does not alter the selected effort. Historical thinking
/// still requires its existing signature/provenance checks.
#[test]
fn unsigned_tool_history_preserves_selected_effort() {
    let out = super::build_anthropic_request_with_cache_blocks(
        &tool_loop_messages(None),
        &[],
        &[],
        "claude-fable-5",
        2048,
        false,
        Some(bamboo_domain::ReasoningEffort::Medium),
        None,
        None,
        false,
    );

    assert_eq!(out["output_config"]["effort"], "medium");
    assert_eq!(out["thinking"]["type"], "adaptive");
    // And no unsigned thinking block leaks into the turn either.
    let content = out["messages"][1]["content"].as_array().unwrap();
    assert!(content
        .iter()
        .all(|b| b.get("type").and_then(|t| t.as_str()) != Some("thinking")));
}

/// With the signature captured, the same tool loop keeps thinking enabled
/// and replays the signed block with the selected effort unchanged.
#[test]
fn thinking_kept_when_final_tool_turn_has_signed_thinking() {
    let out = super::build_anthropic_request_with_cache_blocks(
        &tool_loop_messages(Some("sig_tool_turn")),
        &[],
        &[],
        "claude-fable-5",
        2048,
        false,
        Some(bamboo_domain::ReasoningEffort::Medium),
        None,
        None,
        false,
    );

    assert_eq!(out["output_config"]["effort"], "medium");
    let content = out["messages"][1]["content"].as_array().unwrap();
    assert_eq!(content[0]["type"], "thinking");
    assert_eq!(content[0]["signature"], "sig_tool_turn");
    assert_eq!(content[1]["type"], "tool_use");
}

/// Compat upstreams (`thinking_replay_always`) replay the unsigned block,
/// with the selected effort unchanged.
#[test]
fn thinking_kept_in_compat_mode_even_without_signature() {
    let out = super::build_anthropic_request_with_cache_blocks(
        &tool_loop_messages(None),
        &[],
        &[],
        "glm-x",
        2048,
        false,
        Some(bamboo_domain::ReasoningEffort::Medium),
        None,
        None,
        true, // compat mode
    );

    assert_eq!(out["output_config"]["effort"], "medium");
    let content = out["messages"][1]["content"].as_array().unwrap();
    assert_eq!(content[0]["type"], "thinking");
    assert!(content[0].get("signature").is_none());
}

/// A final answer without tool use does not change the selected effort.
#[test]
fn thinking_kept_when_final_assistant_turn_has_no_tool_use() {
    let messages = vec![
        Message::user("hello"),
        Message::assistant_with_reasoning("Answer.", None, Some("Foreign reasoning.".to_string())),
        Message::user("follow-up question"),
    ];
    let out = super::build_anthropic_request_with_cache_blocks(
        &messages,
        &[],
        &[],
        "claude-fable-5",
        2048,
        false,
        Some(bamboo_domain::ReasoningEffort::Medium),
        None,
        None,
        false,
    );

    assert_eq!(out["output_config"]["effort"], "medium");
}
