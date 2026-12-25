use bamboo_domain::{FunctionCall, FunctionSchema, Message, ReasoningEffort, ToolCall, ToolSchema};
use serde_json::json;

fn sample_tools() -> Vec<ToolSchema> {
    vec![ToolSchema {
        schema_type: "function".to_string(),
        function: FunctionSchema {
            name: "search".to_string(),
            description: "Search".to_string(),
            parameters: serde_json::json!({
                "type": "object",
                "properties": {
                    "q": {"type": "string"}
                },
                "required": ["q"]
            }),
        },
    }]
}

#[test]
fn last_tool_definition_has_cache_control() {
    let messages = vec![Message::user("Hi")];
    let tools = vec![
        ToolSchema {
            schema_type: "function".to_string(),
            function: FunctionSchema {
                name: "read".to_string(),
                description: "Read a file".to_string(),
                parameters: serde_json::json!({"type": "object", "properties": {}}),
            },
        },
        ToolSchema {
            schema_type: "function".to_string(),
            function: FunctionSchema {
                name: "write".to_string(),
                description: "Write a file".to_string(),
                parameters: serde_json::json!({"type": "object", "properties": {}}),
            },
        },
    ];

    let out =
        super::build_anthropic_request(&messages, &tools, "claude-test", 64, false, None, None);

    let tools_arr = out["tools"].as_array().unwrap();
    assert_eq!(tools_arr.len(), 2);
    // First tool has no cache_control.
    assert!(
        tools_arr[0].get("cache_control").is_none(),
        "first tool should not have cache_control"
    );
    // Last tool has cache_control.
    assert_eq!(tools_arr[1]["cache_control"]["type"], "ephemeral");
}

#[test]
fn plan_places_cache_breakpoint_on_message_by_id() {
    let flagged = Message::user("Old context here");
    let flagged_id = flagged.id.clone();
    let messages = vec![
        Message::user("Hi"),
        flagged,
        Message::assistant("Got it", None),
    ];
    let plan = crate::cache::PromptCachePlan {
        breakpoint_message_ids: vec![flagged_id],
        ..Default::default()
    };

    let out = super::build_anthropic_request_with_cache(
        &messages,
        &[],
        "claude-test",
        64,
        false,
        None,
        None,
        Some(&plan),
    );

    let msgs = out["messages"].as_array().unwrap();
    // "Hi" and the flagged "Old context here" are consecutive user turns, so
    // they coalesce into ONE user message (#101). The flagged id was folded in,
    // so its breakpoint lands on that merged message's LAST block (the flagged
    // content), not on a separate message.
    assert_eq!(msgs.len(), 2, "the two consecutive user turns coalesced");
    let merged_user = msgs[0]["content"].as_array().unwrap();
    assert!(
        merged_user[0].get("cache_control").is_none(),
        "the leading 'Hi' block is not the breakpoint"
    );
    assert_eq!(
        merged_user[1]["cache_control"]["type"], "ephemeral",
        "the breakpoint lands on the flagged content (the last block)"
    );
    assert!(msgs[1]["content"].as_array().unwrap()[0]
        .get("cache_control")
        .is_none());
}

#[test]
fn breakpoint_stays_before_volatile_same_role_tail() {
    let stable = Message::user("stable conversation prefix");
    let stable_id = stable.id.clone();
    let messages = vec![stable, Message::user("volatile task list / memory / goal")];
    let plan = crate::cache::PromptCachePlan {
        breakpoint_message_ids: vec![stable_id],
        ttl: crate::cache::CacheTtl::Extended,
        ..Default::default()
    };

    let out = super::build_anthropic_request_with_cache(
        &messages,
        &[],
        "claude-test",
        64,
        false,
        None,
        None,
        Some(&plan),
    );
    let blocks = out["messages"][0]["content"].as_array().unwrap();
    assert_eq!(blocks.len(), 2);
    assert_eq!(blocks[0]["cache_control"]["type"], "ephemeral");
    assert_eq!(blocks[0]["cache_control"]["ttl"], "1h");
    assert!(blocks[1].get("cache_control").is_none());
}

#[test]
fn multi_block_source_span_ends_on_its_own_last_block() {
    let stable = Message::user_with_parts(
        "",
        vec![
            bamboo_domain::MessagePart::Text { text: "one".into() },
            bamboo_domain::MessagePart::Text { text: "two".into() },
        ],
    );
    let stable_id = stable.id.clone();
    let messages = vec![stable, Message::user("volatile")];
    let plan = crate::cache::PromptCachePlan {
        breakpoint_message_ids: vec![stable_id],
        ..Default::default()
    };
    let out = super::build_anthropic_request_with_cache(
        &messages,
        &[],
        "claude-test",
        64,
        false,
        None,
        None,
        Some(&plan),
    );
    let blocks = out["messages"][0]["content"].as_array().unwrap();
    assert!(blocks[0].get("cache_control").is_none());
    assert_eq!(blocks[1]["cache_control"]["type"], "ephemeral");
    assert!(blocks[2].get("cache_control").is_none());
}

#[test]
fn last_marked_span_wins_inside_one_coalesced_message() {
    let first = Message::user("stable one");
    let second = Message::user("stable two");
    let plan = crate::cache::PromptCachePlan {
        breakpoint_message_ids: vec![first.id.clone(), second.id.clone()],
        ..Default::default()
    };
    let out = super::build_anthropic_request_with_cache(
        &[first, second, Message::user("volatile")],
        &[],
        "claude-test",
        64,
        false,
        None,
        None,
        Some(&plan),
    );
    let blocks = out["messages"][0]["content"].as_array().unwrap();
    assert!(blocks[0].get("cache_control").is_none());
    assert_eq!(blocks[1]["cache_control"]["type"], "ephemeral");
    assert!(blocks[2].get("cache_control").is_none());
}

#[test]
fn history_keeps_both_boundaries_in_one_coalesced_message() {
    let prior = Message::user("prior user text");
    let newest = Message::user("next user text");
    let memory = Message::user("request-local memory");
    let plan = crate::cache::PromptCachePlan {
        anthropic_history: Some(crate::cache::AnthropicHistoryCache {
            newest_message_id: newest.id.clone(),
            previous_message_id: Some(prior.id.clone()),
            external_memory_message_id: Some(memory.id.clone()),
        }),
        ..Default::default()
    };
    let out = super::build_anthropic_request_with_cache(
        &[prior, memory, newest, Message::assistant("prefill", None)],
        &[],
        "claude-test",
        64,
        false,
        None,
        None,
        Some(&plan),
    );
    let blocks = out["messages"][0]["content"].as_array().unwrap();
    assert_eq!(blocks.len(), 3);
    assert_eq!(blocks[0]["text"], "prior user text");
    assert_eq!(blocks[0]["cache_control"]["type"], "ephemeral");
    assert_eq!(blocks[1]["text"], "next user text");
    assert_eq!(blocks[1]["cache_control"]["type"], "ephemeral");
    assert_eq!(blocks[2]["text"], "request-local memory");
    assert!(blocks[2].get("cache_control").is_none());
    assert_eq!(out["messages"][1]["role"], "assistant");
}

#[test]
fn out_of_range_source_span_falls_back_to_last_block() {
    let mut blocks = [json!({"type":"text","text":"x"})];
    super::add_cache_control_to_block(&mut blocks, usize::MAX, crate::cache::CacheTtl::Default);
    assert_eq!(blocks[0]["cache_control"]["type"], "ephemeral");
}

#[test]
fn stable_prefix_caches_system_and_relocated_tool_guide() {
    // Mirrors a prompt-lanes request: a static system identity, the relocated
    // tool/server guide as its own fixed prefix message, then the
    // conversation. The cacheable PREFIX (system + guide) and the rolling
    // conversation tail must each carry a `cache_control` marker; the middle
    // turns must not. This is the prefix-prompt-cache guarantee of the
    // tool-guide relocation.
    let guide = Message::user("Tool & Connected-Server Guide: nova targeting workflow");
    let guide_id = guide.id.clone();
    let tail = Message::user("the current ask");
    let tail_id = tail.id.clone();
    let messages = vec![
        Message::system("BASE_IDENTITY"),
        guide,
        Message::user("earlier turn"),
        Message::assistant("ok", None),
        tail,
    ];
    let plan = crate::cache::PromptCachePlan {
        cache_system: true,
        cache_tools: true,
        breakpoint_message_ids: vec![guide_id, tail_id],
        ..Default::default()
    };

    let out = super::build_anthropic_request_with_cache(
        &messages,
        &[],
        "claude-test",
        64,
        false,
        None,
        None,
        Some(&plan),
    );

    // Static system identity is cached (top of the stable prefix).
    let system = out["system"].as_array().expect("system blocks");
    assert_eq!(
        system.last().unwrap()["cache_control"]["type"],
        "ephemeral",
        "static system identity must be cached"
    );

    // Guide + earlier user turn coalesce. The guide's marker must stay on
    // its own block, before the later conversation content.
    let msgs = out["messages"].as_array().unwrap();
    let cc = |m: &serde_json::Value| -> bool {
        m["content"]
            .as_array()
            .and_then(|b| b.last())
            .map(|b| b.get("cache_control").is_some())
            .unwrap_or(false)
    };
    // The relocated guide closes the stable prefix and is cached.
    let prefix_blocks = msgs[0]["content"].as_array().unwrap();
    assert!(
        prefix_blocks[0].get("cache_control").is_some(),
        "relocated tool guide must be cached"
    );
    assert!(
        prefix_blocks[1].get("cache_control").is_none(),
        "volatile conversation content must remain outside the stable prefix"
    );
    // The rolling conversation tail is cached.
    assert!(cc(msgs.last().unwrap()), "conversation tail must be cached");
}

#[test]
fn breakpoint_survives_tool_result_merge_by_id() {
    // The first tool result of a turn creates a user message; subsequent
    // tool results merge into it (keeping the first result's id). A
    // breakpoint placed on that turn's id must still land on the merged
    // message even though it now holds multiple tool_result blocks.
    let assistant = Message::assistant(
        "",
        Some(vec![
            ToolCall {
                id: "call_1".to_string(),
                tool_type: "function".to_string(),
                function: FunctionCall {
                    name: "f".to_string(),
                    arguments: "{}".to_string(),
                },
            },
            ToolCall {
                id: "call_2".to_string(),
                tool_type: "function".to_string(),
                function: FunctionCall {
                    name: "g".to_string(),
                    arguments: "{}".to_string(),
                },
            },
        ]),
    );
    let first_result = Message::tool_result("call_1", "output one");
    let first_result_id = first_result.id.clone();
    let messages = vec![
        assistant,
        first_result,
        Message::tool_result("call_2", "output two"),
    ];
    let plan = crate::cache::PromptCachePlan {
        breakpoint_message_ids: vec![first_result_id],
        ..Default::default()
    };

    let out = super::build_anthropic_request_with_cache(
        &messages,
        &[],
        "claude-test",
        64,
        false,
        None,
        None,
        Some(&plan),
    );

    let msgs = out["messages"].as_array().unwrap();
    assert_eq!(
        msgs.len(),
        2,
        "both tool results merge into one user message"
    );
    let user = &msgs[1];
    assert_eq!(user["role"], "user");
    let blocks = user["content"].as_array().unwrap();
    assert_eq!(
        blocks.len(),
        2,
        "both tool results present in merged message"
    );
    assert_eq!(blocks[0]["cache_control"]["type"], "ephemeral");
    assert!(blocks[1].get("cache_control").is_none());
}

#[test]
fn extended_ttl_emits_one_hour_cache_control() {
    let plan = crate::cache::PromptCachePlan {
        cache_system: true,
        ttl: crate::cache::CacheTtl::Extended,
        ..Default::default()
    };
    let messages = vec![Message::system("Stable prompt"), Message::user("Hi")];

    let out = super::build_anthropic_request_with_cache(
        &messages,
        &[],
        "claude-test",
        64,
        false,
        None,
        None,
        Some(&plan),
    );

    assert_eq!(out["system"][0]["cache_control"]["type"], "ephemeral");
    assert_eq!(out["system"][0]["cache_control"]["ttl"], "1h");
}

#[test]
fn cache_breakpoints_are_clamped_to_provider_budget() {
    // tools + system + 6 flagged messages, but only 4 breakpoints are
    // allowed, so 2 messages (the last two) keep their markers.
    let mut messages = vec![Message::system("Stable prompt")];
    let mut flagged_ids = Vec::new();
    for i in 0..6 {
        // Alternate roles so the 6 flagged turns stay DISTINCT output messages
        // (consecutive same-role turns would coalesce, #101); the point here is
        // breakpoint CLAMPING, which needs more candidate messages than budget.
        let m = if i % 2 == 0 {
            Message::user(format!("turn {i}"))
        } else {
            Message::assistant(format!("turn {i}"), None)
        };
        flagged_ids.push(m.id.clone());
        messages.push(m);
    }
    let plan = crate::cache::PromptCachePlan {
        cache_tools: true,
        cache_system: true,
        breakpoint_message_ids: flagged_ids,
        ..Default::default()
    };

    let out = super::build_anthropic_request_with_cache(
        &messages,
        &sample_tools(),
        "claude-test",
        64,
        false,
        None,
        None,
        Some(&plan),
    );

    let tool_breaks = out["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|t| t.get("cache_control").is_some())
        .count();
    let system_breaks = out["system"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|b| b.get("cache_control").is_some())
        .count();
    let message_breaks = out["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| {
            m["content"]
                .as_array()
                .and_then(|blocks| blocks.last())
                .map(|b| b.get("cache_control").is_some())
                .unwrap_or(false)
        })
        .count();

    assert_eq!(tool_breaks, 1);
    assert_eq!(system_breaks, 1);
    assert_eq!(
        message_breaks, 2,
        "only the remaining budget of 2 message breakpoints"
    );
    assert!(tool_breaks + system_breaks + message_breaks <= super::MAX_ANTHROPIC_CACHE_BREAKPOINTS);
}

#[test]
fn non_summary_messages_do_not_get_cache_control() {
    let messages = vec![
        Message::user("Hello"),
        Message::assistant("Hi there", None),
        Message::user("How are you?"),
    ];

    let out = super::build_anthropic_request(&messages, &[], "claude-test", 64, false, None, None);

    for msg in out["messages"].as_array().unwrap() {
        if let Some(blocks) = msg["content"].as_array() {
            for block in blocks {
                assert!(
                    block.get("cache_control").is_none(),
                    "non-summary message should not have cache_control"
                );
            }
        }
    }
}

#[test]
fn consecutive_tool_results_merge_into_single_user_tool_result_message() {
    let messages = vec![
        Message::assistant(
            "calling tools",
            Some(vec![
                ToolCall {
                    id: "call_1".to_string(),
                    tool_type: "function".to_string(),
                    function: FunctionCall {
                        name: "search".to_string(),
                        arguments: r#"{"q":"alpha"}"#.to_string(),
                    },
                },
                ToolCall {
                    id: "call_2".to_string(),
                    tool_type: "function".to_string(),
                    function: FunctionCall {
                        name: "read".to_string(),
                        arguments: r#"{"path":"/tmp/x"}"#.to_string(),
                    },
                },
            ]),
        ),
        Message::tool_result("call_1", "alpha"),
        Message::tool_result("call_2", "beta"),
    ];

    let out = super::build_anthropic_request(&messages, &[], "claude-test", 64, false, None, None);

    let built_messages = out["messages"].as_array().expect("messages array");
    assert_eq!(built_messages.len(), 2);
    assert_eq!(built_messages[0]["role"], "assistant");
    assert_eq!(built_messages[1]["role"], "user");
    let tool_result_blocks = built_messages[1]["content"]
        .as_array()
        .expect("content array");
    assert_eq!(tool_result_blocks.len(), 2);
    assert_eq!(tool_result_blocks[0]["type"], "tool_result");
    assert_eq!(tool_result_blocks[0]["tool_use_id"], "call_1");
    assert_eq!(tool_result_blocks[1]["type"], "tool_result");
    assert_eq!(tool_result_blocks[1]["tool_use_id"], "call_2");
}

#[test]
fn tool_result_coalesces_with_adjacent_user_turn_for_alternation() {
    // A `Tool` message serializes to a `user` message, so a tool_result
    // adjacent to another user turn coalesces into ONE user message — Anthropic
    // requires strict user/assistant alternation and 400s on consecutive
    // same-role turns (#101). (This particular input is degenerate — a
    // tool_result with no preceding tool_use — but coalescing is still the
    // alternation-valid outcome, and the realistic [tool_use, tool_result,
    // user] case is what this prevents 400-ing.)
    let messages = vec![
        Message::user("normal user text"),
        Message::tool_result("call_1", "OK"),
    ];

    let out = super::build_anthropic_request(&messages, &[], "claude-test", 64, false, None, None);

    let built_messages = out["messages"].as_array().expect("messages array");
    assert_eq!(
        built_messages.len(),
        1,
        "consecutive user-role turns coalesce into one message"
    );
    assert_eq!(built_messages[0]["role"], "user");
    assert_eq!(built_messages[0]["content"][0]["text"], "normal user text");
    assert_eq!(built_messages[0]["content"][1]["type"], "tool_result");
    assert_eq!(built_messages[0]["content"][1]["tool_use_id"], "call_1");
}

#[test]
fn consecutive_same_role_turns_coalesce_into_strict_alternation() {
    // The acceptance case (#101): [user, user, assistant, assistant] must
    // become a strictly alternating [user, assistant] with content concatenated
    // in order, so Anthropic never 400s on consecutive same-role turns.
    let messages = vec![
        Message::user("u1"),
        Message::user("u2"),
        Message::assistant("a1", None),
        Message::assistant("a2", None),
    ];

    let out = super::build_anthropic_request(&messages, &[], "claude-test", 64, false, None, None);
    let built = out["messages"].as_array().expect("messages array");

    assert_eq!(
        built.len(),
        2,
        "two same-role pairs collapse to two messages"
    );
    assert_eq!(built[0]["role"], "user");
    assert_eq!(built[0]["content"][0]["text"], "u1");
    assert_eq!(built[0]["content"][1]["text"], "u2");
    assert_eq!(built[1]["role"], "assistant");
    assert_eq!(built[1]["content"][0]["text"], "a1");
    assert_eq!(built[1]["content"][1]["text"], "a2");

    // Strict alternation invariant: no two adjacent messages share a role.
    for pair in built.windows(2) {
        assert_ne!(
            pair[0]["role"], pair[1]["role"],
            "adjacent messages must alternate role"
        );
    }
}

#[test]
fn assistant_coalesce_drops_interior_thinking_block() {
    // Two consecutive assistant turns, each carrying reasoning. After
    // coalescing, the merged turn must keep only ONE leading `thinking` block —
    // Anthropic rejects a `thinking` block in any non-first position, so the
    // merged-in turn's thinking is dropped. (#101 invariant: coalescing never
    // produces an illegal block order, even for the assistant role.)
    //
    // This exercises the compat (`thinking_replay_always`) path directly —
    // see `build_anthropic_request_with_cache_blocks` (#520) — since that's
    // the only mode that still emits `thinking` blocks from history at all;
    // the invariant under test (coalescing never produces an illegal block
    // order) is orthogonal to that replay policy.
    let messages = vec![
        Message::assistant_with_reasoning("a1", None, Some("reason one".into())),
        Message::assistant_with_reasoning("a2", None, Some("reason two".into())),
    ];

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
        true,
    );
    let built = out["messages"].as_array().expect("messages array");
    assert_eq!(built.len(), 1, "the two assistant turns coalesced");

    let content = built[0]["content"].as_array().unwrap();
    let thinking_positions: Vec<usize> = content
        .iter()
        .enumerate()
        .filter(|(_, b)| b.get("type").and_then(|t| t.as_str()) == Some("thinking"))
        .map(|(i, _)| i)
        .collect();
    assert_eq!(
        thinking_positions,
        vec![0],
        "exactly one thinking block, in the first position"
    );

    let texts: Vec<&str> = content
        .iter()
        .filter_map(|b| {
            (b.get("type").and_then(|t| t.as_str()) == Some("text"))
                .then(|| b.get("text").and_then(|t| t.as_str()))
                .flatten()
        })
        .collect();
    assert_eq!(
        texts,
        vec!["a1", "a2"],
        "both turns' text survives the merge"
    );
}

#[test]
fn anthropic_request_preserves_non_system_message_order() {
    let messages = vec![
        Message::system("stable system"),
        Message::user("dynamic context block"),
        Message::user("conversation turn"),
        Message::assistant("calling tool", None),
        Message::tool_result("call_1", "tool output"),
        Message::user("latest user turn"),
    ];

    let out = super::build_anthropic_request(&messages, &[], "claude-test", 64, false, None, None);

    assert_eq!(out["system"][0]["text"], "stable system");
    let built_messages = out["messages"].as_array().expect("messages array");
    // Order is preserved, but consecutive same-role turns coalesce (#101):
    // the two leading user turns merge; the tool_result (a user message) and the
    // trailing user turn merge. Result: user / assistant / user, strictly
    // alternating, with content blocks in original order.
    assert_eq!(built_messages.len(), 3);
    assert_eq!(built_messages[0]["role"], "user");
    assert_eq!(
        built_messages[0]["content"][0]["text"],
        "dynamic context block"
    );
    assert_eq!(built_messages[0]["content"][1]["text"], "conversation turn");
    assert_eq!(built_messages[1]["role"], "assistant");
    assert_eq!(built_messages[1]["content"][0]["text"], "calling tool");
    assert_eq!(built_messages[2]["role"], "user");
    assert_eq!(built_messages[2]["content"][0]["type"], "tool_result");
    assert_eq!(built_messages[2]["content"][0]["tool_use_id"], "call_1");
    assert_eq!(built_messages[2]["content"][1]["text"], "latest user turn");
}

#[test]
fn parallel_tool_calls_true_enables_parallel_tool_use() {
    let messages = vec![Message::user("Hello")];
    let tools = sample_tools();

    let out = super::build_anthropic_request(
        &messages,
        &tools,
        "claude-test",
        64,
        false,
        None,
        Some(true),
    );

    assert_eq!(out["tool_choice"]["type"], "auto");
    assert_eq!(out["tool_choice"]["disable_parallel_tool_use"], false);
}

#[test]
fn required_tool_choice_preserves_selected_effort_and_thinking_override() {
    let mut body = super::build_anthropic_request(
        &[Message::user("activate")],
        &sample_tools(),
        "custom-route",
        1024,
        true,
        Some(ReasoningEffort::Max),
        None,
    );
    body["thinking"] = json!({"type":"adaptive"});
    super::apply_required_tool_choice(&mut body, Some("load_skill"));
    assert_eq!(body["output_config"]["effort"], "max");
    assert_eq!(body["thinking"], json!({"type":"adaptive"}));
    assert_eq!(
        body["tool_choice"],
        json!({"type":"tool", "name":"load_skill", "disable_parallel_tool_use":true})
    );
}

#[test]
fn normal_anthropic_request_keeps_selected_effort() {
    let body = super::build_anthropic_request(
        &[Message::user("hello")],
        &sample_tools(),
        "custom-route",
        1024,
        true,
        Some(ReasoningEffort::High),
        Some(true),
    );
    assert_eq!(body["output_config"]["effort"], "high");
    assert_eq!(body["tool_choice"]["type"], "auto");
    assert_eq!(body["tool_choice"]["disable_parallel_tool_use"], false);
}

#[test]
fn parallel_tool_calls_false_disables_parallel_tool_use() {
    let messages = vec![Message::user("Hello")];
    let tools = sample_tools();

    let out = super::build_anthropic_request(
        &messages,
        &tools,
        "claude-test",
        64,
        false,
        None,
        Some(false),
    );

    assert_eq!(out["tool_choice"]["type"], "auto");
    assert_eq!(out["tool_choice"]["disable_parallel_tool_use"], true);
}
