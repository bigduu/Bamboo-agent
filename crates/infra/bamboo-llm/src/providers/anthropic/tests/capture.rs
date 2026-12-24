use super::fixtures::*;
use bamboo_domain::{FunctionCall, Message, ToolCall};
use serde_json::{json, Value};

#[test]
fn native_capture_bounds_text_bytes_without_changing_normalized_chunks() {
    let _limit_log_lock = EVENT_CAPTURE_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let run = |text: String| {
        let mut events = vec![
            (
                "content_block_start",
                json!({"index":0,"content_block":{"type":"text","text":""}}),
            ),
            (
                "content_block_delta",
                json!({"index":0,"delta":{"type":"text_delta","text":text}}),
            ),
            ("content_block_stop", json!({"index":0})),
        ];
        events.extend(valid_discovery_events_from(1));
        parse_native_events(&events)
    };

    let exact = run("x".repeat(super::ANTHROPIC_NATIVE_CAPTURE_MAX_TEXT_BYTES_PER_BLOCK));
    assert_eq!(
        exact
            .iter()
            .filter(|chunk| matches!(chunk, super::LLMChunk::ProviderTranscriptItem(_)))
            .count(),
        4
    );

    let over = run("x".repeat(super::ANTHROPIC_NATIVE_CAPTURE_MAX_TEXT_BYTES_PER_BLOCK + 1));
    assert!(over
        .iter()
        .all(|chunk| !matches!(chunk, super::LLMChunk::ProviderTranscriptItem(_))));
    assert_eq!(
        over.iter()
            .filter_map(|chunk| match chunk {
                super::LLMChunk::Token(fragment) => Some(fragment.len()),
                _ => None,
            })
            .sum::<usize>(),
        super::ANTHROPIC_NATIVE_CAPTURE_MAX_TEXT_BYTES_PER_BLOCK + 1
    );
    assert!(over
        .iter()
        .any(|chunk| matches!(chunk, super::LLMChunk::ToolCalls(_))));
    assert!(over
        .iter()
        .any(|chunk| matches!(chunk, super::LLMChunk::Done)));
}

#[test]
fn native_capture_bounds_thinking_bytes_without_breaking_signature_fallback() {
    let _limit_log_lock = EVENT_CAPTURE_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let run = |thinking: String| {
        let mut events = vec![
            (
                "content_block_start",
                json!({"index":0,"content_block":{"type":"thinking","thinking":"","signature":""}}),
            ),
            (
                "content_block_delta",
                json!({"index":0,"delta":{"type":"thinking_delta","thinking":thinking}}),
            ),
            (
                "content_block_delta",
                json!({"index":0,"delta":{"type":"signature_delta","signature":"signed"}}),
            ),
            ("content_block_stop", json!({"index":0})),
        ];
        events.extend(valid_discovery_events_from(1));
        parse_native_events(&events)
    };

    let exact = run("x".repeat(super::ANTHROPIC_NATIVE_CAPTURE_MAX_THINKING_BYTES_PER_BLOCK));
    assert_eq!(
        exact
            .iter()
            .filter(|chunk| matches!(chunk, super::LLMChunk::ProviderTranscriptItem(_)))
            .count(),
        4
    );
    assert!(exact.iter().any(|chunk| matches!(
        chunk,
        super::LLMChunk::ReasoningSignature(signature) if signature == "signed"
    )));

    let over = run("x".repeat(super::ANTHROPIC_NATIVE_CAPTURE_MAX_THINKING_BYTES_PER_BLOCK + 1));
    assert!(over
        .iter()
        .all(|chunk| !matches!(chunk, super::LLMChunk::ProviderTranscriptItem(_))));
    assert_eq!(
        over.iter()
            .filter_map(|chunk| match chunk {
                super::LLMChunk::ReasoningToken(fragment) => Some(fragment.len()),
                _ => None,
            })
            .sum::<usize>(),
        super::ANTHROPIC_NATIVE_CAPTURE_MAX_THINKING_BYTES_PER_BLOCK + 1
    );
    assert!(over.iter().any(|chunk| matches!(
        chunk,
        super::LLMChunk::ReasoningSignature(signature) if signature == "signed"
    )));
    assert!(over
        .iter()
        .any(|chunk| matches!(chunk, super::LLMChunk::Done)));
}

#[test]
fn native_capture_limit_keeps_normalized_signature_ordering_safe() {
    let _limit_log_lock = EVENT_CAPTURE_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let oversized = "x".repeat(super::ANTHROPIC_NATIVE_CAPTURE_MAX_TEXT_BYTES_PER_BLOCK + 1);
    let events = vec![
        (
            "content_block_start",
            json!({"index":0,"content_block":{"type":"text","text":""}}),
        ),
        (
            "content_block_delta",
            json!({"index":0,"delta":{"type":"text_delta","text":oversized}}),
        ),
        ("content_block_stop", json!({"index":0})),
        (
            "content_block_start",
            json!({"index":1,"content_block":{"type":"thinking","thinking":"","signature":""}}),
        ),
        (
            "content_block_delta",
            json!({"index":1,"delta":{"type":"thinking_delta","thinking":"reason"}}),
        ),
        (
            "content_block_delta",
            json!({"index":1,"delta":{"type":"signature_delta","signature":"signed"}}),
        ),
        (
            "content_block_delta",
            json!({"index":1,"delta":{"type":"thinking_delta","thinking":"tampered"}}),
        ),
        ("content_block_stop", json!({"index":1})),
        ("message_stop", json!({"type":"message_stop"})),
    ];

    let chunks = parse_native_events(&events);
    assert!(chunks
        .iter()
        .all(|chunk| !matches!(chunk, super::LLMChunk::ProviderTranscriptItem(_))));
    assert!(chunks.iter().all(|chunk| !matches!(
        chunk,
        super::LLMChunk::ReasoningSignature(signature) if !signature.is_empty()
    )));
    assert_eq!(
        chunks
            .iter()
            .filter_map(|chunk| match chunk {
                super::LLMChunk::ReasoningToken(fragment) => Some(fragment.as_str()),
                _ => None,
            })
            .collect::<String>(),
        "reasontampered"
    );
    assert!(chunks
        .iter()
        .any(|chunk| matches!(chunk, super::LLMChunk::Done)));
}

#[test]
fn native_capture_bounds_fragmented_partial_input_json() {
    let _limit_log_lock = EVENT_CAPTURE_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let run = |input: String| {
        let split = input.len() / 2;
        let (first, second) = input.split_at(split);
        let mut events = vec![
            (
                "content_block_start",
                json!({"index":0,"content_block":{"type":"tool_use","id":"tool_large","name":"unrelated_tool","input":{}}}),
            ),
            (
                "content_block_delta",
                json!({"index":0,"delta":{"type":"input_json_delta","partial_json":first}}),
            ),
            (
                "content_block_delta",
                json!({"index":0,"delta":{"type":"input_json_delta","partial_json":second}}),
            ),
            ("content_block_stop", json!({"index":0})),
        ];
        events.extend(valid_discovery_events_from(1));
        parse_native_events(&events)
    };

    let exact = run(json_object_with_exact_bytes(
        super::ANTHROPIC_NATIVE_CAPTURE_MAX_INPUT_JSON_BYTES_PER_BLOCK,
    ));
    assert_eq!(
        exact
            .iter()
            .filter(|chunk| matches!(chunk, super::LLMChunk::ProviderTranscriptItem(_)))
            .count(),
        4
    );

    let over = run(json_object_with_exact_bytes(
        super::ANTHROPIC_NATIVE_CAPTURE_MAX_INPUT_JSON_BYTES_PER_BLOCK + 1,
    ));
    assert!(over
        .iter()
        .all(|chunk| !matches!(chunk, super::LLMChunk::ProviderTranscriptItem(_))));
    assert!(over
        .iter()
        .any(|chunk| matches!(chunk, super::LLMChunk::ToolCalls(_))));
    assert!(over
        .iter()
        .any(|chunk| matches!(chunk, super::LLMChunk::Done)));
}

#[test]
fn native_capture_enforces_exact_block_and_total_byte_boundaries() {
    let _limit_log_lock = EVENT_CAPTURE_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let mut block_state = super::AnthropicStreamState::default();
    for index in 0..super::ANTHROPIC_NATIVE_CAPTURE_MAX_BLOCKS {
        super::capture_anthropic_native_event(
            &mut block_state,
            "content_block_start",
            &json!({"index":index,"content_block":{"type":"text","text":""}}).to_string(),
        );
        super::capture_anthropic_native_event(
            &mut block_state,
            "content_block_stop",
            &json!({"index":index}).to_string(),
        );
    }
    assert!(!block_state.native_capture_invalid);
    assert_eq!(
        block_state.native_blocks_by_index.len(),
        super::ANTHROPIC_NATIVE_CAPTURE_MAX_BLOCKS
    );
    super::capture_anthropic_native_event(
        &mut block_state,
        "content_block_start",
        &json!({
            "index":super::ANTHROPIC_NATIVE_CAPTURE_MAX_BLOCKS,
            "content_block":{"type":"text","text":""}
        })
        .to_string(),
    );
    assert!(block_state.native_capture_invalid);
    assert!(block_state.native_blocks_by_index.is_empty());

    let mut exact_total_state = super::AnthropicStreamState::default();
    super::capture_anthropic_native_event(
        &mut exact_total_state,
        "content_block_start",
        &json!({
            "index":0,
            "content_block":redacted_thinking_block_with_exact_bytes(
                super::ANTHROPIC_NATIVE_CAPTURE_MAX_TOTAL_BYTES
            )
        })
        .to_string(),
    );
    assert!(!exact_total_state.native_capture_invalid);
    assert_eq!(
        exact_total_state.native_capture_bytes,
        super::ANTHROPIC_NATIVE_CAPTURE_MAX_TOTAL_BYTES
    );

    let mut over_total_state = super::AnthropicStreamState::default();
    super::capture_anthropic_native_event(
        &mut over_total_state,
        "content_block_start",
        &json!({
            "index":0,
            "content_block":redacted_thinking_block_with_exact_bytes(
                super::ANTHROPIC_NATIVE_CAPTURE_MAX_TOTAL_BYTES + 1
            )
        })
        .to_string(),
    );
    assert!(over_total_state.native_capture_invalid);
    assert_eq!(over_total_state.native_capture_bytes, 0);
    assert!(over_total_state.native_blocks_by_index.is_empty());
}

#[test]
fn native_capture_limit_state_resets_after_message_stop() {
    let _limit_log_lock = EVENT_CAPTURE_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let mut state = super::AnthropicStreamState::default();
    let oversized = "x".repeat(super::ANTHROPIC_NATIVE_CAPTURE_MAX_TEXT_BYTES_PER_BLOCK + 1);
    for (event, payload) in [
        (
            "content_block_start",
            json!({"index":0,"content_block":{"type":"text","text":""}}),
        ),
        (
            "content_block_delta",
            json!({"index":0,"delta":{"type":"text_delta","text":oversized}}),
        ),
        ("content_block_stop", json!({"index":0})),
        ("message_stop", json!({"type":"message_stop"})),
    ] {
        super::parse_anthropic_sse_event_multi(&mut state, event, &payload.to_string()).unwrap();
    }
    assert!(!state.native_capture_invalid);
    assert_eq!(state.native_capture_bytes, 0);

    let recovered = valid_discovery_events()
        .into_iter()
        .flat_map(|(event, payload)| {
            super::parse_anthropic_sse_event_multi(&mut state, event, &payload.to_string()).unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        recovered
            .iter()
            .filter(|chunk| matches!(chunk, super::LLMChunk::ProviderTranscriptItem(_)))
            .count(),
        3
    );
}

#[test]
fn native_capture_limit_diagnostic_is_payload_free() {
    const SENTINEL: &str = "LIMIT_SENTINEL_/private/tool-argument.json";
    let _capture_lock = EVENT_CAPTURE_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let capture = EventCapture::default();
    let events = capture.events.clone();
    let _guard = tracing::subscriber::set_default(capture);
    tracing::callsite::rebuild_interest_cache();
    let mut state = super::AnthropicStreamState::default();
    let mut oversized = SENTINEL.to_string();
    oversized.push_str(&"x".repeat(super::ANTHROPIC_NATIVE_CAPTURE_MAX_TEXT_BYTES_PER_BLOCK + 1));

    super::parse_anthropic_sse_event_multi(
        &mut state,
        "content_block_start",
        &json!({"index":0,"content_block":{"type":"text","text":""}}).to_string(),
    )
    .unwrap();
    super::parse_anthropic_sse_event_multi(
        &mut state,
        "content_block_delta",
        &json!({"index":0,"delta":{"type":"text_delta","text":oversized}}).to_string(),
    )
    .unwrap();

    let logs = events
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .join("\n");
    assert!(!logs.contains(SENTINEL));
    assert!(
        logs.contains("anthropic_native_capture_limit_exceeded"),
        "captured diagnostic: {logs}"
    );
    assert!(logs.contains("limit_kind"));
    assert!(logs.contains("observed_count"));
    assert!(logs.contains("observed_bytes"));
}

#[test]
fn native_capture_fails_closed_for_unknown_or_incomplete_blocks() {
    let run = |events: Vec<(&str, Value)>| {
        let mut state = super::AnthropicStreamState::default();
        events
            .into_iter()
            .flat_map(|(event, payload)| {
                super::parse_anthropic_sse_event_multi(&mut state, event, &payload.to_string())
                    .unwrap()
            })
            .filter(|chunk| matches!(chunk, super::LLMChunk::ProviderTranscriptItem(_)))
            .count()
    };

    assert_eq!(
        run(vec![
            (
                "content_block_start",
                json!({"index":0,"content_block":{"type":"server_tool_use","id":"srv_1","name":"tool_search_tool_regex","input":{}}}),
            ),
            ("content_block_stop", json!({"index":0})),
            (
                "content_block_start",
                json!({"index":1,"content_block":{"type":"future_block","data":"opaque"}}),
            ),
            ("content_block_stop", json!({"index":1})),
            ("message_stop", json!({"type":"message_stop"})),
        ]),
        0
    );
    assert_eq!(
        run(vec![
            (
                "content_block_start",
                json!({"index":0,"content_block":{"type":"server_tool_use","id":"srv_1","name":"tool_search_tool_regex","input":{}}}),
            ),
            (
                "content_block_delta",
                json!({"index":0,"delta":{"type":"input_json_delta","partial_json":"{\"pattern\":\"weather\"}"}}),
            ),
            ("message_stop", json!({"type":"message_stop"})),
        ]),
        0
    );
}

#[test]
fn native_capture_validates_the_complete_discovery_group_atomically() {
    let events = vec![
        (
            "content_block_start",
            json!({"index":0,"content_block":{"type":"tool_search_tool_result","tool_use_id":"srv_1","content":{"type":"tool_search_tool_search_result","tool_references":[{"type":"tool_reference","tool_name":"get_weather"}]}}}),
        ),
        ("content_block_stop", json!({"index":0})),
        (
            "content_block_start",
            json!({"index":1,"content_block":{"type":"server_tool_use","id":"srv_1","name":"tool_search_tool_regex","input":{"pattern":"weather"}}}),
        ),
        ("content_block_stop", json!({"index":1})),
        (
            "content_block_start",
            json!({"index":2,"content_block":{"type":"tool_use","id":"tool_1","name":"get_weather","input":{}}}),
        ),
        ("content_block_stop", json!({"index":2})),
        ("message_stop", json!({"type":"message_stop"})),
    ];

    assert!(parse_native_events(&events)
        .iter()
        .all(|chunk| !matches!(chunk, super::LLMChunk::ProviderTranscriptItem(_))));
}

#[test]
fn native_capture_rejects_every_invalid_content_block_lifecycle() {
    let native_count = |events: &[(&str, Value)]| {
        parse_native_events(events)
            .iter()
            .filter(|chunk| matches!(chunk, super::LLMChunk::ProviderTranscriptItem(_)))
            .count()
    };
    let valid = valid_discovery_events();
    assert_eq!(native_count(&valid), 3);

    let mut delta_before_start = valid.clone();
    delta_before_start.insert(0, valid[1].clone());
    let mut stop_before_start = valid.clone();
    stop_before_start.insert(0, valid[2].clone());
    let mut duplicate_start = valid.clone();
    duplicate_start.insert(1, valid[0].clone());
    let mut delta_after_stop = valid.clone();
    delta_after_stop.insert(3, valid[1].clone());
    let mut duplicate_stop = valid.clone();
    duplicate_stop.insert(3, valid[2].clone());
    let mut message_stop_while_open = valid[..2].to_vec();
    message_stop_while_open.push(("message_stop", json!({"type":"message_stop"})));

    for invalid in [
        delta_before_start,
        stop_before_start,
        duplicate_start,
        delta_after_stop,
        duplicate_stop,
        message_stop_while_open,
    ] {
        assert_eq!(native_count(&invalid), 0);
    }
}

#[test]
fn native_capture_rejects_thinking_after_or_repeated_signature_delta() {
    let valid = vec![
        (
            "content_block_start",
            json!({"index":0,"content_block":{"type":"thinking","thinking":"","signature":""}}),
        ),
        (
            "content_block_delta",
            json!({"index":0,"delta":{"type":"thinking_delta","thinking":"private"}}),
        ),
        (
            "content_block_delta",
            json!({"index":0,"delta":{"type":"signature_delta","signature":"signed"}}),
        ),
        ("content_block_stop", json!({"index":0})),
        (
            "content_block_start",
            json!({"index":1,"content_block":{"type":"server_tool_use","id":"srv_1","name":"tool_search_tool_regex","input":{"pattern":"weather"}}}),
        ),
        ("content_block_stop", json!({"index":1})),
        (
            "content_block_start",
            json!({"index":2,"content_block":{"type":"tool_search_tool_result","tool_use_id":"srv_1","content":{"type":"tool_search_tool_search_result","tool_references":[{"type":"tool_reference","tool_name":"get_weather"}]}}}),
        ),
        ("content_block_stop", json!({"index":2})),
        (
            "content_block_start",
            json!({"index":3,"content_block":{"type":"tool_use","id":"tool_1","name":"get_weather","input":{}}}),
        ),
        ("content_block_stop", json!({"index":3})),
        ("message_stop", json!({"type":"message_stop"})),
    ];
    assert_eq!(
        parse_native_events(&valid)
            .iter()
            .filter(|chunk| matches!(chunk, super::LLMChunk::ProviderTranscriptItem(_)))
            .count(),
        4
    );

    let assert_fails_closed = |events: &[(&str, Value)]| {
        let chunks = parse_native_events(events);
        assert!(chunks
            .iter()
            .all(|chunk| !matches!(chunk, super::LLMChunk::ProviderTranscriptItem(_))));
        assert!(chunks.iter().all(|chunk| !matches!(
            chunk,
            super::LLMChunk::ReasoningSignature(signature) if !signature.is_empty()
        )));

        let reasoning = chunks
            .iter()
            .filter_map(|chunk| match chunk {
                super::LLMChunk::ReasoningToken(fragment) => Some(fragment.as_str()),
                _ => None,
            })
            .collect::<String>();
        assert!(!reasoning.is_empty());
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
        assistant.reasoning = Some(reasoning);
        assistant.reasoning_signature = chunks.iter().find_map(|chunk| match chunk {
            super::LLMChunk::ReasoningSignature(signature) if !signature.is_empty() => {
                Some(signature.clone())
            }
            _ => None,
        });
        let messages = vec![
            Message::user("search"),
            assistant,
            Message::tool_result("tool_1", "sunny"),
        ];
        let next_request = super::MessagesPrompt::new(&messages, &[]).body(
            "claude-sonnet-4-6",
            4096,
            true,
            Some(bamboo_domain::ReasoningEffort::Medium),
        );
        assert_eq!(next_request["output_config"]["effort"], "medium");
        assert_eq!(next_request["thinking"]["type"], "adaptive");
        assert!(next_request["messages"][1]["content"]
            .as_array()
            .unwrap()
            .iter()
            .all(|block| block.get("type").and_then(Value::as_str) != Some("thinking")));
    };

    let mut thinking_after_signature = valid.clone();
    thinking_after_signature.insert(
        3,
        (
            "content_block_delta",
            json!({"index":0,"delta":{"type":"thinking_delta","thinking":"tampered"}}),
        ),
    );
    assert_fails_closed(&thinking_after_signature);

    let mut repeated_signature = valid;
    repeated_signature.insert(
        3,
        (
            "content_block_delta",
            json!({"index":0,"delta":{"type":"signature_delta","signature":"duplicate"}}),
        ),
    );
    assert_fails_closed(&repeated_signature);
}
