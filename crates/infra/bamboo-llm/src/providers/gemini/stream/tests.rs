use super::*;

#[test]
fn mixed_gemini_frames_preserve_legacy_semantics_and_report_decode_counts() {
    let diagnostics = CompletionDiagnostics::default();
    let mut state = GeminiStreamState::with_diagnostics(Some(diagnostics.clone()));
    let plain = r#"{"candidates":[{"content":{"parts":[{"text":"中文"}]}}]}"#;
    let parts = r#"{"candidates":[{"content":{"parts":[{"text":"think","thought":true},{"text":"old","text":"new"},{"functionCall":{"name":"read","args":{"key":"value"}}}]},"finishReason":"MAX_TOKENS"}],"usageMetadata":{"promptTokenCount":10,"cachedContentTokenCount":3,"candidatesTokenCount":5}}"#;
    assert!(matches!(
        parse_with_provider_usage(&mut state, "message", plain).unwrap().as_slice(),
        [LLMChunk::Token(text)] if text == "中文"
    ));
    let chunks = parse_with_provider_usage(&mut state, "message", parts).unwrap();
    assert!(matches!(&chunks[0], LLMChunk::ReasoningToken(text) if text == "think"));
    assert!(matches!(&chunks[1], LLMChunk::Token(text) if text == "new"));
    assert!(
        matches!(&chunks[2], LLMChunk::ToolCalls(calls) if calls[0].function.arguments == r#"{"key":"value"}"#)
    );
    assert!(chunks
        .iter()
        .any(|chunk| matches!(chunk, LLMChunk::ProviderUsageReplace(_))));
    assert_eq!(diagnostics.finish_reason(), "MAX_TOKENS");
    drop(state);
    assert_eq!(diagnostics.gemini_decode_counts(), Some((1, 1)));
}

#[test]
fn positional_arrays_follow_the_full_gemini_decoder() {
    let mut state = GeminiStreamState::default();
    let root_array = r#"[[{"content":{"parts":[{"text":"x"}]}}],null,null]"#;
    assert!(matches!(
        parse_gemini_sse_event(&mut state, "message", root_array),
        Err(LLMError::Stream(message)) if message.contains("Missing candidates")
    ));

    let nested_arrays = [
        r#"{"candidates":[[{"parts":[{"text":"x"}]},0]]}"#,
        r#"{"candidates":[{"content":[[{"text":"x"}],"model"]}]}"#,
        r#"{"candidates":[{"content":{"parts":[["x"]]}}]}"#,
    ];
    for data in nested_arrays {
        assert!(parse_gemini_sse_event(&mut state, "message", data)
            .unwrap()
            .is_empty());
    }
}

#[test]
fn repeated_usage_tracks_invalid_missing_zero_and_recovery() {
    let mut state = GeminiStreamState::default();
    let mut observe = |usage: &str| {
        let data = format!(r#"{{"candidates":[],"usageMetadata":{usage}}}"#);
        parse_with_provider_usage(&mut state, "", &data)
            .unwrap()
            .into_iter()
            .find_map(|chunk| match chunk {
                LLMChunk::ProviderUsageReplace(usage) => Some(usage),
                _ => None,
            })
            .unwrap()
    };
    let first = observe(
        r#"{"promptTokenCount":100,"cachedContentTokenCount":25,"candidatesTokenCount":20,"thoughtsTokenCount":3,"totalTokenCount":123}"#,
    );
    assert_eq!(first.cache_read_input_tokens, Some(25));
    assert!(!first.invalid_fields.any());
    let invalid = observe(r#"{"cachedContentTokenCount":-1,"thoughtsTokenCount":null}"#);
    assert_eq!(invalid.input_tokens, Some(100));
    assert_eq!(invalid.cache_read_input_tokens, None);
    assert_eq!(invalid.output_tokens, None);
    assert_eq!(invalid.reasoning_tokens, None);
    assert!(invalid.invalid_fields.cache_read_input_tokens);
    assert!(invalid.invalid_fields.output_tokens);
    assert!(invalid.invalid_fields.reasoning_tokens);
    let omitted = observe(r#"{"promptTokenCount":100}"#);
    assert_eq!(omitted.cache_read_input_tokens, None);
    assert!(omitted.invalid_fields.cache_read_input_tokens);
    let restored = observe(
        r#"{"cachedContentTokenCount":0,"candidatesTokenCount":20,"thoughtsTokenCount":3}"#,
    );
    assert_eq!(restored.cache_read_input_tokens, Some(0));
    assert_eq!(restored.output_tokens, Some(23));
    assert!(!restored.invalid_fields.any());
    assert_eq!(observe(r#"{"cachedContentTokenCount":0}"#), restored);
}

#[test]
fn repeated_usage_invalidates_cross_frame_total_and_overflows() {
    let mut usage = GeminiProviderUsage::default();
    let parse = |text: &str| serde_json::from_str::<Value>(text).unwrap();
    let first = usage.observe(&parse(r#"{"promptTokenCount":100,"toolUsePromptTokenCount":2,"candidatesTokenCount":20,"thoughtsTokenCount":3,"totalTokenCount":125}"#));
    assert_eq!(first.input_tokens, Some(102));
    assert_eq!(first.total_tokens, Some(125));
    let inconsistent = usage.observe(&parse(r#"{"totalTokenCount":10}"#));
    assert_eq!(inconsistent.total_tokens, None);
    assert!(inconsistent.invalid_fields.total_tokens);
    let smaller = usage.observe(&parse(r#"{"promptTokenCount":0,"toolUsePromptTokenCount":0,"candidatesTokenCount":0,"thoughtsTokenCount":0}"#));
    assert_eq!(smaller.total_tokens, None);
    assert!(smaller.invalid_fields.total_tokens);
    usage.observe(&parse(r#"{"promptTokenCount":100,"toolUsePromptTokenCount":2,"candidatesTokenCount":20,"thoughtsTokenCount":3}"#));
    let tool_invalid = usage.observe(&parse(r#"{"toolUsePromptTokenCount":"bad"}"#));
    assert_eq!(tool_invalid.input_tokens, None);
    assert!(tool_invalid.invalid_fields.input_tokens);
    let prompt_only = usage.observe(&parse(r#"{"promptTokenCount":101}"#));
    assert_eq!(prompt_only.input_tokens, None);
    let overflow = usage.observe(&parse(
        r#"{"promptTokenCount":101,"toolUsePromptTokenCount":18446744073709551615}"#,
    ));
    assert_eq!(overflow.input_tokens, None);
    assert!(overflow.invalid_fields.input_tokens);
    let recovered = usage.observe(&parse(
        r#"{"promptTokenCount":101,"toolUsePromptTokenCount":0,"totalTokenCount":124}"#,
    ));
    assert_eq!(recovered.input_tokens, Some(101));
    assert_eq!(recovered.total_tokens, Some(124));
    assert!(!recovered.invalid_fields.any());
    let all_invalid = usage.observe(&Value::Null);
    assert!(all_invalid.invalid_fields.any());
    assert!(all_invalid.legacy_chunk().is_none());
}

#[test]
fn partial_component_updates_do_not_retain_contradictory_totals() {
    let parse = |text: &str| serde_json::from_str::<Value>(text).unwrap();
    for partial in [
        r#"{"candidatesTokenCount":30}"#,
        r#"{"thoughtsTokenCount":30}"#,
        r#"{"toolUsePromptTokenCount":101}"#,
    ] {
        let mut usage = GeminiProviderUsage::default();
        usage.observe(&parse(r#"{"promptTokenCount":100,"candidatesTokenCount":20,"thoughtsTokenCount":3,"totalTokenCount":123}"#));
        let next = usage.observe(&parse(partial));
        if partial.contains("toolUsePromptTokenCount") {
            assert_eq!(next.input_tokens, None);
            assert!(!next.invalid_fields.input_tokens);
        } else {
            assert_eq!(next.output_tokens, None);
            assert!(!next.invalid_fields.output_tokens);
        }
        assert_eq!(next.total_tokens, None);
        assert!(next.invalid_fields.total_tokens);
    }
    let mut usage = GeminiProviderUsage::default();
    usage.observe(&parse(
        r#"{"promptTokenCount":100,"toolUsePromptTokenCount":3}"#,
    ));
    let prompt_only = usage.observe(&parse(r#"{"promptTokenCount":101}"#));
    assert_eq!(prompt_only.input_tokens, None);
    assert!(!prompt_only.invalid_fields.input_tokens);
}

#[test]
fn empty_usage_metadata_does_not_emit_a_replacement() {
    let mut state = GeminiStreamState::default();
    let chunks =
        parse_with_provider_usage(&mut state, "", r#"{"candidates":[],"usageMetadata":{}}"#)
            .unwrap();
    assert!(!chunks.iter().any(|chunk| matches!(
        chunk,
        LLMChunk::ProviderUsageReplace(_) | LLMChunk::ProviderUsage { .. }
    )));
}

#[test]
fn component_overflow_invalidates_total_and_partial_frames_keep_floors() {
    let parse = |text: &str| serde_json::from_str::<Value>(text).unwrap();
    for frame in [
        r#"{"promptTokenCount":18446744073709551615,"toolUsePromptTokenCount":1,"totalTokenCount":18446744073709551615}"#,
        r#"{"candidatesTokenCount":18446744073709551615,"thoughtsTokenCount":1,"totalTokenCount":18446744073709551615}"#,
    ] {
        let snapshot = GeminiProviderUsage::default().observe(&parse(frame));
        assert_eq!(snapshot.total_tokens, None);
        assert!(snapshot.invalid_fields.total_tokens);
    }
    let mut usage = GeminiProviderUsage::default();
    usage.observe(&parse(
        r#"{"promptTokenCount":20,"candidatesTokenCount":20,"thoughtsTokenCount":3}"#,
    ));
    let output = usage.observe(&parse(r#"{"candidatesTokenCount":100}"#));
    assert_eq!(output.output_tokens, None);
    assert_eq!(output.output_floor, Some(100));
    let input = usage.observe(&parse(r#"{"toolUsePromptTokenCount":101}"#));
    assert_eq!(input.input_tokens, None);
    assert_eq!(input.input_floor, Some(101));
}

#[test]
fn nonterminal_content_frames_replace_and_invalidate_provider_usage() {
    let mut state = GeminiStreamState::default();
    let first = r#"{"candidates":[{"content":{"parts":[{"text":"a"}]}}],"usageMetadata":{"promptTokenCount":100,"cachedContentTokenCount":25,"candidatesTokenCount":20,"thoughtsTokenCount":3}}"#;
    let invalid = r#"{"candidates":[{"content":{"parts":[{"text":"b"}]}}],"usageMetadata":{"cachedContentTokenCount":-1,"candidatesTokenCount":41}}"#;
    let chunks = parse_with_provider_usage(&mut state, "", first).unwrap();
    assert!(chunks.iter().any(|chunk| matches!(
        chunk,
        LLMChunk::ProviderUsageReplace(snapshot)
            if snapshot.cache_read_input_tokens == Some(25)
                && snapshot.output_tokens == Some(23)
    )));
    let chunks = parse_with_provider_usage(&mut state, "", invalid).unwrap();
    assert!(chunks.iter().any(|chunk| matches!(
        chunk,
        LLMChunk::ProviderUsageReplace(snapshot)
            if snapshot.cache_read_input_tokens.is_none()
                && snapshot.invalid_fields.cache_read_input_tokens
                && snapshot.output_tokens.is_none()
                && snapshot.output_floor == Some(41)
    )));
    assert!(!chunks.iter().any(|chunk| matches!(
        chunk,
        LLMChunk::ProviderUsage { .. }
            | LLMChunk::CacheUsage { .. }
            | LLMChunk::UsageSummary { .. }
    )));
    let terminal = r#"{"candidates":[{"content":{"parts":[{"text":"c"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":100,"cachedContentTokenCount":5,"candidatesTokenCount":41,"thoughtsTokenCount":3}}"#;
    let chunks = parse_with_provider_usage(&mut state, "", terminal).unwrap();
    let cache_index = chunks
        .iter()
        .position(|chunk| {
            matches!(
                chunk,
                LLMChunk::CacheUsage {
                    cache_read_input_tokens: 5,
                    input_tokens: 95,
                    ..
                }
            )
        })
        .expect("terminal cache event");
    let summary_index = chunks
        .iter()
        .position(|chunk| {
            matches!(
                chunk,
                LLMChunk::UsageSummary {
                    output_tokens: 41,
                    thinking_tokens: 3
                }
            )
        })
        .expect("terminal summary event");
    assert!(cache_index < summary_index);
    assert!(chunks.iter().any(|chunk| matches!(
        chunk,
        LLMChunk::ProviderUsageReplace(snapshot)
            if snapshot.cache_read_input_tokens == Some(5)
                && snapshot.output_tokens == Some(44)
    )));
    let repeated = parse_with_provider_usage(&mut state, "", terminal).unwrap();
    assert!(!repeated.iter().any(|chunk| matches!(
        chunk,
        LLMChunk::CacheUsage { .. } | LLMChunk::UsageSummary { .. }
    )));
}

#[test]
fn rejected_content_frame_does_not_change_later_usage_snapshot() {
    let mut state = GeminiStreamState::default();
    parse_with_provider_usage(
        &mut state,
        "",
        r#"{"candidates":[],"usageMetadata":{"cachedContentTokenCount":25}}"#,
    )
    .unwrap();
    for invalid in [
        r#"{"usageMetadata":{"cachedContentTokenCount":99}}"#,
        r#"{"candidates":[{"content":{"parts":[{"functionCall":{"args":{}}}]}}],"usageMetadata":{"cachedContentTokenCount":99}}"#,
    ] {
        assert!(parse_with_provider_usage(&mut state, "", invalid).is_err());
    }
    let chunks = parse_with_provider_usage(
        &mut state,
        "",
        r#"{"candidates":[],"usageMetadata":{"promptTokenCount":100}}"#,
    )
    .unwrap();
    assert!(chunks.iter().any(|chunk| matches!(
        chunk,
        LLMChunk::ProviderUsageReplace(snapshot)
            if snapshot.cache_read_input_tokens == Some(25)
    )));
}

#[tokio::test]
async fn production_stream_delivers_gemini_provider_usage_at_eof() {
    use futures::StreamExt;
    let body = "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"done\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":100,\"cachedContentTokenCount\":25,\"candidatesTokenCount\":20,\"thoughtsTokenCount\":3,\"totalTokenCount\":123}}\n\n";
    let response = reqwest::Response::from(
        http::Response::builder()
            .status(200)
            .header("content-type", "text/event-stream")
            .body(body)
            .unwrap(),
    );
    let mut state = GeminiStreamState::default();
    let mut stream =
        crate::providers::common::sse::llm_stream_from_sse_multi(response, move |event, data| {
            parse_with_provider_usage(&mut state, event, data)
        });
    let mut chunks = Vec::new();
    while let Some(item) = stream.next().await {
        chunks.push(item.unwrap());
    }
    assert_eq!(
        chunks
            .iter()
            .filter(|chunk| matches!(chunk, LLMChunk::ProviderUsage { .. }))
            .count(),
        1
    );
    assert!(chunks.iter().any(|chunk| matches!(
        chunk,
        LLMChunk::ProviderUsage {
            input_tokens: Some(100),
            output_tokens: Some(23),
            reasoning_tokens: Some(3),
            cache_read_input_tokens: Some(25),
            total_tokens: Some(123),
            ..
        }
    )));
}

#[test]
fn provider_usage_normalizes_gemini_terminal_counts_without_double_counting() {
    let mut state = GeminiStreamState::default();
    let intermediate = r#"{"candidates":[{"content":{"parts":[{"text":"partial"}]}}],"usageMetadata":{"promptTokenCount":100,"candidatesTokenCount":5,"thoughtsTokenCount":1}}"#;
    let intermediate_chunks = parse_with_provider_usage(&mut state, "", intermediate).unwrap();
    assert!(intermediate_chunks.iter().any(|chunk| matches!(
        chunk,
        LLMChunk::ProviderUsageReplace(usage)
            if usage.input_tokens == Some(100) && usage.output_tokens == Some(6)
    )));
    assert!(!intermediate_chunks.iter().any(|chunk| matches!(
        chunk,
        LLMChunk::ProviderUsage { .. }
            | LLMChunk::CacheUsage { .. }
            | LLMChunk::UsageSummary { .. }
    )));
    let final_event = r#"{"candidates":[{"content":{"parts":[{"text":"done"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":100,"cachedContentTokenCount":0,"candidatesTokenCount":20,"thoughtsTokenCount":3,"totalTokenCount":123}}"#;
    for _ in 0..2 {
        let chunks = parse_with_provider_usage(&mut state, "", final_event).unwrap();
        assert!(chunks.iter().any(|chunk| matches!(
            chunk,
            LLMChunk::ProviderUsage {
                input_tokens: Some(100),
                output_tokens: Some(23),
                total_tokens: Some(123),
                reasoning_tokens: Some(3),
                cache_read_input_tokens: Some(0),
                cache_creation_input_tokens: None,
                cache_write_input_tokens: None,
            }
        )));
    }
}

#[test]
fn provider_usage_keeps_gemini_missing_zero_and_malformed_values_distinct() {
    let mut state = GeminiStreamState::default();
    let missing = r#"{"candidates":[],"usageMetadata":{"promptTokenCount":100,"cachedContentTokenCount":0,"candidatesTokenCount":20}}"#;
    let chunks = parse_with_provider_usage(&mut state, "", missing).unwrap();
    assert!(chunks.iter().any(|chunk| matches!(
        chunk,
        LLMChunk::ProviderUsage {
            input_tokens: Some(100),
            output_tokens: None,
            reasoning_tokens: None,
            cache_read_input_tokens: Some(0),
            total_tokens: None,
            ..
        }
    )));
    let malformed = r#"{"candidates":[],"usageMetadata":{"promptTokenCount":100,"toolUsePromptTokenCount":3,"candidatesTokenCount":20,"thoughtsTokenCount":5,"totalTokenCount":10}}"#;
    let mut state = GeminiStreamState::default();
    let chunks = parse_with_provider_usage(&mut state, "", malformed).unwrap();
    assert!(chunks.iter().any(|chunk| matches!(
        chunk,
        LLMChunk::ProviderUsage {
            input_tokens: Some(103),
            output_tokens: Some(25),
            reasoning_tokens: Some(5),
            total_tokens: None,
            cache_read_input_tokens: None,
            ..
        }
    )));
    let overflow = r#"{"candidates":[],"usageMetadata":{"promptTokenCount":0,"candidatesTokenCount":18446744073709551615,"thoughtsTokenCount":1,"totalTokenCount":18446744073709551615}}"#;
    let mut state = GeminiStreamState::default();
    let chunks = parse_with_provider_usage(&mut state, "", overflow).unwrap();
    assert!(chunks.iter().any(|chunk| matches!(
        chunk,
        LLMChunk::ProviderUsage {
            input_tokens: Some(0),
            output_tokens: None,
            reasoning_tokens: Some(1),
            total_tokens: None,
            ..
        }
    )));
}

async fn collect_sse_body(sse_body: String) -> Vec<LLMChunk> {
    use crate::providers::common::sse::llm_stream_from_sse_multi;
    use futures::StreamExt;

    let response = reqwest::Response::from(
        http::Response::builder()
            .status(200)
            .header("content-type", "text/event-stream")
            .body(sse_body)
            .expect("http response"),
    );

    let mut state = GeminiStreamState::default();
    let mut stream = llm_stream_from_sse_multi(response, move |event, data| {
        parse_gemini_sse_event(&mut state, event, data)
    });

    let mut chunks = Vec::new();
    while let Some(item) = stream.next().await {
        chunks.push(item.expect("chunk"));
    }
    chunks
}

async fn collect_single_sse_event(payload: &str) -> Vec<LLMChunk> {
    collect_sse_body(format!("data: {payload}\n\n")).await
}

#[test]
fn parse_text_chunk() {
    let mut state = GeminiStreamState::default();
    let data = r#"{"candidates":[{"content":{"parts":[{"text":"Hello"}],"role":"model"}}]}"#;

    let chunks = parse_gemini_sse_event(&mut state, "", data).unwrap();
    assert_eq!(chunks.len(), 1);

    match &chunks[0] {
        LLMChunk::Token(text) => assert_eq!(text, "Hello"),
        other => panic!("expected LLMChunk::Token, got {:?}", other),
    }
}

#[test]
fn parse_thought_text_chunk_emits_reasoning_token() {
    let mut state = GeminiStreamState::default();
    let data = r#"{"candidates":[{"content":{"parts":[{"thought":true,"text":"Thinking..."}],"role":"model"}}]}"#;

    let chunks = parse_gemini_sse_event(&mut state, "", data).unwrap();
    assert_eq!(chunks.len(), 1);

    match &chunks[0] {
        LLMChunk::ReasoningToken(text) => assert_eq!(text, "Thinking..."),
        other => panic!("expected LLMChunk::ReasoningToken, got {:?}", other),
    }
    assert!(state.observed_thinking_signal);
    assert_eq!(state.thinking_parts_count, 1);
}

#[test]
fn parse_multiple_function_calls_in_one_chunk() {
    // Parallel tool calls: a single chunk with two functionCall parts must
    // yield BOTH, not just parts[0]. Regression for the parts[0]-only bug.
    let mut state = GeminiStreamState::default();
    let data = r#"{"candidates":[{"content":{"parts":[{"functionCall":{"name":"get_weather","args":{"city":"SF"}}},{"functionCall":{"name":"get_time","args":{"tz":"UTC"}}}],"role":"model"}}]}"#;

    let chunks = parse_gemini_sse_event(&mut state, "", data).unwrap();
    let tool_calls: Vec<_> = chunks
        .iter()
        .flat_map(|c| match c {
            LLMChunk::ToolCalls(tcs) => tcs.clone(),
            _ => Vec::new(),
        })
        .collect();
    assert_eq!(tool_calls.len(), 2, "both parallel tool calls must survive");
    assert_eq!(tool_calls[0].function.name, "get_weather");
    assert_eq!(tool_calls[1].function.name, "get_time");
    assert_ne!(
        tool_calls[0].id, tool_calls[1].id,
        "tool ids must be distinct"
    );
}

#[test]
fn parse_multipart_text_and_function_call() {
    // A chunk carrying both a text part and a functionCall part must emit
    // both, not silently drop the trailing part.
    let mut state = GeminiStreamState::default();
    let data = r#"{"candidates":[{"content":{"parts":[{"text":"Let me check"},{"functionCall":{"name":"search","args":{"q":"rust"}}}],"role":"model"}}]}"#;

    let chunks = parse_gemini_sse_event(&mut state, "", data).unwrap();
    let has_token = chunks
        .iter()
        .any(|c| matches!(c, LLMChunk::Token(t) if t.as_str() == "Let me check"));
    let tool_calls: Vec<_> = chunks
        .iter()
        .flat_map(|c| match c {
            LLMChunk::ToolCalls(tcs) => tcs.clone(),
            _ => Vec::new(),
        })
        .collect();
    assert!(has_token, "the text part must survive");
    assert_eq!(tool_calls.len(), 1);
    assert_eq!(tool_calls[0].function.name, "search");
}

#[test]
fn parse_final_text_with_usage_preserves_all_chunks() {
    let mut state = GeminiStreamState::default();
    let data = r#"{"candidates":[{"content":{"parts":[{"text":"Hello "},{"text":"world"}],"role":"model"},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":42,"thoughtsTokenCount":7,"totalTokenCount":59}}"#;

    let chunks = parse_gemini_sse_event(&mut state, "", data).unwrap();
    assert_eq!(chunks.len(), 3, "text + usage chunks: {chunks:?}");
    assert!(
        matches!(&chunks[0], LLMChunk::Token(text) if text == "Hello "),
        "first text part must be preserved: {chunks:?}"
    );
    assert!(
        matches!(&chunks[1], LLMChunk::Token(text) if text == "world"),
        "second text part must be preserved: {chunks:?}"
    );
    match &chunks[2] {
        LLMChunk::UsageSummary {
            output_tokens,
            thinking_tokens,
        } => {
            assert_eq!(*output_tokens, 42);
            assert_eq!(*thinking_tokens, 7);
        }
        other => panic!("expected UsageSummary after text, got {other:?}"),
    }
}

#[test]
fn parse_final_tool_calls_with_usage_preserves_all_chunks() {
    let mut state = GeminiStreamState::default();
    let data = r#"{"candidates":[{"content":{"parts":[{"functionCall":{"name":"get_weather","args":{"city":"SF"}}},{"functionCall":{"name":"get_time","args":{"tz":"UTC"}}}],"role":"model"},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":4,"thoughtsTokenCount":1,"totalTokenCount":15}}"#;

    let chunks = parse_gemini_sse_event(&mut state, "", data).unwrap();
    assert_eq!(chunks.len(), 2, "tools + usage chunks: {chunks:?}");
    match &chunks[0] {
        LLMChunk::ToolCalls(calls) => {
            assert_eq!(calls.len(), 2);
            assert_eq!(calls[0].function.name, "get_weather");
            assert_eq!(calls[1].function.name, "get_time");
        }
        other => panic!("expected ToolCalls before usage, got {other:?}"),
    }
    match &chunks[1] {
        LLMChunk::UsageSummary {
            output_tokens,
            thinking_tokens,
        } => {
            assert_eq!(*output_tokens, 4);
            assert_eq!(*thinking_tokens, 1);
        }
        other => panic!("expected UsageSummary after tools, got {other:?}"),
    }
}

#[test]
fn parse_final_content_cache_and_usage_has_deterministic_emit_once_order() {
    let mut state = GeminiStreamState::default();
    let data = r#"{"candidates":[{"content":{"parts":[{"text":"done"}],"role":"model"},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":1000,"candidatesTokenCount":42,"thoughtsTokenCount":7,"cachedContentTokenCount":555,"totalTokenCount":1049}}"#;

    let chunks = parse_gemini_sse_event(&mut state, "", data).unwrap();
    assert_eq!(
        chunks.len(),
        3,
        "content + cache + usage chunks: {chunks:?}"
    );
    assert!(
        matches!(&chunks[0], LLMChunk::Token(text) if text == "done"),
        "content must be first: {chunks:?}"
    );
    match &chunks[1] {
        LLMChunk::CacheUsage {
            cache_read_input_tokens,
            ..
        } => assert_eq!(*cache_read_input_tokens, 555),
        other => panic!("expected CacheUsage after content, got {other:?}"),
    }
    match &chunks[2] {
        LLMChunk::UsageSummary {
            output_tokens,
            thinking_tokens,
        } => {
            assert_eq!(*output_tokens, 42);
            assert_eq!(*thinking_tokens, 7);
        }
        other => panic!("expected UsageSummary after cache usage, got {other:?}"),
    }

    // Repeated cumulative metadata must not double count, while new content
    // from the repeated event must still be delivered.
    let repeated = r#"{"candidates":[{"content":{"parts":[{"text":"epilogue"}],"role":"model"},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":1000,"candidatesTokenCount":42,"thoughtsTokenCount":7,"cachedContentTokenCount":555,"totalTokenCount":1049}}"#;
    let repeated_chunks = parse_gemini_sse_event(&mut state, "", repeated).unwrap();
    assert_eq!(
        repeated_chunks.len(),
        1,
        "cumulative metadata must be emit-once: {repeated_chunks:?}"
    );
    assert!(
        matches!(&repeated_chunks[0], LLMChunk::Token(text) if text == "epilogue"),
        "repeated usage metadata must not displace content: {repeated_chunks:?}"
    );
}

#[test]
fn parse_usage_metadata_emitted_once() {
    for (usage, expected_thinking) in [
        (
            serde_json::json!({"promptTokenCount":10,"candidatesTokenCount":42,"thoughtsTokenCount":7,"totalTokenCount":59}),
            7,
        ),
        (
            serde_json::json!({"promptTokenCount":10,"candidatesTokenCount":42,"totalTokenCount":52}),
            0,
        ),
    ] {
        let mut state = GeminiStreamState::default();
        let data = serde_json::json!({"candidates":[], "usageMetadata":usage}).to_string();
        let chunks = parse_gemini_sse_event(&mut state, "", &data).unwrap();
        assert!(
            matches!(chunks.as_slice(), [LLMChunk::UsageSummary {output_tokens:42,thinking_tokens}] if *thinking_tokens == expected_thinking),
            "{chunks:?}"
        );
        assert!(parse_gemini_sse_event(&mut state, "", &data)
            .unwrap()
            .is_empty());
    }
}

#[test]
fn parse_usage_metadata_preserves_cache_usage() {
    // A final chunk can carry BOTH a prompt-cache hit and output/thinking
    // usage. Gemini folds them into one `usageMetadata`, so BOTH must be
    // delivered from this single parse call — Gemini's stream sends no
    // [DONE], so there is no later call on which a deferred chunk could
    // surface (issue #27). CacheUsage comes first, UsageSummary second.
    let mut state = GeminiStreamState::default();
    let data = r#"{"candidates":[],"usageMetadata":{"promptTokenCount":1000,"candidatesTokenCount":42,"thoughtsTokenCount":7,"cachedContentTokenCount":555,"totalTokenCount":1042}}"#;

    let chunks = parse_gemini_sse_event(&mut state, "", data).unwrap();
    assert_eq!(
        chunks.len(),
        2,
        "expected cache + usage chunks, got {:?}",
        chunks
    );

    match &chunks[0] {
        LLMChunk::CacheUsage {
            cache_read_input_tokens,
            ..
        } => assert_eq!(*cache_read_input_tokens, 555),
        other => panic!("expected LLMChunk::CacheUsage first, got {:?}", other),
    }
    match &chunks[1] {
        LLMChunk::UsageSummary {
            output_tokens,
            thinking_tokens,
        } => {
            assert_eq!(*output_tokens, 42);
            assert_eq!(*thinking_tokens, 7);
        }
        other => panic!("expected LLMChunk::UsageSummary second, got {:?}", other),
    }

    // A second identical chunk must not re-emit either piece.
    let second = parse_gemini_sse_event(&mut state, "", data).unwrap();
    assert!(
        second.is_empty(),
        "cache + usage must each be emitted only once; got {:?}",
        second
    );
}

/// Real-world Gemini termination: the final chunk carries BOTH a
/// prompt-cache hit and output/thinking usage, then the connection CLOSES
/// — `streamGenerateContent?alt=sse` sends no `[DONE]` sentinel and no
/// further event. This drives the SSE stream the way `consume.rs` does
/// (pull every chunk until the stream is exhausted, with NO synthetic
/// trailing event) and asserts that BOTH cache reporting AND the usage
/// summary actually reach the consumer (issue #27 regression guard).
#[tokio::test]
async fn final_cache_usage_delivered_when_stream_ends_without_done() {
    use crate::providers::common::sse::llm_stream_from_sse_multi;
    use futures::StreamExt;

    let payload = r#"{"candidates":[],"usageMetadata":{"promptTokenCount":1000,"candidatesTokenCount":42,"thoughtsTokenCount":7,"cachedContentTokenCount":555,"totalTokenCount":1042}}"#;
    // One final event, then the body ends — exactly how Gemini closes the
    // connection, with no trailing `data: [DONE]`.
    let sse_body = format!("data: {payload}\n\n");

    let response = reqwest::Response::from(
        http::Response::builder()
            .status(200)
            .header("content-type", "text/event-stream")
            .body(sse_body)
            .expect("http response"),
    );

    let mut state = GeminiStreamState::default();
    let mut stream = llm_stream_from_sse_multi(response, move |event, data| {
        parse_gemini_sse_event(&mut state, event, data)
    });

    // Pull until exhausted — no extra trailing event injected.
    let mut chunks = Vec::new();
    while let Some(item) = stream.next().await {
        chunks.push(item.expect("chunk"));
    }

    assert_eq!(
        chunks.len(),
        2,
        "cache + usage must both be delivered on stream close; got {:?}",
        chunks
    );
    match &chunks[0] {
        LLMChunk::CacheUsage {
            cache_read_input_tokens,
            ..
        } => assert_eq!(*cache_read_input_tokens, 555),
        other => panic!("expected CacheUsage first, got {:?}", other),
    }
    match &chunks[1] {
        LLMChunk::UsageSummary {
            output_tokens,
            thinking_tokens,
        } => {
            assert_eq!(*output_tokens, 42);
            assert_eq!(*thinking_tokens, 7);
        }
        other => panic!("expected UsageSummary second, got {:?}", other),
    }
}

/// Non-cached Gemini termination: the final chunk carries only output/
/// thinking usage (no `cachedContentTokenCount`), then the connection
/// closes. A single UsageSummary must still be delivered (issue #27).
#[tokio::test]
async fn final_usage_delivered_when_stream_ends_without_cache() {
    use crate::providers::common::sse::llm_stream_from_sse_multi;
    use futures::StreamExt;

    let payload = r#"{"candidates":[],"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":42,"thoughtsTokenCount":7,"totalTokenCount":59}}"#;
    let sse_body = format!("data: {payload}\n\n");

    let response = reqwest::Response::from(
        http::Response::builder()
            .status(200)
            .header("content-type", "text/event-stream")
            .body(sse_body)
            .expect("http response"),
    );

    let mut state = GeminiStreamState::default();
    let mut stream = llm_stream_from_sse_multi(response, move |event, data| {
        parse_gemini_sse_event(&mut state, event, data)
    });

    let mut chunks = Vec::new();
    while let Some(item) = stream.next().await {
        chunks.push(item.expect("chunk"));
    }

    assert_eq!(chunks.len(), 1, "got {:?}", chunks);
    match &chunks[0] {
        LLMChunk::UsageSummary {
            output_tokens,
            thinking_tokens,
        } => {
            assert_eq!(*output_tokens, 42);
            assert_eq!(*thinking_tokens, 7);
        }
        other => panic!("expected UsageSummary, got {:?}", other),
    }
}

#[tokio::test]
async fn final_text_and_usage_delivered_when_stream_ends_without_done() {
    let payload = r#"{"candidates":[{"content":{"parts":[{"text":"Hello "},{"text":"world"}],"role":"model"},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":42,"thoughtsTokenCount":7,"totalTokenCount":59}}"#;

    let chunks = collect_single_sse_event(payload).await;
    assert_eq!(chunks.len(), 3, "text + usage on stream close: {chunks:?}");
    assert!(matches!(&chunks[0], LLMChunk::Token(text) if text == "Hello "));
    assert!(matches!(&chunks[1], LLMChunk::Token(text) if text == "world"));
    assert!(matches!(
        chunks[2],
        LLMChunk::UsageSummary {
            output_tokens: 42,
            thinking_tokens: 7
        }
    ));
}

#[tokio::test]
async fn final_tool_calls_and_usage_delivered_when_stream_ends_without_done() {
    let payload = r#"{"candidates":[{"content":{"parts":[{"functionCall":{"name":"get_weather","args":{"city":"SF"}}},{"functionCall":{"name":"get_time","args":{"tz":"UTC"}}}],"role":"model"},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":4,"thoughtsTokenCount":1,"totalTokenCount":15}}"#;

    let chunks = collect_single_sse_event(payload).await;
    assert_eq!(chunks.len(), 2, "tools + usage on stream close: {chunks:?}");
    match &chunks[0] {
        LLMChunk::ToolCalls(calls) => {
            assert_eq!(calls.len(), 2);
            assert_eq!(calls[0].function.name, "get_weather");
            assert_eq!(calls[1].function.name, "get_time");
        }
        other => panic!("expected ToolCalls before usage, got {other:?}"),
    }
    assert!(matches!(
        chunks[1],
        LLMChunk::UsageSummary {
            output_tokens: 4,
            thinking_tokens: 1
        }
    ));
}

#[tokio::test]
async fn final_content_cache_and_usage_delivered_when_stream_ends_without_done() {
    let payload = r#"{"candidates":[{"content":{"parts":[{"text":"done"}],"role":"model"},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":1000,"candidatesTokenCount":42,"thoughtsTokenCount":7,"cachedContentTokenCount":555,"totalTokenCount":1049}}"#;

    let chunks = collect_single_sse_event(payload).await;
    assert_eq!(
        chunks.len(),
        3,
        "content + cache + usage on stream close: {chunks:?}"
    );
    assert!(matches!(&chunks[0], LLMChunk::Token(text) if text == "done"));
    assert!(matches!(
        chunks[1],
        LLMChunk::CacheUsage {
            cache_read_input_tokens: 555,
            ..
        }
    ));
    assert!(matches!(
        chunks[2],
        LLMChunk::UsageSummary {
            output_tokens: 42,
            thinking_tokens: 7
        }
    ));
}

#[tokio::test]
async fn cumulative_usage_waits_for_terminal_content_event_without_done() {
    // Gemini may attach monotonically cumulative usageMetadata to every
    // content event. The first event has no finishReason and the second has
    // an explicitly empty one: both are non-terminal and must preserve
    // semantic chunks without consuming their partial 50/100-token totals.
    // The final OTHER reason proves every non-empty finishReason is terminal,
    // not just STOP/MAX_TOKENS. The body then closes without [DONE].
    let sse_body = concat!(
        "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"alpha\"}],\"role\":\"model\"}}],\"usageMetadata\":{\"promptTokenCount\":1000,\"candidatesTokenCount\":50,\"thoughtsTokenCount\":3,\"cachedContentTokenCount\":10,\"totalTokenCount\":1053}}\n",
        "\n",
        "data: {\"candidates\":[{\"content\":{\"parts\":[{\"thought\":true,\"text\":\"plan\"},{\"functionCall\":{\"name\":\"search\",\"args\":{\"q\":\"rust\"}}}],\"role\":\"model\"},\"finishReason\":\"\"}],\"usageMetadata\":{\"promptTokenCount\":1000,\"candidatesTokenCount\":100,\"thoughtsTokenCount\":8,\"cachedContentTokenCount\":20,\"totalTokenCount\":1108}}\n",
        "\n",
        "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"omega\"}],\"role\":\"model\"},\"finishReason\":\"OTHER\"}],\"usageMetadata\":{\"promptTokenCount\":1000,\"candidatesTokenCount\":253,\"thoughtsTokenCount\":17,\"cachedContentTokenCount\":55,\"totalTokenCount\":1270}}\n",
        "\n",
    );

    let chunks = collect_sse_body(sse_body.to_string()).await;
    assert_eq!(
        chunks.len(),
        6,
        "only final cumulative usage should be emitted: {chunks:?}"
    );
    assert!(matches!(&chunks[0], LLMChunk::Token(text) if text == "alpha"));
    assert!(matches!(
        &chunks[1],
        LLMChunk::ReasoningToken(text) if text == "plan"
    ));
    match &chunks[2] {
        LLMChunk::ToolCalls(calls) => {
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].function.name, "search");
        }
        other => panic!("expected intermediate ToolCalls, got {other:?}"),
    }
    assert!(matches!(&chunks[3], LLMChunk::Token(text) if text == "omega"));
    match &chunks[4] {
        LLMChunk::CacheUsage {
            cache_read_input_tokens,
            ..
        } => assert_eq!(
            *cache_read_input_tokens, 55,
            "partial cache totals must not suppress the final total"
        ),
        other => panic!("expected final CacheUsage after all content, got {other:?}"),
    }
    match &chunks[5] {
        LLMChunk::UsageSummary {
            output_tokens,
            thinking_tokens,
        } => {
            assert_eq!(
                *output_tokens, 253,
                "partial output totals must not suppress the final total"
            );
            assert_eq!(*thinking_tokens, 17);
        }
        other => panic!("expected final UsageSummary after cache usage, got {other:?}"),
    }
}

#[test]
fn parse_empty_data_returns_none() {
    let mut state = GeminiStreamState::default();
    let chunks = parse_gemini_sse_event(&mut state, "", "").unwrap();
    assert!(chunks.is_empty());
}

#[test]
fn parse_done_signal() {
    for data in ["[DONE]", "   [DONE]   "] {
        let mut state = GeminiStreamState::default();
        let chunks = parse_gemini_sse_event(&mut state, "", data).unwrap();
        assert!(matches!(chunks.as_slice(), [LLMChunk::Done]), "{chunks:?}");
    }
}

#[test]
fn parse_empty_candidates_returns_none() {
    let mut state = GeminiStreamState::default();
    let data = r#"{"candidates":[]}"#;

    let chunks = parse_gemini_sse_event(&mut state, "", data).unwrap();
    assert!(chunks.is_empty());
}

#[test]
fn parse_missing_content_returns_none() {
    let mut state = GeminiStreamState::default();
    let data = r#"{"candidates":[{"finishReason":"STOP"}]}"#;

    let chunks = parse_gemini_sse_event(&mut state, "", data).unwrap();
    assert!(chunks.is_empty());
}

#[test]
fn parse_error_response() {
    let mut state = GeminiStreamState::default();
    let data = r#"{"error":{"message":"API key invalid","code":401}}"#;

    let result = parse_gemini_sse_event(&mut state, "", data);
    assert!(result.is_err());
    let err_msg = result.unwrap_err().to_string();
    assert!(err_msg.contains("API key invalid"));
}

#[test]
fn parse_invalid_json() {
    let mut state = GeminiStreamState::default();
    let data = "{invalid json}";

    let result = parse_gemini_sse_event(&mut state, "", data);
    assert!(result.is_err());
}

#[test]
fn benign_null_error_marker_does_not_abort_stream() {
    // Some gateways emit `{"error": null}` (or ""/{}) as a NO-error marker.
    // It must not surface as an API error or abort the stream (#99).
    for data in [
        r#"{"error":null}"#,
        r#"{"error":""}"#,
        r#"{"error":{}}"#,
        r#"{"error":[]}"#,
    ] {
        let mut state = GeminiStreamState::default();
        let result = parse_gemini_sse_event(&mut state, "", data);
        assert!(
            result.is_ok(),
            "benign no-error marker {data:?} must not error, got {result:?}"
        );
        assert!(
            result.unwrap().is_empty(),
            "benign marker {data:?} yields no chunks"
        );
    }
}

#[test]
fn null_error_marker_alongside_content_still_parses_content() {
    // The marker rides on an otherwise-normal chunk: the content is parsed,
    // the null error is ignored.
    let mut state = GeminiStreamState::default();
    let data = r#"{"error":null,"candidates":[{"content":{"parts":[{"text":"hello"}]}}]}"#;

    let chunks = parse_gemini_sse_event(&mut state, "", data).unwrap();
    assert!(
        chunks
            .iter()
            .any(|c| matches!(c, LLMChunk::Token(t) if t == "hello")),
        "content alongside a null error marker is still parsed: {chunks:?}"
    );
}

#[test]
fn missing_candidates_without_error_key_still_errors() {
    // A genuinely malformed chunk (no candidates AND no error key) must still
    // surface an error — the #99 no-op path is only for benign markers.
    let mut state = GeminiStreamState::default();
    let data = r#"{"usageMetadata":{"totalTokenCount":5}}"#;

    let result = parse_gemini_sse_event(&mut state, "", data);
    assert!(
        result.is_err(),
        "missing candidates with no error key is malformed, got {result:?}"
    );
}

#[test]
fn parse_multipart_text_accumulates() {
    let mut state = GeminiStreamState::default();

    // First chunk
    let data1 = r#"{"candidates":[{"content":{"parts":[{"text":"Hello "}],"role":"model"}}]}"#;
    let chunks1 = parse_gemini_sse_event(&mut state, "", data1).unwrap();
    assert_eq!(chunks1.len(), 1);
    match &chunks1[0] {
        LLMChunk::Token(text) => assert_eq!(text, "Hello "),
        other => panic!("expected LLMChunk::Token, got {:?}", other),
    }

    // Second chunk
    let data2 = r#"{"candidates":[{"content":{"parts":[{"text":"world!"}],"role":"model"}}]}"#;
    let chunks2 = parse_gemini_sse_event(&mut state, "", data2).unwrap();
    assert_eq!(chunks2.len(), 1);
    match &chunks2[0] {
        LLMChunk::Token(text) => assert_eq!(text, "world!"),
        other => panic!("expected LLMChunk::Token, got {:?}", other),
    }
}

#[test]
fn multiple_function_calls_get_unique_ids() {
    let mut state = GeminiStreamState::default();
    let mut ids = std::collections::HashSet::new();
    for (name, args) in [
        ("search", serde_json::json!({"q":"test"})),
        ("read", serde_json::json!({})),
        ("get_time", serde_json::json!({})),
    ] {
        let data = serde_json::json!({"candidates":[{"content":{"parts":[{"functionCall":{"name":name,"args":args}}],"role":"model"}}]}).to_string();
        let chunks = parse_gemini_sse_event(&mut state, "", &data).unwrap();
        let [LLMChunk::ToolCalls(calls)] = chunks.as_slice() else {
            panic!("expected one tool chunk: {chunks:?}")
        };
        assert_eq!(calls.len(), 1);
        let call = &calls[0];
        assert_eq!(call.function.name, name);
        assert_eq!(call.function.arguments, args.to_string());
        assert!(call.id.starts_with("gemini_"));
        assert!(
            ids.insert(call.id.clone()),
            "duplicate tool id: {}",
            call.id
        );
    }
}
