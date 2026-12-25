use crate::types::LLMChunk;

#[tokio::test]
async fn http_eof_preserves_reported_usage_without_inventing_message_stop() {
    use futures::StreamExt;
    use std::sync::{Arc, Mutex};

    let start = "event: message_start\ndata: {\"message\":{\"usage\":{\"input_tokens\":10,\"cache_creation_input_tokens\":0,\"cache_read_input_tokens\":3,\"output_tokens\":1}}}\n\n";
    let delta = "event: message_delta\ndata: {\"usage\":{\"output_tokens\":7}}\n\n";
    let invalid = "event: message_delta\ndata: {\"usage\":{\"cache_read_input_tokens\":-1,\"output_tokens\":0}}\n\n";
    let stop = "event: message_stop\ndata: {}\n\n";
    for (body, expected, done_count) in [
        (
            format!("{start}{delta}"),
            Some((Some(13), Some(7), Some(3))),
            0,
        ),
        (start.to_owned(), Some((Some(13), None, Some(3))), 0),
        (format!("{start}{invalid}"), Some((None, Some(0), None)), 0),
        (
            format!("{start}{delta}{stop}"),
            Some((Some(13), Some(7), Some(3))),
            1,
        ),
        (String::new(), None, 0),
        ("event: ping\ndata: {}\n\n".into(), None, 0),
    ] {
        let response = reqwest::Response::from(
            http::Response::builder()
                .header("content-type", "text/event-stream")
                .body(body)
                .unwrap(),
        );
        let mut stream = super::anthropic_response_stream(
            response,
            Arc::new(Mutex::new(super::AnthropicStreamState::default())),
        );
        let mut snapshots = Vec::new();
        let mut observed_done = 0;
        while let Some(chunk) = stream.next().await {
            match chunk.unwrap() {
                LLMChunk::ProviderUsage {
                    input_tokens,
                    output_tokens,
                    cache_read_input_tokens,
                    cache_creation_input_tokens,
                    ..
                } => {
                    assert_eq!(observed_done, 0);
                    assert_eq!(cache_creation_input_tokens, Some(0));
                    snapshots.push((input_tokens, output_tokens, cache_read_input_tokens));
                }
                LLMChunk::Done => observed_done += 1,
                _ => {}
            }
        }
        assert_eq!(snapshots, expected.into_iter().collect::<Vec<_>>());
        assert_eq!(observed_done, done_count);
    }
}

#[tokio::test]
async fn production_stream_delivers_anthropic_usage_before_done() {
    use futures::StreamExt;
    let body = concat!(
        "event: message_start\ndata: {\"message\":{\"usage\":{\"input_tokens\":10,\"cache_creation_input_tokens\":2,\"cache_read_input_tokens\":3}}}\n\n",
        "event: message_delta\ndata: {\"usage\":{\"output_tokens\":7}}\n\n",
        "event: message_stop\ndata: {}\n\n",
    );
    let response = reqwest::Response::from(
        http::Response::builder()
            .status(200)
            .header("content-type", "text/event-stream")
            .body(body)
            .unwrap(),
    );
    let mut state = super::AnthropicStreamState::default();
    let mut stream =
        crate::providers::common::sse::llm_stream_from_sse_multi(response, move |event, data| {
            super::parse_anthropic_sse_event_multi(&mut state, event, data)
        });
    let mut chunks = Vec::new();
    while let Some(item) = stream.next().await {
        chunks.push(item.unwrap());
    }
    let usage = chunks
        .iter()
        .position(|chunk| {
            matches!(
                chunk,
                LLMChunk::ProviderUsage {
                    input_tokens: Some(15),
                    output_tokens: Some(7),
                    cache_creation_input_tokens: Some(2),
                    cache_read_input_tokens: Some(3),
                    ..
                }
            )
        })
        .expect("provider snapshot");
    let done = chunks
        .iter()
        .position(|chunk| matches!(chunk, LLMChunk::Done))
        .expect("terminal event");
    assert!(usage < done);
}

#[test]
fn terminal_usage_preserves_anthropic_components_and_emits_once() {
    let mut state = super::AnthropicStreamState::default();
    let start = r#"{"message":{"usage":{"input_tokens":17,"cache_creation_input_tokens":1370,"cache_read_input_tokens":0,"output_tokens":1}}}"#;
    let delta = r#"{"usage":{"output_tokens":874,"output_tokens_details":{"thinking_tokens":24}}}"#;
    for (event, data) in [("message_start", start), ("message_delta", delta)] {
        let chunks = super::parse_anthropic_sse_event_multi(&mut state, event, data).unwrap();
        assert!(!chunks
            .iter()
            .any(|chunk| matches!(chunk, LLMChunk::ProviderUsage { .. })));
    }
    let chunks = super::parse_anthropic_sse_event_multi(&mut state, "message_stop", "{}").unwrap();
    assert!(chunks.iter().any(|chunk| matches!(
        chunk,
        LLMChunk::ProviderUsage {
            input_tokens: Some(1387),
            output_tokens: Some(874),
            reasoning_tokens: Some(24),
            cache_creation_input_tokens: Some(1370),
            cache_read_input_tokens: Some(0),
            cache_write_input_tokens: None,
            total_tokens: None,
        }
    )));
    let repeated =
        super::parse_anthropic_sse_event_multi(&mut state, "message_stop", "{}").unwrap();
    assert!(!repeated
        .iter()
        .any(|chunk| matches!(chunk, LLMChunk::ProviderUsage { .. })));
}

#[tokio::test]
async fn interrupted_usage_flushes_once_before_transport_error() {
    use futures::StreamExt;
    use std::sync::{Arc, Mutex};

    for (delta, expected_input, expected_read) in [
        (r#"{"usage":{"output_tokens":7}}"#, Some(15), Some(3)),
        (
            r#"{"usage":{"output_tokens":7,"cache_read_input_tokens":-1}}"#,
            None,
            None,
        ),
    ] {
        let state = Arc::new(Mutex::new(super::AnthropicStreamState::default()));
        {
            let mut state = state.lock().unwrap();
            super::parse_anthropic_sse_event_multi(
                &mut state,
                "message_start",
                r#"{"message":{"usage":{"input_tokens":10,"cache_creation_input_tokens":2,"cache_read_input_tokens":3}}}"#,
            )
            .unwrap();
            super::parse_anthropic_sse_event_multi(&mut state, "message_delta", delta).unwrap();
        }
        let upstream: super::LLMStream = Box::pin(futures::stream::iter(vec![Err(
            super::LLMError::Stream("synthetic interruption".into()),
        )]));
        let mut stream = super::finish_anthropic_stream(upstream, state);
        assert!(matches!(
            stream.next().await.unwrap().unwrap(),
            LLMChunk::ProviderUsage {
                input_tokens,
                output_tokens: Some(7),
                cache_creation_input_tokens: Some(2),
                cache_read_input_tokens,
                ..
            } if input_tokens == expected_input && cache_read_input_tokens == expected_read
        ));
        assert!(matches!(
            stream.next().await.unwrap(),
            Err(super::LLMError::Stream(message)) if message == "synthetic interruption"
        ));
        assert!(stream.next().await.is_none());
    }
}

#[tokio::test]
async fn sse_body_error_flushes_reported_usage_before_error() {
    use bytes::Bytes;
    use futures::StreamExt;
    use std::sync::{Arc, Mutex};

    let sse = concat!(
        "event: message_start\ndata: {\"message\":{\"usage\":{\"input_tokens\":10,\"cache_creation_input_tokens\":0,\"cache_read_input_tokens\":3}}}\n\n",
        "event: message_delta\ndata: {\"usage\":{\"output_tokens\":7}}\n\n",
    );
    let parts = vec![
        Ok(Bytes::from(sse)),
        Err(std::io::Error::other("synthetic body interruption")),
    ];
    let body_stream = futures::stream::unfold(parts.into_iter(), |mut parts| async move {
        tokio::task::yield_now().await;
        parts.next().map(|part| (part, parts))
    });
    let response = reqwest::Response::from(
        http::Response::builder()
            .status(200)
            .header("content-type", "text/event-stream")
            .body(reqwest::Body::wrap_stream(body_stream))
            .unwrap(),
    );
    let state = Arc::new(Mutex::new(super::AnthropicStreamState::default()));
    let mut stream = super::anthropic_response_stream(response, state);
    let mut usage_count = 0;
    let mut saw_error = false;
    while let Some(item) = stream.next().await {
        match item {
            Ok(LLMChunk::ProviderUsage {
                input_tokens: Some(13),
                output_tokens: Some(7),
                cache_creation_input_tokens: Some(0),
                cache_read_input_tokens: Some(3),
                ..
            }) => {
                assert!(!saw_error);
                usage_count += 1;
            }
            Err(_) => {
                assert!(!saw_error);
                assert_eq!(usage_count, 1);
                saw_error = true;
            }
            _ => {}
        }
    }
    assert!(saw_error);
    assert_eq!(usage_count, 1);
}

#[test]
fn terminal_usage_does_not_infer_missing_or_overflowing_input() {
    for start in [
        r#"{"message":{"usage":{"input_tokens":17,"cache_read_input_tokens":0}}}"#,
        r#"{"message":{"usage":{"input_tokens":18446744073709551615,"cache_creation_input_tokens":1,"cache_read_input_tokens":0}}}"#,
        r#"{"message":{"usage":{"input_tokens":17,"cache_creation_input_tokens":0,"cache_read_input_tokens":-1}}}"#,
    ] {
        let mut state = super::AnthropicStreamState::default();
        super::parse_anthropic_sse_event_multi(&mut state, "message_start", start).unwrap();
        super::parse_anthropic_sse_event_multi(
            &mut state,
            "message_delta",
            r#"{"usage":{"output_tokens":0}}"#,
        )
        .unwrap();
        let chunks =
            super::parse_anthropic_sse_event_multi(&mut state, "message_stop", "{}").unwrap();
        assert!(chunks.iter().any(|chunk| matches!(
            chunk,
            LLMChunk::ProviderUsage {
                input_tokens: None,
                output_tokens: Some(0),
                reasoning_tokens: None,
                ..
            }
        )));
    }
}

#[test]
fn message_start_is_ignored() {
    let mut state = super::AnthropicStreamState::default();
    let data = r#"{"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant","content":[]}}"#;

    let chunk = super::parse_anthropic_sse_event(&mut state, "message_start", data).unwrap();

    assert!(chunk.is_none());
}

#[test]
fn message_stop_yields_done() {
    let mut state = super::AnthropicStreamState::default();
    let data = r#"{"type":"message_stop"}"#;

    let chunk = super::parse_anthropic_sse_event(&mut state, "message_stop", data)
        .unwrap()
        .expect("chunk");

    match chunk {
        LLMChunk::Done => {}
        other => panic!("expected LLMChunk::Done, got {other:?}"),
    }
}

#[test]
fn text_delta_yields_token() {
    let mut state = super::AnthropicStreamState::default();
    let data =
        r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Hello"}}"#;

    let chunk = super::parse_anthropic_sse_event(&mut state, "content_block_delta", data)
        .unwrap()
        .expect("chunk");

    match chunk {
        LLMChunk::Token(token) => assert_eq!(token, "Hello"),
        other => panic!("expected LLMChunk::Token, got {other:?}"),
    }
}

#[test]
fn tool_use_start_and_input_json_delta_yield_tool_call_parts() {
    let mut state = super::AnthropicStreamState::default();

    let start = r#"{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_1","name":"search","input":{}}}"#;
    let chunk = super::parse_anthropic_sse_event(&mut state, "content_block_start", start)
        .unwrap()
        .expect("chunk");

    match chunk {
        LLMChunk::ToolCalls(calls) => {
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].id, "toolu_1");
            assert_eq!(calls[0].function.name, "search");
            assert!(calls[0].function.arguments.is_empty());
        }
        other => panic!("expected LLMChunk::ToolCalls, got {other:?}"),
    }

    let delta1 = r#"{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"q\":\"te"}}"#;
    let chunk = super::parse_anthropic_sse_event(&mut state, "content_block_delta", delta1)
        .unwrap()
        .expect("chunk");

    match chunk {
        LLMChunk::ToolCalls(calls) => {
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].id, "toolu_1");
            assert_eq!(calls[0].function.name, "search");
            assert_eq!(calls[0].function.arguments, r#"{"q":"te"#);
        }
        other => panic!("expected LLMChunk::ToolCalls, got {other:?}"),
    }

    let delta2 = r#"{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"st\"}"}}"#;
    let chunk = super::parse_anthropic_sse_event(&mut state, "content_block_delta", delta2)
        .unwrap()
        .expect("chunk");

    match chunk {
        LLMChunk::ToolCalls(calls) => {
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].id, "toolu_1");
            assert_eq!(calls[0].function.name, "search");
            assert_eq!(calls[0].function.arguments, "st\"}");
        }
        other => panic!("expected LLMChunk::ToolCalls, got {other:?}"),
    }
}

#[test]
fn empty_data_returns_none() {
    let mut state = super::AnthropicStreamState::default();
    let chunk = super::parse_anthropic_sse_event(&mut state, "", "").unwrap();
    assert!(chunk.is_none());
}

#[test]
fn invalid_json_returns_error() {
    let mut state = super::AnthropicStreamState::default();
    let result = super::parse_anthropic_sse_event(&mut state, "content_block_delta", "{invalid}");
    assert!(result.is_err());
}

#[test]
fn unknown_event_type_returns_none() {
    let mut state = super::AnthropicStreamState::default();
    let data = r#"{"type":"unknown_event"}"#;
    let chunk = super::parse_anthropic_sse_event(&mut state, "unknown_event", data).unwrap();
    assert!(chunk.is_none());
}

#[test]
fn text_delta_with_empty_text_returns_empty_token() {
    let mut state = super::AnthropicStreamState::default();
    let data =
        r#"{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":""}}"#;

    let chunk = super::parse_anthropic_sse_event(&mut state, "content_block_delta", data)
        .unwrap()
        .expect("chunk");

    match chunk {
        LLMChunk::Token(token) => assert!(token.is_empty()),
        other => panic!("expected LLMChunk::Token, got {other:?}"),
    }
}

#[test]
fn multiple_tool_uses_tracked_independently() {
    let mut state = super::AnthropicStreamState::default();

    // First tool
    let start1 = r#"{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_1","name":"search","input":{}}}"#;
    let chunk1 = super::parse_anthropic_sse_event(&mut state, "content_block_start", start1)
        .unwrap()
        .expect("chunk1");

    match chunk1 {
        LLMChunk::ToolCalls(calls) => {
            assert_eq!(calls[0].id, "toolu_1");
            assert_eq!(calls[0].function.name, "search");
        }
        other => panic!("expected LLMChunk::ToolCalls, got {other:?}"),
    }

    // Second tool
    let start2 = r#"{"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"toolu_2","name":"read","input":{}}}"#;
    let chunk2 = super::parse_anthropic_sse_event(&mut state, "content_block_start", start2)
        .unwrap()
        .expect("chunk2");

    match chunk2 {
        LLMChunk::ToolCalls(calls) => {
            assert_eq!(calls[0].id, "toolu_2");
            assert_eq!(calls[0].function.name, "read");
        }
        other => panic!("expected LLMChunk::ToolCalls, got {other:?}"),
    }

    // Delta for first tool
    let delta1 = r#"{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"q\":\"test\"}"}}"#;
    let chunk3 = super::parse_anthropic_sse_event(&mut state, "content_block_delta", delta1)
        .unwrap()
        .expect("chunk3");

    match chunk3 {
        LLMChunk::ToolCalls(calls) => {
            assert_eq!(calls[0].id, "toolu_1");
            assert_eq!(calls[0].function.name, "search");
            assert_eq!(calls[0].function.arguments, r#"{"q":"test"}"#);
        }
        other => panic!("expected LLMChunk::ToolCalls, got {other:?}"),
    }

    // Delta for second tool
    let delta2 = r#"{"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"file\":\"test.txt\"}"}}"#;
    let chunk4 = super::parse_anthropic_sse_event(&mut state, "content_block_delta", delta2)
        .unwrap()
        .expect("chunk4");

    match chunk4 {
        LLMChunk::ToolCalls(calls) => {
            assert_eq!(calls[0].id, "toolu_2");
            assert_eq!(calls[0].function.name, "read");
            assert_eq!(calls[0].function.arguments, r#"{"file":"test.txt"}"#);
        }
        other => panic!("expected LLMChunk::ToolCalls, got {other:?}"),
    }
}

#[test]
fn content_block_start_without_tool_use_returns_none() {
    let mut state = super::AnthropicStreamState::default();
    let data = r#"{"type":"content_block_start","index":0,"content_block":{"type":"text","text":"Hello"}}"#;

    let chunk = super::parse_anthropic_sse_event(&mut state, "content_block_start", data).unwrap();
    assert!(chunk.is_none());
}

#[test]
fn input_json_delta_without_prior_tool_start_is_skipped_not_aborted() {
    // #237: an input_json_delta for an index never announced via
    // content_block_start (common with Anthropic→OpenAI aggregators) must be
    // SKIPPED, not turned into a stream error that discards the whole
    // already-streamed assistant turn.
    let mut state = super::AnthropicStreamState::default();
    let data = r#"{"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"q\":\"test\"}"}}"#;

    let chunk = super::parse_anthropic_sse_event(&mut state, "content_block_delta", data)
        .expect("benign deviation must not abort the stream");
    assert!(chunk.is_none(), "unannounced input_json_delta is skipped");
}

#[test]
fn malformed_content_block_start_events_are_skipped_not_aborted() {
    // Missing index, missing content_block, and tool_use missing id/name all
    // skip (Ok(None)) rather than erroring out the stream. (#237)
    for data in [
        r#"{"type":"content_block_start","content_block":{"type":"text"}}"#, // no index
        r#"{"type":"content_block_start","index":0}"#,                       // no content_block
        r#"{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","name":"x"}}"#, // no id
        r#"{"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"call_1"}}"#, // no name
    ] {
        let mut state = super::AnthropicStreamState::default();
        let chunk = super::parse_anthropic_sse_event(&mut state, "content_block_start", data)
            .unwrap_or_else(|e| panic!("must not abort on: {data} (got {e:?})"));
        assert!(
            chunk.is_none(),
            "malformed content_block_start skipped: {data}"
        );
    }
}

/// Drive one SSE event and return the parsed chunk (panicking on error).
fn drive(state: &mut super::AnthropicStreamState, event: &str, data: &str) -> Option<LLMChunk> {
    super::parse_anthropic_sse_event(state, event, data).expect("event parses")
}

/// #520: a single thinking block's `signature_delta` is captured and
/// surfaced as `ReasoningSignature` when the block closes, alongside the
/// streamed reasoning text.
#[test]
fn single_thinking_block_signature_is_captured_and_emitted_on_block_stop() {
    let mut state = super::AnthropicStreamState::default();
    assert!(drive(
        &mut state,
        "content_block_start",
        r#"{"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}"#,
    )
    .is_none());
    match drive(
        &mut state,
        "content_block_delta",
        r#"{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"Let me think."}}"#,
    ) {
        Some(LLMChunk::ReasoningToken(text)) => assert_eq!(text, "Let me think."),
        other => panic!("expected reasoning token, got {other:?}"),
    }
    assert!(drive(
        &mut state,
        "content_block_delta",
        r#"{"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"sig_xyz"}}"#,
    )
    .is_none());
    match drive(
        &mut state,
        "content_block_stop",
        r#"{"type":"content_block_stop","index":0}"#,
    ) {
        Some(LLMChunk::ReasoningSignature(signature)) => assert_eq!(signature, "sig_xyz"),
        other => panic!("expected reasoning signature, got {other:?}"),
    }
}

/// A second thinking block makes the accumulated reasoning text span two
/// blocks, so no single signature covers it: the already-emitted signature
/// is retracted with the empty-string invalidation marker and the second
/// block's stop emits nothing.
#[test]
fn second_thinking_block_retracts_the_emitted_signature() {
    let mut state = super::AnthropicStreamState::default();
    drive(
        &mut state,
        "content_block_start",
        r#"{"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}"#,
    );
    drive(
        &mut state,
        "content_block_delta",
        r#"{"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"sig_first"}}"#,
    );
    match drive(
        &mut state,
        "content_block_stop",
        r#"{"type":"content_block_stop","index":0}"#,
    ) {
        Some(LLMChunk::ReasoningSignature(signature)) => assert_eq!(signature, "sig_first"),
        other => panic!("expected first signature, got {other:?}"),
    }

    match drive(
        &mut state,
        "content_block_start",
        r#"{"type":"content_block_start","index":2,"content_block":{"type":"thinking","thinking":""}}"#,
    ) {
        Some(LLMChunk::ReasoningSignature(signature)) => {
            assert!(
                signature.is_empty(),
                "second block retracts via empty marker"
            )
        }
        other => panic!("expected invalidation marker, got {other:?}"),
    }
    assert!(
        drive(
            &mut state,
            "content_block_stop",
            r#"{"type":"content_block_stop","index":2}"#,
        )
        .is_none(),
        "no signature is re-emitted for a multi-block turn"
    );
}

/// `redacted_thinking` content is encrypted and not represented in
/// `Message.reasoning`, so a turn containing one never emits a signature.
#[test]
fn redacted_thinking_block_never_emits_a_signature() {
    let mut state = super::AnthropicStreamState::default();
    drive(
        &mut state,
        "content_block_start",
        r#"{"type":"content_block_start","index":0,"content_block":{"type":"redacted_thinking","data":"opaque"}}"#,
    );
    drive(
        &mut state,
        "content_block_delta",
        r#"{"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"sig_redacted"}}"#,
    );
    assert!(
        drive(
            &mut state,
            "content_block_stop",
            r#"{"type":"content_block_stop","index":0}"#,
        )
        .is_none(),
        "a redacted turn's signature must not be surfaced"
    );
}

/// A signature for a block index that was never announced as thinking is
/// ignored (aggregator deviations must not fabricate a signature).
#[test]
fn signature_delta_for_unannounced_index_is_ignored() {
    let mut state = super::AnthropicStreamState::default();
    drive(
        &mut state,
        "content_block_delta",
        r#"{"type":"content_block_delta","index":5,"delta":{"type":"signature_delta","signature":"sig_stray"}}"#,
    );
    assert!(
        drive(
            &mut state,
            "content_block_stop",
            r#"{"type":"content_block_stop","index":5}"#,
        )
        .is_none(),
        "stray signature_delta must not produce a chunk"
    );
}
