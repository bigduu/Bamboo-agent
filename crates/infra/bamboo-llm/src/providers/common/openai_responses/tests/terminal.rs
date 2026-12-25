use super::super::ResponsesSseParser;
use crate::types::LLMChunk;

#[test]
fn parser_emits_response_id_on_created_event() {
    let mut p = ResponsesSseParser::new();
    let out = p
        .handle_event(
            "response.created",
            r#"{"type":"response.created","response":{"id":"resp_123","status":"in_progress"}}"#,
        )
        .unwrap();
    match out {
        Some(LLMChunk::ResponseId(response_id)) => assert_eq!(response_id, "resp_123"),
        other => panic!("expected response id, got {other:?}"),
    }
}

#[test]
fn parser_does_not_confuse_item_id_with_response_id() {
    let mut p = ResponsesSseParser::new();
    let out = p
        .handle_event(
            "response.output_item.added",
            r#"{"type":"response.output_item.added","item":{"id":"item_1","type":"function_call","call_id":"call_1","name":"search","arguments":"{}"}}"#,
        )
        .unwrap();
    assert!(out.is_none());
}

#[test]
fn parser_recovers_terminal_only_message_from_completed_output() {
    let mut parser = ResponsesSseParser::new();
    let chunks = parser
        .handle_event_multi(
            "response.completed",
            r#"{"type":"response.completed","response":{"output":[{"id":"msg_terminal","type":"message","role":"assistant","content":[{"type":"output_text","text":"Hello from completion"}]}]}}"#,
        )
        .expect("completed event");

    assert_eq!(chunks.len(), 2);
    match &chunks[0] {
        LLMChunk::Token(text) => assert_eq!(text, "Hello from completion"),
        other => panic!("expected terminal token, got {other:?}"),
    }
    assert!(matches!(chunks[1], LLMChunk::Done));
}

#[test]
fn parser_recovers_terminal_only_function_call_from_completed_output() {
    let mut parser = ResponsesSseParser::new();
    let chunks = parser
        .handle_event_multi(
            "response.completed",
            r#"{"type":"response.completed","response":{"output":[{"id":"fc_terminal","type":"function_call","call_id":"call_terminal","name":"search","arguments":"{\"q\":\"bamboo\"}"}]}}"#,
        )
        .expect("completed event");

    assert_eq!(chunks.len(), 2);
    match &chunks[0] {
        LLMChunk::ToolCalls(calls) => {
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].id, "call_terminal");
            assert_eq!(calls[0].function.name, "search");
            assert_eq!(calls[0].function.arguments, r#"{"q":"bamboo"}"#);
        }
        other => panic!("expected terminal tool call, got {other:?}"),
    }
    assert!(matches!(chunks[1], LLMChunk::Done));
}

#[test]
fn parser_completed_fallback_does_not_repeat_normally_streamed_text_or_tool() {
    let mut parser = ResponsesSseParser::new();

    let created = parser
        .handle_event(
            "response.created",
            r#"{"type":"response.created","response":{"id":"resp_streamed"}}"#,
        )
        .expect("created event");
    assert!(matches!(
        created,
        Some(LLMChunk::ResponseId(response_id)) if response_id == "resp_streamed"
    ));

    let text = parser
        .handle_event(
            "response.output_text.delta",
            r#"{"type":"response.output_text.delta","item_id":"msg_streamed","output_index":0,"content_index":0,"delta":"already streamed"}"#,
        )
        .expect("text delta");
    assert!(matches!(
        text,
        Some(LLMChunk::Token(token)) if token == "already streamed"
    ));

    parser
        .handle_event(
            "response.output_item.added",
            r#"{"type":"response.output_item.added","output_index":1,"item":{"id":"fc_streamed","type":"function_call","call_id":"call_streamed","name":"search","arguments":""}}"#,
        )
        .expect("tool item added");
    parser
        .handle_event(
            "response.function_call_arguments.delta",
            r#"{"type":"response.function_call_arguments.delta","item_id":"fc_streamed","output_index":1,"delta":"{\"q\":\"streamed\"}"}"#,
        )
        .expect("tool arguments delta");
    let tool = parser
        .handle_event(
            "response.output_item.done",
            r#"{"type":"response.output_item.done","output_index":1,"item":{"id":"fc_streamed","type":"function_call","call_id":"call_streamed","name":"search","arguments":"{\"q\":\"streamed\"}"}}"#,
        )
        .expect("tool item done");
    assert!(matches!(tool, Some(LLMChunk::ToolCalls(calls)) if calls.len() == 1));

    let completed = parser
        .handle_event_multi(
            "response.completed",
            r#"{"type":"response.completed","response":{"id":"resp_streamed","output":[{"id":"msg_streamed","type":"message","content":[{"type":"output_text","text":"already streamed"}]},{"id":"fc_streamed","type":"function_call","call_id":"call_streamed","name":"search","arguments":"{\"q\":\"streamed\"}"}]}}"#,
        )
        .expect("completed event");

    assert_eq!(completed.len(), 1);
    assert!(matches!(completed[0], LLMChunk::Done));
}

#[test]
fn parser_completed_output_preserves_multiple_mixed_items_and_ignores_unknowns() {
    let mut parser = ResponsesSseParser::new();
    let chunks = parser
        .handle_event_multi(
            "response.completed",
            r#"{"type":"response.completed","response":{"output":[{"id":"msg_1","type":"message","content":[{"type":"output_text","text":"first"},{"type":"refusal","refusal":"ignored"},{"type":"output_text","text":" message"}]},{"type":"computer_call","id":"unknown_1"},{"id":"fc_1","type":"function_call","call_id":"call_1","name":"read_file","arguments":"{\"path\":\"a\"}"},{"id":"fc_bad","type":"function_call","call_id":"call_bad","arguments":"{}"},{"id":"msg_2","type":"message","content":[{"type":"output_text","text":"second message"}]},{"id":"fc_2","type":"function_call","call_id":"call_2","name":"read_file","arguments":"{\"path\":\"b\"}"},null]}}"#,
        )
        .expect("completed event");

    assert_eq!(chunks.len(), 5);
    assert!(matches!(&chunks[0], LLMChunk::Token(text) if text == "first message"));
    assert!(
        matches!(&chunks[1], LLMChunk::ToolCalls(calls) if calls.len() == 1 && calls[0].id == "call_1")
    );
    assert!(matches!(&chunks[2], LLMChunk::Token(text) if text == "second message"));
    assert!(
        matches!(&chunks[3], LLMChunk::ToolCalls(calls) if calls.len() == 1 && calls[0].id == "call_2")
    );
    assert!(matches!(chunks[4], LLMChunk::Done));
}

#[test]
fn parser_completed_only_response_id_coexists_with_output_usage_and_done() {
    let mut parser = ResponsesSseParser::new();
    let chunks = parser
        .handle_event_multi(
            "response.completed",
            r#"{"type":"response.completed","response":{"id":"resp_terminal","output":[{"id":"msg_terminal","type":"message","content":[{"type":"output_text","text":"terminal answer"}]}],"usage":{"input_tokens":21,"output_tokens":13,"input_tokens_details":{"cached_tokens":8},"output_tokens_details":{"reasoning_tokens":5}}}}"#,
        )
        .expect("completed event");

    assert_eq!(chunks.len(), 4);
    assert!(matches!(&chunks[0], LLMChunk::ResponseId(id) if id == "resp_terminal"));
    assert!(matches!(&chunks[1], LLMChunk::Token(text) if text == "terminal answer"));
    assert!(matches!(
        chunks[2],
        LLMChunk::ProviderUsage {
            input_tokens: Some(21),
            output_tokens: Some(13),
            reasoning_tokens: Some(5),
            cache_creation_input_tokens: None,
            cache_read_input_tokens: Some(8),
            ..
        }
    ));
    assert!(matches!(chunks[3], LLMChunk::Done));
    assert_eq!(
        chunks
            .iter()
            .filter(|chunk| matches!(chunk, LLMChunk::ProviderUsage { .. }))
            .count(),
        1,
        "one terminal provider event must emit usage exactly once"
    );
    assert!(
        chunks
            .iter()
            .all(|chunk| !matches!(chunk, LLMChunk::CacheUsage { .. })),
        "combined provider usage must not also emit legacy cache usage"
    );
}

#[test]
fn parser_completed_usage_preserves_totals_with_zero_cache() {
    let mut parser = ResponsesSseParser::new();
    let chunks = parser
        .handle_event_multi(
            "response.completed",
            r#"{"type":"response.completed","response":{"usage":{"input_tokens":34,"output_tokens":12,"input_tokens_details":{"cached_tokens":0},"output_tokens_details":{"reasoning_tokens":3}}}}"#,
        )
        .expect("completed event");

    assert_eq!(chunks.len(), 2);
    assert!(matches!(
        chunks[0],
        LLMChunk::ProviderUsage {
            input_tokens: Some(34),
            output_tokens: Some(12),
            reasoning_tokens: Some(3),
            cache_creation_input_tokens: None,
            cache_read_input_tokens: Some(0),
            ..
        }
    ));
    assert!(matches!(chunks[1], LLMChunk::Done));
}

#[test]
fn parser_completed_usage_does_not_invent_missing_totals() {
    let mut parser = ResponsesSseParser::new();
    let chunks = parser
        .handle_event_multi(
            "response.completed",
            r#"{"type":"response.completed","response":{"usage":{"total_tokens":46,"input_tokens":null,"output_tokens_details":{}}}}"#,
        )
        .expect("completed event");

    assert_eq!(chunks.len(), 2);
    assert!(matches!(
        chunks[0],
        LLMChunk::ProviderUsage {
            input_tokens: None,
            output_tokens: None,
            total_tokens: Some(46),
            reasoning_tokens: None,
            cache_creation_input_tokens: None,
            cache_read_input_tokens: None,
            cache_write_input_tokens: None,
        }
    ));
    assert!(matches!(chunks[1], LLMChunk::Done));
}

#[test]
fn parser_completed_is_lenient_for_malformed_payloads() {
    let mut parser = ResponsesSseParser::new();
    assert!(parser
        .handle_event_multi("response.completed", "not-json")
        .expect("malformed keepalive")
        .is_empty());

    let chunks = parser
        .handle_event_multi(
            "response.completed",
            r#"{"type":"response.completed","response":{"output":"not-an-array"}}"#,
        )
        .expect("malformed output");
    assert_eq!(chunks.len(), 1);
    assert!(matches!(chunks[0], LLMChunk::Done));
}

#[test]
fn failure_and_incomplete_events_are_terminal_errors() {
    for (event, payload, detail) in [
        (
            "response.failed",
            r#"{"type":"response.failed","response":{"error":{"message":"quota exhausted"}}}"#,
            "quota exhausted",
        ),
        (
            "response.incomplete",
            r#"{"type":"response.incomplete","response":{"incomplete_details":{"reason":"max_output_tokens"}}}"#,
            "max_output_tokens",
        ),
        (
            "error",
            r#"{"type":"error","error":{"message":"bad gateway"}}"#,
            "bad gateway",
        ),
        (
            "response.cancelled",
            r#"{"type":"response.cancelled","response":{"status":"cancelled","error":{"message":"request cancelled"}}}"#,
            "request cancelled",
        ),
        (
            "",
            r#"{"error":{"message":"untyped upstream error"}}"#,
            "untyped upstream error",
        ),
    ] {
        let mut parser = ResponsesSseParser::new();
        let error = parser
            .handle_event_multi(event, payload)
            .expect_err("terminal event must fail");
        assert!(error.to_string().contains(detail));
        assert!(parser
            .handle_event_multi(
                "response.completed",
                r#"{"type":"response.completed","response":{}}"#,
            )
            .expect("post-terminal frame is ignored")
            .is_empty());
    }
}

#[test]
fn duplicate_completed_emits_usage_and_done_once() {
    let mut parser = ResponsesSseParser::new();
    let payload = r#"{"type":"response.completed","response":{"usage":{"input_tokens":8,"output_tokens":2,"total_tokens":10,"input_tokens_details":{"cached_tokens":3,"cache_write_tokens":5},"output_tokens_details":{"reasoning_tokens":1}}}}"#;
    let first = parser
        .handle_event_multi("response.completed", payload)
        .expect("first terminal");
    assert!(matches!(
        first.as_slice(),
        [
            LLMChunk::ProviderUsage {
                input_tokens: Some(8),
                output_tokens: Some(2),
                total_tokens: Some(10),
                reasoning_tokens: Some(1),
                cache_read_input_tokens: Some(3),
                cache_write_input_tokens: Some(5),
                ..
            },
            LLMChunk::Done
        ]
    ));
    assert!(parser
        .handle_event_multi("response.completed", payload)
        .expect("duplicate terminal is ignored")
        .is_empty());
}

#[test]
fn provider_parser_retains_raw_protocol_event_before_normalized_chunks() {
    let mut parser =
        ResponsesSseParser::new_with_context("OpenAI", "gpt-5.6", None).with_protocol_events(true);
    let chunks = parser
        .handle_event_multi(
            "response.completed",
            r#"{"type":"response.completed","sequence_number":42,"response":{"id":"resp_raw","output":[{"id":"msg_a","type":"message","content":[{"type":"output_text","text":"a"}]},{"id":"rs_a","type":"reasoning","summary":[{"type":"summary_text","text":"why"}]},{"id":"msg_b","type":"message","content":[{"type":"output_text","text":"b"}]}],"usage":{"input_tokens":4,"output_tokens":2,"total_tokens":6}}}"#,
        )
        .expect("completed event");

    assert!(matches!(
        &chunks[0],
        LLMChunk::ResponsesEvent { event_type, data }
            if event_type == "response.completed"
                && data["response"]["output"].as_array().is_some_and(|items| items.len() == 3)
                && data["sequence_number"] == 42
    ));
    assert!(matches!(chunks.last(), Some(LLMChunk::Done)));
}
