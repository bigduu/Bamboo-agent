use super::super::ResponsesSseParser;
use crate::types::LLMChunk;

/// #237 finding 4: an aggregator that puts a non-empty `arguments` snapshot
/// in `output_item.added` AND also streams `function_call_arguments.delta`
/// must not yield `snapshot + deltas`. The delta stream is authoritative, so
/// the seed is dropped on the first delta.
#[test]
fn parser_snapshot_plus_deltas_does_not_duplicate_tool_args() {
    let mut p = ResponsesSseParser::new();

    // added carries a full snapshot...
    p.handle_event(
        "response.output_item.added",
        r#"{"type":"response.output_item.added","item":{"id":"item_1","type":"function_call","call_id":"call_1","name":"search","arguments":"{\"q\":\"hello\"}"}}"#,
    )
    .unwrap();

    // ...and the same args are ALSO streamed as deltas (from scratch).
    p.handle_event(
        "response.function_call_arguments.delta",
        r#"{"type":"response.function_call_arguments.delta","item_id":"item_1","delta":"{\"q\":\""}"#,
    )
    .unwrap();
    p.handle_event(
        "response.function_call_arguments.delta",
        r#"{"type":"response.function_call_arguments.delta","item_id":"item_1","delta":"hello\"}"}"#,
    )
    .unwrap();

    // done WITHOUT arguments, so it can't mask a duplication by overwriting.
    let out = p
        .handle_event(
            "response.output_item.done",
            r#"{"type":"response.output_item.done","item":{"id":"item_1","type":"function_call","call_id":"call_1","name":"search"}}"#,
        )
        .unwrap();

    match out {
        Some(LLMChunk::ToolCalls(calls)) => {
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].function.arguments, r#"{"q":"hello"}"#);
        }
        other => panic!("expected a single tool call, got {other:?}"),
    }
}

/// The normal delta-streaming path (empty `added` snapshot) is unaffected:
/// deltas accumulate as before.
#[test]
fn parser_empty_snapshot_then_deltas_accumulates_normally() {
    let mut p = ResponsesSseParser::new();
    p.handle_event(
        "response.output_item.added",
        r#"{"type":"response.output_item.added","item":{"id":"item_2","type":"function_call","call_id":"call_2","name":"search","arguments":""}}"#,
    )
    .unwrap();
    p.handle_event(
        "response.function_call_arguments.delta",
        r#"{"type":"response.function_call_arguments.delta","item_id":"item_2","delta":"{\"a\":"}"#,
    )
    .unwrap();
    p.handle_event(
        "response.function_call_arguments.delta",
        r#"{"type":"response.function_call_arguments.delta","item_id":"item_2","delta":"1}"}"#,
    )
    .unwrap();
    let out = p
        .handle_event(
            "response.output_item.done",
            r#"{"type":"response.output_item.done","item":{"id":"item_2","type":"function_call","call_id":"call_2","name":"search"}}"#,
        )
        .unwrap();
    match out {
        Some(LLMChunk::ToolCalls(calls)) => {
            assert_eq!(calls[0].function.arguments, r#"{"a":1}"#);
        }
        other => panic!("expected a single tool call, got {other:?}"),
    }
}

#[test]
fn parser_emits_tool_call_on_output_item_done() {
    let mut p = ResponsesSseParser::new();

    let _ = p
        .handle_event(
            "response.output_item.added",
            r#"{"type":"response.output_item.added","item":{"id":"item_1","type":"function_call","call_id":"call_1","name":"search","arguments":"{\"q\":\""}}"#,
        )
        .unwrap();

    let _ = p
        .handle_event(
            "response.function_call_arguments.delta",
            r#"{"type":"response.function_call_arguments.delta","item_id":"item_1","delta":"test\"}"}"#,
        )
        .unwrap();

    let out = p
        .handle_event(
            "response.output_item.done",
            r#"{"type":"response.output_item.done","item_id":"item_1","item":{"id":"item_1","type":"function_call"}}"#,
        )
        .unwrap();

    match out {
        Some(LLMChunk::ToolCalls(calls)) => {
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].id, "call_1");
            assert_eq!(calls[0].function.name, "search");
            assert_eq!(calls[0].function.arguments, r#"{"q":"test"}"#);
        }
        other => panic!("expected tool_calls, got {other:?}"),
    }
}

#[test]
fn parser_keeps_outer_item_id_for_sparse_function_call_done_item() {
    let mut parser = ResponsesSseParser::new();
    parser
        .handle_event(
            "response.output_item.added",
            r#"{"type":"response.output_item.added","item":{"id":"fc_outer","type":"function_call","call_id":"call_outer","name":"search","arguments":""}}"#,
        )
        .expect("tool item added");
    parser
        .handle_event(
            "response.function_call_arguments.delta",
            r#"{"type":"response.function_call_arguments.delta","item_id":"fc_outer","delta":"{\"q\":\"outer\"}"}"#,
        )
        .expect("tool arguments delta");

    let chunk = parser
        .handle_event(
            "response.output_item.done",
            r#"{"type":"response.output_item.done","item_id":"fc_outer","item":{"type":"function_call"}}"#,
        )
        .expect("tool item done");

    assert!(matches!(
        chunk,
        Some(LLMChunk::ToolCalls(calls))
            if calls.len() == 1
                && calls[0].id == "call_outer"
                && calls[0].function.name == "search"
                && calls[0].function.arguments == r#"{"q":"outer"}"#
    ));
}

#[test]
fn parser_sparse_function_done_call_id_reuses_outer_item_accumulator() {
    let mut parser = ResponsesSseParser::new();
    parser
        .handle_event(
            "response.output_item.added",
            r#"{"type":"response.output_item.added","item_id":"fc_outer","item":{"type":"function_call","call_id":"call_outer","name":"search","arguments":""}}"#,
        )
        .expect("tool item added");
    parser
        .handle_event(
            "response.function_call_arguments.delta",
            r#"{"type":"response.function_call_arguments.delta","item_id":"fc_outer","delta":"{\"q\":\"outer\"}"}"#,
        )
        .expect("tool arguments delta");

    let chunk = parser
        .handle_event(
            "response.output_item.done",
            r#"{"type":"response.output_item.done","item_id":"fc_outer","item":{"type":"function_call","call_id":"call_outer"}}"#,
        )
        .expect("sparse tool item done");

    assert!(matches!(
        chunk,
        Some(LLMChunk::ToolCalls(calls))
            if calls.len() == 1
                && calls[0].id == "call_outer"
                && calls[0].function.name == "search"
                && calls[0].function.arguments == r#"{"q":"outer"}"#
    ));
}

#[test]
fn parser_prefers_done_arguments_snapshot_over_accumulated_partials() {
    let mut p = ResponsesSseParser::new();

    let _ = p
        .handle_event(
            "response.output_item.added",
            r#"{"type":"response.output_item.added","item":{"id":"item_2","type":"function_call","call_id":"call_2","name":"search","arguments":"{\"q\":\""}}"#,
        )
        .unwrap();

    let _ = p
        .handle_event(
            "response.function_call_arguments.delta",
            r#"{"type":"response.function_call_arguments.delta","item_id":"item_2","delta":"test\"}"}"#,
        )
        .unwrap();

    let out = p
        .handle_event(
            "response.output_item.done",
            r#"{"type":"response.output_item.done","item":{"id":"item_2","type":"function_call","call_id":"call_2","name":"search","arguments":"{\"q\":\"test\"}"}}"#,
        )
        .unwrap();

    match out {
        Some(LLMChunk::ToolCalls(calls)) => {
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].id, "call_2");
            assert_eq!(calls[0].function.name, "search");
            assert_eq!(calls[0].function.arguments, r#"{"q":"test"}"#);
        }
        other => panic!("expected tool_calls, got {other:?}"),
    }
}
