use super::super::ResponsesSseParser;
use super::assert_streamed_once;
use crate::types::LLMChunk;

#[test]
fn parser_emits_reasoning_token_on_reasoning_delta() {
    let mut p = ResponsesSseParser::new();
    let out = p
        .handle_event(
            "response.reasoning.delta",
            r#"{"type":"response.reasoning.delta","delta":"think"}"#,
        )
        .unwrap();
    match out {
        Some(LLMChunk::ReasoningToken(t)) => assert_eq!(t, "think"),
        other => panic!("expected reasoning token, got {other:?}"),
    }
}

#[test]
fn parser_emits_reasoning_token_from_reasoning_output_item_done() {
    let mut p = ResponsesSseParser::new();
    let out = p
        .handle_event(
            "response.output_item.done",
            r#"{"type":"response.output_item.done","item":{"id":"rs_1","type":"reasoning","summary":[{"type":"summary_text","text":"I will inspect the repo first."}]}}"#,
        )
        .unwrap();
    match out {
        Some(LLMChunk::ReasoningToken(t)) => assert_eq!(t, "I will inspect the repo first."),
        other => panic!("expected reasoning token, got {other:?}"),
    }
}

#[test]
fn parser_joins_multiple_reasoning_summary_parts_with_blank_line() {
    let mut p = ResponsesSseParser::new();
    let out = p
        .handle_event(
            "response.output_item.done",
            r#"{"type":"response.output_item.done","item":{"id":"rs_multi_1","type":"reasoning","summary":[{"type":"summary_text","text":"Evaluating local changes"},{"type":"summary_text","text":"Committing release version"}]}}"#,
        )
        .unwrap();
    match out {
        Some(LLMChunk::ReasoningToken(t)) => {
            assert_eq!(t, "Evaluating local changes\n\nCommitting release version")
        }
        other => panic!("expected reasoning token, got {other:?}"),
    }
}

#[test]
fn parser_skips_duplicate_reasoning_done_after_reasoning_delta_for_same_item() {
    assert_streamed_once(
        (
            "response.reasoning_summary_text.delta",
            r#"{"type":"response.reasoning_summary_text.delta","item_id":"rs_2","delta":"Planning now."}"#,
        ),
        (
            "response.reasoning_summary_text.done",
            r#"{"type":"response.reasoning_summary_text.done","item_id":"rs_2","text":"Planning now."}"#,
        ),
        LLMChunk::ReasoningToken("Planning now.".to_string()),
    );
}

#[test]
fn parser_skips_duplicate_reasoning_output_item_done_after_reasoning_delta() {
    assert_streamed_once(
        (
            "response.reasoning_summary_text.delta",
            r#"{"type":"response.reasoning_summary_text.delta","item_id":"rs_3","delta":"Planning now."}"#,
        ),
        (
            "response.output_item.done",
            r#"{"type":"response.output_item.done","item":{"id":"rs_3","type":"reasoning","summary":[{"type":"summary_text","text":"Planning now."}]}}"#,
        ),
        LLMChunk::ReasoningToken("Planning now.".to_string()),
    );
}

#[test]
fn parser_handles_cumulative_reasoning_delta_for_same_item_as_suffix() {
    let mut p = ResponsesSseParser::new();
    let first = p
        .handle_event(
            "response.reasoning_summary_text.delta",
            r#"{"type":"response.reasoning_summary_text.delta","item_id":"rs_snap","delta":"Analyzing project structure"}"#,
        )
        .unwrap();
    match first {
        Some(LLMChunk::ReasoningToken(text)) => assert_eq!(text, "Analyzing project structure"),
        other => panic!("expected reasoning token, got {other:?}"),
    }

    let second = p
        .handle_event(
            "response.reasoning_summary_text.delta",
            r#"{"type":"response.reasoning_summary_text.delta","item_id":"rs_snap","delta":"Analyzing project structure and listing candidate files"}"#,
        )
        .unwrap();
    match second {
        Some(LLMChunk::ReasoningToken(text)) => {
            assert_eq!(text, " and listing candidate files")
        }
        other => panic!("expected reasoning suffix token, got {other:?}"),
    }

    let done = p
        .handle_event(
            "response.reasoning_summary_text.done",
            r#"{"type":"response.reasoning_summary_text.done","item_id":"rs_snap","text":"Analyzing project structure and listing candidate files"}"#,
        )
        .unwrap();
    assert!(done.is_none());
}

#[test]
fn parser_skips_reasoning_summary_done_for_same_summary_stream_when_item_ids_differ() {
    assert_streamed_once(
        (
            "response.reasoning_summary_text.delta",
            r#"{"type":"response.reasoning_summary_text.delta","item_id":"rs_a","output_index":0,"summary_index":7,"delta":"Planning now."}"#,
        ),
        (
            "response.reasoning_summary_text.done",
            r#"{"type":"response.reasoning_summary_text.done","item_id":"rs_b","output_index":0,"summary_index":7,"text":"Planning now."}"#,
        ),
        LLMChunk::ReasoningToken("Planning now.".to_string()),
    );
}

#[test]
fn parser_normalizes_cumulative_reasoning_delta_by_summary_stream_key() {
    let mut p = ResponsesSseParser::new();
    let first = p
        .handle_event(
            "response.reasoning_summary_text.delta",
            r#"{"type":"response.reasoning_summary_text.delta","item_id":"rs_key_1","output_index":0,"summary_index":3,"delta":"Analyzing project"}"#,
        )
        .unwrap();
    match first {
        Some(LLMChunk::ReasoningToken(text)) => assert_eq!(text, "Analyzing project"),
        other => panic!("expected reasoning token, got {other:?}"),
    }

    let second = p
        .handle_event(
            "response.reasoning_summary_text.delta",
            r#"{"type":"response.reasoning_summary_text.delta","item_id":"rs_key_2","output_index":0,"summary_index":3,"delta":"Analyzing project structure"}"#,
        )
        .unwrap();
    match second {
        Some(LLMChunk::ReasoningToken(text)) => assert_eq!(text, " structure"),
        other => panic!("expected reasoning suffix token, got {other:?}"),
    }
}

#[test]
fn parser_skips_reasoning_summary_part_done_after_summary_text_done_for_same_stream() {
    let mut p = ResponsesSseParser::new();
    let first = p
        .handle_event(
            "response.reasoning_summary_text.done",
            r#"{"type":"response.reasoning_summary_text.done","item_id":"sum_1","output_index":0,"summary_index":9,"text":"Final summary"}"#,
        )
        .unwrap();
    match first {
        Some(LLMChunk::ReasoningToken(text)) => assert_eq!(text, "Final summary"),
        other => panic!("expected reasoning token, got {other:?}"),
    }

    let second = p
        .handle_event(
            "response.reasoning_summary_part.done",
            r#"{"type":"response.reasoning_summary_part.done","item_id":"sum_2","output_index":0,"summary_index":9,"part":{"type":"summary_text","text":"Final summary"}}"#,
        )
        .unwrap();
    assert!(second.is_none());
}

#[test]
fn parser_inserts_blank_line_before_new_reasoning_summary_stream_delta() {
    let mut p = ResponsesSseParser::new();

    let first = p
        .handle_event(
            "response.reasoning_summary_text.delta",
            r#"{"type":"response.reasoning_summary_text.delta","item_id":"rs_block_1","output_index":0,"summary_index":0,"delta":"I've noticed some strong evidence to analyze."}"#,
        )
        .unwrap();
    match first {
        Some(LLMChunk::ReasoningToken(text)) => {
            assert_eq!(text, "I've noticed some strong evidence to analyze.")
        }
        other => panic!("expected reasoning token, got {other:?}"),
    }

    let second = p
        .handle_event(
            "response.reasoning_summary_text.delta",
            r#"{"type":"response.reasoning_summary_text.delta","item_id":"rs_block_2","output_index":0,"summary_index":1,"delta":"Analyzing dream view functionality"}"#,
        )
        .unwrap();
    match second {
        Some(LLMChunk::ReasoningToken(text)) => {
            assert_eq!(text, "\n\nAnalyzing dream view functionality")
        }
        other => panic!("expected reasoning token with separator, got {other:?}"),
    }
}

#[test]
fn parser_does_not_duplicate_blank_line_when_new_reasoning_stream_already_has_separator() {
    let mut p = ResponsesSseParser::new();

    let _ = p
        .handle_event(
            "response.reasoning_summary_text.delta",
            r#"{"type":"response.reasoning_summary_text.delta","item_id":"rs_block_3","output_index":0,"summary_index":0,"delta":"First block."}"#,
        )
        .unwrap();

    let second = p
        .handle_event(
            "response.reasoning_summary_text.delta",
            r#"{"type":"response.reasoning_summary_text.delta","item_id":"rs_block_4","output_index":0,"summary_index":1,"delta":"\n\nSecond block."}"#,
        )
        .unwrap();
    match second {
        Some(LLMChunk::ReasoningToken(text)) => assert_eq!(text, "\n\nSecond block."),
        other => panic!("expected reasoning token, got {other:?}"),
    }
}
