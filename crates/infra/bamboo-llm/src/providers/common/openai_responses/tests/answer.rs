use super::super::ResponsesSseParser;
use super::assert_streamed_once;
use crate::types::LLMChunk;

#[test]
fn parser_emits_token_on_output_text_delta() {
    let mut p = ResponsesSseParser::new();
    let out = p
        .handle_event(
            "response.output_text.delta",
            r#"{"type":"response.output_text.delta","delta":"hi"}"#,
        )
        .unwrap();
    match out {
        Some(LLMChunk::Token(t)) => assert_eq!(t, "hi"),
        other => panic!("expected token, got {other:?}"),
    }
}

#[test]
fn parser_emits_token_on_output_text_done_without_prior_delta() {
    let mut p = ResponsesSseParser::new();
    let out = p
        .handle_event(
            "response.output_text.done",
            r#"{"type":"response.output_text.done","item_id":"msg_1","text":"hello"}"#,
        )
        .unwrap();
    match out {
        Some(LLMChunk::Token(t)) => assert_eq!(t, "hello"),
        other => panic!("expected token, got {other:?}"),
    }
}

#[test]
fn parser_empty_output_text_done_does_not_hide_completed_message() {
    let mut parser = ResponsesSseParser::new();
    let done = parser
        .handle_event(
            "response.output_text.done",
            r#"{"type":"response.output_text.done","item_id":"msg_terminal","output_index":0,"content_index":0,"text":""}"#,
        )
        .expect("empty text done");
    assert!(done.is_none());

    let completed = parser
        .handle_event_multi(
            "response.completed",
            r#"{"type":"response.completed","response":{"output":[{"id":"msg_terminal","type":"message","content":[{"type":"output_text","text":"real terminal text"}]}]}}"#,
        )
        .expect("completed event");

    assert_eq!(completed.len(), 2);
    assert!(matches!(
        &completed[0],
        LLMChunk::Token(text) if text == "real terminal text"
    ));
    assert!(matches!(completed[1], LLMChunk::Done));
}

#[test]
fn parser_skips_output_text_done_after_streaming_delta_for_same_item() {
    assert_streamed_once(
        (
            "response.output_text.delta",
            r#"{"type":"response.output_text.delta","item_id":"msg_1","delta":"hel"}"#,
        ),
        (
            "response.output_text.done",
            r#"{"type":"response.output_text.done","item_id":"msg_1","text":"hello"}"#,
        ),
        LLMChunk::Token("hel".to_string()),
    );
}

#[test]
fn parser_ignores_snapshot_text_on_content_part_added() {
    let mut p = ResponsesSseParser::new();
    let out = p
        .handle_event(
            "response.content_part.added",
            r#"{"type":"response.content_part.added","item_id":"msg_2","part":{"type":"output_text","text":"hello from part added"}}"#,
        )
        .unwrap();
    assert!(out.is_none());
}

#[test]
fn parser_emits_token_on_content_part_done_without_prior_delta() {
    let mut p = ResponsesSseParser::new();
    let out = p
        .handle_event(
            "response.content_part.done",
            r#"{"type":"response.content_part.done","item_id":"msg_3","part":{"type":"output_text","text":"hello from part done"}}"#,
        )
        .unwrap();
    match out {
        Some(LLMChunk::Token(t)) => assert_eq!(t, "hello from part done"),
        other => panic!("expected token, got {other:?}"),
    }
}

#[test]
fn parser_empty_or_non_text_content_part_done_does_not_hide_completed_message() {
    let done_payloads = [
        r#"{"type":"response.content_part.done","item_id":"msg_terminal","output_index":0,"content_index":0,"part":{"type":"output_text","text":""}}"#,
        r#"{"type":"response.content_part.done","item_id":"msg_terminal","output_index":0,"content_index":0,"part":{"type":"refusal","refusal":"not output text"}}"#,
    ];

    for done_payload in done_payloads {
        let mut parser = ResponsesSseParser::new();
        let done = parser
            .handle_event("response.content_part.done", done_payload)
            .expect("content part done");
        assert!(done.is_none());

        let completed = parser
            .handle_event_multi(
                "response.completed",
                r#"{"type":"response.completed","response":{"output":[{"id":"msg_terminal","type":"message","content":[{"type":"output_text","text":"real terminal text"}]}]}}"#,
            )
            .expect("completed event");

        assert_eq!(completed.len(), 2);
        assert!(matches!(
            &completed[0],
            LLMChunk::Token(text) if text == "real terminal text"
        ));
        assert!(matches!(completed[1], LLMChunk::Done));
    }
}

#[test]
fn parser_skips_content_part_done_after_text_stream_for_same_item() {
    assert_streamed_once(
        (
            "response.output_text.delta",
            r#"{"type":"response.output_text.delta","item_id":"msg_4","delta":"hello"}"#,
        ),
        (
            "response.content_part.done",
            r#"{"type":"response.content_part.done","item_id":"msg_4","part":{"type":"output_text","text":"hello"}}"#,
        ),
        LLMChunk::Token("hello".to_string()),
    );
}

#[test]
fn parser_ignores_message_output_item_added_snapshot() {
    let mut p = ResponsesSseParser::new();
    let out = p
        .handle_event(
            "response.output_item.added",
            r#"{"type":"response.output_item.added","item":{"id":"msg_added_1","type":"message","content":[{"type":"output_text","text":"thinking before tool"}]}}"#,
        )
        .unwrap();
    assert!(out.is_none());
}

#[test]
fn parser_emits_message_output_item_done_after_added_snapshot() {
    let mut p = ResponsesSseParser::new();
    let _ = p
        .handle_event(
            "response.output_item.added",
            r#"{"type":"response.output_item.added","item":{"id":"msg_added_2","type":"message","content":[{"type":"output_text","text":"thinking"}]}}"#,
        )
        .unwrap();

    let out = p
        .handle_event(
            "response.output_item.done",
            r#"{"type":"response.output_item.done","item":{"id":"msg_added_2","type":"message","content":[{"type":"output_text","text":"thinking"}]}}"#,
        )
        .unwrap();
    match out {
        Some(LLMChunk::Token(t)) => assert_eq!(t, "thinking"),
        other => panic!("expected token, got {other:?}"),
    }
}

#[test]
fn parser_emits_token_from_message_output_item_done_when_no_deltas_seen() {
    let mut p = ResponsesSseParser::new();
    let out = p
        .handle_event(
            "response.output_item.done",
            r#"{"type":"response.output_item.done","item":{"id":"msg_1","type":"message","content":[{"type":"output_text","text":"hello from item"}]}}"#,
        )
        .unwrap();

    match out {
        Some(LLMChunk::Token(t)) => assert_eq!(t, "hello from item"),
        other => panic!("expected token, got {other:?}"),
    }
}

#[test]
fn parser_skips_message_output_item_done_when_text_delta_already_streamed() {
    assert_streamed_once(
        (
            "response.output_text.delta",
            r#"{"type":"response.output_text.delta","item_id":"msg_1","delta":"hello"}"#,
        ),
        (
            "response.output_item.done",
            r#"{"type":"response.output_item.done","item":{"id":"msg_1","type":"message","content":[{"type":"output_text","text":"hello"}]}}"#,
        ),
        LLMChunk::Token("hello".to_string()),
    );
}

#[test]
fn parser_avoids_duplicate_text_when_snapshot_and_delta_channels_overlap() {
    let mut p = ResponsesSseParser::new();

    let mut emitted = Vec::new();

    let out = p
        .handle_event(
            "response.output_item.added",
            r#"{"type":"response.output_item.added","item":{"id":"msg_overlap","type":"message","content":[{"type":"output_text","text":"hello"}]}}"#,
        )
        .unwrap();
    if let Some(chunk) = out {
        emitted.push(chunk);
    }

    let out = p
        .handle_event(
            "response.content_part.added",
            r#"{"type":"response.content_part.added","item_id":"msg_overlap","part":{"type":"output_text","text":"hello"}}"#,
        )
        .unwrap();
    if let Some(chunk) = out {
        emitted.push(chunk);
    }

    let out = p
        .handle_event(
            "response.output_text.delta",
            r#"{"type":"response.output_text.delta","item_id":"msg_overlap","delta":"hello"}"#,
        )
        .unwrap();
    if let Some(chunk) = out {
        emitted.push(chunk);
    }

    let out = p
        .handle_event(
            "response.output_text.done",
            r#"{"type":"response.output_text.done","item_id":"msg_overlap","text":"hello"}"#,
        )
        .unwrap();
    if let Some(chunk) = out {
        emitted.push(chunk);
    }

    let out = p
        .handle_event(
            "response.output_item.done",
            r#"{"type":"response.output_item.done","item":{"id":"msg_overlap","type":"message","content":[{"type":"output_text","text":"hello"}]}}"#,
        )
        .unwrap();
    if let Some(chunk) = out {
        emitted.push(chunk);
    }

    let tokens: Vec<String> = emitted
        .into_iter()
        .filter_map(|chunk| match chunk {
            LLMChunk::Token(text) => Some(text),
            _ => None,
        })
        .collect();

    assert_eq!(tokens, vec!["hello".to_string()]);
}

#[test]
fn parser_emits_single_token_when_done_channels_repeat_same_text_with_different_item_ids() {
    let mut p = ResponsesSseParser::new();
    let mut emitted = Vec::new();

    let out = p
        .handle_event(
            "response.output_text.done",
            r#"{"type":"response.output_text.done","item_id":"msg_a","output_index":0,"content_index":0,"text":"Hi! What can I help you with?"}"#,
        )
        .unwrap();
    if let Some(chunk) = out {
        emitted.push(chunk);
    }

    let out = p
        .handle_event(
            "response.content_part.done",
            r#"{"type":"response.content_part.done","item_id":"msg_b","output_index":0,"part":{"type":"output_text","text":"Hi! What can I help you with?"}}"#,
        )
        .unwrap();
    if let Some(chunk) = out {
        emitted.push(chunk);
    }

    let out = p
        .handle_event(
            "response.output_item.done",
            r#"{"type":"response.output_item.done","output_index":0,"item":{"id":"msg_c","type":"message","content":[{"type":"output_text","text":"Hi! What can I help you with?"}]}}"#,
        )
        .unwrap();
    if let Some(chunk) = out {
        emitted.push(chunk);
    }

    let tokens: Vec<String> = emitted
        .into_iter()
        .filter_map(|chunk| match chunk {
            LLMChunk::Token(text) => Some(text),
            _ => None,
        })
        .collect();
    assert_eq!(tokens, vec!["Hi! What can I help you with?".to_string()]);
}

#[test]
fn unindexed_done_does_not_hide_a_later_distinct_part() {
    let mut parser = ResponsesSseParser::new();
    let mut text = String::new();
    for frame in [
        r#"{"output_index":0,"content_index":0,"text":"first"}"#,
        r#"{"output_index":0,"text":"first"}"#,
        r#"{"output_index":0,"content_index":1,"text":"second"}"#,
        r#"{"output_index":0,"content_index":1,"text":"second"}"#,
    ] {
        if let Some(LLMChunk::Token(token)) = parser
            .handle_event("response.output_text.done", frame)
            .unwrap()
        {
            text.push_str(&token);
        }
    }
    assert_eq!(text, "firstsecond");
}
