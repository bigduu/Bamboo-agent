use super::super::messages_to_responses_input_json;
use crate::models::{ContentPart, ImageUrl};
use bamboo_domain::{FunctionCall, Message, MessagePhase, ToolCall};

#[test]
fn messages_to_responses_input_json_serializes_tool_calls_structurally() {
    let messages = vec![
        Message::assistant(
            "Calling a tool...",
            Some(vec![ToolCall {
                id: "call_1".to_string(),
                tool_type: "function".to_string(),
                function: FunctionCall {
                    name: "search".to_string(),
                    arguments: r#"{"q":"x"}"#.to_string(),
                },
            }]),
        ),
        Message::tool_result("call_1", "result payload"),
    ];

    let out = messages_to_responses_input_json(&messages);
    // Should produce 3 items: assistant message, function_call, function_call_output
    assert_eq!(out.len(), 3);

    // Item 0: assistant message with text content
    assert_eq!(out[0]["type"], "message");
    assert_eq!(out[0]["role"], "assistant");
    assert_eq!(out[0]["content"], "Calling a tool...");
    assert_eq!(out[0]["phase"], "commentary");

    // Item 1: structured function_call
    assert_eq!(out[1]["type"], "function_call");
    assert_eq!(out[1]["call_id"], "call_1");
    assert_eq!(out[1]["name"], "search");
    assert_eq!(out[1]["arguments"], r#"{"q":"x"}"#);

    // Item 2: structured function_call_output
    assert_eq!(out[2]["type"], "function_call_output");
    assert_eq!(out[2]["call_id"], "call_1");
    assert_eq!(out[2]["output"], "result payload");
}

#[test]
fn messages_to_responses_input_json_assistant_with_only_tool_calls_no_text() {
    // When assistant has empty content and tool_calls, skip the message item
    let messages = vec![
        Message::assistant(
            "",
            Some(vec![ToolCall {
                id: "call_1".to_string(),
                tool_type: "function".to_string(),
                function: FunctionCall {
                    name: "read_file".to_string(),
                    arguments: r#"{"path":"/tmp/test"}"#.to_string(),
                },
            }]),
        ),
        Message::tool_result("call_1", "file contents"),
    ];

    let out = messages_to_responses_input_json(&messages);
    // Should produce 2 items: function_call, function_call_output (no empty assistant message)
    assert_eq!(out.len(), 2);

    assert_eq!(out[0]["type"], "function_call");
    assert_eq!(out[0]["call_id"], "call_1");
    assert_eq!(out[0]["name"], "read_file");

    assert_eq!(out[1]["type"], "function_call_output");
    assert_eq!(out[1]["call_id"], "call_1");
    assert_eq!(out[1]["output"], "file contents");
}

#[test]
fn messages_to_responses_input_json_multiple_tool_calls_in_one_round() {
    let messages = vec![
        Message::user("Search and read"),
        Message::assistant(
            "",
            Some(vec![
                ToolCall {
                    id: "call_1".to_string(),
                    tool_type: "function".to_string(),
                    function: FunctionCall {
                        name: "search".to_string(),
                        arguments: r#"{"q":"test"}"#.to_string(),
                    },
                },
                ToolCall {
                    id: "call_2".to_string(),
                    tool_type: "function".to_string(),
                    function: FunctionCall {
                        name: "read_file".to_string(),
                        arguments: r#"{"path":"/tmp"}"#.to_string(),
                    },
                },
            ]),
        ),
        Message::tool_result("call_1", "search results"),
        Message::tool_result("call_2", "file contents"),
    ];

    let out = messages_to_responses_input_json(&messages);
    // user_msg + 2x function_call + 2x function_call_output = 5 items
    assert_eq!(out.len(), 5);

    assert_eq!(out[0]["type"], "message");
    assert_eq!(out[0]["role"], "user");

    assert_eq!(out[1]["type"], "function_call");
    assert_eq!(out[1]["call_id"], "call_1");
    assert_eq!(out[1]["name"], "search");

    assert_eq!(out[2]["type"], "function_call");
    assert_eq!(out[2]["call_id"], "call_2");
    assert_eq!(out[2]["name"], "read_file");

    assert_eq!(out[3]["type"], "function_call_output");
    assert_eq!(out[3]["call_id"], "call_1");

    assert_eq!(out[4]["type"], "function_call_output");
    assert_eq!(out[4]["call_id"], "call_2");
}

#[test]
fn messages_to_responses_input_json_tool_result_without_call_id_falls_back() {
    let messages = vec![Message::tool_result("", "orphan result")];

    let out = messages_to_responses_input_json(&messages);
    assert_eq!(out.len(), 1);
    // Fallback: degrade to user message with prefix
    assert_eq!(out[0]["type"], "message");
    assert_eq!(out[0]["role"], "user");
    assert!(out[0]["content"]
        .as_str()
        .unwrap_or("")
        .contains("[tool_result]"));
}

/// #237 finding 6: a tool result carrying an image (e.g. an MCP screenshot)
/// must reach the Responses API as a typed content array (`input_text` +
/// `input_image`), not have the image silently dropped.
#[test]
fn messages_to_responses_input_json_tool_result_preserves_images() {
    let messages = vec![Message::tool_result_with_images(
        "call_1",
        "screenshot captured",
        true,
        vec![bamboo_domain::ToolResultImage {
            mime_type: "image/png".to_string(),
            data: "AAAA".to_string(),
        }],
    )];

    let out = messages_to_responses_input_json(&messages);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0]["type"], "function_call_output");
    assert_eq!(out[0]["call_id"], "call_1");

    let output = &out[0]["output"];
    let arr = output.as_array().expect("output should be a typed array");
    // The text result is preserved as an input_text part...
    assert!(
        arr.iter()
            .any(|p| p["type"] == "input_text" && p["text"] == "screenshot captured"),
        "text part missing: {output}"
    );
    // ...and the image is preserved as an input_image part.
    assert!(
        arr.iter()
            .any(|p| p["type"] == "input_image" && p["image_url"] == "data:image/png;base64,AAAA"),
        "image part missing: {output}"
    );
}

/// A text-only tool result stays a plain string output (unchanged).
#[test]
fn messages_to_responses_input_json_text_only_tool_result_stays_string() {
    let messages = vec![Message::tool_result("call_9", "plain text result")];
    let out = messages_to_responses_input_json(&messages);
    assert_eq!(out[0]["type"], "function_call_output");
    assert_eq!(out[0]["output"], "plain text result");
}

/// A tool result with an image but no call_id still preserves the image on
/// the degraded user-message fallback path.
#[test]
fn messages_to_responses_input_json_tool_result_image_fallback_preserves_image() {
    let messages = vec![Message::tool_result_with_images(
        "",
        "orphan screenshot",
        true,
        vec![bamboo_domain::ToolResultImage {
            mime_type: "image/png".to_string(),
            data: "BBBB".to_string(),
        }],
    )];

    let out = messages_to_responses_input_json(&messages);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0]["type"], "message");
    assert_eq!(out[0]["role"], "user");
    let arr = out[0]["content"]
        .as_array()
        .expect("fallback content should be a typed array");
    assert!(arr
        .iter()
        .any(|p| p["type"] == "input_text"
            && p["text"].as_str().unwrap_or("").contains("[tool_result]")));
    assert!(arr
        .iter()
        .any(|p| p["type"] == "input_image" && p["image_url"] == "data:image/png;base64,BBBB"));
}

#[test]
fn messages_to_responses_input_json_system_and_user_messages() {
    let messages = vec![Message::system("You are helpful"), Message::user("Hello")];

    let out = messages_to_responses_input_json(&messages);
    assert_eq!(out.len(), 2);
    assert_eq!(out[0]["type"], "message");
    assert_eq!(out[0]["role"], "system");
    assert_eq!(out[0]["content"], "You are helpful");
    assert_eq!(out[1]["type"], "message");
    assert_eq!(out[1]["role"], "user");
    assert_eq!(out[1]["content"], "Hello");
}

#[test]
fn messages_to_responses_input_json_assistant_without_tool_calls() {
    let messages = vec![Message::assistant("Just a text reply", None)];

    let out = messages_to_responses_input_json(&messages);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0]["type"], "message");
    assert_eq!(out[0]["role"], "assistant");
    assert_eq!(out[0]["content"], "Just a text reply");
    assert_eq!(out[0]["phase"], "final_answer");
}

#[test]
fn messages_to_responses_input_json_uses_output_text_for_assistant_in_typed_content_mode() {
    let messages = vec![
        Message::user_with_parts(
            "Describe this image",
            vec![ContentPart::ImageUrl {
                image_url: ImageUrl {
                    url: "https://example.com/image.png".to_string(),
                    detail: None,
                },
            }]
            .into_iter()
            .map(Into::into)
            .collect(),
        ),
        Message::assistant("It is a screenshot.", None),
    ];

    let out = messages_to_responses_input_json(&messages);
    assert_eq!(out.len(), 2);
    assert_eq!(out[1]["type"], "message");
    assert_eq!(out[1]["role"], "assistant");
    assert_eq!(out[1]["content"][0]["type"], "output_text");
    assert_eq!(out[1]["content"][0]["text"], "It is a screenshot.");
}

#[test]
fn messages_to_responses_input_json_honors_explicit_assistant_phase() {
    let mut assistant = Message::assistant("intermediate narration", None);
    assistant.phase = Some(MessagePhase::Commentary);

    let out = messages_to_responses_input_json(&[assistant]);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0]["type"], "message");
    assert_eq!(out[0]["role"], "assistant");
    assert_eq!(out[0]["phase"], "commentary");
}
