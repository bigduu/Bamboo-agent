use super::fixtures::*;
use crate::models::{ContentPart, ImageUrl};
use bamboo_domain::{FunctionCall, Message, ReasoningEffort, ToolCall};
use serde_json::{json, Value};

#[test]
fn malformed_stream_warnings_never_include_raw_provider_payloads() {
    const SENTINEL: &str = "LOG_SENTINEL_/private/credential.json";
    let _capture_lock = EVENT_CAPTURE_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let capture = EventCapture::default();
    let events = capture.events.clone();
    let _guard = tracing::subscriber::set_default(capture);
    tracing::callsite::rebuild_interest_cache();
    let mut state = super::AnthropicStreamState::default();

    for (event, payload) in [
        (
            "content_block_start",
            json!({"content_block":{"type":"server_tool_use","input":{"pattern":SENTINEL}}}),
        ),
        (
            "content_block_start",
            json!({"index":1,"content_block":{"type":"tool_use","name":"unsafe","input":{"credential":SENTINEL}}}),
        ),
        (
            "content_block_delta",
            json!({"delta":{"type":"input_json_delta","partial_json":SENTINEL}}),
        ),
        (
            "content_block_delta",
            json!({"index":99,"delta":{"type":"input_json_delta","partial_json":SENTINEL}}),
        ),
    ] {
        super::parse_anthropic_sse_event(&mut state, event, &payload.to_string()).unwrap();
    }
    super::parse_anthropic_sse_event(
        &mut state,
        "message_delta",
        &format!("{{\"secret\":\"{SENTINEL}\""),
    )
    .unwrap();
    let mut warnings = super::tool_input::ToolInputWarnings::default();
    let _ = warnings.input("private-payload-test", "invalid", "fixture_tool", SENTINEL);
    let _ = warnings.input(
        "private-payload-test",
        "scalar",
        "fixture_tool",
        &json!(SENTINEL).to_string(),
    );
    warnings.report();

    let logs = events
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .join("\n");
    assert!(!logs.contains(SENTINEL));
    assert!(logs.contains("payload_len"));
}

#[test]
fn selected_effort_is_not_converted_to_a_thinking_budget() {
    for effort in [
        ReasoningEffort::Disabled,
        ReasoningEffort::Low,
        ReasoningEffort::Medium,
        ReasoningEffort::High,
        ReasoningEffort::Xhigh,
        ReasoningEffort::Max,
    ] {
        for max_tokens in [1, 1024, 16384] {
            let body = super::build_anthropic_request(
                &[Message::user("hello")],
                &[],
                "custom-route",
                max_tokens,
                true,
                Some(effort),
                None,
            );
            let wire_effort = (effort != ReasoningEffort::Disabled).then(|| effort.as_str());
            assert_eq!(
                body.pointer("/output_config/effort")
                    .and_then(Value::as_str),
                wire_effort
            );
            assert_eq!(body["max_tokens"], max_tokens);
            assert_eq!(
                body["thinking"]["type"],
                if effort == ReasoningEffort::Disabled {
                    "disabled"
                } else {
                    "adaptive"
                }
            );
            assert!(body.pointer("/thinking/budget_tokens").is_none());
        }
    }
}

#[test]
fn system_messages_are_extracted_into_blocks_with_cache_control() {
    let messages = vec![
        Message::system("You are helpful."),
        Message::user("Hi"),
        Message::system("Be concise."),
        Message::assistant("Hello!", None),
    ];

    let out = super::build_anthropic_request(&messages, &[], "claude-test", 64, false, None, None);

    let system = out["system"]
        .as_array()
        .expect("system should be an array of blocks");
    assert_eq!(system.len(), 1);
    assert_eq!(system[0]["type"], "text");
    assert_eq!(system[0]["text"], "You are helpful.\n\nBe concise.");
    assert_eq!(system[0]["cache_control"]["type"], "ephemeral");
    assert_eq!(out["messages"].as_array().unwrap().len(), 2);
}

#[test]
fn system_field_absent_when_no_system_messages() {
    let messages = vec![Message::user("Hi")];

    let out = super::build_anthropic_request(&messages, &[], "claude-test", 64, false, None, None);

    assert!(out.get("system").is_none());
}

#[test]
fn structured_system_blocks_render_as_discrete_blocks_with_terminal_cache_control() {
    use bamboo_domain::{ContextBlockType, PromptBlock};
    // The canonical structured system field: three blocks in, three Anthropic
    // system text blocks out — the provider consumes Bamboo's block array
    // structurally instead of a pre-joined string.
    let system_blocks = vec![
        PromptBlock::new("base", ContextBlockType::Base, "BASE identity"),
        PromptBlock::new(
            "core_directives",
            ContextBlockType::CoreDirectives,
            "CORE rules",
        ),
        PromptBlock::new("env", ContextBlockType::EnvSnapshot, "ENV snapshot"),
    ];
    let messages = vec![Message::user("Hi")];

    let out = super::build_anthropic_request_with_cache_blocks(
        &messages,
        &system_blocks,
        &[],
        "claude-test",
        64,
        false,
        None,
        None,
        None,
        false,
    );

    let system = out["system"].as_array().expect("system is a block array");
    assert_eq!(system.len(), 3, "one wire block per PromptBlock");
    assert_eq!(system[0]["text"], "BASE identity");
    assert_eq!(system[1]["text"], "CORE rules");
    assert_eq!(system[2]["text"], "ENV snapshot");
    assert!(system.iter().all(|b| b["type"] == "text"));
    // Exactly ONE system cache breakpoint, on the LAST block (the default plan
    // caches the system) — identical caching to the single-joined-block form.
    assert!(system[0].get("cache_control").is_none());
    assert!(system[1].get("cache_control").is_none());
    assert_eq!(system[2]["cache_control"]["type"], "ephemeral");
    // The user turn is untouched in the message array.
    assert_eq!(out["messages"].as_array().unwrap().len(), 1);
}

#[test]
fn empty_system_blocks_fall_back_to_joined_system_messages() {
    use bamboo_domain::PromptBlock;
    // With no structured blocks, the system comes from the `System` messages,
    // byte-identical to the legacy path (multiple messages join into one block).
    let messages = vec![
        Message::system("You are helpful."),
        Message::system("Be concise."),
        Message::user("Hi"),
    ];
    let no_blocks: Vec<PromptBlock> = Vec::new();

    let out = super::build_anthropic_request_with_cache_blocks(
        &messages,
        &no_blocks,
        &[],
        "claude-test",
        64,
        false,
        None,
        None,
        None,
        false,
    );
    let system = out["system"].as_array().expect("system array");
    assert_eq!(system.len(), 1);
    assert_eq!(system[0]["text"], "You are helpful.\n\nBe concise.");
}

#[test]
fn tool_result_with_image_emits_text_and_image_blocks() {
    // An MCP screenshot result: text note + one image.
    let msg = Message::tool_result_with_images(
        "toolu_1",
        "screenshot 1280x536",
        true,
        vec![bamboo_domain::ToolResultImage {
            mime_type: "image/jpeg".to_string(),
            data: "AAAA".to_string(),
        }],
    );
    let v = super::message_to_anthropic_json(&msg, true, false, false)
        .expect("tool message should serialize");
    let block = &v["content"][0];
    assert_eq!(block["type"], "tool_result");
    assert_eq!(block["tool_use_id"], "toolu_1");
    let arr = block["content"]
        .as_array()
        .expect("tool_result content should be an array when images are present");
    assert!(arr
        .iter()
        .any(|b| b["type"] == "text" && b["text"] == "screenshot 1280x536"));
    let img = arr
        .iter()
        .find(|b| b["type"] == "image")
        .expect("an image block");
    assert_eq!(img["source"]["type"], "base64");
    assert_eq!(img["source"]["media_type"], "image/jpeg");
    assert_eq!(img["source"]["data"], "AAAA");
}

#[test]
fn tool_result_without_image_stays_plain_string() {
    // Regression: text-only tool results keep the cheap string form.
    let msg = Message::tool_result("toolu_2", "plain text");
    let v = super::message_to_anthropic_json(&msg, true, false, false)
        .expect("tool message should serialize");
    assert_eq!(v["content"][0]["type"], "tool_result");
    assert_eq!(v["content"][0]["content"], "plain text");
}

#[test]
fn older_tool_image_is_dropped_keeping_only_latest() {
    // With keep_image=false, an image-bearing tool result drops the image and
    // notes the omission (only the most recent screenshot is sent).
    let msg = Message::tool_result_with_images(
        "toolu_old",
        "screenshot 1",
        true,
        vec![bamboo_domain::ToolResultImage {
            mime_type: "image/jpeg".to_string(),
            data: "OLD".to_string(),
        }],
    );
    let v = super::message_to_anthropic_json(&msg, false, false, false)
        .expect("tool message should serialize");
    let content = &v["content"][0]["content"];
    // No image block — content is a plain string with the omission note.
    assert!(content.is_string(), "dropped image should leave a string");
    assert!(content.as_str().unwrap().contains("omitted"));
}

#[test]
fn stray_system_message_is_skipped_not_panicked() {
    // Regression for issue #22: a System message reaching the per-message
    // serializer (a malformed/legacy session loaded from storage, or a future
    // bug in system extraction) must NOT panic the process. It is logged and
    // dropped (None), and the surrounding User/Assistant messages survive
    // intact in the resulting Anthropic `messages` array.
    use serde_json::Value;

    // (a) Direct: a System message serializes to None instead of panicking.
    let system_msg = Message::system("You are a robot.");
    assert!(
        super::message_to_anthropic_json(&system_msg, true, false, false).is_none(),
        "a System message must serialize to None (skipped), not panic"
    );

    // (b) In context: the conversation array is consumed the way an
    // Option-returning serializer should be — None entries are filtered out
    // (filter_map), the rest survive. Reaching these assertions also proves
    // the System message did NOT panic.
    let conversation = [
        Message::system("You are a robot."),
        Message::user("Hello"),
        Message::assistant("Hi there!", None),
    ];
    let serialized: Vec<Value> = conversation
        .iter()
        .filter_map(|m| super::message_to_anthropic_json(m, true, false, false))
        .collect();

    // The System message is omitted; User + Assistant survive, in order.
    assert_eq!(
        serialized.len(),
        2,
        "system message must be skipped, leaving user + assistant"
    );
    assert_eq!(serialized[0]["role"], "user");
    assert_eq!(serialized[0]["content"][0]["text"], "Hello");
    assert_eq!(serialized[1]["role"], "assistant");
    // No null/placeholder entry sneaks in for the skipped system message.
    assert!(
        serialized.iter().all(|m| !m.is_null()),
        "a skipped system message must be omitted, not emitted as null"
    );
}

#[test]
fn messages_to_anthropic_json_skips_stray_system_on_production_path() {
    // Regression for issue #22, but exercising the REAL production path.
    // `messages_to_anthropic_json` is the function `build_anthropic_request`
    // actually calls; unlike the synthetic `filter_map` consumer in
    // `stray_system_message_is_skipped_not_panicked`, this runs the
    // provider's own System-routing arm (→ top-level `system` field) AND
    // the let-else skip + out_ids population, so it catches regressions in
    // how the two are wired together.
    let system = Message::system("You are a robot.");
    let user = Message::user("Hello");
    let assistant = Message::assistant("Hi there!", None);

    // Capture the originating ids so we can assert out_ids tracks them
    // exactly — the System message's id must NOT appear in out_ids.
    let user_id = user.id.clone();
    let assistant_id = assistant.id.clone();

    let messages = [system, user, assistant];
    let (system_val, out, out_ids) =
        super::messages_to_anthropic_json(&messages, &[], false, false, None);

    // (a) The System message is routed into the top-level `system` field.
    let system_value =
        system_val.expect("the System message must populate the top-level `system` field");
    let system_arr = system_value
        .as_array()
        .expect("`system` should be an array of text blocks");
    assert_eq!(system_arr.len(), 1);
    assert_eq!(system_arr[0]["type"], "text");
    assert_eq!(system_arr[0]["text"], "You are a robot.");

    // (b) The `messages` array omits the System message entirely — no null
    // entry, order preserved, User then Assistant.
    assert_eq!(
        out.len(),
        2,
        "system message must be skipped, leaving user + assistant"
    );
    assert_eq!(out[0]["role"], "user");
    assert_eq!(out[0]["content"][0]["type"], "text");
    assert_eq!(out[0]["content"][0]["text"], "Hello");
    assert_eq!(out[1]["role"], "assistant");
    assert!(
        out.iter().all(|m| !m.is_null()),
        "a skipped system message must be omitted, not emitted as null"
    );

    // (c) out_ids mirrors the surviving messages 1:1 — the System message's
    // id is absent, the User/Assistant ids are present in order. Each output
    // message carries its source id(s); here no same-role coalescing occurs so
    // each slot holds exactly one id.
    assert_eq!(out_ids.len(), 2);
    assert_eq!(out_ids[0][0].id, user_id);
    assert_eq!(out_ids[1][0].id, assistant_id);

    // (d) KEY INVARIANT: the parallel id vector stays in lockstep with the
    // messages array, so cache-breakpoint placement by id never desyncs.
    assert_eq!(
        out.len(),
        out_ids.len(),
        "out_ids must stay parallel to the messages array"
    );
}

#[test]
fn messages_to_anthropic_json_skips_multiple_stray_system_messages() {
    // Every stray System message is routed to the top-level `system` field;
    // none survives into the `messages` array, no matter how many appear.
    let messages = [
        Message::system("Rule one."),
        Message::system("Rule two."),
        Message::user("Hello"),
        Message::assistant("Hi!", None),
    ];
    let (system_val, out, out_ids) =
        super::messages_to_anthropic_json(&messages, &[], false, false, None);

    // Both system messages are joined into the system field.
    let system_value =
        system_val.expect("system messages must populate the top-level `system` field");
    let system_arr = system_value
        .as_array()
        .expect("`system` should be an array of text blocks");
    assert_eq!(system_arr.len(), 1);
    assert_eq!(system_arr[0]["text"], "Rule one.\n\nRule two.");

    // Only User + Assistant survive in the messages array.
    assert_eq!(out.len(), 2);
    assert_eq!(out[0]["role"], "user");
    assert_eq!(out[1]["role"], "assistant");
    assert!(
        out.iter().all(|m| !m.is_null()),
        "skipped system messages must be omitted, not emitted as null"
    );

    // Parity invariant holds with multiple skipped messages.
    assert_eq!(
        out.len(),
        out_ids.len(),
        "out_ids must stay parallel to the messages array"
    );
}

fn history_warning_capture() -> (tracing::subscriber::DefaultGuard, EventCapture) {
    let capture = EventCapture::default();
    let guard = tracing::subscriber::set_default(capture.clone());
    tracing::callsite::rebuild_interest_cache();
    (guard, capture)
}

fn warning_test_call(id: String, arguments: &str) -> ToolCall {
    ToolCall {
        id,
        tool_type: "function".into(),
        function: FunctionCall {
            name: "fixture_tool".into(),
            arguments: arguments.into(),
        },
    }
}

#[test]
fn unchanged_anthropic_history_and_response_warn_once_per_fallback_block() {
    let _lock = EVENT_CAPTURE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (_guard, capture) = history_warning_capture();
    let calls = (0..346)
        .map(|n| warning_test_call(format!("history_{n}"), "{"))
        .chain([warning_test_call("empty".into(), "")])
        .collect::<Vec<_>>();
    let mut messages = vec![
        Message::user("history"),
        Message::assistant("", Some(calls.clone())),
    ];
    messages.extend(
        calls
            .iter()
            .map(|call| Message::tool_result(&call.id, "result")),
    );
    for replay in 0..16 {
        let wire = super::build_anthropic_request(&messages, &[], "model", 256, false, None, None);
        let uses = wire["messages"][1]["content"].as_array().unwrap();
        let results = wire["messages"][2]["content"].as_array().unwrap();
        assert_eq!(uses.len(), calls.len());
        assert_eq!(results.len(), calls.len());
        for (idx, call) in calls.iter().enumerate() {
            assert_eq!(uses[idx]["id"], call.id);
            assert_eq!(results[idx]["tool_use_id"], call.id);
            let expected = if call.id == "empty" {
                json!({})
            } else {
                json!({"_raw":"{"})
            };
            assert_eq!(uses[idx]["input"], expected);
        }
        let warnings = capture
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| e.contains("error_kind=Eof"))
            .count();
        assert_eq!(warnings, 346, "history render {replay}");
    }

    // A new message can reuse a tool ID from an earlier message.
    messages.push(Message::assistant(
        "",
        Some(vec![warning_test_call("history_0".into(), "{")]),
    ));
    super::build_anthropic_request(&messages, &[], "model", 256, false, None, None);

    for (response_id, arguments) in [
        ("response-a-3479", "[42]"),
        ("response-a-3479", "[42]"),
        ("response-b-3479", "[42]"),
        ("response-b-3479", "!"),
        ("response-b-3479", "!"),
    ] {
        let response = serde_json::from_value(json!({
            "id": response_id, "choices": [{"index": 0, "finish_reason": "tool_calls",
                "message": {"role": "assistant", "content": "", "tool_calls": [{
                    "id": "same-tool-id", "type": "function",
                    "function": {"name": "fixture_tool", "arguments": arguments}
                }]}
            }]
        }))
        .unwrap();
        let converted = super::convert_messages_response(response, "model")
            .unwrap_or_else(|err| panic!("{}", err.message));
        assert_eq!(
            serde_json::to_value(converted).unwrap()["content"][0]["input"],
            json!({"_raw":arguments})
        );
    }
    let events = capture.events.lock().unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|e| e.contains("error_kind=Syntax"))
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| e.contains("error_kind=Eof"))
            .count(),
        347
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| e.contains("valid JSON but not an object"))
            .count(),
        2
    );
}

#[test]
fn repeated_tool_ids_in_anonymous_messages_and_proxy_responses_each_warn_once() {
    use crate::api::models::ChatMessage;
    use crate::protocol::FromProvider;
    let _lock = EVENT_CAPTURE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (_guard, capture) = history_warning_capture();
    let call = |id: &str, name: &str| {
        json!({
            "id":id, "type":"function", "function":{"name":name,"arguments":"{"}
        })
    };
    let imported = |calls: Vec<Value>| {
        let msg: ChatMessage = serde_json::from_value(json!({
            "role":"assistant", "content":"", "tool_calls":calls
        }))
        .unwrap();
        let message = Message::from_provider(msg).unwrap();
        assert!(message.id.is_empty());
        message
    };
    let count = || {
        capture
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| e.contains("error_kind=Eof"))
            .count()
    };
    for _ in 0..3 {
        let messages = [
            imported(vec![
                call("repeat", "first"),
                call("repeat", "first"),
                call("repeat", "other"),
            ]),
            imported(vec![
                call("repeat", "first"),
                call("", "other"),
                call("", "other"),
            ]),
        ];
        let wire = super::build_anthropic_request(&messages, &[], "model", 256, false, None, None);
        let blocks = wire["messages"][0]["content"].as_array().unwrap();
        assert_eq!(blocks.len(), 6);
        assert!(blocks
            .iter()
            .all(|block| block["input"] == json!({"_raw":"{"})));
        assert_eq!(count(), 6);
    }

    for (copies, expected) in [(2, 8), (2, 8), (3, 9), (3, 9)] {
        let response = serde_json::from_value(json!({
            "id":"duplicates-proxy-3479", "choices":[{"index":0,"finish_reason":"tool_calls",
                "message":{"role":"assistant","content":"","tool_calls":vec![call("repeat","first"); copies]}
            }]
        })).unwrap();
        let converted = super::convert_messages_response(response, "model")
            .unwrap_or_else(|err| panic!("{}", err.message));
        assert_eq!(converted.content.len(), copies);
        assert_eq!(count(), expected);
    }
}

#[test]
fn oversized_anthropic_tool_input_batches_report_once_without_evicting_themselves() {
    let _lock = EVENT_CAPTURE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let (_guard, capture) = history_warning_capture();
    let count = bamboo_domain::bounded_dedup::DEFAULT_BOUNDED_FINGERPRINT_CAPACITY + 1;
    let calls = (0..count)
        .map(|n| warning_test_call(format!("oversize_{n}"), "{"))
        .collect();
    let mut messages = vec![Message::assistant("", Some(calls))];
    let render = |messages: &[Message]| {
        super::build_anthropic_request(messages, &[], "model", 256, false, None, None)
    };
    let wire = render(&messages);
    assert_eq!(render(&messages), wire);
    assert_eq!(
        wire["messages"][0]["content"].as_array().unwrap().len(),
        count
    );
    messages[0]
        .tool_calls
        .as_mut()
        .unwrap()
        .push(warning_test_call("extra".into(), "{"));
    let _ = render(&messages);
    let events = capture.events.lock().unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|e| e.contains("for a large batch"))
            .count(),
        2
    );
    assert!(!events.iter().any(|e| e.contains("error_kind=Eof")));
}

#[test]
fn tool_arguments_to_input_always_yields_an_object() {
    let mut warnings = super::tool_input::ToolInputWarnings::default();
    let mut tool_arguments_to_input =
        |args: &str| warnings.input("wire-shapes", "call", "fixture_tool", args);
    // Anthropic requires `tool_use.input` to be a JSON object; a non-object
    // input is a 400 `invalid_request_error` that then poisons every
    // subsequent request in the session (the reported session-brick).

    // empty / whitespace-only (a zero-argument tool call) -> {}
    assert_eq!(tool_arguments_to_input(""), serde_json::json!({}));
    assert_eq!(tool_arguments_to_input("   "), serde_json::json!({}));

    // a real object passes through unchanged
    assert_eq!(
        tool_arguments_to_input(r#"{"q":"rust"}"#),
        serde_json::json!({ "q": "rust" })
    );

    // valid-but-non-object JSON must NOT pass through -> `_raw` object
    for non_object in ["42", "true", "null", "[1,2,3]", "\"a string\""] {
        let v = tool_arguments_to_input(non_object);
        assert!(
            v.is_object(),
            "{non_object:?} must map to an object, got {v}"
        );
        assert_eq!(v["_raw"], non_object);
    }

    // invalid JSON -> `_raw` object
    let v = tool_arguments_to_input("not json");
    assert!(v.is_object());
    assert_eq!(v["_raw"], "not json");
}

#[test]
fn messages_to_anthropic_json_skips_system_between_tool_use_and_result() {
    // A stray System message wedged between an assistant tool_use and its
    // tool_result must be routed to `system` and NOT break the pairing:
    // tool_use and tool_result stay adjacent in the messages array.
    let tool_call = ToolCall {
        id: "call_1".to_string(),
        tool_type: "function".to_string(),
        function: FunctionCall {
            name: "search".to_string(),
            arguments: r#"{"q":"rust"}"#.to_string(),
        },
    };
    let messages = [
        Message::assistant("", Some(vec![tool_call])),
        Message::system("mid-conversation system"),
        Message::tool_result("call_1", "found it"),
    ];
    let (system_val, out, out_ids) =
        super::messages_to_anthropic_json(&messages, &[], false, false, None);

    // The wedged System message is routed to the system field, not dropped.
    assert!(
        system_val.is_some(),
        "the mid-conversation System message must populate the `system` field"
    );

    // Two messages survive, adjacent and paired: assistant tool_use then
    // user tool_result referencing the same tool_use_id.
    assert_eq!(out.len(), 2);
    assert_eq!(out[0]["role"], "assistant");
    assert_eq!(out[0]["content"][0]["type"], "tool_use");
    assert_eq!(out[0]["content"][0]["id"], "call_1");
    assert_eq!(out[1]["role"], "user");
    assert_eq!(out[1]["content"][0]["type"], "tool_result");
    assert_eq!(out[1]["content"][0]["tool_use_id"], "call_1");
    assert!(
        out.iter().all(|m| !m.is_null()),
        "skipped system message must be omitted, not emitted as null"
    );

    // Parity invariant holds even with the interleaved System message.
    assert_eq!(
        out.len(),
        out_ids.len(),
        "out_ids must stay parallel to the messages array"
    );
}

#[test]
fn vision_messages_keep_every_image_in_the_latest_tool_batch() {
    let img = |d: &str| bamboo_domain::ToolResultImage {
        mime_type: "image/png".to_string(),
        data: d.to_string(),
    };
    let messages = vec![
        Message::user("look"),
        Message::tool_result_with_images("old", "old shot", true, vec![img("OLDER")]),
        Message::assistant("inspect both files", None),
        Message::tool_result_with_images("first", "first shot", true, vec![img("FIRST")]),
        Message::tool_result_with_images("second", "second shot", true, vec![img("SECOND")]),
    ];
    let plan = crate::cache::PromptCachePlan {
        anthropic_history: Some(crate::cache::AnthropicHistoryCache {
            newest_message_id: messages[4].id.clone(),
            previous_message_id: None,
            external_memory_message_id: None,
        }),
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
    let dumped = out.to_string();
    assert!(dumped.contains("FIRST"));
    assert!(dumped.contains("SECOND"));
    assert!(!dumped.contains("OLDER"));
    assert!(dumped.contains("omitted"));
    assert_eq!(
        out["messages"][1]["content"][0]["cache_control"]["type"],
        "ephemeral"
    );
    assert!(out["messages"][2]["content"]
        .as_array()
        .unwrap()
        .iter()
        .all(|block| block.get("cache_control").is_none()));
}

#[test]
fn messages_keep_only_the_most_recent_tool_image() {
    let img = |d: &str| bamboo_domain::ToolResultImage {
        mime_type: "image/jpeg".to_string(),
        data: d.to_string(),
    };
    let messages = vec![
        Message::user("look"),
        Message::tool_result_with_images("t1", "shot1", true, vec![img("FIRST")]),
        Message::assistant("take another screenshot", None),
        Message::tool_result_with_images("t2", "shot2", true, vec![img("LAST")]),
    ];
    let out = super::build_anthropic_request(&messages, &[], "claude-test", 64, false, None, None);
    let dumped = out.to_string();
    // The most recent image survives; the older one is dropped.
    assert!(dumped.contains("LAST"), "latest screenshot must be sent");
    assert!(
        !dumped.contains("FIRST"),
        "older screenshot must be dropped"
    );
}

#[test]
fn tool_messages_become_tool_result_blocks() {
    let messages = vec![Message::tool_result("call_1", "OK")];

    let out = super::build_anthropic_request(&messages, &[], "claude-test", 64, false, None, None);

    assert_eq!(out["messages"].as_array().unwrap().len(), 1);
    assert_eq!(out["messages"][0]["role"], "user");
    assert_eq!(out["messages"][0]["content"][0]["type"], "tool_result");
    assert_eq!(out["messages"][0]["content"][0]["tool_use_id"], "call_1");
    assert_eq!(out["messages"][0]["content"][0]["content"], "OK");
}

#[test]
fn assistant_tool_calls_become_tool_use_blocks_with_parsed_json_input() {
    let tool_call = ToolCall {
        id: "call_1".to_string(),
        tool_type: "function".to_string(),
        function: FunctionCall {
            name: "search".to_string(),
            arguments: r#"{"q":"test"}"#.to_string(),
        },
    };

    let messages = vec![Message::assistant("", Some(vec![tool_call]))];

    let out = super::build_anthropic_request(&messages, &[], "claude-test", 64, false, None, None);

    assert_eq!(out["messages"].as_array().unwrap().len(), 1);
    assert_eq!(out["messages"][0]["role"], "assistant");
    assert_eq!(out["messages"][0]["content"][0]["type"], "tool_use");
    assert_eq!(out["messages"][0]["content"][0]["id"], "call_1");
    assert_eq!(out["messages"][0]["content"][0]["name"], "search");
    assert_eq!(out["messages"][0]["content"][0]["input"]["q"], "test");
}

#[test]
fn user_message_with_data_url_image_becomes_anthropic_image_block() {
    let messages = vec![Message::user_with_parts(
        "describe",
        vec![
            ContentPart::Text {
                text: "describe".to_string(),
            },
            ContentPart::ImageUrl {
                image_url: ImageUrl {
                    url: "data:image/png;base64,AAAABBBB".to_string(),
                    detail: None,
                },
            },
        ]
        .into_iter()
        .map(Into::into)
        .collect(),
    )];

    let out = super::build_anthropic_request(&messages, &[], "claude-test", 64, false, None, None);

    assert_eq!(out["messages"][0]["content"][1]["type"], "image");
    assert_eq!(out["messages"][0]["content"][1]["source"]["type"], "base64");
    assert_eq!(
        out["messages"][0]["content"][1]["source"]["media_type"],
        "image/png"
    );
    assert_eq!(
        out["messages"][0]["content"][1]["source"]["data"],
        "AAAABBBB"
    );
}

#[test]
fn user_message_with_remote_image_uses_url_source() {
    let messages = vec![Message::user_with_parts(
        "describe",
        vec![ContentPart::ImageUrl {
            image_url: ImageUrl {
                url: "https://example.com/cat.png".to_string(),
                detail: None,
            },
        }]
        .into_iter()
        .map(Into::into)
        .collect(),
    )];

    let out = super::build_anthropic_request(&messages, &[], "claude-test", 64, false, None, None);

    assert_eq!(out["messages"][0]["content"][0]["type"], "image");
    assert_eq!(out["messages"][0]["content"][0]["source"]["type"], "url");
    assert_eq!(
        out["messages"][0]["content"][0]["source"]["url"],
        "https://example.com/cat.png"
    );
}
