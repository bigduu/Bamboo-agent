use super::super::{build_responses_body, supports_openai_explicit_prompt_cache};
use crate::cache::PromptCachePlan;
use crate::provider::ResponsesRequestOptions;
use bamboo_domain::{FunctionCall, Message, ToolCall};
use serde_json::{json, Value};
use std::collections::HashMap;

fn count_responses_explicit_breakpoints(value: &Value) -> usize {
    match value {
        Value::Array(values) => values
            .iter()
            .map(count_responses_explicit_breakpoints)
            .sum(),
        Value::Object(object) => {
            let this_block = (matches!(
                object.get("type").and_then(Value::as_str),
                Some("input_text" | "input_image" | "input_file")
            ) && object
                .get("prompt_cache_breakpoint")
                .and_then(|breakpoint| breakpoint.get("mode"))
                .and_then(Value::as_str)
                == Some("explicit")) as usize;
            this_block
                + object
                    .values()
                    .map(count_responses_explicit_breakpoints)
                    .sum::<usize>()
        }
        _ => 0,
    }
}

#[test]
fn last_moment_scan_masks_tool_call_arguments_in_a_real_responses_body() {
    // End-to-end: the REAL Responses body builder emits an assistant tool call
    // as a `function_call` item with `arguments`. The last-moment outbound scan
    // must mask the secret inside those arguments (the gap field-by-field masking
    // missed) while leaving call_id / name intact.
    use crate::masking::mask_outbound_body;
    use bamboo_config::keyword_masking::{KeywordEntry, MatchType};
    use bamboo_config::KeywordMaskingConfig;

    let messages = vec![
        Message::user("look up hunter2 please"),
        Message::assistant(
            "calling",
            Some(vec![ToolCall {
                id: "call_1".to_string(),
                tool_type: "function".to_string(),
                function: FunctionCall {
                    name: "search".to_string(),
                    arguments: r#"{"q":"hunter2"}"#.to_string(),
                },
            }]),
        ),
    ];
    let mut body = build_responses_body("gpt-5.4", &messages, &[], None, None, None, None, None);
    let config = KeywordMaskingConfig {
        presets_v2: None,
        entries: vec![KeywordEntry {
            pattern: "hunter2".to_string(),
            match_type: MatchType::Exact,
            enabled: true,
        }],
    };
    mask_outbound_body(&mut body, &config).unwrap();

    let input = body["input"].as_array().expect("input array");
    // The user message text is masked.
    assert_eq!(input[0]["content"], "look up [MASKED] please");
    // The function_call arguments are masked (the previously-missed field)...
    let function_call = input
        .iter()
        .find(|item| item["type"] == "function_call")
        .expect("function_call item");
    assert_eq!(function_call["arguments"], r#"{"q":"[MASKED]"}"#);
    // ...but the correlation id and tool name are preserved.
    assert_eq!(function_call["call_id"], "call_1");
    assert_eq!(function_call["name"], "search");
}

#[test]
fn gpt_5_6_lowers_stable_plan_to_explicit_breakpoint() {
    let mut stable_user = Message::user("stable prefix");
    stable_user.id = "stable-user".to_string();
    let mut assistant = Message::assistant("stable answer", None);
    assistant.id = "stable-assistant".to_string();
    let mut volatile_user = Message::user("changing suffix");
    volatile_user.id = "volatile-user".to_string();
    let messages = vec![stable_user, assistant, volatile_user];
    let plan = PromptCachePlan {
        cache_tools: true,
        cache_system: true,
        // Assistant output blocks cannot carry Responses breakpoints, so
        // lowering must select the nearest preceding input block.
        breakpoint_message_ids: vec!["stable-assistant".to_string()],
        ..Default::default()
    };
    let options = ResponsesRequestOptions {
        prompt_cache_key: Some("tenant:stable".to_string()),
        ..Default::default()
    };

    let body = build_responses_body(
        "gpt-5.6-sol",
        &messages,
        &[],
        None,
        None,
        Some(&options),
        None,
        Some(&plan),
    );

    assert_eq!(body["prompt_cache_key"], "tenant:stable");
    assert_eq!(body["prompt_cache_options"]["mode"], "explicit");
    assert_eq!(
        body["input"][0]["content"][0]["prompt_cache_breakpoint"]["mode"],
        "explicit"
    );
    assert!(body["input"][1]["content"]
        .get("prompt_cache_breakpoint")
        .is_none());
    assert!(body["input"][2]["content"]
        .get("prompt_cache_breakpoint")
        .is_none());
}

#[test]
fn caller_cache_policy_wins_and_legacy_models_are_gated() {
    let mut stable = Message::user("stable");
    stable.id = "stable".to_string();
    let plan = PromptCachePlan {
        breakpoint_message_ids: vec!["stable".to_string()],
        ..Default::default()
    };
    let options = ResponsesRequestOptions {
        prompt_cache_key: Some("cache-key".to_string()),
        prompt_cache_options: Some(json!({"mode": "implicit", "ttl": "30m"})),
        ..Default::default()
    };

    let supported = build_responses_body(
        "gpt-5.6-terra",
        std::slice::from_ref(&stable),
        &[],
        None,
        None,
        Some(&options),
        None,
        Some(&plan),
    );
    assert_eq!(
        supported["prompt_cache_options"],
        json!({"mode": "implicit", "ttl": "30m"})
    );

    let ttl_only_options = ResponsesRequestOptions {
        prompt_cache_options: Some(json!({"ttl": "30m"})),
        ..Default::default()
    };
    let ttl_only = build_responses_body(
        "gpt-5.6-terra",
        std::slice::from_ref(&stable),
        &[],
        None,
        None,
        Some(&ttl_only_options),
        None,
        Some(&plan),
    );
    assert_eq!(
        ttl_only["prompt_cache_options"],
        json!({"mode": "explicit", "ttl": "30m"})
    );

    let legacy = build_responses_body(
        "gpt-5.5",
        &[stable],
        &[],
        None,
        None,
        Some(&options),
        None,
        Some(&plan),
    );
    assert!(legacy.get("prompt_cache_key").is_none());
    assert!(legacy.get("prompt_cache_options").is_none());
    assert!(legacy["input"][0]["content"].is_string());
}

#[test]
fn caller_authored_responses_breakpoints_survive_without_policy_rewrite() {
    let raw_input = json!([{
        "type": "message",
        "role": "user",
        "content": [
            {
                "type": "input_file",
                "file_id": "file_123",
                "prompt_cache_breakpoint": {"mode": "explicit"}
            },
            {
                "type": "input_text",
                "text": "volatile question"
            }
        ]
    }]);
    let options = ResponsesRequestOptions {
        prompt_cache_key: Some("tenant:file-prefix".to_string()),
        raw_input_with_cache_breakpoints: Some(raw_input.clone()),
        ..Default::default()
    };

    let body = build_responses_body("gpt-5.6", &[], &[], None, None, Some(&options), None, None);
    assert_eq!(body["input"], raw_input);
    assert_eq!(body["prompt_cache_key"], "tenant:file-prefix");
    assert!(
        body.get("prompt_cache_options").is_none(),
        "the caller omitted policy, so OpenAI's implicit default must remain"
    );

    let explicit_options = ResponsesRequestOptions {
        prompt_cache_options: Some(json!({"mode": "explicit", "ttl": "30m"})),
        ..options.clone()
    };
    let explicit = build_responses_body(
        "gpt-5.6",
        &[],
        &[],
        None,
        None,
        Some(&explicit_options),
        None,
        None,
    );
    assert_eq!(
        explicit["prompt_cache_options"],
        json!({"mode": "explicit", "ttl": "30m"})
    );

    let legacy = build_responses_body("gpt-5.5", &[], &[], None, None, Some(&options), None, None);
    assert_eq!(legacy["input"], json!([]));
    assert!(legacy.get("prompt_cache_key").is_none());
}

#[test]
fn explicit_breakpoint_keeps_same_stable_prefix_when_tail_changes() {
    let mut stable = Message::user("same stable prefix");
    stable.id = "stable".to_string();
    let mut volatile_a = Message::user("volatile A");
    volatile_a.id = "tail-a".to_string();
    let mut volatile_b = Message::user("volatile B");
    volatile_b.id = "tail-b".to_string();
    // Anthropic-only rolling boundaries must never become Responses item
    // annotations, even when explicit Responses caching is enabled.
    let mut plan = PromptCachePlan {
        breakpoint_message_ids: vec!["stable".to_string()],
        anthropic_history: Some(crate::cache::AnthropicHistoryCache {
            newest_message_id: volatile_a.id.clone(),
            previous_message_id: None,
            external_memory_message_id: None,
        }),
        ..Default::default()
    };

    let first = build_responses_body(
        "gpt-5.6",
        &[stable.clone(), volatile_a],
        &[],
        None,
        None,
        None,
        None,
        Some(&plan),
    );
    plan.anthropic_history.as_mut().unwrap().newest_message_id = volatile_b.id.clone();
    let second = build_responses_body(
        "gpt-5.6",
        &[stable, volatile_b],
        &[],
        None,
        None,
        None,
        None,
        Some(&plan),
    );

    assert_eq!(first["input"][0], second["input"][0]);
    assert_eq!(
        first["input"][0]["content"][0]["prompt_cache_breakpoint"]["mode"],
        "explicit"
    );
    assert_ne!(first["input"][1], second["input"][1]);
    assert_eq!(count_responses_explicit_breakpoints(&first["input"]), 1);
    assert_eq!(count_responses_explicit_breakpoints(&second["input"]), 1);
}

#[test]
fn explicit_breakpoint_can_end_after_typed_tool_output() {
    let mut tool_output = Message::tool_result("call_1", "stable tool output explicit");
    tool_output.id = "tool-output".to_string();
    let plan = PromptCachePlan {
        breakpoint_message_ids: vec!["tool-output".to_string()],
        ..Default::default()
    };

    let mut body = build_responses_body(
        "gpt-5.6",
        &[tool_output],
        &[],
        None,
        None,
        None,
        None,
        Some(&plan),
    );

    let cfg = serde_json::from_value(json!({"presets_v2":{
        "actions":{"username":"mask"},"accounts":["explicit"]
    }}))
    .unwrap();
    crate::masking::mask_outbound_body(&mut body, &cfg).unwrap();
    assert_eq!(body["input"][0]["type"], "function_call_output");
    assert_eq!(
        body["input"][0]["output"][0]["prompt_cache_breakpoint"]["mode"],
        "explicit"
    );
    assert!(body["input"][0]["output"][0]["text"]
        .as_str()
        .unwrap()
        .starts_with("stable tool output [USER_"));
}

#[test]
fn request_overrides_run_after_generated_cache_defaults() {
    use bamboo_config::{
        BodyPatch, BodyPatchOp, PatchValue, RequestOverridesConfig, RequestScopeOverride,
    };

    let mut stable = Message::user("stable");
    stable.id = "stable".to_string();
    let plan = PromptCachePlan {
        breakpoint_message_ids: vec!["stable".to_string()],
        ..Default::default()
    };
    let options = ResponsesRequestOptions {
        prompt_cache_key: Some("generated".to_string()),
        ..Default::default()
    };
    let mut body = build_responses_body(
        "gpt-5.6",
        &[stable],
        &[],
        None,
        None,
        Some(&options),
        None,
        Some(&plan),
    );
    let overrides = RequestOverridesConfig {
        common: RequestScopeOverride {
            headers: Default::default(),
            body_patch: vec![
                BodyPatch {
                    path: "prompt_cache_key".to_string(),
                    op: BodyPatchOp::Set,
                    value: Some(PatchValue::Json(json!("operator-key"))),
                },
                BodyPatch {
                    path: "prompt_cache_options".to_string(),
                    op: BodyPatchOp::Remove,
                    value: None,
                },
            ],
        },
        endpoints: Default::default(),
        rules: Vec::new(),
    };

    crate::providers::common::request_overrides::apply_overrides_to_body_with_env(
        &mut body,
        Some(&overrides),
        crate::providers::common::request_overrides::ENDPOINT_RESPONSES,
        Some("gpt-5.6"),
        &HashMap::new(),
    );

    assert_eq!(body["prompt_cache_key"], "operator-key");
    assert!(body.get("prompt_cache_options").is_none());
}

#[test]
fn explicit_cache_model_gate_is_fail_closed() {
    assert!(supports_openai_explicit_prompt_cache("gpt-5.6"));
    assert!(supports_openai_explicit_prompt_cache("openai/gpt-5.6-luna"));
    assert!(supports_openai_explicit_prompt_cache("gpt-6"));
    assert!(!supports_openai_explicit_prompt_cache("gpt-5.5"));
    assert!(!supports_openai_explicit_prompt_cache("chat-latest"));
}
