use super::super::{build_responses_body, ResponsesWirePrefixRelation, ResponsesWirePrefixTracker};
use crate::provider::ResponsesRequestOptions;
use bamboo_domain::{FunctionCall, Message, ToolCall};
use serde_json::json;
use std::collections::HashMap;

#[test]
fn four_final_responses_bodies_preserve_exact_prefix_through_tool_loop_override_and_masking() {
    use bamboo_config::keyword_masking::{KeywordEntry, MatchType};
    use bamboo_config::{
        BodyPatch, BodyPatchOp, KeywordMaskingConfig, PatchValue, RequestOverridesConfig,
        RequestScopeOverride,
    };

    let options = ResponsesRequestOptions {
        instructions: Some("stable instructions".to_string()),
        prompt_cache_key: Some("generated-cache-key".to_string()),
        prefix_epoch: Some(0),
        ..Default::default()
    };
    let overrides = RequestOverridesConfig {
        common: RequestScopeOverride {
            headers: Default::default(),
            body_patch: vec![BodyPatch {
                path: "prompt_cache_key".to_string(),
                op: BodyPatchOp::Set,
                value: Some(PatchValue::Json(json!("operator-cache-key"))),
            }],
        },
        endpoints: Default::default(),
        rules: Vec::new(),
    };
    let masking = KeywordMaskingConfig {
        presets_v2: None,
        entries: vec![KeywordEntry {
            pattern: "wire-secret".to_string(),
            match_type: MatchType::Exact,
            enabled: true,
        }],
    };
    let tool_call = ToolCall {
        id: "call_ledger".to_string(),
        tool_type: "function".to_string(),
        function: FunctionCall {
            name: "lookup".to_string(),
            arguments: r#"{"query":"wire-secret"}"#.to_string(),
        },
    };
    let rounds = [
        vec![
            Message::user("initial host context"),
            Message::user("first request with wire-secret"),
        ],
        vec![
            Message::user("initial host context"),
            Message::user("first request with wire-secret"),
            Message::assistant("checking", Some(vec![tool_call.clone()])),
            Message::tool_result("call_ledger", "tool output"),
        ],
        vec![
            Message::user("initial host context"),
            Message::user("first request with wire-secret"),
            Message::assistant("checking", Some(vec![tool_call.clone()])),
            Message::tool_result("call_ledger", "tool output"),
            Message::user("host context revision 2"),
        ],
        vec![
            Message::user("initial host context"),
            Message::user("first request with wire-secret"),
            Message::assistant("checking", Some(vec![tool_call])),
            Message::tool_result("call_ledger", "tool output"),
            Message::user("host context revision 2"),
            Message::user("continue"),
        ],
    ];
    let bodies = rounds
        .iter()
        .map(|messages| {
            let mut body = build_responses_body(
                "gpt-5.6",
                messages,
                &[],
                None,
                None,
                Some(&options),
                None,
                // Compatible-proxy / explicit_prompt_cache=false path.
                None,
            );
            crate::providers::common::request_overrides::apply_overrides_to_body_with_env(
                &mut body,
                Some(&overrides),
                crate::providers::common::request_overrides::ENDPOINT_RESPONSES,
                Some("gpt-5.6"),
                &HashMap::new(),
            );
            crate::masking::mask_outbound_body(&mut body, &masking).unwrap();
            body
        })
        .collect::<Vec<_>>();

    for pair in bodies.windows(2) {
        let old = pair[0]["input"].as_array().unwrap();
        let new = pair[1]["input"].as_array().unwrap();
        assert_eq!(old, &new[..old.len()]);
    }
    let tool_input = bodies[1]["input"].as_array().unwrap();
    assert!(tool_input
        .iter()
        .any(|item| item["type"] == "function_call"));
    assert!(tool_input
        .iter()
        .any(|item| item["type"] == "function_call_output"));
    assert_eq!(bodies[3]["prompt_cache_key"], "operator-cache-key");
    assert!(bodies[3].get("prompt_cache_options").is_none());

    let tracker = ResponsesWirePrefixTracker::default();
    let diagnostics = bodies
        .iter()
        .map(|body| tracker.observe_final_body(body, Some(0), None))
        .collect::<Vec<_>>();
    assert_eq!(
        diagnostics[0].relation,
        ResponsesWirePrefixRelation::Baseline
    );
    assert!(diagnostics[1..]
        .iter()
        .all(|diagnostic| diagnostic.relation == ResponsesWirePrefixRelation::ExactExtension));
    let retry = tracker.observe_final_body(&bodies[3], Some(0), None);
    assert_eq!(retry.relation, ResponsesWirePrefixRelation::Identical);
    let safe = format!("{retry:?}");
    assert!(!safe.contains("wire-secret"));
    assert!(!safe.contains("operator-cache-key"));

    let mut rewritten = bodies[3].clone();
    rewritten["input"][1]["content"] = json!("rewritten old item");
    let rewrite = tracker.observe_final_body(&rewritten, Some(0), None);
    assert_eq!(rewrite.relation, ResponsesWirePrefixRelation::Rewrite);
    assert_eq!(rewrite.first_divergent_item, Some(1));
}

#[test]
fn wire_diagnostic_never_logs_caller_authored_item_type_or_role() {
    let tracker = ResponsesWirePrefixTracker::default();
    let baseline = json!({
        "prompt_cache_key": "family",
        "input": [{"type": "message", "role": "user", "content": "first"}],
    });
    tracker.observe_final_body(&baseline, Some(0), None);

    let rewritten = json!({
        "prompt_cache_key": "family",
        "input": [{
            "type": "wire-secret-item-type",
            "role": "wire-secret-role",
            "content": "rewritten"
        }],
    });
    let diagnostic = tracker.observe_final_body(&rewritten, Some(0), None);

    assert_eq!(diagnostic.relation, ResponsesWirePrefixRelation::Rewrite);
    assert_eq!(diagnostic.first_divergent_item, Some(0));
    assert_eq!(diagnostic.first_divergent_type.as_deref(), Some("unknown"));
    let safe = format!("{diagnostic:?}");
    assert!(!safe.contains("wire-secret-item-type"));
    assert!(!safe.contains("wire-secret-role"));
}
