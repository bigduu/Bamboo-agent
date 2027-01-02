use std::collections::HashMap;

use super::headers::apply_header_overrides;
use super::scope::resolve_scope;
use super::templates::resolve_template_expr;
use super::tool_selection::parse_tool_selection;
use crate::provider::{LLMError, ProviderModelInfo, RequestToolSelection};
use bamboo_config::{BodyPatchOp, PatchValue};
use reqwest::header::HeaderMap;
use serde_json::Value;
use uuid::Uuid;

use super::*;
use bamboo_config::{
    BodyPatch, GeneratedValue, ModelRequestRule, RequestOverridesConfig, RequestScopeOverride,
    TemplateExpr, TemplateExprSpec,
};

#[test]
fn messages_named_choice_respects_its_parallel_setting() {
    for exactly_one in [false, true] {
        let body = serde_json::json!({"tool_choice":{
            "type":"tool","name":"Read","disable_parallel_tool_use":exactly_one
        }});
        assert_eq!(
            parse_tool_selection(&body, ENDPOINT_MESSAGES).unwrap(),
            RequestToolSelection::Forced {
                name: "Read".into(),
                exactly_one,
            }
        );
    }
}

#[tokio::test]
async fn messages_reasoning_overrides_are_preserved_on_task_split() {
    use crate::provider::{scope_completion_diagnostics, CompletionDiagnostics};
    use serde_json::json;

    for (path, op, value) in [
        ("thinking", "remove", Value::Null),
        ("thinking", "set", json!({"type":"disabled"})),
        ("output_config.effort", "set", json!("medium")),
    ] {
        let overrides = serde_json::from_value::<RequestOverridesConfig>(json!({
            "common":{"body_patch":[{"path":path,"op":op,"value":value}]}
        }))
        .unwrap();
        let mut body = json!({
            "max_tokens":4096,"thinking":{"type":"adaptive"},"output_config":{"effort":"high"}
        });
        apply_overrides_to_body(
            &mut body,
            Some(&overrides),
            ENDPOINT_MESSAGES,
            Some("fixture"),
        );
        let expected = body.clone();
        let dispatch = |diagnostics, mut body| {
            let overrides = &overrides;
            async move {
                scope_completion_diagnostics(diagnostics, async {
                    mask_and_prepare_agent_request(
                        &mut body,
                        &Default::default(),
                        Some(overrides),
                        ENDPOINT_MESSAGES,
                        "fixture",
                    )
                    .unwrap();
                    body
                })
                .await
            }
        };
        let diagnostics = CompletionDiagnostics::for_agent_round(None);
        diagnostics.mark_compatible_messages();
        assert_eq!(dispatch(diagnostics.clone(), body.clone()).await, expected);
        let split = diagnostics.output_limit_recovery().unwrap();
        assert!(split.prefers_task_split(), "{path}");
        let continuation = CompletionDiagnostics::for_agent_round(Some(split.for_task_split()));
        continuation.mark_compatible_messages();
        assert_eq!(dispatch(continuation, body).await, expected);
    }
}

#[tokio::test]
async fn missing_effort_only_allows_new_recovery_on_compatible_messages() {
    use crate::provider::{scope_completion_diagnostics, CompletionDiagnostics};
    use serde_json::json;

    for (endpoint, mut body) in [
        (ENDPOINT_MESSAGES, json!({"max_tokens":4096})),
        (
            ENDPOINT_CHAT_COMPLETIONS,
            json!({"max_completion_tokens":4096}),
        ),
        (ENDPOINT_RESPONSES, json!({"max_output_tokens":4096})),
        (
            ENDPOINT_STREAM_GENERATE_CONTENT,
            json!({"generationConfig":{"maxOutputTokens":4096}}),
        ),
    ] {
        let diagnostics = CompletionDiagnostics::for_agent_round(None);
        scope_completion_diagnostics(diagnostics.clone(), async {
            mask_and_prepare_agent_request(
                &mut body,
                &Default::default(),
                None,
                endpoint,
                "fixture",
            )
            .unwrap();
        })
        .await;
        assert!(diagnostics.output_limit_recovery().is_none(), "{endpoint}");
    }
}

#[tokio::test]
async fn recovery_accepts_a_tighter_window_and_records_the_actual_wire_limit() {
    use crate::provider::{scope_completion_diagnostics, CompletionDiagnostics};
    use serde_json::json;

    let mut body = json!({"model":"fixture","max_tokens":4096});
    let initial = CompletionDiagnostics::for_agent_round(None).with_model_window_limit(Some(4096));
    initial.mark_compatible_messages();
    scope_completion_diagnostics(initial.clone(), async {
        mask_and_prepare_agent_request(
            &mut body,
            &Default::default(),
            None,
            ENDPOINT_MESSAGES,
            "fixture",
        )
        .unwrap();
    })
    .await;
    let recovery = initial.output_limit_recovery().unwrap().for_task_split();
    let follow_up =
        CompletionDiagnostics::for_agent_round(Some(recovery.tighten_output_limit(3900)))
            .with_model_window_limit(Some(3900));
    follow_up.mark_compatible_messages();
    scope_completion_diagnostics(follow_up.clone(), async {
        mask_and_prepare_agent_request(
            &mut body,
            &Default::default(),
            None,
            ENDPOINT_MESSAGES,
            "fixture",
        )
        .unwrap();
    })
    .await;
    assert_eq!(body["max_tokens"], 3900);
    assert_eq!(follow_up.output_limit(), Some(3900));
    assert!(follow_up.output_limit_recovery().is_none());
}

#[tokio::test]
async fn dynamic_window_rejects_a_changed_wire_model_before_observing_the_request() {
    use crate::provider::{scope_completion_diagnostics, CompletionDiagnostics};
    use serde_json::json;

    for (endpoint, mut body) in [
        (
            ENDPOINT_MESSAGES,
            json!({"model":"small","max_tokens":4096}),
        ),
        (
            ENDPOINT_CHAT_COMPLETIONS,
            json!({"model":"small","max_tokens":4096}),
        ),
        (
            ENDPOINT_RESPONSES,
            json!({"model":"small","max_output_tokens":4096}),
        ),
    ] {
        let diagnostics =
            CompletionDiagnostics::for_agent_round(None).with_model_window_limit(Some(4096));
        let error = scope_completion_diagnostics(diagnostics.clone(), async {
            mask_and_prepare_agent_request(&mut body, &Default::default(), None, endpoint, "large")
        })
        .await
        .unwrap_err();
        assert!(matches!(error, LLMError::RequestFailed(_)), "{endpoint}");
        assert_eq!(diagnostics.output_limit(), None, "{endpoint}");
    }
}

#[tokio::test]
async fn provider_default_keeps_numeric_overrides_and_required_fields_guarded() {
    use crate::provider::{scope_completion_diagnostics, CompletionDiagnostics};
    use serde_json::json;

    let diagnostics = CompletionDiagnostics::for_agent_round(None)
        .with_model_window_limit(Some(4_096))
        .with_provider_default_output(true);
    scope_completion_diagnostics(diagnostics.clone(), async {
        let mut body = json!({"model": "fixture", "max_tokens": 6_000});
        mask_and_prepare_agent_request(
            &mut body,
            &Default::default(),
            None,
            ENDPOINT_CHAT_COMPLETIONS,
            "fixture",
        )
        .unwrap();
        assert_eq!(body["max_tokens"], 4_096);

        let error = mask_and_prepare_agent_request(
            &mut json!({"model": "fixture"}),
            &Default::default(),
            None,
            ENDPOINT_MESSAGES,
            "fixture",
        )
        .unwrap_err();
        assert!(matches!(error, LLMError::RequestFailed(_)));
    })
    .await;
    assert_eq!(diagnostics.output_limit(), Some(4_096));
}

#[tokio::test]
async fn dynamic_chat_window_uses_one_limit_for_both_output_fields() {
    use crate::provider::{scope_completion_diagnostics, CompletionDiagnostics};
    use serde_json::json;

    let mut body = json!({"model":"fixture","max_tokens":4096,"max_completion_tokens":5000});
    let diagnostics =
        CompletionDiagnostics::for_agent_round(None).with_model_window_limit(Some(4500));
    scope_completion_diagnostics(diagnostics.clone(), async {
        mask_and_prepare_agent_request(
            &mut body,
            &Default::default(),
            None,
            ENDPOINT_CHAT_COMPLETIONS,
            "fixture",
        )
    })
    .await
    .unwrap();
    assert_eq!(body["max_tokens"], 4096);
    assert_eq!(body["max_completion_tokens"], 4096);
    assert_eq!(diagnostics.output_limit(), Some(4096));
}

#[tokio::test]
async fn stream_retry_permit_needs_one_client_only_chat_choice_and_opt_in() {
    use crate::provider::{scope_completion_diagnostics, CompletionDiagnostics};
    use serde_json::json;
    for (mut body, enabled, expected) in [
        (json!({}), false, false),
        (json!({"n":1,"tools":[{"type":"function"}]}), true, true),
        (json!({"n":2}), true, false),
        (json!({"tools":[{"type":"web_search"}]}), true, false),
        (json!({"web_search_options":{}}), true, false),
        (json!({"mcp_servers":[]}), true, false),
    ] {
        let diagnostics =
            CompletionDiagnostics::for_agent_round(None).with_private_stream_retry(enabled);
        scope_completion_diagnostics(diagnostics.clone(), async {
            mask_and_prepare_agent_request(
                &mut body,
                &Default::default(),
                None,
                ENDPOINT_CHAT_COMPLETIONS,
                "fixture",
            )
        })
        .await
        .unwrap();
        assert_eq!(diagnostics.allows_private_stream_retry(), expected);
    }
}

#[tokio::test]
async fn truncated_chat_tool_needs_a_private_request_and_only_client_deltas() {
    use crate::provider::{scope_completion_diagnostics, CompletionDiagnostics};
    use bamboo_domain::ToolCall;
    use serde_json::json;

    let request = |diagnostics: CompletionDiagnostics, mut body: Value| async move {
        let fields = body.as_object_mut().unwrap();
        fields.entry("reasoning_effort").or_insert(json!("max"));
        fields.entry("max_tokens").or_insert(json!(8000));
        body["tools"] = json!([{"type":"function","function":{"name":"Read"}}]);
        scope_completion_diagnostics(diagnostics, async {
            mask_and_prepare_agent_request(
                &mut body,
                &Default::default(),
                None,
                ENDPOINT_CHAT_COMPLETIONS,
                "fixture",
            )
        })
        .await
    };
    let args = r#"{"path":"partial"#;
    let call = ToolCall::function("call_cut", "Read", args);
    let tool = json!({"index":0,"type":"function","id":"call_cut",
        "function":{"name":"Read","arguments":args}});
    for (body, delta, allowed) in [
        (json!({}), json!({"reasoning_content":"thinking"}), true),
        (json!({"store":true}), json!({}), false),
        (json!({"web_search_options":{}}), json!({}), false),
        (json!({"n":2}), json!({}), false),
        (json!({}), json!({"content":"visible answer"}), false),
        (
            json!({}),
            json!({"tool_calls":[{"index":1,"function":{"arguments":"{"}}]}),
            false,
        ),
        (
            json!({}),
            json!({"tool_calls":[{"index":0,"type":"web_search","function":{}}]}),
            false,
        ),
    ] {
        // Output-limit recovery is independent of the transport retry permit.
        let d = CompletionDiagnostics::for_agent_round(None);
        request(d.clone(), body).await.unwrap();
        d.observe_event("", &json!({"choices":[{"delta":delta}]}));
        d.observe_event("", &json!({"choices":[{"delta":{"tool_calls":[tool]}}]}));
        // A reason from another protocol cannot complete a Chat function.
        d.observe_event("", &json!({"choices":[],"delta":{"stop_reason":"length"}}));
        assert!(d
            .truncated_client_tool_retry(std::slice::from_ref(&call))
            .is_none());
        d.observe_event(
            "",
            &json!({"choices":[{"delta":{},"finish_reason":"length"}]}),
        );
        d.observe_event(
            "",
            &json!({"choices":[],"usage":{"completion_tokens":8000}}),
        );
        assert!(!d.allows_private_stream_retry());
        let retry = d.truncated_client_tool_retry(std::slice::from_ref(&call));
        assert_eq!(retry.is_some(), allowed);
        if let Some(retry) = retry {
            assert!(retry.is_truncated_client_tool_retry());
            assert!(retry
                .advisory()
                .unwrap()
                .contains("make one smaller, complete tool call"));
            assert!(d
                .truncated_client_tool_retry(&[call.clone(), call.clone()])
                .is_none());
            for change in [
                json!({"store":true}),
                json!({"reasoning_effort":"low"}),
                json!({"max_tokens":16000}),
            ] {
                let changed = CompletionDiagnostics::for_agent_round(Some(retry));
                assert!(request(changed, change).await.is_err());
            }
        }
    }
}

#[tokio::test]
async fn private_stream_replacement_requires_a_stateless_single_client_request() {
    use crate::provider::{scope_completion_diagnostics, CompletionDiagnostics};
    use serde_json::json;
    for (endpoint, mut body, expected) in [
        (
            ENDPOINT_RESPONSES,
            json!({"store":false,"tools":[{"type":"tool_search","execution":"client"}]}),
            true,
        ),
        (
            ENDPOINT_RESPONSES,
            json!({"tools":[{"type":"tool_search","execution":"server"}]}),
            false,
        ),
        (
            ENDPOINT_RESPONSES,
            json!({"previous_response_id":"resp_1"}),
            false,
        ),
        (ENDPOINT_RESPONSES, json!({"conversation":"conv_1"}), false),
        (ENDPOINT_RESPONSES, json!({"store":true}), false),
        (ENDPOINT_RESPONSES, json!({"background":true}), false),
        (
            ENDPOINT_MESSAGES,
            json!({"tools":[{"input_schema":{},"name":"Read"}]}),
            true,
        ),
        (
            ENDPOINT_MESSAGES,
            json!({"tools":[{"type":"web_search_20250305"}]}),
            false,
        ),
        (ENDPOINT_MESSAGES, json!({"container":"container_1"}), false),
        (
            ENDPOINT_STREAM_GENERATE_CONTENT,
            json!({"tools":[{"functionDeclarations":[]}]}),
            true,
        ),
        (
            ENDPOINT_STREAM_GENERATE_CONTENT,
            json!({"tools":[{"googleSearch":{}}]}),
            false,
        ),
        (
            ENDPOINT_STREAM_GENERATE_CONTENT,
            json!({"generationConfig":{"candidateCount":2}}),
            false,
        ),
    ] {
        let diagnostics =
            CompletionDiagnostics::for_agent_round(None).with_private_stream_retry(true);
        scope_completion_diagnostics(diagnostics.clone(), async {
            mask_and_prepare_agent_request(
                &mut body,
                &Default::default(),
                None,
                endpoint,
                "fixture",
            )
        })
        .await
        .unwrap();
        assert_eq!(
            diagnostics.allows_private_stream_retry(),
            expected,
            "{endpoint} {body}"
        );
    }
}

#[tokio::test]
async fn provider_tools_disable_all_output_limit_recovery() {
    use crate::provider::{scope_completion_diagnostics, CompletionDiagnostics};
    for (field, tools) in [
        (
            "tools",
            serde_json::json!([{"type":"web_search_20250305","name":"web_search"}]),
        ),
        (
            "mcp_servers",
            serde_json::json!([{"type":"url","name":"remote"}]),
        ),
    ] {
        let diagnostics = CompletionDiagnostics::for_agent_round(None);
        let mut body = serde_json::json!({
            "max_tokens":4096,"thinking":{"type":"adaptive"},"output_config":{"effort":"medium"}
        });
        body[field] = tools;
        scope_completion_diagnostics(diagnostics.clone(), async {
            mask_and_prepare_agent_request(
                &mut body,
                &Default::default(),
                None,
                ENDPOINT_MESSAGES,
                "fixture",
            )
            .unwrap();
        })
        .await;
        assert!(diagnostics.output_limit_recovery().is_none(), "{field}");
    }
}

#[tokio::test]
async fn work_budget_rejects_resolved_body_patch_and_keeps_legacy_behavior() {
    for (path, op, value) in [
        ("max_tokens", BodyPatchOp::Remove, None),
        (
            "max_output_tokens",
            BodyPatchOp::Set,
            Some(PatchValue::Json(Value::from(999999))),
        ),
        (
            "generationConfig.maxOutputTokens",
            BodyPatchOp::Set,
            Some(PatchValue::Json(Value::from(999999))),
        ),
        (
            "n",
            BodyPatchOp::Set,
            Some(PatchValue::Json(Value::from(10))),
        ),
    ] {
        let overrides = RequestOverridesConfig {
            common: RequestScopeOverride {
                headers: Default::default(),
                body_patch: vec![BodyPatch {
                    path: path.into(),
                    op,
                    value,
                }],
            },
            ..Default::default()
        };
        assert!(validate_budgeted_overrides(
            Some(&overrides),
            ENDPOINT_RESPONSES,
            Some("local-model")
        )
        .is_ok());
        let scoped = crate::retry::WorkPhysicalRequest::default()
            .scope(async {
                validate_budgeted_overrides(
                    Some(&overrides),
                    ENDPOINT_RESPONSES,
                    Some("local-model"),
                )
            })
            .await;
        assert!(matches!(
            scoped,
            Err(crate::provider::LLMError::RequestFailed(_))
        ));
    }
    crate::retry::WorkPhysicalRequest::default()
        .scope(async {
            assert!(
                validate_budgeted_overrides(None, ENDPOINT_RESPONSES, Some("local-model")).is_ok()
            );
            assert!(validate_budgeted_overrides(
                Some(&RequestOverridesConfig::default()),
                ENDPOINT_RESPONSES,
                Some("local-model")
            )
            .is_ok());
        })
        .await;
}

#[test]
fn model_rule_specificity_prefers_exact_over_prefix() {
    let mut endpoint_scope = RequestScopeOverride::default();
    endpoint_scope.headers.insert(
        "x-endpoint".to_string(),
        TemplateExpr::Literal("endpoint".to_string()),
    );

    let mut wildcard_scope = RequestScopeOverride::default();
    wildcard_scope.headers.insert(
        "x-rule".to_string(),
        TemplateExpr::Literal("wildcard".to_string()),
    );

    let mut exact_scope = RequestScopeOverride::default();
    exact_scope.headers.insert(
        "x-rule".to_string(),
        TemplateExpr::Literal("exact".to_string()),
    );

    let overrides = RequestOverridesConfig {
        common: RequestScopeOverride::default(),
        endpoints: [("responses".to_string(), endpoint_scope)]
            .into_iter()
            .collect(),
        rules: vec![
            ModelRequestRule {
                model_pattern: "gpt-*".to_string(),
                endpoint: Some("responses".to_string()),
                scope: wildcard_scope,
            },
            ModelRequestRule {
                model_pattern: "gpt-4o".to_string(),
                endpoint: Some("responses".to_string()),
                scope: exact_scope,
            },
        ],
    };

    let resolved = resolve_scope(&overrides, "responses", Some("gpt-4o"));
    assert_eq!(
        resolved.headers.get("x-rule"),
        Some(&TemplateExpr::Literal("exact".to_string()))
    );
    assert!(resolved.headers.contains_key("x-endpoint"));
}

#[test]
fn template_resolution_supports_env_generated_and_format() {
    let env_vars = HashMap::from([
        ("TOKEN".to_string(), "abc".to_string()),
        ("TENANT".to_string(), "dev".to_string()),
    ]);

    let env = TemplateExpr::Structured(TemplateExprSpec::EnvRef {
        name: "TOKEN".to_string(),
        fallback: None,
    });
    let generated = TemplateExpr::Structured(TemplateExprSpec::Generated {
        generator: GeneratedValue::Uuid,
    });
    let formatted = TemplateExpr::Structured(TemplateExprSpec::Format {
        template: "Bearer {env:TOKEN}-{env:TENANT}-{unix_ms}".to_string(),
    });

    let resolved_env = resolve_template_expr(&env, &env_vars).expect("env ref should resolve");
    assert_eq!(resolved_env, "abc");

    let resolved_uuid =
        resolve_template_expr(&generated, &env_vars).expect("generated uuid should resolve");
    assert!(Uuid::parse_str(&resolved_uuid).is_ok());

    let resolved_format =
        resolve_template_expr(&formatted, &env_vars).expect("format should resolve");
    assert!(resolved_format.starts_with("Bearer abc-dev-"));
}

#[test]
fn forbidden_headers_are_ignored() {
    let overrides = RequestOverridesConfig {
        common: RequestScopeOverride {
            headers: [
                (
                    "host".to_string(),
                    TemplateExpr::Literal("example.com".to_string()),
                ),
                (
                    "content-length".to_string(),
                    TemplateExpr::Literal("1".to_string()),
                ),
                (
                    "x-custom".to_string(),
                    TemplateExpr::Literal("ok".to_string()),
                ),
            ]
            .into_iter()
            .collect(),
            body_patch: vec![],
        },
        endpoints: Default::default(),
        rules: vec![],
    };

    let mut headers = HeaderMap::new();
    apply_overrides_to_header_map_with_env(
        &mut headers,
        Some(&overrides),
        ENDPOINT_CHAT_COMPLETIONS,
        Some("gpt-4o"),
        &HashMap::new(),
    );

    assert!(!headers.contains_key("host"));
    assert!(!headers.contains_key("content-length"));
    assert_eq!(
        headers
            .get("x-custom")
            .expect("x-custom should be present")
            .to_str()
            .expect("valid header"),
        "ok"
    );
}

#[test]
fn provider_headers_render_a_stable_value_only_when_a_session_is_present() {
    let overrides: RequestOverridesConfig = serde_json::from_value(serde_json::json!({
        "common": {
            "headers": {
                "X-Session-Id": {
                    "type": "format",
                    "template": "tenant-{env:REGION}-{session_affinity}"
                },
                "X-Session-Label": "{session_affinity}"
            }
        }
    }))
    .unwrap();
    let env = HashMap::from([("REGION".to_string(), "lab".to_string())]);
    let render = |session_id| {
        let mut headers = HeaderMap::new();
        apply_header_overrides(
            &mut headers,
            Some(&overrides),
            ENDPOINT_MESSAGES,
            Some("test-model"),
            session_id,
            &env,
        );
        headers
    };
    let first = render(Some("original-session"));
    let value = first["x-session-id"].to_str().unwrap();
    let digest = value.strip_prefix("tenant-lab-").unwrap();
    assert_eq!(digest.len(), 64);
    assert!(digest.bytes().all(|byte| byte.is_ascii_hexdigit()));
    assert!(!value.contains("original-session"));
    assert_eq!(
        first["x-session-id"],
        render(Some("original-session"))["x-session-id"]
    );
    assert_ne!(
        first["x-session-id"],
        render(Some("different-session"))["x-session-id"]
    );
    for session_id in [None, Some("  ")] {
        let headers = render(session_id);
        assert!(!headers.contains_key("x-session-id"));
        assert_eq!(headers["x-session-label"], "{session_affinity}");
    }
}

#[test]
fn catalog_limits_are_unbound_when_generation_headers_depend_on_a_session() {
    let overrides: RequestOverridesConfig = serde_json::from_value(serde_json::json!({
        "common": {
            "headers": {
                "X-Session-Id": {"type": "format", "template": "{session_affinity}"}
            }
        }
    }))
    .unwrap();
    let model = ProviderModelInfo {
        max_context_tokens: Some(100_000),
        max_output_tokens: Some(4_096),
        ..ProviderModelInfo::from_id("test-model")
    };
    let models = bind_catalog_limits(vec![model], Some(&overrides), |_| &[ENDPOINT_MESSAGES]);
    assert_eq!(models[0], ProviderModelInfo::from_id("test-model"));
}

#[tokio::test]
async fn session_affinity_reaches_each_provider_generation_endpoint() {
    use crate::provider::{LLMProvider, LLMRequestOptions};
    use crate::providers::{
        anthropic::AnthropicProvider, bodhi::BodhiProvider, gemini::GeminiProvider,
        openai::OpenAIProvider,
    };
    use bamboo_domain::Message;
    use wiremock::{matchers::method, Mock, MockServer, ResponseTemplate};

    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(403))
        .mount(&upstream)
        .await;
    let base = upstream.uri();
    let chat_model = "test-chat-model";
    let responses_model = "test-responses-model";
    let overrides: RequestOverridesConfig = serde_json::from_value(serde_json::json!({
        "common": {
            "headers": {
                "Provider-Session": {"type": "format", "template": "{session_affinity}"}
            }
        }
    }))
    .unwrap();

    let openai = OpenAIProvider::new("fixture-auth")
        .with_base_url(format!("{base}/v1"))
        .with_responses_only_models(vec![responses_model.to_owned()])
        .with_request_overrides(Some(overrides.clone()));
    let anthropic = AnthropicProvider::new("fixture-auth")
        .with_base_url(format!("{base}/v1"))
        .with_request_overrides(Some(overrides.clone()));
    let gemini = GeminiProvider::new("fixture-auth")
        .with_base_url(format!("{base}/v1beta"))
        .with_request_overrides(Some(overrides.clone()));
    let bodhi = |target| {
        BodhiProvider::new("fixture-auth")
            .with_base_url(base.clone())
            .with_target_provider(target)
            .with_request_overrides(Some(overrides.clone()))
    };
    let bodhi_openai = bodhi("openai");
    let bodhi_anthropic = bodhi("anthropic");
    let bodhi_gemini = bodhi("gemini");
    let cases: [(&dyn LLMProvider, &str, &str); 7] = [
        (&openai, chat_model, "/v1/chat/completions"),
        (&openai, responses_model, "/v1/responses"),
        (&anthropic, chat_model, "/v1/messages"),
        (
            &gemini,
            chat_model,
            "/v1beta/models/test-chat-model:streamGenerateContent",
        ),
        (
            &bodhi_openai,
            chat_model,
            "/proxy/openai/v1/chat/completions",
        ),
        (&bodhi_anthropic, chat_model, "/proxy/anthropic/v1/messages"),
        (
            &bodhi_gemini,
            chat_model,
            "/proxy/gemini/v1beta/models/test-chat-model:streamGenerateContent",
        ),
    ];

    let options = LLMRequestOptions {
        session_id: Some("fixture-session".to_owned()),
        ..Default::default()
    };
    for (provider, model, _) in cases {
        let messages = [Message::user("A provider header fixture")];
        for options in [Some(&options), None] {
            // The upstream records the outbound request before rejecting it.
            assert!(provider
                .chat_stream_with_options(&messages, &[], Some(32), model, options)
                .await
                .is_err());
        }
    }
    let requests = upstream.received_requests().await.unwrap();
    assert_eq!(requests.len(), cases.len() * 2);
    for ((_, _, path), [session, standalone]) in cases.into_iter().zip(requests.as_chunks::<2>().0)
    {
        assert_eq!(session.url.path(), path);
        assert_eq!(standalone.url.path(), path);
        let value = session
            .headers
            .get("provider-session")
            .unwrap()
            .to_str()
            .unwrap();
        assert_eq!(value.len(), 64);
        assert!(value.bytes().all(|byte| byte.is_ascii_hexdigit()));
        assert!(!standalone.headers.contains_key("provider-session"));
    }
}

#[test]
fn body_patch_set_and_remove_follow_merged_order() {
    let overrides = RequestOverridesConfig {
        common: RequestScopeOverride {
            headers: Default::default(),
            body_patch: vec![BodyPatch {
                path: "metadata.a".to_string(),
                op: BodyPatchOp::Set,
                value: Some(PatchValue::Json(Value::from(5))),
            }],
        },
        endpoints: [(
            ENDPOINT_RESPONSES.to_string(),
            RequestScopeOverride {
                headers: Default::default(),
                body_patch: vec![BodyPatch {
                    path: "metadata.c".to_string(),
                    op: BodyPatchOp::Set,
                    value: Some(PatchValue::Json(serde_json::json!({ "k": true }))),
                }],
            },
        )]
        .into_iter()
        .collect(),
        rules: vec![ModelRequestRule {
            model_pattern: "gpt-4o".to_string(),
            endpoint: Some(ENDPOINT_RESPONSES.to_string()),
            scope: RequestScopeOverride {
                headers: Default::default(),
                body_patch: vec![
                    BodyPatch {
                        path: "metadata.b".to_string(),
                        op: BodyPatchOp::Remove,
                        value: None,
                    },
                    BodyPatch {
                        path: "metadata.a".to_string(),
                        op: BodyPatchOp::Set,
                        value: Some(PatchValue::Json(Value::from(9))),
                    },
                ],
            },
        }],
    };

    let mut body = serde_json::json!({
        "metadata": { "a": 1, "b": 2 }
    });

    apply_overrides_to_body_with_env(
        &mut body,
        Some(&overrides),
        ENDPOINT_RESPONSES,
        Some("gpt-4o"),
        &HashMap::new(),
    );

    assert_eq!(body["metadata"]["a"], 9);
    assert!(body["metadata"].get("b").is_none());
    assert_eq!(body["metadata"]["c"]["k"], true);
}

#[test]
fn equally_specific_rules_apply_in_order_after_normalization() {
    use serde_json::json;

    let overrides = serde_json::from_value(json!({"rules": [
        {"model_pattern":" MODEL ", "scope":{"headers":{" X-Tenant ":"first"}}},
        {"model_pattern":"model", "endpoint":"RESPONSES", "scope":{"headers":{"x-tenant":"second"}}},
        {"model_pattern":"model*", "scope":{"headers":{"X-Tenant":"prefix"}}}
    ]})).unwrap();
    let mut headers = HeaderMap::new();
    apply_overrides_to_header_map_with_env(
        &mut headers,
        Some(&overrides),
        ENDPOINT_RESPONSES,
        Some(" Model "),
        &HashMap::new(),
    );
    assert_eq!(headers["x-tenant"], "second");
}

#[test]
fn body_patches_preserve_escaped_keys_sparse_arrays_and_unknown_tokens() {
    use serde_json::json;

    let overrides = serde_json::from_value(json!({"common":{"body_patch":[
        {"path":"/", "value":{"items":true}},
        {"path":"/items/2/a~1b~0c","value":{"type":"format","template":"λ{env:X}{ unknown }{"}},
        {"path":"items.0","op":"remove"},
        {"path":"/items/9/missing","op":"remove"}
    ]}}))
    .unwrap();
    let mut body = json!({"original":"replaced"});
    let env = HashMap::from([("X".into(), "x".into())]);
    apply_overrides_to_body_with_env(&mut body, Some(&overrides), ENDPOINT_RESPONSES, None, &env);
    assert_eq!(body, json!({"items":[null,{"a/b~c":"λx{ unknown }{"}]}));
}
