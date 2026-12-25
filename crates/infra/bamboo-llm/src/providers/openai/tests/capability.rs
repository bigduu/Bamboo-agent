use super::*;

#[tokio::test]
async fn responses_progressive_footprint_is_core_plus_search_for_client_and_server() {
    let tools = vec![
        footprint_schema("Read"),
        footprint_schema("Glob"),
        footprint_schema("Workspace"),
    ];
    let ir = ir_with_openai_loaded_history();
    for execution in [
        ResponsesToolSearchExecution::Client,
        ResponsesToolSearchExecution::Server,
    ] {
        let expected_execution = match execution {
            ResponsesToolSearchExecution::Client => "client",
            ResponsesToolSearchExecution::Server => "server",
        };
        let provider = OpenAIProvider::new("k")
            .with_responses_only_models(vec!["gpt-5*".to_string()])
            .with_tool_search_execution(execution);
        let footprint = provider
            .provider_visible_tool_footprint(&ir, &tools, "gpt-5.6", None)
            .await
            .unwrap();

        let marker_index = match execution {
            ResponsesToolSearchExecution::Client => {
                assert_eq!(footprint.segments.len(), 2);
                1
            }
            ResponsesToolSearchExecution::Server => {
                assert_eq!(footprint.segments.len(), 3);
                assert_eq!(
                    footprint.segments[1].kind,
                    ProviderVisibleToolSegmentKind::InitialDeferredDescriptor
                );
                let descriptors: Value =
                    serde_json::from_str(&footprint.segments[1].serialized).unwrap();
                assert_eq!(descriptors.as_array().unwrap().len(), 1);
                assert_eq!(descriptors[0]["type"], "function");
                assert_eq!(descriptors[0]["name"], "Glob");
                assert_eq!(descriptors[0]["description"], "Use Glob");
                assert_eq!(descriptors[0]["defer_loading"], true);
                assert_eq!(descriptors[0]["strict"], false);
                assert!(descriptors[0].get("parameters").is_none());
                assert!(!footprint.segments[1].serialized.contains("extra_tool"));
                2
            }
        };
        assert_eq!(
            footprint.segments[0].kind,
            ProviderVisibleToolSegmentKind::InitialFullDefinition
        );
        assert_eq!(
            footprint.segments[marker_index],
            ProviderVisibleToolSegment::empty_marker(
                ProviderVisibleToolSegmentKind::ProviderLateBound
            )
        );
        let projected: Value = serde_json::from_str(&footprint.segments[0].serialized).unwrap();
        let projected = projected.as_array().unwrap();
        assert_eq!(projected.len(), 2, "Core definition plus search");
        assert_eq!(projected[0]["name"], "Read");
        assert_eq!(projected[1]["type"], "tool_search");
        assert_eq!(projected[1]["execution"], expected_execution);
        assert!(projected.iter().all(|tool| tool["name"] != "Glob"));
        assert!(projected.iter().all(|tool| tool["name"] != "Workspace"));
        assert!(projected.iter().all(|tool| tool["name"] != "extra_tool"));
    }
}

#[tokio::test]
async fn hosted_deferred_descriptor_ignores_hidden_parameters_but_tracks_description() {
    let provider = OpenAIProvider::new("k")
        .with_responses_only_models(vec!["gpt-5*".to_string()])
        .with_tool_search_execution(ResponsesToolSearchExecution::Server);
    let mut tools = vec![footprint_schema("Read"), footprint_schema("Glob")];

    let baseline = provider
        .provider_visible_tool_footprint(&PromptIR::default(), &tools, "gpt-5.6", None)
        .await
        .unwrap();
    let baseline_descriptor = baseline
        .segments
        .iter()
        .find(|segment| segment.kind == ProviderVisibleToolSegmentKind::InitialDeferredDescriptor)
        .unwrap()
        .serialized
        .clone();

    tools[1].function.parameters = json!({
        "type": "object",
        "description": "hidden".repeat(50_000),
    });
    let huge_hidden_schema = provider
        .provider_visible_tool_footprint(&PromptIR::default(), &tools, "gpt-5.6", None)
        .await
        .unwrap();
    let huge_descriptor = huge_hidden_schema
        .segments
        .iter()
        .find(|segment| segment.kind == ProviderVisibleToolSegmentKind::InitialDeferredDescriptor)
        .unwrap();
    assert_eq!(huge_descriptor.serialized, baseline_descriptor);
    assert!(!huge_descriptor.serialized.contains("hidden"));

    tools[1].function.description = "A different visible description".to_string();
    let changed_description = provider
        .provider_visible_tool_footprint(&PromptIR::default(), &tools, "gpt-5.6", None)
        .await
        .unwrap();
    let changed_descriptor = changed_description
        .segments
        .iter()
        .find(|segment| segment.kind == ProviderVisibleToolSegmentKind::InitialDeferredDescriptor)
        .unwrap();
    assert_ne!(changed_descriptor.serialized, baseline_descriptor);
    assert!(changed_descriptor
        .serialized
        .contains("A different visible description"));
}

#[tokio::test]
async fn responses_legacy_and_chat_sticky_footprints_match_their_top_level_lowering() {
    let full = vec![footprint_schema("Read"), footprint_schema("Glob")];
    let responses = OpenAIProvider::new("k").with_responses_only_models(vec!["gpt-5*".to_string()]);
    let legacy = responses
        .provider_visible_tool_footprint(&PromptIR::default(), &full, "gpt-5.6", None)
        .await
        .unwrap();
    assert_eq!(legacy.segments.len(), 1);
    assert_eq!(
        legacy.segments[0].kind,
        ProviderVisibleToolSegmentKind::InitialFullDefinition
    );
    assert_eq!(
        legacy.segments[0].serialized,
        serde_json::to_string(&tools_to_responses_json(&full)).unwrap()
    );

    let sticky_tools = vec![
        footprint_schema("Read"),
        bamboo_domain::discovery_control_fallback_schema(),
    ];
    let sticky = OpenAIProvider::new("k").with_sticky_tool_loading(true);
    assert_eq!(
        sticky.capability_loading_mode("gpt-4o-mini", None).await,
        CapabilityLoadingMode::StickyFallback
    );
    let sticky_footprint = sticky
        .provider_visible_tool_footprint(&PromptIR::default(), &sticky_tools, "gpt-4o-mini", None)
        .await
        .unwrap();
    assert_eq!(
        sticky_footprint.segments[0].serialized,
        serde_json::to_string(&tools_to_openai_compat_json(&sticky_tools)).unwrap()
    );

    let forced = responses
        .with_tool_search_execution(ResponsesToolSearchExecution::Server)
        .provider_visible_tool_footprint(&PromptIR::default(), &full, "gpt-5.6", Some("Glob"))
        .await
        .unwrap();
    assert_eq!(
        forced.segments[0].kind,
        ProviderVisibleToolSegmentKind::InitialFullDefinition
    );
    assert_eq!(
        forced.segments[0].serialized,
        serde_json::to_string(&tools_to_responses_json(&full)).unwrap()
    );
}

#[tokio::test]
async fn progressive_loading_requires_official_explicit_responses_route_without_forcing() {
    let official =
        || OpenAIProvider::new("k").with_responses_only_models(vec!["gpt-5*".to_string()]);
    assert_eq!(
        official().capability_loading_mode("gpt-5.6", None).await,
        CapabilityLoadingMode::StickyFallback,
        "progressive loading requires explicit execution opt-in"
    );
    let client = official().with_tool_search_execution(ResponsesToolSearchExecution::Client);
    assert_eq!(
        client.capability_loading_mode("gpt-5.6", None).await,
        CapabilityLoadingMode::Progressive
    );
    assert_eq!(
        client
            .capability_loading_mode("gpt-5.6", Some("load_skill"))
            .await,
        CapabilityLoadingMode::LegacyFullCatalog
    );
    assert_eq!(
        client.capability_loading_mode("gpt-4o-mini", None).await,
        CapabilityLoadingMode::StickyFallback
    );
    let server = official().with_tool_search_execution(ResponsesToolSearchExecution::Server);
    assert_eq!(
        server.capability_loading_mode("gpt-5.6", None).await,
        CapabilityLoadingMode::Progressive
    );

    let custom = OpenAIProvider::new("k")
        .with_base_url("https://proxy.example/v1")
        .with_responses_only_models(vec!["gpt-5*".to_string()])
        .with_tool_search_execution(ResponsesToolSearchExecution::Client);
    assert_eq!(
        custom.capability_loading_mode("gpt-5.6", None).await,
        CapabilityLoadingMode::StickyFallback
    );
}

#[tokio::test]
async fn unnamed_required_choice_retains_native_responses_tool_search() {
    let overrides: bamboo_config::RequestOverridesConfig = serde_json::from_value(json!({
        "endpoints":{"responses":{"body_patch":[{"path":"tool_choice","value":"required"}]}}
    }))
    .unwrap();
    for execution in [
        ResponsesToolSearchExecution::Client,
        ResponsesToolSearchExecution::Server,
    ] {
        let provider = OpenAIProvider::new("fixture")
            .with_responses_only_models(vec!["gpt-5*".into()])
            .with_tool_search_execution(execution)
            .with_request_overrides(Some(overrides.clone()));
        assert_eq!(
            provider.capability_loading_mode("gpt-5.6", None).await,
            CapabilityLoadingMode::Progressive
        );
    }
}

#[tokio::test]
async fn compatibility_routes_default_to_on_demand_and_native_responses_search_wins() {
    let unset = OpenAIProvider::new("k");
    assert_eq!(
        unset.capability_loading_mode("gpt-4o-mini", None).await,
        CapabilityLoadingMode::StickyFallback
    );
    let disabled = unset.with_sticky_tool_loading(false);
    assert_eq!(
        disabled.capability_loading_mode("gpt-4o-mini", None).await,
        CapabilityLoadingMode::StickyFallback
    );

    let sticky = disabled.with_sticky_tool_loading(true);
    assert_eq!(
        sticky.capability_loading_mode("gpt-4o-mini", None).await,
        CapabilityLoadingMode::StickyFallback
    );
    assert_eq!(
        sticky
            .capability_loading_mode("gpt-4o-mini", Some("load_skill"))
            .await,
        CapabilityLoadingMode::LegacyFullCatalog
    );

    let responses_without_native = sticky.with_responses_only_models(vec!["gpt-5*".to_string()]);
    assert_eq!(
        responses_without_native
            .capability_loading_mode("gpt-5.6", None)
            .await,
        CapabilityLoadingMode::StickyFallback,
        "sticky fallback must not replace native Responses search"
    );
    let native =
        responses_without_native.with_tool_search_execution(ResponsesToolSearchExecution::Client);
    assert_eq!(
        native.capability_loading_mode("gpt-5.6", None).await,
        CapabilityLoadingMode::Progressive
    );
}

#[tokio::test]
async fn sticky_loading_preserves_effective_chat_tool_choice_overrides() {
    let named_choice = json!({"type": "function", "function": {"name": "Glob"}});
    let allowed_choice = json!({
        "type": "allowed_tools",
        "allowed_tools": {"mode": "auto", "tools": [named_choice]}
    });
    let overrides = serde_json::from_value(json!({
        "rules": [
            {
                "model_pattern": "fixture-*",
                "endpoint": "chat_completions",
                "scope": {"body_patch": [{"path": "tool_choice", "value": named_choice}]}
            },
            {
                "model_pattern": "fixture-auto",
                "endpoint": "chat_completions",
                "scope": {"body_patch": [{"path": "/tool_choice", "value": "auto"}]}
            },
            {
                "model_pattern": "fixture-allowed",
                "endpoint": "chat_completions",
                "scope": {"body_patch": [{"path": "tool_choice", "value": allowed_choice}]}
            },
            {
                "model_pattern": "responses-override-only",
                "endpoint": "responses",
                "scope": {"body_patch": [{"path": "tool_choice", "value": named_choice}]}
            }
        ]
    }))
    .unwrap();
    let provider = OpenAIProvider::new("fixture").with_request_overrides(Some(overrides));

    for (model, expected) in [
        ("fixture-forced", CapabilityLoadingMode::LegacyFullCatalog),
        ("fixture-allowed", CapabilityLoadingMode::LegacyFullCatalog),
        ("fixture-auto", CapabilityLoadingMode::StickyFallback),
        (
            "responses-override-only",
            CapabilityLoadingMode::StickyFallback,
        ),
    ] {
        assert_eq!(
            provider.capability_loading_mode(model, None).await,
            expected,
            "model={model}"
        );
    }
}

#[test]
fn client_or_server_tool_search_must_be_explicitly_configured() {
    let unset = OpenAIProvider::new("k");
    assert_eq!(unset.tool_search_execution, None);
    let client = unset.with_tool_search_execution(ResponsesToolSearchExecution::Client);
    assert_eq!(
        client.tool_search_execution,
        Some(ResponsesToolSearchExecution::Client)
    );
    let server = client.with_tool_search_execution(ResponsesToolSearchExecution::Server);
    assert_eq!(
        server.tool_search_execution,
        Some(ResponsesToolSearchExecution::Server)
    );
}
