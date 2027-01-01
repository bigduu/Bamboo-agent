use super::*;
use bamboo_domain::{
    CapabilityLoadingMode, ContextBlockType, ModelContextEvent, ProviderProtocol,
    SessionAuthorityIdentity, DEFAULT_SUPERVISOR_SESSION_ID,
};

fn selected() -> (Session, crate::runtime::config::AgentLoopConfig) {
    let mut root = Session::new("selected", "test-model");
    root.set_root_orchestration_prompt_enabled(true);
    let mut config = test_config("BASE_IDENTITY");
    config.provider_type = Some("openai".into());
    config.provider_name = Some("local".into());
    (root, config)
}

fn project(
    root: &mut Session,
    config: &crate::runtime::config::AgentLoopConfig,
    tools: &[ToolSchema],
    mode: CapabilityLoadingMode,
    native: Option<ProviderProtocol>,
) -> (ModelContextEvent, Message) {
    let mut prepared = workspace_prepared_context();
    prepared.messages.extend_from_slice(&root.messages);
    let request = super::super::build_request_envelope_reconciled_for_loading_mode(
        root,
        &prepared,
        config,
        tools,
        tools,
        "test-model",
        mode,
        native,
        false,
        None,
    );
    let event = root
        .model_context_state
        .as_ref()
        .unwrap()
        .events
        .iter()
        .find(|event| event.block_type == ContextBlockType::RootOrchestration)
        .unwrap()
        .clone();
    let body = request.ir.body_chat();
    for original in &root.messages {
        assert!(body
            .iter()
            .any(|m| m.id == original.id && m.content == original.content));
    }
    let mut matching = body.into_iter().filter(|m| m.id == event.id);
    let message = matching.next().unwrap();
    assert!(matching.next().is_none());
    assert_eq!(message.metadata, event.render_message().metadata);
    (event, message)
}

#[test]
fn selected_policy_replaces_pre_upgrade_prefix_once_without_subagent_schema() {
    let _env_lock = isolate_prompt_safe_env_cache_blocking();
    let (mut root, config) = selected();
    let mode = CapabilityLoadingMode::StickyFallback;
    let tools = [provider_visible_schema(
        "Read",
        "read",
        serde_json::json!({}),
    )];
    // Before the policy entered the cache key, selected and plain Roots
    // with identical tools shared the same scope. Recreate that key.
    let mut plain = root.clone();
    plain.set_root_orchestration_prompt_enabled(false);
    let prepared = workspace_prepared_context();
    super::super::build_request_envelope_reconciled_for_loading_mode(
        &mut plain,
        &prepared,
        &config,
        &tools,
        &tools,
        "test-model",
        mode,
        None,
        false,
        None,
    );
    let (prior, _) = project(&mut root, &config, &tools, mode, None);
    let state = root.model_context_state.as_mut().unwrap();
    state.cache_scope_sha256 = plain.model_context_state.unwrap().cache_scope_sha256;
    let stored = serde_json::to_string(&root).unwrap();
    let mut resumed: Session = serde_json::from_str(&stored).unwrap();
    resumed.add_message(Message::user(&prior.rendered_text));
    let (current, _) = project(&mut resumed, &config, &tools, mode, None);
    assert!(current.epoch > prior.epoch);
    assert_ne!(current.id, prior.id);
    assert_eq!(
        current,
        project(&mut resumed, &config, &tools, mode, None).0
    );
}

#[test]
fn repeated_sticky_tool_surface_keeps_selected_root_guidance_stable() {
    let _env_lock = isolate_prompt_safe_env_cache_blocking();
    let (mut root, config) = selected();
    let tools = [
        provider_visible_schema("Read", "read", serde_json::json!({})),
        provider_visible_schema("session_loop", "loop", serde_json::json!({})),
    ];
    let mode = CapabilityLoadingMode::StickyFallback;
    let (first, sent) = project(&mut root, &config, &tools, mode, None);
    assert!(sent
        .content
        .contains("Before reading, choose who does each part."));
    let stamp = format!("event_id: {}\nprefix_epoch: {}\n", first.id, first.epoch);
    assert!(first.rendered_text.contains(&stamp));
    let stored = serde_json::to_string(&root).unwrap();
    let mut resumed: Session = serde_json::from_str(&stored).unwrap();
    // An identical user-authored string must remain ordinary input.
    resumed.add_message(Message::user(&first.rendered_text));
    let (same, again) = project(&mut resumed, &config, &tools, mode, None);
    assert_eq!(first, same);
    assert_eq!(sent.content, again.content);
    let native_epoch = resumed.provider_transcript.epoch();
    let (wake, _) = project(&mut resumed, &config, &tools[..1], mode, None);
    let (next, repeated) = project(&mut resumed, &config, &tools, mode, None);
    assert!(first.epoch < wake.epoch && wake.epoch < next.epoch);
    assert!(resumed.provider_transcript.epoch() > native_epoch);
    assert_ne!(first.id, next.id);
    assert_ne!(first.rendered_text, next.rendered_text);
    assert_eq!(first.content_sha256, next.content_sha256);
    assert_eq!(sent.content, repeated.content);
    assert_eq!(sent.content, first.rendered_text.replacen(&stamp, "", 1));
}

#[test]
fn nonstandard_or_managed_guidance_keeps_its_durable_rendering() {
    struct Handoff;
    #[async_trait]
    impl crate::ticket_worker_plan::WorkerLocalPlan for Handoff {
        fn run_id(&self) -> &str {
            "run"
        }
        fn bind_session(&self, _: &mut Session) -> bamboo_tickets::Result<()> {
            unreachable!()
        }
        async fn apply_task(
            &self,
            _: &mut Session,
            _: &str,
            _: &serde_json::Value,
        ) -> bamboo_tickets::Result<TaskList> {
            unreachable!()
        }
    }
    let _env_lock = isolate_prompt_safe_env_cache_blocking();
    for case in [
        "explicit_native",
        "progressive",
        "legacy",
        "other_family",
        "ultra",
        "supervisor",
        "worker",
        "ticket",
        "handoff",
    ] {
        let (mut root, mut config) = selected();
        let mut mode = CapabilityLoadingMode::StickyFallback;
        let mut native = None;
        match case {
            "explicit_native" => native = Some(ProviderProtocol::OpenAiResponsesV1),
            "progressive" => mode = CapabilityLoadingMode::Progressive,
            "legacy" => mode = CapabilityLoadingMode::LegacyFullCatalog,
            "other_family" => config.provider_type = Some("anthropic".into()),
            "ultra" => root.set_root_orchestration_only(true).unwrap(),
            "supervisor" => {
                root = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "test-model");
                root.authority_identity = SessionAuthorityIdentity::Supervisor {
                    incarnation_id: uuid::Uuid::new_v4(),
                };
            }
            "worker" => config.capability_observations.project_worker = true,
            "handoff" => config.bind_ticket_worker_plan(Arc::new(Handoff)),
            "ticket" => {
                root.metadata.insert(
                    crate::ticket_runtime::TICKET_DISPATCH_KEY.into(),
                    "ticket".into(),
                );
            }
            _ => unreachable!(),
        }
        let (event, sent) = project(&mut root, &config, &[], mode, native);
        assert_eq!(sent.content, event.rendered_text, "{case}");
        assert_eq!(
            sent.content
                .contains("Before reading, choose who does each part."),
            matches!(
                case,
                "explicit_native" | "progressive" | "legacy" | "other_family"
            ),
            "{case}"
        );
        if matches!(case, "worker" | "ticket" | "handoff") {
            assert!(sent
                .content
                .contains("Own task boundaries, ordering, progress, integration"));
        }
    }
}

#[test]
fn only_an_exact_initial_unanchored_event_is_eligible() {
    let _env_lock = isolate_prompt_safe_env_cache_blocking();
    let (mut root, config) = selected();
    let mode = CapabilityLoadingMode::StickyFallback;
    let (seed, _) = project(&mut root, &config, &[], mode, None);
    for case in ["legacy", "anchored", "revision", "digest", "identity"] {
        let mut restored = root.clone();
        let event = restored
            .model_context_state
            .as_mut()
            .unwrap()
            .events
            .iter_mut()
            .find(|event| event.id == seed.id)
            .unwrap();
        match case {
            "legacy" => event.rendered_text.push_str("\nEarlier rendering"),
            "anchored" => event.anchor_message_id = Some("older".into()),
            "revision" => {
                event.revision = 2;
                event.supersedes_revision = Some(1);
            }
            "digest" => event.content_sha256 = "0".repeat(64),
            "identity" => event.id = "unbound".into(),
            _ => unreachable!(),
        }
        let expected = event.clone();
        let (after, sent) = project(&mut restored, &config, &[], mode, None);
        assert_eq!(after, expected, "{case}");
        assert_eq!(sent.content, expected.rendered_text, "{case}");
    }
}
