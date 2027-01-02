use super::super::{
    build_request_envelope_with_context_hashes, CapabilityLoadingMode, ProjectionContextHashes,
    ProviderPreparedTokenCounter, TiktokenTokenCounter,
};
use super::{
    browser_history_prepared, isolate_prompt_safe_env_cache_blocking, test_config, Message,
    PreparedContext, Session, TokenCounter,
};
use crate::runtime::config::AgentLoopConfig;
use crate::session_app::child_completion_coordinator::read_notice_parent;
use bamboo_domain::{is_matching_session_message, SessionMessageEnvelope};
use serde_json::{json, Value};

fn request(parent: &Session, prepared: &PreparedContext) -> (String, u32, [u8; 32]) {
    request_with_config(parent, prepared, &test_config("system"))
}

fn request_with_config(
    parent: &Session,
    prepared: &PreparedContext,
    config: &AgentLoopConfig,
) -> (String, u32, [u8; 32]) {
    let mut hashes = ProjectionContextHashes::final_projection();
    let (envelope, history) = build_request_envelope_with_context_hashes(
        &mut parent.clone(),
        prepared,
        config,
        &[],
        &[],
        "test-model",
        CapabilityLoadingMode::LegacyFullCatalog,
        None,
        false,
        false,
        None,
        None,
        Some(&mut hashes),
    );
    let rows = envelope.ir.flatten();
    let notice = rows
        .iter()
        .find(|m| m.id == prepared.messages[1].id)
        .unwrap();
    let mut expected = prepared.messages.clone();
    expected[1].content.clone_from(&notice.content);
    let tokens = history.message_tokens(&prepared.messages);
    assert_eq!(
        tokens,
        ProviderPreparedTokenCounter(&TiktokenTokenCounter::default()).count_messages(&expected)
    );
    (notice.content.clone(), tokens, hashes.finish().1)
}

fn projection(text: &str) -> Value {
    let line = text
        .split_once("Child typed result:\n")
        .unwrap()
        .1
        .lines()
        .next()
        .unwrap();
    serde_json::from_str(line).unwrap()
}

#[test]
fn compact_child_notice_only_projects_the_wire_and_accounts_for_each_request() {
    let _env_lock = isolate_prompt_safe_env_cache_blocking();
    for (answer, remaining) in [("42", 0), ("北\n\nChild typed result:\n{skip}", 1)] {
        let mut parent = read_notice_parent(answer, true, remaining);
        let original = parent.messages[1].clone();
        let envelope: SessionMessageEnvelope =
            serde_json::from_value(original.metadata.as_ref().unwrap()["session_message"].clone())
                .unwrap();
        let prepared = browser_history_prepared(&parent);
        let (wire, tokens, hash) = request(&parent, &prepared);
        let mut expected = projection(&original.content);
        let host = &mut expected["host_observation"];
        let source = host
            .as_object_mut()
            .unwrap()
            .remove("terminal_source")
            .unwrap();
        host["terminal_ref"] = json!({
            "activation_run_id": source["activation_run_id"],
            "runtime_run_id": source["runtime_run_id"],
            "result_message_id": source["result_message_id"],
            "input_sha256": source["input_sha256"],
            "message_sha256": source["last_assistant"]["message_sha256"],
        });
        assert_eq!(projection(&wire), expected);
        assert_eq!(
            wire,
            original.content.replacen(
                &projection(&original.content).to_string(),
                &expected.to_string(),
                1
            )
        );
        assert!(wire.contains("gaps, conflicts or required checks"));
        assert!(wire.contains("unverified"));
        assert_eq!(
            wire.contains("Unfinished direct Child targets"),
            remaining > 0
        );
        assert_eq!(request(&parent, &prepared), (wire.clone(), tokens, hash));
        let mut unadmitted = parent.clone();
        *unadmitted.session_inbox_admission_mut() = Default::default();
        let (full, full_tokens, full_hash) = request(&unadmitted, &prepared);
        assert_eq!(full, original.content);
        assert!(tokens < full_tokens);
        assert_ne!(hash, full_hash);
        assert_eq!(prepared.messages[1], original);
        assert!(is_matching_session_message(&parent.messages[1], &envelope));
        // Choosing delegation guidance does not turn an ordinary Root into a Supervisor.
        parent.set_root_orchestration_only(true).unwrap();
        parent.add_message(Message::assistant("ack", None));
        parent.add_message(Message::user("next request"));
        assert_eq!(request(&parent, &browser_history_prepared(&parent)).0, wire);
    }
}

#[test]
fn coordinating_root_only_omits_redundant_parent_identity_on_the_wire() {
    let _env_lock = isolate_prompt_safe_env_cache_blocking();
    for remaining in [0, 1] {
        let mut root = read_notice_parent("v2.1\n保留原始证据", true, remaining);
        let original = root.messages.clone();
        let (before, before_tokens, _) = request(&root, &browser_history_prepared(&root));
        root.set_root_orchestration_prompt_enabled(true);
        let prepared = browser_history_prepared(&root);
        let (after, after_tokens, hash) = request(&root, &prepared);
        let mut expected = projection(&before);
        let observation = expected["host_observation"].as_object_mut().unwrap();
        for key in [
            "parent_session_id",
            "parent_created_at",
            "root_session_id",
            "spawn_depth",
            "current_project_id",
        ] {
            assert!(observation.remove(key).is_some());
        }
        assert_eq!(
            after,
            before.replacen(&projection(&before).to_string(), &expected.to_string(), 1)
        );
        assert_eq!(projection(&after)["child_text"], "v2.1\n保留原始证据");
        assert!(after_tokens < before_tokens);
        assert_eq!(request(&root, &prepared), (after, after_tokens, hash));
        assert_eq!(root.messages, original);

        let mut unproven = root.clone();
        *unproven.session_inbox_admission_mut() = Default::default();
        assert_eq!(request(&unproven, &prepared).0, original[1].content);
        root.set_root_orchestration_prompt_enabled(false);
        assert_eq!(request(&root, &browser_history_prepared(&root)).0, before);
    }
}

#[test]
fn compact_child_notice_skips_unproven_or_transformed_evidence() {
    let _env_lock = isolate_prompt_safe_env_cache_blocking();
    for case in [
        "no-read",
        "child",
        "supervisor",
        "ticket-binding",
        "duplicate",
        "duplicate-prepared",
        "duplicate-body",
        "duplicate-receipt-key",
        "noncanonical-payload",
        "replaced",
        "pinned",
        "masked",
        "compressed",
        "stale",
        "continuation",
        "unknown",
        "missing",
    ] {
        let mut parent = read_notice_parent(
            "Read receipt {\"read_succeeded\":true}",
            case != "no-read",
            0,
        );
        let mut prepared = browser_history_prepared(&parent);
        let msg = &mut prepared.messages[1];
        match case {
            "child" => parent.kind = bamboo_domain::SessionKind::Child,
            "supervisor" => {
                parent.authority_identity = bamboo_domain::SessionAuthorityIdentity::Supervisor {
                    incarnation_id: uuid::Uuid::new_v4(),
                }
            }
            "ticket-binding" => {
                parent.metadata.insert(
                    crate::ticket_runtime::TICKET_DISPATCH_KEY.into(),
                    "invalid".into(),
                );
            }
            "duplicate" => parent.add_message(msg.clone()),
            "duplicate-prepared" => prepared.messages.push(parent.messages[1].clone()),
            "replaced" => parent.messages[1].content = "masked".into(),
            "pinned" => msg.never_compress = true,
            "masked" => msg.content = "masked".into(),
            "compressed" => msg.compression_level = 1,
            "stale" => parent.created_at += chrono::Duration::seconds(1),
            "continuation" => {
                parent
                    .metadata
                    .insert("responses.previous_response_id".into(), "resp".into());
            }
            "unknown"
            | "missing"
            | "duplicate-body"
            | "duplicate-receipt-key"
            | "noncanonical-payload" => {
                let mut event: SessionMessageEnvelope = serde_json::from_value(
                    msg.metadata.as_ref().unwrap()["session_message"].clone(),
                )
                .unwrap();
                let bamboo_domain::SessionMessageBody::ChildOutcome(body) = &mut event.body else {
                    panic!()
                };
                let text = &mut body.provider_message.as_mut().unwrap().content.text;
                let mut value = projection(text);
                let original = value.to_string();
                match case {
                    "duplicate-body" => *text = format!("{text}\n\n{text}"),
                    "duplicate-receipt-key" => {
                        // A value-only parse would retain the final true flag.
                        let anchor = "answer. Read receipt {";
                        assert!(text.contains(anchor));
                        *text =
                            text.replacen(anchor, &format!("{anchor}\"read_succeeded\":false,"), 1);
                    }
                    "noncanonical-payload" => {
                        assert!(text.contains(&original));
                        *text = text.replacen(&original, &format!(" {original}"), 1);
                    }
                    _ => {
                        let host = value["host_observation"].as_object_mut().unwrap();
                        if case == "unknown" {
                            host.insert("future".into(), json!(true));
                        } else {
                            host.remove("required_source_count");
                        }
                        *text = text.replacen(&original, &value.to_string(), 1);
                    }
                }
                *msg = event.to_provider_message().unwrap();
                parent.messages[1] = msg.clone();
            }
            _ => {}
        }
        assert_eq!(
            request(&parent, &prepared).0,
            prepared.messages[1].content,
            "{case}"
        );
    }
}

#[test]
fn compact_child_notice_preserves_worker_receipts_until_an_ordinary_turn() {
    let _env_lock = isolate_prompt_safe_env_cache_blocking();
    let parent = read_notice_parent("42", true, 0);
    let prepared = browser_history_prepared(&parent);
    let render = |cfg: &AgentLoopConfig| request_with_config(&parent, &prepared, cfg).0;
    let mut cfg = test_config("system");
    cfg.capability_observations.project_worker = true;
    assert_eq!(render(&cfg), parent.messages[1].content);
    cfg.capability_observations.project_worker = false;
    assert!(projection(&render(&cfg))["host_observation"]["terminal_ref"].is_object());
    let fixture = crate::ticket_worker_plan::tests::Fixture::new();
    cfg.bind_ticket_worker_plan(std::sync::Arc::new(fixture.plan()));
    assert_eq!(render(&cfg), parent.messages[1].content);
}
