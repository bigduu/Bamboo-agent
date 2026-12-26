use super::super::{
    build_request_envelope_with_context_hashes, CapabilityLoadingMode, ProjectionContextHashes,
    ProviderPreparedTokenCounter, TiktokenTokenCounter,
};
use super::{
    browser_history_prepared, isolate_prompt_safe_env_cache_blocking, test_config, Message,
    PreparedContext, Session, TokenCounter,
};
use crate::session_app::child_completion_coordinator::read_notice_parent;
use bamboo_domain::{is_matching_session_message, SessionMessageEnvelope};
use serde_json::{json, Value};

fn request(parent: &Session, prepared: &PreparedContext) -> (String, u32, [u8; 32]) {
    let mut hashes = ProjectionContextHashes::final_projection();
    let (envelope, history) = build_request_envelope_with_context_hashes(
        &mut parent.clone(),
        prepared,
        &test_config("system"),
        &[],
        &[],
        "test-model",
        CapabilityLoadingMode::LegacyFullCatalog,
        None,
        false,
        false,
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
        parent.add_message(Message::assistant("ack", None));
        parent.add_message(Message::user("next request"));
        assert_eq!(request(&parent, &browser_history_prepared(&parent)).0, wire);
    }
}

#[test]
fn compact_child_notice_skips_unproven_or_transformed_evidence() {
    let _env_lock = isolate_prompt_safe_env_cache_blocking();
    for case in [
        "no-read",
        "child",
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
            "pinned" => msg.never_compress = true,
            "masked" => msg.content = "masked".into(),
            "compressed" => msg.compression_level = 1,
            "stale" => parent.created_at += chrono::Duration::seconds(1),
            "continuation" => {
                parent
                    .metadata
                    .insert("responses.previous_response_id".into(), "resp".into());
            }
            "unknown" | "missing" => {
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
                let host = value["host_observation"].as_object_mut().unwrap();
                if case == "unknown" {
                    host.insert("future".into(), json!(true));
                } else {
                    host.remove("required_source_count");
                }
                *text = text.replacen(&original, &value.to_string(), 1);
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
