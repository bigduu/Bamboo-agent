use super::{
    peer_reply_advisory, AgentLoopConfig, PeerReplyOffer, Session, ToolSchema,
    NATIVE_LEAF_ROLE_HINT,
};
use bamboo_domain::{
    discovery_control_fallback_schema as gateway,
    CapabilityLoadingMode::{self, StickyFallback},
    Message, PermissionMode, SessionMessageBody, SessionMessageContent, SessionMessageEnvelope,
    SessionMessageId, SessionMessageKind, SessionMessageSource, ToolCall,
};
use serde_json::json;

pub(crate) fn peer_reply_fixture() -> (Session, ToolSchema) {
    let root = Session::new("root", "model");
    let mut child = Session::new_child_of("receiver", &root, "model", "child");
    child.set_subagent_type("worker");
    let id = bamboo_domain::session_peer_message_id(
        "sender",
        root.created_at,
        &child.id,
        child.created_at,
        "question",
    );
    let peer = SessionMessageEnvelope {
        id: id.clone(),
        source: SessionMessageSource::Session {
            session_id: "sender".into(),
        },
        target_session_id: child.id.clone(),
        kind: SessionMessageKind::PeerMessage,
        body: SessionMessageBody::Content(SessionMessageContent::text("private question")),
        created_at: chrono::Utc::now(),
        thread_id: Some(id.to_string()),
        correlation_id: Some("question".into()),
        in_reply_to: None,
        attempt: None,
    };
    child.add_message(peer.to_provider_message().unwrap());
    child.session_inbox_admission_mut().record(id, 1);
    let tool = ToolSchema::function(
        "session_message",
        "Local peers",
        json!({
            "type":"object", "additionalProperties":false, "required":["action"],
            "properties":{
                "action":{"type":"string","enum":["list_targets","send","reply","steer"]},
                "scope":{"type":"string","enum":["current_user"]},
                "delivery_intent":{"type":"string","enum":["queue_only","trigger_turn"]},
                "query":{"type":"string"}, "cursor":{"type":"string"}, "limit":{"type":"integer"},
                "peer_ref":{"type":"string"}, "target_session_id":{"type":"string"},
                "reply_to":{"type":"string"}, "operation_id":{"type":"string"}, "message":{"type":"string"},
                "expected_run_id":{"type":"string"}, "target_ref":{"type":"object"}
            }
        }),
    );
    (child, tool)
}

fn call() -> Message {
    Message::assistant(
        "",
        Some(vec![ToolCall::function("call", "session_message", "{}")]),
    )
}

#[test]
fn peer_reply_offer_is_request_local_for_worker_and_leaf() {
    for leaf in [false, true] {
        let (mut child, mut port) = peer_reply_fixture();
        if leaf {
            child
                .metadata
                .insert(NATIVE_LEAF_ROLE_HINT.into(), "explorer".into());
            let params = &mut port.function.parameters;
            params["required"] = json!(["action", "scope"]);
            params["properties"]["action"]["enum"] = json!(["list_targets", "send", "reply"]);
            let props = params["properties"].as_object_mut().unwrap();
            props.remove("expected_run_id");
            props.remove("target_ref");
        }
        let cfg = AgentLoopConfig::default();
        let tools = [port];
        let mut wire = vec![gateway()];
        let input = child.messages.last();
        let offer = PeerReplyOffer::project(&child, &cfg, input, &tools, &mut wire, StickyFallback)
            .unwrap();
        assert!(
            PeerReplyOffer::project(&child, &cfg, input, &tools, &mut wire, StickyFallback)
                .is_none()
        );
        assert_eq!(wire.len(), 2);
        assert_eq!(serde_json::to_value(&wire[1]).unwrap(), json!(tools[0]));
        let hint = peer_reply_advisory(&child, &cfg, input, &tools, &wire, StickyFallback).unwrap();
        assert!(!hint.contains("discover") && hint.contains("trigger_turn"));
        assert!(!hint.contains("message_fields"));
        assert!(!offer.valid_after_response(&child, &cfg, &tools, &tools));
        child.add_message(call());
        assert!(offer.valid_after_response(&child, &cfg, &tools, &tools));
        assert!(PeerReplyOffer::project(
            &child,
            &cfg,
            child.messages.last(),
            &tools,
            &mut vec![gateway()],
            StickyFallback
        )
        .is_none());
    }
}

#[test]
fn peer_reply_mentions_the_field_check_only_for_a_matching_local_schema() {
    let (child, mut port) = peer_reply_fixture();
    let cfg = AgentLoopConfig::default();
    let hint = |port: &ToolSchema| {
        let tools = std::slice::from_ref(port);
        peer_reply_advisory(
            &child,
            &cfg,
            child.messages.last(),
            tools,
            tools,
            CapabilityLoadingMode::LegacyFullCatalog,
        )
        .unwrap()
    };
    port.function.parameters["properties"]["message_fields"] =
        json!({"type":"integer","minimum":1,"maximum":16});
    let text = hint(&port);
    assert!(text.contains("message_fields") && text.contains("ASCII"));
    assert!(!text.contains("private question"));
    port.function.parameters["properties"]["message_fields"]["type"] = json!("string");
    assert!(!hint(&port).contains("message_fields"));
}

#[test]
fn peer_reply_offer_requires_visible_local_input_and_fallback_discovery() {
    let (child, port) = peer_reply_fixture();
    let tools = [port.clone()];
    let cfg = AgentLoopConfig::default();
    let reject = |s: &Session,
                  visible: Option<&Message>,
                  eligible: &[ToolSchema],
                  mut wire: Vec<ToolSchema>,
                  mode| {
        let before = json!(wire);
        assert!(PeerReplyOffer::project(s, &cfg, visible, eligible, &mut wire, mode).is_none());
        assert_eq!(json!(wire), before);
    };
    let visible = child.messages.last();
    for mode in [
        CapabilityLoadingMode::LegacyFullCatalog,
        CapabilityLoadingMode::Progressive,
    ] {
        reject(&child, visible, &tools, vec![gateway()], mode);
    }
    reject(&child, None, &tools, vec![gateway()], StickyFallback);
    reject(&child, visible, &tools, vec![], StickyFallback);
    reject(&child, visible, &[], vec![gateway()], StickyFallback);
    reject(
        &child,
        visible,
        &[port.clone(), port.clone()],
        vec![gateway()],
        StickyFallback,
    );
    let mut remote = port;
    remote.function.parameters["properties"]
        .as_object_mut()
        .unwrap()
        .remove("peer_ref");
    reject(&child, visible, &[remote], vec![gateway()], StickyFallback);
    let mut replay = child.clone();
    replay.add_message(visible.unwrap().clone());
    reject(&replay, visible, &tools, vec![gateway()], StickyFallback);
}

#[test]
fn peer_reply_offer_rechecks_exact_admission_response_policy_and_schema() {
    let (mut child, port) = peer_reply_fixture();
    let tools = [port.clone()];
    let mut cfg = AgentLoopConfig::default();
    let offer = PeerReplyOffer::project(
        &child,
        &cfg,
        child.messages.last(),
        &tools,
        &mut vec![gateway()],
        StickyFallback,
    )
    .unwrap();
    child.add_message(call());
    let mut historical = child.clone();
    historical
        .metadata
        .insert(bamboo_domain::TICKET_DISPATCH_KEY.into(), "ticket".into());
    assert!(offer.valid_after_response(&historical, &cfg, &tools, &tools));
    let edits: &[fn(&mut Session)] = &[
        |s| s.created_at -= chrono::Duration::seconds(1),
        |s| s.messages[0].content.push('x'),
        |s| s.messages[1] = Message::assistant("done", None),
        |s| s.messages.insert(1, Message::user("intervening")),
        |s| s.add_message(call()),
        |s| {
            let id = SessionMessageId::parse(s.messages[0].id.clone()).unwrap();
            *s.session_inbox_admission_mut() = Default::default();
            s.session_inbox_admission_mut().record(id, 2);
        },
        |s| {
            s.session_inbox_admission_mut()
                .record(SessionMessageId::new(), 2);
        },
        |s| {
            s.metadata
                .insert("external.agent_id".into(), "remote".into());
        },
        |s| s.agent_runtime_state.get_or_insert_default().read_only = true,
    ];
    for edit in edits {
        let mut invalid = child.clone();
        edit(&mut invalid);
        assert!(!offer.valid_after_response(&invalid, &cfg, &tools, &tools));
    }
    let mut changed = port.clone();
    changed.function.description.push('!');
    for other in [vec![], vec![changed], vec![port.clone(), port]] {
        assert!(!offer.valid_after_response(&child, &cfg, &other, &tools));
        assert!(!offer.valid_after_response(&child, &cfg, &tools, &other));
    }
    cfg.compact_read_context = true;
    assert!(!offer.valid_after_response(&child, &cfg, &tools, &tools));
    cfg.compact_read_context = false;
    cfg.permission_mode = Some(PermissionMode::Plan);
    assert!(!offer.valid_after_response(&child, &cfg, &tools, &tools));
}
