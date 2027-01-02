use super::*;
use crate::runtime::runner::session_setup::capabilities::peer_reply_advisory;
use crate::session_app::child_session::named_profile::NATIVE_LEAF_ROLE_HINT;
use bamboo_domain::{
    CapabilityLoadingMode::{LegacyFullCatalog, Progressive, StickyFallback},
    SessionMessageBody, SessionMessageContent, SessionMessageEnvelope, SessionMessageId,
    SessionMessageKind, SessionMessageSource,
};

fn received() -> Session {
    let root = Session::new("PRIVATE-root", MODEL);
    let mut child = Session::new_child_of("PRIVATE-child", &root, MODEL, "PRIVATE-title");
    admit(&mut child, 1, None);
    child
}

fn admit(child: &mut Session, sequence: u64, replying_to: Option<&str>) {
    let sender = Session::new("PRIVATE-sender", MODEL);
    let operation = format!("PRIVATE-op-{sequence}");
    let id = bamboo_domain::session_peer_message_id(
        &sender.id,
        sender.created_at,
        &child.id,
        child.created_at,
        &operation,
    );
    let original = replying_to.map(|op| {
        bamboo_domain::session_peer_message_id(
            &child.id,
            child.created_at,
            &sender.id,
            sender.created_at,
            op,
        )
    });
    let peer = SessionMessageEnvelope {
        id: id.clone(),
        source: SessionMessageSource::Session {
            session_id: sender.id,
        },
        target_session_id: child.id.clone(),
        kind: SessionMessageKind::PeerMessage,
        body: SessionMessageBody::Content(SessionMessageContent::text("PRIVATE-body")),
        created_at: chrono::Utc::now(),
        thread_id: Some(original.as_ref().unwrap_or(&id).to_string()),
        correlation_id: Some(operation),
        in_reply_to: original,
        attempt: None,
    };
    child.add_message(peer.to_provider_message().unwrap());
    child.session_inbox_admission_mut().record(id, sequence);
}

fn reply() -> ToolSchema {
    ToolSchema::function(
        "session_message",
        "Contact another Session",
        json!({
            "type":"object", "required":["action","scope"],
            "properties":{
                "action":{"type":"string","enum":["list_targets","send","reply"]},
                "scope":{"type":"string","enum":["current_user"]},
                "target_session_id":{"type":"string"}, "reply_to":{"type":"string"},
                "operation_id":{"type":"string"}, "message":{"type":"string"},
                "delivery_intent":{"type":"string","enum":["queue_only","trigger_turn"]}
            }
        }),
    )
}

#[tokio::test]
async fn peer_reply_offer_tracks_the_actual_first_wire_without_loading_later_requests() {
    let _env_lock = crate::runtime::tests::isolate_prompt_safe_env_cache().await;
    let server = MockServer::start().await;
    let chat = json!({
        "id":"mock","object":"chat.completion.chunk","created":0,"model":MODEL,
        "choices":[{"index":0,"delta":{"content":"Done"},"finish_reason":"stop"}]
    });
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            format!("data: {chat}\n\ndata: [DONE]\n\n"),
            "text/event-stream",
        ))
        .expect(2)
        .mount(&server)
        .await;
    let provider: Arc<dyn LLMProvider> = Arc::new(
        OpenAIProvider::new("fixture")
            .with_base_url(server.uri())
            .with_client(reqwest::Client::builder().no_proxy().build().unwrap()),
    );
    let (mut child, local) =
        crate::runtime::runner::session_setup::capabilities::peer_reply_fixture();
    let tools = [local, schema("Read")];
    let first = run_round(&mut child, &provider, &tools, None)
        .await
        .unwrap();
    assert!(first.tool_dispatch.peer_reply.is_some());
    assert!(first.tool_dispatch.fallback_discovery);
    child.add_message(Message::assistant("Done", None));
    child.add_message(Message::user("Next independent assignment"));
    let next = run_round(&mut child, &provider, &tools, None)
        .await
        .unwrap();
    assert!(next.tool_dispatch.peer_reply.is_none());
    let requests = capture(&server).await;
    let [inbound, later] = requests.as_slice() else {
        panic!("expected two rounds")
    };
    let mut baseline = tool_names(later);
    assert!(!baseline.contains(&"session_message"));
    assert!(baseline.contains(&DISCOVERY_CONTROL_FALLBACK_TOOL_NAME));
    baseline.push("session_message");
    assert_eq!(tool_names(inbound), baseline);
    let text = inbound.to_string();
    assert!(text.contains("reply_to=message_id"));
    assert!(!text.contains("query=session_message"));
    assert!(!later.to_string().contains("acknowledgment loops"));
}

#[tokio::test]
async fn peer_reply_appears_only_on_the_inbound_request() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(400))
        .mount(&server)
        .await;
    let provider: Arc<dyn LLMProvider> = Arc::new(
        OpenAIProvider::new("fixture")
            .with_base_url(server.uri())
            .with_client(reqwest::Client::builder().no_proxy().build().unwrap()),
    );
    let mut child = received();
    admit(&mut child, 2, None);
    let tools = [reply()];
    send(&mut child, &provider, &tools).await;
    let saved = serde_json::to_string(&child).unwrap();
    assert!(!saved.contains("acknowledgment loops"));
    assert!(!saved.contains("no idle wake"));
    record_discovery(&mut child, &tools);
    send(&mut child, &provider, &tools).await;
    let requests = capture(&server).await;
    let [inbound, after] = requests.as_slice() else {
        panic!("expected two rounds")
    };
    assert_eq!(tool_names(inbound), ["discover_capabilities"]);
    let text = inbound.to_string();
    assert_eq!(text.matches("query=session_message").count(), 1);
    assert_eq!(text.matches("delivery_intent=trigger_turn").count(), 1);
    assert!(text.contains("target_session_id=source.session_id"));
    assert_eq!(text.matches("PRIVATE-body").count(), 2);
    assert!(tool_names(after).contains(&"session_message"));
    assert!(!after.to_string().contains("acknowledgment loops"));
    assert!(!after.to_string().contains("no idle wake"));
}

#[test]
fn peer_reply_explains_only_available_local_delivery_choices() {
    let child = received();
    let hint = |tool: &ToolSchema| {
        let tools = std::slice::from_ref(tool);
        peer_reply_advisory(
            &child,
            &AgentLoopConfig::default(),
            child.messages.last(),
            tools,
            tools,
            LegacyFullCatalog,
        )
    };
    for required in [json!(["action", "scope"]), json!(["action"])] {
        let mut tool = reply();
        tool.function.parameters["required"] = required;
        let both = hint(&tool).unwrap();
        assert!(both.contains("delivery_intent=trigger_turn"));
        assert!(both.contains("if allowed") && both.contains("Waits still apply"));
        assert!(both.contains("queue_only when required") && both.contains("no idle wake"));
        tool.function.parameters["properties"]["delivery_intent"]["enum"] = json!(["queue_only"]);
        let queued = hint(&tool).unwrap();
        assert!(queued.contains("delivery_intent=queue_only"));
        assert!(!queued.contains("trigger_turn"));
        tool.function.parameters["properties"]["delivery_intent"]["enum"] = json!(["trigger_turn"]);
        assert!(hint(&tool).is_none());
    }
}

#[test]
fn peer_reply_follows_the_receiver_schema_and_actual_wire() {
    let mut child = received();
    child
        .metadata
        .insert(NATIVE_LEAF_ROLE_HINT.into(), "explorer".into());
    let tools = [reply()];
    let cfg = AgentLoopConfig::default();
    let hint = |catalog: &[ToolSchema], wire: &[ToolSchema], mode| {
        peer_reply_advisory(&child, &cfg, child.messages.last(), catalog, wire, mode)
    };
    let text = hint(&tools, &tools, LegacyFullCatalog).unwrap();
    assert!(text.contains("scope=current_user") && text.contains("reply_to=message_id"));
    assert!(!text.contains("PRIVATE") && !text.contains(&child.messages[0].id));
    assert!(hint(&tools, &tools, Progressive)
        .unwrap()
        .contains("native tool discovery"));
    assert!(hint(&tools, &[], StickyFallback).is_none());
    assert!(hint(&[], &tools, LegacyFullCatalog).is_none());
    let mut remote = tools.clone();
    remote[0].function.parameters["properties"]["action"]["enum"] = json!(["list_targets", "send"]);
    assert!(hint(&tools, &remote, LegacyFullCatalog).is_none());
    assert!(hint(
        &remote,
        &[bamboo_domain::discovery_control_fallback_schema()],
        StickyFallback
    )
    .is_none());
}

#[test]
fn peer_reply_preserves_same_tree_and_read_only_limits() {
    let mut ordinary = received();
    let mut tools = [reply()];
    let mut config = AgentLoopConfig::default();
    let hint = |s: &Session, cfg: &AgentLoopConfig, tools: &[ToolSchema]| {
        peer_reply_advisory(s, cfg, s.messages.last(), tools, tools, LegacyFullCatalog)
    };
    tools[0].function.parameters["required"] = json!(["action"]);
    assert!(hint(&ordinary, &config, &tools)
        .unwrap()
        .contains("cross-tree"));
    config.permission_mode = Some(bamboo_domain::PermissionMode::Plan);
    assert!(hint(&ordinary, &config, &tools).is_none());
    config.permission_mode = None;
    tools[0].function.parameters["properties"]
        .as_object_mut()
        .unwrap()
        .remove("scope");
    let text = hint(&ordinary, &config, &tools).unwrap();
    assert!(!text.contains("current_user") && !text.contains("target_session_id"));
    assert!(!text.contains("trigger_turn") && !text.contains("queue_only"));
    ordinary
        .agent_runtime_state
        .get_or_insert_default()
        .read_only = true;
    assert!(hint(&ordinary, &config, &tools).is_none());
}

#[test]
fn peer_reply_survives_reload_and_a_reply_on_the_original_thread() {
    let tools = [reply()];
    let check_restored = |child: &Session, is_reply: bool| {
        let saved = serde_json::to_vec(child).unwrap();
        let mut restored: Session = serde_json::from_slice(&saved).unwrap();
        restored.session_inbox_admission_mut().rebuild_index();
        let visible = restored.messages.last().unwrap();
        let hint = peer_reply_advisory(
            &restored,
            &AgentLoopConfig::default(),
            Some(visible),
            &tools,
            &tools,
            LegacyFullCatalog,
        )
        .unwrap();
        assert!(hint.contains("reply_to=message_id"));
        assert_eq!(hint.contains("unresolved gap"), is_reply);
        assert_eq!(hint.contains("brief evidence"), !is_reply);
        assert!(hint.contains("If authorized") && hint.contains("Avoid acknowledgment loops"));
    };
    let mut child = received();
    check_restored(&child, false);
    admit(&mut child, 2, Some("original-request"));
    let marker = child
        .messages
        .last()
        .unwrap()
        .metadata_value("session_message")
        .unwrap();
    assert_eq!(marker["in_reply_to"], marker["thread_id"]);
    assert_ne!(marker["id"], marker["thread_id"]);
    check_restored(&child, true);
}

#[test]
fn peer_reply_requires_an_exact_visible_latest_receipt() {
    let tools = [reply()];
    let hint = |s: &Session, visible: Option<&Message>| {
        peer_reply_advisory(
            s,
            &AgentLoopConfig::default(),
            visible,
            &tools,
            &tools,
            LegacyFullCatalog,
        )
    };
    let child = received();
    let mut without_receipt = child.clone();
    let id = SessionMessageId::parse(without_receipt.messages[0].id.clone()).unwrap();
    *without_receipt.session_inbox_admission_mut() = Default::default();
    without_receipt.session_inbox_admission_mut().record(id, 0);
    assert!(hint(&without_receipt, without_receipt.messages.last()).is_none());
    assert!(hint(&child, None).is_none());
    let mut projected = child.messages[0].clone();
    projected.content.truncate(10);
    assert!(hint(&child, Some(&projected)).is_none());
    projected.content = "Different peer content".into();
    assert!(hint(&child, Some(&projected)).is_none());
    assert!(hint(&child, child.messages.last()).is_some());
    let variants: [fn(&mut Session); 5] = [
        |s| *s.session_inbox_admission_mut() = Default::default(),
        |s| {
            s.session_inbox_admission_mut()
                .record(SessionMessageId::new(), 2);
        },
        |s| s.messages[0].content = "PRIVATE-body".into(),
        |s| {
            s.messages[0].metadata.as_mut().unwrap()["session_message"]["source"]["session_id"] =
                json!("impostor")
        },
        |s| s.add_message(Message::user("Unrelated new request")),
    ];
    for edit in variants {
        let mut altered = child.clone();
        edit(&mut altered);
        assert!(hint(&altered, altered.messages.last()).is_none());
    }
}
