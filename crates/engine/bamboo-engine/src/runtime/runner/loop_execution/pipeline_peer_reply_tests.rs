use super::*;
use crate::runtime::runner::session_setup::capabilities::{peer_reply_fixture, PeerReplyOffer};
use bamboo_domain::{ToolCall, ToolSchema};
use bamboo_llm::provider::RequestToolSelection;

const PEER: &str = "session_message";

fn dispatch_fixture() -> (Session, AgentLoopConfig, RoundToolDispatch) {
    checkpoint(&[])
}

fn checkpoint(rejected: &[&ToolCall]) -> (Session, AgentLoopConfig, RoundToolDispatch) {
    let (mut child, schema) = peer_reply_fixture();
    let config = AgentLoopConfig::default();
    let catalog = vec![
        schema,
        ToolSchema::function("Glob", "glob", serde_json::json!({})),
    ];
    let mode = CapabilityLoadingMode::StickyFallback;
    let mut wire = vec![bamboo_domain::discovery_control_fallback_schema()];
    let offer = PeerReplyOffer::project(
        &child,
        &config,
        child.messages.last(),
        &catalog,
        &mut wire,
        mode,
    )
    .expect("offered on the peer turn");
    let args = serde_json::json!({
        "action": "reply", "scope": "current_user", "target_session_id": "sender",
        "reply_to": child.messages.last().unwrap().id, "operation_id": "response",
        "message": "answer", "delivery_intent": "queue_only"
    });
    let call = ToolCall::function("reply", PEER, args.to_string());
    commit_tool_call_checkpoint(
        &mut child,
        Message::assistant("", Some(vec![call])),
        Vec::new(),
        rejected,
    )
    .unwrap();
    let dispatch = RoundToolDispatch {
        host_tool_origin: None,
        desktop_error: None,
        reads: Vec::new(),
        mode,
        catalog,
        fallback_discovery: true,
        selection: RequestToolSelection::Automatic,
        peer_reply: Some(offer),
    };
    (child, config, dispatch)
}

fn callable(
    child: &Session,
    config: &AgentLoopConfig,
    dispatch: &RoundToolDispatch,
    live: &[ToolSchema],
) -> EffectiveCallableSet {
    effective_callable_set_with_response(child, live, dispatch.mode, None, Some((dispatch, config)))
}

#[test]
fn peer_reply_dispatch_is_local_to_the_offered_response() {
    let (mut child, config, mut dispatch) = dispatch_fixture();
    let live = &dispatch.catalog;
    let admitted = callable(&child, &config, &dispatch, live);
    assert_eq!(
        admitted.resolve_callable_reference(PEER).as_deref(),
        Some(PEER)
    );
    assert!(!admitted.contains_execution_name("Glob"));
    assert!(validated_sticky_fallback_loaded_tool_names(&child, live).is_empty());
    let restored: Session = serde_json::from_value(serde_json::to_value(&child).unwrap()).unwrap();
    for session in [&child, &restored] {
        assert!(
            !effective_callable_set_for_round(session, live, dispatch.mode)
                .contains_execution_name(PEER)
        );
    }
    child.add_message(Message::tool_result("reply", "ok"));
    assert!(!callable(&child, &config, &dispatch, live).contains_execution_name(PEER));
    dispatch.peer_reply = None;
    assert!(!callable(&restored, &config, &dispatch, live).contains_execution_name(PEER));
}

#[test]
fn peer_reply_dispatch_accepts_only_a_bound_mixed_checkpoint() {
    let rejected = ToolCall::function("sibling", "Glob", "{");
    let (child, config, dispatch) = checkpoint(&[&rejected]);
    let allowed = |s: &Session| {
        callable(s, &config, &dispatch, &dispatch.catalog).contains_execution_name(PEER)
    };
    assert!(allowed(&child));
    assert_eq!(child.messages.len(), 3);
    let mut changed = child.clone();
    changed.messages[1].metadata.as_mut().unwrap()["hidden_from_ui"] = serde_json::json!(false);
    assert!(!allowed(&changed));
    let mut changed = child.clone();
    changed.messages[2].metadata.as_mut().unwrap()["invalid_tool_notice_id"] =
        serde_json::json!("unbound");
    assert!(!allowed(&changed));
    let mut changed = child.clone();
    changed.messages.insert(1, Message::user("different task"));
    assert!(!allowed(&changed));
    let mut changed = child.clone();
    changed.messages[1].metadata.as_mut().unwrap()["invalid_tool_calls"][0]["id"] =
        serde_json::json!("reply");
    assert!(!allowed(&changed));
    let mut changed = child.clone();
    let input_id = changed.messages[0].id.clone();
    changed.messages[1].id = input_id.clone();
    changed.messages[2].metadata.as_mut().unwrap()["invalid_tool_notice_id"] =
        serde_json::json!(input_id);
    assert!(!allowed(&changed));
}

#[test]
fn peer_reply_dispatch_rechecks_catalog_and_authority() {
    let (child, mut config, mut dispatch) = dispatch_fixture();
    let live = dispatch.catalog.clone();
    let allowed = |cfg: &AgentLoopConfig, d: &RoundToolDispatch, tools: &[ToolSchema]| {
        callable(&child, cfg, d, tools).contains_execution_name(PEER)
    };
    assert!(allowed(&config, &dispatch, &live));
    assert!(!allowed(&config, &dispatch, &live[1..]));
    let mut changed = live.clone();
    // The replacement is still a valid local port, but was never offered.
    changed[0].function.description = "Changed after dispatch".into();
    assert!(!allowed(&config, &dispatch, &changed));
    dispatch.catalog = changed;
    assert!(!allowed(&config, &dispatch, &live));
    assert!(!allowed(&config, &dispatch, &dispatch.catalog));
    dispatch.catalog = live.clone();
    config.permission_mode = Some(bamboo_domain::PermissionMode::Plan);
    assert!(!allowed(&config, &dispatch, &live));
}

#[test]
fn peer_reply_dispatch_never_loads_other_request_modes() {
    let (child, config, mut dispatch) = dispatch_fixture();
    let allowed = |d: &RoundToolDispatch| {
        callable(&child, &config, d, &d.catalog).contains_execution_name(PEER)
    };
    dispatch.mode = CapabilityLoadingMode::Progressive;
    assert!(!allowed(&dispatch));
    dispatch.mode = CapabilityLoadingMode::StickyFallback;
    dispatch.host_tool_origin = Some("host_first_read");
    assert!(!allowed(&dispatch));
    dispatch.host_tool_origin = None;
    dispatch.selection = RequestToolSelection::Disabled;
    assert!(!allowed(&dispatch));
    dispatch.selection = RequestToolSelection::Automatic;
    dispatch.fallback_discovery = false;
    assert!(!allowed(&dispatch));
}
