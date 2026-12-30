//! One request-local hint for a newly admitted, visible peer message.
use super::{
    unique_parameters, AgentLoopConfig, Callable, CapabilityLoadingMode, Discoverable,
    RequestRoutes, Session, ToolSchema, Value,
};
use bamboo_domain::{
    Message, SessionMessageEnvelope, SessionMessageId, SessionMessageKind, SessionMessageSource,
};
use serde::Deserialize;

/// A thread alone says nothing about the sender's scope. Same-tree and
/// current-user peers use the same envelope. Follow the receiver's actual port.
fn reply_fields(params: &Value) -> Option<(&'static str, &'static str)> {
    let props = &params["properties"];
    let required = params["required"].as_array()?;
    if required
        .iter()
        .any(|field| field != "action" && field != "scope")
        || !["action", "reply_to", "operation_id", "message"]
            .iter()
            .all(|name| props[*name]["type"] == "string")
    {
        return None;
    }
    let scoped = required.iter().any(|field| field == "scope");
    if props.get("scope").is_none() {
        return (!scoped).then_some(("", ""));
    }
    let offers = |key: &str, value: &str| {
        props[key]["type"] == "string"
            && props[key]["enum"]
                .as_array()
                .is_some_and(|options| options.iter().any(|v| v == value))
    };
    if props["target_session_id"]["type"] != "string"
        || !offers("scope", "current_user")
        || !offers("delivery_intent", "queue_only")
    {
        return None;
    }
    let route = if scoped {
        " Include scope=current_user and target_session_id=source.session_id."
    } else {
        " For authorized local cross-tree replies include scope=current_user and target_session_id=source.session_id."
    };
    // An admitted peer message does not tell us whether the other Session
    // can be woken. Explain the choice without assuming its current state.
    let delivery = if offers("delivery_intent", "trigger_turn") {
        " For current_user use delivery_intent=trigger_turn for a requested answer needed now if allowed. Waits still apply. Use queue_only when required or for later (no idle wake)."
    } else {
        " For current_user use delivery_intent=queue_only (no idle wake)."
    };
    Some((route, delivery))
}

pub(crate) fn peer_reply_advisory(
    session: &Session,
    config: &AgentLoopConfig,
    visible: Option<&Message>,
    eligible: &[ToolSchema],
    wire: &[ToolSchema],
    mode: CapabilityLoadingMode,
) -> Option<String> {
    let input = session.messages.last()?;
    let cursor = session.session_inbox_admission()?;
    if cursor.latest_admitted_id()?.as_str() != input.id || visible? != input {
        return None;
    }
    // Legacy receipts with no durable generation cannot establish admission.
    cursor.receipt_for(&input.id)?;
    let marker = input.metadata_value("session_message")?;
    if !marker["thread_id"].is_string() {
        return None;
    }
    let peer = SessionMessageEnvelope::deserialize(marker).ok()?;
    let SessionMessageSource::Session { session_id } = &peer.source else {
        return None;
    };
    // Exact rendering also excludes old unquoted presentations accepted by
    // replay, which do not expose the authenticated routing fields to the model.
    if peer.kind != SessionMessageKind::PeerMessage
        || peer.target_session_id != session.id
        || session_id == &session.id
        || peer.attempt.is_some()
        || peer.created_at < session.created_at
        || &peer.to_provider_message().ok()? != input
    {
        return None;
    }
    SessionMessageId::parse(session_id.as_str()).ok()?;
    SessionMessageId::parse(peer.thread_id.as_deref()?).ok()?;
    SessionMessageId::parse(peer.correlation_id.as_deref()?).ok()?;
    if peer.in_reply_to.is_none() && peer.thread_id.as_deref() != Some(peer.id.as_str()) {
        return None;
    }

    let routes = RequestRoutes::new(session, config, eligible, wire, mode);
    let params = unique_parameters(eligible, "session_message")?;
    let (route, delivery) = reply_fields(params)?;
    let projected = unique_parameters(wire, "session_message") == Some(params);
    let discovery = match routes.route("session_message", Some("reply")) {
        Callable if projected => "",
        Discoverable if routes.fallback => {
            " First call discover_capabilities alone with query=session_message."
        }
        Discoverable if projected => " Use native tool discovery for session_message first.",
        _ => return None,
    };
    Some(format!(
        "Final answers do not reply to peer messages. Only if useful and authorized, use session_message action=reply with reply_to=message_id, a new operation_id and message.{route}{delivery}{discovery} Avoid acknowledgment loops."
    ))
}
