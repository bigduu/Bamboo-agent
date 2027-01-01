//! Optional peer guidance for a single visible input. Only a verified incoming
//! peer message may additionally project the existing fallback reply tool.
use super::{
    unique_parameters, unique_schema, AgentLoopConfig, Callable, CapabilityLoadingMode,
    Discoverable, RequestRoutes, Session, SessionCallerReference, SessionKind, ToolSchema, Value,
    DISCOVERY_CONTROL_FALLBACK_TOOL_NAME,
};
use crate::runtime::runner::round_lifecycle::uses_sticky_fallback;
use bamboo_domain::{
    Message, Role, SessionInboxReceipt, SessionMessageEnvelope, SessionMessageId,
    SessionMessageKind, SessionMessageSource,
};
use serde::Deserialize;

const TOOL: &str = "session_message";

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

fn admitted_peer(
    session: &Session,
    input: &Message,
    visible: Option<&Message>,
) -> Option<SessionInboxReceipt> {
    let cursor = session.session_inbox_admission()?;
    if cursor.latest_admitted_id()?.as_str() != input.id || visible? != input {
        return None;
    }
    // Legacy receipts with no durable generation cannot establish admission.
    let receipt = cursor.receipt_for(&input.id)?;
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

    Some(receipt)
}

fn peer_contact(
    routes: &RequestRoutes<'_>,
    config: &AgentLoopConfig,
    input: &Message,
) -> Option<String> {
    let child = routes.session;
    if child.metadata.get("spawned_by")? != "SubAgent"
        || child.parent_session_id.is_none()
        || child.parent_created_at.is_none()
        || input.id.is_empty()
        || input.created_at < child.created_at
        || !routes.starts_assignment(config)
        || (child.child_launch_generation() == 1
            && !crate::session_app::child_session::matches_opening(child, input))
    {
        return None;
    }
    // An inspection role may have an independent peer port. Check that
    // port and the actual request, not its ability to delegate or edit files.
    let tool = local_port(child, config, routes.eligible)?;
    let projected = unique_parameters(routes.wire, TOOL) == Some(&tool.function.parameters);
    let (calls, discovery) = match routes.route(TOOL, Some("send")) {
        Callable if projected => (2, ""),
        Discoverable
            if routes.fallback
                && routes.wire.iter().all(|s| s.function.name != TOOL)
                && unique_parameters(routes.wire, DISCOVERY_CONTROL_FALLBACK_TOOL_NAME)?
                    == &bamboo_domain::discovery_control_fallback_schema()
                        .function
                        .parameters =>
        {
            (
                3,
                " First call discover_capabilities alone with query=session_message.",
            )
        }
        Discoverable if projected && !routes.fallback => (3, " Use native discovery first."),
        _ => return None,
    };
    if config.run_budget.max_tool_calls.is_some_and(|n| n < calls)
        || config.run_budget.max_rounds.is_some_and(|n| n <= calls)
    {
        return None;
    }
    Some(format!(
        "For a dependency or peer review, use session_message scope=current_user action=list_targets.{discovery} Verify Project and Session ID. Ask directly. Share only needed, authorized facts. No polling."
    ))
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
    if input.role != Role::User || visible? != input {
        return None;
    }
    let incoming = admitted_peer(session, input, visible).is_some();
    if !incoming && session.kind != SessionKind::Child {
        return None;
    }
    let routes = RequestRoutes::new(session, config, eligible, wire, mode);
    if !incoming {
        return peer_contact(&routes, config, input);
    }
    let params = unique_parameters(eligible, TOOL)?;
    let (route, delivery) = reply_fields(params)?;
    let fields = &params["properties"]["message_fields"];
    let format = if params["properties"].get("scope").is_some()
        && fields["type"] == "integer"
        && fields["minimum"] == 1
        && fields["maximum"] == 16
    {
        " Plain text by default. For current_user, message_fields only for 1–16 ASCII IDs [A-Za-z0-9_-]+ separated by single spaces."
    } else {
        ""
    };
    let projected = unique_parameters(wire, TOOL) == Some(params);
    let discovery = match routes.route(TOOL, Some("reply")) {
        Callable if projected => "",
        Discoverable if routes.fallback => {
            " First call discover_capabilities alone with query=session_message."
        }
        Discoverable if projected => " Use native tool discovery for session_message first.",
        _ => return None,
    };
    // Only branch on the verified envelope, never on model-written routing
    // instructions or keywords in the untrusted body.
    let exchange = if input.metadata_value("session_message")?["in_reply_to"].is_string() {
        "Use the answer if supported. Follow up only on an unresolved gap."
    } else {
        "Answer a needed question directly with brief evidence. Flag uncertainty."
    };
    Some(format!(
        "{exchange} Final answers do not reply to peers. If authorized, use session_message action=reply with reply_to=message_id, a new operation_id and message.{route}{delivery}{format}{discovery} Avoid acknowledgment loops."
    ))
}

/// Only the authorized Child catalog can establish the concrete framework
/// owner. Check the installed local surface too: a remote or legacy port may
/// have the same name and even support replies, but no current-user channel.
fn local_port<'a>(
    session: &Session,
    config: &AgentLoopConfig,
    catalog: &'a [ToolSchema],
) -> Option<&'a ToolSchema> {
    let role = session.subagent_type();
    let leaf = super::has_named_profile(session)
        || session.metadata.contains_key(super::NATIVE_LEAF_ROLE_HINT);
    if session.kind != SessionKind::Child
        || config.compact_read_context
        || config.ticket_worker_plan.is_some()
        || config.capability_observations.project_worker
        || session
            .metadata
            .contains_key(bamboo_domain::TICKET_DISPATCH_KEY)
        || session
            .metadata
            .contains_key(crate::ticket_worker_plan::TICKET_LOCAL_PLAN_KEY)
        || session
            .metadata
            .contains_key(bamboo_domain::CONNECT_SESSION_ORIGIN_KEY)
        || session
            .metadata
            .get("external.agent_id")
            .is_some_and(|id| id != crate::external_agents::config::LOCAL_ACTOR_AGENT_ID)
        || role.as_deref() == Some(bamboo_domain::TICKET_CREATOR_ROLE)
        || (!leaf && !matches!(role.as_deref(), None | Some("worker")))
        || leaf != crate::session_app::peer_messages_only(session)
    {
        return None;
    }
    let tool = unique_schema(catalog, TOOL)?;
    let params = &tool.function.parameters;
    reply_fields(params)?;
    let props = &params["properties"];
    let required = params["required"].as_array()?;
    let actions = props["action"]["enum"].as_array()?;
    if tool.schema_type != "function"
        || params["type"] != "object"
        || params["additionalProperties"] != false
        || !required.iter().any(|v| v == "action")
        || required.iter().any(|v| v == "scope") != leaf
        || !["scope", "peer_ref", "query", "cursor"]
            .iter()
            .all(|key| props[*key]["type"] == "string")
        || props["limit"]["type"] != "integer"
        || !["list_targets", "send", "reply"]
            .iter()
            .all(|&key| actions.iter().any(|v| v == key))
        || (leaf
            && (actions.len() != 3
                || props.get("expected_run_id").is_some()
                || props.get("target_ref").is_some()))
        || (!leaf
            && (actions.len() != 4
                || !actions.iter().any(|v| v == "steer")
                || props["expected_run_id"]["type"] != "string"
                || props["target_ref"]["type"] != "object"))
        || !props["delivery_intent"]["enum"]
            .as_array()?
            .iter()
            .any(|v| v == "trigger_turn")
    {
        return None;
    }
    Some(tool)
}

/// This witness belongs to the winning provider request only. No discovery
/// result, metadata or transcript grant is written. Keep its input private.
pub(crate) struct PeerReplyOffer(Box<Offer>);

struct Offer {
    caller: SessionCallerReference,
    project: Option<String>,
    len: usize,
    input: Message,
    receipt: SessionInboxReceipt,
    schema: ToolSchema,
}

// Invalid arguments on a sibling can insert one hidden User notice. It
// belongs to this response only if both halves of the checkpoint agree.
fn reply_checkpoint(messages: &[Message]) -> Option<(&[Message], &Message)> {
    let (response, prefix) = messages.split_last()?;
    let calls = response.tool_calls.as_deref()?;
    if response.role != Role::Assistant
        || response.compressed
        || response.id.is_empty()
        || !calls.iter().any(|call| call.function.name == TOOL)
    {
        return None;
    }
    let mut ids = std::collections::HashSet::new();
    if calls
        .iter()
        .any(|call| call.id.is_empty() || !ids.insert(call.id.as_str()))
    {
        return None;
    }
    let before =
        super::team_continuity::before_checkpoint(prefix, response, |id| ids.contains(id))?;
    let notice = prefix.get(before.len());
    if prefix.iter().any(|m| m.id == response.id)
        || notice.is_some_and(|n| before.iter().any(|m| m.id == n.id))
    {
        return None;
    }
    let (input, history) = before.split_last()?;
    Some((history, input))
}

impl PeerReplyOffer {
    pub(crate) fn project(
        session: &Session,
        config: &AgentLoopConfig,
        visible: Option<&Message>,
        eligible: &[ToolSchema],
        wire: &mut Vec<ToolSchema>,
        mode: CapabilityLoadingMode,
    ) -> Option<Self> {
        if !uses_sticky_fallback(mode) || session.kind != SessionKind::Child {
            return None;
        }
        let (input, history) = session.messages.split_last()?;
        let receipt = admitted_peer(session, input, visible)?;
        if history.iter().any(|item| item.id == input.id)
            || wire.iter().any(|s| s.function.name == TOOL)
            || unique_parameters(wire, DISCOVERY_CONTROL_FALLBACK_TOOL_NAME)?
                != &bamboo_domain::discovery_control_fallback_schema()
                    .function
                    .parameters
            || RequestRoutes::new(session, config, eligible, wire, mode).route(TOOL, Some("reply"))
                != Discoverable
        {
            return None;
        }
        let tool = local_port(session, config, eligible)?;
        wire.push(tool.clone());
        Some(Self(Box::new(Offer {
            caller: session.into(),
            project: session.project_id_meta(),
            len: session.messages.len(),
            input: input.clone(),
            receipt,
            schema: tool.clone(),
        })))
    }

    pub(crate) fn valid_after_response(
        &self,
        session: &Session,
        config: &AgentLoopConfig,
        offered: &[ToolSchema],
        live: &[ToolSchema],
    ) -> bool {
        let offer = &self.0;
        let Some((history, input)) = reply_checkpoint(&session.messages) else {
            return false;
        };
        let unchanged = |tool: &ToolSchema| {
            tool.schema_type == offer.schema.schema_type
                && tool.function.name == offer.schema.function.name
                && tool.function.description == offer.schema.function.description
                && tool.function.parameters == offer.schema.function.parameters
        };
        history.len() + 1 == offer.len
            && offer.caller.matches_session(session)
            && offer.project == session.project_id_meta()
            && !history.iter().any(|item| item.id == input.id)
            && admitted_peer(session, input, Some(&offer.input)).as_ref() == Some(&offer.receipt)
            && unique_schema(offered, TOOL).is_some_and(unchanged)
            && local_port(session, config, live).is_some_and(unchanged)
            && RequestRoutes::new(
                session,
                config,
                live,
                live,
                CapabilityLoadingMode::StickyFallback,
            )
            .route(TOOL, Some("reply"))
                == Callable
    }
}
