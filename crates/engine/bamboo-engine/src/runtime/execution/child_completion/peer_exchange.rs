//! Evidence for an independent exchange after an already sealed Child result.
//! Unknown, mixed or incomplete turns must keep the ordinary parent notification.
use super::{digest, message_source, ChildCompletionSource, HashSet, Message, Role};
use crate::session_app::child_session::result_projection::unique_json;
use bamboo_domain::{
    is_sticky_discovery_pair, session_peer_message_id, MessagePhase, Session,
    SessionMessageEnvelope, SessionMessageId, SessionMessageKind, SessionMessageSource,
};
use chrono::{DateTime, Utc};
use serde::Deserialize;

#[derive(Clone, Copy)]
struct Route<'a> {
    child: &'a Session,
    peer_birth: DateTime<Utc>,
}

fn intact(m: &Message) -> bool {
    !m.compressed && m.compressed_by_event_id.is_none() && m.compression_level == 0
}

fn successful(source: &ChildCompletionSource, result: &Message) -> Option<()> {
    (source.status == "completed"
        && source.error_sha256.is_none()
        && source.reconciled_failure.is_none()
        && !source.activation_run_id.is_empty()
        && result.role == Role::Assistant
        && !result.content.trim().is_empty()
        && result.phase != Some(MessagePhase::Commentary)
        && result.tool_calls.as_ref().is_none_or(Vec::is_empty)
        && intact(result)
        && !result.id.is_empty()
        && source.result_message_id.as_ref() == Some(&result.id)
        && source.last_assistant.as_ref()? == &message_source(result)?)
        .then_some(())
}

fn incoming(route: Route<'_>, m: &Message) -> Option<(String, Option<SessionMessageId>)> {
    let Route { child, peer_birth } = route;
    let e = SessionMessageEnvelope::deserialize(m.metadata_value("session_message")?).ok()?;
    let SessionMessageSource::Session { session_id } = &e.source else {
        return None;
    };
    let operation = SessionMessageId::parse(e.correlation_id.as_deref()?).ok()?;
    SessionMessageId::parse(session_id.as_str()).ok()?;
    child.session_inbox_admission()?.receipt_for(&m.id)?;
    (e.kind == SessionMessageKind::PeerMessage
        && e.target_session_id == child.id
        && session_id != &child.id
        && session_id != &child.root_session_id
        && Some(session_id) != child.parent_session_id.as_ref()
        && e.created_at >= child.created_at.max(peer_birth)
        && e.id
            == session_peer_message_id(
                session_id,
                peer_birth,
                &child.id,
                child.created_at,
                operation.as_str(),
            )
        && e.attempt.is_none()
        && e.thread_id.as_deref() == Some(e.in_reply_to.as_ref().unwrap_or(&e.id).as_str())
        && &e.to_provider_message().ok()? == m)
        .then(|| (session_id.clone(), e.in_reply_to))
}

// The tool receipt certifies durable admission. The target and thread are
// supplied by its paired, successfully executed current-user arguments.
enum Action {
    Lookup,
    Send(String),
    Reply(String, String),
}

fn action(route: Route<'_>, request: &Message, receipt: &Message, peer: &str) -> Option<Action> {
    let [call] = request.tool_calls.as_deref()? else {
        return None;
    };
    if request.role != Role::Assistant
        || receipt.role != Role::Tool
        || request.tool_call_id.is_some()
        || request.tool_success.is_some()
        || call.id.trim().is_empty()
        || call.tool_type != "function"
        || receipt.tool_call_id.as_ref() != Some(&call.id)
        || receipt.tool_success != Some(true)
        || receipt.tool_calls.is_some()
        || !intact(request)
        || !intact(receipt)
    {
        return None;
    }
    if is_sticky_discovery_pair(request, receipt) {
        return Some(Action::Lookup);
    }
    let meta = receipt.metadata.as_ref()?;
    if call.function.name != "session_message"
        || meta["tool_name"] != "session_message"
        || meta["success"] != true
        || call.function.arguments.len() > 128 * 1024
    {
        return None;
    }
    let args = unique_json(&call.function.arguments).ok()?;
    if args["action"] == "list_targets" {
        return Some(Action::Lookup);
    }
    if args["scope"] != "current_user"
        || args["target_session_id"] != peer
        || args["delivery_intent"] != "trigger_turn"
        || args["message"].as_str()?.trim().is_empty()
        || receipt.content.len() > 4096
    {
        return None;
    }
    let operation = SessionMessageId::parse(args["operation_id"].as_str()?).ok()?;
    let id = session_peer_message_id(
        &route.child.id,
        route.child.created_at,
        peer,
        route.peer_birth,
        operation.as_str(),
    )
    .to_string();
    let r = unique_json(&receipt.content).ok()?;
    if r["accepted"] != true
        || r["admitted"] != true
        || r["message_id"] != id.as_str()
        || r["replayed"] == true
        || r["inbox_generation"].as_u64()? == 0
        || r["terminal"] != "not_observed"
        || !r["activation_error"].is_null()
        || !matches!(
            r["activation"].as_str()?,
            "active_notified" | "activation_reserved" | "activation_coalesced"
        )
    {
        return None;
    }
    match args["action"].as_str()? {
        "send" if args.get("reply_to").is_none() && args["peer_ref"].is_string() => {
            Some(Action::Send(id))
        }
        "reply" if args.get("peer_ref").is_none() => {
            Some(Action::Reply(id, args["reply_to"].as_str()?.into()))
        }
        _ => None,
    }
}

struct Exchange<'a> {
    peer: String,
    latest: &'a str,
    returns: HashSet<String>,
    followups: HashSet<String>,
    deliveries: HashSet<String>,
}

impl Exchange<'_> {
    // Pending deliveries can still have an activation on an idempotent retry.
    fn replays(&self, before: &[Message]) -> bool {
        !self.deliveries.is_empty()
            && before.iter().any(|m| {
                m.role == Role::Tool
                    && m.content.len() <= 4096
                    && m.metadata_value("tool_name")
                        .is_some_and(|name| name == "session_message")
                    && unique_json(&m.content).is_ok_and(|r| {
                        r["message_id"]
                            .as_str()
                            .is_some_and(|id| self.deliveries.contains(id))
                    })
            })
    }
}

fn final_index(rows: &[Message]) -> Option<usize> {
    rows.iter()
        .rposition(|m| m.role == Role::Assistant && m.tool_calls.as_ref().is_none_or(Vec::is_empty))
}

/// An answer to a parent-assigned lookup must still reach the parent. Only
/// consider a follow-up sent after answering this peer's own question.
fn previous_sends(route: Route<'_>, prefix: &[Message], peer: &str) -> Option<HashSet<String>> {
    let (before, tail) = prefix.split_at(final_index(prefix)?);
    let (boundary, turn) = tail.split_first()?;
    if !intact(boundary)
        || boundary.phase == Some(MessagePhase::Commentary)
        || boundary.content.trim().is_empty()
        || boundary.id.is_empty()
    {
        return None;
    }
    let previous = exchange(route, turn, &mut HashSet::new())?;
    if previous.peer != peer || previous.replays(before) {
        return None;
    }
    // A return and a fresh question may arrive together. Check that older
    // return against its actual send without extending the policy recursively.
    if !previous.returns.is_empty() {
        let earlier = final_index(before).map_or(before, |i| &before[i + 1..]);
        let mut sent = HashSet::new();
        for pair in earlier.windows(2) {
            if let Some(Action::Send(id)) = action(route, &pair[0], &pair[1], peer) {
                if !sent.insert(id) {
                    return None;
                }
            }
        }
        if !previous.returns.is_subset(&sent) {
            return None;
        }
    }
    Some(previous.followups)
}

impl ChildCompletionSource {
    /// Caller has verified the current committed snapshot and its parent, and
    /// observed the preceding seal immediately before reserving this activation.
    pub(crate) fn independent_peer(
        &self,
        child: &Session,
        previous: &Self,
        peer_birth: DateTime<Utc>,
    ) -> Option<String> {
        if self.activation_run_id == previous.activation_run_id
            || self.child_session_id != previous.child_session_id
            || self.child_created_at != previous.child_created_at
            || self.parent_session_id != previous.parent_session_id
            || self.assignment_sha256 != previous.assignment_sha256
            || self.project_id != previous.project_id
        {
            return None;
        }
        let (last, history) = child.messages.split_last()?;
        successful(self, last)?;
        let boundary = history
            .iter()
            .rposition(|m| Some(&m.id) == previous.result_message_id.as_ref())?;
        let (prefix, turn) = history.split_at(boundary);
        let (old, turn) = turn.split_first()?;
        successful(previous, old)?;
        let users = prefix
            .iter()
            .filter(|m| m.role == Role::User)
            .collect::<Vec<_>>();
        let mut ids = HashSet::from([old.id.as_str(), last.id.as_str()]);
        if users.is_empty() || digest(users)? != previous.input_sha256 || old.id == last.id {
            return None;
        }
        let route = Route { child, peer_birth };
        let current = exchange(route, turn, &mut ids)?;
        if prefix.iter().any(|m| ids.contains(m.id.as_str()))
            || current.replays(prefix)
            || child
                .session_inbox_admission()?
                .latest_admitted_id()?
                .as_str()
                != current.latest
            || (!current.returns.is_empty()
                && !current
                    .returns
                    .is_subset(&previous_sends(route, prefix, &current.peer)?))
        {
            return None;
        }
        Some(current.peer)
    }
}

fn exchange<'a>(
    route: Route<'_>,
    mut turn: &'a [Message],
    ids: &mut HashSet<&'a str>,
) -> Option<Exchange<'a>> {
    if turn.first()?.role != Role::User {
        return None;
    }
    let mut peer: Option<String> = None;
    let mut returns = HashSet::new();
    let mut pending = HashSet::new();
    let mut deliveries = HashSet::new();
    let mut calls = HashSet::new();
    let mut answered = false;
    let mut followups = HashSet::new();
    let mut latest = None;
    while let Some((m, rest)) = turn.split_first() {
        if !ids.insert(m.id.as_str()) {
            return None;
        }
        if m.role == Role::User {
            let (session_id, reply_to) = incoming(route, m)?;
            if peer.as_ref().is_some_and(|id| id != &session_id) {
                return None;
            }
            latest = Some(m.id.as_str());
            if let Some(original) = reply_to {
                if !returns.insert(original.to_string()) {
                    return None;
                }
            } else {
                pending.insert(m.id.as_str());
            }
            peer = Some(session_id);
            turn = rest;
        } else {
            let (receipt, tail) = rest.split_first()?;
            if !ids.insert(receipt.id.as_str()) || !calls.insert(receipt.tool_call_id.as_deref()?) {
                return None;
            }
            let id = match action(route, m, receipt, peer.as_deref()?)? {
                Action::Lookup => None,
                Action::Send(id) => {
                    if answered && pending.is_empty() {
                        followups.insert(id.clone());
                    }
                    Some(id)
                }
                Action::Reply(id, to) if pending.remove(to.as_str()) => {
                    answered = true;
                    Some(id)
                }
                _ => return None,
            };
            if id.is_some_and(|id| !deliveries.insert(id)) {
                return None;
            }
            turn = tail;
        }
    }
    if !pending.is_empty() || !returns.is_disjoint(&deliveries) {
        return None;
    }
    Some(Exchange {
        peer: peer?,
        latest: latest?,
        returns,
        followups,
        deliveries,
    })
}

#[cfg(test)]
mod tests;
