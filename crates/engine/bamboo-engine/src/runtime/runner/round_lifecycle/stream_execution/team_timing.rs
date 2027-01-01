//! Optional final provider IR observations (`RUST_LOG=bamboo.team_timing=debug`).
//! Join request and completed response by the existing random model call UUID.
//! Ignore both sides if either event is missing or has known=false. Counts
//! cover only the bounded tail, from the latest admitted human input, except
//! history (earlier full notices). Other results flag alternate evidence
//! paths such as inspect and wait, never proof of a complete report.
//! A mixed reply is one decision regardless of call order. `after_chat` only
//! describes transcript order for the same actor. An earlier assignment's
//! report can arrive late. Never infer file identity, delivery, or adoption.
use super::{
    ordinary_projection_root, team_outcome, AgentLoopConfig, PromptIR, Role, SegmentRole, Session,
};
use crate::session_app::{
    child_completion_coordinator::{admitted_child_report, compact_read_notice},
    child_session::result_projection::{unique_json, MAX_CHILD_RESULT_BYTES},
};
use bamboo_domain::{Message, ToolCall};
use std::collections::{HashMap, HashSet};

const TARGET: &str = "bamboo.team_timing";
const WINDOW: usize = 96;
const MAX_CALLS: usize = 32;
const MAX_BYTES: usize = 64 * 1024;

#[derive(Default)]
pub(super) struct Snapshot {
    known: bool,
    prior_replies: usize,
    chat_receipts: usize,
    reads_ok: usize,
    reports: usize,
    after_chat: usize,
    history: usize,
    other_results: usize,
}

enum Action {
    Read,
    Chat,
    Wait,
    Inspect,
    Other,
}

// Check aggregate size for every tool before comparing or decoding either side.
fn bounded_calls(calls: &[ToolCall]) -> bool {
    calls.len() <= MAX_CALLS
        && calls
            .iter()
            .try_fold(MAX_BYTES, |left, call| {
                [
                    call.id.len(),
                    call.tool_type.len(),
                    call.function.name.len(),
                    call.function.arguments.len(),
                ]
                .into_iter()
                .try_fold(left, usize::checked_sub)
            })
            .is_some()
}

pub(super) fn bounded(row: &Message) -> bool {
    row.content.len() <= MAX_BYTES
        && row.content_parts.as_ref().is_none_or(Vec::is_empty)
        && row
            .tool_call_id
            .as_ref()
            .is_none_or(|id| id.len() <= MAX_BYTES)
        && bounded_calls(row.tool_calls.as_deref().unwrap_or_default())
}

fn action(call: &ToolCall) -> Option<Action> {
    if call.function.name == "Read" {
        return Some(Action::Read);
    }
    if call.function.name != "SubAgent" {
        return Some(Action::Other);
    }
    let args = unique_json(&call.function.arguments).ok()?;
    let fields = args.as_object()?;
    if fields.contains_key("action") {
        return None;
    }
    Some(match fields.get("intent") {
        Some(v) if v == "wait" => Action::Wait,
        Some(v) if v == "inspect" => Action::Inspect,
        Some(v) if v == "control" || v == "ask_parent" => Action::Other,
        Some(v) if v != "chat" => return None,
        _ if args["reply_to"].is_null() || args["reply_to"] == "" => {
            args["message"].as_str().filter(|s| !s.trim().is_empty())?;
            Action::Chat
        }
        _ => Action::Other,
    })
}

pub(super) fn capture(
    session: &Session,
    config: &AgentLoopConfig,
    ir: &PromptIR,
) -> Option<Snapshot> {
    (tracing::enabled!(target: TARGET, tracing::Level::DEBUG)
        && ordinary_projection_root(session, config))
    .then(|| measure(session, ir).unwrap_or_default())
}

// Bound work even on long sessions. An absent/modified current turn, a
// continuation delta or ambiguous correlation cannot establish zero results.
pub(super) fn measure(session: &Session, ir: &PromptIR) -> Option<Snapshot> {
    if ir.continuation.is_some() {
        return None;
    }
    let tail = |n: usize| n.saturating_sub(WINDOW);
    let rows = &session.messages[tail(session.messages.len())..];
    let start = rows.iter().rposition(bamboo_domain::is_new_user_request)?;
    let input = &rows[start];
    if !bounded(input)
        || input.id.len() > MAX_BYTES
        || !session.session_inbox_admission()?.contains_str(&input.id)
        || !super::super::continuity::admitted_user(session, input)
    {
        return None;
    }
    let wire = ir.run(SegmentRole::ModelTranscript);
    let wire = &wire[tail(wire.len())..];
    let mut visible = HashMap::new();
    for (i, row) in wire.iter().enumerate() {
        if row.id.len() > MAX_BYTES || visible.insert(&row.id, (i, row)).is_some() {
            return None;
        }
    }
    let mut seen = HashSet::new();
    let mut actors = HashSet::new();
    let mut pending = HashMap::new();
    let mut prior = None;
    let mut sample = Snapshot::default();
    for (i, row) in rows.iter().enumerate() {
        if row.id.len() > MAX_BYTES || !seen.insert(&row.id) {
            return None;
        }
        if i < start && (!team_outcome(row) || !visible.contains_key(&row.id)) {
            continue;
        }
        let &(index, shown) = visible.get(&row.id)?;
        if !bounded(row)
            || !bounded(shown)
            || prior.is_some_and(|last| last >= index)
            || row.role != shown.role
            || row.tool_calls != shown.tool_calls
            || row.tool_call_id != shown.tool_call_id
            || row.compressed
            || row.compressed_by_event_id.is_some()
            || row.compression_level != 0
            || (row.content != shown.content
                && (!team_outcome(row)
                    || compact_read_notice(session, row).as_ref() != Some(&shown.content)))
        {
            return None;
        }
        prior = Some(index);
        if team_outcome(row) {
            let (actor, complete) = admitted_child_report(session, row)?;
            if complete {
                if i < start {
                    sample.history += 1;
                } else {
                    sample.reports += 1;
                    sample.after_chat += usize::from(actors.contains(&actor));
                }
            } else if i > start {
                sample.other_results += 1;
            }
        } else if row.role == Role::Assistant {
            sample.prior_replies += 1;
            let calls = row.tool_calls.as_deref().unwrap_or_default();
            if !pending.is_empty() {
                return None;
            }
            for call in calls {
                if call.id.is_empty() || pending.insert(call.id.as_str(), action(call)?).is_some() {
                    return None;
                }
            }
        } else if row.role == Role::Tool {
            let kind = pending.remove(row.tool_call_id.as_deref()?)?;
            if matches!(kind, Action::Other) || !row.tool_success? {
                continue;
            }
            let meta = row.metadata.as_ref()?;
            let read = matches!(kind, Action::Read);
            if meta["success"] != true
                || meta["tool_name"] != (if read { "Read" } else { "SubAgent" })
            {
                return None;
            }
            if read {
                sample.reads_ok += 1;
                continue;
            }
            if row.content.len() > MAX_CHILD_RESULT_BYTES {
                return None;
            }
            let receipt = unique_json(&row.content).ok()?;
            match kind {
                Action::Chat => {
                    let actor = receipt["actor_id"].as_str()?;
                    bamboo_domain::validate_supervisor_target_id(actor).ok()?;
                    let followup = matches!(
                        receipt["observed_status"].as_str(),
                        Some("queued" | "message_queued" | "message_delivered_live")
                    ) && receipt["delivery_message_id"]
                        .as_str()
                        .is_some_and(|id| !id.is_empty());
                    if receipt["observed_status"] != "running_in_background" && !followup {
                        return None;
                    }
                    actors.insert(actor.to_owned());
                    sample.chat_receipts += 1;
                }
                Action::Wait if receipt["results"].is_array() => sample.other_results += 1,
                Action::Inspect => sample.other_results += 1,
                _ => {}
            }
        }
    }
    sample.known = pending.is_empty()
        && wire
            .iter()
            .filter(|m| team_outcome(m))
            .all(|m| seen.contains(&m.id));
    sample.known.then_some(sample)
}

impl Snapshot {
    pub(super) fn request(&self, id: uuid::Uuid) {
        tracing::debug!(target: TARGET, parent: None, call_id = %id, known = self.known,
            prior_replies = self.prior_replies, chat_receipts = self.chat_receipts,
            reads_ok = self.reads_ok, reports = self.reports, after_chat = self.after_chat,
            history = self.history, other_results = self.other_results, "team_request");
    }
}

pub(super) fn reply(id: uuid::Uuid, calls: &[ToolCall], rejected: bool) {
    let (mut reads, mut chats, mut waits) = (0, 0, 0);
    let mut known = !rejected && bounded_calls(calls);
    for call in if known { calls } else { &[] } {
        match action(call) {
            Some(Action::Read) => reads += 1,
            Some(Action::Chat) => chats += 1,
            Some(Action::Wait) => waits += 1,
            Some(_) => {}
            None => known = false,
        }
    }
    tracing::debug!(target: TARGET, parent: None, call_id = %id, known, reads, chats, waits,
        mixed = reads > 0 && chats > 0, "team_reply");
}
