//! A wait can lose the race with a committed answer before the related
//! notification reaches the Parent. Observe it as an ordinary read only.
//! Neither the Inbox nor the coordinator's delivery state is changed.
use super::result_projection::SHORT_ANSWER_BYTES as ANSWER_BYTES;
use super::{result_projection, ChildSessionPort};
use crate::runtime::execution::ChildCompletionSource;
use bamboo_domain::{
    Message, Role, Session, SessionCallerReference, SessionMessageBody, SessionMessageEnvelope,
    SessionMessageSource,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

const MAX_TARGETS: usize = 4;
const HISTORY: usize = 64;

mod clarification;
#[cfg(test)]
mod tests;

struct Launch {
    id: String,
    assignment: ReadAssignment,
    role: String,
    called_at: chrono::DateTime<chrono::Utc>,
    received_at: chrono::DateTime<chrono::Utc>,
}

impl Launch {
    fn matches(&self, child: &Session) -> bool {
        self.id == child.id
            && self.called_at <= child.created_at
            && child.subagent_type().as_ref() == Some(&self.role)
            && child.created_at <= self.received_at
            && child.metadata.get("assignment_prompt") == Some(&self.assignment.message)
            && child.child_launch_generation() == 1
            && !child.is_child_launch_cancelled(1)
            && !child.has_runtime_wait()
            && child.last_run_error().is_none()
    }
}

pub(super) struct ReadAssignment {
    pub(super) message: String,
    pub(super) position: Option<(usize, usize)>,
}

/// Associate a Read with the parent's actual dispatch, never the order of
/// replies or the member's account of the task. Once a member has accepted
/// inbox input, its original launch is no longer proof of the assignment.
pub(super) fn read_assignment(parent: &Session, child: &Session) -> Option<ReadAssignment> {
    assignment(parent, child, false)
}

pub(super) fn assignment(
    parent: &Session,
    child: &Session,
    before_answer: bool,
) -> Option<ReadAssignment> {
    let messages = current_request(parent);
    if let Some(id) = child
        .session_inbox_admission()
        .and_then(|state| state.latest_admitted_id())
    {
        return admitted_assignment(parent, child, messages, id, before_answer);
    }
    if child.messages.iter().rev().take(HISTORY).any(|m| {
        m.metadata
            .as_ref()
            .is_some_and(|meta| meta.get("session_message").is_some())
    }) {
        return None;
    }
    let mut matches = (0..messages.len())
        .rev()
        .filter_map(|i| launch(messages, i))
        .filter(|l| l.id == child.id);
    let first = matches.next()?;
    if matches.next().is_some() || !first.matches(child) {
        return None;
    }
    Some(first.assignment)
}

fn admitted_assignment(
    parent: &Session,
    child: &Session,
    messages: &[Message],
    id: &bamboo_domain::SessionMessageId,
    before_answer: bool,
) -> Option<ReadAssignment> {
    let history = if before_answer {
        child.messages.as_slice()
    } else {
        child.messages.split_last()?.1
    };
    // A range Read can be followed by a complete Read during the same
    // assignment. Walk back only across adjacent, matched Read exchanges.
    // Never use an older inbox item across steering or a different tool.
    let mut tail = history;
    let mut count = 0;
    while let [rest @ .., request, receipt] = tail {
        if receipt.id == id.as_str() {
            break;
        }
        let Some([call]) = request.tool_calls.as_deref() else {
            return None;
        };
        if count >= 2
            || (count > 0 && !super::delivery::requires_full_read(parent))
            || request.role != Role::Assistant
            || call.function.name != "Read"
            || call.id.is_empty()
            || receipt.role != Role::Tool
            || receipt.tool_call_id.as_ref() != Some(&call.id)
            || !complete(request)
            || !complete(receipt)
            || request.created_at > receipt.created_at
        {
            return None;
        }
        count += 1;
        tail = rest;
    }
    if !before_answer && count == 0 {
        return None;
    }
    match_admitted(
        parent,
        child,
        messages,
        id,
        tail.last()?,
        &history[tail.len()..],
    )
}

/// Match an already checked contiguous group of Reads to the immediately
/// preceding input. Only a fresh launch can use the original assignment.
pub(super) fn batch_assignment(
    parent: &Session,
    child: &Session,
    before: &[Message],
    initial: impl FnOnce() -> Option<String>,
) -> Option<ReadAssignment> {
    let (input, earlier) = before.split_last()?;
    if input.role != Role::User || !complete(input) {
        return None;
    }
    // A new dispatch can already be queued while the explorer is sealing
    // the preceding answer. Do not apply that batch to the next assignment.
    let messages = current_request(parent);
    let queued = messages
        .iter()
        .rev()
        .filter_map(receipt)
        .find(|r| r["actor_id"] == child.id && !r["delivery_message_id"].is_null());
    if let Some(id) = child
        .session_inbox_admission()
        .and_then(|s| s.latest_admitted_id())
    {
        if queued?["delivery_message_id"] != id.as_str() {
            return None;
        }
        return match_admitted(
            parent,
            child,
            messages,
            id,
            input,
            &child.messages[before.len()..],
        );
    }
    if queued.is_some()
        || input.content != initial()?
        || earlier.iter().any(|m| m.role != Role::System)
    {
        return None;
    }
    read_assignment(parent, child)
}

fn match_admitted(
    parent: &Session,
    child: &Session,
    messages: &[Message],
    id: &bamboo_domain::SessionMessageId,
    input: &Message,
    subsequent: &[Message],
) -> Option<ReadAssignment> {
    if input.id != id.as_str() || !complete(input) {
        return None;
    }
    let peer: SessionMessageEnvelope =
        serde_json::from_value(input.metadata.as_ref()?["session_message"].clone()).ok()?;
    if peer.kind != bamboo_domain::SessionMessageKind::PeerMessage
        || !matches!(&peer.source, SessionMessageSource::Session { session_id } if session_id == &parent.id)
        || peer.target_session_id != child.id
        || peer.thread_id.is_some()
        || subsequent.iter().any(|m| m.created_at < peer.created_at)
        || !bamboo_domain::is_matching_session_message(input, &peer)
        || !matches!(&peer.body, SessionMessageBody::Content(body) if body.text == input.content && body.parts.is_empty() && body.skill_request.is_none())
    {
        return None;
    }
    let mut receipts = messages.iter().enumerate().filter(|(_, m)| {
        receipt(m).is_some_and(|r| {
            r["actor_id"] == child.id
                && r["observed_status"] == "queued"
                && r["delivery_message_id"] == input.id
        })
    });
    let (i, reply) = receipts.next()?;
    let call = chat_call(messages, i)?;
    let target = call.args["target"].as_str()?;
    // The resolved ActorId and exact inbox ID come from the Host receipt,
    // including for a prior/... address. Never resolve it again here.
    if receipts.next().is_some()
        || child.created_at > call.called_at
        || call.called_at > peer.created_at
        || peer.created_at > reply.created_at
        || call.args.get("role").is_some()
        || !(target == child.id || prior_address(target))
        || call.assignment.message != input.content
    {
        return None;
    }
    Some(call.assignment)
}

fn prior_address(target: &str) -> bool {
    target.strip_prefix("prior/").is_some_and(|s| {
        s.len() == 16
            && s.bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    })
}

fn complete(message: &Message) -> bool {
    !message.compressed
        && message.compressed_by_event_id.is_none()
        && message.compression_level == 0
}

fn receipt(message: &Message) -> Option<Value> {
    if message.role != Role::Tool
        || message.tool_success != Some(true)
        || message.metadata.as_ref()?["tool_name"] != "SubAgent"
        || !complete(message)
        || message.content.len() > super::MAX_CHILD_RESULT_BYTES
    {
        return None;
    }
    result_projection::unique_json(&message.content).ok()
}

// A compact chat receipt, never a child-supplied ID or a rendered notice,
// selects a candidate. The receipt itself grants no inspection authority.
fn launch(messages: &[Message], index: usize) -> Option<Launch> {
    let reply = &messages[index];
    let result = receipt(reply)?;
    let id = result["actor_id"].as_str()?;
    if result["observed_status"] != "running_in_background"
        || id.len() > 128
        || bamboo_domain::validate_supervisor_target_id(id).is_err()
    {
        return None;
    }
    let call = chat_call(messages, index)?;
    if call.args.get("target").is_some() {
        return None;
    }
    Some(Launch {
        id: id.into(),
        assignment: call.assignment,
        role: call.args["role"].as_str().unwrap_or("worker").into(),
        called_at: call.called_at,
        received_at: reply.created_at,
    })
}

/// Only successful local SubAgent receipts can advance the declared plan.
/// A short inline result can win the race against its Inbox notification.
pub(super) enum ReviewReceipt {
    Dispatch(String, String, bool),
    Wait(Vec<(String, String)>),
}

pub(super) fn review_receipt(messages: &[Message], index: usize) -> Option<ReviewReceipt> {
    parse_receipt(messages, index, Purpose::Review)
}

/// An accepted chat can prompt an ownership reminder. It cannot advance
/// an explicit review plan or establish that the assignment is complete.
pub(super) fn handoff_receipt(messages: &[Message], index: usize) -> Option<ReviewReceipt> {
    parse_receipt(messages, index, Purpose::Handoff)
}

enum Purpose {
    Review,
    Handoff,
}

fn parse_receipt(messages: &[Message], index: usize, purpose: Purpose) -> Option<ReviewReceipt> {
    let result = receipt(&messages[index])?;
    let (args, position, assistant) = paired_call(messages, index)?;
    if assistant.created_at > messages[index].created_at {
        return None;
    }
    if result["status"] == "no_active_children" {
        if args["intent"] != "wait" || args.get("until").is_some() || args.get("action").is_some() {
            return None;
        }
        let rows = result["results"].as_array()?;
        if rows.len() > MAX_TARGETS {
            return None;
        }
        let mut replies = Vec::new();
        for row in rows {
            let actor = row["target"].as_str()?;
            let digest = row["child_completion_source_sha256"].as_str();
            if row["status"] == "completed"
                && args["target"]
                    .as_str()
                    .is_none_or(|id| id.is_empty() || id == actor)
                && row["message_id"].as_str().is_some_and(|id| !id.is_empty())
                && row["untrusted_text"]
                    .as_str()
                    .is_some_and(|s| !s.trim().is_empty() && s.len() <= ANSWER_BYTES)
            {
                if let Some(key) = digest.filter(|s| result_projection::lowercase_sha256(s)) {
                    replies.push((actor.to_owned(), key.to_owned()));
                }
            }
        }
        return Some(ReviewReceipt::Wait(replies));
    }
    let actor = result["actor_id"].as_str()?;
    if actor.len() > 128 || bamboo_domain::validate_supervisor_target_id(actor).is_err() {
        return None;
    }
    let call = compact_chat(args, position, assistant)?;
    let followup = match result["observed_status"].as_str()? {
        "running_in_background" if call.args.get("target").is_none() => false,
        "queued" => {
            let target = call.args["target"].as_str()?;
            let delivery = result["delivery_message_id"].as_str()?;
            // The Host resolves a prior address against the current input
            // under the launch lock. Only use its paired ActorId, never the
            // address as an identity. Handoff rows start after that input,
            // with one ordered tool receipt per call in the first batch.
            if target != actor {
                if !matches!(purpose, Purpose::Handoff)
                    || index != position + 1
                    || !prior_address(target)
                    || call.args.get("role").is_some()
                    || bamboo_domain::SessionMessageId::parse(delivery).is_err()
                {
                    return None;
                }
            } else if delivery.is_empty() {
                return None;
            }
            true
        }
        _ => return None,
    };
    Some(ReviewReceipt::Dispatch(
        call.assignment.message,
        actor.to_owned(),
        followup,
    ))
}

struct ChatCall {
    args: Value,
    assignment: ReadAssignment,
    called_at: chrono::DateTime<chrono::Utc>,
}

fn paired_call(messages: &[Message], index: usize) -> Option<(Value, usize, &Message)> {
    let reply = &messages[index];
    let assistant = messages[..index]
        .iter()
        .rev()
        .find(|m| m.role == Role::Assistant)?;
    let call_id = reply.tool_call_id.as_deref().filter(|id| !id.is_empty())?;
    let batch = assistant.tool_calls.as_ref()?;
    let mut calls = batch
        .iter()
        .enumerate()
        .filter(|(_, call)| call.id == call_id);
    let (index, call) = calls.next()?;
    if !complete(assistant)
        || calls.next().is_some()
        || call.function.name != "SubAgent"
        || call.function.arguments.len() > 64 * 1024
    {
        return None;
    }
    Some((
        result_projection::unique_json(&call.function.arguments).ok()?,
        index,
        assistant,
    ))
}

/// The caller bounds this slice from an admitted failure through the next
/// admitted outcome, or the current request tail while still pending.
/// The command has already been authorized and run. It is neither a new
/// assignment nor proof that its replacement finished successfully.
/// None means there has been no control receipt. A rejected or conflicting
/// control terminates this recovery instead of asking for another retry.
pub(super) fn queued_retry(messages: &[Message], actor: &str) -> Option<bool> {
    let (failure, between) = messages.split_first()?;
    let mut controls = between.iter().enumerate().filter_map(|(i, reply)| {
        if reply.role != Role::Tool {
            return None;
        }
        let (args, _, call) = paired_call(between, i)?;
        (args["intent"] == "control").then_some((args, call, reply))
    });
    let (args, call, reply) = controls.next()?;
    Some(
        controls.next().is_none()
            && matches!(call.tool_calls.as_deref(), Some([_]))
            && args["message"].as_str().map(str::trim) == Some("retry")
            && args["target"] == actor
            && args.get("action").is_none()
            && failure.created_at <= call.created_at
            && call.created_at <= reply.created_at
            && messages
                .last()
                .is_some_and(|end| reply.created_at <= end.created_at)
            && receipt(reply).is_some_and(|ack| {
                ack["actor_id"] == actor
                    && ack["observed_status"] == "queued"
                    && ack.get("delivery_message_id").is_none()
            }),
    )
}

/// A successful, single result query after the notices may be a request
/// to retrieve a missed frame. No new work or delegated authority here.
pub(super) fn result_queried(messages: &[Message], member: impl Fn(&str) -> bool) -> Option<()> {
    let [.., request, reply] = messages else {
        return None;
    };
    if request.role != Role::Assistant || request.tool_calls.as_ref()?.len() != 1 {
        return None;
    }
    let result = receipt(reply)?;
    let (args, _, _) = paired_call(messages, messages.len() - 1)?;
    if args.get("action").is_some()
        || args.get("until").is_some()
        || request.created_at > reply.created_at
    {
        return None;
    }
    let target = match args.get("target") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if s.is_empty() => None,
        Some(Value::String(s)) => Some(s.clone()),
        _ => return None,
    };
    match args["intent"].as_str()? {
        "wait"
            if result["status"] == "no_active_children"
                && target.as_deref().is_none_or(&member) =>
        {
            Some(())
        }
        "inspect"
            if args["message"] == "result"
                && target
                    .as_deref()
                    .is_some_and(|actor| member(actor) && result["actor_id"] == actor)
                && result["view"] == "result"
                && result["current_run_final"] == true =>
        {
            Some(())
        }
        _ => None,
    }
}

fn chat_call(messages: &[Message], index: usize) -> Option<ChatCall> {
    let (args, position, assistant) = paired_call(messages, index)?;
    compact_chat(args, position, assistant)
}

fn compact_chat(mut args: Value, index: usize, assistant: &Message) -> Option<ChatCall> {
    let batch = assistant.tool_calls.as_ref()?;
    // Match compact SubAgent routing before testing field presence. Some
    // providers emit null or "" for an unused field. Whitespace is not empty.
    let fields = args.as_object_mut()?;
    for key in ["target", "role", "reply_to"] {
        match fields.get(key) {
            Some(value) if value.is_null() || value == "" => {
                fields.remove(key);
            }
            Some(value) if !value.as_str().is_some_and(|s| s.trim() == s) => return None,
            _ => {}
        }
    }
    if args.get("action").is_some()
        || args.get("reply_to").is_some()
        || args.get("intent").is_some_and(|intent| intent != "chat")
    {
        return None;
    }
    let position = (2..=MAX_TARGETS)
        .contains(&batch.len())
        .then_some((index + 1, batch.len()));
    let Value::String(message) = args.get_mut("message")?.take() else {
        return None;
    };
    Some(ChatCall {
        assignment: ReadAssignment { message, position },
        args,
        called_at: assistant.created_at,
    })
}

/// A scheduling hint only. An unpersisted batch, or one still missing
/// this exact call's result, can justify another storage read. Neither
/// can substitute for a successful launch receipt in `assignment`.
pub(super) fn pending_launch(messages: &[Message], child: &Session) -> bool {
    if messages.is_empty() {
        return true;
    }
    let Some(i) = messages.iter().rposition(|m| m.role == Role::Assistant) else {
        return false;
    };
    let dispatch = &messages[i];
    let replies = &messages[i + 1..];
    let Some(batch) = dispatch.tool_calls.as_deref() else {
        return false;
    };
    complete(dispatch)
        && dispatch.created_at <= child.created_at
        && batch.len() <= MAX_TARGETS
        && replies.iter().all(|m| m.role == Role::Tool)
        && batch.iter().enumerate().any(|(index, call)| {
            !call.id.is_empty()
                && call.function.name == "SubAgent"
                && call.function.arguments.len() <= 64 * 1024
                && !replies
                    .iter()
                    .any(|r| r.tool_call_id.as_ref() == Some(&call.id))
                && result_projection::unique_json(&call.function.arguments)
                    .ok()
                    .and_then(|args| compact_chat(args, index, dispatch))
                    .is_some_and(|chat| {
                        chat.args.get("target").is_none()
                            && Some(chat.args["role"].as_str().unwrap_or("worker"))
                                == child.subagent_type().as_deref()
                            && child.metadata.get("assignment_prompt")
                                == Some(&chat.assignment.message)
                    })
        })
}

fn current_request(parent: &Session) -> &[Message] {
    let messages = &parent.messages[parent.messages.len().saturating_sub(HISTORY)..];
    let start = messages
        .iter()
        .rposition(bamboo_domain::is_new_user_request);
    &messages[start.map_or(0, |i| i + 1)..]
}

fn delivered(parent: &Session, source: &ChildCompletionSource, text: &str) -> bool {
    let Some(id) = source.result_message_id.as_deref() else {
        return false;
    };
    current_request(parent).iter().rev().any(|msg| {
        if !complete(msg) {
            return false;
        }
        if let Some(result) = receipt(msg) {
            return (result["view"] == "result" && result["actor_id"] == source.child_session_id
                && result["available"] == true && result["current_run_final"] == true
                && result["byte_start"] == 0 && result["message_id"] == id
                && result["text"] == text && result["next_cursor"].is_null())
                || result["results"].as_array().is_some_and(|rows| rows.iter().any(|r|
                    r["target"] == source.child_session_id && r["message_id"] == id && r["untrusted_text"] == text));
        }
        if msg.role != Role::User || !parent.session_inbox_admission().is_some_and(|a| a.contains_str(&msg.id)) {
            return false;
        }
        let Some(meta) = &msg.metadata else { return false; };
        if meta["child_final_response_included"] != true {
            return false;
        }
        let Ok(event) = serde_json::from_value::<SessionMessageEnvelope>(meta["session_message"].clone()) else { return false; };
        // Named profiles carry the digest and a typed provider projection
        // instead of duplicating the raw Child result in the Inbox body.
        let typed = source.assignment_sha256.is_some() && meta["child_typed_result_included"] == true
            && serde_json::to_vec(source).is_ok_and(|bytes|
                meta["child_completion_source_sha256"] == hex::encode(Sha256::digest(bytes)));
        event.target_session_id == parent.id
            && matches!(&event.source, SessionMessageSource::Runtime { subsystem } if subsystem == "child_completion_coordinator")
            && matches!(&event.body, SessionMessageBody::ChildOutcome(outcome)
                if outcome.child_session_id == source.child_session_id && outcome.status == "completed"
                    && (typed || (meta["child_completion_source"] == json!(source) && outcome.result.as_deref() == Some(text))))
            && bamboo_domain::is_matching_session_message(msg, &event)
    })
}

fn observation(
    parent: &Session,
    child: &Session,
    launch: Option<&Launch>,
    named: bool,
) -> Option<Value> {
    let status = child.last_run_status()?;
    if !result_projection::observable_member(parent, child)
        || !matches!(
            status.as_str(),
            "completed" | "timeout" | "error" | "cancelled" | "skipped"
        )
    {
        return None;
    }
    if status != "completed" {
        return Some(json!({"target":child.id,"status":status,"inspect":"diagnostics"}));
    }
    let fallback = || Some(json!({"target":child.id,"status":status,"inspect":"result"}));
    let unverified = || {
        Some(json!({"target":child.id,"status":status,"verified":false,"inspect":"diagnostics"}))
    };
    let Some(source) = ChildCompletionSource::from_committed_session(child) else {
        return unverified();
    };
    let Some(text) = source
        .committed_result_text(child)
        .filter(|_| source.matches_parent(child, parent))
    else {
        return unverified();
    };
    // Do not attribute a retry, reused member, replacement lifetime or an
    // updated assignment to the original chat, even if the IDs coincide.
    let answered = if named && launch.is_none() {
        clarification::answered_launch(parent, child)
    } else {
        None
    };
    if !launch
        .or(answered.as_ref())
        .is_some_and(|l| l.matches(child))
    {
        return fallback();
    }
    if delivered(parent, &source, text) {
        return Some(json!({"already_delivered":true}));
    }
    if text.len() > ANSWER_BYTES
        || source
            .result_message_id
            .as_ref()
            .is_none_or(|id| id.len() > 128)
        || !child
            .messages
            .iter()
            .rev()
            .find(|m| m.role == Role::Assistant)
            .is_some_and(|m| {
                result_projection::plain_child_report_message(m)
                    && (source.assignment_sha256.is_none()
                        || result_projection::project_child_message(parent, child, m, Value::Null)
                            ["available"]
                            == true)
            })
    {
        return fallback();
    }
    let mut row = json!({"target":child.id,"status":"completed","message_id":source.result_message_id,"untrusted_text":text});
    if matches!(super::team_review::Review::current(parent), Some(Ok(_))) {
        // Same identity as the coordinator notice. A late copy of this
        // result must never stand in for the new owner's follow-up.
        row["child_completion_source_sha256"] = json!(super::team_review::source_digest(&source)?);
    }
    Some(row)
}

/// Inspect only a bounded set in the current request, or the single named
/// target. Missing visibility, busy actors and changed scope disclose no data.
pub async fn terminal_wait_observations(
    port: &dyn ChildSessionPort,
    parent: &Session,
    target: Option<&str>,
) -> Vec<Value> {
    if !SessionCallerReference::from(parent).is_ordinary_root() {
        return vec![];
    }
    let messages = current_request(parent);
    let mut launches = Vec::new();
    for index in (0..messages.len()).rev() {
        if let Some(l) = launch(messages, index) {
            if target.is_none_or(|t| t == l.id)
                && !launches.iter().any(|old: &Launch| old.id == l.id)
            {
                launches.push(l);
                if launches.len() > MAX_TARGETS {
                    break;
                }
            }
        }
    }
    let mut results = Vec::new();
    let ids = target.map_or_else(
        || {
            launches
                .iter()
                .take(MAX_TARGETS)
                .map(|l| l.id.as_str())
                .collect::<Vec<_>>()
        },
        |id| vec![id],
    );
    let selected = ids.len();
    for id in ids {
        let Ok(child) = port.load_child_for_inspection(&parent.id, id).await else {
            continue;
        };
        if child.id != id
            || port.is_child_running(id).await
            || port.is_child_stop_unconfirmed(&child).await
        {
            continue;
        }
        if let Some(row) = observation(
            parent,
            &child,
            launches.iter().find(|l| l.id == id),
            target.is_some(),
        ) {
            results.push(row);
        }
    }
    if results.len() < selected || launches.len() > MAX_TARGETS {
        results.push(json!({"partial":true}));
    }
    results
}
