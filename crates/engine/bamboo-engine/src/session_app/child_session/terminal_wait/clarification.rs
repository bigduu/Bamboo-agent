//! Both direct-parent clarification records are User rows. Bridge just
//! that boundary for an explicitly named worker, without expanding the
//! scope used for discovery, read attribution or delivery deduplication.
use super::{complete, launch, receipt, Launch, Role, Session, HISTORY};
use bamboo_domain::{ParentQuestionOutcome, ParentQuestionResolution, SessionMessageId, ToolCall};
use serde_json::{json, Value};

fn args(call: &ToolCall) -> Option<Value> {
    if call.function.name != "SubAgent"
        || call.id.is_empty()
        || call.function.arguments.len() > 64 * 1024
    {
        return None;
    }
    super::result_projection::unique_json(&call.function.arguments).ok()
}

// Only a single ask, optionally preceded by a Read in the same batch.
// Further work, reused members and additional input still require inspect.
fn verified_answer(child: &Session, resolved: &ParentQuestionResolution) -> Option<()> {
    let q = &resolved.request;
    let wake = resolved.answer_wake_envelope()?;
    let admission = child.session_inbox_admission()?;
    admission.receipt_for(wake.id.as_str())?;
    let [before @ .., pair, resumed, report] = child.messages.as_slice() else {
        return None;
    };
    if admission.latest_admitted_id()? != &wake.id
        || resumed != &wake.to_provider_message().ok()?
        || report.role != Role::Assistant
        || !complete(report)
        || resumed.created_at > report.created_at
        || pair.id != q.tool_result_message_id
        || pair.created_at != q.asked_at
        || !complete(pair)
    {
        return None;
    }
    // The Child CAS updates only the placeholder text. Bind the exact
    // original Tool occurrence, including its timestamp and metadata.
    let mut original = pair.clone();
    original.content = format!("Clarification needed: {}", q.question);
    if SessionMessageId::stable(
        "direct-parent-question-result-v1",
        &serde_json::to_value(&original).ok()?,
    ) != q.paired_result_digest
    {
        return None;
    }
    let (prefix, batch) = before.split_at(before.iter().position(|m| m.role == Role::Assistant)?);
    let [ask, results @ ..] = batch else {
        return None;
    };
    if prefix.iter().filter(|m| m.role == Role::User).count() != 1
        || prefix
            .iter()
            .any(|m| !matches!(m.role, Role::System | Role::User))
        || before.iter().any(|m| {
            !complete(m)
                || m.id == pair.id
                || m.id == resumed.id
                || m.metadata
                    .as_ref()
                    .is_some_and(|v| v.get("session_message").is_some())
        })
        || ask.created_at > pair.created_at
    {
        return None;
    }
    let call = match (ask.tool_calls.as_deref()?, results) {
        ([ask], []) => ask,
        ([read, ask], [row])
            if read.function.name == "Read"
                && read.id != ask.id
                && row.role == Role::Tool
                && row.tool_call_id.as_ref() == Some(&read.id) =>
        {
            ask
        }
        _ => return None,
    };
    (call.id == q.tool_call_id
        && args(call)? == json!({"intent":"ask_parent","message":q.question}))
    .then_some(())
}

pub(super) fn answered_launch(parent: &Session, child: &Session) -> Option<Launch> {
    if parent.is_project_manager_session()
        || child.messages.len() > HISTORY
        || child.child_launch_generation() != 1
    {
        return None;
    }
    let rows = &parent.messages[parent.messages.len().saturating_sub(HISTORY)..];
    let end = rows.iter().rposition(bamboo_domain::is_new_user_request)?;
    let [prior @ .., request, reply, terminal] = &rows[..=end] else {
        return None;
    };
    let ack = rows.get(end + 1)?;
    let [call] = reply.tool_calls.as_deref()? else {
        return None;
    };
    let id = SessionMessageId::parse(&request.id).ok()?;
    parent.session_inbox_admission()?.receipt_for(id.as_str())?;
    let resolved = ParentQuestionResolution::from_child(parent, child, &id)?;
    let q = &resolved.request;
    let ParentQuestionOutcome::Answer { text } = &resolved.outcome else {
        return None;
    };
    if q.tool_name != "SubAgent"
        || request != &q.envelope().to_provider_message().ok()?
        || terminal != &resolved.terminal_envelope()?.to_provider_message().ok()?
        || !complete(reply)
        || reply.role != Role::Assistant
        || request.created_at > reply.created_at
        || reply.created_at > terminal.created_at
        || terminal.created_at > ack.created_at
        || args(call)? != json!({"intent":"chat","message":text,"reply_to":q.id})
        || ack.tool_call_id.as_ref() != Some(&call.id)
        || ack.metadata.as_ref()?["success"] == false
        || receipt(ack)? != json!({"request_id":q.id,"answer":text,"state":"answer_recorded"})
        || rows
            .iter()
            .filter(|m| m.id == request.id || m.id == terminal.id)
            .count()
            != 2
        || rows
            .iter()
            .filter(|m| m.tool_call_id.as_ref() == Some(&call.id))
            .count()
            != 1
        || rows
            .iter()
            .flat_map(|m| m.tool_calls.iter().flatten())
            .filter(|c| c.id == call.id)
            .count()
            != 1
    {
        return None;
    }
    verified_answer(child, &resolved)?;

    let start = prior
        .iter()
        .rposition(bamboo_domain::is_new_user_request)
        .map_or(0, |i| i + 1);
    let scope = &prior[start..];
    let mut launches = (0..scope.len())
        .filter_map(|i| launch(scope, i))
        .filter(|l| l.id == child.id);
    let original = launches.next()?;
    (launches.next().is_none() && original.role == "worker" && original.received_at <= q.asked_at)
        .then_some(original)
}
