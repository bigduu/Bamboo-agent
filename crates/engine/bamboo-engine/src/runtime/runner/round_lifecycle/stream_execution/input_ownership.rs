//! Allocation advice for the first provider decision on a newly admitted
//! human request. Never infer permission or dispatch a tool from input text.
use super::{
    is_interrupted_assistant_output, ordinary_projection_root, AgentLoopConfig,
    CapabilityLoadingMode, MessagePhase, PreparedContext, Role, Session, ToolSchema,
};
use crate::runtime::runner::session_setup::capabilities;
use crate::session_app::child_session::result_projection::unique_json;
use std::collections::HashSet;

// A path list is a clue for planning, never permission to read or delegate.
// The model still decides independence, necessity and the final answer.
const READ_ALLOCATION: &str = concat!(
    "[Work split] Follow user limits and assignments. Keep one-batch Reads local. ",
    "For independent multi-step checks, give one whole chain to an authorized SubAgent within budget before reading it. ",
    "Read a different entry in parallel. Reuse a suitable member. Send the goal, entry and exact reply fields.",
);
const SERIAL_ALLOCATION: &str = concat!(
    "[Work split] The previous task took several local Read batches. Follow user limits and assignments. ",
    "If these chains are independent and costly, delegate one now via authorized SubAgent chat within budget. ",
    "Reuse a suitable member. Give its entry and exact reply fields. Work on the other chain, then check gaps or conflicts.",
);
const LOCAL_ALLOCATION: &str = concat!(
    "Follow user limits and assignments. If you need every entry again, batch parallel Reads locally. ",
    "Only split work that saves more than handoff and rechecking cost.",
);

pub(super) fn advisory(
    session: &Session,
    config: &AgentLoopConfig,
    context: &PreparedContext,
    eligible: &[ToolSchema],
    wire: &[ToolSchema],
    mode: CapabilityLoadingMode,
) -> Option<String> {
    if !session.root_orchestration_prompt_enabled()
        || session.task_list.is_some()
        || session.has_runtime_wait()
        || session.has_pending_question()
        || session.has_pending_injected_messages()
        || session.agent_runtime_state.as_ref().is_some_and(|state| {
            state.round.current_round != 0
                || state.round.total_tool_calls != 0
                || state.round.total_subagents_spawned != 0
        })
        || config.active_goal().is_some()
        || config.effective_counted_loop().is_some()
        || config.paced_loop_turn.is_some()
        || context.truncation_occurred
        || !ordinary_projection_root(session, config)
    {
        return None;
    }
    let (input, before) = session.messages.split_last()?;
    if !bamboo_domain::is_new_user_request(input)
        || input.compressed
        || input.compression_level != 0
        || input.compressed_by_event_id.is_some()
        || context.messages.last() != Some(input)
        || !super::super::continuity::admitted_user(session, input)
    {
        return None;
    }
    let cursor = session.session_inbox_admission()?;
    let receipt = crate::runtime::managers::lifecycle::root_human_input_receipt(config, session)?;
    if receipt.id.as_str() != input.id
        || cursor.latest_admitted_id() != Some(&receipt.id)
        || cursor.last_observed_sequence != receipt.generation
        || cursor.last_admitted_sequence != receipt.generation
    {
        return None;
    }
    let initial = receipt.generation == 1;
    let archived =
        session.conversation_summary.is_some() || !context.compressed_message_ids.is_empty();
    if initial {
        if archived
            || cursor.len() != 1
            || !config.prior_team.is_empty()
            || !before.iter().all(|row| row.role == Role::System)
        {
            return None;
        }
    } else {
        // A fresh question after a completed answer can reuse a member.
        // Never interrupt a pending call, a partial answer or a queued turn.
        let reply = before.last()?;
        if cursor.len() < 2
            || reply.role != Role::Assistant
            || reply.compressed
            || reply.compression_level != 0
            || reply.compressed_by_event_id.is_some()
            || (archived && !visible_boundary(context, reply, input))
            || reply.phase == Some(MessagePhase::Commentary)
            || crate::session_app::execute::is_hidden_from_ui(reply)
            || is_interrupted_assistant_output(reply)
            || reply.content.trim().is_empty()
            || reply
                .tool_calls
                .as_ref()
                .is_some_and(|calls| !calls.is_empty())
        {
            return None;
        }
    }

    let entries = separate_entries(&input.content);
    let items = entries.is_none() && separate_items(&input.content);
    if !initial && entries.is_none() && !items {
        return None;
    }
    // Reuse the same live capability and wire checks on every refit.
    let generic = capabilities::input_ownership_advisory(session, config, eligible, wire, mode)?;
    if entries.is_none() && !items {
        return Some(generic);
    }
    // The suggested split needs a chat and a local Read together, then room
    // for a wait/check and delivery. Never reinterpret limits as grants.
    if config.max_tool_calls_per_round < 2
        || config.run_budget.max_tool_calls.is_some_and(|n| n < 3)
        || config.run_budget.max_rounds.is_some_and(|n| n < 3)
    {
        return None;
    }
    let Some(paths) = entries else {
        // A list is a reason to consider a split, never evidence of
        // independent file chains. Keep the conditional, generic advice.
        return Some(generic);
    };
    let prior = (!initial && !archived)
        .then(|| recent_work(session, before, paths.len()))
        .flatten();
    Some(
        match prior {
            Some(RecentWork::OneBatch) => LOCAL_ALLOCATION,
            Some(RecentWork::RepeatedBatches) => SERIAL_ALLOCATION,
            None => READ_ALLOCATION,
        }
        .into(),
    )
}

// Older summaries can coexist with a new, fully visible decision. Never
// mine them for instructions, cost, delegation rights or prior ownership.
fn visible_boundary(
    context: &PreparedContext,
    reply: &super::Message,
    input: &super::Message,
) -> bool {
    matches!(context.messages.as_slice(), [.., previous, current] if previous == reply && current == input)
        && !context
            .compressed_message_ids
            .iter()
            .any(|id| id == &reply.id || id == &input.id)
}

fn separate_items(text: &str) -> bool {
    if text.len() > 8192 || text.contains("```") {
        return false;
    }
    let mut first = None;
    for line in text.lines().map(str::trim) {
        let Some(item) = line
            .strip_prefix("- ")
            .or_else(|| line.strip_prefix("* "))
            .or_else(|| {
                let (number, item) = line.split_once(". ")?;
                (number.len() <= 3
                    && !number.is_empty()
                    && number.bytes().all(|c| c.is_ascii_digit()))
                .then_some(item)
            })
        else {
            continue;
        };
        let item = item.trim();
        if item.is_empty() || item.contains("://") {
            continue;
        }
        if *first.get_or_insert(item) != item {
            return true;
        }
    }
    false
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RecentWork {
    OneBatch,
    RepeatedBatches,
}

// Look only at the preceding comparable, completed human turn. Count distinct
// paths in successful Read batches rather than assuming that covering the
// entry points meant all work could be finished in one batch. Retries,
// partial tool transcripts and delegated work cannot prove a local estimate.
pub(super) fn recent_work(
    session: &Session,
    before: &[super::Message],
    width: usize,
) -> Option<RecentWork> {
    let tail = &before[before.len().saturating_sub(96)..];
    let start = tail.iter().rposition(bamboo_domain::is_new_user_request)?;
    let (input, rows) = tail[start..].split_first()?;
    let mut needed = separate_entries(&input.content)?;
    let (answer, mut rows) = rows.split_last()?;
    if needed.len() != width
        || answer.role != Role::Assistant
        || answer.content.trim().is_empty()
        || answer.phase == Some(MessagePhase::Commentary)
        || answer
            .tool_calls
            .as_ref()
            .is_some_and(|calls| !calls.is_empty())
        || tail[start..].iter().any(|m| {
            !super::team_timing::bounded(m)
                || m.compressed
                || m.compression_level != 0
                || m.compressed_by_event_id.is_some()
        })
        || !super::super::continuity::admitted_user(session, input)
    {
        return None;
    }
    session.session_inbox_admission()?.receipt_for(&input.id)?;
    let mut ids = HashSet::new();
    let mut paths = HashSet::new();
    let mut batches = 0;
    while let Some((request, rest)) = rows.split_first() {
        let calls = request.tool_calls.as_deref()?;
        if request.role != Role::Assistant || calls.is_empty() || calls.len() > rest.len() {
            return None;
        }
        let (receipts, next) = rest.split_at(calls.len());
        rows = next;
        for (call, receipt) in calls.iter().zip(receipts) {
            let meta = receipt.metadata.as_ref()?;
            if call.id.is_empty()
                || !ids.insert(&call.id)
                || call.tool_type != "function"
                || call.function.name != "Read"
                || receipt.role != Role::Tool
                || receipt.tool_call_id.as_deref() != Some(&call.id)
                || receipt.tool_success != Some(true)
                || receipt.content.trim().is_empty()
                || meta["tool_name"] != "Read"
                || meta["success"] != true
            {
                return None;
            }
            let args = unique_json(&call.function.arguments).ok()?;
            let path = args["file_path"].as_str()?;
            if path.trim().is_empty() || !paths.insert(path.to_owned()) {
                return None;
            }
            needed.remove(path);
        }
        batches += 1;
    }
    if !needed.is_empty() {
        return None;
    }
    match batches {
        1 => Some(RecentWork::OneBatch),
        // At least two further batches and two additional inputs. This is
        // evidence of effort only, not of dependencies or independence.
        3.. if paths.len() >= width + 2 => Some(RecentWork::RepeatedBatches),
        _ => None,
    }
}

// Separate lines with a single file reference each are candidate entry
// points. Compare exact strings in memory only. Never echo or resolve them.
fn separate_entries(text: &str) -> Option<HashSet<&str>> {
    if text.len() > 8192 {
        return None;
    }
    let mut entries = HashSet::new();
    for line in text.lines() {
        let mut files = line.split_whitespace().filter_map(file_reference);
        let Some(file) = files.next() else { continue };
        if files.next().is_some() {
            return None;
        }
        entries.insert(file);
    }
    (entries.len() >= 2).then_some(entries)
}

fn file_reference(word: &str) -> Option<&str> {
    let path = word.trim_matches(['"', '\'', '`', '(', ')', ',', ';']);
    if path.contains("://") || path.contains("..") {
        return None;
    }
    let (_, name) = path.rsplit_once(['/', '\\'])?;
    let (stem, ext) = name.rsplit_once('.')?;
    (!stem.is_empty() && !ext.is_empty() && ext.chars().all(char::is_alphanumeric)).then_some(path)
}
