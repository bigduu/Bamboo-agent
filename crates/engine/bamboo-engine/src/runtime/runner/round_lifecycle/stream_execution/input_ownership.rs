//! Allocation advice for the first provider decision on a newly admitted
//! human request. Never infer permission or dispatch a tool from input text.
use super::{
    is_interrupted_assistant_output, ordinary_projection_root, AgentLoopConfig,
    CapabilityLoadingMode, MessagePhase, PreparedContext, Role, Session, ToolSchema,
};
use crate::runtime::runner::session_setup::capabilities;
use crate::session_app::child_session::result_projection::unique_json;
use std::collections::HashSet;
use std::path::PathBuf;

// Entry points describe the work. They say nothing about independence,
// handoff cost, or permission to act.
const COST_ALLOCATION: &str = concat!(
    "Follow user limits and assignments. Batch independent Reads locally. ",
    "Use authorized delegation within budget when requested or when savings exceed handoff and recheck costs. ",
    "Give the owner the scope and exact reply fields.",
);
const SERIAL_ALLOCATION: &str = concat!(
    "[Work split] The previous checks used serial Reads. Follow user limits and assignments. ",
    "If independent work justifies the cost, use authorized SubAgent chat within budget. ",
    "Reuse a suitable member. Pass scope, entry and exact reply fields. Request only those fields or a blocker. ",
    "Work on a separate chain. Check gaps or conflicts.",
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
            || reply.has_tool_calls()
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
    let serial = !initial
        && !archived
        && matches!(serial_followups(session, context, paths.len()), Some(2..));
    Some(
        if serial {
            SERIAL_ALLOCATION
        } else {
            COST_ALLOCATION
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

// A run of individual lookups after the entry points is evidence of
// serial effort. Interleaving the entries and their dependencies or batching
// the follow-ups makes that estimate ambiguous. Never read an older turn
// to replace missing evidence in the most recent one.
pub(super) fn serial_followups(
    session: &Session,
    context: &PreparedContext,
    width: usize,
) -> Option<usize> {
    let (current, before) = session.messages.split_last()?;
    let tail = &before[before.len().saturating_sub(96)..];
    let start = tail.iter().rposition(bamboo_domain::is_new_user_request)?;
    let turn = &tail[start..];
    let (input, rows) = turn.split_first()?;
    let mut needed = separate_entries(&input.content)?;
    let (answer, mut rows) = rows.split_last()?;
    let cursor = session.session_inbox_admission()?;
    let receipt = cursor.receipt_for(&input.id)?;
    if needed.len() != width
        || !cursor
            .admissions_since(&receipt.id)
            .map(|r| r.id.as_str())
            .eq([input.id.as_str(), current.id.as_str()])
        || answer.role != Role::Assistant
        || answer.content.trim().is_empty()
        || answer.phase == Some(MessagePhase::Commentary)
        || answer.has_tool_calls()
        || turn.iter().any(|m| {
            !super::team_timing::bounded(m)
                || m.compressed
                || m.compression_level != 0
                || m.compressed_by_event_id.is_some()
        })
        || !context.messages.split_last()?.1.ends_with(turn)
        || !super::super::continuity::admitted_user(session, input)
    {
        return None;
    }
    let mut ids = HashSet::new();
    let mut paths = HashSet::new();
    let mut followups = 0;
    while let Some((request, rest)) = rows.split_first() {
        let calls = request.tool_calls.as_deref()?;
        if request.role != Role::Assistant || calls.is_empty() || calls.len() > rest.len() {
            return None;
        }
        let after_entries = needed.is_empty();
        if after_entries {
            if calls.len() != 1 {
                return None;
            }
            followups += 1;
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
                || meta["tool_name"] != "Read"
                || meta["success"] != true
            {
                return None;
            }
            let path = full_read_target(&call.function.arguments, receipt)?;
            if (!after_entries && !needed.remove(path.as_str()))
                || !paths.insert(PathBuf::from(path))
            {
                return None;
            }
        }
    }
    needed.is_empty().then_some(followups)
}

// A successful Read can also be a range, a listing or an omitted result.
// Restrict this scheduling clue to complete-looking text on file-like paths.
// PathBuf compares components (including redundant separators and interior
// dots) without touching the filesystem. This never proves file identity.
fn full_read_target(arguments: &str, receipt: &super::Message) -> Option<String> {
    let args = unique_json(arguments).ok()?;
    let path = args["file_path"].as_str()?;
    (args
        .as_object()?
        .keys()
        .all(|k| matches!(k.as_str(), "file_path" | "offset" | "limit"))
        && args["limit"].is_null()
        && (args["offset"].is_null() || args["offset"] == 0)
        && path.trim() == path
        && file_reference(path) == Some(path)
        && !receipt.content.trim().is_empty()
        && receipt.content != "[Binary file omitted]"
        && receipt.content_parts.as_ref().is_none_or(Vec::is_empty)
        && !receipt.content.lines().any(|line| {
            line.starts_with("[TRUNCATED]") || line.starts_with("[... tool output truncated:")
        }))
    .then(|| path.to_owned())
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
