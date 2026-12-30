//! Allocation advice for the first provider decision on a newly admitted
//! human request. Never infer permission or dispatch a tool from input text.
use super::{
    is_interrupted_assistant_output, ordinary_projection_root, AgentLoopConfig,
    CapabilityLoadingMode, MessagePhase, PreparedContext, Role, Session, ToolSchema,
};
use crate::runtime::runner::session_setup::capabilities;
use crate::session_app::child_session::result_projection::unique_json;
use std::collections::HashSet;

// Only the model can tell whether the inputs are independent or how
// many serial lookups they need. A list of entry points grants no scope.
const READ_ALLOCATION: &str = concat!(
    "Follow user limits and assignments. Keep one-batch Reads local. ",
    "Use authorized SubAgent chat within budget only when savings exceed handoff and recheck costs. ",
    "Choose one independent chain you can use without retracing. ",
    "Reuse a suitable member. Give its entry and exact reply fields.",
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
        || session.conversation_summary.is_some()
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
        || !context.compressed_message_ids.is_empty()
        || !ordinary_projection_root(session, config)
    {
        return None;
    }
    let (input, before) = session.messages.split_last()?;
    if !bamboo_domain::is_new_user_request(input)
        || input.compressed
        || input.compression_level != 0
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
    if initial {
        if cursor.len() != 1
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
    if !initial && entries.is_none() {
        return None;
    }
    // Reuse the same live capability and wire checks on every refit.
    let generic = capabilities::input_ownership_advisory(session, config, eligible, wire, mode)?;
    Some(match entries {
        None => generic,
        Some(paths) if !initial && covered_locally(session, before, paths.len()) => {
            LOCAL_ALLOCATION.into()
        }
        Some(_) => READ_ALLOCATION.into(),
    })
}

// Only the immediately preceding, comparable request can temper the
// recommendation. Reading all of its entries locally (including after
// dispatch) suggests a split may duplicate work. It says nothing about
// permissions, content freshness or the cost of today's task.
pub(super) fn covered_locally(session: &Session, before: &[super::Message], width: usize) -> bool {
    let tail = &before[before.len().saturating_sub(96)..];
    let Some(start) = tail.iter().rposition(bamboo_domain::is_new_user_request) else {
        return false;
    };
    let rows = &tail[start..];
    let input = &rows[0];
    let Some(mut needed) = separate_entries(&input.content) else {
        return false;
    };
    if needed.len() != width
        || rows.iter().any(|m| {
            !super::team_timing::bounded(m)
                || m.compressed
                || m.compression_level != 0
                || m.compressed_by_event_id.is_some()
        })
        || !super::super::continuity::admitted_user(session, input)
        || session
            .session_inbox_admission()
            .and_then(|inbox| inbox.receipt_for(&input.id))
            .is_none()
    {
        return false;
    }
    let mut ids = HashSet::new();
    for (i, row) in rows.iter().enumerate() {
        if row.role != Role::Assistant {
            continue;
        }
        for (n, call) in row.tool_calls.iter().flatten().enumerate() {
            if !ids.insert(&call.id) {
                return false;
            }
            if call.function.name != "Read" || call.id.is_empty() || call.tool_type != "function" {
                continue;
            }
            let Some(receipt) = rows.get(i + 1 + n) else {
                continue;
            };
            if receipt.role != Role::Tool
                || receipt.tool_call_id.as_deref() != Some(&call.id)
                || receipt.tool_success != Some(true)
                || !receipt
                    .metadata
                    .as_ref()
                    .is_some_and(|m| m["tool_name"] == "Read" && m["success"] == true)
            {
                continue;
            }
            let Ok(args) = unique_json(&call.function.arguments) else {
                continue;
            };
            if let Some(path) = args["file_path"].as_str() {
                needed.remove(path);
            }
        }
    }
    needed.is_empty()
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
