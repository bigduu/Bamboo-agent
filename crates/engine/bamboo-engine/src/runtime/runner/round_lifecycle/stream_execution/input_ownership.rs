//! Allocation advice for the first provider decision on a newly admitted
//! human request. Never infer permission or dispatch a tool from input text.
use super::{
    is_interrupted_assistant_output, ordinary_projection_root, AgentLoopConfig,
    CapabilityLoadingMode, MessagePhase, PreparedContext, Role, Session, ToolSchema,
};
use crate::runtime::runner::session_setup::capabilities;

// Only the model can tell whether the inputs are independent or how
// many serial lookups they need. A list of entry points grants no scope.
const READ_ALLOCATION: &str = concat!(
    "Follow user limits and assignments. Keep one-batch Reads local. ",
    "For independent chains needing successive lookups, use authorized SubAgent chat ",
    "within budget to assign one whole chain while you trace another. ",
    "Reuse a suitable member. Give its entry and exact reply fields. ",
    "Keep dependent or cheaper local work together.",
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

    let multiple_inputs = separate_entries(&input.content);
    if !initial && !multiple_inputs {
        return None;
    }
    // Reuse the same live capability and wire checks on every refit.
    let generic = capabilities::input_ownership_advisory(session, config, eligible, wire, mode)?;
    Some(if multiple_inputs {
        READ_ALLOCATION.into()
    } else {
        generic
    })
}

// Separate lines with a single file reference each are candidate entry
// points. A flat list of known inputs can be read together. The model has
// to decide independence, cost and scope. Never echo a path or inspect it.
fn separate_entries(text: &str) -> bool {
    if text.len() > 8192 {
        return false;
    }
    let mut first = None;
    let mut distinct = false;
    for line in text.lines() {
        let mut files = line.split_whitespace().filter_map(file_reference);
        let Some(file) = files.next() else { continue };
        if files.next().is_some() {
            return false;
        }
        distinct |= *first.get_or_insert(file) != file;
    }
    distinct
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
