//! Once the first few decisions have produced local evidence, the model
//! can assess whether the remaining work has independent branches.
use super::{AgentLoopConfig, CapabilityLoadingMode, PreparedContext, Role, Session, ToolSchema};
use crate::runtime::runner::session_setup::capabilities;
use std::collections::HashSet;

pub(super) fn advisory(
    session: &Session,
    config: &AgentLoopConfig,
    context: &PreparedContext,
    eligible: &[ToolSchema],
    wire: &[ToolSchema],
    mode: CapabilityLoadingMode,
) -> Option<String> {
    // The session checkpoint may lag a round. Use the live counters shared
    // by every refit. Leave room for a chat, a follow-up and a final answer.
    let (round, calls) = config.tool_projection_usage;
    if round != 3
        || calls < 3
        || !(session.root_orchestration_prompt_enabled()
            || session.root_orchestration_only_enabled())
        || !crate::session_app::child_session::shared_brief::ordinary_root(session)
        || !session.supports_chat_team()
        || !session.allows_model_tool_execution("SubAgent")
        // Hitting the cumulative spawn cap transitions immediately to summary.
        || config.run_budget.max_subagents.is_some_and(|n| n <= 1)
        || config.run_budget.max_rounds.is_some_and(|n| round + 2 >= n)
        || config
            .run_budget
            .max_tool_calls
            .is_some_and(|n| calls.saturating_add(2) >= n)
        || session.task_list.is_some()
        || config.active_goal().is_some()
        || config.effective_counted_loop().is_some()
        || config.loop_control.is_some()
        || config.paced_loop_turn.is_some()
        || config.guardian_active()
        || config.features_final_evidence_check
        || config.host_gold_run.is_some()
        || !config.prior_team.is_empty()
        || session.has_runtime_wait()
        || session.has_pending_question()
        || session.has_pending_injected_messages()
        || session
            .agent_runtime_state
            .as_ref()
            .is_some_and(|s| s.round.total_subagents_spawned != 0)
        || context.truncation_occurred
    {
        return None;
    }
    let receipt = crate::runtime::managers::lifecycle::root_human_input_receipt(config, session)?;
    let cursor = session.session_inbox_admission()?;
    let tail = &session.messages[session.messages.len().saturating_sub(96)..];
    let start = tail.iter().rposition(|m| m.id == receipt.id.as_str())?;
    let turn = &tail[start..];
    let (input, rows) = turn.split_first()?;
    if cursor.latest_admitted_id() != Some(&receipt.id)
        || cursor.last_observed_sequence != receipt.generation
        || cursor.last_admitted_sequence != receipt.generation
        || !super::super::continuity::admitted_user(session, input)
        || turn
            .iter()
            .any(|m| m.compressed || m.compression_level != 0 || m.compressed_by_event_id.is_some())
        || !context.messages.ends_with(turn)
        || !local_progress(rows, calls)
    {
        return None;
    }
    capabilities::input_ownership_advisory(session, config, eligible, wire, mode)?;
    Some("[Work split] If independent checks remain, use authorized SubAgent chat within budget while you work on another. Respect user limits. Share existing evidence and avoid duplicate work.".into())
}

// A successful tool receipt need not mean a command exited zero. Use request
// diversity only as a scheduling clue. Never interpret
// shell text, infer independence from paths, or echo arguments in the hint.
pub(super) fn local_progress(mut rows: &[bamboo_domain::Message], calls: u32) -> bool {
    let mut distinct = HashSet::new();
    let mut ids = HashSet::new();
    while let Some((request, rest)) = rows.split_first() {
        let batch = request.tool_calls.as_deref().unwrap_or_default();
        if request.role != Role::Assistant
            || !super::team_timing::bounded(request)
            || batch.is_empty()
            || batch.len() > rest.len()
        {
            return false;
        }
        let (results, next) = rest.split_at(batch.len());
        rows = next;
        for (call, result) in batch.iter().zip(results) {
            let name = call.function.name.as_str();
            if !matches!(name, "Read" | "Grep" | "Glob" | "exec_command")
                || call.id.is_empty()
                || !ids.insert(&call.id)
                || result.role != Role::Tool
                || result.tool_call_id.as_deref() != Some(&call.id)
                || result.metadata_value("tool_name").is_none_or(|n| n != name)
            {
                return false;
            }
            if result.tool_success == Some(true)
                && result.metadata_value("success").is_some_and(|s| s == true)
            {
                distinct.insert((name, call.function.arguments.as_str()));
            }
        }
    }
    ids.len() == calls as usize && distinct.len() >= 3
}
