//! Decisions where Root can avoid retracing a delegated branch. Use the
//! current transcript only. A chat receipt is not proof of ongoing work, and
//! a report from a reused actor need not answer its latest assignment.
use super::{
    ordinary_projection_root, team_outcome, team_timing, AgentLoopConfig, Message, PreparedContext,
    Role, Session, ToolSchema,
};
use crate::runtime::managers::lifecycle::ordinary_root_writer;
use crate::session_app::{
    child_completion_coordinator::admitted_child_report,
    child_session::{
        result_projection::{mentions_path, unique_json},
        team_review::{accepted_chat, completion_key},
    },
};
use std::collections::{HashMap, HashSet};

const COMPARE: &str = "[Delta review] Match the unverified reply to its assignment. Combine supported fields with your Read. Only reopen gaps, conflicts, changes or required checks. Never guess paths.";
const REVISITED: &str = "[Delta review] Your Read used a path mentioned in the assignment. Match the unverified reply to this assignment before tracing further. Recheck only gaps, conflicts, changes or required checks. Never guess paths.";
const WINDOW: usize = 96;

const ASSIGNED: &str = "[Input ownership] Keep the goal and acceptance criteria. Leave assigned inputs and links to their owners. Do separate work. Recheck only gaps, conflicts, changes or required checks.";
const OWNER_PENDING: &str = "[Owner pending] No report yet for this assignment. Finish your part. If blocked, use only available waiting options. Save budget for conflicts and required checks. Avoid retracing assigned inputs.";
const DELIVERED: &str = "[Member findings] Match the unverified report to the goal and required fields. Use supported findings directly. Reopen only gaps, conflicts, changes or required checks.";
const AFTER_LOCAL_READ: &str = "[Member findings] Check unverified fields against the assignment. Merge supported findings now. Reopen only gaps, conflicts, changes or required checks on authorized paths from the user or your own Read results. Never guess paths.";

// The Host can resume from a Child outcome without a new Human activation.
// Bind the exact sequence of inbox rows starting at the latest human input,
// including any intervening outcomes. Never reach into another request.
fn current_turn<'a>(session: &'a Session, context: &PreparedContext) -> Option<&'a [Message]> {
    let rows = &session.messages[session.messages.len().saturating_sub(WINDOW)..];
    let start = rows.iter().rposition(bamboo_domain::is_new_user_request)?;
    let turn = &rows[start..];
    let input = &turn[0];
    let cursor = session.session_inbox_admission()?;
    let first = cursor.receipt_for(&input.id)?;
    if cursor.last_observed_sequence != cursor.last_admitted_sequence
        || !turn.iter().all(|row| {
            team_timing::bounded(row)
                && !row.compressed
                && row.compressed_by_event_id.is_none()
                && row.compression_level == 0
        })
        || !context.messages.ends_with(turn)
        || !super::super::continuity::admitted_user(session, input)
        || !cursor
            .admissions_since(&first.id)
            .map(|item| item.id.as_str())
            .eq(turn
                .iter()
                .filter(|r| r.role == Role::User)
                .map(|r| r.id.as_str()))
    {
        return None;
    }
    Some(&turn[1..])
}

// After a report, review the first local batch and the first literal path
// overlap. Never infer which files the member read. The paired tool replies
// have already been checked by advice. Replay only an unbroken Read suffix.
fn delta_review(rows: &[Message], assignment: &str) -> Option<String> {
    let mut batches = 0;
    let mut overlap = false;
    for row in &rows[rows.iter().rposition(team_outcome)? + 1..] {
        match row.role {
            Role::Assistant => {
                let calls = row.tool_calls.as_deref()?;
                if calls.is_empty() || overlap {
                    return None;
                }
                batches += 1;
                for call in calls {
                    if call.function.name != "Read" || call.tool_type != "function" {
                        return None;
                    }
                    let args = unique_json(&call.function.arguments).ok()?;
                    let path = args["file_path"]
                        .as_str()
                        .filter(|p| !p.trim().is_empty())?;
                    overlap |= mentions_path(assignment, path);
                }
            }
            Role::Tool
                if row.tool_success == Some(true)
                    && row.metadata.as_ref()?["success"] == true
                    && !row.content.trim().is_empty() => {}
            _ => return None,
        }
    }
    if overlap {
        Some(REVISITED.into())
    } else {
        (batches == 1).then(|| COMPARE.into())
    }
}

pub(super) fn advice(
    session: &Session,
    config: &AgentLoopConfig,
    context: &PreparedContext,
    wire: &[ToolSchema],
) -> Option<String> {
    let last = session.messages.last()?;
    // Skip cursor and policy work on ordinary local reads.
    let dispatched = last.role == Role::Tool
        && session
            .messages
            .iter()
            .rev()
            .take(33)
            .take_while(|row| row.role == Role::Tool)
            .any(|row| {
                row.metadata
                    .as_ref()
                    .is_some_and(|m| m["tool_name"] == "SubAgent")
            });
    // The first separate Read batch after an accepted chat is also a
    // decision point. Do not add the same reminder to later local batches.
    let progress = !dispatched
        && last.role == Role::Tool
        && last
            .metadata
            .as_ref()
            .is_some_and(|m| m["tool_name"] == "Read")
        && session
            .messages
            .iter()
            .rev()
            .take(WINDOW)
            .find(|m| {
                m.role == Role::User
                    || (m.role == Role::Tool
                        && m.metadata
                            .as_ref()
                            .is_some_and(|v| v["tool_name"] == "SubAgent"))
            })
            .is_some_and(|m| m.role == Role::Tool || team_outcome(m));
    if !(team_outcome(last) || dispatched || progress)
        || !session.root_orchestration_prompt_enabled()
        || session.task_list.is_some()
        || session.has_runtime_wait()
        || session.has_pending_question()
        || session.has_pending_injected_messages()
        || config.active_goal().is_some()
        || config.effective_counted_loop().is_some()
        || config.paced_loop_turn.is_some()
        || context.truncation_occurred
        || !session.allows_model_tool_execution("Read")
        || !wire.iter().any(|tool| tool.function.name == "Read")
        || !ordinary_projection_root(session, config)
    {
        return None;
    }
    ordinary_root_writer(config, session)?;
    let rows = current_turn(session, context)?;
    let mut owners = HashMap::new();
    let mut call_ids = HashSet::new();
    let mut reports = HashSet::new();
    let mut pending: &[bamboo_domain::ToolCall] = &[];
    let mut batch = false;
    let mut chat = false;
    let mut local_read = false;
    let mut follows_assignment = false;
    for (i, row) in rows.iter().enumerate() {
        match row.role {
            Role::Assistant if pending.is_empty() => {
                follows_assignment = batch && chat;
                pending = row.tool_calls.as_deref()?;
                batch = !pending.is_empty();
                chat = false;
            }
            Role::Tool => {
                let (call, remaining) = pending.split_first()?;
                pending = remaining;
                let meta = row.metadata.as_ref()?;
                if call.id.is_empty()
                    || !call_ids.insert(&call.id)
                    || row.tool_call_id.as_deref() != Some(&call.id)
                    || meta["tool_name"] != call.function.name
                {
                    return None;
                }
                let success = row.tool_success == Some(true) && meta["success"] == true;
                if success && call.function.name == "SubAgent" {
                    if let Some((actor, assignment)) = accepted_chat(rows, i) {
                        if owners.insert(actor, assignment).is_some() {
                            return None;
                        }
                        chat = true;
                        continue;
                    }
                }
                let read = success && call.function.name == "Read";
                if follows_assignment && reports.is_empty() {
                    follows_assignment = read
                        && call.tool_type == "function"
                        && !row.content.trim().is_empty()
                        && unique_json(&call.function.arguments)
                            .ok()
                            .is_some_and(|args| {
                                args["file_path"]
                                    .as_str()
                                    .is_some_and(|path| !path.trim().is_empty())
                            });
                }
                local_read |= read;
                batch &= read;
            }
            Role::User if team_outcome(row) && pending.is_empty() => {
                let (actor, complete) = admitted_child_report(session, row)?;
                let meta = row.metadata.as_ref()?;
                if !complete
                    || meta["child_output_truncated"] == true
                    || !owners.contains_key(&actor)
                    || !reports.insert(actor.clone())
                {
                    return None;
                }
                completion_key(meta, &actor, &session.id)?;
            }
            _ => return None,
        }
    }
    if team_outcome(last) {
        // Root may know just the entry point of a delegated chain. The
        // member's Read count cannot supply filenames or widen access.
        let advice = if local_read {
            AFTER_LOCAL_READ
        } else {
            DELIVERED
        };
        Some(advice.into())
    } else if progress
        && pending.is_empty()
        && owners.len() == 1
        && reports.is_empty()
        && batch
        && follows_assignment
    {
        Some(OWNER_PENDING.into())
    } else if progress && pending.is_empty() && owners.len() == 1 && reports.len() == 1 {
        delta_review(rows, owners.values().next()?)
    } else {
        (pending.is_empty() && batch && chat).then(|| ASSIGNED.into())
    }
}
