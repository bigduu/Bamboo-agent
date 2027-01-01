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

const COMPARE: &str = "[Delta review] Match the unverified reply to its assignment and your Read. Reopen only gaps, conflicts, changes or required checks. Never guess paths.";
const REVISITED: &str = "[Delta review] You read a path mentioned in the assignment. Check the unverified reply first. Reopen only gaps, conflicts, changes or required checks. Never guess paths.";
const WINDOW: usize = 96;

const ASSIGNED: &str = "[Input ownership] Leave assigned inputs and links to their owners. Do your part. Recheck only gaps, conflicts, changes or required checks.";
const OWNER_PENDING: &str = "[Owner pending] No reply yet. Do your part. If blocked, use only available waiting options. Save budget for conflicts and required checks.";
const DELIVERED: &str = "[Member findings] Check the unverified reply against the assignment. Reuse supported findings. Reopen only gaps, conflicts, changes or required checks.";
const AFTER_LOCAL_READ: &str = "Check the unverified reply and merge supported findings. ";
const CHECKS: &str = "For gaps, conflicts, changes or required checks only, use authorized paths from the user or your own Read results. Never guess paths.";
const DECISION: &str = "Check the unverified reply against the task. If covered, answer now. ";
const PREVIOUS_READ: &str = "Last turn you read a path named in a prior assignment. ";

// The Host can resume from a Child outcome without a new Human activation.
// Bind the exact sequence of inbox rows starting at the latest human input,
// including any intervening outcomes. For optional feedback require the
// previous input and all rows since it to survive in that same visible tail.
fn turn<'a>(
    session: &'a Session,
    context: &PreparedContext,
    previous: bool,
) -> Option<&'a [Message]> {
    let rows = &session.messages[session.messages.len().saturating_sub(WINDOW)..];
    let current = rows.iter().rposition(bamboo_domain::is_new_user_request)?;
    let (start, end) = if previous {
        (
            rows[..current]
                .iter()
                .rposition(bamboo_domain::is_new_user_request)?,
            current,
        )
    } else {
        (current, rows.len())
    };
    let suffix = &rows[start..];
    let input = &suffix[0];
    let cursor = session.session_inbox_admission()?;
    let first = cursor.receipt_for(&input.id)?;
    if cursor.last_observed_sequence != cursor.last_admitted_sequence
        || !suffix.iter().all(|row| {
            team_timing::bounded(row)
                && !row.compressed
                && row.compressed_by_event_id.is_none()
                && row.compression_level == 0
        })
        || !context.messages.ends_with(suffix)
        || !super::super::continuity::admitted_user(session, input)
        || !cursor
            .admissions_since(&first.id)
            .map(|item| item.id.as_str())
            .eq(suffix
                .iter()
                .filter(|r| r.role == Role::User)
                .map(|r| r.id.as_str()))
    {
        return None;
    }
    Some(&rows[start + 1..end])
}

struct ReadReview {
    batches: usize,
    first_overlap: Option<usize>,
}

// After a report, review the first local batch and the first literal path
// overlap. Never infer which files the member read. The paired tool replies
// have already been checked by advice. Replay only an unbroken Read suffix.
fn review_reads(rows: &[Message], assignment: &str) -> Option<ReadReview> {
    let mut batches = 0;
    let mut first_overlap = None;
    for row in &rows[rows.iter().rposition(team_outcome)? + 1..] {
        match row.role {
            Role::Assistant => {
                let calls = row.tool_calls.as_deref()?;
                if calls.is_empty() {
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
                    if first_overlap.is_none() && mentions_path(assignment, path) {
                        first_overlap = Some(batches);
                    }
                }
            }
            Role::Tool
                if row.tool_success == Some(true)
                    && row.metadata.as_ref()?["success"] == true
                    && !row.content.trim().is_empty() => {}
            _ => return None,
        }
    }
    Some(ReadReview {
        batches,
        first_overlap,
    })
}

struct Handoff {
    owners: HashMap<String, String>,
    reports: HashMap<String, String>,
    local_read: bool,
    read_only: bool,
    assigned: bool,
    follows_assignment: bool,
}

// Feedback is about the Root's own behavior. Neither the earlier answer
// nor the earlier member, its evidence or its scope carries over.
fn previous_overlap(
    session: &Session,
    context: &PreparedContext,
    current: &Handoff,
) -> Option<bool> {
    if !context.compressed_message_ids.is_empty() {
        return None;
    }
    let (answer, rows) = turn(session, context, true)?.split_last()?;
    if answer.role != Role::Assistant
        || answer.content.trim().is_empty()
        || answer.has_tool_calls()
        || answer.phase == Some(super::MessagePhase::Commentary)
        || crate::session_app::execute::is_hidden_from_ui(answer)
        || super::is_interrupted_assistant_output(answer)
        || answer
            .metadata_value("output_truncated")
            .is_some_and(|flag| flag != false)
    {
        return None;
    }
    let prior = observe(session, rows)?;
    if !prior.read_only
        || prior.owners.len() != 1
        || prior.reports.values().next()? == current.reports.values().next()?
    {
        return None;
    }
    Some(
        review_reads(rows, prior.owners.values().next()?)?
            .first_overlap
            .is_some(),
    )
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
    let rows = turn(session, context, false)?;
    let state = observe(session, rows)?;
    let single = state.owners.len() == 1;
    if team_outcome(last) {
        // Reconsider before the first batch of duplicate Reads. Do not
        // suggest answering while another dispatched owner is outstanding.
        if !state.local_read {
            return Some(DELIVERED.into());
        }
        let (history, decision) = if !single || !state.read_only {
            ("", AFTER_LOCAL_READ)
        } else if previous_overlap(session, context, &state) == Some(true) {
            (PREVIOUS_READ, DECISION)
        } else {
            ("", DECISION)
        };
        Some(format!("[Member findings] {history}{decision}{CHECKS}"))
    } else if progress && single && state.reports.is_empty() && state.follows_assignment {
        Some(OWNER_PENDING.into())
    } else if progress && single && state.reports.len() == 1 {
        let review = review_reads(rows, state.owners.values().next()?)?;
        if review.first_overlap == Some(review.batches) {
            Some(REVISITED.into())
        } else {
            (review.batches == 1).then(|| COMPARE.into())
        }
    } else {
        state.assigned.then(|| ASSIGNED.into())
    }
}

fn observe(session: &Session, rows: &[Message]) -> Option<Handoff> {
    let mut owners = HashMap::new();
    let mut call_ids = HashSet::new();
    let mut reports = HashMap::new();
    let mut pending: &[bamboo_domain::ToolCall] = &[];
    let mut batch = false;
    let mut chat = false;
    let mut local_read = false;
    let mut read_only = true;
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
                read_only &= success && call.tool_type == "function";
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
                let pending_read = follows_assignment && reports.is_empty();
                if read_only || pending_read {
                    let valid_read = read
                        && call.tool_type == "function"
                        && !row.content.trim().is_empty()
                        && unique_json(&call.function.arguments)
                            .ok()
                            .is_some_and(|args| {
                                args["file_path"]
                                    .as_str()
                                    .is_some_and(|path| !path.trim().is_empty())
                            });
                    read_only &=
                        valid_read
                            || (call.function.name == "SubAgent"
                                && unique_json(&call.function.arguments).ok().is_some_and(
                                    |args| args["intent"] == "wait" && args.get("action").is_none(),
                                ));
                    if pending_read {
                        follows_assignment = valid_read;
                    }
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
                    || reports.contains_key(&actor)
                {
                    return None;
                }
                let source = completion_key(meta, &actor, &session.id)?;
                reports.insert(actor, source);
            }
            _ => return None,
        }
    }
    pending.is_empty().then_some(Handoff {
        owners,
        reports,
        local_read,
        read_only,
        assigned: batch && chat,
        follows_assignment: batch && follows_assignment,
    })
}
