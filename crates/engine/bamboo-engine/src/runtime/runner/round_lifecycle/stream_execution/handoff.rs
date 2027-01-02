//! Decisions where Root can avoid retracing a delegated branch. Use the
//! visible transcript and its exact Host usage observation. A chat receipt
//! is not proof of ongoing work. A report from a reused actor need not
//! answer its latest assignment.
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
use sha2::{Digest, Sha256};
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
) -> Option<(&'a Message, &'a [Message])> {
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
    Some((input, &rows[start + 1..end]))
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

// This is a decision threshold, not a price. Ignore short prompt deltas
// (several times the whole advisory) even when the cached prefix is huge.
const MIN_MISSES: u32 = 512;

fn slot(
    session: &Session,
    config: &AgentLoopConfig,
) -> Option<crate::session_cache::SessionCacheEntry> {
    let entry = config
        .session_model_router
        .as_ref()?
        .sessions
        .get(&session.id)?;
    (entry.read().created_at == session.created_at).then_some(entry)
}

// Only hash bounded visible fields. No path, reply, or model identifiers
// leave the turn. A new generation, replacement or edit invalidates the hit.
fn fingerprint(
    session: &Session,
    input: &Message,
    rows: &[Message],
    id: &str,
    answer: &str,
) -> Option<[u8; 32]> {
    if id.is_empty() || id.len() > 256 || answer.len() > 64 * 1024 {
        return None;
    }
    let scope = bamboo_domain::DerivedSessionScope::for_session(session)?;
    let mut hash = Sha256::new();
    hash.update(scope.generation());
    hash.update(serde_json::to_vec(&(&scope.session_id, id, answer)).ok()?);
    let mut seen = HashSet::from([id]);
    for row in std::iter::once(input).chain(rows) {
        if row.id.is_empty() || row.id.len() > 256 || !seen.insert(row.id.as_str()) {
            return None;
        }
        hash.update(
            serde_json::to_vec(&(
                &row.id,
                row.created_at,
                &row.role,
                &row.content,
                &row.tool_calls,
                &row.tool_call_id,
                row.tool_success,
            ))
            .ok()?,
        );
        if team_outcome(row) {
            let meta = row.metadata.as_ref()?;
            hash.update(completion_key(
                meta,
                meta["child_session_id"].as_str()?,
                &session.id,
            )?);
        }
    }
    Some(hash.finalize().into())
}

// Only a visible, successful answer call after a delivered report and a
// local Read can be relevant. Neither budget estimates nor session totals
// establish this call's usage. Cache writes are not cache hits.
pub(super) fn remember(
    session: &Session,
    config: &AgentLoopConfig,
    context: &PreparedContext,
    ir: &super::PromptIR,
    output: &crate::runtime::stream::handler::StreamHandlingOutput,
    usage: Option<crate::runtime::stream::handler::ProviderUsageSnapshot>,
) -> Option<()> {
    let usage = usage?;
    let input_tokens = u32::try_from(usage.input_tokens?).ok()?;
    let misses = input_tokens.checked_sub(u32::try_from(usage.cache_read_input_tokens?).ok()?)?;
    let identity = output.visible_message.as_ref()?;
    if misses < MIN_MISSES
        || usage
            .total_tokens
            .is_some_and(|total| total < u64::from(input_tokens))
        || usage
            .cache_creation_input_tokens
            .is_some_and(|created| created > u64::from(misses))
        || session.messages.last()?.metadata_value("tool_name")? != "Read"
        || !context.compressed_message_ids.is_empty()
        || !eligible(session, config, context)
    {
        return None;
    }
    let entry = slot(session, config)?;
    let (input, rows) = turn(session, context, false)?;
    if !rows.iter().any(team_outcome) {
        return None;
    }
    team_timing::measure(session, ir)?;
    let key = fingerprint(session, input, rows, &identity.message_id, &output.content)?;
    entry
        .handoff_usage
        .store(Some(std::sync::Arc::new((key, misses))));
    Some(())
}

enum Prior {
    Path,
    Metered(u32),
}

// Feedback is about the Root's own behavior. Neither the earlier answer
// nor the earlier member, its evidence or its scope carries over.
fn previous_overlap(
    session: &Session,
    config: &AgentLoopConfig,
    context: &PreparedContext,
    current: &Handoff,
) -> Option<Prior> {
    if !context.compressed_message_ids.is_empty() {
        return None;
    }
    let (input, rows) = turn(session, context, true)?;
    let (answer, rows) = rows.split_last()?;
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
        || current.reports.values().next() == Some(prior.reports.values().next()?)
        || review_reads(rows, prior.owners.values().next()?)?
            .first_overlap
            .is_none()
    {
        return None;
    }
    let metered = slot(session, config)
        .and_then(|entry| entry.handoff_usage.load_full())
        .filter(|usage| {
            Some(usage.0) == fingerprint(session, input, rows, &answer.id, &answer.content)
        });
    Some(metered.map_or(Prior::Path, |usage| Prior::Metered(usage.1)))
}

fn eligible(session: &Session, config: &AgentLoopConfig, context: &PreparedContext) -> bool {
    session.root_orchestration_prompt_enabled()
        && session.task_list.is_none()
        && !session.has_runtime_wait()
        && !session.has_pending_question()
        && !session.has_pending_injected_messages()
        && config.active_goal().is_none()
        && config.effective_counted_loop().is_none()
        && config.paced_loop_turn.is_none()
        && !context.truncation_occurred
        && session.allows_model_tool_execution("Read")
        && ordinary_projection_root(session, config)
        && ordinary_root_writer(config, session).is_some()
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
        || !wire.iter().any(|tool| tool.function.name == "Read")
        || !eligible(session, config, context)
    {
        return None;
    }
    let (_, rows) = turn(session, context, false)?;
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
        } else {
            match previous_overlap(session, config, context, &state) {
                Some(Prior::Metered(n)) => return Some(format!(
                    "[Member findings] Last answer call: {n} input tokens missed cache. You read a path in that assignment. Match needs to this unverified reply. If covered, answer now. For gaps, conflicts, changes or required checks use only authorized user or Read paths. Never guess paths."
                )),
                Some(Prior::Path) => (PREVIOUS_READ, DECISION),
                None => ("", DECISION),
            }
        };
        Some(format!("[Member findings] {history}{decision}{CHECKS}"))
    } else if progress && single && state.reports.is_empty() && state.follows_assignment {
        if state.read_only {
            if let Some(Prior::Metered(n)) = previous_overlap(session, config, context, &state) {
                return Some(format!(
                    "[Owner pending] No reply yet. Last answer call: {n} input tokens missed cache after you read a path named in that assignment. Stay on your own inputs. If blocked, use only available waiting options. Reserve required checks."
                ));
            }
        }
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
