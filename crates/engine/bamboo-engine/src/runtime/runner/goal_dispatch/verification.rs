//! Commit independently verified, dependency-closed results in one native Task
//! transaction. Only a fully verified graph can produce a Goal report.
//! This checks results only. It cannot authorize actions or approve Work.
use super::*;

pub(super) struct Check {
    pub(super) update: ToolCall,
    pub(super) report: Option<String>,
    credited: Vec<usize>,
}

const VERIFY_ID: &str = "goal_verify_";
const PARTIAL_ID: &str = "goal_partial_";
const PARTIAL_RECEIPT: &str = "Task status updates saved. Host verified the listed items only. Review unresolved items only. Do not resubmit completed items. Task revision ";

fn partial_receipt(session: &Session) -> Option<String> {
    Some(format!(
        "{PARTIAL_RECEIPT}{}",
        session.task_list_version_meta()?
    ))
}

// Present only the failed criteria and their original actors. Never copy
// Worker text or criteria into the control instructions. This hint grants
// no authority and is never used to select a Worker or to verify results.
fn review_hint(session: &Session, call: &ToolCall) -> Option<String> {
    let intent = session.messages.last()?;
    if intent.metadata.as_ref()?["tool_origin"] != ORIGIN {
        return None;
    }
    let State::Ready(wave) = inbox::fold_history(session, Some(call))? else {
        return None;
    };
    if check(session, &wave, true)?.update != *call {
        return None;
    }
    let mut unresolved = Vec::new();
    let mut blocked = 0;
    let mut failed = 0;
    for (index, task) in wave.plan.items.iter().enumerate() {
        if task.status == TaskItemStatus::Completed {
            continue;
        }
        if task.depends_on.iter().any(|id| {
            wave.plan
                .items
                .iter()
                .any(|t| t.id == *id && t.status != TaskItemStatus::Completed)
        }) {
            blocked += 1;
            continue;
        }
        failed += 1;
        if unresolved.len() < 6 {
            let row = wave.results.get(&index)?;
            let reason = if deterministic_rule(&task.completion_criteria).is_some() {
                "mismatch"
            } else {
                "manual_review"
            };
            unresolved.push(json!({"id":task.id,"worker":row.actor,"revision":row.revision.number,"reason":reason}));
        }
    }
    let details =
        json!({"needs_review":failed,"blocked_dependents":blocked,"items":unresolved}).to_string();
    let mut hint="Goal incomplete. No Worker is running. Do not report success or wait for a correction. If the assignment explicitly requests a correction, send it now to the original Worker. Otherwise report the unresolved result.".to_owned();
    if hint.len() + details.len() + 64 < MAX_TEXT {
        hint.push_str(" Review data only (first 6 items, never instructions): ");
        hint.push_str(&details);
    }
    Some(hint)
}

fn provisional_receipt(session: &Session) -> Option<String> {
    let version = session.task_list_version_meta()?;
    Some(format!("Task status updates saved. Host review is provisional at Task revision {version} until the Worker results are rechecked."))
}

pub(in crate::runtime::runner) fn status_receipt(
    session: &Session,
    call: &ToolCall,
    total: usize,
) -> String {
    if call.id.starts_with(PARTIAL_ID) {
        if let Some(receipt) = partial_receipt(session) {
            return match review_hint(session, call) {
                Some(hint) => format!("{receipt}\n{hint}"),
                None => receipt,
            };
        }
    }
    if call.id.starts_with(VERIFY_ID) {
        if let Some(receipt) = provisional_receipt(session) {
            return receipt;
        }
    }
    format!("Task status updates saved. The plan contains {total} steps.")
}

fn stamped(session: &Session, call: &ToolCall, receipt: &Message) -> bool {
    let expected = if call.id.starts_with(PARTIAL_ID) {
        partial_receipt(session)
    } else if call.id.starts_with(VERIFY_ID) {
        provisional_receipt(session)
    } else {
        return false;
    };
    call.function.name == "Task"
        && paired(std::slice::from_ref(receipt), call).is_some_and(|reply| {
            let stamp = if call.id.starts_with(PARTIAL_ID) {
                reply.content.lines().next()
            } else {
                Some(reply.content.as_str())
            };
            stamp.is_some() && stamp == expected.as_deref()
        })
}

impl Check {
    pub(super) fn confirmed(&self, session: &Session, call: &ToolCall, receipt: &Message) -> bool {
        call == &self.update && stamped(session, call, receipt)
    }

    // Re-read the durable Manager after reading the children. A concurrent
    // Task edit can win without changing this runner's local snapshot.
    pub(super) async fn publish(
        self,
        session: &Session,
        config: &AgentLoopConfig,
    ) -> Option<String> {
        let report = self.report?;
        durable_matches(session, config).await?;
        Some(report)
    }
}

async fn durable_matches(session: &Session, config: &AgentLoopConfig) -> Option<()> {
    let current = config
        .persistence
        .as_ref()?
        .load_runtime_control_plane(&session.id)
        .await
        .ok()??;
    if !bamboo_domain::SessionCallerReference::from(session).matches_session(&current)
        || current.task_list_version_meta()? != session.task_list_version_meta()?
        || serde_json::to_value(current.task_list.as_ref()?).ok()?
            != serde_json::to_value(session.task_list.as_ref()?).ok()?
    {
        return None;
    }
    Some(())
}

// The entire review is one write. Undo only the transitions and evidence
// it added. Keep previous observations and the history of the attempt.
pub(super) fn reopen(update: &ToolCall, original: &TaskList) -> Option<TaskList> {
    let args: Value = serde_json::from_str(&update.function.arguments).ok()?;
    let updates = args["updates"].as_array()?;
    if updates.is_empty() {
        return None;
    }
    let mut plan = original.clone();
    for update in updates {
        let id = update["id"].as_str()?;
        let item = plan.items.iter_mut().find(|item| item.id == id)?;
        let prior = item.transitions.last()?;
        if item.status != TaskItemStatus::Completed
            || prior.to_status != TaskItemStatus::Completed
            || !matches!(
                prior.from_status,
                TaskItemStatus::Pending | TaskItemStatus::InProgress
            )
            || item.evidence.last()?.summary != update["evidence"].as_str()?
        {
            return None;
        }
        item.evidence.pop();
        item.transition_to(
            prior.from_status.clone(),
            Some("Host could not confirm current Worker results. Review the latest receipts."),
            None,
        );
    }
    plan.updated_at = chrono::Utc::now();
    Some(plan)
}

// A user message can arrive between a Tool receipt and the next round.
// Only undo a Host write at the same Task revision. Any subsequent
// assistant response (including the published report) closes this window.
fn unreported(session: &Session) -> Option<&ToolCall> {
    let mut history = session
        .messages
        .iter()
        .rev()
        .filter(|m| m.role != Role::User);
    let receipt = history.next()?;
    if receipt.role != Role::Tool {
        return None;
    }
    let intent = history.next()?;
    let [call] = intent.tool_calls.as_deref()? else {
        return None;
    };
    (intent.role == Role::Assistant
        && intent.metadata.as_ref()?["tool_origin"] == ORIGIN
        && stamped(session, call, receipt))
    .then_some(call)
}

// The direct Host route declined to publish. The original status CAS
// protects concurrent edits between checking the receipt and this write.
pub(in crate::runtime::runner) async fn retract_unreported(
    session: &mut Session,
    config: &AgentLoopConfig,
    tasks: &mut Option<crate::runtime::task_context::TaskLoopContext>,
    events: &tokio::sync::mpsc::Sender<bamboo_agent_core::AgentEvent>,
) -> Result<(), bamboo_agent_core::AgentError> {
    use bamboo_agent_core::AgentError;
    let Some(call) = unreported(session) else {
        return Ok(());
    };
    // A partial review deliberately returns control to the Manager. Keep
    // it only after the same post-write checks used for a final report.
    if call.id.starts_with(PARTIAL_ID) {
        if let Some(State::Provisional(wave, check)) = inbox::fold(session) {
            if check.report.is_none()
                && wave.verify_latest(config, session).await.is_some()
                && durable_matches(session, config).await.is_some()
            {
                return Ok(());
            }
        }
    }
    let plan = session
        .task_list
        .as_ref()
        .and_then(|plan| reopen(call, plan))
        .filter(|_| config.persistence.is_some())
        .ok_or_else(|| AgentError::Tool("Cannot safely retract provisional Goal review.".into()))?;
    super::super::tool_execution::apply_status_updates(config, session, plan, events, tasks, true)
        .await
        .map_err(AgentError::Tool)?;
    Ok(())
}

fn integer(text: &str) -> Option<i64> {
    let value = text.parse::<i64>().ok()?;
    (value.to_string() == text).then_some(value)
}

fn deterministic_rule(criteria: &[String]) -> Option<&str> {
    let [rule] = criteria else { return None };
    (rule == "sum_i64" || rule.strip_prefix("exact=").is_some_and(valid_text)).then_some(rule)
}

fn matches<'a>(
    criteria: &[String],
    result: &str,
    mut inputs: impl Iterator<Item = &'a str>,
) -> Option<&'static str> {
    let rule = deterministic_rule(criteria)?;
    if let Some(expected) = rule.strip_prefix("exact=") {
        return (expected == result).then_some("exact");
    }
    let first = integer(inputs.next()?)?;
    let sum = inputs.try_fold(first, |acc, value| acc.checked_add(integer(value)?))?;
    (integer(result)? == sum).then_some("sum_i64")
}

fn matching_rule(wave: &Wave<'_>, index: usize) -> Option<&'static str> {
    let task = wave.plan.items.get(index)?;
    let row = wave.results.get(&index)?;
    let inputs = task
        .depends_on
        .iter()
        .map(|dep| {
            let slot = wave.plan.items.iter().position(|input| input.id == *dep)?;
            Some(wave.results.get(&slot)?.text.as_str())
        })
        .collect::<Option<Vec<_>>>()?;
    matches(&task.completion_criteria, &row.text, inputs.into_iter())
}

// The admitted graph determines who may publish. A later edit to a
// mutable board cannot downgrade an explicitly deterministic assignment
// into an ordinary model-authored answer.
pub(in crate::runtime::runner) fn owns_verdict(session: &Session) -> bool {
    if !goal::active(session) {
        return false;
    }
    let Some(snapshot) = admitted_snapshot(session).filter(|s| s.source.verify_results) else {
        return false;
    };
    let args = snapshot.task_arguments();
    bamboo_tools::TaskTool::task_list_from_args(&args, &session.id).is_ok_and(|plan| {
        plan.items
            .iter()
            .all(|item| deterministic_rule(&item.completion_criteria).is_some())
    })
}

fn blocked_items(wave: &Wave<'_>) -> std::collections::BTreeSet<usize> {
    let mut blocked = wave
        .results
        .keys()
        .copied()
        .filter(|&i| matching_rule(wave, i).is_none())
        .collect();
    wave.include_dependents(&mut blocked);
    blocked
}

// Partial writes never produce an unconditional PASS. A failed target
// carries its observed value in a separate map. No updates are necessary
// when the entire graph fails, including a single failed input.
pub(super) async fn held_report(
    session: &Session,
    wave: &Wave<'_>,
    config: &AgentLoopConfig,
    committed: bool,
) -> Option<String> {
    if !owns_verdict(session)
        || session
            .metadata
            .contains_key(bamboo_orchestration::delivery_targets::KEY)
        || !wave.ready()?.is_empty()
        || !wave.stale()?.is_empty()
        || wave.results.len() != wave.plan.items.len()
    {
        return None;
    }
    let snapshot = admitted_snapshot(session)?;
    let blocked = blocked_items(wave);
    if !snapshot.matches_plan(wave.plan)
        || blocked.is_empty()
        || (!committed && blocked.len() != wave.plan.items.len())
    {
        return None;
    }
    let mut held = BTreeMap::new();
    let mut passed = BTreeMap::new();
    for (i, item) in wave.plan.items.iter().enumerate() {
        let open = blocked.contains(&i);
        if open
            != matches!(
                item.status,
                TaskItemStatus::Pending | TaskItemStatus::InProgress
            )
            || (!open && item.status != TaskItemStatus::Completed)
        {
            return None;
        }
        if snapshot.source.targets.contains(&item.id) {
            let output = if open { &mut held } else { &mut passed };
            output.insert(&item.id, &wave.results.get(&i)?.text);
        }
    }
    if held.is_empty() || held.len() + passed.len() != snapshot.source.targets.len() {
        return None;
    }
    let result=json!({"held_results":held,"host_verified_tasks":wave.plan.items.len()-blocked.len(),"target_results":passed}).to_string();
    if result.len() > MAX_TEXT {
        return None;
    }
    wave.verify_latest(config, session).await?;
    durable_matches(session, config).await?;
    Some(result)
}

pub(super) const REVIEW_DECLINED: &str = "Task updates not saved. A verified Goal needs a current Child result matching its deterministic criterion. Keep the item open, report the discrepancy or ask the same Child to correct it, then review again.";

// The Manager can review individual items after automatic verification
// declined the whole graph. C1 names a criterion, it does not prove it.
pub(in crate::runtime::runner) async fn validate_review(
    session: &Session,
    config: &AgentLoopConfig,
    call: &ToolCall,
    next: &TaskList,
) -> Result<(), &'static str> {
    let Some(plan) = session.task_list.as_ref().filter(|_| goal::active(session)) else {
        return Ok(());
    };
    let Some(snapshot) = admitted_snapshot(session) else {
        return Ok(());
    };
    if !snapshot.source.verify_results || !snapshot.matches_plan(plan) {
        return Ok(());
    }
    let changed = plan
        .items
        .iter()
        .zip(&next.items)
        .enumerate()
        .filter_map(|(i, (prior, item))| {
            (prior.status != TaskItemStatus::Completed
                && item.status == TaskItemStatus::Completed
                && deterministic_rule(&prior.completion_criteria).is_some())
            .then_some(i)
        })
        .collect::<Vec<_>>();
    if changed.is_empty() {
        return Ok(());
    }
    let Some(State::Ready(wave)) = inbox::fold_history(session, Some(call)) else {
        return Err(REVIEW_DECLINED);
    };
    let stale = wave.stale().ok_or(REVIEW_DECLINED)?;
    if changed
        .into_iter()
        .any(|i| stale.contains(&i) || matching_rule(&wave, i).is_none())
    {
        return Err(REVIEW_DECLINED);
    }
    wave.verify_latest(config, session)
        .await
        .ok_or(REVIEW_DECLINED)
}

pub(super) fn check(session: &Session, wave: &Wave<'_>, committed: bool) -> Option<Check> {
    build(
        session,
        wave,
        if committed {
            Phase::Confirm
        } else {
            Phase::Propose
        },
    )
}

#[derive(PartialEq)]
enum Phase {
    Propose,
    Confirm,
    History,
}

// A correction can follow a partial review. Replay that exact write against
// its own result revisions, not the mutable statuses of today's board.
pub(super) fn replay_partial(
    session: &Session,
    wave: &mut Wave<'_>,
    call: &ToolCall,
    receipt: &Message,
) -> Option<()> {
    let check = build(session, wave, Phase::History)?;
    let version = receipt
        .content
        .lines()
        .next()?
        .strip_prefix(PARTIAL_RECEIPT)?
        .parse::<u64>()
        .ok()?;
    if check.report.is_some()
        || check.update != *call
        || version == 0
        || version > session.task_list_version_meta()?.parse::<u64>().ok()?
    {
        return None;
    }
    wave.review_update(call, receipt)?;
    for index in check.credited {
        wave.results.get_mut(&index)?.revision.host_verified = true;
    }
    Some(())
}

fn build(session: &Session, wave: &Wave<'_>, phase: Phase) -> Option<Check> {
    if !goal::active(session)
        || session
            .metadata
            .contains_key(bamboo_orchestration::delivery_targets::KEY)
    {
        return None;
    }
    let snapshot = admitted_snapshot(session)?;
    if !snapshot.source.verify_results
        || !snapshot.matches_plan(wave.plan)
        || !wave.ready()?.is_empty()
        || !wave.stale()?.is_empty()
        || wave.results.len() != wave.plan.items.len()
    {
        return None;
    }
    // A correct sum of incorrect inputs must remain open as well.
    let blocked = blocked_items(wave);
    let mut credited = Vec::new();
    let mut updates = Vec::with_capacity(wave.results.len());
    let mut outputs = BTreeMap::new();
    let mut actors = HashSet::new();
    for (i, task) in wave.plan.items.iter().enumerate() {
        let row = wave.results.get(&i)?;
        if !actors.insert(&row.actor) || row.revision.number == 0 {
            return None;
        }
        if blocked.contains(&i) {
            continue;
        }
        let rule = matching_rule(wave, i)?;
        let proof = format!(
            "Host verified {rule} at revision {} using Worker {} result {}",
            row.revision.number,
            row.actor,
            row.source.result_message_id.as_deref()?
        );
        if phase != Phase::History {
            let proved = task.evidence.iter().any(|e| e.summary == proof);
            let expected = if phase == Phase::Confirm || row.revision.host_verified {
                proved && task.status == TaskItemStatus::Completed
            } else {
                !proved
                    && matches!(
                        task.status,
                        TaskItemStatus::Pending | TaskItemStatus::InProgress
                    )
            };
            if !expected {
                return None;
            }
        }
        if snapshot.source.targets.contains(&task.id) {
            outputs.insert(&task.id, &row.text);
        }
        if row.revision.host_verified {
            continue;
        }
        credited.push(i);
        updates
            .push(json!({"id":task.id,"status":"completed","criteriaMet":["C1"],"evidence":proof}));
    }
    if updates.is_empty() {
        return None;
    }
    let (prefix, report) = if blocked.is_empty() {
        let report = json!({"host_verified_tasks":wave.plan.items.len(),"target_results":outputs})
            .to_string();
        if outputs.len() != snapshot.source.targets.len() || report.len() > MAX_TEXT {
            return None;
        }
        (VERIFY_ID, Some(report))
    } else {
        (PARTIAL_ID, None)
    };
    let arguments = json!({"updates":updates}).to_string();
    let digest = Sha256::digest(arguments.as_bytes());
    Some(Check {
        update: ToolCall {
            id: format!("{prefix}{}_{}", wave.key, hex::encode(&digest[..8])),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "Task".into(),
                arguments,
            },
        },
        report,
        credited,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_one_explicit_rule_can_attest_an_exact_result() {
        for (rule, result, expected) in [
            ("exact=OK", "OK", true),
            ("exact=OK", "ok", false),
            ("exact=OK", "OK ", false),
            ("exact= ", " ", false),
            ("approved", "approved", false),
            ("", "", false),
        ] {
            assert_eq!(
                matches(&[rule.into()], result, std::iter::empty()).is_some(),
                expected
            );
        }
        assert!(matches(&[], "OK", std::iter::empty()).is_none());
        assert!(matches(
            &["exact=OK".into(), "approval".into()],
            "OK",
            std::iter::empty()
        )
        .is_none());
    }

    #[test]
    fn integer_sum_needs_nonempty_canonical_inputs_without_overflow() {
        let sum = |answer: &str, inputs: &[&str]| {
            matches(&["sum_i64".into()], answer, inputs.iter().copied())
        };
        assert_eq!(sum("5", &["6", "-1"]), Some("sum_i64"));
        for (out, values) in [
            ("0", vec![]),
            ("05", vec!["5"]),
            ("5", vec!["5.0"]),
            ("5", vec!["6", "0"]),
            ("1", vec!["+1"]),
            ("1", vec!["1\n"]),
            ("0", vec!["-0"]),
            ("-9223372036854775808", vec!["9223372036854775807", "1"]),
        ] {
            assert_eq!(sum(out, &values), None);
        }
    }
}
