//! A deterministic review is all-or-nothing. Reconstruct it from the same
//! admitted evidence on both sides of the native Task status transaction.
//! This checks results only. It cannot authorize actions or approve Work.
use super::*;

pub(super) struct Check {
    pub(super) update: ToolCall,
    pub(super) report: String,
}

const VERIFY_ID: &str = "goal_verify_";

fn provisional_receipt(session: &Session) -> Option<String> {
    let version = session.task_list_version_meta()?;
    Some(format!("Task status updates saved. Host review is provisional at Task revision {version} until the Worker results are rechecked."))
}

pub(in crate::runtime::runner) fn status_receipt(
    session: &Session,
    call: &ToolCall,
    total: usize,
) -> String {
    if call.id.starts_with(VERIFY_ID) {
        if let Some(receipt) = provisional_receipt(session) {
            return receipt;
        }
    }
    format!("Task status updates saved. The plan contains {total} steps.")
}

impl Check {
    pub(super) fn confirmed(&self, session: &Session, call: &ToolCall, receipt: &Message) -> bool {
        call == &self.update
            && paired(std::slice::from_ref(receipt), call)
                .is_some_and(|reply| Some(&reply.content) == provisional_receipt(session).as_ref())
    }

    // The entire review is one write. Undo only the transitions and evidence
    // it added. Keep previous observations and the history of the attempt.
    pub(super) fn reopen(&self, original: &TaskList) -> Option<TaskList> {
        let args: Value = serde_json::from_str(&self.update.function.arguments).ok()?;
        let updates = args["updates"].as_array()?;
        if updates.len() != original.items.len() {
            return None;
        }
        let mut plan = original.clone();
        for (item, update) in plan.items.iter_mut().zip(updates) {
            let prior = item.transitions.last()?;
            if item.id != update["id"].as_str()?
                || item.status != TaskItemStatus::Completed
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
}

// Called only when the direct Host route declined to publish the report.
// No new Worker receipt is required to wake a failed second read. Replay
// binds the exact Host request, receipt, Task version and original proofs.
// The ordinary status CAS protects a concurrent Manager edit after replay.
pub(in crate::runtime::runner) async fn retract_unreported(
    session: &mut Session,
    config: &AgentLoopConfig,
    tasks: &mut Option<crate::runtime::task_context::TaskLoopContext>,
    events: &tokio::sync::mpsc::Sender<bamboo_agent_core::AgentEvent>,
) -> Result<(), bamboo_agent_core::AgentError> {
    if !session
        .messages
        .last()
        .and_then(|m| m.tool_call_id.as_deref())
        .is_some_and(|id| id.starts_with(VERIFY_ID))
    {
        return Ok(());
    }
    let Some(State::Provisional(_, check)) = fold(session) else {
        return Ok(());
    };
    check.retract(session, config, tasks, events).await
}

impl Check {
    pub(super) async fn retract(
        &self,
        session: &mut Session,
        config: &AgentLoopConfig,
        tasks: &mut Option<crate::runtime::task_context::TaskLoopContext>,
        events: &tokio::sync::mpsc::Sender<bamboo_agent_core::AgentEvent>,
    ) -> Result<(), bamboo_agent_core::AgentError> {
        use bamboo_agent_core::AgentError;
        let plan = session
            .task_list
            .as_ref()
            .and_then(|plan| self.reopen(plan))
            .filter(|_| config.persistence.is_some())
            .ok_or_else(|| {
                AgentError::Tool("Cannot safely retract provisional Goal review.".into())
            })?;
        super::super::tool_execution::apply_status_updates(
            config, session, plan, events, tasks, true,
        )
        .await
        .map_err(AgentError::Tool)?;
        Ok(())
    }
}

fn integer(text: &str) -> Option<i64> {
    let value = text.parse::<i64>().ok()?;
    (value.to_string() == text).then_some(value)
}

fn matches<'a>(
    criteria: &[String],
    result: &str,
    mut inputs: impl Iterator<Item = &'a str>,
) -> Option<&'static str> {
    let [rule] = criteria else { return None };
    if let Some(expected) = rule.strip_prefix("exact=") {
        return (valid_text(expected) && expected == result).then_some("exact");
    }
    if rule != "sum_i64" {
        return None;
    }
    let first = integer(inputs.next()?)?;
    let sum = inputs.try_fold(first, |acc, value| acc.checked_add(integer(value)?))?;
    (integer(result)? == sum).then_some("sum_i64")
}

pub(super) fn check(session: &Session, wave: &Wave<'_>, committed: bool) -> Option<Check> {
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
    let mut updates = Vec::with_capacity(wave.results.len());
    let mut outputs = BTreeMap::new();
    let mut actors = HashSet::new();
    for (i, task) in wave.plan.items.iter().enumerate() {
        let row = wave.results.get(&i)?;
        if !actors.insert(&row.actor) || row.revision.number == 0 {
            return None;
        }
        let inputs = task
            .depends_on
            .iter()
            .map(|dep| {
                let slot = wave.plan.items.iter().position(|input| input.id == *dep)?;
                Some(wave.results.get(&slot)?.text.as_str())
            })
            .collect::<Option<Vec<_>>>()?;
        let rule = matches(&task.completion_criteria, &row.text, inputs.into_iter())?;
        let proof = format!(
            "Host verified {rule} at revision {} using Worker {} result {}",
            row.revision.number,
            row.actor,
            row.source.result_message_id.as_deref()?
        );
        if committed {
            if task.status != TaskItemStatus::Completed
                || !task.evidence.iter().any(|e| e.summary == proof)
            {
                return None;
            }
        } else if task.evidence.iter().any(|e| e.summary == proof)
            || !matches!(
                task.status,
                TaskItemStatus::Pending | TaskItemStatus::InProgress
            )
        {
            return None;
        }
        updates
            .push(json!({"id":task.id,"status":"completed","criteriaMet":["C1"],"evidence":proof}));
        if snapshot.source.targets.contains(&task.id) {
            outputs.insert(&task.id, &row.text);
        }
    }
    let report = json!({"host_verified_tasks":updates.len(),"target_results":outputs}).to_string();
    if outputs.len() != snapshot.source.targets.len() || report.len() > MAX_TEXT {
        return None;
    }
    let arguments = json!({"updates":updates}).to_string();
    let digest = Sha256::digest(arguments.as_bytes());
    Some(Check {
        update: ToolCall {
            id: format!("{VERIFY_ID}{}_{}", wave.key, hex::encode(&digest[..8])),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "Task".into(),
                arguments,
            },
        },
        report,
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
