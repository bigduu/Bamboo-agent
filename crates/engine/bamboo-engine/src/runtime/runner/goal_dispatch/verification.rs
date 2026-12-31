//! A deterministic review is all-or-nothing. Reconstruct it from the same
//! admitted evidence on both sides of the native Task status transaction.
//! This checks results only. It cannot authorize actions or approve Work.
use super::*;

pub(super) struct Check {
    pub(super) update: ToolCall,
    pub(super) report: String,
}

impl Check {
    pub(super) fn confirmed(&self, call: &ToolCall, receipt: &Message) -> bool {
        call == &self.update
            && paired(std::slice::from_ref(receipt), call)
                .is_some_and(|reply| reply.content.starts_with("Task status updates saved."))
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
        } else if !matches!(
            task.status,
            TaskItemStatus::Pending | TaskItemStatus::InProgress
        ) {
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
            id: format!("goal_verify_{}_{}", wave.key, hex::encode(&digest[..8])),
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
