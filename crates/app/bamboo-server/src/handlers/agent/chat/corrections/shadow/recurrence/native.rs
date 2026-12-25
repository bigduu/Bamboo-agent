//! Compare the first matching native invocation of each independent turn.
//! Never infer a test outcome from model text, shell output or a later retry.
use super::super::super::evidence::Snapshot;
use super::{
    AppState, CorrectionError, HashSet, Interval, Resolved, Selection, Serialize, Study, Turn,
};
use bamboo_domain::storage::{DerivedSessionScope, RepairCase, RepairRunner, TestAttempt};
use sha2::{Digest, Sha256};

type Hash = [u8; 32];

fn hash(input: &str) -> Hash {
    Sha256::digest(input).into()
}

#[derive(PartialEq, Eq)]
pub(super) struct Regression {
    runner: RepairRunner,
    tests: Hash,
    suite: Hash,
    failure: Hash,
}

#[derive(PartialEq, Eq)]
pub(super) struct Receipts {
    cases: Vec<RepairCase>,
    attempts: Vec<TestAttempt>,
}

impl Receipts {
    fn find(&self, task: Hash, call: Hash, runner: RepairRunner) -> Option<&TestAttempt> {
        let mut rows = self.attempts.iter().filter(|a| a.call == call);
        let row = rows.next()?;
        (rows.next().is_none() && row.task == task && row.runner == runner).then_some(row)
    }
}

#[derive(Default, Serialize)]
pub(super) struct Counts {
    evaluated: usize,
    recurrences: usize,
    passed: usize,
    other_failures: usize,
    abstained: usize,
    failure_rate: Option<f64>,
}

impl Study for Regression {
    type Evidence = Receipts;
    type Counts = Counts;

    async fn load(state: &AppState, id: &str) -> Result<(Resolved, Receipts), CorrectionError> {
        let Snapshot { view, cases } = Snapshot::load(state, id).await?;
        let scope =
            DerivedSessionScope::for_session(&view.session).ok_or(CorrectionError::Stale)?;
        let project = view
            .session
            .project_id_meta()
            .ok_or(CorrectionError::Stale)?;
        let path = view.workspace.as_deref().ok_or(CorrectionError::Stale)?;
        let workspace = hash(&bamboo_config::paths::path_to_display_string(path));
        let section = view.section.as_ref().map(|id| hash(id.as_str()));
        let mut attempts = state
            .storage
            .load_test_attempts(&scope, &project)
            .await
            .map_err(|_| CorrectionError::Unavailable)?;
        attempts.retain(|row| row.section == section && row.workspace == workspace);
        Ok((view, Receipts { cases, attempts }))
    }

    fn anchor(
        view: &Resolved,
        selection: &Selection,
        evidence: &Receipts,
    ) -> Option<(Interval, Self)> {
        let review = view.store.review_evidence_by_revision(
            &view.session,
            &evidence.cases,
            &selection.revision,
        )?;
        let case = review.repair()?;
        let red = evidence.find(case.task, case.failed_call, case.runner)?;
        let green = evidence.find(case.task, case.passed_call, case.runner)?;
        if red.tests != case.tests
            || green.tests != case.tests
            || red.suite != green.suite
            || red.failure != Some(case.regression)
            || green.failure.is_some()
        {
            return None;
        }
        Some((
            Interval::from_pair(view, review.request_index())?,
            Self {
                runner: case.runner,
                tests: case.tests,
                suite: red.suite,
                failure: case.regression,
            },
        ))
    }

    fn training(
        view: &Resolved,
        turns: &[Turn<'_>],
        evidence: &Receipts,
    ) -> Option<HashSet<usize>> {
        if evidence.cases.is_empty() {
            return Some(HashSet::new());
        }
        let repaired: HashSet<_> = view
            .store
            .review_evidence_history(&view.session, &evidence.cases)
            .into_iter()
            .filter(|review| review.repair().is_some())
            .map(|review| review.correction_index())
            .collect();
        // The owner preview deliberately omits ambiguous pairs. Never turn
        // an unresolvable retained repair into an independent attempt.
        let section = view.section.as_ref().map(|id| hash(id.as_str()));
        let tasks: HashSet<_> = evidence
            .cases
            .iter()
            .filter(|c| c.section == section)
            .map(|c| c.task)
            .collect();
        if turns
            .iter()
            .any(|turn| tasks.contains(&hash(&turn.request.id)) && !repaired.contains(&turn.start))
        {
            return None;
        }
        Some(repaired)
    }

    fn record(&self, counts: &mut Counts, turn: &Turn<'_>, evidence: &Receipts) {
        let Some(attempt) = self.first(turn, evidence) else {
            counts.abstained += 1;
            return;
        };
        counts.evaluated += 1;
        match attempt.failure {
            None => counts.passed += 1,
            Some(id) if id == self.failure => counts.recurrences += 1,
            Some(_) => counts.other_failures += 1,
        }
        counts.failure_rate = Some(counts.recurrences as f64 / counts.evaluated as f64);
    }
}

impl Regression {
    fn first<'a>(&self, turn: &Turn<'_>, evidence: &'a Receipts) -> Option<&'a TestAttempt> {
        for calls in turn
            .steps
            .iter()
            .filter_map(|step| step.tool_calls.as_ref())
        {
            for call in calls.iter().filter(|c| c.function.name == "exec_command") {
                let input: serde_json::Value =
                    serde_json::from_str(&call.function.arguments).ok()?;
                if input["cmd"] != self.runner.command() {
                    continue;
                }
                // Parallel calls have no reliable execution order. A missing
                // first receipt must not turn a retry into a first-pass success.
                if calls.len() != 1 || RepairRunner::from_input(&input) != Some(self.runner) {
                    return None;
                }
                let row = evidence.find(hash(&turn.request.id), hash(&call.id), self.runner)?;
                return (row.tests == self.tests && row.suite == self.suite).then_some(row);
            }
        }
        None
    }
}
