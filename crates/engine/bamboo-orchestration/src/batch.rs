//! Match a bounded ready preview, once per candidate. The DP masks tasks,
//! not Workers, so even a full Project page needs only sixteen states.
use crate::{
    parent_work::select_parent_work,
    worker_matching::{assess, Route, WorkerMatch},
};
use bamboo_domain::{Session, TaskItem};
use serde::Serialize;

pub struct Batch<'a> {
    tasks: Vec<&'a TaskItem>,
    choices: Vec<Option<Choice>>,
}

#[derive(Clone, Default)]
struct Choice {
    score: (u8, u8),
    targets: [Option<String>; 4],
}

#[derive(Serialize)]
pub struct Suggestion<'a> {
    task_id: &'a str,
    target: Option<&'a str>,
    reason: &'static str,
}

impl<'a> Batch<'a> {
    pub fn new(items: &'a [TaskItem]) -> Self {
        let tasks: Vec<_> = select_parent_work(items)
            .into_iter()
            .flat_map(|r| r.ready_task_ids)
            .take(4)
            .filter_map(|id| items.iter().find(|t| t.id == id))
            .collect();
        let mut choices = vec![None; 1 << tasks.len()];
        choices[0] = Some(Choice::default());
        Self { tasks, choices }
    }

    pub fn consider(
        &mut self,
        session: &Session,
        route: Route,
        profile: Option<&[String]>,
    ) -> WorkerMatch {
        let fits: Vec<_> = self
            .tasks
            .iter()
            .map(|t| assess(session, route, Some(t), profile))
            .collect();
        // Descending masks prevent assigning the current Worker twice.
        for mask in (0..self.choices.len()).rev() {
            let Some(prev) = self.choices[mask].as_ref() else {
                continue;
            };
            if prev.targets.iter().flatten().any(|s| s == &session.id) {
                continue;
            }
            let prev = prev.clone();
            for (i, fit) in fits.iter().enumerate() {
                let bit = 1 << (fits.len() - 1 - i);
                if mask & bit != 0 || fit.route != Route::ContinueAssignment {
                    continue;
                }
                let mut next = prev.clone();
                next.score.0 += u8::from(fit.phase_match);
                next.score.1 += u8::from(fit.related_context);
                let slot = &mut self.choices[mask | bit];
                if slot.as_ref().is_none_or(|old| old.score < next.score) {
                    next.targets[i] = Some(session.id.clone());
                    *slot = Some(next);
                }
            }
        }
        fits.into_iter()
            .max_by_key(|f| (f.route == Route::ContinueAssignment, f.priority()))
            .unwrap_or_else(|| assess(session, route, None, profile))
    }

    pub fn suggestions(&self) -> Vec<Suggestion<'_>> {
        // Most significant bit is the highest priority ready Task.
        let best = self
            .choices
            .iter()
            .rev()
            .flatten()
            .next()
            .expect("empty assignment");
        self.tasks
            .iter()
            .zip(&best.targets)
            .map(|(task, target)| Suggestion {
                task_id: &task.id,
                target: target.as_deref(),
                reason: if target.is_some() {
                    "reuse_eligible_worker"
                } else {
                    "needs_available_worker"
                },
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::TaskPhase;
    #[test]
    fn a_flexible_worker_does_not_displace_a_specialist() {
        let tasks = [
            TaskItem {
                id: "check".into(),
                phase: TaskPhase::Verification,
                ..Default::default()
            },
            TaskItem {
                id: "code".into(),
                ..Default::default()
            },
            TaskItem {
                id: "more".into(),
                ..Default::default()
            },
        ];
        let mut batch = Batch::new(&tasks);
        for (id, route) in [
            ("busy", Route::Busy),
            ("wrong", Route::OutsideScope),
            ("both", Route::ContinueAssignment),
            ("reader", Route::ContinueAssignment),
        ] {
            let mut s = Session::new(id, "model");
            s.set_last_run_status("completed");
            let tools = vec!["Read".into()];
            batch.consider(&s, route, (id == "reader").then_some(tools.as_slice()));
        }
        assert_eq!(
            batch
                .suggestions()
                .iter()
                .map(|s| s.target)
                .collect::<Vec<_>>(),
            [Some("reader"), Some("both"), None]
        );
    }
}
