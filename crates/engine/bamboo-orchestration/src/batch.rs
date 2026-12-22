//! Match a bounded ready preview, once per candidate. The DP masks tasks,
//! not Workers, so even a full Project page needs only sixteen states.
use crate::{
    parent_work::select_parent_work,
    worker_matching::{assess, Route, WorkerMatch},
};
use bamboo_domain::{ProjectId, Session, TaskItem, TaskPhase};
use bamboo_tickets::Snapshot;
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

/// Small, ephemeral matching input. No Session Task is created or updated.
/// Only a fresh Host dispatch can turn a recommendation into an Assignment.
pub fn project_candidates(board: &Snapshot, project: &ProjectId) -> Vec<TaskItem> {
    let mut schedule = crate::scheduling::Schedule::new(board);
    let mut preview: Vec<&bamboo_tickets::Ticket> = Vec::with_capacity(5);
    for card in board.tickets.values() {
        if !crate::dispatch::eligible_in(
            &mut schedule.objectives,
            project,
            card,
            crate::dispatch::Route::Scan,
        ) {
            continue;
        }
        let at = preview.partition_point(|t| schedule.rank(t) < schedule.rank(card));
        if at < 4 {
            preview.insert(at, card);
            preview.truncate(4);
        }
    }
    preview
        .into_iter()
        .map(|ticket| TaskItem {
            id: ticket.id.clone(),
            description: ticket.contract.title.chars().take(256).collect(),
            priority: ticket.priority.clone(),
            phase: if ticket.contract.allowed_tools.contains("Write") {
                TaskPhase::Execution
            } else {
                TaskPhase::Planning
            },
            ..Default::default()
        })
        .collect()
}

impl<'a> Batch<'a> {
    pub fn new(items: &'a [TaskItem]) -> Self {
        let tasks: Vec<_> = select_parent_work(items)
            .into_iter()
            .flat_map(|r| r.ready_task_ids)
            .take(4)
            .filter_map(|id| items.iter().find(|t| t.id == id))
            .collect();
        Self::from_preview(tasks)
    }

    pub fn project(items: &'a [TaskItem]) -> Self {
        Self::from_preview(items.iter().take(4).collect())
    }

    pub fn ticket_suggestions(&self, board: &Snapshot) -> Vec<serde_json::Value> {
        self.suggestions()
            .into_iter()
            .filter_map(|s| {
                let ticket = board.tickets.get(s.task_id)?;
                Some(serde_json::json!({
                    "ticket_id":ticket.id, "record_revision":ticket.record_revision,
                    "context_worker":s.target, "action":"start", "committed":false
                }))
            })
            .collect()
    }

    fn from_preview(tasks: Vec<&'a TaskItem>) -> Self {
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
