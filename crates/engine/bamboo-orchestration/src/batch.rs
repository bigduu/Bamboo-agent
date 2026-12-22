//! Match a bounded ready preview, once per candidate. The DP masks tasks,
//! not Workers, so even a full Project page needs only sixteen states.
use crate::{
    parent_work::select_parent_work,
    worker_matching::{assess, Contribution, ContributionMatch, Route, WorkerMatch},
};
use bamboo_domain::{ProjectId, Session, TaskItem, TaskPhase};
use bamboo_tickets::Snapshot;
use serde::Serialize;

pub struct Batch<'a> {
    tasks: Vec<&'a TaskItem>,
    choices: Vec<Option<Choice>>,
    contributions: Vec<Contribution>,
}

#[derive(Clone, Default)]
struct Choice {
    score: Score,
    targets: [Option<String>; 4],
}

// Lexicographic across the chosen pairs, in WorkerMatch::priority order.
// Count at most one contribution per pair, regardless of note volume.
#[derive(Clone, Default, PartialEq, Eq, PartialOrd, Ord)]
struct Score {
    phase: u8,
    task: u8,
    dependency: u8,
    context: u8,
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
        Self::with_contributions(items, Vec::new())
    }

    pub fn with_contributions(items: &'a [TaskItem], mut contributions: Vec<Contribution>) -> Self {
        let tasks: Vec<_> = select_parent_work(items)
            .into_iter()
            .flat_map(|r| r.ready_task_ids)
            .take(4)
            .filter_map(|id| items.iter().find(|t| t.id == id))
            .collect();
        // A key can be task_id or task_id/topic. Resolve against the whole
        // plan first: "build/api" may itself be a Task, even if not ready.
        contributions.retain_mut(|note| {
            let Some(id) = items
                .iter()
                .map(|item| item.id.as_str())
                .filter(|id| {
                    note.key == *id
                        || note
                            .key
                            .strip_prefix(*id)
                            .and_then(|suffix| suffix.strip_prefix('/'))
                            .is_some_and(|topic| !topic.is_empty())
                })
                .max_by_key(|id| id.len())
            else {
                return false;
            };
            note.key.truncate(id.len());
            true
        });
        Self::from_preview(tasks, contributions)
    }

    pub fn project(items: &'a [TaskItem]) -> Self {
        Self::from_preview(items.iter().take(4).collect(), Vec::new())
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

    fn from_preview(tasks: Vec<&'a TaskItem>, contributions: Vec<Contribution>) -> Self {
        let mut choices = vec![None; 1 << tasks.len()];
        choices[0] = Some(Choice::default());
        Self {
            tasks,
            choices,
            contributions,
        }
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
            .map(|t| {
                let mut fit = assess(session, route, Some(t), profile);
                fit.rank_contributions(session, t, &self.contributions);
                fit
            })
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
                next.score.phase += u8::from(fit.phase_match);
                next.score.task += u8::from(fit.contribution == Some(ContributionMatch::Task));
                next.score.dependency +=
                    u8::from(fit.contribution == Some(ContributionMatch::Dependency));
                next.score.context += u8::from(fit.related_context);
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
    use bamboo_domain::{TaskItemStatus, TaskPhase};

    fn worker(id: &str) -> Session {
        let mut session = Session::new(id, "model");
        session.set_last_run_status("completed");
        session
    }

    fn note(author: &Session, key: &str) -> Contribution {
        Contribution {
            author: author.id.clone(),
            author_created_at: author.created_at,
            key: key.to_owned(),
        }
    }

    #[test]
    fn task_then_dependency_then_related_context_with_stable_fallback() {
        let tasks = [
            TaskItem {
                id: "schema".into(),
                status: TaskItemStatus::Completed,
                ..Default::default()
            },
            TaskItem {
                id: "api".into(),
                description: "Cursor pagination".into(),
                depends_on: vec!["schema".into()],
                ..Default::default()
            },
        ];
        let mut title = worker("title");
        title.title = "Cursor".into();
        let prior = worker("prior");
        let direct = worker("direct");
        let choose = |notes| {
            let mut batch = Batch::with_contributions(&tasks, notes);
            for session in [&direct, &prior, &title] {
                batch.consider(session, Route::ContinueAssignment, None);
            }
            batch.suggestions()[0].target.unwrap().to_owned()
        };
        assert_eq!(choose(vec![]), "title");
        let mut stale = note(&direct, "api");
        stale.author_created_at -= chrono::Duration::seconds(1);
        assert_eq!(choose(vec![stale, note(&prior, "apis")]), "title");
        assert_eq!(choose(vec![note(&prior, "schema")]), "prior");
        assert_eq!(
            choose(vec![
                note(&prior, "schema/v1"),
                note(&prior, "schema/v2"),
                note(&direct, "api/tests")
            ]),
            "direct"
        );
        title.set_subagent_type("implementer");
        let mut batch = Batch::with_contributions(&tasks, vec![note(&direct, "api")]);
        batch.consider(&direct, Route::ContinueAssignment, None);
        batch.consider(&title, Route::ContinueAssignment, None);
        assert_eq!(batch.suggestions()[0].target, Some("title"));
    }

    #[test]
    fn slash_keys_use_the_longest_task_id_and_preserve_distinct_assignments() {
        let tasks = ["build", "build/api"].map(|id| TaskItem {
            id: id.into(),
            ..Default::default()
        });
        let api = worker("api");
        let general = worker("other");
        let mut batch = Batch::with_contributions(&tasks, vec![note(&api, "build/api/schema")]);
        let fit = batch.consider(&api, Route::ContinueAssignment, None);
        assert_eq!(fit.contribution, Some(ContributionMatch::Task));
        batch.consider(&general, Route::ContinueAssignment, None);
        let suggestions = batch.suggestions();
        assert_eq!(suggestions[0].target, Some("other"));
        assert_eq!(suggestions[1].target, Some("api"));
    }

    #[test]
    fn notes_cannot_make_an_ineligible_worker_available_or_bias_review() {
        let mut author = worker("author");
        let mut tasks = [TaskItem {
            id: "work".into(),
            ..Default::default()
        }];
        let check =
            |author: &Session, tasks: &[TaskItem], route, profile: Option<&[String]>, expected| {
                let mut batch = Batch::with_contributions(tasks, vec![note(author, "work")]);
                let fit = batch.consider(author, route, profile);
                assert_eq!(fit.route, expected);
                assert!(fit.contribution.is_none());
                assert_eq!(
                    batch.suggestions()[0].target.is_some(),
                    expected == Route::ContinueAssignment
                );
            };
        for guard in [
            Route::Blocked,
            Route::Busy,
            Route::OutsideScope,
            Route::WorkspaceChanged,
            Route::InspectTicket,
        ] {
            check(&author, &tasks, guard, None, guard);
        }
        check(
            &author,
            &tasks,
            Route::ContinueAssignment,
            Some(&["Read".into()]),
            Route::CheckTools,
        );
        tasks[0].phase = TaskPhase::Verification;
        check(
            &author,
            &tasks,
            Route::ContinueAssignment,
            None,
            Route::ContinueAssignment,
        );
        author.set_subagent_type("implementer");
        check(
            &author,
            &tasks,
            Route::ContinueAssignment,
            None,
            Route::ReviewSeparately,
        );
    }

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
