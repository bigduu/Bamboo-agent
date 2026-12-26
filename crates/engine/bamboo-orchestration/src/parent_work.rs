//! Advisory scheduling for the Parent's own Task list. Only a Task update can
//! satisfy a dependency. A Child finishing never advances a Task by itself.
use bamboo_domain::{TaskGraph, TaskItem, TaskItemStatus, TaskPriority};

/// Bound the observation independently of parallelism and the number of Tasks.
const PREVIEW: usize = 4;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParentWork {
    pub ready_task_ids: Vec<String>,
    pub blocked_task_ids: Vec<String>,
    pub ready_count: usize,
    pub blocked_count: usize,
}

/// One decision at an untargeted wait. A reusable Child is an optional
/// execution route, never a prerequisite for progress by the Parent.
#[derive(Debug, PartialEq, Eq)]
pub enum ParentWaitDecision {
    Advance(ParentWork),
    ReviewResults,
    Wait,
}

/// The caller supplies only fresh, admitted outcomes of the current wait.
/// Without a plan, the evidence is worth reviewing once. A declared plan
/// with unresolved dependencies must not fall back to unplanned work.
pub fn decide_parent_wait(tasks: Option<&[TaskItem]>, fresh_results: bool) -> ParentWaitDecision {
    if !fresh_results {
        return ParentWaitDecision::Wait;
    }
    match tasks {
        None | Some([]) => ParentWaitDecision::ReviewResults,
        Some(items) => select_parent_work(items)
            .map(ParentWaitDecision::Advance)
            .unwrap_or(ParentWaitDecision::Wait),
    }
}

/// Preserve list order within a priority. Avoid suggesting both a grouping
/// task and its descendants, or presenting an active assignment as free work.
pub fn select_parent_work(items: &[TaskItem]) -> Option<ParentWork> {
    let graph = TaskGraph::new(items);
    select_with_graph(items, &graph)
}

pub(crate) fn select_with_graph(items: &[TaskItem], graph: &TaskGraph<'_>) -> Option<ParentWork> {
    select_and_observe(items, graph, |_| {})
}

fn select_and_observe(
    items: &[TaskItem],
    graph: &TaskGraph<'_>,
    mut observe: impl FnMut(&str),
) -> Option<ParentWork> {
    let mut ready = Vec::new();
    let mut blocked = Vec::new();
    for item in items {
        let state = graph.state(&item.id)?;
        if state.group || item.id.len() > 64 || item.id.chars().any(char::is_control) {
            continue;
        }
        match item.status {
            TaskItemStatus::InProgress | TaskItemStatus::Completed => continue,
            TaskItemStatus::Pending if state.ready => ready.push(item),
            TaskItemStatus::Blocked | TaskItemStatus::Pending => blocked.push(item),
        }
    }
    if ready.is_empty() {
        return None;
    }
    for item in &ready {
        observe(&item.id);
    }
    ready.sort_by_key(|item| match item.priority {
        TaskPriority::Critical => 0,
        TaskPriority::High => 1,
        TaskPriority::Medium => 2,
        TaskPriority::Low => 3,
    });
    let preview = |tasks: &[&TaskItem]| {
        tasks
            .iter()
            .take(PREVIEW)
            .map(|item| item.id.clone())
            .collect()
    };
    Some(ParentWork {
        ready_count: ready.len(),
        blocked_count: blocked.len(),
        ready_task_ids: preview(&ready),
        blocked_task_ids: preview(&blocked),
    })
}

/// A proposal for the current plan, never a slot reservation. Positions
/// refer to the saved list (one-based), independent of its priority order.
/// Keep identifiers in the scheduler and out of the model instruction.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TeamOpportunity {
    work: ParentWork,
    pub pending_step: usize,
    pub running_step: Option<usize>,
    /// A second candidate for a separate owner, never an ownership claim.
    pub other_pending_step: Option<usize>,
}

impl TeamOpportunity {
    fn select(
        tasks: &[TaskItem],
        graph: &TaskGraph<'_>,
        observe: impl FnMut(&str),
    ) -> Option<Self> {
        let work = select_and_observe(tasks, graph, observe)?;
        let ready_step = |rank: usize| {
            let id = work.ready_task_ids.get(rank)?;
            Some(tasks.iter().position(|item| &item.id == id)? + 1)
        };
        let pending_step = ready_step(0)?;
        // A group can be in progress because of its only child. A held or
        // dependent step cannot provide the other side of a parallel split.
        let running_step = tasks
            .iter()
            .position(|item| {
                item.status == TaskItemStatus::InProgress
                    && graph
                        .state(&item.id)
                        .is_some_and(|state| state.executable())
            })
            .map(|index| index + 1);
        // Bind both advertised positions to the snapshot checked by still_matches.
        let other_pending_step = if running_step.is_none() {
            ready_step(1)
        } else {
            None
        };
        Some(Self {
            work,
            pending_step,
            running_step,
            other_pending_step,
        })
    }

    pub fn still_matches(&self, tasks: &[TaskItem]) -> bool {
        Self::select(tasks, &TaskGraph::new(tasks), |_| {}).as_ref() == Some(self)
    }

    /// The plan can show independent work. A tool receipt alone cannot
    /// establish which step was covered or whether it was completed.
    pub fn warrants_advice(&self, orchestration_selected: bool) -> bool {
        orchestration_selected || self.work.ready_count > 1 || self.running_step.is_some()
    }
}

/// A fresh plan can renew ways to contact existing members without
/// identifying any unassigned work. Never turn a match into a Task offer.
#[derive(Clone, Debug)]
pub enum TeamReview {
    Work(TeamOpportunity),
    PriorTargets { receipt_id: String },
}

/// Compare selectable leaf IDs for this run, including those beyond the
/// bounded model preview. A result is an opportunity
/// to reconsider scheduling, never proof that a Task is done or a slot is free.
#[derive(Default)]
pub struct TeamSchedule {
    ready: std::collections::HashSet<String>,
    last_route_event: Option<String>,
}

impl TeamSchedule {
    /// Only the Host's first planning receipt can renew targets alone.
    /// Share the ordinary opportunity's event cursor, even for a replay.
    pub fn review_plan(
        &mut self,
        tasks: &[TaskItem],
        orchestration_selected: bool,
        receipt_id: &str,
    ) -> Option<TeamReview> {
        let fresh = self.observe_route(Some(receipt_id));
        let graph = TaskGraph::new(tasks);
        if let Some(work) = self.select(tasks, &graph, orchestration_selected, fresh) {
            return Some(TeamReview::Work(work));
        }
        if !fresh || !orchestration_selected || receipt_id.is_empty() {
            return None;
        }
        graph.validate().ok()?;
        let mut active = 0;
        for item in tasks {
            let state = graph.state(&item.id)?;
            if state.ready {
                return None;
            }
            if item.status == TaskItemStatus::InProgress && state.executable() {
                active += 1;
            }
        }
        (active >= 2).then(|| TeamReview::PriorTargets {
            receipt_id: receipt_id.to_owned(),
        })
    }

    pub fn reconsider(
        &mut self,
        tasks: &[TaskItem],
        orchestration_selected: bool,
        release: Option<&str>,
    ) -> Option<ParentWork> {
        self.opportunity(tasks, orchestration_selected, release)
            .map(|item| item.work)
    }

    /// A Host event can change available routes without changing leaf IDs,
    /// for example a child release or renewed targets after a planning call.
    /// Replaying the same event does not create another opportunity.
    pub fn opportunity(
        &mut self,
        tasks: &[TaskItem],
        orchestration_selected: bool,
        route_event: Option<&str>,
    ) -> Option<TeamOpportunity> {
        let fresh = self.observe_route(route_event);
        self.select(tasks, &TaskGraph::new(tasks), orchestration_selected, fresh)
    }

    fn observe_route(&mut self, route_event: Option<&str>) -> bool {
        let routes_changed =
            route_event.is_some_and(|id| self.last_route_event.as_deref() != Some(id));
        if routes_changed {
            self.last_route_event = route_event.map(str::to_owned);
        }
        routes_changed
    }

    fn select(
        &mut self,
        tasks: &[TaskItem],
        graph: &TaskGraph<'_>,
        orchestration_selected: bool,
        routes_changed: bool,
    ) -> Option<TeamOpportunity> {
        let mut ready = std::collections::HashSet::new();
        let proposal = TeamOpportunity::select(tasks, graph, |id| {
            ready.insert(id.to_owned());
        })
        // A routing change can refresh an existing split, but cannot create work.
        .filter(|item| item.warrants_advice(orchestration_selected));
        // An unchanged pending leaf can first become parallel when another
        // step starts. Only suppress opportunities that were already eligible.
        if proposal.is_none() {
            self.ready.clear();
            return None;
        }
        let new_work = !ready.is_subset(&self.ready);
        self.ready = ready;
        if new_work || routes_changed {
            proposal
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::{TaskBlocker, TaskBlockerKind};

    fn task(id: &str) -> TaskItem {
        TaskItem {
            id: id.into(),
            ..TaskItem::default()
        }
    }

    #[test]
    fn a_plan_and_child_availability_are_independent_of_fresh_progress() {
        use ParentWaitDecision::*;
        let mut tasks = [task("a"), task("c"), task("verify"), task("combine")];
        tasks[0].status = TaskItemStatus::Completed;
        tasks[1].status = TaskItemStatus::InProgress;
        tasks[2].depends_on.push("a".into());
        tasks[3].depends_on.push("c".into());

        assert_eq!(decide_parent_wait(None, false), Wait);
        assert_eq!(decide_parent_wait(Some(&tasks), false), Wait);
        assert_eq!(decide_parent_wait(None, true), ReviewResults);
        assert_eq!(decide_parent_wait(Some(&[]), true), ReviewResults);
        let Advance(work) = decide_parent_wait(Some(&tasks), true) else {
            panic!("the Parent can verify a before c returns")
        };
        assert_eq!(work.ready_task_ids, ["verify"]);
        assert_eq!(work.blocked_task_ids, ["combine"]);

        tasks[2].status = TaskItemStatus::Completed;
        assert_eq!(decide_parent_wait(Some(&tasks), true), Wait);
        tasks[2].status = TaskItemStatus::Blocked;
        assert_eq!(decide_parent_wait(Some(&tasks), true), Wait);
        assert_eq!(
            decide_parent_wait(Some(&[task("x"), task("x")]), true),
            Wait
        );
    }

    #[test]
    fn active_plan_targets_never_supply_work_or_a_wait_release() {
        let mut schedule = TeamSchedule::default();
        let mut tasks = ["a", "b", "combine"].map(task);
        tasks[0].status = TaskItemStatus::InProgress;
        tasks[1].status = TaskItemStatus::InProgress;
        tasks[2].depends_on.push("a".into());
        assert_eq!(
            decide_parent_wait(Some(&tasks), true),
            ParentWaitDecision::Wait
        );
        assert!(schedule
            .opportunity(&tasks, true, Some("release"))
            .is_none());
        assert!(matches!(schedule.review_plan(&tasks, true, "first"),
            Some(TeamReview::PriorTargets { receipt_id }) if receipt_id == "first"));
        assert!(schedule.review_plan(&tasks, true, "first").is_none());
        // Even a defect outside the two active leaves invalidates this offer.
        tasks[2].depends_on = vec!["combine".into()];
        assert!(schedule.review_plan(&tasks, true, "cycle").is_none());
        tasks[2].depends_on.clear();
        assert!(matches!(schedule.review_plan(&tasks, true, "ready"),
            Some(TeamReview::Work(work)) if work.pending_step == 3));
        assert!(schedule.review_plan(&tasks, true, "ready").is_none());
    }

    #[test]
    fn team_schedule_rechecks_stages_dependencies_and_released_capacity_once() {
        let mut schedule = TeamSchedule::default();
        let mut plan = [task("write"), task("audit"), task("publish")];
        plan[2].depends_on = vec!["write".into(), "audit".into()];
        assert_eq!(
            schedule
                .reconsider(&plan, false, None)
                .unwrap()
                .ready_task_ids,
            ["write", "audit"]
        );
        plan[1].priority = TaskPriority::Critical;
        assert!(schedule.reconsider(&plan, true, None).is_none());
        plan[0].status = TaskItemStatus::Completed;
        assert_eq!(
            schedule
                .reconsider(&plan, true, Some("first"))
                .unwrap()
                .ready_task_ids,
            ["audit"]
        );
        assert!(schedule.reconsider(&plan, true, Some("first")).is_none());
        plan[1].status = TaskItemStatus::InProgress;
        assert!(schedule.reconsider(&plan, true, Some("last")).is_none());
        plan[1].status = TaskItemStatus::Completed;
        assert_eq!(
            schedule
                .reconsider(&plan, true, None)
                .unwrap()
                .ready_task_ids,
            ["publish"]
        );
        assert!(schedule.reconsider(&plan, true, None).is_none());
        assert!(TeamSchedule::default()
            .reconsider(&[task("solo")], false, None)
            .is_none());
    }

    #[test]
    fn a_release_alone_is_not_a_parallel_split() {
        let mut schedule = TeamSchedule::default();
        let mut plan = [task("finish"), task("check")];
        plan[1].status = TaskItemStatus::Completed;
        assert!(schedule.opportunity(&plan, false, Some("done")).is_none());
        plan[1].status = TaskItemStatus::InProgress;
        assert!(schedule.opportunity(&plan, false, Some("done")).is_some());
        assert!(schedule.opportunity(&plan, false, Some("done")).is_none());
        assert!(schedule
            .opportunity(&plan, false, Some("another"))
            .is_some());
    }

    #[test]
    fn split_uses_ready_priority_order_and_preserves_an_active_owner() {
        let mut plan = ["local", "join", "delegate"].map(task);
        plan[1].depends_on = vec!["local".into(), "delegate".into()];
        plan[2].priority = TaskPriority::Critical;
        let select = |tasks: &[TaskItem]| {
            TeamSchedule::default()
                .opportunity(tasks, true, None)
                .unwrap()
        };
        let split = select(&plan);
        assert_eq!(split.pending_step, 3);
        assert_eq!(split.other_pending_step, Some(1));
        assert_eq!(split.running_step, None);
        plan.swap(0, 1);
        assert!(!split.still_matches(&plan));
        plan[1].status = TaskItemStatus::InProgress;
        let active = select(&plan);
        assert_eq!(active.pending_step, 3);
        assert_eq!(active.other_pending_step, None);
        assert_eq!(active.running_step, Some(2));
        plan[1].status = TaskItemStatus::Completed;
        let single = select(&plan);
        assert_eq!(single.other_pending_step, None);
        assert_eq!(single.running_step, None);
    }

    #[test]
    fn an_active_leaf_leaves_an_independent_pending_step_for_a_member() {
        let mut schedule = TeamSchedule::default();
        let mut plan = ["local", "delegate", "join"].map(task);
        plan[0].status = TaskItemStatus::InProgress;
        plan[2].depends_on = vec!["local".into(), "delegate".into()];
        let work = schedule
            .reconsider(&plan, false, None)
            .expect("parallel slice");
        assert_eq!(work.ready_task_ids, ["delegate"]);
        assert_eq!(work.blocked_task_ids, ["join"]);
        assert_eq!(select_parent_work(&plan), Some(work));
        assert!(schedule.reconsider(&plan, false, None).is_none());
        plan[0].status = TaskItemStatus::Completed;
        assert!(schedule.reconsider(&plan, false, None).is_none());
    }

    #[test]
    fn a_running_step_must_be_executable_and_independent() {
        let mut plan = ["local", "pending"].map(task);
        plan[0].status = TaskItemStatus::InProgress;
        let mut schedule = TeamSchedule::default();
        plan[1].depends_on.push("local".into());
        assert!(schedule.reconsider(&plan, false, None).is_none());
        plan[1].depends_on.clear();
        plan[0].depends_on.push("pending".into());
        assert!(schedule.reconsider(&plan, false, None).is_none());
        plan[0].depends_on.clear();
        plan[1].parent_id = Some("local".into());
        assert!(schedule.reconsider(&plan, false, None).is_none());
        plan[1].parent_id = None;
        plan[0].blockers.push(TaskBlocker {
            kind: TaskBlockerKind::UserInput,
            summary: "needs input".into(),
            waiting_on: None,
        });
        assert!(schedule.reconsider(&plan, false, None).is_none());
        plan[0].blockers.clear();
        assert!(schedule.reconsider(&plan, false, None).is_some());
        assert!(schedule.reconsider(&plan, false, None).is_none());
    }

    #[test]
    fn readiness_tracks_changes_outside_the_preview_not_priority_churn() {
        let mut schedule = TeamSchedule::default();
        let mut plan = ["a", "b", "c", "d", "e", "f"].map(task);
        plan[5].depends_on.push("e".into());
        let before = schedule.reconsider(&plan, true, None).unwrap();
        plan[4].status = TaskItemStatus::Completed;
        let after = schedule.reconsider(&plan, true, None).unwrap();
        assert_eq!(before.ready_task_ids, after.ready_task_ids);
        assert_eq!(before.ready_count, after.ready_count);
        plan[5].priority = TaskPriority::Critical;
        assert!(schedule.reconsider(&plan, true, None).is_none());
    }

    #[test]
    fn only_ready_pending_leaves_are_offered() {
        let mut tasks = [
            "group", "done", "running", "waiting", "blocked", "missing", "external", "next",
        ]
        .map(task);
        tasks[1].status = TaskItemStatus::Completed;
        tasks[2].status = TaskItemStatus::InProgress;
        tasks[3].depends_on.push("running".into());
        tasks[4].status = TaskItemStatus::Blocked;
        tasks[5].depends_on.push("unknown".into());
        tasks[6].blockers.push(TaskBlocker::default());
        tasks[7].parent_id = Some("group".into());
        tasks[7].depends_on.push("done".into());
        let work = select_parent_work(&tasks).unwrap();
        assert_eq!(work.ready_task_ids, ["next"]);
        assert_eq!(
            work.blocked_task_ids,
            ["waiting", "blocked", "missing", "external"]
        );
        tasks[7].status = TaskItemStatus::InProgress;
        assert_eq!(select_parent_work(&tasks), None);
    }

    #[test]
    fn pending_work_can_resume_after_recorded_dependencies_finish() {
        let mut tasks = ["input", "next"].map(task);
        tasks[1].depends_on.push("input".into());
        for waiting_on in [Some("input".into()), None] {
            tasks[1].blockers.push(TaskBlocker {
                kind: TaskBlockerKind::Dependency,
                summary: "Inputs required".into(),
                waiting_on,
            });
        }
        tasks[0].status = TaskItemStatus::InProgress;
        assert_eq!(select_parent_work(&tasks), None);
        tasks[0].status = TaskItemStatus::Completed;
        tasks[1].status = TaskItemStatus::Blocked;
        assert_eq!(select_parent_work(&tasks), None);
        tasks[1].transition_to(TaskItemStatus::Pending, None, None);
        assert_eq!(select_parent_work(&tasks).unwrap().ready_task_ids, ["next"]);
        tasks[1].blockers[0].waiting_on = Some("missing".into());
        assert_eq!(select_parent_work(&tasks), None);
        tasks[1].blockers[0].kind = TaskBlockerKind::UserInput;
        tasks[1].blockers[0].waiting_on = Some("input".into());
        assert_eq!(select_parent_work(&tasks), None);
    }

    #[test]
    fn priorities_are_stable_and_previews_bounded() {
        let mut tasks = ["a", "b", "c", "d", "e", "f"].map(task);
        tasks[0].priority = TaskPriority::Low;
        tasks[2].priority = TaskPriority::High;
        tasks[5].priority = TaskPriority::Critical;
        let work = select_parent_work(&tasks).unwrap();
        assert_eq!(work.ready_task_ids, ["f", "c", "b", "d"]);
        assert_eq!(work.ready_count, 6);
        assert_eq!(work.blocked_count, 0);
    }

    #[test]
    fn ambiguous_or_cyclic_tasks_do_not_keep_a_parent_awake() {
        assert_eq!(select_parent_work(&[task("x"), task("x")]), None);
        assert_eq!(select_parent_work(&[task(&"x".repeat(65))]), None);
        let mut tasks = ["a", "b"].map(task);
        tasks[0].depends_on.push("b".into());
        tasks[1].depends_on.push("a".into());
        assert_eq!(select_parent_work(&tasks), None);
    }
}
