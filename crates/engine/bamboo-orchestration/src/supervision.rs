//! Typed supervision observations. An intervention is a request to inspect
//! or coordinate. It never terminates a run or changes admission.
use bamboo_domain::{Session, TaskBlockerKind, TaskItemStatus};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Intervention {
    AskOwner,
    RequestApproval,
    ResolveDependency,
    InspectBlocker,
    CheckProgress,
    ReviewBudget,
    InspectFailureBeforeRetry,
    ConfirmStop,
    AwaitTool,
    AwaitChildren,
}

#[derive(Clone, Copy, Default)]
pub struct Activity {
    pub last_event: Option<DateTime<Utc>>,
    pub tool_running: bool,
    pub stop_unconfirmed: bool,
}

impl Intervention {
    pub fn guidance(self) -> &'static str {
        match self {
            Self::AskOwner => {
                "Check the pending question and route it to its authorized recipient."
            }
            Self::RequestApproval => "Leave the approval decision with its authorized owner.",
            Self::ResolveDependency => {
                "Inspect the blocked dependency and advance independent tasks."
            }
            Self::InspectBlocker => "Inspect the recorded blocker before adjusting the assignment.",
            Self::CheckProgress => {
                "Inspect current progress. A quiet interval does not establish failure."
            }
            Self::ReviewBudget => {
                "Check remaining execution budget before planning a continuation."
            }
            Self::InspectFailureBeforeRetry => {
                "Inspect the failure and confirm the previous run stopped before retrying."
            }
            Self::ConfirmStop => "Confirm physical termination before reassigning.",
            Self::AwaitTool => {
                "A tool is active. Check its result before considering another execution."
            }
            Self::AwaitChildren => "Descendants are outstanding. Continue independent work.",
        }
    }

    pub fn warrants_notice(self) -> bool {
        matches!(
            self,
            Self::AskOwner
                | Self::RequestApproval
                | Self::InspectBlocker
                | Self::ResolveDependency
                | Self::CheckProgress
                | Self::ReviewBudget
        )
    }
}

pub fn intervention(worker: &Session, live: Activity, now: DateTime<Utc>) -> Option<Intervention> {
    use Intervention::*;
    let runtime = worker.agent_runtime_state.as_ref();
    if live.stop_unconfirmed {
        return Some(ConfirmStop);
    }
    if runtime.is_some_and(|s| {
        s.plan_mode
            .as_ref()
            .is_some_and(|plan| plan.status == bamboo_domain::PlanModeStatus::AwaitingApproval)
    }) || bamboo_domain::pending_permission_occurrence(worker).is_some()
    {
        return Some(RequestApproval);
    }
    if worker.has_pending_question()
        || worker.last_run_status().as_deref() == Some("awaiting_response")
    {
        return Some(AskOwner);
    }
    if runtime.is_some_and(|s| s.waiting_for_bash.is_some() || s.tools.active_tool_calls > 0)
        || live.tool_running
    {
        return Some(AwaitTool);
    }
    if runtime.is_some_and(|s| s.waiting_for_children.is_some()) {
        return Some(AwaitChildren);
    }
    match worker.last_run_status().as_deref() {
        Some("error" | "timeout" | "cancelled") => return Some(InspectFailureBeforeRetry),
        Some("completed" | "skipped") => return None,
        _ => {}
    }
    if let Some(list) = worker
        .task_list
        .as_ref()
        .filter(|list| list.session_id == worker.id)
    {
        if !list
            .items
            .iter()
            .any(|t| t.status == TaskItemStatus::InProgress)
            && crate::parent_work::select_parent_work(&list.items).is_none()
        {
            if let Some(blocked) = list
                .items
                .iter()
                .find(|t| t.status == TaskItemStatus::Blocked)
            {
                return Some(match blocked.blockers.first().map(|b| &b.kind) {
                    Some(TaskBlockerKind::UserInput) => AskOwner,
                    Some(TaskBlockerKind::Dependency) => ResolveDependency,
                    _ => InspectBlocker,
                });
            }
        }
    }
    if worker.last_run_status().as_deref() != Some("running") {
        return None;
    }
    if runtime.is_some_and(|s| {
        s.round
            .max_rounds
            .is_some_and(|limit| s.round.current_round >= limit)
    }) {
        return Some(ReviewBudget);
    }
    // Only a live run observation can establish inactivity. Neither task age
    // nor a persisted Session timestamp is a heartbeat.
    live.last_event
        .filter(|at| now.signed_duration_since(*at).num_seconds() >= 120)
        .map(|_| CheckProgress)
}

/// Exact evidence only. Never send file names or filesystem paths back to a
/// coordinator, and never infer write intent from sharing a repository.
pub fn overlapping_writes(left: &Session, right: &Session) -> bool {
    fn writes(s: &Session) -> std::collections::HashSet<&str> {
        s.task_list
            .iter()
            .filter(|list| list.session_id == s.id)
            .flat_map(|list| &list.items)
            .filter(|task| task.status == TaskItemStatus::InProgress)
            .flat_map(|task| &task.evidence)
            .filter(|item| {
                item.kind == bamboo_domain::TaskEvidenceKind::File
                    && item.success != Some(false)
                    && matches!(
                        item.tool_name.as_deref(),
                        Some("Edit" | "Write" | "apply_patch")
                    )
            })
            .filter_map(|item| item.reference.as_deref())
            .filter(|r| !r.trim().is_empty())
            .take(64)
            .collect()
    }
    let workspace = |s: &Session| s.workspace_path_meta().or_else(|| s.workspace.clone());
    workspace(left).is_some_and(|path| !path.is_empty() && workspace(right).as_ref() == Some(&path))
        && !writes(left).is_disjoint(&writes(right))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn slow_is_a_check_not_a_failure_and_tool_activity_suppresses_it() {
        let mut worker = Session::new("worker", "local");
        worker.set_last_run_status("running");
        let now = Utc::now();
        let mut live = Activity {
            last_event: Some(now - chrono::TimeDelta::minutes(3)),
            ..Default::default()
        };
        assert_eq!(intervention(&worker, Activity::default(), now), None);
        assert_eq!(
            intervention(&worker, live, now),
            Some(Intervention::CheckProgress)
        );
        live.tool_running = true;
        assert_eq!(
            intervention(&worker, live, now),
            Some(Intervention::AwaitTool)
        );
        assert!(!Intervention::AwaitTool.warrants_notice());
        live.tool_running = false;
        live.last_event = Some(now);
        assert_eq!(intervention(&worker, live, now), None);
        worker
            .agent_runtime_state
            .get_or_insert_default()
            .round
            .max_rounds = Some(0);
        assert_eq!(
            intervention(&worker, live, now),
            Some(Intervention::ReviewBudget)
        );
        worker.set_last_run_status("error");
        assert_eq!(
            intervention(&worker, live, now),
            Some(Intervention::InspectFailureBeforeRetry)
        );
        live.stop_unconfirmed = true;
        assert_eq!(
            intervention(&worker, live, now),
            Some(Intervention::ConfirmStop)
        );
    }

    #[test]
    fn workspace_and_file_evidence_must_both_match() {
        let mut a = Session::new("a", "local");
        a.set_workspace_path_meta("/project");
        let now = Utc::now();
        a.task_list = Some(bamboo_domain::TaskList {
            session_id: a.id.clone(),
            title: String::new(),
            created_at: now,
            updated_at: now,
            items: vec![bamboo_domain::TaskItem {
                id: "edit".into(),
                status: TaskItemStatus::InProgress,
                evidence: vec![bamboo_domain::TaskEvidence {
                    kind: bamboo_domain::TaskEvidenceKind::File,
                    reference: Some("lib.rs".into()),
                    tool_name: Some("Edit".into()),
                    ..Default::default()
                }],
                ..Default::default()
            }],
        });
        let mut b = a.clone();
        b.id = "b".into();
        b.task_list.as_mut().unwrap().session_id = b.id.clone();
        assert!(overlapping_writes(&a, &b));
        b.set_workspace_path_meta("/other");
        assert!(!overlapping_writes(&a, &b));
        b.set_workspace_path_meta("/project");
        b.task_list.as_mut().unwrap().items[0].evidence[0].tool_name = Some("Read".into());
        assert!(!overlapping_writes(&a, &b));
    }
}
