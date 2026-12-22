//! Rank already scoped execution routes. A match cannot authorize delivery,
//! revive a stale target or bypass an existing Ticket assignment.
use bamboo_domain::{PermissionAuditSnapshot, PermissionMode, Session, TaskItem, TaskPhase};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// A current team-board contribution. Keep peer text out of scheduling.
pub struct Contribution {
    pub author: String,
    pub author_created_at: DateTime<Utc>,
    pub key: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContributionMatch {
    Dependency,
    Task,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Route {
    ContinueAssignment,
    VerifyOwner,
    Busy,
    Blocked,
    InspectTicket,
    OutsideScope,
    WorkspaceChanged,
    ReviewSeparately,
    CheckTools,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Specialty {
    Explorer,
    Implementer,
    Reviewer,
    General,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerMatch {
    pub route: Route,
    pub specialty: Specialty,
    pub read_only: bool,
    pub tool_restrictions: bool,
    pub related_context: bool,
    pub phase_match: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contribution: Option<ContributionMatch>,
}

impl WorkerMatch {
    pub fn priority(&self) -> (bool, Option<ContributionMatch>, bool) {
        (self.phase_match, self.contribution, self.related_context)
    }

    pub(super) fn rank_contributions(
        &mut self,
        worker: &Session,
        task: &TaskItem,
        contributions: &[Contribution],
    ) {
        // Never encourage self-review or let a note change eligibility.
        if self.route != Route::ContinueAssignment || task.phase == TaskPhase::Verification {
            return;
        }
        self.contribution = contributions
            .iter()
            .filter(|c| c.author == worker.id && c.author_created_at == worker.created_at)
            .filter_map(|c| {
                if c.key == task.id {
                    Some(ContributionMatch::Task)
                } else if task.depends_on.contains(&c.key) {
                    Some(ContributionMatch::Dependency)
                } else {
                    None
                }
            })
            .max();
    }
}

// A routing hint, never an identity check. Do not expose any matched text.
fn related(task: &str, session: &Session) -> bool {
    let contains = |s: &str| {
        let context = s.chars().take(256).collect::<String>().to_lowercase();
        task.chars()
            .take(256)
            .collect::<String>()
            .to_lowercase()
            .split(|ch: char| !ch.is_alphanumeric())
            .filter(|word| word.chars().count() >= 3)
            .any(|word| context.contains(word))
    };
    contains(&session.title)
        || session
            .metadata
            .get("responsibility")
            .is_some_and(|s| contains(s))
}

pub fn assess(
    session: &Session,
    access: Route,
    task: Option<&TaskItem>,
    profile: Option<&[String]>,
) -> WorkerMatch {
    let runtime = session.agent_runtime_state.as_ref();
    let read_only = runtime.is_some_and(|s| s.read_only || s.plan_mode.is_some())
        || PermissionAuditSnapshot::from_metadata(&session.metadata)
            .is_some_and(|audit| audit.resolution.effective == PermissionMode::Plan);
    let disabled = session
        .metadata
        .get("disabled_tools")
        .map(|raw| serde_json::from_str::<Vec<String>>(raw))
        .transpose();
    let tool_restrictions = profile.is_some() || !matches!(&disabled, Ok(None));
    let specialty = match session.subagent_type().as_deref() {
        Some("explorer") => Specialty::Explorer,
        Some("reviewer") => Specialty::Reviewer,
        Some("implementer") => Specialty::Implementer,
        _ => Specialty::General,
    };
    let phase = task.map(|item| &item.phase);
    let phase_match = matches!(
        (phase, specialty),
        (Some(TaskPhase::Planning), Specialty::Explorer)
            | (Some(TaskPhase::Execution), Specialty::Implementer)
            | (Some(TaskPhase::Verification), Specialty::Reviewer)
    );
    let status = session.last_run_status();
    let route = if !matches!(access, Route::ContinueAssignment | Route::VerifyOwner) {
        access
    } else if session.has_runtime_wait()
        || session.is_parked_for_planned_update()
        || matches!(status.as_deref(), Some("awaiting_response" | "suspended"))
    {
        Route::Blocked
    } else if session.has_pending_injected_messages()
        || runtime.is_some_and(|s| s.tools.active_tool_calls > 0)
        || matches!(status.as_deref(), Some("pending" | "running"))
    {
        Route::Busy
    } else if status.as_deref() != Some("completed") {
        Route::VerifyOwner
    } else if matches!(phase, Some(TaskPhase::Verification)) && specialty == Specialty::Implementer
    {
        Route::ReviewSeparately
    } else if disabled.is_err()
        || (matches!(phase, Some(TaskPhase::Execution))
            && (read_only
                || ["Write", "Edit"].iter().all(|tool| {
                    profile.is_some_and(|names| !names.iter().any(|name| name == tool))
                        || disabled
                            .as_ref()
                            .ok()
                            .and_then(Option::as_ref)
                            .is_some_and(|names| names.iter().any(|name| name == tool))
                })))
    {
        Route::CheckTools
    } else {
        access
    };
    WorkerMatch {
        route,
        specialty,
        read_only,
        tool_restrictions,
        related_context: task.is_some_and(|item| related(&item.description, session)),
        phase_match,
        contribution: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn context_ranks_only_within_authority_and_never_overrides_a_guard() {
        let mut worker = Session::new("worker", "local");
        worker.title = "Layout inspection".into();
        worker.set_subagent_type("implementer");
        worker.set_last_run_status("completed");
        let mut task = TaskItem {
            description: "Fix layout".into(),
            ..Default::default()
        };
        let choice = |w: &Session, route, t: &TaskItem| assess(w, route, Some(t), None);
        let fit = choice(&worker, Route::ContinueAssignment, &task);
        assert_eq!(fit.route, Route::ContinueAssignment);
        assert_eq!(fit.priority(), (true, None, true));
        for guard in [
            Route::InspectTicket,
            Route::WorkspaceChanged,
            Route::Busy,
            Route::OutsideScope,
            Route::VerifyOwner,
        ] {
            assert_eq!(choice(&worker, guard, &task).route, guard);
        }
        assert_eq!(
            assess(
                &worker,
                Route::ContinueAssignment,
                Some(&task),
                Some(&["Read".into()])
            )
            .route,
            Route::CheckTools
        );
        worker.agent_runtime_state.get_or_insert_default().read_only = true;
        assert_eq!(
            choice(&worker, Route::ContinueAssignment, &task).route,
            Route::CheckTools
        );
        task.phase = TaskPhase::Verification;
        assert_eq!(
            choice(&worker, Route::ContinueAssignment, &task).route,
            Route::ReviewSeparately
        );
        worker.set_subagent_type("reviewer");
        assert!(choice(&worker, Route::ContinueAssignment, &task).phase_match);
        worker.set_pending_question(
            "call".into(),
            "AskUser".into(),
            "Continue?".into(),
            vec![],
            true,
        );
        assert_eq!(
            choice(&worker, Route::ContinueAssignment, &task).route,
            Route::Blocked
        );
    }
}
