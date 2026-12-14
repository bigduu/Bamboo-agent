//! Project Manager continuation policy over canonical, independent Workers.
//! These references select an observation. The Host must still retain live
//! Manager, Project, workspace and peer authority through Inbox publication.
use bamboo_domain::{ProjectId, Session, SessionCallerReference, SessionMessageId};
use serde_json::json;

pub use bamboo_domain::session::inbox::MAX_PROJECT_WORKER_FOLLOWUPS as MAX_FOLLOWUPS;
pub mod agenda;
pub mod progress;
pub mod watch;
pub const WORKER_ORIGIN: &str = "project_manager_created";
pub const FIRST_INPUT_KEY: &str = "project_worker.first_input.v1";

pub fn followup_reference(
    caller: &SessionCallerReference,
    project: &ProjectId,
    worker: &Session,
) -> Result<SessionMessageId, &'static str> {
    let target = SessionCallerReference::from(worker);
    if !caller.is_ordinary_root()
        || !target.is_ordinary_root()
        || caller.session_id == worker.id
        || worker.root_session_id != worker.id
        || worker.parent_session_id.is_some()
        || worker.project_id_meta().as_deref() != Some(project.as_str())
        || worker.metadata.get("session.origin.v1").map(String::as_str) != Some(WORKER_ORIGIN)
        || worker
            .metadata
            .contains_key(bamboo_domain::CONNECT_SESSION_ORIGIN_KEY)
        || worker.check_execution_compatibility().is_err()
        || worker.validate_conversation_state().is_err()
    {
        return Err("not_project_worker");
    }
    let runtime = worker.agent_runtime_state.as_ref();
    // Changes to dialogue and progress are expected. A new lifetime, reset,
    // permission change or Human takeover requires a fresh observation.
    let identity = json!([
        caller.session_id,
        caller.created_at,
        caller.conversation_reset,
        project,
        target,
        worker.workspace_path_meta(),
        runtime.map(|s| s.effective_permission_mode()),
        runtime.and_then(|s| s.last_human_input.as_ref())
    ]);
    // Keep the original v1 selector for Workers without an embedded address.
    let identity = match worker.metadata.get(FIRST_INPUT_KEY) {
        Some(first) => json!([identity, first]),
        None => identity,
    };
    // Respond records the concrete tool-result occurrence for each answer,
    // including Plan approval. A completed enter/exit cycle must not revive
    // the observation from before that decision.
    let identity = match worker
        .metadata
        .get(bamboo_domain::CONSUMED_RESPONSE_OCCURRENCES_KEY)
    {
        Some(answers) => json!([identity, {"answered": answers}]),
        None => identity,
    };
    // Plan is a read-only overlay independent of the requested permission
    // mode. Bind the entry, not the changing plan phase or file contents.
    let identity = match runtime.and_then(|state| state.plan_mode.as_ref()) {
        Some(plan) => json!([identity, {"plan_entered_at": plan.entered_at}]),
        None => identity,
    };
    Ok(SessionMessageId::stable(
        "project-worker-followup:v1",
        &identity,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::{HumanInputMark, SessionPermissionMode};

    fn fixture() -> (SessionCallerReference, ProjectId, Session) {
        let project = ProjectId::new();
        let mut manager = Session::new("manager", "local");
        manager.set_project_id_meta(project.to_string());
        let mut worker = Session::new("worker", "local");
        worker.set_project_id_meta(project.to_string());
        worker
            .metadata
            .insert("session.origin.v1".into(), WORKER_ORIGIN.into());
        worker.agent_runtime_state.get_or_insert_default();
        (SessionCallerReference::from(&manager), project, worker)
    }

    #[test]
    fn progress_preserves_selection_but_authority_and_human_changes_invalidate_it() {
        let (manager, project, worker) = fixture();
        let select = |worker: &Session| followup_reference(&manager, &project, worker).unwrap();
        let before = select(&worker);
        let mut updated = worker.clone();
        updated
            .metadata
            .insert(FIRST_INPUT_KEY.into(), "changed".into());
        assert_ne!(select(&updated), before);
        updated.metadata.remove(FIRST_INPUT_KEY);
        updated.title = "Progress".into();
        updated.set_last_run_status("completed");
        assert_eq!(select(&updated), before);
        updated.created_at += chrono::Duration::seconds(1);
        assert_ne!(select(&updated), before);
        let mut changed = worker.clone();
        changed
            .agent_runtime_state
            .as_mut()
            .unwrap()
            .set_last_human_input(HumanInputMark::user(chrono::Utc::now()));
        assert_ne!(select(&changed), before);
        let mut changed = worker.clone();
        changed
            .agent_runtime_state
            .as_mut()
            .unwrap()
            .set_permission_mode(SessionPermissionMode::Bypass);
        assert_ne!(select(&changed), before);
        let mut changed = worker.clone();
        changed.root_tool_authority_revision += 1;
        assert_ne!(select(&changed), before);
    }

    #[test]
    fn a_plan_transition_requires_a_new_observation_but_plan_progress_does_not() {
        use bamboo_domain::session::{PlanModeState, PlanModeStatus};
        let (manager, project, mut worker) = fixture();
        let select = |worker: &Session| followup_reference(&manager, &project, worker).unwrap();
        let before = select(&worker);
        let entered_at = chrono::Utc::now();
        worker.agent_runtime_state.as_mut().unwrap().plan_mode = Some(PlanModeState {
            entered_at,
            pre_permission_mode: "default".into(),
            plan_file_path: None,
            status: PlanModeStatus::Exploring,
        });
        let planning = select(&worker);
        assert_ne!(before, planning);
        worker
            .agent_runtime_state
            .as_mut()
            .unwrap()
            .plan_mode
            .as_mut()
            .unwrap()
            .status = PlanModeStatus::Finalizing;
        assert_eq!(select(&worker), planning);
        let mut plan = worker
            .agent_runtime_state
            .as_mut()
            .unwrap()
            .plan_mode
            .take()
            .unwrap();
        assert_ne!(select(&worker), planning);
        // Respond checkpoints the exit approval together with the overlay.
        worker.metadata.insert(
            bamboo_domain::CONSUMED_RESPONSE_OCCURRENCES_KEY.into(),
            json!([bamboo_domain::ResponseOccurrence {
                tool_call_id: "exit".into(),
                tool_result_message_id: "answer".into(),
                permission_generation: None,
            }])
            .to_string(),
        );
        assert_ne!(select(&worker), before);
        plan.entered_at += chrono::Duration::seconds(1);
        worker.agent_runtime_state.as_mut().unwrap().plan_mode = Some(plan);
        assert_ne!(select(&worker), planning);
    }

    #[test]
    fn pending_question_blocks_new_work_but_preserves_receipt_identity() {
        let (manager, project, mut worker) = fixture();
        assert!(followup_reference(&manager, &ProjectId::new(), &worker).is_err());
        let observed = followup_reference(&manager, &project, &worker).unwrap();
        worker.set_pending_question(
            "question".into(),
            "ask_user".into(),
            "Choose".into(),
            vec![],
            true,
        );
        assert_eq!(
            bamboo_domain::session::inbox::ProjectWorkerInstruction::admission_blocker(&worker),
            Some("awaiting_response")
        );
        assert_eq!(
            followup_reference(&manager, &project, &worker),
            Ok(observed)
        );
        worker.clear_pending_question();
        worker.metadata.remove("session.origin.v1");
        assert_eq!(
            followup_reference(&manager, &project, &worker),
            Err("not_project_worker")
        );
    }
}
