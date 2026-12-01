use std::{
    path::Path,
    time::{Duration, Instant},
};

use bamboo_agent_core::tools::{ToolError, ToolResult};
use bamboo_domain::{
    ManagedRootEvent, ManagedRootEventRead, ObserverSupervisedRootInput, RootFinalMessageReference,
    SessionCallerReference, SupervisedRootOutcomeResult, SupervisorCurrentUserTarget,
};
use bamboo_orchestration::managed_session::GitDeliveryClaim;
use bamboo_server_tools::session_control::root_run::ManagedOutcomeTarget;
use serde_json::{json, Value};

use crate::handlers::agent::worktrees::committed_file_presence;

use super::{original_supervisor, SupervisedRootRunController};

const GIT_INSPECTION_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, PartialEq, Eq)]
struct CompletedDelivery {
    final_message: RootFinalMessageReference,
    input: ObserverSupervisedRootInput,
}

struct DeliverySource {
    workspace: String,
    claim: GitDeliveryClaim,
}

impl SupervisedRootRunController {
    pub(super) async fn verify_git_delivery(
        &self,
        caller: &SessionCallerReference,
        target: &SupervisorCurrentUserTarget,
        expected_run_id: &str,
    ) -> Result<ToolResult, ToolError> {
        let supervisor = original_supervisor(caller)?;
        let selection = ManagedOutcomeTarget {
            target_ref: target.clone(),
            expected_run_id: expected_run_id.to_owned(),
            after_sequence: 0,
            after_blocker_cursor: None,
        };
        let unavailable = |reason: &str| {
            ToolResult::text(
                true,
                json!({
                    "status": "unavailable",
                    "target_session_id": target.session_id,
                    "run_id": expected_run_id,
                    "reason": reason
                })
                .to_string(),
            )
        };
        let Some(completed) =
            completed_delivery(self.read_event(caller, &supervisor, &selection).await?)
        else {
            return Ok(unavailable("completed_result_unavailable"));
        };

        let run = expected_run_id.to_owned();
        let expected = completed.clone();
        let source = self
            .store
            .with_unscoped_supervisor_root_state(caller, &supervisor, target, move |_, root| {
                let fact = root
                    .runtime_metadata
                    .as_ref()
                    .and_then(|metadata| metadata.supervised_root_outcomes.as_ref())
                    .and_then(|outcomes| outcomes.facts.iter().find(|fact| fact.run_id == run));
                let Some(fact) = fact.filter(|fact| {
                    fact.verified_final_message(root) == Some(&expected.final_message)
                }) else {
                    return Ok(Err("completed_result_unavailable"));
                };
                let (Some(workspace), Some(assigned)) = (
                    root.workspace_path_meta(),
                    fact.assigned_workspace_digest(root),
                ) else {
                    return Ok(Err("git_workspace_unavailable"));
                };
                if bamboo_domain::session::managed_workspace_binding_digest(root).as_deref()
                    != Some(assigned)
                {
                    return Ok(Err("git_workspace_changed"));
                }
                let report = root
                    .messages
                    .iter()
                    .find(|message| message.id == expected.final_message.message_id);
                let Some(claim) =
                    report.and_then(|message| GitDeliveryClaim::from_report(&message.content))
                else {
                    return Ok(Err("git_claim_unavailable"));
                };
                Ok(Ok(DeliverySource { workspace, claim }))
            })
            .await
            .map_err(|_| ToolError::Execution("managed_delivery_source_unavailable".into()))?;
        let source = match source {
            Ok(source) => source,
            Err(reason) => return Ok(unavailable(reason)),
        };

        // Git reads use the Worktree manager's shared deadline outside Session
        // locks. Retain the selected workspace for the final scope readback.
        let workspace_at_read = source.workspace.clone();
        let deadline = Instant::now() + GIT_INSPECTION_TIMEOUT;
        let inspect = tokio::task::spawn_blocking(move || {
            let paths = committed_file_presence(
                Path::new(&source.workspace),
                &source.claim.revision,
                &source.claim.paths,
                deadline,
            );
            (source.claim, paths)
        });
        let (claim, paths) = match tokio::time::timeout_at(
            tokio::time::Instant::from_std(deadline),
            inspect,
        )
        .await
        {
            Ok(Ok(inspection)) => inspection,
            Ok(Err(_)) => return Ok(unavailable("git_unavailable")),
            Err(_) => return Ok(unavailable("git_inspection_timeout")),
        };
        if completed_delivery(self.read_event(caller, &supervisor, &selection).await?).as_ref()
            != Some(&completed)
        {
            return Ok(unavailable("completed_result_unavailable"));
        }
        let same_workspace = self
            .store
            .with_unscoped_supervisor_root_control(caller, &supervisor, target, move |current| {
                Ok(current == Some(workspace_at_read.as_str()))
            })
            .await
            .map_err(|_| ToolError::Execution("managed_delivery_source_unavailable".into()))?;
        if !same_workspace {
            return Ok(unavailable("git_workspace_changed"));
        }

        let path_presence = match paths {
            Ok(paths) => paths,
            Err(reason) => return Ok(unavailable(reason)),
        };
        let status = if path_presence.iter().all(|present| *present) {
            "paths_verified"
        } else {
            "paths_missing"
        };
        let paths: Vec<Value> = claim
            .paths
            .iter()
            .zip(path_presence)
            .map(|(path, present)| json!({"path": path, "present_in_revision": present}))
            .collect();
        Ok(ToolResult::text(
            true,
            json!({
                "status": status,
                "target_session_id": target.session_id,
                "run_id": expected_run_id,
                "final_message": completed.final_message,
                "revision": claim.revision,
                "paths": paths
            })
            .to_string(),
        ))
    }
}

fn completed_delivery(event: ManagedRootEventRead) -> Option<CompletedDelivery> {
    match event {
        ManagedRootEventRead::Next(ManagedRootEvent::Outcome(outcome))
            if outcome.observed.status == SupervisedRootOutcomeResult::Completed =>
        {
            Some(CompletedDelivery {
                final_message: outcome.final_message?,
                input: outcome.observed.inputs.into_iter().next()?,
            })
        }
        _ => None,
    }
}
