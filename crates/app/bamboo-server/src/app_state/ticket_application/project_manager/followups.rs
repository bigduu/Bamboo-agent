//! One bounded set of independent Project Worker deliveries. Batch order is
//! presentation only. Each operation has its own durable Inbox address.
use super::*;
use crate::app_state::{supervised_root_create::ProjectManagerRootProof, AgentStatus};
use bamboo_domain::{
    ProjectManagerRootProof as _, ProjectWorkerFollowupProof, SessionActivationDisposition,
    SessionActivationPort, SessionInboxError,
};
use bamboo_engine::{session_messaging::ProjectWorkerReceipt, SessionMessengerError};
use bamboo_orchestration::managed_session::project_worker::{self, MAX_FOLLOWUPS};

use bamboo_domain::session::inbox::ProjectWorkerInstruction as Instruction;

fn worker_reference(
    caller: &SessionCallerReference,
    project: &ProjectManifest,
    worker: &Session,
) -> std::result::Result<SessionMessageId, &'static str> {
    if worker
        .metadata
        .contains_key(ticket_runtime::TICKET_DISPATCH_KEY)
    {
        return Err("tracked_work");
    }
    let reference = project_worker::followup_reference(caller, &project.id, worker)?;
    let path = project
        .project_path
        .as_deref()
        .ok_or("workspace_unavailable")?;
    // Worker creation persists display paths. Project manifests can retain a
    // canonical Windows verbatim path. The final proof still canonicalizes it.
    let display =
        |path: &str| bamboo_config::paths::path_to_display_string(std::path::Path::new(path));
    let expected = display(path);
    if worker
        .workspace_path_meta()
        .as_deref()
        .is_none_or(|workspace| display(workspace) != expected)
        || worker
            .workspace
            .as_deref()
            .is_some_and(|workspace| display(workspace) != expected)
    {
        return Err("workspace_changed");
    }
    Ok(reference)
}

// Old Workers lack the expected address. Only the original creation
// operation can reproduce both the reserved Root ID and the first message.
fn legacy_first_input(
    caller: &SessionCallerReference,
    worker: &Session,
) -> Option<SessionMessageId> {
    worker.messages.iter().find_map(|message| {
        let op = message
            .metadata
            .as_ref()?
            .get("session_message")?
            .get("correlation_id")?
            .as_str()?;
        let (id, _) = bamboo_domain::host_root_first_input_identity(
            caller,
            uuid::Uuid::parse_str(op).ok()?,
            worker,
        )
        .ok()?;
        (message.id == id.as_str()).then_some(id)
    })
}

async fn recover_legacy_input(
    host: &managed_work::ManagedWorkHost,
    caller: &SessionCallerReference,
    worker: &Session,
) -> std::result::Result<SessionMessageId, &'static str> {
    if let Some(id) = host
        .creator
        .operations
        .legacy_root_first_input(&worker.id, worker.created_at)
        .await
        .map_err(|_| "first_input_unavailable")?
    {
        return Ok(id);
    }
    // receipt_pending: the Inbox may have checkpointed the original
    // message before the creator could save its outer delivery receipt.
    if let Some(first) = legacy_first_input(caller, worker) {
        return Ok(first);
    }
    let history = host
        .creator
        .store
        .load_same_project_root_history(caller, &worker.id)
        .await
        .map_err(|_| "first_input_unavailable")?;
    if history.created_at != worker.created_at {
        return Err("stale_target");
    }
    legacy_first_input(caller, &history).ok_or("first_input_pending")
}

pub(super) async fn admitted_worker_reference(
    host: &managed_work::ManagedWorkHost,
    caller: &SessionCallerReference,
    project: &ProjectManifest,
    worker: &Session,
) -> std::result::Result<SessionMessageId, &'static str> {
    let reference = worker_reference(caller, project, worker)?;
    let first = if let Some(id) = worker.metadata.get(project_worker::FIRST_INPUT_KEY) {
        SessionMessageId::parse(id.clone()).map_err(|_| "first_input_unavailable")?
    } else {
        recover_legacy_input(host, caller, worker).await?
    };
    // This permanent receipt is recorded only after a durable transcript
    // checkpoint. The final proof rechecks the address and Worker lifetime.
    if !host
        .creator
        .messenger
        .inbox()
        .was_admitted(&worker.id, &first)
        .await
        .map_err(|_| "first_input_unavailable")?
    {
        return Err("first_input_pending");
    }
    Ok(reference)
}

struct WorkerProof<'a> {
    manager: ProjectManagerRootProof<'a>,
    caller: &'a SessionCallerReference,
    project: &'a ProjectManifest,
    current_ref: &'a str,
    requested_ref: &'a str,
}

impl ProjectWorkerFollowupProof for WorkerProof<'_> {
    fn receipt_only(&self) -> bool {
        self.current_ref != self.requested_ref
    }

    fn retain(&self, manager: &Session, worker: &Session) -> io::Result<Box<dyn Send + Sync>> {
        let lease = self.manager.retain(manager, worker)?;
        if !self.caller.matches_session(manager)
            || manager
                .agent_runtime_state
                .as_ref()
                .is_some_and(|state| state.plan_mode.is_some())
            || !worker_reference(self.caller, self.project, worker)
                .is_ok_and(|current| current.as_str() == self.current_ref)
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "Project Worker changed",
            ));
        }
        Ok(lease)
    }
}

impl TicketApplication {
    pub(super) async fn project_worker_run(&self, session: &Session) -> Option<String> {
        let runs = self.managed_work_host.get()?.runs.get()?;
        let run = {
            let runners = runs.runners.read().await;
            let runner = runners.get(&session.id)?;
            if !matches!(runner.status, AgentStatus::Running) || runner.cancel_token.is_cancelled()
            {
                return None;
            }
            runner.run_id.clone()
        };
        let router = runs.router.clone();
        let id = session.id.clone();
        let birth = session.created_at;
        tokio::task::spawn_blocking(move || {
            let _owner = router.retain_expected_run_blocking(&id, birth, &run).ok()?;
            Some(run)
        })
        .await
        .ok()
        .flatten()
    }

    pub(super) async fn followup_project_workers(
        &self,
        caller: &SessionCallerReference,
        project: &ProjectManifest,
        instructions: Vec<Value>,
    ) -> Result<Value> {
        if !(1..=MAX_FOLLOWUPS).contains(&instructions.len()) {
            return Err(Error::InvalidTransition(format!(
                "Provide 1 to {MAX_FOLLOWUPS} independent Worker instructions"
            )));
        }
        let host = self.project_work_host()?;
        // Reject both occurrences instead of letting the first payload win.
        let mut seen = BTreeSet::new();
        let mut duplicates = BTreeSet::new();
        for id in instructions
            .iter()
            .filter_map(|item| item["session_id"].as_str())
        {
            if !seen.insert(id.to_owned()) {
                duplicates.insert(id.to_owned());
            }
        }
        let results =
            futures::future::join_all(instructions.into_iter().enumerate().map(|(index, raw)| {
                let duplicates = &duplicates;
                async move {
                    let Some(item) = Instruction::parse(raw) else {
                        return json!({"index":index,"admitted":false,"code":"invalid_instruction"});
                    };
                    let mut result = if duplicates.contains(&item.session_id) {
                        rejected("duplicate_session")
                    } else {
                        send(host, caller, project, &item).await
                    };
                    result["index"] = json!(index);
                    result["session_id"] = json!(item.session_id);
                    result["operation_id"] = json!(item.operation_id);
                    result
                }
            }))
            .await;
        let admitted = results.iter().filter(|row| row["admitted"] == true).count();
        Ok(json!({
            "action":"followup_sessions", "success":admitted > 0,
            "admitted_count":admitted, "all_admitted":admitted == results.len(),
            "results":results,
            "note":"Admission alone does not confirm consumption or completion. Continue independent work. Check read_session for progress. Retry uncertain delivery or activation with the same instruction and operation_id."
        }))
    }
}

fn rejected(code: &str) -> Value {
    json!({"admitted":false,"code":code})
}

async fn send(
    host: &managed_work::ManagedWorkHost,
    caller: &SessionCallerReference,
    project: &ProjectManifest,
    item: &Instruction,
) -> Value {
    let Ok(worker) = host
        .creator
        .store
        .load_same_project_root_peer(caller, &item.session_id)
        .await
    else {
        return rejected("target_unavailable");
    };
    let current = match admitted_worker_reference(host, caller, project, &worker).await {
        Err(code) => return rejected(code),
        Ok(reference) => reference,
    };
    let Some(project_path) = project.project_path.as_deref() else {
        return rejected("workspace_unavailable");
    };
    let proof = WorkerProof {
        manager: ProjectManagerRootProof {
            projects: &host.creator.projects,
            project_id: &project.id,
            project_path,
        },
        caller,
        project,
        current_ref: current.as_str(),
        requested_ref: &item.target_ref,
    };
    let delivery = host
        .creator
        .messenger
        .send_project_worker_followup(
            &proof,
            caller,
            &worker,
            &item.operation_id.to_string(),
            &item.message,
            item.expected_run_id.as_deref(),
        )
        .await;
    let (receipt, activation) = match delivery {
        Ok(ProjectWorkerReceipt::Deferred(receipt)) => (receipt, "pending_activation_deferred"),
        Ok(ProjectWorkerReceipt::Peer(delivery)) => {
            let activation = match delivery.activation {
                Some(SessionActivationDisposition::ActiveNotified) => "active_notified",
                Some(SessionActivationDisposition::ActivationReserved) => "activation_reserved",
                Some(SessionActivationDisposition::ActivationCoalesced) => "activation_coalesced",
                None if delivery.active_delivery_notified => "active_notified",
                None if item.expected_run_id.is_some() => "run_bound",
                None => "delivery_not_pending",
            };
            (delivery.delivery, activation)
        }
        Err(SessionMessengerError::Activation { receipt, .. }) => {
            (receipt, "activation_retry_required")
        }
        Err(SessionMessengerError::InvalidEnvelope(_)) => return rejected("invalid_instruction"),
        Err(SessionMessengerError::Inbox(SessionInboxError::ExpectedRunConflict(_))) => {
            return rejected("target_run_changed")
        }
        Err(SessionMessengerError::Inbox(SessionInboxError::BacklogFull { .. })) => {
            return rejected("backlog_full")
        }
        Err(SessionMessengerError::Inbox(SessionInboxError::InvalidClaim(reason)))
            if matches!(
                reason.as_str(),
                "awaiting_response" | "parked_for_update" | "pending_human_input" | "stale_target"
            ) =>
        {
            return rejected(&reason)
        }
        // A strict receipt-only lookup can be inconclusive if unrelated
        // queue data is malformed. Never report a definite non-delivery.
        Err(SessionMessengerError::Inbox(SessionInboxError::InvalidClaim(_)))
            if !proof.receipt_only() =>
        {
            return rejected("observation_or_operation_conflict")
        }
        Err(_) => return json!({"admitted":null,"code":"delivery_unconfirmed"}),
    };
    json!({
        "admitted":true, "message_id":receipt.id, "inbox_sequence":receipt.generation,
        "activation":activation, "expected_run_id":item.expected_run_id,
    })
}
