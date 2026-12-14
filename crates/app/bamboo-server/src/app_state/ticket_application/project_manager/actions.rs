//! Translate one scoped maintenance action to the existing ledger. The model
//! cannot supply a principal, a Project, a raw Operation or an acceptance rule.
use super::*;
use bamboo_orchestration::ticket_actions::{Change, Context};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Maintenance {
    work_id: String,
    expected_record_revision: u64,
    change: Change,
    reason: String,
}

impl TicketApplication {
    pub(super) async fn manage_ticket(
        &self,
        caller: &SessionCallerReference,
        project: &ProjectManifest,
        request: Maintenance,
    ) -> Result<Value> {
        if request.reason.trim().is_empty() || request.reason.len() > 512 {
            return Err(Error::InvalidTransition(
                "A reason of 1 to 512 bytes is required".into(),
            ));
        }
        let operation_id = SessionMessageId::stable(
            "manager-maintenance-v1",
            &json!([caller, project.id, request]),
        )
        .to_string();
        let Maintenance {
            work_id,
            expected_record_revision,
            change,
            reason,
        } = request;
        let (service, _) = self.authority(coordinator()).await?;
        let (_, snapshot) = service.published()?;
        require_project_work(&snapshot, &work_id, &project.id)?;
        let ticket = snapshot
            .tickets
            .get(&work_id)
            .ok_or(Error::RevisionConflict)?;
        let current = self.verify_project_manager(caller).await?;
        if current.id != project.id || current.revision != project.revision {
            return Err(Error::RevisionConflict);
        }
        let receipt = |seq, replay| {
            json!({"work_id":work_id, "committed_seq":seq, "replayed":replay,
            "next":"inspect", "stop_confirmed":false})
        };
        if let Some(previous) = snapshot.receipts.get(&operation_id) {
            return Ok(receipt(previous.committed_seq, true));
        }
        if ticket.record_revision != expected_record_revision {
            return Err(Error::RevisionConflict);
        }
        let decision = Context {
            board: &snapshot,
            ticket,
            manager: true,
            mutation: true,
            dispatch: false,
        }
        .decision(change.action());
        if let Some(blocker) = decision.blocker {
            return Err(Error::InvalidTransition(format!(
                "{blocker}. Inspect actions for the current Ticket."
            )));
        }
        let id = work_id.clone();
        let op = match change {
            Change::Pause => Operation::Pause {
                work_id: id,
                reason: reason.clone(),
            },
            Change::Resume => Operation::Ready { work_id: id },
            Change::Reopen => Operation::Reopen { work_id: id },
            Change::Cancel { submission_id } => {
                if submission_id != ticket.current_submission {
                    return Err(Error::RevisionConflict);
                }
                Operation::Cancel { work_id: id }
            }
            Change::Reject { submission_id } => {
                if ticket.current_submission.as_ref() != Some(&submission_id) {
                    return Err(Error::RevisionConflict);
                }
                Operation::Reject {
                    work_id: id,
                    submission_id,
                    reason: reason.clone(),
                }
            }
            Change::UpdateContract { allowed_tools } => {
                let mut contract = ticket.contract.clone();
                contract.allowed_tools = allowed_tools;
                contract.user_acceptance_required = true;
                if contract == ticket.contract {
                    return Err(Error::InvalidTransition(
                        "The Ticket already has this contract".into(),
                    ));
                }
                if !contract.allowed_tools.contains("Task")
                    || contract
                        .allowed_tools
                        .iter()
                        .any(|t| !matches!(t.as_str(), "Task" | "Read" | "Write"))
                    || contract.allowed_tools.contains("Write")
                        == ticket.required_new_files.is_empty()
                {
                    return Err(Error::InvalidTransition("Require Task, optional Read and Write only for user-declared outputs. Ask the user to configure output paths first.".into()));
                }
                Operation::UpdateContract {
                    work_id: id,
                    contract,
                }
            }
        };
        let mut operations = vec![op];
        // Updating a Draft promotes it in the ledger. Do not enable automatic
        // dispatch as an incidental effect of changing tools.
        if ticket.state == WorkState::Draft
            && matches!(operations[0], Operation::UpdateContract { .. })
        {
            operations.push(Operation::Pause {
                work_id: work_id.clone(),
                reason: "Review updated tools before first dispatch".into(),
            });
        }
        let command = Command {
            operation_id,
            binding: snapshot.binding.clone(),
            expected_seq: snapshot.seq,
            expected_epoch: snapshot.authority_epoch,
            operations,
            source: None,
        };
        let committed = self.update(coordinator(), &command).await?;
        self.project_scan_wake.notify_one();
        Ok(receipt(committed.committed_seq, false))
    }
}
