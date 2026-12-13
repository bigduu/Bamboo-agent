use bamboo_domain::{
    ActorDirectoryPort, AdmissionCommit, AdmissionGate, ChildSteeringFailure, ChildSteeringInput,
    ChildSteeringKey, ChildSteeringPhase, ChildSteeringRecord,
};
use bamboo_engine::session_app::child_session::deliver_stopped_child_steering;
use bamboo_storage::v2::child_steering::ChildSteeringJournal;
use serde_json::Value;

use super::*;

#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ChildSteeringTestBoundary {
    Stopped,
    InboxAdmitted,
    Published,
}

#[cfg(test)]
type SteeringPause = (
    ChildSteeringTestBoundary,
    Arc<tokio::sync::Notify>,
    Arc<tokio::sync::Notify>,
);

#[cfg(test)]
static STEERING_PAUSES: std::sync::LazyLock<std::sync::Mutex<HashMap<usize, SteeringPause>>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));

impl ChildSessionAdapter {
    #[cfg(test)]
    pub(crate) fn pause_child_steering_at(
        &self,
        boundary: ChildSteeringTestBoundary,
    ) -> (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>) {
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let key = Arc::as_ptr(&self.session_store) as usize;
        let previous = STEERING_PAUSES
            .lock()
            .unwrap()
            .insert(key, (boundary, entered.clone(), release.clone()));
        assert!(previous.is_none());
        (entered, release)
    }

    #[cfg(test)]
    async fn pause_steering_fixture(&self, boundary: ChildSteeringTestBoundary) {
        let fixture = {
            let mut pauses = STEERING_PAUSES.lock().unwrap();
            let key = Arc::as_ptr(&self.session_store) as usize;
            if pauses.get(&key).is_some_and(|pause| pause.0 == boundary) {
                pauses.remove(&key)
            } else {
                None
            }
        };
        if let Some((_, entered, release)) = fixture {
            entered.notify_one();
            release.notified().await;
        }
    }

    pub(super) async fn run_child_steering(
        &self,
        parent: &Session,
        child: &Session,
        input: ChildSteeringInput<'_>,
        gate: Option<&AdmissionGate>,
    ) -> Result<Option<Value>, ChildSessionError> {
        if self
            .session_store
            .read_child_steering(&child.id)
            .await
            .map_err(steering_io)?
            .is_none()
            && !self.is_child_running(&child.id).await
        {
            return Ok(None);
        }
        input.validate().map_err(steering_input)?;
        let key = ChildSteeringKey::capture(parent, child, input.tool_call_id)
            .ok_or_else(|| steering_input("Child steering requires the original direct parent"))?;
        let journal = self
            .session_store
            .lock_child_steering(&child.id)
            .await
            .map_err(steering_io)?;

        if let Some(receipt) = journal.receipt(&key).await.map_err(steering_io)? {
            return replay_child_steering(receipt, input).map(Some);
        }
        if let Some(mut current) = journal.current().await.map_err(steering_io)? {
            if current.key == key {
                ensure_same_input(&current, input)?;
                if current.phase.is_pending() {
                    return self
                        .drive_child_steering(&journal, current, false)
                        .await
                        .map(Some);
                }
                return replay_child_steering(current, input).map(Some);
            }
            if current.phase.is_pending() {
                if current.key.matches_sessions(parent, child) {
                    return Err(steering_input(
                        "A Child steering request is still pending. Inspect it or retry that call first.",
                    ));
                }
                current.phase = ChildSteeringPhase::Failed {
                    reason: ChildSteeringFailure::TargetChanged,
                };
                journal.advance(&current).await.map_err(steering_io)?;
            }
        }

        let scheduler = self.scheduler()?;
        let launch = scheduler.lock_child_launch(&child.id).await;
        let Some(run_id) = self.steering_running_id(&child.id).await else {
            return Ok(None);
        };
        let (_, latest_child) = self
            .steering_sessions(&key)
            .await?
            .ok_or_else(|| steering_input("Child steering target changed before admission"))?;
        if latest_child
            .metadata
            .contains_key(bamboo_engine::ticket_runtime::TICKET_DISPATCH_KEY)
        {
            return Err(steering_input(
                "tracked_work: use the Ticket for this Child",
            ));
        }
        self.validate_child_model(&latest_child).await?;
        let predecessor_actor = self
            .session_store
            .inspect_actor(&child.id)
            .await
            .ok()
            .and_then(|entry| entry.activation)
            .filter(|activation| activation.status.is_live() && activation.run_id == run_id)
            .map(|activation| activation.fence());
        let record = ChildSteeringRecord::accept(
            key,
            run_id,
            latest_child.child_launch_generation(),
            predecessor_actor,
            input,
        )
        .map_err(steering_input)?;
        // Reuse the same synchronous cancellation boundary as durable Inbox
        // admission. Only an admitted obligation owns the later stop.
        let local_gate = AdmissionGate::default();
        match journal
            .admit(&record, gate.unwrap_or(&local_gate))
            .await
            .map_err(steering_io)?
        {
            AdmissionCommit::Committed(()) => {}
            AdmissionCommit::Cancelled => {
                return Err(ChildSessionError::Execution(
                    "SubAgent tool cancelled before child interruption".to_owned(),
                ));
            }
            AdmissionCommit::AlreadyCommitted => {
                return Err(steering_input(
                    "Child steering admission was already consumed",
                ));
            }
        }
        // The exact stop rechecks its identity under the launch lock after
        // the journal has accepted the obligation.
        drop(launch);
        self.drive_child_steering(&journal, record, false)
            .await
            .map(Some)
    }

    pub(super) async fn deliver_child_steering_inbox(
        &self,
        parent: &Session,
        child: &Session,
        record: &ChildSteeringRecord,
    ) -> Result<ChildSessionMessageDelivery, ChildSessionError> {
        let messenger = self.session_messenger.as_ref().ok_or_else(|| {
            ChildSessionError::Execution(
                "logical SessionMessenger is not configured for this runtime".into(),
            )
        })?;
        let result = messenger.send_child_steering(parent, child, record).await;
        #[cfg(test)]
        if result.as_ref().is_ok_and(|receipt| {
            receipt.activation
                == Some(bamboo_domain::SessionActivationDisposition::ActivationReserved)
        }) {
            self.pause_steering_fixture(ChildSteeringTestBoundary::InboxAdmitted)
                .await;
        }
        match result {
            Ok(receipt) => match receipt.activation {
                Some(activation) => Ok(ChildSessionMessageDelivery::Activated(
                    bamboo_engine::SessionMessengerReceipt {
                        delivery: receipt.delivery,
                        activation,
                    },
                )),
                None => Ok(ChildSessionMessageDelivery::AlreadyDelivered(
                    receipt.delivery,
                )),
            },
            Err(bamboo_engine::SessionMessengerError::Activation {
                receipt, source, ..
            }) => Ok(ChildSessionMessageDelivery::ActivationPending {
                delivery: receipt,
                error: source.to_string(),
            }),
            Err(bamboo_engine::SessionMessengerError::Inbox(
                bamboo_domain::SessionInboxError::InvalidClaim(reason),
            )) if reason == bamboo_domain::CHILD_STEERING_PREDECESSOR_CHANGED => Err(
                steering_input(bamboo_domain::CHILD_STEERING_PREDECESSOR_CHANGED),
            ),
            Err(bamboo_engine::SessionMessengerError::Inbox(
                bamboo_domain::SessionInboxError::InvalidClaim(reason),
            )) if reason == "tracked_work" => Err(steering_input("tracked_work")),
            Err(error) => Err(ChildSessionError::Execution(error.to_string())),
        }
    }

    async fn drive_child_steering(
        &self,
        journal: &ChildSteeringJournal,
        mut record: ChildSteeringRecord,
        recovering: bool,
    ) -> Result<Value, ChildSessionError> {
        let Some((mut parent, mut child)) = self.steering_sessions(&record.key).await? else {
            return finish_failure(journal, record, ChildSteeringFailure::TargetChanged).await;
        };
        if let ChildSteeringPhase::Accepted { message } = &record.phase {
            if child
                .metadata
                .contains_key(bamboo_engine::ticket_runtime::TICKET_DISPATCH_KEY)
                || child.child_launch_generation() != record.predecessor_generation
            {
                return finish_failure(journal, record, ChildSteeringFailure::TargetChanged).await;
            }
            let stopped = match self.steering_running_id(&child.id).await {
                Some(run_id) if run_id == record.predecessor_run_id => {
                    if self
                        .cancel_child_run_and_wait_inner(&child.id, None, Some(&record))
                        .await
                        .is_ok()
                    {
                        true
                    } else if let Some((_, latest)) = self.steering_sessions(&record.key).await? {
                        latest.child_launch_generation() == record.predecessor_generation
                            && self.steering_terminal_stop(&latest, &record).await
                    } else {
                        false
                    }
                }
                Some(_) => {
                    return finish_failure(journal, record, ChildSteeringFailure::TargetChanged)
                        .await;
                }
                None => self.steering_terminal_stop(&child, &record).await,
            };
            if !stopped {
                return finish_failure(journal, record, ChildSteeringFailure::StopUnconfirmed)
                    .await;
            }
            record.phase = ChildSteeringPhase::Stopped {
                message: message.clone(),
            };
            journal.advance(&record).await.map_err(steering_io)?;
            #[cfg(test)]
            self.pause_steering_fixture(ChildSteeringTestBoundary::Stopped)
                .await;
            let Some(latest) = self.steering_sessions(&record.key).await? else {
                return finish_failure(journal, record, ChildSteeringFailure::TargetChanged).await;
            };
            (parent, child) = latest;
        }

        // Use the post-stop observation for both live delivery and recovery.
        // An older Host's draft may already exist. The guarded draft writer
        // verifies that exact receipt without publishing any new input.
        if record.auto_run
            && child
                .metadata
                .contains_key(bamboo_engine::ticket_runtime::TICKET_DISPATCH_KEY)
        {
            return finish_failure(journal, record, ChildSteeringFailure::TargetChanged).await;
        }
        let mut delivery = match deliver_stopped_child_steering(self, &parent, &child, &record)
            .await
        {
            Ok(result) => result,
            Err(
                ChildSessionError::InvalidArguments(_)
                | ChildSessionError::NotFound(_)
                | ChildSessionError::NotChildOfParent { .. }
                | ChildSessionError::NotChildSession(_),
            ) => {
                return finish_failure(journal, record, ChildSteeringFailure::TargetChanged).await;
            }
            Err(_) if recovering => {
                return finish_failure(journal, record, ChildSteeringFailure::DeliveryUnconfirmed)
                    .await;
            }
            Err(error) => return Err(error),
        };
        #[cfg(test)]
        self.pause_steering_fixture(ChildSteeringTestBoundary::Published)
            .await;
        let mut receipt = delivery.clone();
        if let Some(fields) = receipt.as_object_mut() {
            fields.remove("message");
            fields.remove("activation_error");
        }
        record.phase = ChildSteeringPhase::Delivered { receipt };
        journal.advance(&record).await.map_err(steering_io)?;
        delivery["operation_id"] = json!(record.key.operation_id());
        Ok(delivery)
    }

    pub async fn reconcile_child_steering(&self) -> Result<(), ChildSessionError> {
        let children = self
            .session_store
            .child_steering_ids()
            .await
            .map_err(steering_io)?;
        let mut first_error = None;
        for child_id in children {
            let result = async {
                let Some(journal) = self
                    .session_store
                    .try_lock_child_steering(&child_id)
                    .await
                    .map_err(steering_io)?
                else {
                    return Ok(());
                };
                if let Some(record) = journal
                    .current()
                    .await
                    .map_err(steering_io)?
                    .filter(|record| record.phase.is_pending())
                {
                    self.drive_child_steering(&journal, record, true).await?;
                }
                Ok(())
            }
            .await;
            if let Err(error) = result {
                tracing::warn!(%child_id, %error, "Child steering could not be reconciled");
                first_error.get_or_insert(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    async fn steering_sessions(
        &self,
        key: &ChildSteeringKey,
    ) -> Result<Option<(Session, Session)>, ChildSessionError> {
        let Some(parent) = self
            .storage
            .load_runtime_control_plane(&key.parent_id)
            .await
            .map_err(steering_io)?
        else {
            return Ok(None);
        };
        let Some(child) = self
            .storage
            .load_session(&key.child_id)
            .await
            .map_err(steering_io)?
        else {
            return Ok(None);
        };
        Ok(key
            .matches_sessions(&parent, &child)
            .then_some((parent, child)))
    }

    async fn steering_running_id(&self, child_id: &str) -> Option<String> {
        self.agent_runners
            .read()
            .await
            .get(child_id)
            .filter(|runner| matches!(runner.status, AgentStatus::Running))
            .map(|runner| runner.run_id.clone())
    }

    async fn steering_terminal_stop(&self, child: &Session, record: &ChildSteeringRecord) -> bool {
        let actor = self
            .session_store
            .inspect_actor(&child.id)
            .await
            .ok()
            .and_then(|entry| entry.activation);
        let owner_confirmed = if let Some(expected) = record.predecessor_actor.as_ref() {
            actor.as_ref().is_some_and(|activation| {
                !activation.status.is_live() && activation.matches_fence(expected)
            })
        } else {
            // Without the original Actor attempt, only the original live
            // registry can positively identify the finished execution.
            self.agent_runners
                .read()
                .await
                .get(&child.id)
                .is_some_and(|runner| {
                    runner.run_id == record.predecessor_run_id
                        && matches!(
                            runner.status,
                            AgentStatus::Completed | AgentStatus::Cancelled | AgentStatus::Error(_)
                        )
                })
        };
        child
            .last_run_status()
            .as_deref()
            .is_some_and(is_terminal_child_status)
            && !actor
                .as_ref()
                .is_some_and(|activation| activation.status.is_live())
            && owner_confirmed
            && self
                .confirm_workflow_child_stop(&child.id, None)
                .await
                .is_ok()
    }

    pub(super) async fn inspect_child_steering(
        &self,
        parent_id: &str,
        child: &Session,
    ) -> Option<Value> {
        if child.parent_session_id.as_deref() != Some(parent_id) {
            return None;
        }
        let record = match self.session_store.read_child_steering(&child.id).await {
            Ok(record) => record?,
            Err(_) => {
                return Some(json!({
                    "status": "steering_unavailable",
                    "guidance": "Check the Child steering journal and retry the inspection.",
                }))
            }
        };
        if record.key.parent_id != parent_id || record.key.child_created_at != child.created_at {
            return None;
        }
        let parent = self
            .storage
            .load_runtime_control_plane(parent_id)
            .await
            .ok()??;
        if !record.key.matches_sessions(&parent, child) {
            return None;
        }
        let mut result = steering_result(&record);
        if let ChildSteeringPhase::Delivered { .. } = &record.phase {
            result = json!({
                "operation_id": record.key.operation_id(),
                "status": "delivered",
            });
        }
        Some(result)
    }

    pub(super) async fn append_child_draft(
        &self,
        parent_id: &str,
        child_id: &str,
        message: &str,
    ) -> Result<Session, ChildSessionError> {
        let scheduler = self.scheduler()?;
        let _launch_guard = scheduler.lock_child_launch(child_id).await;
        let runners = self.agent_runners.read().await;
        let runner_active = runners.get(child_id).is_some_and(|runner| {
            matches!(runner.status, AgentStatus::Pending | AgentStatus::Running)
        });
        let saved = self
            .persistence
            .mutate_runtime_session_and_publish(
                child_id,
                || None,
                |latest| {
                    if latest.kind != SessionKind::Child {
                        return Err(ChildSessionError::NotChildSession(child_id.to_owned()));
                    }
                    if latest.parent_session_id.as_deref() != Some(parent_id) {
                        return Err(ChildSessionError::NotChildOfParent {
                            child_id: child_id.to_owned(),
                            parent_id: parent_id.to_owned(),
                        });
                    }
                    if runner_active
                        || latest.recoverable_child_launch_generation().is_some()
                        || matches!(
                            latest.last_run_status().as_deref(),
                            Some("running" | "suspended")
                        )
                    {
                        return Err(steering_input(
                            "child generation is active; use send_message for live correction",
                        ));
                    }
                    bamboo_engine::session_app::child_session::apply_child_draft_message(
                        latest, message,
                    )
                },
                |saved| {
                    self.sessions_cache.insert(
                        saved.id.clone(),
                        Arc::new(bamboo_engine::SessionSnapshot::new(saved.clone())),
                    );
                },
            )
            .await
            .map_err(|error| {
                ChildSessionError::Execution(format!(
                    "failed to append draft child message: {error}"
                ))
            })??;
        saved.ok_or_else(|| ChildSessionError::NotFound(child_id.to_owned()))
    }

    pub(super) async fn commit_child_steering_draft(
        &self,
        child: &Session,
        record: &ChildSteeringRecord,
    ) -> Result<Session, ChildSessionError> {
        let scheduler = self.scheduler()?;
        let _launch_guard = scheduler.lock_child_launch(&child.id).await;
        let runners = self.agent_runners.read().await;
        let runner_active = runners.get(&child.id).is_some_and(|runner| {
            matches!(runner.status, AgentStatus::Pending | AgentStatus::Running)
        });
        let _projection_guard = self.persistence.acquire_lock(&child.id).await;
        let saved = self
            .session_store
            .commit_stopped_child_steering_draft(&child.root_session_id, record, runner_active)
            .await
            .map_err(steering_io)?
            .ok_or_else(|| steering_input("Child steering draft target changed"))?;
        self.finish_child_save(&saved, Ok(()))?;
        Ok(saved)
    }
}

fn steering_input(reason: &'static str) -> ChildSessionError {
    ChildSessionError::InvalidArguments(reason.to_owned())
}

fn steering_io(error: std::io::Error) -> ChildSessionError {
    ChildSessionError::Execution(format!("Child steering storage: {error}"))
}

fn ensure_same_input(
    record: &ChildSteeringRecord,
    input: ChildSteeringInput<'_>,
) -> Result<(), ChildSessionError> {
    if record.matches_input(input) {
        Ok(())
    } else {
        Err(steering_input(
            "Child steering call was already used with different input",
        ))
    }
}

fn replay_child_steering(
    record: ChildSteeringRecord,
    input: ChildSteeringInput<'_>,
) -> Result<Value, ChildSessionError> {
    ensure_same_input(&record, input)?;
    let mut result = steering_result(&record);
    result["replayed"] = json!(true);
    if matches!(record.phase, ChildSteeringPhase::Delivered { .. }) {
        result["message"] = json!(input.message);
        result["parent_wait_registered"] = json!(false);
    }
    Ok(result)
}

async fn finish_failure(
    journal: &ChildSteeringJournal,
    mut record: ChildSteeringRecord,
    reason: ChildSteeringFailure,
) -> Result<Value, ChildSessionError> {
    record.phase = ChildSteeringPhase::Failed { reason };
    journal.advance(&record).await.map_err(steering_io)?;
    Ok(steering_result(&record))
}

fn steering_result(record: &ChildSteeringRecord) -> Value {
    let mut result = match &record.phase {
        ChildSteeringPhase::Accepted { .. } => json!({"status": "steering_accepted"}),
        ChildSteeringPhase::Stopped { .. } => json!({"status": "steering_delivery_pending"}),
        ChildSteeringPhase::Delivered { receipt } => receipt.clone(),
        ChildSteeringPhase::Failed { reason } => json!({
            "status": "steering_failed",
            "reason": reason,
            "guidance": reason.guidance(),
        }),
    };
    result["operation_id"] = json!(record.key.operation_id());
    result["child_session_id"] = json!(record.key.child_id);
    result
}
