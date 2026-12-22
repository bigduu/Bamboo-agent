use super::*;
use bamboo_domain::session::{
    SCHEDULE_NATIVE_CHECKPOINT_METADATA_KEY as CHECKPOINT_KEY,
    SCHEDULE_NATIVE_POLICY_METADATA_KEY as POLICY_KEY,
};
use bamboo_domain::{
    BackgroundExecStopReceipt, BackgroundExecWaitOwner, HumanInputMark, ProviderModelRef,
    ScheduleRunRecord, SessionMessageEnvelope,
};
use bamboo_engine::execution::agent_spawn::{
    SessionActorRetiredHook, SessionExecutionOutcome, SessionHistoryCommittedHook,
};
use bamboo_engine::model_config_helper::{try_resolve_primary_model, ResolvedPrimaryModel};
use bamboo_engine::session_app::child_completion_coordinator::{
    BackgroundExecStopOutcome, ChildCompletionCoordinator, RootShellResume,
};
use bamboo_engine::BashResumeHook;
use bamboo_tools::tools::exec_command::BackgroundExecJob;
use serde::{Deserialize, Serialize};
use std::sync::Weak;

#[derive(Serialize, Deserialize)]
struct CapturedSchedulePolicy {
    schedule_name: String,
    target: ProviderModelRef,
    injected_provider: bool,
    gold: Option<GoldConfig>,
}

#[derive(Serialize, Deserialize)]
struct ScheduleCheckpoint {
    run_id: String,
    schedule_run_id: String,
    status: ScheduleRunStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    wait_human_input: Option<HumanInputMark>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    outcome_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    assistant_excerpt: Option<String>,
    #[serde(default)]
    marker_matched: bool,
}

impl ScheduleCheckpoint {
    fn for_occurrence(session: &Session, run_id: &str) -> io::Result<Option<Self>> {
        let Some(raw) = session.metadata.get(CHECKPOINT_KEY) else {
            return Ok(None);
        };
        let checkpoint: Self = serde_json::from_str(raw)?;
        Ok((checkpoint.schedule_run_id == run_id).then_some(checkpoint))
    }

    fn superseded_by_human(&self, session: &Session) -> bool {
        let latest = session
            .agent_runtime_state
            .as_ref()
            .and_then(|runtime| runtime.last_human_input.as_ref());
        let Some(mark) = latest.filter(|mark| self.wait_human_input.as_ref() != Some(*mark)) else {
            return false;
        };
        let Some(admission) = session.session_inbox_admission() else {
            return false;
        };
        // Human engagement also reaches the runtime sidecar. Require the UI
        // input and admission receipt committed together in Main.
        session
            .messages
            .iter()
            .rev()
            .filter(|message| message.role == Role::User && message.created_at == mark.at)
            .filter_map(|message| {
                let raw = message.metadata.as_ref()?.get("session_message")?;
                let envelope = SessionMessageEnvelope::deserialize(raw).ok()?;
                bamboo_domain::is_matching_session_message(message, &envelope).then_some(envelope)
            })
            .any(|envelope| {
                envelope.target_session_id == session.id
                    && envelope.created_at == mark.at
                    && envelope.is_human_interactive_input()
                    && admission.contains(&envelope.id)
            })
    }
}

pub(super) fn has_checkpoint(session: &Session, run_id: &str) -> io::Result<bool> {
    Ok(ScheduleCheckpoint::for_occurrence(session, run_id)?.is_some())
}

fn background_wait_handle(session: &Session) -> Option<&str> {
    session
        .metadata
        .get("runtime.background_exec_id")
        .filter(|handle| BackgroundExecWaitOwner::capture(session, handle).is_some())
        .map(String::as_str)
}

/// The standard Host can recover the same scheduled tool surface after a
/// command hands control back through the ordinary Root Inbox.
pub(super) struct NativeScheduleExecution {
    context: ScheduleContext,
    coordinator: Weak<ChildCompletionCoordinator>,
    config: Arc<RwLock<bamboo_llm::Config>>,
    registry: Arc<bamboo_llm::ProviderRegistry>,
    owners: OrdinaryRunOwners,
    shutdown: CancellationToken,
}

impl NativeScheduleExecution {
    pub(super) fn new(
        context: ScheduleContext,
        coordinator: &Arc<ChildCompletionCoordinator>,
        config: Arc<RwLock<bamboo_llm::Config>>,
        registry: Arc<bamboo_llm::ProviderRegistry>,
        owners: OrdinaryRunOwners,
        shutdown: CancellationToken,
    ) -> Arc<Self> {
        let runtime = Arc::new(Self {
            context,
            coordinator: Arc::downgrade(coordinator),
            config,
            registry,
            owners,
            shutdown,
        });
        let weak = Arc::downgrade(&runtime);
        coordinator.set_root_shell_resume_resolver(Arc::new(move |session, execution_id| {
            let runtime = weak.upgrade();
            Box::pin(async move {
                match runtime {
                    Some(runtime) => runtime.resume(session, execution_id).await,
                    None if session.metadata.contains_key(POLICY_KEY) => Err(io::Error::other(
                        "native Schedule execution owner is unavailable",
                    )),
                    None => Ok(None),
                }
            })
        }));
        runtime
    }

    pub(super) fn capture_policy(
        &self,
        session: &mut Session,
        schedule_name: &str,
        resolved: &ResolvedRunConfig,
    ) -> io::Result<()> {
        let provider = resolved
            .model_roster
            .provider_name
            .as_deref()
            .filter(|provider| !provider.trim().is_empty())
            .ok_or_else(|| io::Error::other("native Schedule has no resolved provider"))?;
        let mut target = ProviderModelRef::new(provider, &session.model);
        target.reasoning_effort = resolved.reasoning_effort;
        let policy = CapturedSchedulePolicy {
            schedule_name: schedule_name.to_owned(),
            target,
            injected_provider: resolved.model_is_injected,
            gold: resolved.gold_config.clone(),
        };
        session
            .metadata
            .insert(POLICY_KEY.into(), serde_json::to_string(&policy)?);
        Ok(())
    }

    pub(super) fn hook(&self) -> io::Result<Arc<ScheduledShellHook>> {
        self.coordinator
            .upgrade()
            .map(|coordinator| {
                Arc::new(ScheduledShellHook {
                    coordinator,
                    pending_job: Mutex::new(None),
                })
            })
            .ok_or_else(|| io::Error::other("native Schedule shell coordinator is unavailable"))
    }

    pub(super) fn completion_hooks(
        self: &Arc<Self>,
        registration: OrdinaryRunRegistration,
        handoff: Arc<ScheduledShellHook>,
        outcome_reason: Option<String>,
    ) -> (SessionCompletionHook, SessionHistoryCommittedHook) {
        let run_id = registration.execution_run_id.clone();
        let schedule_run_id = registration.run_id.clone();
        let store = self.context.schedule_store.clone();
        #[cfg(all(test, unix))]
        let legacy_hook = handoff.clone();
        let before: SessionCompletionHook = Box::new(
            move |outcome: SessionExecutionOutcome, session: &mut Session| {
                Box::pin(async move {
                    #[cfg(all(test, unix))]
                    tests::restore_legacy_fixture(&schedule_run_id, &run_id, session, &legacy_hook)
                        .await;
                    let status = if outcome.success && background_wait_handle(session).is_some() {
                        #[cfg(all(test, unix))]
                        tests::pause_before_handoff(&schedule_run_id).await;
                        ScheduleRunStatus::Running
                    } else {
                        stage_ordinary_schedule_outcome(session, &outcome)
                    };
                    // Check the full final response before excerpt truncation. Persist
                    // the result with this occurrence so replay never reads a later turn.
                    let marker_matched = status == ScheduleRunStatus::Success
                        && store
                            .get_run_record(&schedule_run_id)
                            .await
                            .is_some_and(|record| {
                                matches_terminal_marker(
                                    session,
                                    &run_id,
                                    record.terminal_marker.as_deref(),
                                )
                            });
                    let checkpoint = ScheduleCheckpoint {
                        marker_matched,
                        run_id,
                        schedule_run_id,
                        status,
                        wait_human_input: session
                            .agent_runtime_state
                            .as_ref()
                            .filter(|_| status == ScheduleRunStatus::Running)
                            .and_then(|runtime| runtime.last_human_input.clone()),
                        outcome_reason,
                        assistant_excerpt: matches!(
                            status,
                            ScheduleRunStatus::Success | ScheduleRunStatus::Failed
                        )
                        .then(|| final_assistant_excerpt(&session.messages))
                        .flatten(),
                    };
                    match serde_json::to_string(&checkpoint) {
                        Ok(value) => {
                            session.metadata.insert(CHECKPOINT_KEY.into(), value);
                        }
                        Err(error) => {
                            tracing::warn!(%error, "could not encode native Schedule outcome")
                        }
                    }
                })
            },
        );

        let runtime = self.clone();
        let after: SessionHistoryCommittedHook = Box::new(move |session: &Session| {
            Box::pin(async move {
                let job = handoff.pending_job.lock().unwrap().take();
                if let Some(job) =
                    job.filter(|job| background_wait_handle(session) == Some(job.id()))
                {
                    let resume: SessionActorRetiredHook = Box::new(move |saved: &Session| {
                        Box::pin(async move {
                            // Retire the old target before making the wait eligible
                            // to resume. Any accepted Stop belongs to this handoff.
                            if let Some(owner) = registration
                                .release()
                                .filter(|owner| owner.cancellation_acknowledged)
                            {
                                if !runtime
                                    .handoff_stop_needs_monitor(&owner, &registration.run_id)
                                    .await
                                {
                                    return;
                                }
                            }
                            handoff
                                .coordinator
                                .arrange_bound_exec_self_resume(job, saved);
                        })
                    });
                    return Some(resume);
                }
                let _registration = registration;
                if let Err(error) = runtime.publish_terminal(session).await {
                    tracing::warn!(session_id = %session.id, %error, "native Schedule terminal record remains pending");
                }
                None
            })
        });
        (before, after)
    }

    /// Only a persisted but unconfirmed Stop still needs the process monitor.
    /// An accepted request must not become a normal completion wake after an
    /// interrupted intent write.
    async fn handoff_stop_needs_monitor(&self, owner: &OrdinaryRunOwner, run_id: &str) -> bool {
        let mut delay = Duration::from_millis(100);
        loop {
            match self
                .cancel_suspended(&owner.schedule_id, run_id, &owner.session_id)
                .await
            {
                Ok(outcome) => return outcome == BackgroundExecStopOutcome::Unconfirmed,
                Err(error) => {
                    tracing::warn!(%run_id, %error, "native Schedule handoff stop could not be saved")
                }
            }
            tokio::select! {
                _ = self.shutdown.cancelled() => return false,
                _ = tokio::time::sleep(delay) => {
                    delay = (delay * 2).min(Duration::from_secs(15));
                }
            }
        }
    }

    async fn active_record(&self, session: &Session) -> Option<ScheduleRunRecord> {
        if session.kind != bamboo_domain::SessionKind::Root
            || !session.authority_identity.is_ordinary()
        {
            return None;
        }
        let schedule_id = session.metadata.get("created_by_schedule_id")?;
        let run_id = session.metadata.get("schedule_run_id")?;
        self.context
            .schedule_store
            .get_run_record(run_id)
            .await
            .filter(|record| {
                &record.schedule_id == schedule_id
                    && record.status == ScheduleRunStatus::Running
                    && record.workflow_run_id.is_none()
                    && record.session_id.as_deref() == Some(session.id.as_str())
                    && record.session_created_at == Some(session.created_at)
            })
    }

    async fn resume(
        self: &Arc<Self>,
        session: &Session,
        execution_id: &str,
    ) -> io::Result<Option<RootShellResume>> {
        let Some(record) = self.active_record(session).await else {
            return Ok(None);
        };
        if ScheduleCheckpoint::for_occurrence(session, &record.run_id)?
            .is_some_and(|checkpoint| checkpoint.status.is_terminal())
        {
            return Ok(None);
        }
        let (provider, gold_config) = match self.resolve_policy(session).await {
            Ok((provider, gold)) => (Ok(provider), gold),
            Err(error) => {
                tracing::warn!(session_id = %session.id, %error, "captured native Schedule policy could not be restored");
                (
                    Err("The recorded Schedule execution policy is unavailable.".into()),
                    None,
                )
            }
        };
        let bash_resume_hook = self.hook()?;
        let registration = OrdinaryRunRegistration::for_ids(
            &self.owners,
            &record.schedule_id,
            &record.run_id,
            &session.id,
            execution_id,
        )
        .ok_or_else(|| {
            io::Error::other("native Schedule occurrence already has an execution owner")
        })?;
        let reason = provider
            .is_err()
            .then(|| "native_schedule_resume_policy_unavailable".into());
        let (on_complete, on_history_committed) =
            self.completion_hooks(registration, bash_resume_hook.clone(), reason);
        Ok(Some(RootShellResume {
            agent: self.context.agent.clone(),
            tools: self.context.tools.clone(),
            provider,
            gold_config,
            bash_resume_hook,
            on_complete,
            on_history_committed,
        }))
    }

    async fn resolve_policy(
        &self,
        session: &Session,
    ) -> io::Result<(ResolvedPrimaryModel, Option<GoldConfig>)> {
        let raw_policy = session
            .metadata
            .get(POLICY_KEY)
            .ok_or_else(|| io::Error::other("captured native Schedule policy is missing"))?;
        let policy: CapturedSchedulePolicy = serde_json::from_str(raw_policy)?;
        if policy.target.model != session.model
            || policy.target.reasoning_effort != session.reasoning_effort
            || !session
                .agent_runtime_state
                .as_ref()
                .is_some_and(|runtime| runtime.no_human_approver)
        {
            return Err(io::Error::other("native Schedule resume policy changed"));
        }
        let config = self.config.read().await.clone();
        let provider = if policy.injected_provider {
            let provider = unconfigured_injected_schedule_provider(
                &config,
                &self.registry,
                &policy.target,
                Some(self.context.agent.as_ref()),
            )
            .map_err(io::Error::other)?
            .ok_or_else(|| {
                io::Error::other("recorded injected Schedule provider is unavailable")
            })?;
            ResolvedPrimaryModel {
                target: policy.target,
                provider,
                managed_origin: None,
            }
        } else {
            let provider = try_resolve_primary_model(&config, &self.registry, &policy.target)
                .map_err(io::Error::other)?;
            if provider.target.provider != policy.target.provider
                || provider.target.model != policy.target.model
            {
                return Err(io::Error::other(
                    "recorded Schedule provider or model changed",
                ));
            }
            provider
        };
        Ok((provider, policy.gold))
    }

    async fn publish_terminal(&self, session: &Session) -> io::Result<()> {
        let Some(record) = self.active_record(session).await else {
            return Ok(());
        };
        let Some(checkpoint) = ScheduleCheckpoint::for_occurrence(session, &record.run_id)? else {
            return Ok(());
        };
        let (status, reason) = if checkpoint.status == ScheduleRunStatus::Running {
            let reset = session
                .conversation_reset_sha256()
                .map_err(io::Error::other)?;
            if BackgroundExecStopReceipt::confirms_run(
                session,
                &checkpoint.run_id,
                reset.as_deref(),
            ) {
                (ScheduleRunStatus::Cancelled, None)
            } else if checkpoint.superseded_by_human(session) {
                (
                    ScheduleRunStatus::Cancelled,
                    Some("native_schedule_wait_superseded".into()),
                )
            } else {
                return Ok(());
            }
        } else {
            (checkpoint.status, checkpoint.outcome_reason)
        };
        let published = self
            .context
            .schedule_store
            .finish_native_occurrence(
                &record.schedule_id,
                &record.run_id,
                session,
                status,
                reason,
                checkpoint.marker_matched,
            )
            .await?;
        if let Some(stopped) = published.filter(|_| status != ScheduleRunStatus::Cancelled) {
            let policy = session
                .metadata
                .get(POLICY_KEY)
                .and_then(|raw| serde_json::from_str::<CapturedSchedulePolicy>(raw).ok());
            notify_ordinary_schedule_outcome(
                &self.context.notification_relay,
                policy
                    .as_ref()
                    .map_or("Schedule", |policy| policy.schedule_name.as_str()),
                &session.id,
                status,
                checkpoint.assistant_excerpt,
                stopped,
            )
            .await;
        }
        Ok(())
    }

    pub(super) async fn reconcile_finished(&self) {
        for record in self
            .context
            .schedule_store
            .list_running_native_occurrences()
            .await
        {
            if self.owners.lock().unwrap().contains_key(&record.run_id) {
                continue;
            }
            let Some(session_id) = record.session_id.as_deref() else {
                continue;
            };
            let result = async {
                if let Some(session) = self
                    .context
                    .persistence
                    .storage()
                    .load_session(session_id)
                    .await?
                {
                    self.publish_terminal(&session).await?;
                }
                Ok::<(), io::Error>(())
            }
            .await;
            if let Err(error) = result {
                tracing::warn!(%session_id, %error, "native Schedule terminal reconciliation failed");
            }
        }
    }

    pub(super) async fn cancel_suspended(
        &self,
        schedule_id: &str,
        run_id: &str,
        session_id: &str,
    ) -> io::Result<BackgroundExecStopOutcome> {
        use BackgroundExecStopOutcome::{NotCurrent, Stopped};
        let Some(coordinator) = self.coordinator.upgrade() else {
            return Ok(NotCurrent);
        };
        let storage = self.context.persistence.storage();
        let Some(session) = storage.load_session(session_id).await? else {
            return Ok(NotCurrent);
        };
        let Some(record) = self.active_record(&session).await else {
            return Ok(NotCurrent);
        };
        if record.schedule_id != schedule_id || record.run_id != run_id {
            return Ok(NotCurrent);
        }
        let Some(checkpoint) = ScheduleCheckpoint::for_occurrence(&session, run_id)? else {
            return Ok(NotCurrent);
        };
        let Some(handle) = session
            .metadata
            .get("runtime.background_exec_id")
            .filter(|handle| {
                checkpoint.status == ScheduleRunStatus::Running
                    && session.background_exec_wait_run_id(handle)
                        == Some(checkpoint.run_id.as_str())
            })
        else {
            return Ok(NotCurrent);
        };
        #[cfg(all(test, unix))]
        if tests::interrupt_stop_attempt(run_id) {
            return Err(io::Error::other(
                "injected interruption before the Stop intent write",
            ));
        }
        let outcome = coordinator.stop_background_exec(session_id, handle).await?;
        if outcome == Stopped {
            if let Err(error) = self
                .context
                .schedule_store
                .finish_native_occurrence(
                    schedule_id,
                    run_id,
                    &session,
                    ScheduleRunStatus::Cancelled,
                    None,
                    false,
                )
                .await
            {
                tracing::warn!(%run_id, %error, "confirmed native Schedule stop awaits occurrence reconciliation");
            }
        }
        Ok(outcome)
    }
}

pub(super) struct ScheduledShellHook {
    coordinator: Arc<ChildCompletionCoordinator>,
    pending_job: Mutex<Option<BackgroundExecJob>>,
}

impl BashResumeHook for ScheduledShellHook {
    fn supports_legacy_bash(&self) -> bool {
        false
    }

    fn arrange_bash_self_resume(&self, _: String, _: Vec<String>) {}

    fn supports_background_exec(&self) -> bool {
        self.coordinator.supports_background_exec()
    }

    fn supports_unattended_background_exec(&self) -> bool {
        true
    }

    fn arrange_bound_exec_self_resume(&self, job: BackgroundExecJob, _: &Session) {
        self.pending_job.lock().unwrap().replace(job);
    }
}

#[cfg(all(test, unix))]
#[path = "native_execution_tests.rs"]
mod tests;
