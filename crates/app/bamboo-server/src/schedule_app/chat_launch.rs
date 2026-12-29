//! Activate and dispatch a saved chat. Workflow execution branches off before
//! this stage and never reserves a chat runner here.
use super::*;
use bamboo_engine::execution::{
    create_event_forwarder_with_root_actor, spawn_session_execution, SessionExecutionArgs,
};

impl Launch<'_> {
    pub(in crate::schedule_app::manager) async fn run(
        self,
        ctx: ScheduleContext,
        job: ScheduleRunJob,
        ordinary_run_owners: &OrdinaryRunOwners,
    ) -> Result<ScheduleRunLifecycleResult, String> {
        let Self {
            session_id,
            mut session,
            resolved,
            publication,
            session_bound,
            native_execution,
        } = self;
        log_prepared(&job, &session_id, &resolved);
        if !executable(&job, &session) {
            publication.abandon().await;
            return Ok(ScheduleRunLifecycleResult::Terminal(
                ScheduleRunStatus::Success,
            ));
        }
        let session_tx = get_or_create_event_sender(&ctx.session_event_senders, &session_id).await;
        let Some(execution_reservation) = publication
            .claim(&ctx, &session_id, &mut session, requires_binding(&resolved))
            .await?
        else {
            return Ok(ScheduleRunLifecycleResult::Terminal(
                ScheduleRunStatus::Skipped,
            ));
        };
        let root_publication = execution_reservation.root_actor_writer().map(|owner| {
            bamboo_engine::events::RootActorEventPublication::new(
                ctx.persistence.storage().clone(),
                ctx.root_account_sink
                    .clone()
                    .expect("required Root sink checked before binding"),
                owner,
            )
        });

        // A scheduled run may never have a live subscriber. Starting the relay
        // here is idempotent with a later SSE or WebSocket connection.
        crate::app_state::session_events::ensure_notification_relay(
            &ctx.notification_relay,
            &session_id,
            session_tx.clone(),
        );

        let (mpsc_tx, _forwarder_handle, history_commit_barrier) =
            create_event_forwarder_with_root_actor(
                session_id.clone(),
                execution_reservation.run_id().to_string(),
                session_tx,
                ctx.agent_runners.clone(),
                ctx.account_feed_inbox,
                root_publication,
            );

        // Keep the occurrence registered through its completion callback.
        let ordinary_run = if session_bound {
            OrdinaryRunRegistration::new(
                ordinary_run_owners,
                &job,
                &session_id,
                execution_reservation.run_id(),
            )
        } else {
            None
        };

        let (execution_reservation, on_complete, bash_resume_hook) =
            if let Some(native) = native_execution {
                native_completion(native, ordinary_run, execution_reservation).await?
            } else {
                let completion = ordinary_completion(
                    job,
                    ordinary_run,
                    &execution_reservation,
                    ctx.schedule_store,
                    ctx.notification_relay,
                );
                (execution_reservation, completion, None)
            };

        // Custom contexts use this fixed snapshot. The standard Agent factory
        // supplies its own live resolver for each run.
        let roster = resolved.model_roster;
        let auxiliary = AuxiliaryModelConfig {
            fast_model_name: roster.fast_model(),
            fast_model_provider: roster.fast_model_provider(),
            background_model_name: roster.background_model(),
            background_model_provider: roster.background_model_provider(),
            summarization_model_name: roster.summarization_model(),
            summarization_model_provider: roster.summarization_model_provider(),
            ..Default::default()
        };
        let agent = match resolved.model_gold_resolver {
            Some(policy) => Arc::new(ctx.agent.with_composed_gold_target_resolver(policy)),
            None => ctx.agent,
        };
        spawn_session_execution(SessionExecutionArgs {
            agent,
            session_id,
            session,
            execution_reservation,
            tools_override: Some(ctx.tools),
            provider_override: resolved.model_provider,
            model_roster: roster,
            reasoning_effort: resolved.reasoning_effort,
            reasoning_effort_source: "schedule".to_string(),
            auxiliary_model_resolver: Some(Arc::new(move || auxiliary.clone())),
            // Scheduled runs use the per-run disabled snapshot (#136 lives on the
            // interactive agent path; a scheduled task is a discrete run).
            disabled_filter_resolver: None,
            disabled_tools: None,
            disabled_skill_ids: None,
            selected_skill_ids: None,
            selected_skill_mode: None,
            mpsc_tx,
            history_commit_barrier,
            image_fallback: None,
            gold_config: resolved.gold_config,
            // Guardian review is not wired into the schedule path for now.
            guardian_config: None,
            guardian_spawner: None,
            bash_resume_hook,
            bash_completion_sink: None,
            app_data_dir: ctx.app_data_dir,
            // Scheduled runs have no per-request override channel; the
            // config-level default (issue #221) still applies.
            run_budget: None,
            runners: ctx.agent_runners,
            sessions_cache: ctx.sessions_cache,
            on_complete: Some(on_complete),
            // Scheduled runs are root sessions — no parent to wake.
            child_completion_handler: None,
        });

        Ok(ScheduleRunLifecycleResult::BackgroundExecutionInProgress)
    }
}

fn log_prepared(job: &ScheduleRunJob, session_id: &str, resolved: &ResolvedRunConfig) {
    tracing::info!(
        "[schedule:{}] prepared session {} (auto_execute={}, model={}, model_source={}, reasoning_effort={}, reasoning_source={})",
        job.schedule_id,
        session_id,
        job.run_config.auto_execute,
        primary_model(resolved),
        if schedule_override(job.run_config.model.as_deref()).is_some() {
            "schedule.run_config.model"
        } else {
            "resolved"
        },
        resolved.reasoning_effort.map(|value| value.as_str()).unwrap_or("none"),
        if job.run_config.reasoning_effort.is_some() {
            "schedule.run_config.reasoning_effort"
        } else {
            "resolved"
        }
    );
}

impl Publication {
    /// Reserve and bind before publishing a relay. A continuation still owns
    /// the reservation it needed to append the turn before publication.
    async fn claim(
        self,
        ctx: &ScheduleContext,
        session_id: &str,
        session: &mut Session,
        configured: bool,
    ) -> Result<Option<SessionExecutionReservation>, String> {
        let (mut reservation, fresh) = match self {
            Self::Continued(reservation) => (reservation, None),
            Self::Fresh(initial) => {
                let Some(reservation) = reserve_chat_execution(ctx, session_id).await else {
                    return Ok(None);
                };
                (reservation, Some(initial))
            }
        };
        if ctx
            .agent
            .persistence()
            .root_actor_execution_required(session)
            && ctx.root_account_sink.is_none()
        {
            reservation.abandon().await;
            return Err("Root schedule execution requires its Host account sink".into());
        }
        if fresh.is_some() {
            reservation = bind_chat_root(ctx, session, reservation).await?;
        }
        if configured {
            if let Err(error) = commit_chat_profile(
                reservation.execution_persistence(),
                session,
                fresh.as_deref(),
            )
            .await
            {
                reservation.abandon().await;
                return Err(format!(
                    "Scheduled startup profile was not committed: {error}"
                ));
            }
        }

        Ok(Some(reservation))
    }
}

/// Recheck the exact configured model pair after claiming the Root. Legacy
/// injected agents have no configured binding and never enter this path.
async fn commit_chat_profile(
    persistence: Option<Arc<dyn bamboo_domain::RuntimeSessionPersistence>>,
    session: &mut Session,
    fresh: Option<&Session>,
) -> io::Result<()> {
    let persistence = persistence.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::Unsupported,
            "configured Schedule startup requires a bound Root writer",
        )
    })?;
    // The saved turn has remained read-only since publication. Only a
    // continuation lacks a pinned cache read, and only it needs a copy.
    let continued;
    let expected = match fresh {
        Some(initial) => initial,
        None => {
            continued = session.clone();
            &continued
        }
    };
    persistence
        .save_bound_startup_session(session, expected)
        .await
}

/// A native shell continuation must update the very same occurrence only
/// after the actor's final history commit.
async fn native_completion(
    native: &Arc<NativeScheduleExecution>,
    ordinary_run: Option<OrdinaryRunRegistration>,
    mut execution_reservation: SessionExecutionReservation,
) -> Result<
    (
        SessionExecutionReservation,
        SessionCompletionHook,
        Option<Arc<dyn bamboo_engine::BashResumeHook>>,
    ),
    String,
> {
    let Some(registration) = ordinary_run else {
        execution_reservation.abandon().await;
        return Err("native Schedule has no exact occurrence owner".into());
    };
    let hook = match native.hook() {
        Ok(hook) => hook,
        Err(error) => {
            execution_reservation.abandon().await;
            return Err(error.to_string());
        }
    };
    let (before, after) = native.completion_hooks(registration, hook.clone(), None);
    if let Err(error) = execution_reservation.set_history_committed_hook(after) {
        execution_reservation.abandon().await;
        return Err(error.to_string());
    }
    Ok((execution_reservation, before, Some(hook)))
}

/// Stage the visible outcome before the engine persists the final session.
/// Check the terminal marker against the full answer, before excerpting it.
fn ordinary_completion(
    job: ScheduleRunJob,
    ordinary_run: Option<OrdinaryRunRegistration>,
    execution: &SessionExecutionReservation,
    schedule_store: Arc<ScheduleStore>,
    relay: crate::app_state::session_events::NotificationRelayDeps,
) -> SessionCompletionHook {
    let execution_run_id = execution.run_id().to_owned();
    let log_session_id = execution.session_id().to_owned();
    let ScheduleRunJob {
        schedule_id,
        run_id,
        schedule_name,
        run_config,
        ..
    } = job;
    let terminal_marker = run_config.terminal_marker;
    Box::new(move |outcome, session| {
        Box::pin(async move {
            let _ordinary_run = ordinary_run;
            let status = stage_ordinary_schedule_outcome(session, &outcome);
            let matched = status == ScheduleRunStatus::Success
                && matches_terminal_marker(session, &execution_run_id, terminal_marker.as_deref());
            let stopped = schedule_store
                .finish_chat_occurrence(&schedule_id, &run_id, status, matched)
                .await
                .unwrap_or_else(|error| {
                    tracing::warn!(
                        schedule_id = %schedule_id, run_id = %run_id,
                        session_id = %log_session_id, %error, "failed to publish schedule outcome"
                    );
                    false
                });
            notify_ordinary_schedule_outcome(
                &relay,
                &schedule_name,
                &session.id,
                status,
                final_assistant_excerpt(&session.messages),
                stopped,
            )
            .await;
        })
    })
}
