//! Canonical child-session spawn core (anti-fork single implementation).
//!
//! [`run_child_spawn`] is the **one** place that loads a child session, reserves
//! its runner, wires the event forwarder + heartbeat + watchdog, builds the full
//! [`ExecuteRequest`], runs the child loop, and publishes the terminal child
//! completion. Both the background scheduler and the ergonomic
//! [`crate::sdk::runner::ChildRunner`] delegate here so behavior — event
//! ordering, status strings, and field set — stays identical across entry points.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

use bamboo_agent_core::{AgentEvent, Role, SessionKind};
use bamboo_domain::{
    AgentRuntimeState, AgentStatusState, SuspensionState, WaitingForBashState,
    WaitingForChildrenState,
};

use crate::runtime::execution::event_forwarder::create_event_forwarder_for_account;
use crate::runtime::execution::runner_lifecycle::{
    finalize_runner, finalize_runner_exact, try_reserve_runner,
};
use crate::runtime::execution::session_events::get_or_create_event_sender;
use crate::runtime::execution::spawn::{
    notify_child_startup_blocked, publish_child_completion, publish_child_completion_parts,
    watch_child_liveness, watchdog_policy_for_session, ChildLaunch, ChildLaunchGuard,
    ChildPreparationError, ChildStartup, ChildStartupWait, SpawnContext, SpawnJob,
    RESUME_WAIT_CANCELLED_MESSAGE, ROOT_CHILD_ACTIVATION_BUDGET_MESSAGE,
    ROOT_CHILD_ADMISSION_LIMIT_MESSAGE, ROOT_WAIT_CANCELLED_MESSAGE,
};
use crate::runtime::execution::SessionExecutionReservation;

type HostWaitSnapshot = (
    Option<WaitingForChildrenState>,
    Option<WaitingForBashState>,
    Option<Box<bamboo_domain::ConditionSuspension>>,
);

fn host_wait_snapshot(session: &bamboo_agent_core::Session) -> HostWaitSnapshot {
    crate::runtime::runner::state_bridge::read_runtime_state(session)
        .map(|state| {
            (
                state.waiting_for_children,
                state.waiting_for_bash,
                state.waiting_for_conditions,
            )
        })
        .unwrap_or((None, None, None))
}

/// Reconcile actor execution with the host-owned durable wait control plane.
///
/// `Some` means the durable read succeeded and is authoritative, including
/// `(None, None, None)` (a completion cleared the wait). `None` means the read was
/// unavailable; preserve the prepared in-memory wait and fail closed by
/// re-suspending rather than publishing a false terminal completion.
fn reconcile_actor_host_wait(
    session: &mut bamboo_agent_core::Session,
    durable: Option<HostWaitSnapshot>,
    run_id: &str,
) {
    if session
        .metadata
        .get("runtime.suspend_reason")
        .is_some_and(|reason| !reason.trim().is_empty())
    {
        return;
    }

    let durable_available = durable.is_some();
    let mut runtime_state = crate::runtime::runner::state_bridge::read_runtime_state(session)
        .unwrap_or_else(|| AgentRuntimeState::new(run_id));
    if let Some((waiting_for_children, waiting_for_bash, waiting_for_conditions)) = durable {
        runtime_state.waiting_for_conditions = waiting_for_conditions;
        runtime_state.waiting_for_children = waiting_for_children;
        runtime_state.waiting_for_bash = waiting_for_bash;
    }
    let reason = if runtime_state.waiting_for_children.is_some() {
        Some(("waiting_for_children", "ChildCompletion"))
    } else if runtime_state.waiting_for_conditions.is_some() {
        Some(("waiting_for_conditions", "ConditionCompletion"))
    } else if runtime_state.waiting_for_bash.is_some() {
        Some(("waiting_for_bash", "BashCompletion"))
    } else {
        None
    };
    if let Some((reason, hook_point)) = reason {
        runtime_state.status = AgentStatusState::Suspended;
        runtime_state.suspension = Some(SuspensionState {
            reason: reason.to_string(),
            suspended_at: Utc::now(),
            resumable: true,
            hook_point: Some(hook_point.to_string()),
        });
        session
            .metadata
            .insert("runtime.suspend_reason".to_string(), reason.to_string());
    } else if durable_available
        && runtime_state.suspension.as_ref().is_some_and(|suspension| {
            matches!(
                suspension.reason.as_str(),
                "waiting_for_children" | "waiting_for_bash" | "waiting_for_conditions"
            )
        })
    {
        // A successful durable read that cleared the wait wins over a stale
        // prepared snapshot.
        runtime_state.suspension = None;
        if runtime_state.status == AgentStatusState::Suspended {
            runtime_state.status = AgentStatusState::Idle;
        }
    }
    crate::runtime::runner::state_bridge::write_runtime_state(session, &runtime_state);
    // Keep the rolling-upgrade/raw-reader mirror coherent with the typed
    // control plane. A stale legacy Idle must never mask typed Suspended.
    if let Ok(serialized) = serde_json::to_string(&runtime_state) {
        session
            .metadata
            .insert("agent.runtime.state".to_string(), serialized);
    }
}

/// Launch a single child spawn job.
///
/// This sets up the child run and **spawns the actual execution onto a
/// background task**, returning `Ok(())` once the run has been *started* — not
/// when it completes. Completion (and persistence finalize) is observed via the
/// `SubAgentCompleted` event on the parent stream, not via this return value.
/// `Err` is only returned for synchronous setup failures (e.g. child session
/// not found) before the background task is spawned.
///
/// Preserves EXACTLY the canonical behavior:
/// - Launch wrappers own announcements: [`crate::execution::SpawnScheduler`]
///   publishes before queued/reserved jobs become runnable, while
///   [`crate::sdk::runner::ChildRunner`] announces direct SDK launches.
/// - Event forwarder + 5s heartbeat tasks, watchdog, runner reservation.
/// - Full real [`ExecuteRequest`] field set incl. split provider fields.
/// - Terminal status strings `completed | cancelled | error | skipped | timeout`.
pub async fn run_child_spawn(ctx: SpawnContext, job: SpawnJob) -> Result<(), String> {
    let launch = ctx.child_launch(job);
    run_spawn_job(ctx, launch, None, None).await
}

/// The scheduler holds the same child launch guard used by parent cancellation
/// until this invocation owns a runner and has attempted its running marker.
pub(crate) async fn run_spawn_job(
    ctx: SpawnContext,
    launch: ChildLaunch,
    guard: Option<ChildLaunchGuard>,
    startup: Option<ChildStartup>,
) -> Result<(), String> {
    let startup = startup.filter(|_| guard.is_some());
    await_owned_child_setup(run_child_spawn_inner(ctx, launch, None, guard, startup)).await
}

/// Canonical child activation using a runner slot already reserved by the
/// logical-session activation router.
pub(crate) async fn run_child_spawn_reserved(
    ctx: SpawnContext,
    launch: ChildLaunch,
    reservation: SessionExecutionReservation,
) -> Result<(), String> {
    await_owned_child_setup(run_child_spawn_inner(
        ctx,
        launch,
        Some(reservation),
        None,
        None,
    ))
    .await
}

/// Setup owns reservations and may already have claimed the backend Actor.
/// Dropping the caller's wait must not abandon a half-prepared execution. The
/// task runs through coordinator handoff or explicit startup cleanup; its result
/// still means only "started", never full Child completion.
async fn await_owned_child_setup(
    setup: impl std::future::Future<Output = Result<(), String>> + Send + 'static,
) -> Result<(), String> {
    tokio::spawn(setup)
        .await
        .map_err(|error| format!("Child setup task failed: {error}"))?
}

/// Local publication helpers do not own external writes, but must be gone
/// before the logical runner becomes replaceable. Abort-on-drop also prevents
/// a coordinator panic from detaching a perpetual heartbeat or forwarder.
struct LocalChildAuxiliaryTasks {
    done: CancellationToken,
    tasks: Vec<(&'static str, tokio::task::JoinHandle<()>)>,
}
impl LocalChildAuxiliaryTasks {
    async fn drain(mut self) -> Result<(), String> {
        self.done.cancel();
        // This generic Child forwarder has no cancellation receiver. Waiting
        // for channel closure could hang on a backend-retained sender. Its last
        // required publication has already crossed the history barrier.
        for (_, task) in &self.tasks {
            task.abort();
        }
        let mut failures = Vec::new();
        for (name, task) in &mut self.tasks {
            if let Err(error) = task.await {
                if !error.is_cancelled() {
                    failures.push(format!("local Child {name} task failed: {error}"));
                }
            }
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(failures.join("; "))
        }
    }
}
impl Drop for LocalChildAuxiliaryTasks {
    fn drop(&mut self) {
        self.done.cancel();
        for (_, task) in &self.tasks {
            task.abort();
        }
    }
}

fn publish_child_activation_blocked(
    parent: &tokio::sync::broadcast::Sender<AgentEvent>,
    child: &tokio::sync::broadcast::Sender<AgentEvent>,
    child_id: &str,
    reason: &str,
    publish_legacy_error: bool,
) -> String {
    let message =
        format!("Child {child_id} activation blocked; execution outcome is unconfirmed: {reason}");
    if publish_legacy_error {
        let event = AgentEvent::Error {
            message: message.clone(),
        };
        let _ = child.send(event.clone());
        let _ = parent.send(event);
    }
    message
}

fn publish_legacy_final_snapshot(
    local: bool,
    history_committed: bool,
    parent_question_handoff: bool,
) -> bool {
    !local && (history_committed || !parent_question_handoff)
}

const DELIVERY_PROOF_TIMEOUT: Duration = Duration::from_secs(5);

/// Keep a single proof operation alive for one bounded confirmation interval
/// if the backend has already published this exact source. Publication alone
/// cannot certify the backend's receipt or a Ticket result.
async fn commit_child_delivery(
    runner: &dyn crate::runtime::execution::spawn::ExternalChildRunner,
    storage: &dyn bamboo_agent_core::storage::Storage,
    session: &bamboo_agent_core::Session,
    run_id: &str,
    deferred: bool,
) -> Result<(), String> {
    use crate::execution::ChildCompletionSource;
    let commit = runner.commit_durable_child_delivery(session, run_id);
    tokio::pin!(commit);
    let timeout = || "Host child delivery proof commitment timed out".to_string();
    let result = match tokio::time::timeout(DELIVERY_PROOF_TIMEOUT, &mut commit).await {
        Ok(result) => result,
        Err(_) if deferred => tokio::time::timeout(DELIVERY_PROOF_TIMEOUT, async {
            let expected = ChildCompletionSource::pending_for_delivery(session, run_id)?;
            let durable = storage.load_session(&session.id).await.ok().flatten()?;
            if ChildCompletionSource::from_committed_session(&durable).as_ref() != Some(&expected) {
                return None;
            }
            Some(commit.await)
        })
        .await
        .ok()
        .flatten()
        .ok_or_else(timeout)?,
        Err(_) => return Err(timeout()),
    };
    result.map_err(|error| format!("Host child delivery proof was not committed: {error}"))
}

/// Once a backend can have published the source, only an unchanged pending
/// checkpoint can still accept our error projection. Storage checks the fence
/// and publication phase again under its write lock.
async fn still_pending(
    storage: &dyn bamboo_agent_core::storage::Storage,
    session: &bamboo_agent_core::Session,
    run_id: &str,
) -> bool {
    use crate::execution::ChildCompletionSource;
    if ChildCompletionSource::pending_for_delivery(session, run_id).is_none() {
        return false;
    }
    matches!(
        tokio::time::timeout(DELIVERY_PROOF_TIMEOUT, storage.load_session(&session.id)).await,
        Ok(Ok(Some(current))) if current.created_at == session.created_at
            && current.host_run_id() == session.host_run_id()
            && current.child_launch_generation() == session.child_launch_generation()
            && ChildCompletionSource::replay_record_fingerprint(&current)
                == ChildCompletionSource::replay_record_fingerprint(session)
    )
}

fn local_finalization_gate(
    local: bool,
    history_committed: bool,
    history_barrier_committed: bool,
    backend: &Result<(), String>,
) -> Result<(), String> {
    if !local {
        return Ok(());
    }
    if !history_committed {
        return Err("local Child durable delivery remains unconfirmed".into());
    }
    if !history_barrier_committed {
        return Err("local Child history publication barrier remains unconfirmed".into());
    }
    backend.as_ref().map(|_| ()).map_err(Clone::clone)
}

async fn run_child_spawn_inner(
    mut ctx: SpawnContext,
    launch: ChildLaunch,
    reserved: Option<SessionExecutionReservation>,
    launch_guard: Option<ChildLaunchGuard>,
    startup: Option<ChildStartup>,
) -> Result<(), String> {
    let dispatch_started = std::time::Instant::now();
    let ChildLaunch { job, headless } = launch;
    // Ensure both session event streams exist.
    let parent_tx =
        get_or_create_event_sender(&ctx.session_event_senders, &job.parent_session_id).await;
    let parent_event_publisher = ctx.replayable_event_publisher();
    let child_tx =
        get_or_create_event_sender(&ctx.session_event_senders, &job.child_session_id).await;

    // Load child session.
    let storage = ctx.agent.storage();
    let mut loaded = storage.load_session(&job.child_session_id).await;
    if let Err(error) = &loaded {
        if startup
            .as_ref()
            .is_some_and(|startup| startup.retry_io(&job, "load Child session", error))
        {
            loaded = storage.load_session(&job.child_session_id).await;
        }
    }
    let mut session = match loaded {
        Ok(Some(s)) => s,
        Ok(None) => {
            let error = "child session not found".to_string();
            if startup.is_none() {
                publish_child_completion_parts(
                    &parent_event_publisher,
                    ctx.completion_handler.clone(),
                    job.parent_session_id.clone(),
                    job.child_session_id.clone(),
                    "error".to_string(),
                    Some(error.clone()),
                )
                .await;
            }
            return Err(error);
        }
        Err(e) => {
            let error = format!("failed to load child session: {e}");
            if startup.is_none() {
                publish_child_completion_parts(
                    &parent_event_publisher,
                    ctx.completion_handler.clone(),
                    job.parent_session_id.clone(),
                    job.child_session_id.clone(),
                    "error".to_string(),
                    Some(error.clone()),
                )
                .await;
            }
            return Err(error);
        }
    };
    if startup
        .as_ref()
        .is_some_and(|startup| !startup.matches_child(&session))
    {
        return Ok(());
    }

    // Backend preparation has not supplied an Actor writer yet. Refuse old
    // counted state read-only before skipped/running saves or tool preparation.
    if let Err(error) = crate::runtime::counted_loop::reject_recovery(&session) {
        if let Some(reservation) = reserved {
            reservation.abandon().await;
        }
        return Err(publish_child_activation_blocked(
            &parent_tx,
            &child_tx,
            &session.id,
            &error.to_string(),
            startup.is_none(),
        ));
    }

    // A reserved activation was published by the logical-session router before
    // this task became runnable. Validate that exact ownership and the durable
    // authorized prefix before mutating workspace/control state or writing a
    // false running marker.
    let reserved_identity = reserved.as_ref().map(|reservation| {
        (
            reservation.run_id().to_string(),
            reservation.matches_execution_target(
                &job.child_session_id,
                &session.id,
                &ctx.agent_runners,
            ),
        )
    });
    let reserved_activation = if let Some((reserved_run_id, exact_target)) = reserved_identity {
        let exact_runner = ctx
            .agent_runners
            .read()
            .await
            .get(&job.child_session_id)
            .is_some_and(|runner| {
                runner.run_id == reserved_run_id
                    && matches!(
                        runner.status,
                        crate::runtime::execution::AgentStatus::Running
                    )
            });
        let exact_owner = match ctx.agent.activation_router() {
            Some(router) => {
                router
                    .owns_run(&job.child_session_id, &reserved_run_id)
                    .await
            }
            None => false,
        };
        let authorized_prefix = match ctx.agent.session_inbox() {
            Some(inbox) => inbox
                .inspect(&job.child_session_id)
                .await
                .map_err(|error| {
                    format!(
                        "inspect reserved child SessionInbox {}: {error}",
                        job.child_session_id
                    )
                })?
                .activation_pending(),
            None => false,
        };
        if !exact_target || !exact_runner || !exact_owner || !authorized_prefix {
            return Err(format!(
                "reserved child activation {} failed ownership/prefix validation for {}",
                reserved_run_id, job.child_session_id
            ));
        }
        true
    } else {
        false
    };

    if session.kind != SessionKind::Child {
        let error = "spawn job child session is not kind=child".to_string();
        // Persist the terminal status so the session index never reports this
        // child as pending/running — a wait registered over it later (or the
        // orphan safety net) would otherwise hang on a status that no future
        // completion can ever advance.
        if !reserved_activation {
            session.set_last_run_status("error");
            session.set_last_run_error(error.clone());
            session.synchronize_terminal_runtime_status();
            let _ = ctx
                .agent
                .persistence()
                .save_runtime_session(&mut session)
                .await;
        }
        publish_child_completion_parts(
            &parent_event_publisher,
            ctx.completion_handler.clone(),
            job.parent_session_id.clone(),
            job.child_session_id.clone(),
            "error".to_string(),
            Some(error.clone()),
        )
        .await;
        return Err(error);
    }

    // Clear suspend leftovers from a PRIOR run (issue #546): a child that
    // suspended (clarification/approval), was answered through the parent via
    // `send_message`/`run`, and is now re-enqueued still carries the old
    // `runtime.suspend_reason` + pending question — none of the re-run entry
    // points perform respond.rs's clear. The terminal mapping below must only
    // observe suspend state stamped by THIS run, otherwise a genuinely
    // completed re-run is published as non-terminal "suspended" and the
    // parent stalls until the wait lease expires.
    let prior_suspend_reason = session.metadata.remove("runtime.suspend_reason");
    session.clear_pending_question();
    // The explicit queued rerun consumes the prior question/approval handoff,
    // just as the legacy metadata path above does. A child/Bash wait and plan
    // approval remain independently owned, and any wait created by this run is
    // still honored by final-save below.
    if session.last_run_status().as_deref() == Some("pending")
        && matches!(
            prior_suspend_reason.as_deref(),
            Some("awaiting_clarification" | "awaiting_parent_approval")
        )
    {
        if let Some(mut state) = crate::runtime::runner::state_bridge::read_runtime_state(&session)
        {
            if state
                .suspension
                .as_ref()
                .is_none_or(|s| Some(s.reason.as_str()) == prior_suspend_reason.as_deref())
            {
                state.suspension = None;
                if state.status == AgentStatusState::Suspended
                    && state.waiting_for_children.is_none()
                    && !state.has_background_wait()
                {
                    state.status = AgentStatusState::Idle;
                }
                crate::runtime::runner::state_bridge::write_runtime_state(&mut session, &state);
                session.metadata.insert(
                    "agent.runtime.state".into(),
                    serde_json::to_string(&state).map_err(|e| e.to_string())?,
                );
            }
        }
    }

    // Ensure last message is user (otherwise nothing to do).
    let last_is_user = session
        .messages
        .last()
        .map(|m| matches!(m.role, Role::User))
        .unwrap_or(false);
    if !last_is_user && !reserved_activation {
        if session.last_run_status().as_deref() == Some("pending") {
            session.cancel_child_launch_generation();
        }
        session.set_last_run_status("skipped");
        session.set_last_run_error("No pending message to execute");
        session.synchronize_terminal_runtime_status();
        let _ = ctx
            .agent
            .persistence()
            .save_runtime_session(&mut session)
            .await;
        ctx.sessions_cache.insert(
            job.child_session_id.clone(),
            Arc::new(crate::SessionSnapshot::new(session)),
        );
        publish_child_completion_parts(
            &parent_event_publisher,
            ctx.completion_handler.clone(),
            job.parent_session_id.clone(),
            job.child_session_id.clone(),
            "skipped".to_string(),
            Some("No pending message to execute".to_string()),
        )
        .await;
        return Ok(());
    }

    // Own runner and router registration as one RAII handoff before workspace
    // publication, durable running markers, launch hooks, or actor execution.
    let mut execution_reservation = if let Some(reservation) = reserved {
        reservation
    } else {
        let Some(reservation) = try_reserve_runner(
            &ctx.agent_runners,
            &ctx.session_event_senders,
            &job.child_session_id,
            &child_tx,
        )
        .await
        else {
            // A Running runner already exists for this child (duplicate enqueue,
            // or a stale entry left by a dead task). Publish nothing: if the
            // earlier run is alive its own completion will fire; if it is a
            // stale entry the child-wait watchdog will detect the dead child and
            // synthesize an error completion.
            tracing::warn!(
                parent_session_id = %job.parent_session_id,
                child_session_id = %job.child_session_id,
                "child spawn skipped: runner already registered for this child"
            );
            return Ok(());
        };
        SessionExecutionReservation::from_pending_registration(
            job.child_session_id.clone(),
            reservation,
            ctx.agent.activation_router().cloned(),
            ctx.agent_runners.clone(),
        )
    };
    // Register the real cancellation token before backend admission. Retain
    // the invocation that owned the queue slot across router rebinding.
    let cancel = execution_reservation.cancel_token();
    let headless_execution = match headless {
        Some(launch) => launch.register_execution(&session.root_session_id, cancel),
        None => ctx.agent.activation_router().and_then(|router| {
            router.register_headless_runner(&session.root_session_id, &session.id, cancel)
        }),
    };
    let run_id = execution_reservation.run_id().to_string();
    if let Err(error) = execution_reservation.ensure_registered().await {
        let same_run_duplicate = error.existing_run_id() == run_id;
        tracing::warn!(
            parent_session_id = %job.parent_session_id,
            child_session_id = %job.child_session_id,
            run_id = %run_id,
            %error,
            "child runner registration collided with an existing logical-session owner"
        );
        if same_run_duplicate {
            return Ok(());
        }
        let setup_error = error.to_string();
        publish_child_completion_parts(
            &parent_event_publisher,
            ctx.completion_handler.clone(),
            job.parent_session_id.clone(),
            job.child_session_id.clone(),
            "error".to_string(),
            Some(setup_error.clone()),
        )
        .await;
        return Err(setup_error);
    }
    // The native backend acquires its dedicated Actor writer before any
    // execution checkpoint. The legacy backend returns None and keeps its own
    // Worker-owned admission. Never silently retry a failed local bind remotely.
    // A partial Inbox activation can overlap the next descendant's wait CAS.
    // Do not expose the interval where the Actor has changed but the durable
    // Host run still names its predecessor. Keep the storage fences intact.
    // The snapshot may predate a wait registration as well as a clear.
    let resume = reserved_activation.then(|| {
        crate::session_app::child_completion_coordinator::session_resume_lock(&session.id)
    });
    let mut startup_wait = ChildStartupWait::new(resume.as_deref());
    let preparation = {
        use futures::FutureExt;
        std::panic::AssertUnwindSafe(ctx.external_child_runner.prepare_child_startup(
            &session,
            &run_id,
            execution_reservation.cancel_token().clone(),
            &mut startup_wait,
        ))
        .catch_unwind()
        .await
        .unwrap_or_else(|_| Err("Child backend admission panicked".into()))
    };
    let prepared_persistence = match preparation {
        Ok(prepared) => prepared,
        Err(
            error @ (ChildPreparationError::RootAdmissionLimit
            | ChildPreparationError::RootActivationBudget
            | ChildPreparationError::ResumeWaitCancelled
            | ChildPreparationError::RootWaitCancelled),
        ) => {
            // Refusal cleanup can publish another completion.
            drop(startup_wait);
            let reason = match error {
                ChildPreparationError::RootActivationBudget => ROOT_CHILD_ACTIVATION_BUDGET_MESSAGE,
                ChildPreparationError::RootWaitCancelled => ROOT_WAIT_CANCELLED_MESSAGE,
                ChildPreparationError::ResumeWaitCancelled => RESUME_WAIT_CANCELLED_MESSAGE,
                _ => ROOT_CHILD_ADMISSION_LIMIT_MESSAGE,
            };
            let status = if matches!(
                error,
                ChildPreparationError::RootWaitCancelled
                    | ChildPreparationError::ResumeWaitCancelled
            ) {
                "cancelled"
            } else {
                "error"
            };
            let closed = match &startup {
                Some(startup) => {
                    startup
                        .close_refused_launch(&ctx, &job, &session, status, reason)
                        .await
                }
                None => Ok(false),
            };
            execution_reservation.abandon().await;
            if let Err(cause) = &closed {
                tracing::warn!(child_session_id = %session.id, %cause,
                    "could not close refused Child launch; withholding completion");
            }
            if matches!(closed, Ok(true)) {
                // A UI notice alone cannot wake the parent. Publish only after
                // the unstarted generation has a durable terminal outcome.
                drop(launch_guard);
                notify_child_startup_blocked(&ctx, &job, parent_tx, reason);
                publish_child_completion_parts(
                    &parent_event_publisher,
                    ctx.completion_handler.clone(),
                    job.parent_session_id.clone(),
                    job.child_session_id.clone(),
                    status.to_owned(),
                    Some(reason.to_owned()),
                )
                .await;
            } else if let Some(startup) = startup.as_ref() {
                startup.notify(&ctx, &job, reason).await;
            } else {
                // Reserved and direct starts have no announced generation to close.
                notify_child_startup_blocked(&ctx, &job, parent_tx, reason);
            }
            return Err(format!("Child {} could not start. {error}", session.id));
        }
        Err(reason) => {
            drop(startup_wait);
            // A refusal may concern an older execution whose physical stop is
            // unknown. Report this attempt without forging a terminal Child
            // snapshot, then retain router ownership for explicit recovery.
            ctx.external_child_runner
                .quarantine_child_execution(&session, &run_id);
            let (_, registration) = execution_reservation.disarm_for_execution();
            if let Some(registration) = registration {
                registration.quarantine().await;
            } else if let Some(router) = ctx.agent.activation_router() {
                router.begin_finalization(&session.id, &run_id).await;
            }
            let message = publish_child_activation_blocked(
                &parent_tx,
                &child_tx,
                &session.id,
                &reason.to_string(),
                startup.is_none(),
            );
            let failure = Err(bamboo_agent_core::AgentError::LLM(message.clone()));
            finalize_runner_exact(&ctx.agent_runners, &session.id, &run_id, &failure).await;
            return Err(message);
        }
    };
    let local_backend = prepared_persistence.is_some();
    if let Some(persistence) = prepared_persistence {
        startup_wait.reconcile(&mut session, &run_id);
        ctx.agent = Arc::new(ctx.agent.with_execution_persistence(persistence));
    }
    if !local_backend {
        execution_reservation
            .arm_child_host_startup(
                &ctx.agent,
                &session,
                ctx.sessions_cache.clone(),
                child_tx.clone(),
            )
            .await
            .map_err(|error| error.to_string())?;
    }

    let watchdog_policy = if local_backend {
        ctx.agent.local_child_watchdog_policy(&session).await
    } else {
        watchdog_policy_for_session(&session, None)
    };
    if let Some(runner) = ctx
        .agent_runners
        .write()
        .await
        .get_mut(&session.id)
        .filter(|runner| runner.run_id == run_id)
    {
        runner.child_watchdog_policy = Some(watchdog_policy);
    }

    let prepared = dispatch_started.elapsed();
    let mut host_bound = false;
    let startup_cancel = execution_reservation.cancel_token().clone();
    let publish_running = async {
        // Backend refusal has not started this Run. Bind only after successful
        // preparation; a binding failure uses the existing exact pre-launch
        // cleanup path below instead of leaving an ownerless running marker.
        let mut bound = ctx.agent.storage().begin_host_run(&session, &run_id).await;
        if let Err(error) = &bound {
            // This operation is idempotent for the exact Host run. Repeating
            // it here preserves the Actor writer and cannot start a new task.
            if local_backend
                && !startup_cancel.is_cancelled()
                && startup.as_ref().is_some_and(|startup| {
                    startup.retry_io(&job, "write initial Host run checkpoint", error)
                })
            {
                bound = ctx.agent.storage().begin_host_run(&session, &run_id).await;
            }
        }
        if let Err(error) = bound {
            return (false, Err(error));
        }
        session.set_host_run_id(&run_id);
        host_bound = true;
        // Publish the child's process-global workspace only after this task owns
        // both the exact runner slot and logical-session router. A rejected
        // cross-entry caller must not overwrite a live owner's tool root or
        // materialize a directory it was never authorized to use.
        if let Some(ref ws) = session.workspace {
            let stored = bamboo_agent_core::workspace_state::set_workspace(
                &session.id,
                std::path::PathBuf::from(ws),
            );
            session.workspace = Some(stored.to_string_lossy().to_string());
        }

        // Persist a running marker only after this task owns both the runner slot
        // and the logical-session router. A distinct cross-entry collision is a
        // synchronous setup failure and must never leave a false durable `running`
        // state behind.
        session.set_last_run_status("running");
        session.clear_last_run_error();
        let retired_pending =
            crate::execution::ChildCompletionSource::retire_pending_delivery_for_successor(
                &mut session,
                &run_id,
            );
        let mut saved = ctx
            .agent
            .persistence()
            .save_runtime_session(&mut session)
            .await;
        if let Err(error) = &saved {
            if local_backend
                && !startup_cancel.is_cancelled()
                && startup.as_ref().is_some_and(|startup| {
                    startup.retry_io(&job, "save Child running checkpoint", error)
                })
            {
                saved = ctx
                    .agent
                    .persistence()
                    .save_runtime_session(&mut session)
                    .await;
            }
        }
        (retired_pending, saved)
    };
    let (retired_pending, running_saved, setup_panicked) = if local_backend {
        use futures::FutureExt;
        match std::panic::AssertUnwindSafe(publish_running)
            .catch_unwind()
            .await
        {
            Ok((retired, saved)) => (retired, saved, false),
            Err(_) => (
                false,
                Err(std::io::Error::other("local Child running setup panicked")),
                true,
            ),
        }
    } else {
        let (retired, saved) = publish_running.await;
        (retired, saved, false)
    };
    drop(startup_wait);
    drop(resume);
    if let Err(error) = running_saved {
        if local_backend {
            use futures::FutureExt;
            let cleanup = if setup_panicked {
                // A dropped Tokio filesystem future may leave blocking work
                // outstanding. Never turn a persistence panic into a no-work
                // stop certificate or release this backend's Actor writer.
                Err("startup persistence panicked; resource stop is unconfirmed".into())
            } else {
                std::panic::AssertUnwindSafe(
                    ctx.external_child_runner
                        .abandon_child_execution(&session, &run_id),
                )
                .catch_unwind()
                .await
                .unwrap_or_else(|_| Err("local Child startup cleanup panicked".into()))
            };
            if let Err(cleanup_error) = cleanup {
                ctx.external_child_runner
                    .quarantine_child_execution(&session, &run_id);
                // The backend has not established safe pre-launch cleanup.
                // Keep the exact router owner, rather than letting reservation
                // Drop make a replacement eligible.
                let (_, registration) = execution_reservation.disarm_for_execution();
                if let Some(registration) = registration {
                    registration.quarantine().await;
                } else if let Some(router) = ctx.agent.activation_router() {
                    router.begin_finalization(&session.id, &run_id).await;
                }
                let error = bamboo_agent_core::AgentError::LLM(format!(
                    "local Child startup outcome unknown: checkpoint failed: {error}; cleanup unconfirmed: {cleanup_error}"
                ));
                let message = error.to_string();
                let failure = Err(error);
                finalize_runner_exact(&ctx.agent_runners, &session.id, &run_id, &failure).await;
                return Err(message);
            }
            if let Some(startup) = &startup {
                startup.record_startup_failure(&run_id);
            }
            return Err(format!(
                "Local Child running checkpoint failed before launch: {error}"
            ));
        }
        if !host_bound
            || error
                .get_ref()
                .is_some_and(|cause| cause.is::<bamboo_domain::SessionAuthorityConflict>())
        {
            execution_reservation
                .fail_child_host_startup(&error.to_string())
                .await;
            let failure = Err(bamboo_agent_core::AgentError::LLM(error.to_string()));
            finalize_runner_exact(&ctx.agent_runners, &session.id, &run_id, &failure).await;
            execution_reservation.abandon().await;
            return Err(format!("Child Host startup was not admitted: {error}"));
        }
        if retired_pending {
            execution_reservation
                .fail_child_host_startup(&error.to_string())
                .await;
            return Err(format!(
                "Failed to retire previous Child terminal delivery before execution: {error}"
            ));
        }
    }
    let (cancel_token, mut activation_registration) = execution_reservation.disarm_for_execution();
    if let Some(startup) = startup {
        if let Some(progress) =
            ctx.external_child_runner
                .native_task_startup(&session.id, &run_id, session.created_at)
        {
            startup.observe_native(progress, cancel_token.clone());
        }
    }
    if local_backend {
        if let Some(registration) = activation_registration.as_mut() {
            registration.quarantine_on_drop();
        }
    }
    // From here cancellation sees the exact Running runner, cancels its token,
    // and waits for its terminal snapshot. Before here it can only invalidate
    // the queued generation, which this guard has kept stable.
    drop(launch_guard);

    // Parent projection is intentionally lifecycle-only. The child's complete
    // event stream already lives on `agent.{child_session_id}` and can be
    // opened independently by the frontend. Recursively wrapping every token
    // in `SubAgentEvent` multiplies one busy child stream into every ancestor
    // channel (O(depth × tokens)) and makes 200-way fan-out untenable.
    //
    // Keep only the low-rate Started/Heartbeat/Completed projection on the
    // parent. `SubAgentStarted` is published by the spawn admission path and
    // `SubAgentCompleted` by the durable completion path below.
    let forwarder_done = CancellationToken::new();
    let heartbeat_handle = {
        let parent_tx = parent_tx.clone();
        let job_clone = job.clone();
        let done = forwarder_done.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(5));
            loop {
                tokio::select! {
                    _ = done.cancelled() => break,
                    _ = ticker.tick() => {
                        let _ = parent_tx.send(AgentEvent::SubAgentHeartbeat {
                            parent_session_id: job_clone.parent_session_id.clone(),
                            child_session_id: job_clone.child_session_id.clone(),
                            timestamp: Utc::now(),
                        });
                    }
                }
            }
        })
    };

    // Create mpsc channel for agent loop → session events sender.
    let (mpsc_tx, forwarder_handle, mut history_commit_barrier) =
        create_event_forwarder_for_account(
            job.child_session_id.clone(),
            run_id.clone(),
            child_tx.clone(),
            ctx.agent_runners.clone(),
            ctx.session_account_feed(),
            None,
        );

    // Child liveness is owned by the child runner. The parent wait state can
    // have a longer lease, but it should not poll or terminate children.
    let timeout_reason = Arc::new(RwLock::new(None::<String>));
    let watchdog_handle = tokio::spawn(watch_child_liveness(
        crate::execution::spawn::ChildWatchdogTarget {
            parent_session_id: job.parent_session_id.clone(),
            child_session_id: job.child_session_id.clone(),
            child_birth: session.created_at,
            run_id: run_id.clone(),
            runtime: ctx.external_child_runner.clone(),
        },
        ctx.agent_runners.clone(),
        cancel_token.clone(),
        timeout_reason.clone(),
        forwarder_done.clone(),
        watchdog_policy,
    ));

    let mut local_auxiliary_tasks = if local_backend {
        Some(LocalChildAuxiliaryTasks {
            done: forwarder_done.clone(),
            tasks: vec![
                ("heartbeat", heartbeat_handle),
                ("watchdog", watchdog_handle),
                ("forwarder", forwarder_handle),
            ],
        })
    } else {
        // Legacy backends preserve detached helper lifetimes.
        drop((heartbeat_handle, watchdog_handle, forwarder_handle));
        None
    };

    // The child coordinator owns the runner through durable completion.
    let model = job.model.clone();
    let session_id_clone = job.child_session_id.clone();
    let agent_runners_for_status = ctx.agent_runners.clone();
    let sessions_cache = ctx.sessions_cache.clone();
    let agent = ctx.agent.clone();
    let external_runner = ctx.external_child_runner.clone();
    let done = forwarder_done.clone();
    let parent_event_publisher_for_done = parent_event_publisher.clone();
    let parent_id_for_done = job.parent_session_id.clone();
    let child_id_for_done = job.child_session_id.clone();
    let session_event_senders = ctx.session_event_senders.clone();
    let completion_handler = ctx.completion_handler.clone();
    let activation_run_id = run_id;

    let task_backend = external_runner.clone();
    let task_session_id = session_id_clone.clone();
    let task_run_id = activation_run_id.clone();
    let dispatched = dispatch_started.elapsed();
    let task = tokio::spawn(async move {
        tracing::debug!(target: "bamboo.team_timing", phase = "activation_scheduled",
            prepare_us = prepared.as_micros() as u64,
            startup_us = dispatched.saturating_sub(prepared).as_micros() as u64,
            queue_us = dispatch_started.elapsed().saturating_sub(dispatched).as_micros() as u64,
            "Child execution scheduled");
        let (_headless_guard, commands) = headless_execution.unzip();
        let prior_message_ids = session.messages.iter().map(|m| m.id.clone()).collect();
        // Set the child model via the single authoritative pre-execution
        // mutation point. The child session's system prompt is already in place
        // (loaded from storage), so pass `None` for `system_prompt`.
        crate::session_app::execution_prep::prepare_session_for_execution(
            &mut session,
            None,
            Some(&model),
        );

        // Route native Children to the Host's owned Tokio backend; explicitly
        // configured process/remote agents retain their existing adapters.
        // Native Bash resources drain before completion. Legacy adapters retain
        // their own background-Bash and resume behavior.
        // Panic containment: this task's terminal block below is the ONLY thing
        // that publishes the child's completion — if execution panics and the
        // task unwinds, the parent waits forever on a wake that can never fire.
        // Catch the unwind and map it to a terminal error instead. The session
        // may have been partially mutated by the panicking run; that is
        // acceptable — we persist what we have and surface the panic as the
        // child's error so the parent can decide how to proceed.
        let result: crate::runtime::runner::Result<()> =
            if external_runner.should_handle(&session).await {
                use futures::FutureExt;
                let execution = external_runner.execute_external_child(
                    &mut session,
                    &job,
                    mpsc_tx.clone(),
                    cancel_token.clone(),
                );
                match std::panic::AssertUnwindSafe(async move {
                    match commands {
                        Some(commands) => commands.scope(execution).await,
                        None => execution.await,
                    }
                })
                .catch_unwind()
                .await
                {
                    Ok(result) => result,
                    Err(panic) => {
                        let message = panic
                            .downcast_ref::<&str>()
                            .map(|s| (*s).to_string())
                            .or_else(|| panic.downcast_ref::<String>().cloned())
                            .unwrap_or_else(|| "non-string panic payload".to_string());
                        tracing::error!(
                            parent_session_id = %job.parent_session_id,
                            child_session_id = %job.child_session_id,
                            panic = %message,
                            "child execution panicked; publishing terminal error completion"
                        );
                        Err(bamboo_agent_core::AgentError::LLM(format!(
                            "child execution panicked: {message}"
                        )))
                    }
                }
            } else {
                Err(bamboo_agent_core::AgentError::LLM(format!(
                "No child runner matched session runtime metadata: agent_id={:?}, protocol={:?}",
                session.metadata.get("external.agent_id"),
                session.metadata.get("external.protocol"),
            )))
            };

        // Actor execution owns provider I/O, but the host remains authoritative
        // for child/Bash wait ownership. Explicit SessionInbox steering may
        // interrupt one reasoning gate without clearing that durable wait.
        // Reconcile the newest host control-plane state before terminal mapping
        // so a still-armed wait re-suspends, while a concurrent completion that
        // cleared it wins over this task's stale snapshot.
        let durable_child = match agent.storage().load_session(&session_id_clone).await {
            Ok(persisted) => persisted,
            Err(error) => {
                tracing::warn!(
                    session_id = %session_id_clone,
                    %error,
                    "could not reconcile host-persisted Child control plane after actor execution; preserving in-memory state"
                );
                None
            }
        };
        let durable_wait = durable_child.as_ref().map(host_wait_snapshot);
        reconcile_actor_host_wait(&mut session, durable_wait, &activation_run_id);
        // The actor frame pump may have registered a nested Host wait just
        // before its Worker completed. Keep this Run nonterminal even if a
        // fast grandchild already cleared that durable wait and admitted a
        // successor. This marker is never persisted: the Host wait snapshot
        // above alone decides which wait, if any, survives final save.
        let nested_wait_handoff = session
            .metadata
            .remove("runtime.actor_nested_wait_handoff")
            .is_some_and(|value| value == "true");
        // The Host ACKed a canonical direct-parent question while this Run
        // held an older Child snapshot. Read the current durable question and
        // suspend state for this boundary; the final LockedSessionStore save
        // repeats the reconciliation under its session lock, including a fast
        // answer that may commit after this read. Keep the handoff marker until
        // that save consumes it, and never let this old Run publish a terminal
        // ChildCompletion even if the answer already cleared the pending ask.
        let parent_question_handoff = session
            .metadata
            .get("runtime.actor_parent_question_handoff")
            .is_some_and(|value| value == "true");
        if parent_question_handoff {
            if let Some(durable) = durable_child.as_ref() {
                session
                    .pending_question
                    .clone_from(&durable.pending_question);
                match durable.metadata.get("runtime.suspend_reason") {
                    Some(reason) => {
                        session
                            .metadata
                            .insert("runtime.suspend_reason".into(), reason.clone());
                    }
                    None => {
                        session.metadata.remove("runtime.suspend_reason");
                    }
                }
            }
        }

        let timeout_error = timeout_reason.read().await.clone();
        // Phase 2: a child that suspended awaiting the PARENT's approval of a
        // gated tool is NOT done — publish a NON-terminal "suspended" status so
        // the parent's completion coordinator does not resume the parent
        // prematurely. The child is resumed once the human decides, then runs to
        // a real terminal completion that re-enters this path.
        //
        // Issue #84 Phase 2b: a child that suspended mid-background-Bash is
        // likewise NOT done — it must not publish a premature terminal
        // "completed" to its parent while a `run_in_background` shell is still
        // running for it.
        //
        // Issue #546: the same holds for EVERY suspend reason — a child-parent
        // suspending on its own grandchildren (waiting_for_children) or on a
        // human clarification is not done either. Any non-empty suspend reason
        // maps to the non-terminal "suspended" status (mirroring the top-level
        // mapping in `agent_spawn`), which the completion coordinator's
        // terminality guard leaves un-counted; the real terminal completion is
        // published when the child later resumes and finishes.
        let suspended_non_terminal = parent_question_handoff
            || (result.is_ok() && (nested_wait_handoff || session.has_runtime_wait()));
        let (status, error) = if let Some(reason) = timeout_error {
            ("timeout".to_string(), Some(reason))
        } else if suspended_non_terminal {
            ("suspended".to_string(), None)
        } else {
            match &result {
                Ok(_) => ("completed".to_string(), None),
                Err(e @ bamboo_agent_core::AgentError::Cancelled) => {
                    ("cancelled".to_string(), Some(e.to_string()))
                }
                Err(e) => ("error".to_string(), Some(e.to_string())),
            }
        };

        // Preserve the cursor reached by an actual execution safe boundary.
        // Terminal cleanup never claims/acks typed work; any newer durable
        // generation therefore remains pending for a successor reasoning turn.
        let executed_admitted_generation = session
            .session_inbox_admission()
            .map_or(0, |state| state.last_admitted_sequence);

        // Rolling-upgrade producers may have written the legacy queue after the
        // final provider boundary. Move those values into the durable typed
        // inbox, but deliberately do not claim/ack them in terminal cleanup:
        // they have not been presented to reasoning and require a successor.
        let legacy_migration = crate::runtime::runner::state_bridge::migrate_legacy_pending_only(
            &mut session,
            Some(agent.storage()),
            Some(agent.persistence()),
            agent.session_inbox(),
        )
        .await;
        let pending_boundary_generation = session
            .session_inbox_admission()
            .and_then(|state| state.pending_activation_generation());
        let pending_generation = match (
            pending_boundary_generation,
            legacy_migration.highest_generation,
        ) {
            (Some(left), Some(right)) => Some(left.max(right)),
            (left, right) => left.or(right),
        };
        if let (Some(generation), Some(router)) = (pending_generation, agent.activation_router()) {
            let activation_ready = if let Some(inbox) = agent.session_inbox() {
                match inbox
                    .mark_activation_eligible(
                        &session_id_clone,
                        generation,
                        bamboo_domain::SessionActivationPolicy::InterruptSpecificWait,
                    )
                    .await
                {
                    Ok(()) => true,
                    Err(error) => {
                        tracing::error!(
                            session_id = %session_id_clone,
                            %error,
                            "failed to persist unadmitted SessionInbox activation watermark"
                        );
                        false
                    }
                }
            } else {
                false
            };
            if activation_ready {
                if let Err(error) = bamboo_domain::SessionActivationPort::request_activation(
                    router.as_ref(),
                    &session_id_clone,
                    generation,
                )
                .await
                {
                    tracing::error!(
                        session_id = %session_id_clone,
                        %error,
                        "failed to hand unadmitted SessionInbox generation to activation router"
                    );
                }
            }
        }

        // Install the live publication owner before the durable terminal
        // source can be observed by the watchdog.
        let _completion_publication = {
            let mut runners = agent_runners_for_status.write().await;
            runners
                .get_mut(&session.id)
                .filter(|runner| runner.run_id == activation_run_id)
                .map(|runner| runner.retain_child_completion_publication(session.created_at))
        };
        // Persist final session snapshot.
        session.set_last_run_status(status.clone());
        session.synchronize_terminal_runtime_status();
        if let Some(err) = &error {
            session.set_last_run_error(err.clone());
        } else {
            session.clear_last_run_error();
        }
        crate::execution::ChildCompletionSource::prepare(
            &mut session,
            &activation_run_id,
            &prior_message_ids,
        );
        let broker_receipt_prepared = match tokio::time::timeout(
            Duration::from_secs(5),
            external_runner.prepare_durable_child_delivery(&session, &activation_run_id),
        )
        .await
        {
            Ok(result) => result,
            Err(_) => Err("Host broker receipt preparation timed out".into()),
        };
        if let Some(registration) = activation_registration.as_mut() {
            registration.begin_finalization().await;
        } else if let Some(router) = agent.activation_router() {
            router
                .begin_finalization(&session_id_clone, &activation_run_id)
                .await;
        }
        // A rejected stale Actor has no accepted terminal receipt. Preserve
        // its original fenced execution outcome rather than replacing it with
        // a secondary generic-save error. Only a selected broker receipt makes
        // this new durability gate authoritative for completion.
        let receipt_gated = !matches!(&broker_receipt_prepared, Ok(false));
        let mut source_deferred = false;
        let saved = match broker_receipt_prepared {
            Ok(true) => {
                match crate::execution::ChildCompletionSource::defer_for_durable_delivery(
                    &mut session,
                    &activation_run_id,
                ) {
                    Ok(deferred) => {
                        source_deferred = deferred;
                        let intended_status = session.last_run_status();
                        let intended_error = session.last_run_error();
                        let intended_runtime = session.agent_runtime_state.clone();
                        let intended_mirror = session.metadata.get("agent.runtime.state").cloned();
                        let retained_wait = session.has_runtime_wait();
                        if deferred {
                            // Status-only wait/read paths must also remain
                            // non-terminal across a crash before proof commit.
                            session.set_last_run_status("running");
                            session.clear_last_run_error();
                            if let Some(state) = session
                                .agent_runtime_state
                                .as_mut()
                                .filter(|_| !retained_wait)
                            {
                                state.status = AgentStatusState::Running;
                                if let Ok(raw) = serde_json::to_string(state) {
                                    session.metadata.insert("agent.runtime.state".into(), raw);
                                }
                            }
                        }
                        let saved = agent
                            .persistence()
                            .checkpoint_runtime_session(&mut session)
                            .await;
                        if deferred {
                            session.agent_runtime_state = intended_runtime;
                            if let Some(raw) = intended_mirror {
                                session.metadata.insert("agent.runtime.state".into(), raw);
                            } else {
                                session.metadata.remove("agent.runtime.state");
                            }
                            if let Some(status) = intended_status {
                                session.set_last_run_status(status);
                            }
                            if let Some(error) = intended_error {
                                session.set_last_run_error(error);
                            } else {
                                session.clear_last_run_error();
                            }
                        }
                        saved
                    }
                    Err(error) => Err(std::io::Error::other(error)),
                }
            }
            Ok(false) => agent.persistence().save_runtime_session(&mut session).await,
            Err(error) => {
                tracing::error!(
                    session_id = %session_id_clone,
                    %error,
                    "Host broker receipt was not prepared; final Child save is blocked"
                );
                Err(std::io::Error::other(error))
            }
        };
        // A saved transcript alone does not prove a broker terminal. Commit
        // and read back the Host receipt before exposing any successful
        // completion source, history barrier, or runner finalization.
        let mut terminal_error = match &saved {
            Ok(()) => commit_child_delivery(
                external_runner.as_ref(),
                agent.storage().as_ref(),
                &session,
                &activation_run_id,
                source_deferred,
            )
            .await
            .err(),
            Err(error) if receipt_gated => {
                Some(format!("Final Child session was not committed: {error}"))
            }
            Err(_) => None,
        };
        if terminal_error.is_none() && source_deferred {
            // The runner publishes the pending source with an exact-snapshot
            // canonical write after proof commit. Verify that publication here;
            // a generic checkpoint could merge newer input into a stale seal.
            let published =
                match crate::execution::ChildCompletionSource::publish_after_durable_delivery(
                    &mut session,
                    &activation_run_id,
                ) {
                    Ok(true) => {
                        let expected =
                            crate::execution::ChildCompletionSource::from_committed_session(
                                &session,
                            );
                        match tokio::time::timeout(
                            Duration::from_secs(5),
                            agent.storage().load_session(&session_id_clone),
                        ).await {
                        Ok(Ok(Some(durable))) if expected.is_some()
                            && crate::execution::ChildCompletionSource::from_committed_session(&durable) == expected => {
                                session = durable;
                                Ok(())
                            }
                        Ok(Ok(_)) => Err("Canonical Child completion source readback did not match".into()),
                        Ok(Err(error)) => Err(format!("Canonical Child completion source readback failed: {error}")),
                        Err(_) => Err("Canonical Child completion source readback timed out".into()),
                    }
                    }
                    Ok(false) => Err("Pending Child delivery source disappeared".into()),
                    Err(error) => Err(error),
                };
            if let Err(error) = published {
                terminal_error = Some(format!(
                    "Child completion source was not committed: {error}"
                ));
            }
        }
        let history_committed = saved.is_ok() && terminal_error.is_none();
        let preserve_canonical = terminal_error.is_some()
            && source_deferred
            && saved.is_ok()
            && !still_pending(agent.storage().as_ref(), &session, &activation_run_id).await;
        let result = if let Some(error) = &terminal_error {
            tracing::error!(
                session_id = %session_id_clone,
                %error,
                "Child terminal delivery remains unproved"
            );
            session.set_last_run_status("error");
            session.set_last_run_error(error.clone());
            session.synchronize_terminal_runtime_status();
            // Retain the source record, pending or invalidated by the error
            // status, so replay cannot fall back to a legacy source-less success.
            // Preserve the durable transcript prefix with a checkpoint rather
            // than replacing it while correcting the public read model.
            if !preserve_canonical {
                if let Err(save_error) = agent
                    .persistence()
                    .checkpoint_runtime_session(&mut session)
                    .await
                {
                    tracing::error!(
                        session_id = %session_id_clone,
                        %save_error,
                        "failed to persist unproved Child terminal error"
                    );
                }
            }
            Err(bamboo_agent_core::AgentError::LLM(error.clone()))
        } else {
            result
        };
        let completion_source =
            crate::execution::ChildCompletionSource::after_final_save(&session, history_committed);
        let completed_at = Utc::now();
        let status = session.last_run_status().unwrap_or(status);
        let error = if history_committed || terminal_error.is_some() {
            session.last_run_error()
        } else {
            error
        };
        if let Err(error) = saved {
            tracing::warn!(
                session_id = %session_id_clone,
                %error,
                "failed to save final child session snapshot"
            );
        }
        // A broker Outcome is only a transport receipt. The external runner
        // may ACK its exact Event/Outcome MsgIds now that the Host's canonical
        // Child transcript, terminal status and required receipt proof have
        // been committed. Failed proof/save leaves messages unconfirmed for
        // replay; ACK delivery errors alone never downgrade proven completion.
        match tokio::time::timeout(
            Duration::from_secs(5),
            external_runner.confirm_durable_child_delivery(
                &session,
                &activation_run_id,
                history_committed,
            ),
        )
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(error)) => tracing::error!(
                session_id = %session_id_clone,
                %error,
                "child broker durable ACK remains unconfirmed"
            ),
            Err(_) => tracing::error!(
                session_id = %session_id_clone,
                "child broker durable ACK timed out and remains unconfirmed"
            ),
        }
        let history_barrier_committed = history_committed
            && history_commit_barrier
                .send_and_wait_with_child_source(
                    &mpsc_tx,
                    session_id_clone.clone(),
                    completion_source
                        .as_ref()
                        .and_then(crate::execution::ChildCompletionSource::account_event_id),
                )
                .await;
        if history_committed && !history_barrier_committed {
            tracing::warn!(
                session_id = %session_id_clone,
                "child history commit barrier could not be published before runner finalization"
            );
        }
        // Flip the runner registry to a terminal status (which makes session
        // summaries report `is_running: false`) ONLY AFTER the final
        // `last_run_status` is persisted above. Doing it earlier opens a window
        // where the summary reports `{is_running: false, last_run_status: null}`,
        // which the frontend's optimistic-race window reads as "still settling",
        // leaving a phantom "thinking" indicator for a few seconds after the
        // reply has already completed (notably on a session's first turn).
        let auxiliary_finalization = match local_auxiliary_tasks.take() {
            Some(tasks) => tasks.drain().await,
            None => Ok(()),
        };
        let finalize_backend = external_runner.finish_child_execution(
            &session,
            &activation_run_id,
            history_committed
                && (!local_backend
                    || (history_barrier_committed && auxiliary_finalization.is_ok())),
        );
        let backend_finalization = if local_backend {
            use futures::FutureExt;
            std::panic::AssertUnwindSafe(finalize_backend)
                .catch_unwind()
                .await
                .unwrap_or_else(|_| Err("local Child backend finalization panicked".into()))
                .and(auxiliary_finalization)
        } else {
            finalize_backend.await
        };
        if let Err(error) = &backend_finalization {
            tracing::error!(session_id = %session_id_clone, %error, "Child backend finalization unconfirmed");
        }
        if let Err(error) = local_finalization_gate(
            local_backend,
            history_committed,
            history_barrier_committed,
            &backend_finalization,
        ) {
            // Stop routing successors before any further await. A retained
            // finalizing owner requires explicit backend reconciliation.
            if let Some(registration) = activation_registration.take() {
                registration.quarantine().await;
            } else if let Some(router) = agent.activation_router() {
                router
                    .begin_finalization(&session_id_clone, &activation_run_id)
                    .await;
            }
            let message = format!("local Child finalization outcome unknown: {error}");
            // A deferred seal was either published or handled by the proof
            // failure path above. Never stage it a second time on quarantine.
            if !source_deferred {
                let _ = crate::execution::ChildCompletionSource::defer_for_durable_delivery(
                    &mut session,
                    &activation_run_id,
                );
                session.set_last_run_status("error");
                session.set_last_run_error(message.clone());
                session.synchronize_terminal_runtime_status();
                if let Err(checkpoint_error) = agent
                    .persistence()
                    .checkpoint_runtime_session(&mut session)
                    .await
                {
                    tracing::error!(session_id = %session_id_clone, %checkpoint_error, "Could not persist quarantined Child outcome; canonical reconciliation remains required");
                }
            }
            let unknown = Err(bamboo_agent_core::AgentError::LLM(message));
            finalize_runner_exact(
                &agent_runners_for_status,
                &session_id_clone,
                &activation_run_id,
                &unknown,
            )
            .await;
            done.cancel();
            // No successful ChildCompletion and no registration.finish: even a
            // ready later Inbox generation remains coalesced behind this owner.
            return;
        }
        finalize_runner(&agent_runners_for_status, &session_id_clone, &result).await;
        let finalization = if let Some(registration) = activation_registration.take() {
            registration.finish(executed_admitted_generation).await
        } else if let Some(router) = agent.activation_router() {
            router
                .finish_finalization(
                    &session_id_clone,
                    &activation_run_id,
                    executed_admitted_generation,
                )
                .await
        } else {
            Ok(None)
        };
        if let Err(error) = finalization {
            tracing::error!(
                session_id = %session_id_clone,
                %error,
                "failed to activate child successor for finalization-racing SessionInbox delivery"
            );
        }
        // A failed question handoff save means the canonical Child may already
        // contain a newer answer. Never replace that cache entry with this old
        // Run's uncommitted snapshot. Successful saves have already published
        // the lock-reconciled `session` through SessionRepository.
        // A local Actor-bound writer already published the canonical merged
        // snapshot. Router finish above can have dispatched a successor; an
        // unfenced cache write here would overwrite that newer run or input.
        // A concurrent publication can win after still_pending. Only the
        // locked checkpoint may update the cache on a deferred proof error.
        if (!source_deferred || history_committed)
            && publish_legacy_final_snapshot(
                local_backend,
                history_committed,
                parent_question_handoff,
            )
        {
            sessions_cache.insert(
                session_id_clone.clone(),
                Arc::new(crate::SessionSnapshot::new(session)),
            );
        }

        // Stop forwarding/heartbeats and emit terminal child status through the
        // same durable completion path used by success/error/cancel/timeout.
        done.cancel();
        publish_child_completion(
            &parent_event_publisher_for_done,
            completion_handler,
            crate::execution::ChildCompletion {
                parent_session_id: parent_id_for_done,
                child_session_id: child_id_for_done,
                status,
                error,
                completed_at,
                source: completion_source,
            },
        )
        .await;

        // Allow dead code: session_event_senders keeps the sender alive during the task.
        drop(session_event_senders);
    });
    // A local backend retains the coordinator's actual JoinHandle until Host
    // shutdown or a later completed-task harvest. Legacy adapters keep their
    // existing detached scheduling behavior.
    let _legacy_handle = task_backend.track_child_task(&task_session_id, &task_run_id, task);

    Ok(())
}

#[cfg(test)]
mod actor_host_wait_tests {
    use super::*;
    use bamboo_domain::ChildWaitPolicy;

    fn prepared_waiting_session() -> bamboo_agent_core::Session {
        let mut session =
            bamboo_agent_core::Session::new_child("child", "parent", "model", "Child");
        let mut runtime = AgentRuntimeState::new("prepared-run");
        runtime.status = AgentStatusState::Idle;
        runtime.waiting_for_children = Some(WaitingForChildrenState::for_children(
            vec!["grandchild".to_string()],
            ChildWaitPolicy::All,
            Utc::now(),
        ));
        session.agent_runtime_state = Some(runtime);
        session
    }

    #[test]
    fn actor_host_read_failure_preserves_wait_and_non_terminal_status() {
        let mut session = prepared_waiting_session();
        reconcile_actor_host_wait(&mut session, None, "actor-run");

        let runtime = session.agent_runtime_state.as_ref().unwrap();
        assert!(runtime.waiting_for_children.is_some());
        assert_eq!(runtime.status, AgentStatusState::Suspended);
        assert_eq!(
            session
                .metadata
                .get("runtime.suspend_reason")
                .map(String::as_str),
            Some("waiting_for_children")
        );
        let legacy: AgentRuntimeState =
            serde_json::from_str(session.metadata.get("agent.runtime.state").unwrap()).unwrap();
        assert_eq!(legacy.status, AgentStatusState::Suspended);
        assert!(legacy.waiting_for_children.is_some());
        let suspended_non_terminal = session
            .metadata
            .get("runtime.suspend_reason")
            .is_some_and(|reason| !reason.trim().is_empty());
        assert!(suspended_non_terminal);
    }

    #[test]
    fn actor_host_successful_durable_clear_wins_over_prepared_wait() {
        let mut session = prepared_waiting_session();
        session.agent_runtime_state.as_mut().unwrap().status = AgentStatusState::Suspended;
        session.agent_runtime_state.as_mut().unwrap().suspension = Some(SuspensionState {
            reason: "waiting_for_children".to_string(),
            suspended_at: Utc::now(),
            resumable: true,
            hook_point: Some("ChildCompletion".to_string()),
        });

        reconcile_actor_host_wait(&mut session, Some((None, None, None)), "actor-run");

        let runtime = session.agent_runtime_state.as_ref().unwrap();
        assert!(runtime.waiting_for_children.is_none());
        assert!(runtime.waiting_for_bash.is_none());
        assert_eq!(runtime.status, AgentStatusState::Idle);
        assert!(runtime.suspension.is_none());
        assert!(!session.metadata.contains_key("runtime.suspend_reason"));
        let legacy: AgentRuntimeState =
            serde_json::from_str(session.metadata.get("agent.runtime.state").unwrap()).unwrap();
        assert_eq!(legacy, *runtime);
    }

    #[test]
    fn actor_host_latest_legacy_only_wait_is_authoritative() {
        let mut persisted =
            bamboo_agent_core::Session::new_child("child", "parent", "model", "Child");
        let mut legacy_runtime = AgentRuntimeState::new("legacy-run");
        legacy_runtime.waiting_for_bash = Some(WaitingForBashState::for_bash(
            vec!["shell-1".to_string()],
            Utc::now(),
        ));
        persisted.metadata.insert(
            "agent.runtime.state".to_string(),
            serde_json::to_string(&legacy_runtime).unwrap(),
        );
        assert!(persisted.agent_runtime_state.is_none());

        let mut live = bamboo_agent_core::Session::new_child("child", "parent", "model", "Child");
        reconcile_actor_host_wait(&mut live, Some(host_wait_snapshot(&persisted)), "actor-run");

        let runtime = live.agent_runtime_state.as_ref().unwrap();
        assert!(runtime.waiting_for_bash.is_some());
        assert_eq!(runtime.status, AgentStatusState::Suspended);
        assert_eq!(
            live.metadata
                .get("runtime.suspend_reason")
                .map(String::as_str),
            Some("waiting_for_bash")
        );
    }
    #[tokio::test]
    async fn owned_child_setup_continues_when_the_callers_wait_is_cancelled() {
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();
        let waiting = tokio::spawn(await_owned_child_setup(async move {
            entered_tx.send(()).unwrap();
            release_rx.await.unwrap();
            finished_tx.send(()).unwrap();
            Ok(())
        }));
        entered_rx.await.unwrap();
        waiting.abort();
        assert!(waiting.await.unwrap_err().is_cancelled());
        release_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(1), finished_rx)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn local_auxiliary_drain_joins_even_with_retained_event_sender() {
        struct ObserveDrop(Arc<std::sync::atomic::AtomicBool>);
        impl Drop for ObserveDrop {
            fn drop(&mut self) {
                self.0.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }
        let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let observe = ObserveDrop(dropped.clone());
        let (retained_tx, mut rx) = tokio::sync::mpsc::channel::<()>(1);
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let _observe = observe;
            entered_tx.send(()).unwrap();
            rx.recv().await;
        });
        entered_rx.await.unwrap();
        let done = CancellationToken::new();
        tokio::time::timeout(
            Duration::from_secs(1),
            LocalChildAuxiliaryTasks {
                done: done.clone(),
                tasks: vec![("forwarder", task)],
            }
            .drain(),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(done.is_cancelled());
        assert!(dropped.load(std::sync::atomic::Ordering::SeqCst));
        assert!(retained_tx.is_closed());
    }

    #[tokio::test]
    async fn local_auxiliary_panic_denies_finalization() {
        let task = tokio::spawn(async { panic!("controlled forwarder panic") });
        while !task.is_finished() {
            tokio::task::yield_now().await;
        }
        assert!(LocalChildAuxiliaryTasks {
            done: CancellationToken::new(),
            tasks: vec![("forwarder", task)],
        }
        .drain()
        .await
        .is_err());
    }

    #[test]
    fn local_finalization_never_overwrites_a_successors_cache_snapshot() {
        for history in [false, true] {
            for parent_question in [false, true] {
                assert!(!publish_legacy_final_snapshot(
                    true,
                    history,
                    parent_question
                ));
                assert_eq!(
                    publish_legacy_final_snapshot(false, history, parent_question),
                    history || !parent_question
                );
            }
        }
    }

    #[test]
    fn activation_refusal_is_visible_without_successful_completion() {
        let (parent, mut parent_rx) = tokio::sync::broadcast::channel(4);
        let (child, mut child_rx) = tokio::sync::broadcast::channel(4);
        let message =
            publish_child_activation_blocked(&parent, &child, "child-id", "old stop unknown", true);
        assert!(message.contains("child-id") && message.contains("old stop unknown"));
        for receiver in [&mut parent_rx, &mut child_rx] {
            assert!(
                matches!(receiver.try_recv().unwrap(), AgentEvent::Error { message: received } if received == message)
            );
            assert!(matches!(
                receiver.try_recv(),
                Err(tokio::sync::broadcast::error::TryRecvError::Empty)
            ));
        }
    }

    #[test]
    fn local_finalization_requires_history_barrier_and_backend_receipt() {
        assert!(local_finalization_gate(true, true, true, &Ok(())).is_ok());
        assert!(local_finalization_gate(true, false, true, &Ok(())).is_err());
        assert!(local_finalization_gate(true, true, false, &Ok(())).is_err());
        assert!(local_finalization_gate(true, true, true, &Err("unconfirmed".into())).is_err());
        // Legacy execution retains its existing finalization behavior.
        assert!(local_finalization_gate(false, false, false, &Err("legacy".into())).is_ok());
    }
}
