//! Permission replay shared by server and Connect resumes. The caller keeps
//! its own runner and provider setup. Returning None prevents model startup.
use bamboo_agent_core::{
    storage::Storage,
    tools::{
        with_executing_session_caller, with_retained_tool_execution,
        ExecutingSupervisorObservation, RetainedToolExecution, ToolCall, ToolExecutionContext,
        ToolExecutor, ToolOutcome, ToolResult,
    },
    AgentEvent, Session,
};
use bamboo_engine::SessionRepository;
use bamboo_tools::{
    permission::{with_permission_replay_generation, PermissionChecker},
    ToolEmitter,
};
use std::sync::Arc;

use bamboo_engine::execution::{HistoryCommitBarrier, SessionExecutionReservation};
use bamboo_engine::session_app::types::ResumeConfigSnapshot;
use tokio::sync::{mpsc, oneshot};

use super::{claim_once_response_handoff, record_owned_permission_continuation, AppState};
use crate::connect::ConnectContext;
use bamboo_engine::session_app::approval_replay::{
    apply_permission_replay_result, find_permission_replay_target,
    refresh_retained_approval_replay_posture, repark_permission_replay,
    resolve_permission_replay_owner, restore_permission_replay_authorization,
    restore_permission_replay_caller, restore_permission_replay_execution,
    validate_permission_replay_authority, PermissionReplayTarget, ReparkedPermissionApproval,
};
use bamboo_engine::session_app::respond::{
    PERMISSION_REEXECUTE_GENERATION_METADATA_KEY, PERMISSION_REEXECUTE_METADATA_KEY,
};

/// The successor is dispatched only after its exact replay result is committed.
pub(crate) struct Successor {
    pub(crate) session_id: String,
    pub(crate) session: Session,
    pub(crate) execution_reservation: SessionExecutionReservation,
    pub(crate) config: ResumeConfigSnapshot,
    pub(crate) mpsc_tx: mpsc::Sender<AgentEvent>,
    pub(crate) history_commit_barrier: HistoryCommitBarrier,
}

/// Only the server response port can own a Once handoff. Connect takes its
/// storage and tools from its own bridge, including in embedded hosts.
pub(crate) enum Origin<'a> {
    Server {
        state: &'a AppState,
        approval: Option<&'a bamboo_domain::SupervisorApprovalCommit>,
        claim_ack: Option<oneshot::Sender<std::io::Result<()>>>,
    },
    Connect(&'a ConnectContext),
}

pub(crate) enum PendingReplay {
    Ordinary(Successor),
    Approved {
        next: Successor,
        call_id: String,
        generation: Option<String>,
    },
}

// Keep existing tracing targets and diagnostic messages for each adapter.
macro_rules! report {
    ($connect:expr, $level:ident, [$($fields:tt)*], $server:literal, $bridge:expr) => {{
        if $connect {
            tracing::$level!(target: "bamboo_server::connect::approvals", $($fields)*, "{}", $bridge);
        } else {
            tracing::$level!(target: "bamboo_server::app_state::resume_adapter", $($fields)*, $server);
        }
    }};
    ($connect:expr, $level:ident, [$($fields:tt)*], prefixed $msg:literal) => {
        report!($connect, $level, [$($fields)*], $msg, concat!("connect ", $msg))
    };
    ($connect:expr, $level:ident, [$($fields:tt)*], $both:literal) => {
        report!($connect, $level, [$($fields)*], $both, $both)
    };
}

struct BoundReplay {
    target: PermissionReplayTarget,
    executor: Arc<dyn ToolExecutor>,
    owner: Option<String>,
    supervisor: Option<ExecutingSupervisorObservation>,
    caller: Option<bamboo_domain::SessionCallerReference>,
    execution: Option<RetainedToolExecution>,
}

impl Origin<'_> {
    fn sessions(&self) -> &SessionRepository {
        match self {
            Self::Server { state, .. } => &state.session_repo,
            Self::Connect(ctx) => &ctx.session_repo,
        }
    }

    fn storage(&self) -> &dyn Storage {
        match self {
            Self::Server { state, .. } => state.storage.as_ref(),
            Self::Connect(ctx) => ctx.session_repo.storage().as_ref(),
        }
    }

    fn checker(&self) -> &dyn PermissionChecker {
        match self {
            Self::Server { state, .. } => state.permission_checker.as_ref(),
            Self::Connect(ctx) => ctx.permission_checker.as_ref(),
        }
    }

    fn live_config(&self) -> &tokio::sync::RwLock<bamboo_config::Config> {
        match self {
            Self::Server { state, .. } => state.config.as_ref(),
            Self::Connect(ctx) => ctx.config.as_ref(),
        }
    }

    /// Bind the exact approved generation and caller before any state change.
    fn bind(
        &self,
        session_id: &str,
        session: &Session,
        call_id: &str,
        generation: Option<&str>,
    ) -> Option<BoundReplay> {
        let connect = matches!(self, Self::Connect(_));
        let Some(replay_target) = find_permission_replay_target(session, call_id, generation)
        else {
            report!(
                connect, error, [%session_id, tool_call_id = %call_id, request_generation = ?generation],
                prefixed "permission replay target missing or generation-mismatched; markers retained and resume refused"
            );
            return None;
        };
        if generation.is_none() && replay_target.request_generation().is_some() {
            report!(
                connect, error, [%session_id, tool_call_id = %call_id],
                prefixed "typed permission replay is missing its generation marker; refusing to resume"
            );
            return None;
        }
        let tool_name = replay_target.tool_call().function.name.as_str();
        let executor = match self {
            Origin::Server { state, .. } => state.tools_for(crate::tools::ToolSurface::Root),
            Origin::Connect(ctx) => ctx.tools.clone(),
        };
        let executor = executor.for_session(session).unwrap_or(executor);
        let replay_owner =
            resolve_permission_replay_owner(session, &replay_target, executor.as_ref())
                .inspect_err(|error| {
                    report!(
                        connect, error, [%session_id, %error],
                        "retained permission operation refused; pending markers preserved"
                    );
                })
                .ok()?;
        if replay_owner.is_none() && generation.is_some() {
            report!(
                connect, error, [%session_id, %tool_name],
                prefixed "approved replay has no registered execution owner; markers retained"
            );
            return None;
        }
        let execution_name = replay_owner.as_deref().unwrap_or(tool_name);
        let executing_supervisor =
            validate_permission_replay_authority(session, &replay_target, execution_name)
                .inspect_err(|error| {
                    report!(
                        connect, error, [%session_id, %error],
                        "Supervisor approval replay binding failed closed"
                    );
                })
                .ok()?;
        let executing_caller = restore_permission_replay_caller(session, &replay_target)
            .inspect_err(|error| {
                report!(
                    connect, error, [%session_id, %error],
                    "original caller replay binding failed closed; markers preserved"
                );
            })
            .ok()?;
        let retained_execution =
            restore_permission_replay_execution(session, &replay_target, execution_name)
                .inspect_err(|error| {
                    report!(
                        connect, error, [%session_id, %error],
                        "retained contract refused; markers preserved"
                    );
                })
                .ok()?;

        Some(BoundReplay {
            target: replay_target,
            executor,
            owner: replay_owner,
            supervisor: executing_supervisor,
            caller: executing_caller,
            execution: retained_execution,
        })
    }
}

impl Successor {
    /// A response batch must be visible in history before either path starts.
    /// On failure relinquish the reservation without consuming the handoff.
    pub(crate) async fn prepare(mut self, connect: bool) -> Option<PendingReplay> {
        let events = self.execution_reservation.take_root_response_events();
        if !events.is_empty() {
            for event in events {
                if self.mpsc_tx.send(event).await.is_err() {
                    self.execution_reservation.abandon().await;
                    return None;
                }
            }
            if !self
                .history_commit_barrier
                .send_and_wait(&self.mpsc_tx, self.session_id.clone())
                .await
            {
                report!(connect,warn,[session_id=%self.session_id],
                    "Root response publication was not confirmed",
                    "Root Connect response publication was not confirmed");
                self.execution_reservation.abandon().await;
                return None;
            }
        }

        let data = &self.session.metadata;
        let generation = data.get(PERMISSION_REEXECUTE_GENERATION_METADATA_KEY);
        match data.get(PERMISSION_REEXECUTE_METADATA_KEY) {
            Some(call_id) => Some(PendingReplay::Approved {
                call_id: call_id.clone(),
                generation: generation.cloned(),
                next: self,
            }),
            None if generation.is_some() => {
                report!(connect,error,[session_id=%self.session_id],
                    "orphaned permission replay generation marker; refusing to resume",
                    "connect found orphaned permission replay generation marker; refusing to resume");
                None
            }
            None => Some(PendingReplay::Ordinary(self)),
        }
    }

    pub(crate) async fn replay(
        mut self,
        mut origin: Origin<'_>,
        call_id: String,
        generation: Option<String>,
    ) -> Option<Self> {
        let session_id = &self.session_id;
        let connect = matches!(origin, Origin::Connect(_));
        let BoundReplay {
            target,
            executor,
            owner,
            supervisor,
            caller,
            execution,
        } = origin.bind(session_id, &self.session, &call_id, generation.as_deref())?;
        let tool_call = target.tool_call();
        let tool_name = tool_call.function.name.as_str();
        let configured_mode = origin
            .checker()
            .permission_config()
            .map(|config| config.mode())
            .unwrap_or_default();
        let decision = match refresh_retained_approval_replay_posture(
            origin.storage(),
            &mut self.session,
            configured_mode,
            owner.as_deref(),
            execution.as_ref(),
        )
        .await
        {
            Ok(decision) => decision,
            Err(error) => {
                // The durable marker remains intact so a later retry can
                // re-check policy; no ToolStart or executor entry occurs.
                report!(
                    connect, error, [%session_id, tool_call_id = %call_id, %error],
                    prefixed "approval replay posture refresh failed closed"
                );
                return None;
            }
        };
        let blocked_by_tool_authority = decision.requires_guarded_resolution();

        if let Origin::Server {
            state,
            approval,
            claim_ack,
        } = &mut origin
        {
            self.execution_reservation = claim_once_response_handoff(
                state,
                &mut self.session,
                self.execution_reservation,
                *approval,
                claim_ack.take(),
            )
            .await?;
        }
        self.session
            .metadata
            .remove(PERMISSION_REEXECUTE_METADATA_KEY);
        self.session
            .metadata
            .remove(PERMISSION_REEXECUTE_GENERATION_METADATA_KEY);

        let (content, success) = match decision.execution_flags(tool_name) {
            Err(reason) => (reason, false),
            Ok(flags) => {
                let replay_owner = owner
                    .as_deref()
                    .expect("Execute requires a registered execution owner");
                let Some(permission_config) = origin.checker().permission_config() else {
                    report!(
                        connect, error, [%session_id, tool_call_id = %call_id],
                        prefixed "typed approval replay has no permission configuration; refusing to resume"
                    );
                    return None;
                };
                if let Err(error) = restore_permission_replay_authorization(
                    permission_config.as_ref(),
                    &self.session,
                    &target,
                    replay_owner,
                ) {
                    report!(
                        connect, error, [%session_id, tool_call_id = %call_id, %error],
                        prefixed "typed approval replay authorization recovery failed closed"
                    );
                    return None;
                }
                let is_mutating = bamboo_tools::orchestrator::classify_tool(tool_name)
                    == bamboo_tools::orchestrator::ToolMutability::Mutating;

                if let Some(persistence) = self.execution_reservation.execution_persistence() {
                    match persistence.load_runtime_session(session_id).await {
                        Ok(Some(_)) => {}
                        result => {
                            report!(
                                connect, warn, [%session_id, ?result],
                                "Root replay lost its execution owner before tool handoff",
                                "Root Connect replay lost its owner before tool handoff"
                            );
                            return None;
                        }
                    }
                }

                // Only an admitted replay emits lifecycle start.
                let mut emitter = ToolEmitter::new(&tool_call.id, tool_name, is_mutating);
                emitter.set_auto_approved(true);
                let _ = self
                    .mpsc_tx
                    .send(emitter.begin().clone().into_agent_event())
                    .await;

                let root_id = if self.session.root_session_id.trim().is_empty() {
                    &self.session.id
                } else {
                    &self.session.root_session_id
                };
                let context = ToolExecutionContext {
                    executing_supervisor: supervisor,
                    session_id: Some(self.session.id.as_str()),
                    root_session_id: Some(root_id.as_str()),
                    tool_call_id: &call_id,
                    event_tx: Some(&self.mpsc_tx),
                    available_tool_schemas: None,
                    bypass_permissions: flags.bypass_permissions,
                    auto_approve_permissions: flags.auto_approve_permissions,
                    plan_read_only: flags.plan_read_only,
                    can_async_resume: false,
                    bash_completion_sink: None,
                    pre_parsed_args: None,
                };
                // A CLI deadline can expire while the durable response is
                // being claimed. Resolve the call without starting late work.
                let exec_result = if self.execution_reservation.cancel_token().is_cancelled()
                    && bamboo_tools::tools::exec_command::ExecCommandScope::current().is_some()
                {
                    Err(bamboo_agent_core::ToolError::execution(
                        "Command cancelled before approved tool dispatch",
                    ))
                } else {
                    let invoke = bamboo_engine::runner::execute_approved_tool(
                        executor.as_ref(),
                        &self.session,
                        Some(origin.live_config()),
                        &self.config.disabled_tools,
                        tool_call,
                        replay_owner,
                        context,
                    );
                    with_permission_replay_generation(
                        &self.session.id,
                        &call_id,
                        generation.as_deref(),
                        with_retained_tool_execution(
                            execution,
                            with_executing_session_caller(caller.map(Arc::new), invoke),
                        ),
                    )
                    .await
                    .map(ToolOutcome::into_tool_result)
                };
                match exec_result {
                    Ok(tool_result) => {
                        match repark_permission_replay(
                            &mut self.session,
                            &target,
                            &tool_result,
                            replay_owner,
                        ) {
                            Ok(Some(reparked)) => {
                                self.pause(&origin, tool_call, emitter, tool_result, reparked)
                                    .await;
                                return None;
                            }
                            Ok(None) => {}
                            Err(error) => {
                                report!(
                                    connect, error, [%session_id, tool_call_id = %call_id, %error],
                                    prefixed "additional permission replay could not be re-parked; refusing to resume"
                                );
                                return None;
                            }
                        }
                        let _ = self
                            .mpsc_tx
                            .send(
                                emitter
                                    .finish(Some("Re-executed after approval".to_string()))
                                    .clone()
                                    .into_agent_event(),
                            )
                            .await;
                        let outcome = (tool_result.result.clone(), tool_result.success);
                        let _ = self
                            .mpsc_tx
                            .send(AgentEvent::ToolComplete {
                                tool_call_id: tool_call.id.clone(),
                                result: tool_result,
                            })
                            .await;
                        outcome
                    }
                    Err(error) => {
                        let message = format!("Tool re-execution after approval failed: {error}");
                        let _ = self
                            .mpsc_tx
                            .send(emitter.error(message.clone()).clone().into_agent_event())
                            .await;
                        (message, false)
                    }
                }
            }
        };

        if connect {
            tracing::info!(target: "bamboo_server::connect::approvals",
                "[{}] connect: resolved approved tool replay '{}' ({}) -> success={}",
                session_id,
                tool_name,
                call_id,
                success
            );
        } else {
            tracing::info!(target: "bamboo_server::app_state::resume_adapter",
                "[{}] Resolved approved tool replay '{}' ({}) -> success={}",
                session_id,
                tool_name,
                call_id,
                success
            );
        }
        if !apply_permission_replay_result(&mut self.session, &target, content, success) {
            report!(
                connect, error, [%session_id, tool_call_id = %call_id],
                prefixed "approved tool replay result target changed unexpectedly; refusing to resume"
            );
            return None;
        }
        if !connect {
            record_owned_permission_continuation(&mut self.session, &self.execution_reservation);
        }
        if let Some(persistence) = self.execution_reservation.execution_persistence() {
            if let Err(error) = persistence.save_runtime_session(&mut self.session).await {
                report!(
                    connect, warn, [%session_id, %error],
                    "Root replay checkpoint rejected before continuation",
                    "Root Connect replay checkpoint rejected before continuation"
                );
                return None;
            }
        } else if blocked_by_tool_authority {
            if let Err(error) = origin
                .sessions()
                .save_replay_resolution(&mut self.session)
                .await
            {
                report!(
                    connect, error, [%session_id, %error],
                    prefixed "blocked approval replay result failed to persist; refusing to resume"
                );
                return None;
            }
        } else {
            origin.sessions().save_and_cache(&mut self.session).await;
        }

        Some(self)
    }

    /// Publish the additional question and its history before releasing the
    /// reservation. The model must stay paused on every exit from this path.
    async fn pause(
        mut self,
        origin: &Origin<'_>,
        tool_call: &ToolCall,
        mut emitter: ToolEmitter,
        tool_result: ToolResult,
        reparked: ReparkedPermissionApproval,
    ) {
        let connect = matches!(origin, Origin::Connect(_));
        let session_id = &self.session_id;
        let mpsc_tx = &self.mpsc_tx;
        let _ = mpsc_tx
            .send(
                emitter
                    .finish(Some("Awaiting additional permission approval".to_string()))
                    .clone()
                    .into_agent_event(),
            )
            .await;
        let _ = mpsc_tx
            .send(AgentEvent::ToolComplete {
                tool_call_id: tool_call.id.clone(),
                result: tool_result,
            })
            .await;
        let _ = mpsc_tx
            .send(AgentEvent::NeedClarification {
                question: reparked.question,
                options: (!reparked.options.is_empty()).then_some(reparked.options),
                tool_call_id: Some(tool_call.id.clone()),
                tool_name: Some(tool_call.function.name.clone()),
                allow_custom: reparked.allow_custom,
                source: Some(bamboo_agent_core::PendingQuestionSource::PauseTool),
            })
            .await;
        if let Some(persistence) = self.execution_reservation.execution_persistence() {
            if let Err(error) = persistence
                .save_finalized_runtime_session(&mut self.session)
                .await
            {
                report!(
                    connect, warn, [%session_id, %error],
                    "Root replay pause checkpoint rejected",
                    "Root Connect repark checkpoint rejected"
                );
                return;
            }
        } else {
            origin.sessions().save_and_cache(&mut self.session).await;
        }
        if !self
            .history_commit_barrier
            .send_and_wait(mpsc_tx, session_id.clone())
            .await
        {
            report!(
                connect, warn, [%session_id],
                "Root replay pause history publication was not confirmed",
                "Root Connect repark history publication was not confirmed"
            );
            return;
        }
        self.execution_reservation
            .finish_root_actor(bamboo_domain::ActorActivationFinish::Succeeded)
            .await;
        self.execution_reservation.abandon().await;
    }
}
