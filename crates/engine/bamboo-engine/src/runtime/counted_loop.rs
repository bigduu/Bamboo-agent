//! Live, bounded repetition inside an existing execution owner (#898).
//!
//! This is an engine primitive, not a scheduler or a management API. Each
//! iteration retains the same Session and provider context. Persisted live
//! state is inspectable but is never automatically replayed by a new activation.

use bamboo_agent_core::{AgentError, Message, Session};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use super::config::AgentLoopConfig;

mod task_list_stop;
mod test_command_stop;
mod workspace_file_stop;
pub use task_list_stop::{TaskListStop, TaskListStopObservation, TaskListStopOutcome};
pub(crate) use test_command_stop::{
    capture_native as capture_native_shell, Invocation as ShellInvocation, TestShellReceipt,
};
pub use test_command_stop::{TestCommandStop, TestCommandStopObservation, TestCommandStopOutcome};
pub use workspace_file_stop::{
    WorkspaceFileStop, WorkspaceFileStopObservation, WorkspaceFileStopOutcome,
};

pub const LOOP_STATE_METADATA_KEY: &str = "runtime.counted_loop";
pub const MAX_LOOP_ITERATIONS: u32 = 100;
pub const MAX_LOOP_ROUNDS: u32 = 1_000;
pub const MAX_LOOP_PROMPT_BYTES: usize = 16 * 1024;
const MAX_STATE_BYTES: usize = MAX_LOOP_PROMPT_BYTES * 8;

#[cfg(test)]
#[path = "conversation_admission_tests.rs"]
mod conversation_admission_tests;

/// Host-supplied bounds for one live generation. There is no implicit default.
/// Clones share the stop signal. Stop drains an already admitted iteration's
/// current round/tool batch; it admits no subsequent round or iteration.
#[derive(Clone)]
pub struct CountedLoopConfig {
    pub max_iterations: u32,
    pub max_total_rounds: u32,
    stop_predicate: Option<StopPredicate>,
    stop: CancellationToken,
    owner: Option<CountedLoopOwner>,
}

#[derive(Clone, Debug)]
enum StopPredicate {
    TaskListComplete,
    WorkspaceFileExists(String),
    TestCommand(Option<String>),
}

#[derive(Clone)]
struct CountedLoopOwner {
    run: crate::session_activation::SessionRunOwnership,
    session_birth: chrono::DateTime<chrono::Utc>,
    test_command: Option<std::sync::Arc<test_command_stop::TestCommandTracker>>,
}

impl std::fmt::Debug for CountedLoopConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CountedLoopConfig")
            .field("max_iterations", &self.max_iterations)
            .field("max_total_rounds", &self.max_total_rounds)
            .field("stop_predicate", &self.stop_predicate)
            .field("stopped", &self.stop.is_cancelled())
            .finish_non_exhaustive()
    }
}

impl CountedLoopConfig {
    pub fn new(max_iterations: u32, max_total_rounds: u32) -> Self {
        Self {
            max_iterations,
            max_total_rounds,
            stop_predicate: None,
            stop: CancellationToken::new(),
            owner: None,
        }
    }

    /// Finish early when a completed iteration observes a nonempty committed
    /// Task list with every item completed. Selects this run's stop predicate.
    pub fn until_task_list_complete(mut self) -> Self {
        self.stop_predicate = Some(StopPredicate::TaskListComplete);
        self
    }

    /// Finish early when a completed iteration observes a regular file in the
    /// active Workspace. Selects this run's stop predicate. The request validates
    /// its Workspace-relative path (with `/` separators) before execution.
    pub fn until_workspace_file_exists(mut self, relative_path: impl Into<String>) -> Self {
        self.stop_predicate = Some(StopPredicate::WorkspaceFileExists(relative_path.into()));
        self
    }

    /// Finish early after the latest matching native shell command exits
    /// successfully in the current iteration's default Workspace. The
    /// predicate observes explicit tool calls at the iteration boundary.
    pub fn until_test_command_succeeds(mut self, command: impl AsRef<str>) -> Self {
        self.stop_predicate = Some(StopPredicate::TestCommand(
            test_command_stop::command_sha256(command.as_ref()),
        ));
        self
    }

    /// Bind only the request value after consuming its real execution lease.
    /// Earlier stop/config clones remain unbound and convey no ownership.
    pub(crate) fn bind_owner(
        &mut self,
        run: crate::session_activation::SessionRunOwnership,
        session: &Session,
    ) {
        self.owner = Some(CountedLoopOwner {
            run,
            session_birth: session.created_at,
            test_command: matches!(self.stop_predicate, Some(StopPredicate::TestCommand(_)))
                .then(std::sync::Arc::default),
        });
    }

    pub(crate) fn ownership(&self) -> Option<crate::session_activation::SessionRunOwnership> {
        self.owner.as_ref().map(|owner| owner.run.clone())
    }

    pub(crate) async fn owns_session(
        &self,
        router: Option<&std::sync::Arc<crate::session_activation::SessionActivationRouter>>,
        session: &Session,
    ) -> bool {
        let Some(owner) = self.owner.as_ref() else {
            return false;
        };
        owner.session_birth == session.created_at
            && router.is_some_and(|router| owner.run.matches_router(router))
            && owner.run.is_current(&session.id).await
    }

    pub(crate) async fn has_current_owner(&self, session: &Session) -> bool {
        match self.owner.as_ref() {
            Some(owner) => {
                owner.session_birth == session.created_at && owner.run.is_current(&session.id).await
            }
            None => false,
        }
    }

    /// Idempotent, live-only stop. Ordinary Session cancellation remains
    /// independent and uses the existing cancellation/error path.
    pub(crate) fn replace_stop(&mut self, stop: CancellationToken) {
        self.stop = stop;
    }

    pub fn stop(&self) {
        self.stop.cancel();
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LoopStatus {
    Running,
    Finalizing,
    Completed,
    Stopped,
    Cancelled,
    BudgetExhausted,
    Failed,
    RecoveryUnsupported,
}

/// Persisted through the existing Session checkpoint, with no separate store.
/// Objective revision is fixed at one in this slice. Future edits must use the
/// generation and revision instead of treating a free-text followup as an edit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoopState {
    pub schema_version: u32,
    pub generation: String,
    pub revision: u64,
    pub objective_revision: u64,
    pub owner_execution_id: String,
    pub objective: String,
    pub max_iterations: u32,
    pub max_total_rounds: u32,
    pub iterations_started: u32,
    pub iterations_completed: u32,
    /// Conservative admissions, including a round whose preparation later fails.
    /// Existing provider retries stay within one round and retain their limits.
    pub rounds_started: u32,
    pub status: LoopStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control: Option<super::loop_control::ManagedLoopState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_list_stop: Option<TaskListStop>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_file_stop: Option<WorkspaceFileStop>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub test_command_stop: Option<TestCommandStop>,
}

fn invalid(reason: &str) -> AgentError {
    AgentError::Budget(format!("counted loop: {reason}"))
}

fn validate_bounds(iterations: u32, rounds: u32, objective: &str) -> Result<(), AgentError> {
    if !(1..=MAX_LOOP_ITERATIONS).contains(&iterations)
        || !(iterations..=MAX_LOOP_ROUNDS).contains(&rounds)
        || objective.trim().is_empty()
        || objective.len() > MAX_LOOP_PROMPT_BYTES
    {
        return Err(invalid("invalid iteration, total-round, or prompt bound"));
    }
    Ok(())
}

impl LoopState {
    fn validate(&self) -> Result<(), AgentError> {
        validate_bounds(self.max_iterations, self.max_total_rounds, &self.objective)?;
        let supported_schema = match (
            self.schema_version,
            self.control.as_ref(),
            self.task_list_stop,
            self.workspace_file_stop.as_ref(),
            self.test_command_stop.as_ref(),
        ) {
            (1, None, None, None, None) => self.objective_revision == 1,
            (2, Some(control), None, None, None) => {
                control.validate(self)?;
                self.objective_revision > 0 && self.objective_revision < u64::MAX
            }
            (3, None, Some(stop), None, None) => {
                self.objective_revision == 1
                    && stop.last_observation.is_none_or(|observation| {
                        self.valid_stop_observation(
                            observation.iteration,
                            observation.outcome == TaskListStopOutcome::Incomplete,
                            observation.outcome.failure().is_some(),
                        )
                    })
            }
            (4, None, None, Some(stop), None) => {
                self.objective_revision == 1
                    && workspace_file_stop::valid_relative_path(&stop.relative_path)
                    && stop.last_observation.as_ref().is_none_or(|observation| {
                        observation.has_valid_workspace()
                            && self.valid_stop_observation(
                                observation.iteration,
                                observation.outcome == WorkspaceFileStopOutcome::Missing,
                                observation.outcome.failure().is_some(),
                            )
                    })
            }
            (5, None, None, None, Some(stop)) => {
                self.objective_revision == 1
                    && test_command_stop::valid_digest(&stop.command_sha256)
                    && stop.last_observation.is_none_or(|observation| {
                        (1..=self.iterations_completed).contains(&observation.iteration)
                            && (!observation.outcome.passed()
                                || (observation.iteration == self.iterations_completed
                                    && self.iterations_started == self.iterations_completed))
                    })
            }
            _ => false,
        };
        if !supported_schema
            || self.revision == 0
            || self.revision == u64::MAX
            || uuid::Uuid::parse_str(&self.generation).is_err()
            || self.owner_execution_id.is_empty()
            || self.owner_execution_id.len() > 128
            || self.iterations_started > self.max_iterations
            || self.iterations_completed > self.iterations_started
            || self.iterations_started - self.iterations_completed > 1
            || self.rounds_started > self.max_total_rounds
            || self.rounds_started < self.iterations_started
            || (matches!(self.status, LoopStatus::Finalizing | LoopStatus::Completed)
                && !self.reached_target())
            || (self.status == LoopStatus::Running && self.reached_target())
        {
            return Err(invalid("malformed or unsupported persisted state"));
        }
        Ok(())
    }

    fn valid_stop_observation(&self, iteration: u32, can_continue: bool, failed: bool) -> bool {
        (1..self.max_iterations).contains(&iteration)
            && iteration <= self.iterations_completed
            && (can_continue
                || (iteration == self.iterations_completed
                    && self.iterations_started == self.iterations_completed))
            && (!failed
                || matches!(
                    self.status,
                    LoopStatus::Failed | LoopStatus::Cancelled | LoopStatus::Stopped
                ))
    }

    fn reached_target(&self) -> bool {
        self.iterations_completed == self.max_iterations
            || self
                .task_list_stop
                .and_then(|stop| stop.last_observation)
                .is_some_and(|observation| observation.outcome == TaskListStopOutcome::Complete)
            || self
                .workspace_file_stop
                .as_ref()
                .and_then(|stop| stop.last_observation.as_ref())
                .is_some_and(|observation| observation.outcome == WorkspaceFileStopOutcome::Present)
            || (self.rounds_started < self.max_total_rounds
                && self
                    .test_command_stop
                    .as_ref()
                    .and_then(|stop| stop.last_observation)
                    .is_some_and(|observation| observation.outcome.passed()))
    }

    fn live(&self) -> bool {
        matches!(self.status, LoopStatus::Running | LoopStatus::Finalizing)
    }

    async fn observe_stop_predicate(
        &mut self,
        session: &Session,
        config: &AgentLoopConfig,
    ) -> Result<Option<&'static str>, AgentError> {
        if let Some(stop) = self.task_list_stop.as_mut() {
            let storage = config
                .storage
                .as_deref()
                .ok_or_else(|| invalid("the Task list stop condition requires Session storage"))?;
            let observation =
                task_list_stop::observe(session, storage, self.iterations_completed).await;
            stop.last_observation = Some(observation);
            return Ok(observation.outcome.failure());
        }
        if let Some(stop) = self.workspace_file_stop.as_mut() {
            let observation = workspace_file_stop::observe(
                session,
                &stop.relative_path,
                self.iterations_completed,
            )
            .await;
            let failure = observation.outcome.failure();
            stop.last_observation = Some(observation);
            return Ok(failure);
        }
        if let Some(stop) = self.test_command_stop.as_mut() {
            let workspace = session
                .workspace_path_meta()
                .filter(|path| test_command_stop::workspace(path));
            let outcome = config
                .effective_counted_loop()
                .and_then(|counted| counted.owner.as_ref())
                .and_then(|owner| owner.test_command.as_ref())
                .map_or(TestCommandStopOutcome::Unavailable, |tracker| {
                    tracker.observe(self.iterations_completed, workspace.as_deref())
                });
            stop.last_observation = Some(TestCommandStopObservation {
                iteration: self.iterations_completed,
                outcome,
            });
        }
        Ok(None)
    }
}

/// Fallible inspection: malformed state must never look like an absent loop.
pub fn read_loop_state(session: &Session) -> Result<Option<LoopState>, AgentError> {
    let Some(raw) = session.metadata.get(LOOP_STATE_METADATA_KEY) else {
        return Ok(None);
    };
    if raw.len() > MAX_STATE_BYTES {
        return Err(invalid("persisted state exceeds its byte bound"));
    }
    let state: LoopState = serde_json::from_str(raw)
        .map_err(|_| invalid("malformed or unsupported persisted state"))?;
    state.validate()?;
    Ok(Some(state))
}

async fn checkpoint(
    session: &mut Session,
    config: &AgentLoopConfig,
    state: LoopState,
) -> Result<(), AgentError> {
    stage_state(session, state)?;
    super::loop_control::scoped::persist_current_checkpoint(session, config).await
}

async fn checkpoint_state(
    session: &mut Session,
    persistence: Option<&dyn bamboo_domain::RuntimeSessionPersistence>,
    state: LoopState,
) -> Result<(), AgentError> {
    stage_state(session, state)?;
    persist_checkpoint(session, persistence).await
}

/// Validate the exact next checkpoint, including JSON escaping and receipts,
/// before reserving any control capability or publishing bytes to a Session.
pub(crate) fn encode_next_state(state: &LoopState) -> Result<String, AgentError> {
    let mut state = state.clone();
    state.revision = state
        .revision
        .checked_add(1)
        .ok_or_else(|| invalid("state revision exhausted"))?;
    state.validate()?;
    let encoded = serde_json::to_string(&state).map_err(|_| invalid("cannot serialize state"))?;
    if encoded.len() > MAX_STATE_BYTES {
        return Err(invalid("persisted state exceeds its byte bound"));
    }
    Ok(encoded)
}

pub(crate) fn stage_state(session: &mut Session, state: LoopState) -> Result<String, AgentError> {
    let encoded = encode_next_state(&state)?;
    session
        .metadata
        .insert(LOOP_STATE_METADATA_KEY.into(), encoded.clone());
    Ok(encoded)
}

pub(crate) async fn persist_checkpoint(
    session: &mut Session,
    persistence: Option<&dyn bamboo_domain::RuntimeSessionPersistence>,
) -> Result<(), AgentError> {
    if let Some(persistence) = persistence {
        persistence
            .checkpoint_runtime_session(session)
            .await
            .map_err(|_| invalid("Session checkpoint failed; execution not admitted"))?;
    }
    Ok(())
}

/// Read-only refusal, also used before outer runtime/adapter finalizers.
/// A raw caller never gains a lease or write authority by presenting metadata.
pub fn reject_recovery(session: &Session) -> Result<(), AgentError> {
    if read_loop_state(session)?.is_some_and(|state| {
        state.live()
            || state.status == LoopStatus::RecoveryUnsupported
            || has_pending_repeat(session, &state)
    }) {
        return Err(invalid(
            "recovery unsupported; the prior admission is not replayed",
        ));
    }
    Ok(())
}

// A generated continuation is not a new external admission. Match the exact
// unfinished iteration; older completed repeats in this generation are history.
fn has_pending_repeat(session: &Session, state: &LoopState) -> bool {
    if state.iterations_started == state.iterations_completed {
        return false;
    }
    let counted = |message: &Message| {
        message
            .metadata
            .as_ref()
            .and_then(|meta| meta.get("runtime_kind"))
            .and_then(serde_json::Value::as_str)
            == Some("counted_loop_iteration")
    };
    let pending = session.messages.iter().rposition(|message| {
        message.role == bamboo_agent_core::Role::User
            && counted(message)
            && message.metadata.as_ref().is_some_and(|meta| {
                meta.get("loop_generation")
                    .and_then(serde_json::Value::as_str)
                    == Some(state.generation.as_str())
                    && meta
                        .get("objective_revision")
                        .and_then(serde_json::Value::as_u64)
                        == Some(state.objective_revision)
                    && meta.get("iteration").and_then(serde_json::Value::as_u64)
                        == Some(u64::from(state.iterations_started))
            })
    });
    pending.is_some_and(|position| {
        !session.messages[position + 1..].iter().any(|message| {
            message.role == bamboo_agent_core::Role::User
                && !counted(message)
                && !bamboo_domain::session::is_system_resume_message(message)
        })
    })
}

/// A failed error save can leave an unfinished terminal clone without the
/// repeat already committed on disk. Public raw execution checks this before
/// any hooks/finalizers. Reading never grants a lease or checkpoint authority.
pub(crate) async fn reject_ambiguous_reentry(
    session: &Session,
    persistence: &dyn bamboo_domain::RuntimeSessionPersistence,
) -> Result<(), AgentError> {
    session
        .check_execution_compatibility()
        .map_err(|error| AgentError::Tool(error.to_string()))?;
    // Public raw execution can receive a caller snapshot older than the
    // retained contract even without a counted loop. Inspect the canonical
    // snapshot before hooks, marker changes or any final-checkpoint carrier.
    let durable = persistence
        .load_runtime_admission_snapshot(&session.id)
        .await
        .map_err(|_| invalid("cannot inspect durable state; recovery unsupported"))?;
    if let Some(durable) = durable.as_ref() {
        durable
            .check_execution_compatibility()
            .map_err(|error| AgentError::Tool(error.to_string()))?;
    }
    super::runner::state_bridge::check_conversation_readback(session, durable.as_ref())?;
    reject_recovery(session)?;
    let Some(state) = read_loop_state(session)? else {
        return Ok(());
    };
    if state.iterations_started == state.iterations_completed {
        return Ok(());
    }
    let Some(durable) = durable else {
        return Err(invalid(
            "recovery unsupported; durable state missing; reload required",
        ));
    };
    reject_recovery(&durable)?;
    if durable.created_at != session.created_at
        || read_loop_state(&durable)?.as_ref() != Some(&state)
    {
        return Err(invalid(
            "recovery unsupported; durable generation or revision changed; reload required",
        ));
    }
    Ok(())
}

fn interrupted_runtime_matches(
    session_id: &str,
    runtime: &bamboo_domain::AgentRuntimeState,
    state: &LoopState,
) -> bool {
    match runtime.execution_id.as_deref() {
        Some(id) => id == state.owner_execution_id,
        // Only old snapshots without the typed identity may use the complete
        // round namespace. A Session-id run_id or absent round proves nothing.
        None => runtime.round.last_round_id.as_ref().is_some_and(|round| {
            *round
                == crate::runtime::runner::round_prelude::build_round_id(
                    session_id,
                    &state.owner_execution_id,
                    runtime.round.current_round as usize,
                )
        }),
    }
}

fn fail_interrupted_runtime(session: &mut Session, state: &LoopState) {
    if let Some(runtime) = session.agent_runtime_state.as_mut() {
        if interrupted_runtime_matches(&session.id, runtime, state)
            && matches!(
                runtime.status,
                bamboo_domain::AgentStatusState::Initializing
                    | bamboo_domain::AgentStatusState::Running
                    | bamboo_domain::AgentStatusState::Finalizing
                    | bamboo_domain::AgentStatusState::Completed
            )
        {
            runtime.status = bamboo_domain::AgentStatusState::Failed;
        }
    }
}

/// Called only at an existing consumed/reserved lease boundary, before any
/// preparation, tool replay, hooks or outer final save. No admission is minted.
/// A real registration proves logical exclusion, never Actor write authority:
/// callers must supply their already-bound execution persistence.
pub(crate) async fn admit_registered(
    session: &mut Session,
    ownership: Option<&crate::session_activation::SessionRunOwnership>,
    router: Option<&std::sync::Arc<crate::session_activation::SessionActivationRouter>>,
    persistence: &dyn bamboo_domain::RuntimeSessionPersistence,
) -> Result<(), AgentError> {
    session
        .check_execution_compatibility()
        .map_err(|error| AgentError::Tool(error.to_string()))?;
    let presented = read_loop_state(session)?;
    // Always read, even when the caller predates the first counted admission.
    let durable = persistence
        .load_runtime_admission_snapshot(&session.id)
        .await
        .map_err(|_| invalid("cannot inspect durable state; execution not admitted"))?;
    if let Some(durable) = durable.as_ref() {
        durable
            .check_execution_compatibility()
            .map_err(|error| AgentError::Tool(error.to_string()))?;
    }
    super::runner::state_bridge::check_conversation_readback(session, durable.as_ref())?;
    let stored = durable.as_ref().map(read_loop_state).transpose()?.flatten();
    if presented != stored
        || (stored.is_some()
            && durable
                .as_ref()
                .is_some_and(|fresh| fresh.created_at != session.created_at))
    {
        return Err(invalid(
            "recovery unsupported; durable generation or revision changed; reload required",
        ));
    }
    let Some(mut state) = stored else {
        return Ok(());
    };
    if state.status == LoopStatus::RecoveryUnsupported {
        return reject_recovery(session);
    }
    if !state.live() {
        reject_recovery(session)?;
        // A failed error-save can leave the live clone without the repeat
        // that was already committed. Only canonical input can clear that
        // ambiguity; a preappend SDK submission is not a recovery capability.
        if let Some(fresh) = durable.as_ref() {
            reject_recovery(fresh)?;
        }
        return Ok(());
    }
    let Some(ownership) = ownership else {
        return reject_recovery(session);
    };
    if !router.is_some_and(|router| ownership.matches_router(router))
        || !ownership.is_current(&session.id).await
    {
        return Err(invalid(
            "recovery unsupported; exact activation owner required",
        ));
    }
    if durable
        .as_ref()
        .is_some_and(|fresh| persistence.root_actor_execution_required(fresh))
    {
        return Err(invalid("recovery unsupported; bound Actor writer required"));
    }
    // Stage from canonical bytes, never from the rejected caller's clone. Its
    // pending User, older waits or permission changes must not be checkpointed.
    let mut staged = durable.expect("stored state requires durable Session");
    fail_interrupted_runtime(&mut staged, &state);
    state.status = LoopStatus::RecoveryUnsupported;
    checkpoint_state(&mut staged, Some(persistence), state.clone()).await?;
    // Reflect only this generation's outcome, preserving caller-owned input
    // and unrelated runtime/wait state. Every adapter returns before saving it.
    session.metadata.insert(
        LOOP_STATE_METADATA_KEY.into(),
        staged.metadata[LOOP_STATE_METADATA_KEY].clone(),
    );
    fail_interrupted_runtime(session, &state);
    reject_recovery(session)
}

/// Runs before submission hooks or transcript mutation. A new activation cannot
/// mistake an ambiguous persisted admission for permission to repeat it.
pub(crate) async fn preflight(
    session: &mut Session,
    config: &AgentLoopConfig,
    prompt: &str,
) -> Result<(), AgentError> {
    reject_recovery(session)?;
    if let Some(control) = config.loop_control.as_ref() {
        if config.counted_loop.is_some()
            || config.ticket_worker_plan.is_some()
            || config.gold_config.as_ref().is_some_and(|gold| gold.enabled)
            || config.persistence.is_none()
        {
            return Err(invalid(
                "self control requires an exclusive durable non-Gold execution",
            ));
        }
        control.validate_current_owner(session).await?;
        if !config
            .run_budget
            .max_rounds
            .is_some_and(|cap| cap <= control.max_total_rounds)
        {
            return Err(invalid(
                "self control host round ceiling must already be enforced",
            ));
        }
    }
    if let Some(counted) = config.effective_counted_loop() {
        validate_bounds(counted.max_iterations, counted.max_total_rounds, prompt)?;
        validate_bounds(
            counted.max_iterations,
            effective_round_cap(counted, config),
            prompt,
        )?;
        // Combining the two objective/continuation contracts needs #897. Fail
        // before either gate/provider runs instead of silently changing Gold.
        if config.gold_config.as_ref().is_some_and(|gold| gold.enabled) {
            return Err(invalid(
                "enabled Gold and counted repetition cannot be combined",
            ));
        }
        if counted.stop.is_cancelled() {
            return Err(invalid("the supplied generation was already stopped"));
        }
        match &counted.stop_predicate {
            Some(StopPredicate::TaskListComplete)
                if config.storage.is_none() || config.persistence.is_none() =>
            {
                return Err(invalid(
                    "the Task list stop condition requires Session storage",
                ));
            }
            Some(StopPredicate::WorkspaceFileExists(path))
                if !workspace_file_stop::valid_relative_path(path) =>
            {
                return Err(invalid("invalid Workspace-relative file path"));
            }
            Some(StopPredicate::WorkspaceFileExists(_)) if config.persistence.is_none() => {
                return Err(invalid(
                    "the Workspace file condition requires Session storage",
                ));
            }
            Some(StopPredicate::TestCommand(None)) => {
                return Err(invalid(
                    "the test command must be nonempty, at most 4096 bytes and contain no NUL",
                ));
            }
            Some(StopPredicate::TestCommand(_)) if config.persistence.is_none() => {
                return Err(invalid(
                    "the test command condition requires Session storage",
                ));
            }
            _ => {}
        }
        if config.skip_initial_user_message
            && !session.messages.last().is_some_and(|message| {
                message.role == bamboo_agent_core::Role::User
                    && message.content == prompt
                    && !bamboo_domain::session::is_system_resume_message(message)
            })
        {
            return Err(invalid(
                "the initial prompt must be the current admitted User",
            ));
        }
    }
    Ok(())
}

fn effective_round_cap(counted: &CountedLoopConfig, config: &AgentLoopConfig) -> u32 {
    config
        .run_budget
        .max_rounds
        .map_or(counted.max_total_rounds, |cap| {
            cap.min(counted.max_total_rounds)
        })
}

pub(crate) async fn begin(
    session: &mut Session,
    config: &AgentLoopConfig,
    execution_id: &str,
    prompt: &str,
) -> Result<Option<String>, AgentError> {
    let Some(counted) = config.effective_counted_loop() else {
        return Ok(None);
    };
    validate_bounds(
        counted.max_iterations,
        effective_round_cap(counted, config),
        prompt,
    )?;
    let generation = uuid::Uuid::new_v4().to_string();
    let (schema_version, task_list_stop, workspace_file_stop, test_command_stop) =
        match &counted.stop_predicate {
            Some(StopPredicate::TaskListComplete) => (3, Some(TaskListStop::default()), None, None),
            Some(StopPredicate::WorkspaceFileExists(relative_path)) => (
                4,
                None,
                Some(WorkspaceFileStop {
                    relative_path: relative_path.clone(),
                    last_observation: None,
                }),
                None,
            ),
            Some(StopPredicate::TestCommand(Some(digest))) => (
                5,
                None,
                None,
                Some(TestCommandStop {
                    command_sha256: digest.clone(),
                    last_observation: None,
                }),
            ),
            Some(StopPredicate::TestCommand(None)) => return Err(invalid("invalid test command")),
            None => (1, None, None, None),
        };
    let state = LoopState {
        schema_version,
        generation: generation.clone(),
        revision: 1,
        objective_revision: 1,
        owner_execution_id: execution_id.into(),
        objective: prompt.into(),
        max_iterations: counted.max_iterations,
        max_total_rounds: effective_round_cap(counted, config),
        iterations_started: 0,
        iterations_completed: 0,
        rounds_started: 0,
        status: LoopStatus::Running,
        control: None,
        task_list_stop,
        workspace_file_stop,
        test_command_stop,
    };
    if let Err(error) = checkpoint(session, config, state).await {
        // The generation exists in memory before its first save returns. Keep
        // the original failure, but fence and terminate that exact generation
        // so the host's later error save cannot persist a phantom live loop.
        let failure = Err(error);
        if let Err(checkpoint_error) = finish(session, config, Some(&generation), &failure).await {
            tracing::warn!(%checkpoint_error, "counted-loop initial failure checkpoint failed");
        }
        return failure.map(|()| Some(generation));
    }
    Ok(Some(generation))
}

pub(crate) fn capture_test_shell_receipt(
    config: &AgentLoopConfig,
    session_id: &str,
    name: &str,
    input: &serde_json::Value,
    tools: &dyn bamboo_agent_core::tools::ToolExecutor,
    result: Option<&bamboo_agent_core::ToolResult>,
) -> Option<TestShellReceipt> {
    let counted = config.effective_counted_loop()?;
    let Some(StopPredicate::TestCommand(Some(digest))) = &counted.stop_predicate else {
        return None;
    };
    test_command_stop::capture(digest, session_id, name, input, tools, result)
}

pub(crate) fn record_test_shell_receipt(
    session: &Session,
    config: &AgentLoopConfig,
    receipt: TestShellReceipt,
) -> Result<(), AgentError> {
    let Some(tracker) = config
        .effective_counted_loop()
        .and_then(|counted| counted.owner.as_ref())
        .filter(|owner| owner.session_birth == session.created_at)
        .and_then(|owner| owner.test_command.as_ref())
    else {
        return Ok(());
    };
    if let Some(state) = read_loop_state(session)?.filter(|state| {
        state.test_command_stop.is_some()
            && state.status == LoopStatus::Running
            && state.iterations_started == state.iterations_completed + 1
    }) {
        let workspace = session
            .workspace_path_meta()
            .filter(|path| test_command_stop::workspace(path));
        tracker.record(state.iterations_started, workspace.as_deref(), receipt);
    }
    Ok(())
}

fn active_state(
    session: &Session,
    config: &AgentLoopConfig,
) -> Result<Option<LoopState>, AgentError> {
    if config.effective_counted_loop().is_none() {
        return Ok(None);
    }
    Ok(Some(
        read_loop_state(session)?.ok_or_else(|| invalid("missing live state"))?,
    ))
}

/// The single serial admission boundary. Stop precedes prompt injection; a
/// repeated User is never left queued when stop wins this boundary.
pub(crate) async fn before_round(
    session: &mut Session,
    config: &AgentLoopConfig,
    execution_id: &str,
) -> Result<bool, AgentError> {
    let Some(mut state) = active_state(session, config)? else {
        return Ok(true);
    };
    if state.owner_execution_id != execution_id {
        return Err(invalid("execution owner changed"));
    }
    if let Some(owner) = config
        .effective_counted_loop()
        .and_then(|counted| counted.owner.as_ref())
    {
        if owner.session_birth != session.created_at || !owner.run.is_current(&session.id).await {
            return Err(invalid("execution ownership is no longer current"));
        }
    }
    if !state.live() {
        return Ok(false);
    }
    if config
        .effective_counted_loop()
        .expect("counted config")
        .stop
        .is_cancelled()
    {
        state.status = LoopStatus::Stopped;
        checkpoint(session, config, state).await?;
        return Ok(false);
    }
    if state.rounds_started == state.max_total_rounds {
        state.status = LoopStatus::BudgetExhausted;
        session.metadata.insert(
            "runtime.completion_reason".into(),
            "counted_loop_round_limit".into(),
        );
        checkpoint(session, config, state).await?;
        return Ok(false);
    }
    let mut staged_repeat = None;
    if state.status == LoopStatus::Running && state.iterations_started == state.iterations_completed
    {
        if let Some(control) = state.control.as_mut() {
            if let Some(pending) = control.pending_objective.take() {
                state.objective = pending.objective;
                state.objective_revision = pending.objective_revision;
                control.objective_origin = pending.origin;
            }
            control.applied_revision = control.control_revision;
            control.iteration_objective_revision = state.objective_revision;
        }
        if state.iterations_started > 0 || state.control.is_some() {
            let mut message = Message::user(state.objective.clone());
            message.metadata = Some(serde_json::json!({
                "runtime_kind": "counted_loop_iteration",
                "loop_generation": state.generation,
                "objective_revision": state.objective_revision,
                "iteration": state.iterations_started + 1,
            }));
            let mut staged = session.clone();
            staged.add_message(message);
            staged_repeat = Some(staged);
        }
        state.iterations_started += 1;
    }
    state.rounds_started += 1;
    if let Some(mut staged) = staged_repeat {
        // Do not expose a queued User before its checkpoint succeeds. Retain
        // conservative counters on an indeterminate write, without publishing
        // uncommitted input into the live execution or its later error save.
        let admitted_state = stage_state(&mut staged, state)?;
        if let Err(error) =
            super::loop_control::scoped::persist_current_checkpoint(&mut staged, config).await
        {
            if bamboo_domain::scoped_loop_objective_origins(&staged)
                .is_ok_and(|origins| !origins.is_empty())
                || staged
                    .metadata
                    .contains_key(bamboo_domain::SCOPED_LOOP_UNCERTAIN_KEY)
            {
                // The remote checkpoint helper preserved a strict canonical
                // snapshot or a no-save fence. Do not reinstall the rejected
                // objective/counters through a later generic error save.
                *session = staged;
            } else {
                session
                    .metadata
                    .insert(LOOP_STATE_METADATA_KEY.into(), admitted_state);
            }
            return Err(error);
        }
        *session = staged;
    } else {
        checkpoint(session, config, state).await?;
    }
    Ok(true)
}

pub(crate) enum TerminalDecision {
    Continue,
    Stop,
    Finalize,
}

pub(crate) async fn exhaust_budget(
    session: &mut Session,
    config: &AgentLoopConfig,
) -> Result<(), AgentError> {
    let Some(mut state) = active_state(session, config)? else {
        if config.loop_control.is_some() {
            session
                .metadata
                .insert("runtime.completion_reason".into(), "budget_exceeded".into());
        }
        return Ok(());
    };
    state.status = LoopStatus::BudgetExhausted;
    session.metadata.insert(
        "runtime.completion_reason".into(),
        "counted_loop_budget_exhausted".into(),
    );
    checkpoint(session, config, state).await
}

pub(crate) async fn terminal(
    session: &mut Session,
    config: &AgentLoopConfig,
    cancel: &CancellationToken,
) -> Result<TerminalDecision, AgentError> {
    let Some(mut state) = active_state(session, config)? else {
        return Ok(TerminalDecision::Finalize);
    };
    if state.status == LoopStatus::Finalizing {
        return Ok(TerminalDecision::Finalize);
    }
    if state.status != LoopStatus::Running
        || state.iterations_started != state.iterations_completed + 1
    {
        return Err(invalid("terminal without one admitted iteration"));
    }
    if state
        .control
        .as_ref()
        .is_some_and(|control| control.iteration_objective_revision != state.objective_revision)
    {
        return Err(invalid("admitted objective revision changed"));
    }
    state.iterations_completed += 1;
    let counted = config
        .effective_counted_loop()
        .expect("active state requires counted config");
    let has_test_command = state.test_command_stop.is_some();
    let has_stop_predicate =
        state.task_list_stop.is_some() || state.workspace_file_stop.is_some() || has_test_command;
    let can_observe = state.task_list_stop.is_some()
        || has_test_command
        || (state.workspace_file_stop.is_some() && state.rounds_started < state.max_total_rounds);
    let predicate_failure = if can_observe
        && (state.iterations_completed < state.max_iterations || has_test_command)
        && !counted.stop.is_cancelled()
    {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(AgentError::Cancelled),
            _ = counted.stop.cancelled() => None,
            result = state.observe_stop_predicate(session, config) => result?,
        }
    } else {
        None
    };
    // The predicate and cancellation can resolve in the same poll.
    if has_stop_predicate && cancel.is_cancelled() {
        return Err(AgentError::Cancelled);
    }
    let decision = if counted.stop.is_cancelled() {
        state.status = LoopStatus::Stopped;
        Ok(TerminalDecision::Stop)
    } else if let Some(reason) = predicate_failure {
        state.status = LoopStatus::Failed;
        Err(AgentError::Tool(format!("counted loop: {reason}")))
    } else if state.iterations_completed == state.max_iterations
        && state
            .control
            .as_ref()
            .is_some_and(|c| c.pending_objective.is_some())
    {
        state.status = LoopStatus::BudgetExhausted;
        session.metadata.insert(
            "runtime.completion_reason".into(),
            "loop_objective_unapplied_budget".into(),
        );
        Ok(TerminalDecision::Stop)
    } else if state.reached_target() {
        state.status = LoopStatus::Finalizing;
        Ok(TerminalDecision::Finalize)
    } else {
        Ok(TerminalDecision::Continue)
    };
    let saved = checkpoint(session, config, state).await;
    if has_stop_predicate && cancel.is_cancelled() {
        return Err(AgentError::Cancelled);
    }
    saved?;
    decision
}

/// Covers setup hooks, provider/tool errors, cancellation, and suspension as
/// well as ordinary completion. No terminal state grants another admission.
pub(crate) async fn finish(
    session: &mut Session,
    config: &AgentLoopConfig,
    generation: Option<&str>,
    result: &Result<(), AgentError>,
) -> Result<(), AgentError> {
    let Some(generation) = generation else {
        return Ok(());
    };
    let Some(mut state) = read_loop_state(session)? else {
        return Err(invalid("missing terminal state"));
    };
    if state.generation != generation {
        return Err(invalid("generation changed during execution"));
    }
    // These are the original execution's final outcomes, not new admissions.
    // A bounded exit can have been checkpointed before fallible AfterRound or
    // finalization work; the Result still governs its unpublished outcome.
    state.status = match result {
        Err(error) if error.is_cancelled() => LoopStatus::Cancelled,
        Err(_) => match state.status {
            LoopStatus::Failed | LoopStatus::Cancelled | LoopStatus::RecoveryUnsupported => {
                state.status
            }
            _ => LoopStatus::Failed,
        },
        Ok(()) if !state.live() => state.status,
        Ok(())
            if session.metadata.contains_key("runtime.suspend_reason")
                || session.agent_runtime_state.as_ref().is_some_and(|runtime| {
                    matches!(runtime.status, bamboo_domain::AgentStatusState::Suspended)
                }) =>
        {
            LoopStatus::RecoveryUnsupported
        }
        Ok(()) => {
            if let Some(reason) = session.metadata.get("runtime.completion_reason") {
                match reason.as_str() {
                    "counted_loop_round_limit"
                    | "counted_loop_budget_exhausted"
                    | "budget_exceeded"
                    | "max_rounds_reached"
                    | "stop_hook_continuation_cap" => LoopStatus::BudgetExhausted,
                    // Question/wait diagnostics do not imply target completion.
                    _ => LoopStatus::RecoveryUnsupported,
                }
            } else if state.reached_target() {
                LoopStatus::Completed
            } else {
                LoopStatus::Failed
            }
        }
    };
    // Always persist the final Runtime mirror as well, even when a prior
    // boundary already wrote the same Stopped/Budget/deny LoopStatus. Complete
    // is published only after this full final snapshot succeeds.
    checkpoint(session, config, state).await
}
