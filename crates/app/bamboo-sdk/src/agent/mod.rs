//! Ergonomic top-level Agent SDK.
//!
//! A concise facade over the engine runtime: the caller supplies their own
//! instruction (a system-prompt fragment), a model, and an optional tool
//! policy; the engine assembles the complete system prompt around it at run
//! time. Library consumers can write:
//!
//! ```rust,no_run
//! # use std::path::PathBuf;
//! use bamboo_sdk::agent::{Agent, Session};
//! # async fn example(data_dir: PathBuf) -> Result<(), bamboo_sdk::agent::SdkError> {
//!
//! let agent = Agent::builder()
//!     .model("claude-sonnet-4-6")
//!     .instruction("You help users research topics thoroughly.")
//!     .with_defaults_for_data_dir(data_dir).await?
//!     .build()?;
//!
//! let mut session = Session::new("s1", "claude-sonnet-4-6");
//! agent.run(&mut session, "investigate X").await?;
//! # Ok(())
//! # }
//! ```
//!
//! ## Surface
//!
//! - [`Agent`] — stable entry point wrapping the engine runtime. `run` /
//!   `run_stream` execute the agent loop with the configured instruction +
//!   tool policy + model applied to the session.
//! - [`AgentBuilder`] — concise builder (`.model()`, `.instruction()`,
//!   `.tools()`) that assembles default deps via
//!   [`AgentBuilder::with_defaults_for_data_dir`].
//! - [`ExecuteRequestBuilder`] — ergonomic builder over the multi-field
//!   [`bamboo_engine::ExecuteRequest`].
//! - [`ToolSpec`] + [`builtin_tool_names`] — tool
//!   descriptors derived from the canonical `BUILTIN_TOOL_NAMES`.
//!
//! ## Anti-fork invariant
//!
//! The SDK never reimplements the agent loop. `run` / `run_stream` funnel into
//! `bamboo_engine::Agent::execute` (the single canonical execution path).

mod approval_replay;
mod builder;
mod error;
mod execute_request;
mod sdk_provider_guard;
mod skill_runtime;
mod tools;

#[cfg(test)]
mod approval_replay_tests;
#[cfg(test)]
mod counted_task_list_stop_tests;
#[cfg(all(test, unix))]
mod counted_test_command_stop_tests;
#[cfg(test)]
mod counted_workspace_file_stop_tests;

use std::sync::Arc;

use async_trait::async_trait;
pub use builder::AgentBuilder;
pub use execute_request::{
    inspect_loop, CountedLoopConfig, ExecuteRequestBuilder, LoopControlConfig, LoopControlReceipt,
    LoopStatusSnapshot, TaskListStop, TaskListStopObservation, TaskListStopOutcome,
    TestCommandStop, TestCommandStopObservation, TestCommandStopOutcome, UpstreamRetry,
    WorkspaceFileStop, WorkspaceFileStopObservation, WorkspaceFileStopOutcome,
};
use tokio::sync::mpsc;

use approval_replay::ReplayDisposition;
use bamboo_engine::session_app::errors::{SessionLoadError, SessionSaveError};
use bamboo_engine::session_app::repository::SessionAccess;
use bamboo_engine::session_app::respond::{
    submit_pending_response, PERMISSION_REEXECUTE_METADATA_KEY,
};
use bamboo_engine::session_app::types::RespondInput;

// Re-exported so callers can name the token returned by the `*_cancellable` /
// `*_with_cancel` run helpers without depending on `tokio-util` directly.
pub use tokio_util::sync::CancellationToken;
pub use tools::{
    builtin_tool_names, builtin_tool_specs, BuiltinTool, ToolSpec, CANONICAL_TOOL_NAMES,
};

pub use error::SdkError;

// Convenience re-exports of commonly used types (single source of truth — these
// supersede the old duplicate re-export chain, resolving TD-2).
pub use bamboo_agent_core::{
    AgentError, AgentEvent, AgentHook, Message, MessageContent, PendingQuestion, Role, Session,
    TokenBudgetUsage, TokenUsage,
};
pub use bamboo_domain::{
    AgentHookPoint, HookPayload, HookResult, HookToolOutcome, SessionActivationDisposition,
    SessionActivationError, SessionActivationPolicy, SessionActivationPort, SessionChildOutcome,
    SessionInboxBacklog, SessionInboxClaim, SessionInboxError, SessionInboxLimits,
    SessionInboxPort, SessionInboxReceipt, SessionMessageBody, SessionMessageContent,
    SessionMessageEnvelope, SessionMessageId, SessionMessageKind, SessionMessageSource,
    SessionProviderMessage, SessionRuntimeInstruction, TaskItem, TaskItemStatus, TaskList,
};
pub use bamboo_domain::{
    SessionAuthorityConflict, SessionAuthorityIdentity, SupervisorBootstrapReceipt,
    SupervisorLinkObservation, SupervisorManagedLink, SupervisorManagementMutation,
    SupervisorManagementReceipt, SupervisorManagementRequest, SupervisorManagementState,
    SupervisorReference, SupervisorScopeObservation, DEFAULT_SUPERVISOR_SESSION_ID,
    MAX_SUPERVISOR_LINKS, MAX_SUPERVISOR_PROJECTS, MAX_SUPERVISOR_SESSION_ID_BYTES,
    SUPERVISOR_MANAGEMENT_SCHEMA_VERSION,
};
pub use bamboo_engine::session_app::respond::PlanModeTransition;
pub use bamboo_engine::session_app::supervisor::SupervisorSessionService;
pub use bamboo_engine::{
    Agent as RuntimeAgent, AgentBuilder as RuntimeAgentBuilder, ExecuteRequest, HookRunner,
    LifecycleHookEvent, LifecycleHookTestOutput, LifecycleScriptRunner, ScriptHook,
    SessionActivationLaunch, SessionActivationReserveOutcome, SessionActivationRouter,
    SessionActivationSpawner, SessionMessagingMetrics, SessionMessagingMetricsSnapshot,
    SessionMessenger, SessionMessengerAdmission, SessionMessengerError, SessionMessengerReceipt,
    SessionRunRegistration, SessionRunRegistrationError, ShellCommandHook, ShellHookEvent,
};
pub use bamboo_llm::LLMProvider;
pub use bamboo_mcp::manager::McpServerManager;
pub use bamboo_mcp::{McpServerConfig, StdioConfig, TransportConfig};
pub use bamboo_storage::{FileSessionInbox, SessionIndexEntry};
pub use bamboo_tools::permission::{PermissionChecker, PermissionMode, PermissionType};
pub use bamboo_tools::{BuiltinToolExecutor, BuiltinToolExecutorBuilder, ToolOutputManager};

/// Default event-channel buffer used by [`Agent::run`].
const EVENT_CHANNEL_CAPACITY: usize = 256;

/// A new SDK User turn with explicit, host-validated Skill selections.
///
/// The SDK constructs the User identity. Selections are request data; they do
/// not grant caller, Source or filesystem permissions. An empty selection is
/// ordinary input and still permits eligible implicit catalog reads.
#[derive(Debug)]
pub struct SdkSkillInput {
    pub content: String,
    pub parts: Vec<bamboo_domain::MessagePart>,
    pub selections: Vec<bamboo_skills::WorkflowSelection>,
}

impl SdkSkillInput {
    pub fn new(
        content: impl Into<String>,
        selections: Vec<bamboo_skills::WorkflowSelection>,
    ) -> Self {
        Self {
            content: content.into(),
            parts: Vec::new(),
            selections,
        }
    }
}

/// Stable, ergonomic entry point for agent execution.
///
/// Wraps a [`bamboo_engine::Agent`] (which owns the shared runtime) plus the
/// instruction / tool policy / model configured at build time. Clone is cheap.
#[derive(Clone)]
pub struct Agent {
    inner: bamboo_engine::Agent,
    sdk_skills: Option<Arc<skill_runtime::DefaultSdkSkills>>,
    /// Instruction (system-prompt fragment) injected into the session at `run`
    /// time; the engine assembles the full prompt around it.
    system_prompt: Option<String>,
    /// Model override applied to the session at `run` time.
    model: Option<String>,
    /// Effective configured model used only when creating a new session. This
    /// must not alter an existing caller-supplied session during execution.
    session_model: Option<String>,
    /// Account identity of the assembled client, independent of live defaults.
    provider_scope: Option<String>,
    /// Whether the bound client originated from an explicit provider instance.
    provider_scope_is_instance: Option<bool>,
    /// Opaque factory-input witness only for an SDK-created native client.
    native_provider_binding: Option<Arc<bamboo_llm::provider_registry::SdkProviderBinding>>,
    caller_provider_binding: Option<sdk_provider_guard::SdkBinding>,
    /// Live metadata used to resolve aliases against the assembled client identity.
    routing_config: Option<Arc<tokio::sync::RwLock<bamboo_llm::Config>>>,
    /// Default first-class Project membership for newly-created/unassigned sessions.
    project_id: Option<bamboo_domain::ProjectId>,
    /// Concrete session-index handle, present only when assembled via
    /// [`AgentBuilder::with_defaults_for_data_dir`]. Backs
    /// [`list_sessions`](Self::list_sessions) — the type-erased
    /// `Arc<dyn Storage>` the engine builder takes can't list.
    session_store: Option<Arc<bamboo_storage::SessionStoreV2>>,
    /// Permission checker configured via
    /// [`AgentBuilder::permission_checker`], if any. Used by
    /// [`answer`](Self::answer) to apply permission grants implied by an
    /// approved permission prompt, mirroring what the HTTP `/respond` handler
    /// does for `state.permission_checker`.
    permission_checker: Option<Arc<dyn bamboo_tools::permission::PermissionChecker>>,
    /// Configured process posture retained independently from the checker.
    /// In particular, the SDK's explicit legacy Bypass policy deliberately has
    /// no checker, while approval replay still needs to derive exact flags.
    permission_mode: PermissionMode,
}

impl Agent {
    fn construct_user_input(
        input: impl Into<String>,
    ) -> (
        Message,
        Option<bamboo_engine::config::UntrustedExecutionInputs>,
    ) {
        let message = Message::user(input.into());
        // Observe this exact constructor; never decode text/config/history.
        let inputs = bamboo_engine::config::UntrustedInputObservation::new(&message.id, None)
            .and_then(|input| bamboo_engine::config::UntrustedExecutionInputs::new(vec![input]));
        (message, inputs)
    }

    fn append_constructed_user_input(
        session: &mut Session,
        (message, inputs): (
            Message,
            Option<bamboo_engine::config::UntrustedExecutionInputs>,
        ),
    ) -> Option<bamboo_engine::config::UntrustedExecutionInputs> {
        session.add_message(message);
        inputs
    }

    fn append_user_input(
        session: &mut Session,
        input: impl Into<String>,
    ) -> Option<bamboo_engine::config::UntrustedExecutionInputs> {
        // The four wrappers retain consecutive synchronous construct -> append.
        Self::append_constructed_user_input(session, Self::construct_user_input(input))
    }

    fn append_local_user_input(
        &self,
        session: &mut Session,
        input: impl Into<String>,
    ) -> Option<bamboo_engine::config::UntrustedExecutionInputs> {
        if session.check_execution_compatibility().is_err() {
            // The async execution path returns the exact diagnostic; no User
            // message or optional Skill receipt may precede that refusal.
            return None;
        }
        if self.sdk_skills.is_none() {
            return Self::append_user_input(session, input);
        }
        let (message, _) = Self::construct_user_input(input);
        let fallback = message.clone();
        match self
            .inner
            .append_sdk_user_input(session, message, None, None)
        {
            Ok(inputs) => Some(inputs),
            Err(_) => {
                // Optional SDK observation cannot change the old append/error
                // contract. An unavailable receipt gives no Skill authority.
                if !session.messages.iter().any(|user| user.id == fallback.id) {
                    session.add_message(fallback);
                }
                None
            }
        }
    }

    /// Prepare and run a new typed Skill input through the actual SDK host.
    ///
    /// Requires the complete built-in defaults surface. Hook or preparation
    /// failure returns before append. String entrypoints retain their original
    /// synchronous append and error order.
    pub async fn run_with_skills(
        &self,
        session: &mut Session,
        input: SdkSkillInput,
    ) -> Result<(), SdkError> {
        self.run_with_skills_and_cancel(session, input, CancellationToken::new())
            .await
    }

    /// Like `run_with_skills`, with cancellation covering preparation and run.
    pub async fn run_with_skills_and_cancel(
        &self,
        session: &mut Session,
        input: SdkSkillInput,
        cancel_token: CancellationToken,
    ) -> Result<(), SdkError> {
        session
            .check_execution_compatibility()
            .map_err(|error| AgentError::Tool(error.to_string()))?;
        self.sdk_bound_session_target(session)?;
        let skills = self.sdk_skills.as_ref().ok_or_else(|| {
            SdkError::Unsupported(
                "typed Skills require the complete defaults-backed built-in SDK host".into(),
            )
        })?;
        let preappend_snapshot = session.clone();
        let (guard, inputs, lease) = skills
            .prepare_typed_run(self, session, input, cancel_token.clone())
            .await?;
        let (event_tx, mut event_rx) = mpsc::channel(EVENT_CHANNEL_CAPACITY);
        let drain = tokio::spawn(async move { while event_rx.recv().await.is_some() {} });
        let result = self
            .execute_internal_prepared(
                session,
                event_tx,
                cancel_token,
                Some(inputs),
                Some(guard),
                Some(lease),
                Some(preappend_snapshot),
            )
            .await;
        drain.abort();
        result.map_err(SdkError::from)
    }

    /// Return a new ergonomic builder.
    pub fn builder() -> AgentBuilder {
        AgentBuilder::new()
    }

    /// Wrap an existing engine [`Agent`](bamboo_engine::Agent) with no extra
    /// role configuration.
    pub fn from_runtime(inner: bamboo_engine::Agent) -> Self {
        Self {
            inner,
            sdk_skills: None,
            system_prompt: None,
            model: None,
            session_model: None,
            provider_scope: None,
            provider_scope_is_instance: None,
            native_provider_binding: None,
            caller_provider_binding: None,
            routing_config: None,
            project_id: None,
            session_store: None,
            permission_checker: None,
            permission_mode: PermissionMode::Default,
        }
    }

    /// Wrap an engine [`Agent`](bamboo_engine::Agent) plus the instruction /
    /// model configuration assembled by [`AgentBuilder`].
    pub(crate) fn from_runtime_with_config(
        inner: bamboo_engine::Agent,
        system_prompt: Option<String>,
        model: Option<String>,
        session_model: Option<String>,
        project_id: Option<bamboo_domain::ProjectId>,
        session_store: Option<Arc<bamboo_storage::SessionStoreV2>>,
        permission_checker: Option<Arc<dyn bamboo_tools::permission::PermissionChecker>>,
        permission_mode: PermissionMode,
    ) -> Self {
        Self {
            inner,
            sdk_skills: None,
            system_prompt,
            model,
            session_model,
            provider_scope: None,
            provider_scope_is_instance: None,
            native_provider_binding: None,
            caller_provider_binding: None,
            routing_config: None,
            project_id,
            session_store,
            permission_checker,
            permission_mode,
        }
    }

    /// Run the agent loop on `session` with the given input, draining events
    /// internally until completion.
    ///
    /// The configured instruction + model are applied to the session before
    /// execution; the tool set was fixed on the agent's executor at build time.
    ///
    /// NOTE: this variant **discards every [`AgentEvent`]** (tool calls, tokens,
    /// intermediate errors) — you only get the final `Result`. To observe the
    /// run, use [`run_stream`](Self::run_stream) instead. To cancel a blocking
    /// run from another task, use [`run_with_cancel`](Self::run_with_cancel).
    pub async fn run(
        &self,
        session: &mut Session,
        input: impl Into<String>,
    ) -> Result<(), AgentError> {
        self.run_with_cancel(session, input, CancellationToken::new())
            .await
    }

    async fn check_retained_execution_compatibility(
        &self,
        session: &Session,
    ) -> Result<(), AgentError> {
        session
            .check_execution_compatibility()
            .map_err(|error| AgentError::Tool(error.to_string()))?;
        self.sdk_bound_session_target(session)?;
        let durable = self
            .inner
            .persistence()
            .load_runtime_admission_snapshot(&session.id)
            .await
            .map_err(|error| {
                AgentError::Tool(format!(
                    "cannot inspect retained Session compatibility: {error}"
                ))
            })?;
        if let Some(durable) = durable {
            durable
                .check_execution_compatibility()
                .map_err(|error| AgentError::Tool(error.to_string()))?;
            session
                .check_conversation_generation(&durable)
                .map_err(|error| {
                    AgentError::Tool(format!("session_conversation_changed: {error}"))
                })?;
        } else {
            session.validate_conversation_state().map_err(|error| {
                AgentError::Tool(format!("session_conversation_changed: {error}"))
            })?;
            if session.conversation_reset.is_some() {
                return Err(AgentError::Tool(
                    "session_conversation_changed: canonical conversation unavailable; reload required".into(),
                ));
            }
        }
        Ok(())
    }

    /// Like [`run`](Self::run) but driven by a caller-owned
    /// [`CancellationToken`]: cancelling the token from another task stops the
    /// loop at the next check point. Events are still discarded (see `run`).
    pub async fn run_with_cancel(
        &self,
        session: &mut Session,
        input: impl Into<String>,
        cancel_token: CancellationToken,
    ) -> Result<(), AgentError> {
        self.check_retained_execution_compatibility(session).await?;
        let preappend_snapshot = session.clone();
        let inputs = self.append_local_user_input(session, input);
        self.run_session_with_cancel_and_inputs(
            session,
            cancel_token,
            inputs,
            Some(preappend_snapshot),
        )
        .await
    }

    /// Run the agent loop on `session` exactly as it stands — i.e. on a
    /// caller-provided message list — without appending a new turn. The last
    /// `User` message already in the session drives execution.
    ///
    /// This is how you pass a full conversation / message list: build the
    /// session from your messages, then run it.
    ///
    /// ```rust,no_run
    /// # use bamboo_sdk::agent::{Agent, Message, Session};
    /// # async fn example(agent: &Agent) -> Result<(), bamboo_sdk::agent::AgentError> {
    /// let mut session = Session::new("s1", "claude-sonnet-4-6");
    /// session.add_message(Message::user("hi"));
    /// session.add_message(Message::assistant("hello!", None));
    /// session.add_message(Message::user("now summarize our chat"));
    /// agent.run_session(&mut session).await?; // no extra input appended
    /// # Ok(())
    /// # }
    /// ```
    pub async fn run_session(&self, session: &mut Session) -> Result<(), AgentError> {
        self.run_session_with_cancel(session, CancellationToken::new())
            .await
    }

    /// Like [`run_session`](Self::run_session) but driven by a caller-owned
    /// [`CancellationToken`], so a blocking run can be cancelled from another
    /// task. Events are still discarded (see [`run`](Self::run)).
    pub async fn run_session_with_cancel(
        &self,
        session: &mut Session,
        cancel_token: CancellationToken,
    ) -> Result<(), AgentError> {
        self.run_session_with_cancel_and_inputs(session, cancel_token, None, None)
            .await
    }

    async fn run_session_with_cancel_and_inputs(
        &self,
        session: &mut Session,
        cancel_token: CancellationToken,
        inputs: Option<bamboo_engine::config::UntrustedExecutionInputs>,
        preappend_snapshot: Option<Session>,
    ) -> Result<(), AgentError> {
        let (event_tx, mut event_rx) = mpsc::channel::<AgentEvent>(EVENT_CHANNEL_CAPACITY);

        // Drain events so the bounded channel never blocks the loop.
        let drain = tokio::spawn(async move { while event_rx.recv().await.is_some() {} });

        let result = self
            .execute_internal_prepared(
                session,
                event_tx,
                cancel_token,
                inputs,
                None,
                None,
                preappend_snapshot,
            )
            .await;

        // Stop draining once execution returns. Detached engine tasks (e.g.
        // background evaluations) may still hold a cloned sender, so awaiting
        // natural channel closure could hang; abort instead.
        drain.abort();
        result
    }

    /// Append `input` as a new user turn, then stream the run's
    /// [`AgentEvent`]s. The execution runs on a background task; the caller
    /// drives it by reading from the returned receiver until it closes.
    pub fn run_stream(
        &self,
        mut session: Session,
        input: impl Into<String>,
    ) -> mpsc::Receiver<AgentEvent> {
        let inputs = self.append_local_user_input(&mut session, input);
        self.run_stream_session_with_cancel_and_inputs(session, CancellationToken::new(), inputs)
    }

    /// Like [`run_stream`](Self::run_stream), but also returns a
    /// [`CancellationToken`] for the run: call `token.cancel()` to stop the loop
    /// at the next check point. Dropping the receiver does NOT cancel the run, so
    /// this is the way to interrupt a streaming agent.
    pub fn run_stream_cancellable(
        &self,
        mut session: Session,
        input: impl Into<String>,
    ) -> (mpsc::Receiver<AgentEvent>, CancellationToken) {
        let inputs = self.append_local_user_input(&mut session, input);
        let cancel_token = CancellationToken::new();
        let rx =
            self.run_stream_session_with_cancel_and_inputs(session, cancel_token.clone(), inputs);
        (rx, cancel_token)
    }

    /// Stream the run's [`AgentEvent`]s for a caller-provided message list,
    /// without appending a new turn (the last `User` message drives execution).
    pub fn run_stream_session(&self, session: Session) -> mpsc::Receiver<AgentEvent> {
        self.run_stream_session_with_cancel(session, CancellationToken::new())
    }

    /// Like [`run_stream_session`](Self::run_stream_session) but also returns the
    /// run's [`CancellationToken`] so the caller can interrupt it.
    pub fn run_stream_session_cancellable(
        &self,
        session: Session,
    ) -> (mpsc::Receiver<AgentEvent>, CancellationToken) {
        let cancel_token = CancellationToken::new();
        let rx = self.run_stream_session_with_cancel(session, cancel_token.clone());
        (rx, cancel_token)
    }

    /// Stream a caller-provided message list under a caller-owned
    /// [`CancellationToken`]. The shared entry point the other `run_stream*`
    /// helpers funnel into.
    pub fn run_stream_session_with_cancel(
        &self,
        session: Session,
        cancel_token: CancellationToken,
    ) -> mpsc::Receiver<AgentEvent> {
        self.run_stream_session_with_cancel_and_inputs(session, cancel_token, None)
    }

    fn run_stream_session_with_cancel_and_inputs(
        &self,
        mut session: Session,
        cancel_token: CancellationToken,
        inputs: Option<bamboo_engine::config::UntrustedExecutionInputs>,
    ) -> mpsc::Receiver<AgentEvent> {
        let (event_tx, event_rx) = mpsc::channel::<AgentEvent>(EVENT_CHANNEL_CAPACITY);
        let agent = self.clone();

        tokio::spawn(async move {
            // Keep one sender alive through the direct-execution terminal
            // handshake. The engine consumes/drops the request sender when the
            // provider loop returns, but the public stream must not close before
            // finalization has handed any terminal-window inbox generation to
            // its successor.
            let execution_tx = event_tx.clone();
            if let Err(error) = agent
                .execute_internal(&mut session, execution_tx, cancel_token, inputs)
                .await
            {
                if matches!(&error, AgentError::Tool(message)
                    if message.starts_with("session_execution_incompatible:")
                        || message.starts_with("session_conversation_changed:")
                        || message.starts_with("sdk_provider_binding:"))
                {
                    let _ = event_tx
                        .send(AgentEvent::Error {
                            message: error.to_string(),
                        })
                        .await;
                }
                tracing::warn!("Agent::run_stream execution failed: {error}");
            }
        });

        event_rx
    }

    fn sdk_binding_error(message: impl Into<String>) -> AgentError {
        AgentError::Tool(format!("sdk_provider_binding: {}", message.into()))
    }

    /// One request must resolve aliases and admission from one config snapshot.
    fn sdk_routing_snapshot(&self) -> Result<Option<bamboo_llm::Config>, AgentError> {
        self.routing_config
            .as_ref()
            .map(|shared| {
                shared.try_read().map(|config| config.clone()).map_err(|_| {
                    Self::sdk_binding_error(
                        "provider configuration is busy; retry after the update",
                    )
                })
            })
            .transpose()
    }

    fn sdk_default_binding(&self) -> Option<sdk_provider_guard::SdkBinding> {
        self.native_provider_binding
            .as_ref()
            .map(|binding| sdk_provider_guard::SdkBinding::Native(binding.clone()))
            .or_else(|| self.caller_provider_binding.clone())
    }

    fn sdk_validate_default_binding(
        &self,
        config: Option<&bamboo_llm::Config>,
        model: Option<&str>,
    ) -> Result<(), AgentError> {
        let Some(binding) = self.sdk_default_binding() else {
            return Ok(());
        };
        let config = config
            .ok_or_else(|| Self::sdk_binding_error("provider configuration is unavailable"))?;
        let scope = self
            .provider_scope
            .as_deref()
            .ok_or_else(|| Self::sdk_binding_error("provider scope is unavailable"))?;
        sdk_provider_guard::validate_binding(&binding, config, scope, model)
            .map_err(|error| Self::sdk_binding_error(error.to_string()))
    }

    fn sdk_guarded_inner(&self, inner: &bamboo_engine::Agent) -> bamboo_engine::Agent {
        match (
            self.sdk_default_binding(),
            &self.routing_config,
            &self.provider_scope,
        ) {
            (Some(binding), Some(config), Some(provider)) => {
                let config = config.clone();
                let provider = provider.clone();
                inner.with_default_provider_adapter(move |delegate| {
                    Arc::new(sdk_provider_guard::BoundSdkProvider {
                        delegate,
                        config,
                        binding,
                        provider,
                        single_use: false,
                        refused: std::sync::atomic::AtomicBool::new(false),
                    })
                })
            }
            _ => inner.clone(),
        }
    }

    /// Resolve a named account without manufacturing a client for it. Exact
    /// instance IDs win; built-in type aliases follow the Host resolution order.
    fn sdk_canonical_provider(
        &self,
        requested: &str,
        config: Option<&bamboo_llm::Config>,
    ) -> Result<String, AgentError> {
        let requested = requested.trim();
        if requested.is_empty() {
            return Err(Self::sdk_binding_error("provider name is empty"));
        }
        if let Some(instance) = config.and_then(|value| value.provider_instances.get(requested)) {
            if !instance.enabled {
                return Err(Self::sdk_binding_error(format!(
                    "provider instance '{requested}' is disabled"
                )));
            }
            return Ok(requested.to_string());
        }
        if config.is_some_and(|config| config.is_retired_provider_alias(requested)) {
            return Err(Self::sdk_binding_error(format!(
                "provider instance '{requested}' was retired"
            )));
        }
        if self.provider_scope.as_deref() == Some(requested) {
            return Ok(requested.to_string());
        }
        let config = config.ok_or_else(|| {
            Self::sdk_binding_error("provider alias cannot be verified for this client")
        })?;
        if !bamboo_llm::is_configured_provider_type(requested) {
            return Err(Self::sdk_binding_error(format!(
                "unknown provider instance or type '{requested}'"
            )));
        }
        if let Some(id) = config.default_provider_instance.as_deref() {
            if let Some(instance) = config.provider_instances.get(id) {
                if instance.provider_type == requested {
                    if !instance.enabled {
                        return Err(Self::sdk_binding_error(format!(
                            "default provider instance '{id}' is disabled"
                        )));
                    }
                    return Ok(id.to_string());
                }
            }
        }
        let mut matching = config
            .provider_instances
            .iter()
            .filter(|(_, instance)| instance.enabled && instance.provider_type == requested)
            .map(|(id, _)| id.as_str())
            .collect::<Vec<_>>();
        matching.sort_unstable();
        matching.first().map(|id| (*id).to_string()).ok_or_else(|| {
            Self::sdk_binding_error(format!(
                "no enabled provider instance is available for type '{requested}'"
            ))
        })
    }

    /// A caller-provided client is authoritative for its declared name.
    /// Normalize known aliases; preserve unknown custom names.
    fn sdk_override_provider_name(
        &self,
        requested: &str,
        config: Option<&bamboo_llm::Config>,
    ) -> Result<String, AgentError> {
        let requested = requested.trim();
        if requested.is_empty() {
            return Err(Self::sdk_binding_error("provider name is empty"));
        }
        let configured = config.is_some_and(|config| {
            config.provider_instances.contains_key(requested)
                || (bamboo_llm::is_configured_provider_type(requested)
                    && config
                        .provider_instances
                        .values()
                        .any(|instance| instance.provider_type == requested))
        });
        if configured {
            self.sdk_canonical_provider(requested, config)
        } else {
            Ok(requested.to_string())
        }
    }

    fn sdk_admit_model(
        &self,
        config: Option<&bamboo_llm::Config>,
        provider: &str,
        model: &str,
    ) -> Result<(), AgentError> {
        let Some(config) = config else {
            return Ok(());
        };
        let admitted = bamboo_config::explicit_runtime_models_for_provider_key(config, provider)
            .map_err(Self::sdk_binding_error)?;
        if admitted.is_some_and(|models| !models.iter().any(|allowed| allowed == model)) {
            return Err(Self::sdk_binding_error(format!(
                "model '{model}' is not admitted for provider '{provider}'"
            )));
        }
        Ok(())
    }

    fn sdk_session_target(
        &self,
        session: &Session,
    ) -> Result<Option<bamboo_domain::ProviderModelRef>, AgentError> {
        if session.model_ref.as_ref().is_some_and(|target| {
            target.provider.trim().is_empty()
                || target.model.trim().is_empty()
                || target.model.trim() == "unknown"
        }) {
            return Err(Self::sdk_binding_error(
                "the saved Session model reference is invalid",
            ));
        }
        Ok(bamboo_engine::session_app::provider_model::session_effective_model_ref(session))
    }

    fn sdk_require_bound_provider(
        &self,
        target: &bamboo_domain::ProviderModelRef,
        config: Option<&bamboo_llm::Config>,
    ) -> Result<(), AgentError> {
        let scope = self.provider_scope.as_deref().ok_or_else(|| {
            Self::sdk_binding_error(
                "the wrapped runtime has no verifiable provider binding; use an explicit client and provider name",
            )
        })?;
        let selected = self.sdk_canonical_provider(&target.provider, config)?;
        if selected != scope {
            return Err(Self::sdk_binding_error(format!(
                "Session targets provider '{selected}', but the SDK client is bound to '{scope}'; supply a matching client"
            )));
        }
        Ok(())
    }

    fn sdk_bound_session_target_with_config(
        &self,
        session: &Session,
        config: Option<&bamboo_llm::Config>,
    ) -> Result<Option<bamboo_domain::ProviderModelRef>, AgentError> {
        let target = self.sdk_session_target(session)?;
        self.sdk_validate_default_binding(config, None)?;
        if let Some(target) = target.as_ref() {
            self.sdk_require_bound_provider(target, config)?;
        }
        if let Some(scope) = self.provider_scope.as_deref() {
            let model = self
                .model
                .as_deref()
                .or_else(|| target.as_ref().map(|target| target.model.as_str()))
                .or_else(|| (!session.model.trim().is_empty()).then_some(session.model.as_str()));
            if let Some(model) = model {
                self.sdk_admit_model(config, scope, model)?;
            }
        }
        Ok(target)
    }

    fn sdk_bound_session_target(
        &self,
        session: &Session,
    ) -> Result<Option<bamboo_domain::ProviderModelRef>, AgentError> {
        let snapshot = self.sdk_routing_snapshot()?;
        self.sdk_bound_session_target_with_config(session, snapshot.as_ref())
    }

    fn prepare_sdk_direct_request(
        &self,
        session: &Session,
        request: &mut ExecuteRequest,
    ) -> Result<(), AgentError> {
        let snapshot = self.sdk_routing_snapshot()?;
        let config = snapshot.as_ref();
        let explicit_model = request.model_roster.model.is_some();
        let explicit_provider = request.model_roster.provider_name.is_some();
        let session_target = if !explicit_model || !explicit_provider {
            self.sdk_session_target(session)?
        } else {
            None
        };
        if let Some(target) = session_target.as_ref() {
            if !explicit_model {
                if let Some(requested) = request.model_roster.provider_name.as_deref() {
                    if requested.trim() != target.provider.trim()
                        && self.sdk_canonical_provider(requested, config)?
                            != self.sdk_canonical_provider(&target.provider, config)?
                    {
                        return Err(Self::sdk_binding_error(
                            "the requested provider does not match the saved Session model",
                        ));
                    }
                } else {
                    request.model_roster.provider_name = Some(target.provider.clone());
                }
                request.model_roster.model = Some(target.model.clone());
            } else if !explicit_provider && self.provider_scope.is_some() {
                self.sdk_require_bound_provider(target, config)?;
            }
        } else if !explicit_model && !session.model.trim().is_empty() {
            request.model_roster.model = Some(session.model.clone());
        }
        if request.provider_override.is_none() {
            self.sdk_validate_default_binding(config, request.model_roster.model.as_deref())?;
        }
        if request.provider_override.is_some() {
            if !explicit_provider
                || request
                    .model_roster
                    .provider_name
                    .as_deref()
                    .is_none_or(|name| name.trim().is_empty())
            {
                return Err(Self::sdk_binding_error(
                    "a per-request client override requires its explicitly declared provider name",
                ));
            }
            let selected = self.sdk_override_provider_name(
                request
                    .model_roster
                    .provider_name
                    .as_deref()
                    .expect("checked above"),
                config,
            )?;
            request.model_roster.provider_name = Some(selected);
        } else if let Some(scope) = self.provider_scope.as_deref() {
            let selected = self.sdk_canonical_provider(
                request
                    .model_roster
                    .provider_name
                    .as_deref()
                    .unwrap_or(scope),
                config,
            )?;
            if selected != scope {
                return Err(Self::sdk_binding_error(format!(
                    "request targets provider '{selected}', but the SDK client is bound to '{scope}'; supply a matching client"
                )));
            }
            request.model_roster.provider_name = Some(scope.to_string());
        } else if request.model_roster.provider_name.is_some() {
            return Err(Self::sdk_binding_error(
                "the wrapped runtime has no verifiable provider binding; use an explicit client and provider name",
            ));
        }
        if let (Some(provider), Some(model)) = (
            request.model_roster.provider_name.as_deref(),
            request.model_roster.model.as_deref(),
        ) {
            self.sdk_admit_model(config, provider, model)?;
        }
        if let (Some(snapshot), Some(shared), Some(provider)) = (
            config,
            self.routing_config.as_ref(),
            request.model_roster.provider_name.as_ref(),
        ) {
            if let Some(delegate) = request.provider_override.take() {
                request.provider_override = Some(Arc::new(sdk_provider_guard::BoundSdkProvider {
                    binding: sdk_provider_guard::caller_binding(
                        snapshot,
                        provider,
                        self.provider_scope.as_deref(),
                    ),
                    provider: provider.clone(),
                    config: shared.clone(),
                    delegate,
                    single_use: false,
                    refused: std::sync::atomic::AtomicBool::new(false),
                }));
            }
        }
        Ok(())
    }

    /// Escape hatch for full per-request control: run a fully-specified
    /// [`ExecuteRequest`] (split fast/background/summarization models, provider
    /// handle, skill selection, custom event channel, cancellation token, …) on
    /// `session` via the single canonical engine execution path — the same path
    /// [`run`](Self::run) / [`run_stream`](Self::run_stream) funnel into.
    ///
    /// Unlike `run`/`run_stream`, this does NOT apply the builder's configured
    /// instruction or model: the caller owns the request entirely. Build it with
    /// [`ExecuteRequestBuilder`]. A request-level provider override must also
    /// declare its provider name so auxiliary targets cannot borrow another
    /// account's client. The caller is responsible for pairing that client and name.
    ///
    /// ```rust,no_run
    /// # use bamboo_sdk::agent::{Agent, CancellationToken, ExecuteRequestBuilder, Session};
    /// # async fn example(agent: &Agent, session: &mut Session) -> Result<(), bamboo_sdk::agent::AgentError> {
    /// let (tx, _rx) = tokio::sync::mpsc::channel(256);
    /// let req = ExecuteRequestBuilder::new("investigate X", tx, CancellationToken::new())
    ///     .model("claude-sonnet-4-6")
    ///     .build();
    /// agent.execute(session, req).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn execute(
        &self,
        session: &mut Session,
        mut request: ExecuteRequest,
    ) -> Result<(), AgentError> {
        self.prepare_sdk_direct_request(session, &mut request)?;
        #[cfg(test)]
        constructor_parity_tests::observe_inputs(&session.id, None);
        self.sdk_guarded_inner(&self.inner)
            .execute_direct(session, request)
            .await
    }

    /// Execute with an explicit per-run upstream retry policy through the same
    /// direct owner, compatibility and session preparation checks as execute.
    pub async fn execute_with_upstream_retry(
        &self,
        session: &mut Session,
        mut request: ExecuteRequest,
        upstream_retry: UpstreamRetry,
    ) -> Result<(), AgentError> {
        self.prepare_sdk_direct_request(session, &mut request)?;
        #[cfg(test)]
        constructor_parity_tests::observe_inputs(&session.id, None);
        self.sdk_guarded_inner(&self.inner)
            .execute_direct_with_upstream_retry(session, request, upstream_retry)
            .await
    }

    /// Shared execution path: prepare the session (system prompt + model), build
    /// the [`ExecuteRequest`], and delegate to the canonical engine execution
    /// path. Tool restriction is applied via the agent's executor (built time).
    fn execute_internal<'a>(
        &'a self,
        session: &'a mut Session,
        event_tx: mpsc::Sender<AgentEvent>,
        cancel_token: CancellationToken,
        inputs: Option<bamboo_engine::config::UntrustedExecutionInputs>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), AgentError>> + Send + 'a>>
    {
        self.execute_internal_prepared(session, event_tx, cancel_token, inputs, None, None, None)
    }

    fn execute_internal_prepared<'a>(
        &'a self,
        session: &'a mut Session,
        event_tx: mpsc::Sender<AgentEvent>,
        cancel_token: CancellationToken,
        inputs: Option<bamboo_engine::config::UntrustedExecutionInputs>,
        supplied_guard: Option<skill_runtime::SdkSkillRunGuard>,
        supplied_lease: Option<bamboo_engine::DirectExecutionLease>,
        preappend_snapshot: Option<Session>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), AgentError>> + Send + 'a>>
    {
        // Keep the existing execution and String append/lease order. The guard
        // is owned by this actual future, independently from cloned executors.
        Box::pin(async move {
            session
                .check_execution_compatibility()
                .map_err(|error| AgentError::Tool(error.to_string()))?;
            let (routing_snapshot, session_target) =
                match self.sdk_routing_snapshot().and_then(|snapshot| {
                    let target =
                        self.sdk_bound_session_target_with_config(session, snapshot.as_ref())?;
                    Ok((snapshot, target))
                }) {
                    Ok(value) => value,
                    Err(error) => {
                        if let Some(snapshot) = preappend_snapshot {
                            *session = snapshot;
                        }
                        if let Some(lease) = supplied_lease {
                            lease.abandon().await;
                        }
                        return Err(error);
                    }
                };
            // One execution-private view covers Project assignment, approved
            // tool replay and all later runtime checkpoints. Freeze None too.
            let mut execution = self.clone();
            let persistence = if self.persistence().inherited_child_wait().is_none() {
                match bamboo_domain::InheritedChildWait::capture(session) {
                    Some(inherited) => self
                        .persistence()
                        .bind_inherited_child_wait(inherited)
                        .map_err(|error| AgentError::LLM(error.to_string()))?,
                    None => self.persistence().clone(),
                }
            } else {
                self.persistence().clone()
            };
            execution.inner =
                self.sdk_guarded_inner(&self.inner.with_execution_persistence(persistence));
            // Own the logical session before any pre-execution mutation or approved
            // tool replay. Two cloned SDK Session values must collide before either
            // can duplicate a mutating side effect.
            let direct_lease = match supplied_lease {
                Some(lease) => lease,
                None => execution.inner.begin_direct_execution(&session.id).await?,
            };
            if let Err(error) = execution
                .inner
                .check_direct_execution_admission(session, &direct_lease)
                .await
            {
                // This admission refuses before Project preparation, replay or
                // persistence. Restore borrowed producer input only for the
                // compatibility or conversation refusal; retain other legacy
                // error semantics.
                if matches!(&error, AgentError::Tool(message)
                    if message.starts_with("session_execution_incompatible:")
                        || message.starts_with("session_conversation_changed:")
                        || message.starts_with("sdk_provider_binding:"))
                {
                    if let Some(snapshot) = preappend_snapshot {
                        *session = snapshot;
                    }
                }
                return Err(error);
            }
            // Configuration may have changed while durable admission was
            // awaiting. Refuse before approved-tool replay as well as at each
            // provider dispatch; never silently reuse the old native client.
            let current = execution.sdk_routing_snapshot().and_then(|snapshot| {
                let model = execution
                    .model
                    .as_deref()
                    .or_else(|| session_target.as_ref().map(|target| target.model.as_str()))
                    .or_else(|| {
                        (!session.model.trim().is_empty()).then_some(session.model.as_str())
                    });
                execution.sdk_validate_default_binding(snapshot.as_ref(), model)
            });
            if let Err(error) = current {
                if let Some(snapshot) = preappend_snapshot {
                    *session = snapshot;
                }
                direct_lease.abandon().await;
                return Err(error);
            }
            drop(preappend_snapshot);
            let sdk_guard = match (supplied_guard, execution.sdk_skills.as_ref()) {
                (Some(guard), _) => Some(guard),
                (None, Some(skills)) => {
                    if let Some((carrier, execution_id)) = inputs
                        .as_ref()
                        .and_then(|carrier| carrier.sdk_execution_id().map(|id| (carrier, id)))
                    {
                        // Only an opaque receipt from this real SDK append has
                        // this scalar. Generic input/history carriers have none.
                        let input = carrier.observations().first().ok_or_else(|| {
                            AgentError::Tool("SDK append observation is unavailable".into())
                        })?;
                        let user = session
                            .messages
                            .iter()
                            .find(|message| {
                                message.id == input.input_id() && message.role == Role::User
                            })
                            .ok_or_else(|| {
                                AgentError::Tool("SDK appended User is unavailable".into())
                            })?;
                        Some(
                            skills
                                .begin_run(
                                    session,
                                    execution_id,
                                    user,
                                    input.request(),
                                    cancel_token.clone(),
                                )
                                .map_err(|error| AgentError::Tool(error.to_string()))?,
                        )
                    } else {
                        Some(skills.begin_without_input(session, cancel_token.clone()))
                    }
                }
                _ => None,
            };
            if let Some(guard) = sdk_guard.as_ref() {
                execution.inner = execution.inner.with_sdk_skill_execution_host(guard.host());
            }
            if session.project_id_meta().is_none() {
                if let Some(project_id) = execution.project_id.as_ref() {
                    let existing = if session.kind == bamboo_domain::SessionKind::Root {
                        match execution.storage().load_root_authority(&session.id).await {
                            // Preserve compatibility for custom Storage backends that
                            // predate the strict Root port. V2 always uses its canonical
                            // directory lookup, even when this instance's index is stale.
                            Err(error) if error.kind() == std::io::ErrorKind::Unsupported => {
                                execution.storage().load_session(&session.id).await
                            }
                            result => result,
                        }
                        .map_err(|error| AgentError::ProjectContext(error.to_string()))?
                    } else {
                        None
                    };
                    if let Some(current) = existing {
                        if current.kind != bamboo_domain::SessionKind::Root
                            || current.created_at != session.created_at
                            || current.metadata_version != session.metadata_version
                            || current.authority_identity != session.authority_identity
                            || current.project_id_meta().is_some()
                        {
                            return Err(AgentError::ProjectContext(
                                "Session context changed; reload before assigning its first Project"
                                    .to_string(),
                            ));
                        }
                        let next_version =
                            current.metadata_version.checked_add(1).ok_or_else(|| {
                                AgentError::ProjectContext(
                                    "Session metadata revision cannot advance".to_string(),
                                )
                            })?;
                        let mut candidate = session.clone();
                        candidate.set_project_id_meta(project_id.to_string());
                        candidate.metadata_version = next_version;
                        candidate.updated_at = std::time::SystemTime::now().into();
                        execution
                            .inner
                            .prepare_external_project_assignment_read_only(&mut candidate)
                            .await?;
                        #[cfg(test)]
                        reexecute_and_child_approval_tests::pause_project_assignment(&session.id)
                            .await;
                        // Commit the narrow context change before publishing a runtime
                        // workspace or replaying an approved tool. The final writer
                        // fences an independent store's competing assignment. The
                        // V2 runtime path leaves conversation history untouched.
                        if let Some(inherited) = execution.persistence().inherited_child_wait() {
                            // Preserve this assignment's original authoritative
                            // candidate and default-writer fence. Ordinary metadata
                            // adoption would conceal a competing Project CAS.
                            execution
                                .storage()
                                .save_runtime_with_inherited_child_wait(
                                    &mut candidate,
                                    &inherited,
                                    true,
                                    None,
                                    None,
                                )
                                .await
                        } else {
                            execution.storage().save_runtime_state(&candidate).await
                        }
                        .map_err(|error| AgentError::ProjectContext(error.to_string()))?;
                        *session = candidate;
                    } else {
                        // First creation keeps its existing revision and persistence
                        // lifecycle; Child assignment keeps its prior SDK semantics.
                        session.set_project_id_meta(project_id.to_string());
                    }
                }
            }

            // Complete the external Project/Workspace handoff before replaying an
            // approved mutating tool. The replay executor reads the runtime
            // workspace registry, so deferring this until the loop's first round
            // would execute against stale process state. Assigned sessions fail
            // closed here when this runtime has no Project resolver; the pending
            // replay marker remains intact for a correctly configured retry.
            execution
                .inner
                .prepare_external_session_for_execution(session)
                .await?;

            // If `answer()` just approved a gated tool call, `session.metadata` carries
            // the re-execution marker `submit_pending_response` set — the gated tool
            // never actually ran (the permission gate intercepted it before
            // execution), so re-run it now for real and write the genuine output back
            // before the loop resumes. An unanswered typed request also keeps this
            // entry waiting after its replay markers have been cleared. Check every
            // ergonomic entry into the loop, not just `resume`. See
            // `reexecute_approved_tool_if_pending` for the full rationale.
            match execution
                .reexecute_approved_tool_if_pending(session, &event_tx)
                .await
            {
                Ok(ReplayDisposition::Continue) => {}
                Ok(ReplayDisposition::AwaitingApproval(pending)) => {
                    direct_lease.abandon().await;
                    let _ = event_tx
                        .send(AgentEvent::NeedClarification {
                            question: pending.question,
                            options: (!pending.options.is_empty()).then_some(pending.options),
                            tool_call_id: Some(pending.tool_call_id),
                            tool_name: Some(pending.tool_name),
                            allow_custom: pending.allow_custom,
                            source: Some(pending.source),
                        })
                        .await;
                    return Ok(());
                }
                Err(error) => {
                    direct_lease.abandon().await;
                    let _ = event_tx
                        .send(AgentEvent::Error {
                            message: error.to_string(),
                        })
                        .await;
                    return Err(error);
                }
            }

            // Apply the instruction as the session's leading System message, set
            // the configured model, and refresh the typed prompt snapshot via the
            // single authoritative pre-execution mutation point. This intentionally
            // follows replay: a failed replay remains observable without replacing
            // caller System bytes, while a successful handoff always reaches the
            // provider with one clean configured System message.
            if let (Some(target), Some(model)) =
                (session.model_ref.as_mut(), execution.model.as_ref())
            {
                if target.model.trim() != model.trim() {
                    // A per-model setting belongs to the previous target and
                    // cannot be carried onto an explicitly different model.
                    target.reasoning_effort = None;
                }
                target.model = model.clone();
            }
            bamboo_engine::session_app::execution_prep::prepare_session_for_execution(
                session,
                execution.system_prompt.as_deref(),
                execution
                    .model
                    .as_deref()
                    .or_else(|| session_target.as_ref().map(|target| target.model.as_str())),
            );

            // The last user message in the session drives execution (the engine
            // skips echoing `initial_message`, so we surface it for logging only).
            let initial_message = session
                .messages
                .iter()
                .rev()
                .find(|m| matches!(m.role, Role::User))
                .map(|m| m.content.clone())
                .unwrap_or_default();

            // Tool restriction is handled at build time: the agent's executor is
            // built from exactly the configured tool set, so no per-run
            // `disabled_tools` filter is needed here.
            let mut builder = ExecuteRequestBuilder::new(initial_message, event_tx, cancel_token);
            if let Some(store) = execution.session_store.as_ref() {
                builder = builder.app_data_dir(store.bamboo_home_dir().to_path_buf());
            }
            // Preparation already applied any explicit SDK model override.
            // Without one the caller's existing Session model stays authoritative.
            builder = builder.model(session.model.clone());
            if let Some(provider) = execution.provider_scope.clone() {
                builder = builder.provider_name(provider);
            }
            if let Some(guard) = sdk_guard.as_ref() {
                builder = builder.tools(guard.tools(execution.inner.default_tools().clone()));
            }

            #[cfg(test)]
            constructor_parity_tests::observe_inputs(&session.id, inputs.as_ref());
            let mut request = builder.build();
            // The saved Session choice is authoritative. Take a Chat-role
            // setting from the same config snapshot used to admit this run,
            // and only when both its account and model match the actual target.
            let model_effort = session
                .model_ref
                .as_ref()
                .filter(|target| target.model.trim() == session.model.trim())
                .and_then(|target| target.reasoning_effort);
            let role_effort = routing_snapshot.as_ref().and_then(|config| {
                if !config.features.provider_model_ref {
                    return None;
                }
                let target = &config.defaults.as_ref()?.chat;
                // Unlike a legacy Session reference, a configured role must
                // already be a valid exact reference before it can lend its
                // model-specific reasoning setting to this run.
                if target.provider.trim().is_empty()
                    || target.provider.trim() != target.provider
                    || target.model.trim().is_empty()
                    || target.model.trim() != target.model
                    || target.model != session.model.trim()
                {
                    return None;
                }
                let scope = execution.provider_scope.as_deref()?;
                // An explicit instance and a legacy client can have the same
                // key but still represent different accounts.
                if execution.provider_scope_is_instance
                    != Some(config.provider_instances.contains_key(scope))
                {
                    return None;
                }
                // A legacy type key can name the old client or an instance
                // selected by newer config. Without a registry binding, do not
                // treat the two as the same account after the default moved.
                if target.provider == scope
                    && !config.provider_instances.contains_key(scope)
                    && config.effective_default_provider() != scope
                    && bamboo_llm::is_configured_provider_type(scope)
                    && config
                        .provider_instances
                        .values()
                        .any(|instance| instance.provider_type == scope)
                {
                    return None;
                }
                let provider = execution
                    .sdk_canonical_provider(&target.provider, Some(config))
                    .ok()?;
                (provider == scope)
                    .then_some(target.reasoning_effort)
                    .flatten()
            });
            request.reasoning_effort = session.reasoning_effort.or(model_effort).or(role_effort);
            execution
                .inner
                .execute_direct_registered_with_inputs(session, request, direct_lease, inputs)
                .await
        })
    }

    /// Access the shared storage backend.
    pub fn storage(&self) -> &Arc<dyn bamboo_agent_core::storage::Storage> {
        self.inner.storage()
    }

    /// Trusted identity bootstrap using this Agent's canonical Storage backend.
    /// Creating this service does not create a Session or inherit SDK Project settings.
    pub fn supervisor_sessions(&self) -> SupervisorSessionService {
        SupervisorSessionService::new(self.storage().clone())
    }

    /// Access the runtime persistence adapter.
    pub fn persistence(&self) -> &Arc<dyn bamboo_domain::RuntimeSessionPersistence> {
        self.inner.persistence()
    }

    /// Submit typed logical-session messages through the coherent durable
    /// delivery plane configured by
    /// [`AgentBuilder::session_delivery`](AgentBuilder::session_delivery).
    pub fn session_messenger(&self) -> Option<&Arc<bamboo_engine::SessionMessenger>> {
        self.inner.session_messenger()
    }

    /// Inspect/claim the configured durable logical-session inbox.
    pub fn session_inbox(&self) -> Option<&Arc<dyn bamboo_domain::SessionInboxPort>> {
        self.inner.session_inbox()
    }

    /// Access the configured logical-session activation router for binding a
    /// host-specific [`SessionActivationSpawner`].
    pub fn activation_router(&self) -> Option<&Arc<bamboo_engine::SessionActivationRouter>> {
        self.inner.activation_router()
    }

    // ------------------------------------------------------------------
    // Permission / approval + resume
    // ------------------------------------------------------------------

    /// Answer a suspended session's pending question — a
    /// custom `NeedsHuman` clarification OR a permission-approval
    /// prompt (`NeedClarification` / `ToolApprovalRequested` events; both
    /// suspend via the same `session.pending_question` mechanism, per
    /// `bamboo_engine::session_app::respond`). This is the in-process
    /// equivalent of the HTTP `POST /api/v1/sessions/{id}/respond` endpoint —
    /// same use case function (`submit_pending_response`), so behavior
    /// (validation, plan-mode transitions, permission-grant extraction)
    /// matches exactly.
    ///
    /// `response` must be one of the pending question's `options` unless it
    /// `allow_custom`s a free-form answer (returns
    /// [`SdkError::InvalidResponse`] otherwise). Loads the session by ID from
    /// [`storage`](Self::storage), so the run must have already suspended
    /// (and thus persisted) before calling this — the session is NOT taken
    /// from an in-memory handle.
    ///
    /// If this `Agent` was built with
    /// [`AgentBuilder::permission_checker`](AgentBuilder::permission_checker),
    /// any permission grants implied by an approved permission prompt are
    /// applied to it automatically (mirroring what the HTTP handler does for
    /// `state.permission_checker`), so the resumed re-attempt of the gated
    /// operation passes the checker without prompting again.
    ///
    /// After answering, resume execution with [`resume`](Self::resume) /
    /// [`resume_stream`](Self::resume_stream) on the returned
    /// [`AnswerOutcome::session`] — or use
    /// [`answer_and_resume_stream`](Self::answer_and_resume_stream) to do both
    /// in one call.
    ///
    /// Like the HTTP server's `/respond` handler, approving a gated tool call
    /// here also re-executes it for real once the run resumes: `answer` (via
    /// `submit_pending_response`) stamps the returned session's metadata with
    /// `PERMISSION_REEXECUTE_METADATA_KEY`, and the next call into
    /// [`resume`](Self::resume)/[`resume_stream`](Self::resume_stream)/`run*`
    /// re-runs the originally-gated tool call against the agent's tool executor
    /// and overwrites the synthetic "Selected response: Approve" placeholder
    /// with the operation's genuine output before the loop continues — see
    /// `reexecute_approved_tool_if_pending`.
    ///
    /// This text-only method does not issue typed permission receipts. A typed
    /// permission decision must be submitted through a typed response adapter
    /// before resuming. Although a valid text option can consume the pending
    /// question here, subsequent replay rejects its missing generation/receipt;
    /// it does not restore the consumed question or infer approval from text.
    ///
    /// NOTE: `ChildApprovalRequested` (an out-of-process sub-agent worker's
    /// gated tool, proxied over the actor protocol) is a SEPARATE mechanism
    /// from `pending_question`/`respond` and is not covered by this method —
    /// use [`answer_child_approval`](Self::answer_child_approval) instead.
    pub async fn answer(
        &self,
        session_id: impl Into<String>,
        response: impl Into<String>,
    ) -> Result<AnswerOutcome, SdkError> {
        let input = RespondInput {
            session_id: session_id.into(),
            user_response: response.into(),
            model: None,
            model_ref: None,
            provider: None,
            reasoning_effort: None,
        };
        let (session, response, plan_mode_transition, permission_grants) =
            submit_pending_response(self, input).await?;

        if let Some(checker) = &self.permission_checker {
            if let Some(request_id) = session.metadata.get(PERMISSION_REEXECUTE_METADATA_KEY) {
                for (perm_type, resource) in &permission_grants {
                    checker.grant_once(&session.id, request_id, *perm_type, resource.clone());
                }
            }
        }

        Ok(AnswerOutcome {
            session,
            response,
            plan_mode_transition,
            permission_grants,
        })
    }

    /// Resume execution on `session` — i.e. continue the agent loop from its
    /// current state (e.g. the tool result [`answer`](Self::answer) just
    /// appended) WITHOUT appending a new user turn, draining events
    /// internally until completion. An alias for
    /// [`run_session`](Self::run_session) that documents intent at the call
    /// site: the engine's execution entry point always resumes from whatever
    /// is already in `session.messages` (`run`/`run_stream` are the ones that
    /// append a fresh turn first).
    pub async fn resume(&self, session: &mut Session) -> Result<(), AgentError> {
        self.run_session(session).await
    }

    /// Like [`resume`](Self::resume), but driven by a caller-owned
    /// [`CancellationToken`].
    pub async fn resume_with_cancel(
        &self,
        session: &mut Session,
        cancel_token: CancellationToken,
    ) -> Result<(), AgentError> {
        self.run_session_with_cancel(session, cancel_token).await
    }

    /// Like [`resume`](Self::resume), but streams [`AgentEvent`]s instead of
    /// draining them. An alias for
    /// [`run_stream_session`](Self::run_stream_session).
    pub fn resume_stream(&self, session: Session) -> mpsc::Receiver<AgentEvent> {
        self.run_stream_session(session)
    }

    /// Like [`resume_stream`](Self::resume_stream), but also returns a
    /// [`CancellationToken`] for the resumed run.
    pub fn resume_stream_cancellable(
        &self,
        session: Session,
    ) -> (mpsc::Receiver<AgentEvent>, CancellationToken) {
        self.run_stream_session_cancellable(session)
    }

    /// Convenience: [`answer`](Self::answer) a pending question, then
    /// immediately [`resume_stream`](Self::resume_stream) on the resulting
    /// session — the common "ask → answer → resume" flow in one call.
    pub async fn answer_and_resume_stream(
        &self,
        session_id: impl Into<String>,
        response: impl Into<String>,
    ) -> Result<mpsc::Receiver<AgentEvent>, SdkError> {
        let outcome = self.answer(session_id, response).await?;
        Ok(self.resume_stream(outcome.session))
    }

    /// Answer an out-of-process child sub-agent's gated-tool approval request
    /// (an [`AgentEvent::ChildApprovalRequested`] surfaced on a run's event
    /// stream — e.g. from [`run_stream`](Self::run_stream)/
    /// [`resume_stream`](Self::resume_stream)) — the in-process equivalent of
    /// the HTTP `POST /api/v1/child-approval/{child_session_id}` endpoint (see
    /// `bamboo_server::handlers::agent::child_approval`).
    ///
    /// This is a SEPARATE mechanism from [`answer`](Self::answer)/
    /// [`pending_question`](Session::pending_question): a child sub-agent
    /// worker running out-of-process (over the actor protocol, e.g. a broker
    /// worker) that hits a gated tool escalates the approval request UP to this
    /// process rather than suspending its own `pending_question`, and the
    /// engine tracks it in a process-global pending-approval registry
    /// (`bamboo_engine::external_agents::live`) keyed by `(child_session_id,
    /// request_id)` — both taken verbatim from the surfaced event. There is no
    /// session to load/save here: this only delivers the decision over the
    /// child's live connection (or fails it closed if the child already
    /// disconnected or the request already resolved/timed out).
    ///
    /// Returns `true` if the decision was delivered to a genuinely-pending
    /// request, `false` if `request_id` is unknown, was already answered, timed
    /// out, or the child is no longer live — mirroring the HTTP handler's
    /// 200-vs-404 distinction. A `false` result does not need cleanup on the
    /// caller's part: the request is either already resolved or has moved on.
    ///
    /// # Boundary
    ///
    /// This method only covers the TOP-orchestrator, human-in-the-loop leg of
    /// child approval (the leg that surfaces `ChildApprovalRequested` at all).
    /// It requires the agent to actually be driving an out-of-process child —
    /// i.e. the caller has wired the engine's `external_agents` actor transport
    /// (broker/worker) — which `AgentBuilder::with_defaults_for_data_dir` does
    /// NOT assemble; that machinery is a separate, opt-in subsystem. Calling
    /// this without a live child matching `child_session_id`/`request_id`
    /// simply returns `false` (no panic, no error) — the same as an unmatched
    /// HTTP POST.
    pub fn answer_child_approval(
        &self,
        child_session_id: impl AsRef<str>,
        request_id: impl AsRef<str>,
        approved: bool,
    ) -> bool {
        bamboo_engine::external_agents::live::deliver_approval_checked(
            None,
            child_session_id.as_ref(),
            request_id.as_ref(),
            approved,
        )
    }

    // ------------------------------------------------------------------
    // Session ergonomics
    // ------------------------------------------------------------------

    /// Create a new in-memory session using this agent's configured model.
    ///
    /// The explicit [`AgentBuilder::model`] value wins; otherwise an agent
    /// assembled via [`AgentBuilder::with_defaults_for_data_dir`] captures the
    /// active provider's effective configured model. Returns
    /// [`SdkError::ModelNotConfigured`] instead of creating a session with an
    /// empty model when neither source supplies one. This does not persist the
    /// session until it is run or explicitly saved.
    pub fn new_session(&self, session_id: impl Into<String>) -> Result<Session, SdkError> {
        let model = self
            .model
            .as_deref()
            .or(self.session_model.as_deref())
            .map(str::trim)
            .filter(|model| !model.is_empty())
            .ok_or(SdkError::ModelNotConfigured)?;
        let mut session = Session::new(session_id.into(), model.to_string());
        if let Some(project_id) = self.project_id.as_ref() {
            session.set_project_id_meta(project_id.to_string());
        }
        Ok(session)
    }

    /// List every session in the data directory, most-recently-updated first.
    ///
    /// Only available when this `Agent` was built via
    /// [`AgentBuilder::with_defaults_for_data_dir`] (which assembles the
    /// concrete session-index handle this needs) — returns
    /// [`SdkError::Unsupported`] otherwise.
    pub async fn list_sessions(&self) -> Result<Vec<bamboo_storage::SessionIndexEntry>, SdkError> {
        let store = self.session_store.as_ref().ok_or_else(|| {
            SdkError::Unsupported(
                "list_sessions requires an Agent built via with_defaults_for_data_dir".to_string(),
            )
        })?;
        Ok(store.list_index_entries().await)
    }

    /// Load a session by ID (its full message history + runtime state), or
    /// `Ok(None)` if it doesn't exist.
    pub async fn load_session(&self, session_id: &str) -> Result<Option<Session>, SdkError> {
        SessionAccess::load_session(self, session_id)
            .await
            .map_err(SdkError::from)
    }

    /// Compatibility alias for [`load_session`](Self::load_session).
    pub async fn get_session(&self, session_id: &str) -> Result<Option<Session>, SdkError> {
        self.load_session(session_id).await
    }

    /// The message history for a session, or [`SdkError::SessionNotFound`] if
    /// it doesn't exist.
    pub async fn session_history(&self, session_id: &str) -> Result<Vec<Message>, SdkError> {
        self.load_session(session_id)
            .await?
            .map(|session| session.messages)
            .ok_or_else(|| SdkError::SessionNotFound(session_id.to_string()))
    }

    /// Delete a session. Returns `true` if a session was actually deleted.
    pub async fn delete_session(&self, session_id: &str) -> Result<bool, SdkError> {
        self.storage()
            .delete_session(session_id)
            .await
            .map_err(SdkError::Io)
    }
}

/// Outcome of [`Agent::answer`] — the updated session, the recorded response,
/// and any side effects `submit_pending_response` computed (plan-mode
/// transitions, permission grants implied by an approval).
#[derive(Debug)]
pub struct AnswerOutcome {
    /// The session after the pending question was answered (tool result
    /// recorded, `pending_question` cleared, resume markers set).
    pub session: Session,
    /// The response text that was recorded.
    pub response: String,
    /// Plan-mode entered/exited transition, if the answered question was
    /// `EnterPlanMode`/`ExitPlanMode`.
    pub plan_mode_transition: Option<PlanModeTransition>,
    /// `(PermissionType, resource)` grants implied by approving a permission
    /// prompt (empty unless the pending question was a permission approval).
    /// Already applied to this `Agent`'s configured
    /// [`permission_checker`](AgentBuilder::permission_checker), if any.
    pub permission_grants: Vec<(bamboo_tools::permission::PermissionType, String)>,
}

/// [`SessionAccess`] for [`Agent`], backed by [`Agent::storage`] (reads) and
/// [`Agent::persistence`] (writes) — no separate cache tier, unlike the
/// server's cache+storage+persistence-backed `SessionRepository`, since the
/// SDK has no cross-request cache to keep coherent. This is what lets
/// [`Agent::answer`] call the same `bamboo_engine::session_app::respond`
/// use-case function the HTTP `/respond` handler calls on `AppState`.
#[async_trait]
impl SessionAccess for Agent {
    async fn load_session(&self, id: &str) -> Result<Option<Session>, SessionLoadError> {
        self.storage()
            .load_session(id)
            .await
            .map_err(|e| SessionLoadError::StorageError(e.to_string()))
    }

    async fn load_or_create(&self, id: &str, model: &str) -> Result<Session, SessionLoadError> {
        match SessionAccess::load_session(self, id).await? {
            Some(session) => Ok(session),
            None => Ok(Session::new(id.to_string(), model.to_string())),
        }
    }

    async fn load_merged(&self, id: &str) -> Result<Option<Session>, SessionLoadError> {
        // No separate cache tier — storage is the single source of truth.
        SessionAccess::load_session(self, id).await
    }

    async fn save_session(&self, session: &mut Session) -> Result<(), SessionSaveError> {
        self.persistence()
            .save_runtime_session(session)
            .await
            .map_err(|e| SessionSaveError::StorageError(e.to_string()))
    }

    async fn save_and_cache(&self, session: &mut Session) -> Result<(), SessionSaveError> {
        SessionAccess::save_session(self, session).await
    }
}

#[cfg(test)]
mod approval_and_session_tests {
    use super::*;
    use bamboo_tools::permission::{
        PermissionChecker, PermissionContext, PermissionError, PermissionMode, PermissionType,
    };
    use std::sync::Mutex as StdMutex;

    /// A minimal data dir with a keyless-but-constructible provider config, so
    /// `with_defaults_for_data_dir` succeeds without any network I/O — mirrors
    /// `tests/agent_sdk.rs`'s `s_t4_3` setup.
    async fn build_test_agent(data_dir: std::path::PathBuf) -> Agent {
        let config_json = r#"{
            "provider": "anthropic",
            "providers": {
                "anthropic": { "api_key": "test-key", "model": "claude-test" }
            }
        }"#;
        std::fs::write(data_dir.join("config.json"), config_json).expect("write config");

        AgentBuilder::new()
            .model("claude-test")
            .instruction("test agent")
            .with_defaults_for_data_dir(data_dir)
            .await
            .expect("defaults should assemble")
            .build()
            .expect("agent should build")
    }

    fn seed_session_with_pending_question(
        session_id: &str,
        options: Vec<String>,
        allow_custom: bool,
    ) -> Session {
        let mut session = Session::new(session_id.to_string(), "claude-test".to_string());
        session.set_pending_question(
            "call-1".to_string(),
            "ConclusionWithOptions".to_string(),
            "Pick one".to_string(),
            options,
            allow_custom,
        );
        session
    }

    #[tokio::test]
    async fn answer_resolves_pending_question_and_persists() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let agent = build_test_agent(tmp.path().to_path_buf()).await;

        let session = seed_session_with_pending_question(
            "sess-answer-ok",
            vec!["A".to_string(), "B".to_string()],
            false,
        );
        agent
            .storage()
            .save_session(&session)
            .await
            .expect("seed session");

        let outcome = agent
            .answer("sess-answer-ok", "A")
            .await
            .expect("answer should succeed");
        assert_eq!(outcome.response, "A");
        assert!(outcome.session.pending_question.is_none());
        assert!(outcome.permission_grants.is_empty());

        // Persisted: reloading independently shows the same state.
        let reloaded = agent
            .storage()
            .load_session("sess-answer-ok")
            .await
            .expect("load")
            .expect("present");
        assert!(reloaded.pending_question.is_none());
        assert!(reloaded
            .messages
            .iter()
            .any(|m| m.tool_call_id.as_deref() == Some("call-1")
                && m.content.contains("Selected response: A")));
    }

    #[tokio::test]
    async fn answer_rejects_response_outside_fixed_options() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let agent = build_test_agent(tmp.path().to_path_buf()).await;

        let session = seed_session_with_pending_question(
            "sess-answer-invalid",
            vec!["A".to_string(), "B".to_string()],
            false,
        );
        agent
            .storage()
            .save_session(&session)
            .await
            .expect("seed session");

        let error = agent
            .answer("sess-answer-invalid", "not-an-option")
            .await
            .expect_err("response outside options should be rejected");
        assert!(matches!(error, SdkError::InvalidResponse(_)));
    }

    #[tokio::test]
    async fn answer_errors_when_no_pending_question() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let agent = build_test_agent(tmp.path().to_path_buf()).await;

        let session = Session::new("sess-no-pending".to_string(), "claude-test".to_string());
        agent
            .storage()
            .save_session(&session)
            .await
            .expect("seed session");

        let error = agent
            .answer("sess-no-pending", "anything")
            .await
            .expect_err("no pending question should error");
        assert!(matches!(error, SdkError::NoPendingQuestion));
    }

    #[tokio::test]
    async fn answer_errors_when_session_missing() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let agent = build_test_agent(tmp.path().to_path_buf()).await;

        let error = agent
            .answer("does-not-exist", "anything")
            .await
            .expect_err("missing session should error");
        assert!(matches!(error, SdkError::SessionNotFound(id) if id == "does-not-exist"));
    }

    #[tokio::test]
    async fn session_ergonomics_list_get_history_delete_round_trip() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let agent = build_test_agent(tmp.path().to_path_buf()).await;

        let mut session_a = agent.new_session("sess-a").expect("new_session");
        assert_eq!(session_a.model, "claude-test");
        session_a.add_message(Message::user("hello"));
        agent
            .storage()
            .save_session(&session_a)
            .await
            .expect("save a");

        let session_b = Session::new("sess-b".to_string(), "claude-test".to_string());
        agent
            .storage()
            .save_session(&session_b)
            .await
            .expect("save b");

        let listed = agent.list_sessions().await.expect("list_sessions");
        let ids: Vec<&str> = listed.iter().map(|entry| entry.id.as_str()).collect();
        assert!(ids.contains(&"sess-a"));
        assert!(ids.contains(&"sess-b"));

        let history = agent
            .session_history("sess-a")
            .await
            .expect("session_history");
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].content, "hello");

        let missing_history = agent.session_history("does-not-exist").await;
        assert!(matches!(
            missing_history,
            Err(SdkError::SessionNotFound(id)) if id == "does-not-exist"
        ));

        let deleted = agent.delete_session("sess-a").await.expect("delete");
        assert!(deleted);
        assert!(agent
            .load_session("sess-a")
            .await
            .expect("load_session")
            .is_none());
    }

    #[tokio::test]
    async fn new_session_uses_effective_config_model_when_builder_model_is_unset() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let config_json = r#"{
            "provider": "anthropic",
            "providers": {
                "anthropic": { "api_key": "test-key", "model": "configured-model" }
            }
        }"#;
        std::fs::write(tmp.path().join("config.json"), config_json).expect("write config");
        let agent = AgentBuilder::new()
            .with_defaults_for_data_dir(tmp.path().to_path_buf())
            .await
            .expect("defaults")
            .build()
            .expect("build");

        assert!(
            agent.model.is_none(),
            "the inferred session model must not become an execution override"
        );
        let session = agent.new_session("from-config").expect("configured model");
        assert_eq!(session.model, "configured-model");
    }

    /// A stub `PermissionChecker` that records one-shot grants
    /// calls, so the test can assert `Agent::answer` applies the permission
    /// grants `submit_pending_response` extracts from an approved permission
    /// prompt — mirroring what the HTTP `/respond` handler does explicitly for
    /// `state.permission_checker`.
    #[derive(Default)]
    struct RecordingPermissionChecker {
        grants: StdMutex<Vec<(String, String, PermissionType, String)>>,
    }

    #[async_trait]
    impl PermissionChecker for RecordingPermissionChecker {
        async fn needs_confirmation(&self, _perm_type: PermissionType, _resource: &str) -> bool {
            false
        }

        async fn request_confirmation(
            &self,
            _ctx: PermissionContext,
        ) -> Result<bool, PermissionError> {
            Ok(true)
        }

        fn grant_session_permission(&self, perm_type: PermissionType, resource: String) {
            panic!("legacy unscoped grant used: {perm_type:?} {resource}");
        }

        fn grant_once(
            &self,
            session_id: &str,
            request_id: &str,
            perm_type: PermissionType,
            resource: String,
        ) {
            self.grants.lock().unwrap().push((
                session_id.to_string(),
                request_id.to_string(),
                perm_type,
                resource,
            ));
        }

        fn set_permission_mode(&self, _mode: PermissionMode) {}
    }

    #[tokio::test]
    async fn answer_applies_permission_grants_to_configured_checker() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let config_json = r#"{
            "provider": "anthropic",
            "providers": {
                "anthropic": { "api_key": "test-key", "model": "claude-test" }
            }
        }"#;
        std::fs::write(tmp.path().join("config.json"), config_json).expect("write config");

        let checker = Arc::new(RecordingPermissionChecker::default());
        let agent = AgentBuilder::new()
            .model("claude-test")
            .permission_checker(checker.clone())
            .with_defaults_for_data_dir(tmp.path().to_path_buf())
            .await
            .expect("defaults should assemble")
            .build()
            .expect("agent should build");

        // Seed a session suspended on an approved permission prompt: the
        // synthesized `awaiting_permission_approval` tool-result payload
        // `check_permissions_for` writes before pausing (see
        // `bamboo_tools::executor` / `session_app::respond`).
        let mut session = Session::new("sess-permission".to_string(), "claude-test".to_string());
        session.set_pending_question(
            "call-perm-1".to_string(),
            "Write".to_string(),
            "Permission required".to_string(),
            vec!["Approve".to_string(), "Deny".to_string()],
            false,
        );
        session.add_message(Message::tool_result(
            "call-perm-1",
            serde_json::json!({
                "status": "awaiting_permission_approval",
                "question": "Permission required",
                "permission_type": "write_file",
                "resource": "/tmp/example.txt",
                "options": ["Approve", "Deny"],
                "allow_custom": false,
            })
            .to_string(),
        ));
        agent
            .storage()
            .save_session(&session)
            .await
            .expect("seed session");

        let outcome = agent
            .answer("sess-permission", "Approve")
            .await
            .expect("answer should succeed");
        assert_eq!(
            outcome.permission_grants,
            vec![(PermissionType::WriteFile, "/tmp/example.txt".to_string())]
        );

        let recorded = checker.grants.lock().unwrap();
        assert_eq!(
            *recorded,
            vec![(
                "sess-permission".to_string(),
                "call-perm-1".to_string(),
                PermissionType::WriteFile,
                "/tmp/example.txt".to_string()
            )]
        );
    }

    #[tokio::test]
    async fn list_sessions_unsupported_without_defaults_for_data_dir() {
        // An Agent wrapped directly via `from_runtime` (no session_store
        // handle) should report `Unsupported`, not panic.
        // Building one still needs a real engine Agent, so reuse the defaults
        // path and drop the handle to simulate a manually-injected Agent.
        let tmp = tempfile::tempdir().expect("tempdir");
        let agent = build_test_agent(tmp.path().to_path_buf()).await;
        let bare = Agent::from_runtime_with_config(
            // Reuse the inner engine agent — only the SDK-level session_store
            // handle is what `list_sessions` checks.
            agent.inner.clone(),
            None,
            None,
            None,
            None,
            None,
            None,
            PermissionMode::Default,
        );
        let result = bare.list_sessions().await;
        assert!(matches!(result, Err(SdkError::Unsupported(_))));
        assert!(matches!(
            bare.new_session("missing-model"),
            Err(SdkError::ModelNotConfigured)
        ));
    }
}

#[cfg(test)]
mod reexecute_and_child_approval_tests {
    use super::*;
    use bamboo_agent_core::tools::{
        FunctionCall, Tool, ToolCall, ToolCtx, ToolError, ToolExecutionSessionFlags, ToolOutcome,
    };
    use bamboo_domain::Storage as _;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex as StdMutex;
    use tokio::sync::Notify;

    struct ProjectAssignmentHook {
        reached: Notify,
        resume: Notify,
    }

    fn project_assignment_hooks(
    ) -> &'static StdMutex<std::collections::HashMap<String, Arc<ProjectAssignmentHook>>> {
        static HOOKS: std::sync::OnceLock<
            StdMutex<std::collections::HashMap<String, Arc<ProjectAssignmentHook>>>,
        > = std::sync::OnceLock::new();
        HOOKS.get_or_init(|| StdMutex::new(std::collections::HashMap::new()))
    }

    fn install_project_assignment_hook(session_id: &str) -> Arc<ProjectAssignmentHook> {
        let hook = Arc::new(ProjectAssignmentHook {
            reached: Notify::new(),
            resume: Notify::new(),
        });
        project_assignment_hooks()
            .lock()
            .unwrap()
            .insert(session_id.to_string(), hook.clone());
        hook
    }

    pub(super) async fn pause_project_assignment(session_id: &str) {
        let hook = project_assignment_hooks()
            .lock()
            .unwrap()
            .remove(session_id);
        if let Some(hook) = hook {
            hook.reached.notify_one();
            hook.resume.notified().await;
        }
    }

    /// A tool whose real output is trivially distinguishable from the
    /// synthetic "Selected response: Approve" placeholder `submit_pending_response`
    /// writes, and which counts invocations — so tests can assert it actually ran
    /// (not merely that the metadata marker was consumed).
    struct RealOutputTool {
        calls: AtomicUsize,
        flags: StdMutex<Vec<ToolExecutionSessionFlags>>,
        workspaces: StdMutex<Vec<Option<std::path::PathBuf>>>,
    }

    impl RealOutputTool {
        fn new() -> Self {
            Self {
                calls: AtomicUsize::new(0),
                flags: StdMutex::new(Vec::new()),
                workspaces: StdMutex::new(Vec::new()),
            }
        }
    }

    struct BlockingRealOutputTool {
        calls: AtomicUsize,
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }

    #[async_trait]
    impl Tool for BlockingRealOutputTool {
        fn name(&self) -> &str {
            "real_output_tool"
        }

        fn description(&self) -> &str {
            "test-only approved tool that blocks while ownership is challenged"
        }

        fn parameters_schema(&self) -> serde_json::Value {
            serde_json::json!({ "type": "object", "properties": {} })
        }

        async fn invoke(
            &self,
            _args: serde_json::Value,
            _ctx: ToolCtx,
        ) -> Result<ToolOutcome, ToolError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.entered.notify_one();
            self.release.notified().await;
            Ok(ToolOutcome::Completed(
                bamboo_agent_core::tools::ToolResult::text(true, "BLOCKING REAL OUTPUT"),
            ))
        }
    }

    struct ImmediateDoneProvider;

    struct CountingDoneProvider {
        calls: AtomicUsize,
    }

    #[async_trait]
    impl bamboo_llm::LLMProvider for ImmediateDoneProvider {
        async fn chat_stream(
            &self,
            _messages: &[Message],
            _tools: &[bamboo_agent_core::tools::ToolSchema],
            _max_output_tokens: Option<u32>,
            _model: &str,
        ) -> Result<bamboo_llm::LLMStream, bamboo_llm::LLMError> {
            Ok(Box::pin(futures::stream::iter([
                Ok(bamboo_llm::LLMChunk::Token("done".to_string())),
                Ok(bamboo_llm::LLMChunk::Done),
            ])))
        }
    }

    #[async_trait]
    impl bamboo_llm::LLMProvider for CountingDoneProvider {
        async fn chat_stream(
            &self,
            _messages: &[Message],
            _tools: &[bamboo_agent_core::tools::ToolSchema],
            _max_output_tokens: Option<u32>,
            _model: &str,
        ) -> Result<bamboo_llm::LLMStream, bamboo_llm::LLMError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(Box::pin(futures::stream::iter([
                Ok(bamboo_llm::LLMChunk::Token("done".to_string())),
                Ok(bamboo_llm::LLMChunk::Done),
            ])))
        }
    }

    #[async_trait]
    impl Tool for RealOutputTool {
        fn name(&self) -> &str {
            "real_output_tool"
        }

        fn description(&self) -> &str {
            "test-only tool that returns a distinctive real result"
        }

        fn parameters_schema(&self) -> serde_json::Value {
            serde_json::json!({ "type": "object", "properties": {} })
        }

        async fn invoke(
            &self,
            _args: serde_json::Value,
            ctx: ToolCtx,
        ) -> Result<ToolOutcome, ToolError> {
            let n = self.calls.fetch_add(1, Ordering::SeqCst);
            self.flags.lock().unwrap().push(ToolExecutionSessionFlags {
                bypass_permissions: ctx.bypass_permissions,
                auto_approve_permissions: ctx.auto_approve_permissions,
                plan_read_only: ctx.plan_read_only,
            });
            self.workspaces.lock().unwrap().push(
                ctx.session_id
                    .as_deref()
                    .and_then(bamboo_agent_core::workspace_state::get_workspace),
            );
            Ok(ToolOutcome::Completed(
                bamboo_agent_core::tools::ToolResult::text(true, format!("REAL TOOL OUTPUT #{n}")),
            ))
        }
    }

    async fn build_test_agent_with_tool(
        data_dir: std::path::PathBuf,
        tool: Arc<RealOutputTool>,
    ) -> Agent {
        build_test_agent_with_tool_and_mode(data_dir, tool, None).await
    }

    async fn build_test_agent_with_tool_and_mode(
        data_dir: std::path::PathBuf,
        tool: Arc<RealOutputTool>,
        mode: Option<PermissionMode>,
    ) -> Agent {
        let config_json = r#"{
            "provider": "anthropic",
            "providers": {
                "anthropic": { "api_key": "test-key", "model": "claude-test" }
            }
        }"#;
        std::fs::write(data_dir.join("config.json"), config_json).expect("write config");

        let builder = AgentBuilder::new()
            .model("claude-test")
            .instruction("test agent")
            .tool_shared(tool);
        let builder = match mode {
            Some(PermissionMode::BypassPermissions) => builder.bypass_permissions(),
            Some(mode) => builder.permission_mode(mode),
            None => builder,
        };
        builder
            .with_defaults_for_data_dir(data_dir)
            .await
            .expect("defaults should assemble")
            .build()
            .expect("agent should build")
    }

    /// Seed a session suspended on an approved permission prompt for
    /// `real_output_tool`, matching the shape `check_permissions_for` writes
    /// before pausing: an assistant message carrying the gated tool call, plus
    /// the synthesized `awaiting_permission_approval` tool-result payload.
    fn seed_gated_tool_session(session_id: &str, tool_call_id: &str) -> Session {
        let mut session = Session::new(session_id.to_string(), "claude-test".to_string());
        session.agent_runtime_state = Some(bamboo_domain::AgentRuntimeState::new("test-run"));
        session.add_message(Message::assistant(
            "",
            Some(vec![ToolCall {
                id: tool_call_id.to_string(),
                tool_type: "function".to_string(),
                function: FunctionCall {
                    name: "real_output_tool".to_string(),
                    arguments: "{}".to_string(),
                },
            }]),
        ));
        session.set_pending_question(
            tool_call_id.to_string(),
            "real_output_tool".to_string(),
            "Permission required".to_string(),
            vec!["Approve".to_string(), "Deny".to_string()],
            false,
        );
        session.add_message(Message::tool_result(
            tool_call_id,
            serde_json::json!({
                "status": "awaiting_permission_approval",
                "question": "Permission required",
                "permission_type": "write_file",
                "resource": "/tmp/example.txt",
                "options": ["Approve", "Deny"],
                "allow_custom": false,
            })
            .to_string(),
        ));
        session
    }

    #[tokio::test]
    async fn approve_marks_session_for_reexecution() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let tool = Arc::new(RealOutputTool::new());
        let agent = build_test_agent_with_tool(tmp.path().to_path_buf(), tool).await;

        let session = seed_gated_tool_session("sess-mark", "call-mark-1");
        agent
            .storage()
            .save_session(&session)
            .await
            .expect("seed session");

        let outcome = agent
            .answer("sess-mark", "Approve")
            .await
            .expect("answer should succeed");

        assert_eq!(
            outcome
                .session
                .metadata
                .get(PERMISSION_REEXECUTE_METADATA_KEY)
                .map(String::as_str),
            Some("call-mark-1"),
            "approving a permission prompt must stamp the re-exec marker"
        );
    }

    #[tokio::test]
    async fn deny_does_not_mark_session_for_reexecution() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let tool = Arc::new(RealOutputTool::new());
        let agent = build_test_agent_with_tool(tmp.path().to_path_buf(), tool).await;

        let session = seed_gated_tool_session("sess-deny", "call-deny-1");
        agent
            .storage()
            .save_session(&session)
            .await
            .expect("seed session");

        let outcome = agent
            .answer("sess-deny", "Deny")
            .await
            .expect("answer should succeed");

        assert!(outcome.permission_grants.is_empty());
        assert!(!outcome
            .session
            .metadata
            .contains_key(PERMISSION_REEXECUTE_METADATA_KEY));
        // The tool result stays the synthetic "Selected response: Deny" — the
        // gated tool must NOT have run.
        let tool_message = outcome
            .session
            .messages
            .iter()
            .find(|m| m.tool_call_id.as_deref() == Some("call-deny-1"))
            .expect("tool result message present");
        assert_eq!(tool_message.content, "Selected response: Deny");
    }

    #[tokio::test]
    async fn approve_then_reexecute_runs_real_tool_and_overwrites_placeholder() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let tool = Arc::new(RealOutputTool::new());
        let agent = build_test_agent_with_tool(tmp.path().to_path_buf(), tool.clone()).await;

        let session = seed_gated_tool_session("sess-reexec", "call-reexec-1");
        agent
            .storage()
            .save_session(&session)
            .await
            .expect("seed session");

        let outcome = agent
            .answer("sess-reexec", "Approve")
            .await
            .expect("answer should succeed");
        let mut session = outcome.session;

        // Sanity: before re-execution the tool result is still the synthetic
        // placeholder, and the real tool has not run yet.
        let placeholder = session
            .messages
            .iter()
            .find(|m| m.tool_call_id.as_deref() == Some("call-reexec-1"))
            .expect("tool result message present");
        assert_eq!(placeholder.content, "Selected response: Approve");
        assert_eq!(tool.calls.load(Ordering::SeqCst), 0);

        // Drive the same re-execution step `resume`/`run*` apply internally
        // (via `execute_internal`) at the top of the next execution.
        let (event_tx, mut event_rx) = mpsc::channel::<AgentEvent>(16);
        agent
            .reexecute_approved_tool_if_pending(&mut session, &event_tx)
            .await
            .expect("authoritative posture is available");
        drop(event_tx);

        // The gated tool ran exactly once, and the placeholder is replaced with
        // its real output.
        assert_eq!(tool.calls.load(Ordering::SeqCst), 1);
        let real_result = session
            .messages
            .iter()
            .find(|m| m.tool_call_id.as_deref() == Some("call-reexec-1"))
            .expect("tool result message present");
        assert_eq!(real_result.content, "REAL TOOL OUTPUT #0");
        assert_eq!(real_result.tool_success, Some(true));
        assert!(
            !session
                .metadata
                .contains_key(PERMISSION_REEXECUTE_METADATA_KEY),
            "the marker must be consumed (removed) after re-execution"
        );

        // Lifecycle events (ToolStart-equivalent begin + ToolComplete) were
        // emitted, matching what a normal dispatch would stream.
        let mut saw_tool_complete = false;
        while let Ok(event) = event_rx.try_recv() {
            if let AgentEvent::ToolComplete { tool_call_id, .. } = event {
                assert_eq!(tool_call_id, "call-reexec-1");
                saw_tool_complete = true;
            }
        }
        assert!(saw_tool_complete, "expected a ToolComplete event");

        // Persisted too (best-effort save inside the helper).
        let reloaded = agent
            .storage()
            .load_session("sess-reexec")
            .await
            .expect("load")
            .expect("present");
        let reloaded_result = reloaded
            .messages
            .iter()
            .find(|m| m.tool_call_id.as_deref() == Some("call-reexec-1"))
            .expect("tool result message present");
        assert_eq!(reloaded_result.content, "REAL TOOL OUTPUT #0");
    }

    #[tokio::test]
    async fn normal_run_prepares_project_workspace_before_approved_tool_replay() {
        let data_dir = tempfile::tempdir().expect("SDK data dir");
        let project_path = tempfile::tempdir().expect("SDK Project path");
        let project = bamboo_projects::ProjectStore::open(data_dir.path())
            .expect("Project store")
            .create_with_project_path(
                "Replay Project",
                None,
                project_path.path().to_string_lossy(),
                Vec::new(),
            )
            .expect("Replay Project");
        std::fs::write(
            data_dir.path().join("config.json"),
            r#"{
                "provider": "anthropic",
                "providers": {
                    "anthropic": { "api_key": "test-key", "model": "claude-test" }
                }
            }"#,
        )
        .expect("SDK config");
        let tool = Arc::new(RealOutputTool::new());
        let agent = AgentBuilder::new()
            .provider(Arc::new(ImmediateDoneProvider))
            .model("claude-test")
            .instruction("configured System")
            .project_id(project.id.to_string())
            .tool_shared(tool.clone())
            .with_defaults_for_data_dir(data_dir.path().to_path_buf())
            .await
            .expect("defaults should assemble")
            .build()
            .expect("Project-backed SDK agent");

        let seed = seed_gated_tool_session("sdk-project-replay", "project-replay-call");
        agent
            .storage()
            .save_session(&seed)
            .await
            .expect("seed replay session");
        let outcome = agent
            .answer("sdk-project-replay", "Approve")
            .await
            .expect("approve replay");
        let mut session = outcome.session;
        session.add_message(Message::user("continue after replay"));
        let original_version = session.metadata_version;

        agent
            .run_session(&mut session)
            .await
            .expect("normal run should complete");

        assert_eq!(tool.calls.load(Ordering::SeqCst), 1);
        assert_eq!(session.metadata_version, original_version + 1);
        let reopened = bamboo_storage::SessionStoreV2::new(
            agent
                .session_store
                .as_ref()
                .unwrap()
                .bamboo_home_dir()
                .to_path_buf(),
        )
        .await
        .unwrap();
        let persisted = reopened
            .load_root_authority(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.metadata_version, original_version + 1);
        assert_eq!(persisted.project_id_meta(), session.project_id_meta());
        let canonical = project_path
            .path()
            .canonicalize()
            .expect("canonical Project workspace");
        assert_eq!(
            tool.workspaces.lock().unwrap().as_slice(),
            &[Some(canonical.clone())],
            "approved replay must observe the published Project workspace on its first call"
        );
        assert_eq!(
            session.project_id_meta().as_deref(),
            Some(project.id.as_str())
        );
        assert_eq!(
            session.workspace_path_meta().as_deref(),
            Some(bamboo_config::paths::path_to_display_string(&canonical).as_str())
        );
        assert_eq!(
            session
                .metadata
                .get(bamboo_engine::project_context::WORKSPACE_SOURCE_METADATA_KEY)
                .map(String::as_str),
            Some(bamboo_engine::project_context::WorkspaceSource::ProjectDefault.as_str())
        );
        assert_eq!(
            session
                .metadata
                .get(bamboo_engine::project_context::WORKSPACE_BINDING_STATUS_METADATA_KEY)
                .map(String::as_str),
            Some(bamboo_engine::project_context::WorkspaceBindingStatus::Registered.as_str())
        );
        let systems = session
            .messages
            .iter()
            .filter(|message| matches!(message.role, Role::System))
            .collect::<Vec<_>>();
        assert_eq!(systems.len(), 1);
        assert_eq!(systems[0].content, "configured System");
        assert!(!systems[0]
            .content
            .contains(canonical.to_string_lossy().as_ref()));
        assert!(!systems[0].content.contains("BAMBOO_WORKSPACE_CONTEXT"));
        let snapshot = session
            .prompt_snapshot
            .as_ref()
            .expect("SDK prompt snapshot");
        assert_eq!(snapshot.effective_system_prompt, "configured System");
        let workspace_context = snapshot
            .workspace_context
            .as_deref()
            .expect("typed SDK Workspace context");
        assert!(workspace_context.contains(canonical.to_string_lossy().as_ref()));
        assert!(workspace_context.contains("Workspace source: project_default"));
        assert!(workspace_context.contains("Binding status: registered"));
    }

    async fn root_context_test_agent(
        data_dir: &std::path::Path,
        project_path: &std::path::Path,
    ) -> (Agent, Arc<RealOutputTool>, Arc<CountingDoneProvider>) {
        let project = bamboo_projects::ProjectStore::open(data_dir)
            .unwrap()
            .create_with_project_path(
                "Context fence Project",
                None,
                project_path.to_string_lossy(),
                Vec::new(),
            )
            .unwrap();
        std::fs::write(
            data_dir.join("config.json"),
            r#"{
            "provider":"anthropic",
            "providers":{"anthropic":{"api_key":"test-key","model":"claude-test"}}
        }"#,
        )
        .unwrap();
        let tool = Arc::new(RealOutputTool::new());
        let provider = Arc::new(CountingDoneProvider {
            calls: AtomicUsize::new(0),
        });
        let agent = AgentBuilder::new()
            .provider(provider.clone())
            .model("claude-test")
            .instruction("configured System")
            .project_id(project.id.to_string())
            .tool_shared(tool.clone())
            .with_defaults_for_data_dir(data_dir.to_path_buf())
            .await
            .unwrap()
            .build()
            .unwrap();
        (agent, tool, provider)
    }

    #[tokio::test]
    async fn root_context_fence_sdk_first_project_assignment_rejects_final_store_race() {
        for inherited in [false, true] {
            prove_first_project_assignment_rejects_race(inherited).await;
        }
    }

    async fn prove_first_project_assignment_rejects_race(inherited: bool) {
        let data = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        let (agent, tool, provider) = root_context_test_agent(data.path(), workspace.path()).await;
        let mut session = seed_gated_tool_session("sdk-root-context-race", "context-race-call");
        if inherited {
            session
                .agent_runtime_state
                .get_or_insert_with(|| bamboo_domain::AgentRuntimeState::new("prior-run"))
                .waiting_for_children = Some(bamboo_domain::WaitingForChildrenState::for_children(
                vec!["prior-project-child".into()],
                bamboo_domain::ChildWaitPolicy::All,
                session.created_at,
            ));
        }
        session.metadata.insert(
            PERMISSION_REEXECUTE_METADATA_KEY.to_string(),
            "context-race-call".to_string(),
        );
        agent.storage().save_session(&session).await.unwrap();
        let second = bamboo_storage::SessionStoreV2::new(data.path().to_path_buf())
            .await
            .unwrap();
        let before = serde_json::to_vec(&session).unwrap();
        let session_path = data
            .path()
            .join("sessions")
            .join(&session.id)
            .join("session.json");
        let before_history = std::fs::read(&session_path).unwrap();
        let before_workspace = bamboo_agent_core::workspace_state::get_workspace(&session.id);
        let hook = install_project_assignment_hook(&session.id);
        let mut winner = session.clone();
        winner.set_project_id_meta("competing-project");
        winner.metadata_version += 1;
        let (tx, mut rx) = mpsc::channel(16);
        let run = agent.execute_internal(&mut session, tx, CancellationToken::new(), None);
        let compete = async {
            tokio::time::timeout(std::time::Duration::from_secs(5), hook.reached.notified())
                .await
                .unwrap();
            second.save_runtime_state(&winner).await.unwrap();
            hook.resume.notify_one();
        };
        let (result, ()) = tokio::join!(run, compete);
        let error = result.expect_err("final V2 writer must reject the competing assignment");
        assert!(
            matches!(error, AgentError::ProjectContext(ref message) if message.contains("authority conflict")),
            "{error}"
        );
        assert_eq!(serde_json::to_vec(&session).unwrap(), before);
        assert_eq!(std::fs::read(&session_path).unwrap(), before_history);
        assert_eq!(
            bamboo_agent_core::workspace_state::get_workspace(&session.id),
            before_workspace
        );
        assert_eq!(tool.calls.load(Ordering::SeqCst), 0);
        assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
        assert!(rx.try_recv().is_err());
        let persisted = second
            .load_root_authority(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.project_id_meta(), winner.project_id_meta());
        assert_eq!(persisted.metadata_version, winner.metadata_version);
    }

    #[tokio::test]
    async fn root_context_fence_sdk_first_project_assignment_uses_canonical_root_with_stale_index()
    {
        let data = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        let (agent, _, _) = root_context_test_agent(data.path(), workspace.path()).await;
        let second = bamboo_storage::SessionStoreV2::new(data.path().to_path_buf())
            .await
            .unwrap();
        let mut session = Session::new("sdk-root-context-stale-index", "claude-test");
        session.add_message(Message::user("continue"));
        second.save_session(&session).await.unwrap();
        let error = agent
            .storage()
            .load_session(&session.id)
            .await
            .expect_err("stale SDK index must not report a canonical Root as absent");
        assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock);
        assert!(error
            .get_ref()
            .is_some_and(|cause| cause.is::<SessionAuthorityConflict>()));
        assert!(error
            .to_string()
            .contains("Root index is missing while canonical files require recovery"));
        agent.run_session(&mut session).await.unwrap();
        let persisted = second
            .load_root_authority(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.metadata_version, 1);
        assert_eq!(
            persisted.project_id_meta().as_deref(),
            agent.project_id.as_ref().map(|id| id.as_str())
        );
        assert_eq!(session.metadata_version, 1);

        let mut unsaved = Session::new("sdk-root-context-new", "claude-test");
        unsaved.add_message(Message::user("first run"));
        agent.run_session(&mut unsaved).await.unwrap();
        assert_eq!(
            unsaved.metadata_version, 0,
            "new sessions retain the initial revision"
        );
        let persisted = second
            .load_root_authority(&unsaved.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.metadata_version, 0);
        assert_eq!(persisted.project_id_meta(), unsaved.project_id_meta());
    }

    #[tokio::test]
    async fn root_context_fence_sdk_first_project_assignment_overflow_preserves_retry_state() {
        let data = tempfile::tempdir().unwrap();
        let workspace = tempfile::tempdir().unwrap();
        let (agent, tool, provider) = root_context_test_agent(data.path(), workspace.path()).await;
        let mut session = seed_gated_tool_session("sdk-root-context-overflow", "overflow-call");
        session.metadata_version = u64::MAX;
        session.metadata.insert(
            PERMISSION_REEXECUTE_METADATA_KEY.to_string(),
            "overflow-call".to_string(),
        );
        agent.storage().save_session(&session).await.unwrap();
        let before = serde_json::to_vec(&session).unwrap();
        let (tx, mut rx) = mpsc::channel(16);
        let error = agent
            .execute_internal(&mut session, tx, CancellationToken::new(), None)
            .await
            .unwrap_err();
        assert!(
            matches!(error, AgentError::ProjectContext(ref message) if message.contains("revision cannot advance"))
        );
        assert_eq!(serde_json::to_vec(&session).unwrap(), before);
        let persisted = agent
            .storage()
            .load_session(&session.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            serde_json::to_value(&persisted).unwrap(),
            serde_json::from_slice::<serde_json::Value>(&before).unwrap()
        );
        assert_eq!(tool.calls.load(Ordering::SeqCst), 0);
        assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn normal_run_recovers_serialized_legacy_workspace_before_replay_and_replaces_system() {
        let data_dir = tempfile::tempdir().expect("SDK data dir");
        let legacy_workspace = tempfile::tempdir().expect("legacy SDK Workspace");
        let canonical = legacy_workspace
            .path()
            .canonicalize()
            .expect("canonical legacy Workspace");
        let display = bamboo_config::paths::path_to_display_string(&canonical);
        std::fs::write(
            data_dir.path().join("config.json"),
            r#"{
                "provider": "anthropic",
                "providers": {
                    "anthropic": { "api_key": "test-key", "model": "claude-test" }
                }
            }"#,
        )
        .expect("SDK config");
        let tool = Arc::new(RealOutputTool::new());
        let agent = AgentBuilder::new()
            .provider(Arc::new(ImmediateDoneProvider))
            .model("claude-test")
            .instruction("configured System")
            .tool_shared(tool.clone())
            .with_defaults_for_data_dir(data_dir.path().to_path_buf())
            .await
            .expect("defaults should assemble")
            .build()
            .expect("SDK agent");

        let mut legacy = seed_gated_tool_session("sdk-legacy-replay", "legacy-replay-call");
        legacy.messages.insert(
            0,
            Message::system(
                bamboo_engine::runtime::context::build_workspace_prompt_context(&display)
                    .expect("legacy Workspace marker"),
            ),
        );
        assert!(legacy.workspace_path_meta().is_none());
        let serialized = serde_json::to_vec(&legacy).expect("serialize legacy SDK session");
        let legacy: Session =
            serde_json::from_slice(&serialized).expect("deserialize legacy SDK session");
        agent
            .storage()
            .save_session(&legacy)
            .await
            .expect("seed serialized legacy session");
        let outcome = agent
            .answer("sdk-legacy-replay", "Approve")
            .await
            .expect("approve legacy replay");
        let mut session = outcome.session;
        session.add_message(Message::user("continue after legacy replay"));

        agent
            .run_session(&mut session)
            .await
            .expect("normal legacy run should complete");

        assert_eq!(tool.calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            tool.workspaces.lock().unwrap().as_slice(),
            &[Some(canonical.clone())],
            "legacy Workspace must be published before the approved tool is replayed"
        );
        assert_eq!(
            session.workspace_path_meta().as_deref(),
            Some(display.as_str())
        );
        assert_eq!(
            session
                .metadata
                .get(bamboo_engine::project_context::WORKSPACE_SOURCE_METADATA_KEY)
                .map(String::as_str),
            Some(bamboo_engine::project_context::WorkspaceSource::Session.as_str())
        );
        assert_eq!(
            session
                .metadata
                .get(bamboo_engine::project_context::WORKSPACE_BINDING_STATUS_METADATA_KEY)
                .map(String::as_str),
            Some(bamboo_engine::project_context::WorkspaceBindingStatus::Unregistered.as_str())
        );
        let systems = session
            .messages
            .iter()
            .filter(|message| matches!(message.role, Role::System))
            .collect::<Vec<_>>();
        assert_eq!(systems.len(), 1);
        assert_eq!(systems[0].content, "configured System");
        assert!(!systems[0].content.contains(&display));
        assert!(!systems[0].content.contains("BAMBOO_WORKSPACE_CONTEXT"));
        let snapshot = session
            .prompt_snapshot
            .as_ref()
            .expect("SDK prompt snapshot");
        assert_eq!(snapshot.effective_system_prompt, "configured System");
        assert!(snapshot
            .workspace_context
            .as_deref()
            .is_some_and(|context| context.contains(&display)));
    }

    #[tokio::test]
    async fn missing_project_resolver_stops_sdk_before_replay_system_replacement_or_provider() {
        let data_dir = tempfile::tempdir().expect("manual SDK data dir");
        let legacy_workspace = tempfile::tempdir().expect("retryable legacy Workspace");
        let legacy_display = bamboo_config::paths::path_to_display_string(legacy_workspace.path());
        let store = Arc::new(
            bamboo_storage::SessionStoreV2::new(data_dir.path().join("sessions"))
                .await
                .expect("session store"),
        );
        let persistence: Arc<dyn bamboo_domain::RuntimeSessionPersistence> =
            Arc::new(bamboo_storage::LockedSessionStore::new(store.clone()));
        let metrics = bamboo_metrics::MetricsCollector::spawn(
            Arc::new(bamboo_metrics::SqliteMetricsStorage::new(
                data_dir.path().join("metrics.db"),
            )),
            7,
        );
        let tool = Arc::new(RealOutputTool::new());
        let registry = bamboo_tools::ToolRegistry::new();
        registry
            .register_shared(tool.clone())
            .expect("register replay tool");
        let provider = Arc::new(CountingDoneProvider {
            calls: AtomicUsize::new(0),
        });
        let runtime = bamboo_engine::Agent::builder()
            .storage(store.clone())
            .persistence(persistence)
            .attachment_reader(store.clone())
            .skill_manager(Arc::new(bamboo_skills::SkillManager::new()))
            .metrics_collector(metrics)
            .config(Arc::new(tokio::sync::RwLock::new(
                bamboo_llm::Config::default(),
            )))
            .provider(provider.clone())
            .default_tools(Arc::new(bamboo_tools::BuiltinToolExecutor::with_registry(
                registry,
            )))
            .build()
            .expect("manual runtime without Project resolver");
        let agent = Agent::from_runtime_with_config(
            runtime,
            Some("configured System".to_string()),
            Some("configured-model".to_string()),
            None,
            None,
            None,
            None,
            PermissionMode::Default,
        );

        let mut session = seed_gated_tool_session("sdk-missing-resolver", "missing-resolver-call");
        let legacy_block =
            bamboo_engine::runtime::context::build_workspace_prompt_context(&legacy_display)
                .expect("retryable legacy Workspace marker");
        session.messages.insert(
            0,
            Message::system(format!("caller System\n\n{legacy_block}")),
        );
        session.set_project_id_meta("project-missing-resolver");
        session.metadata.insert(
            PERMISSION_REEXECUTE_METADATA_KEY.to_string(),
            "missing-resolver-call".to_string(),
        );
        session.prompt_snapshot = Some(
            serde_json::from_value(serde_json::json!({
                "base_system_prompt": "stale SDK snapshot",
                "effective_system_prompt": "stale SDK snapshot"
            }))
            .expect("synthetic stale SDK prompt snapshot"),
        );
        agent
            .storage()
            .save_session(&session)
            .await
            .expect("seed assigned replay session");
        let before = serde_json::to_vec(&session).expect("serialize retryable SDK session");
        let (event_tx, mut event_rx) = mpsc::channel(16);

        let error = agent
            .execute_internal(&mut session, event_tx, CancellationToken::new(), None)
            .await
            .expect_err("assigned SDK session must fail without Project resolver");

        assert!(matches!(error, AgentError::ProjectContext(_)));
        assert_eq!(tool.calls.load(Ordering::SeqCst), 0);
        assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
        assert!(
            event_rx.try_recv().is_err(),
            "prep failure must emit no events"
        );
        assert_eq!(
            serde_json::to_vec(&session).expect("serialize failed SDK session"),
            before,
            "missing resolver must preserve the full serialized retry state"
        );
        assert!(session.messages[0].content.contains(&legacy_display));
        assert!(session.messages[0]
            .content
            .contains("BAMBOO_WORKSPACE_CONTEXT"));
        assert_eq!(
            session
                .metadata
                .get(PERMISSION_REEXECUTE_METADATA_KEY)
                .map(String::as_str),
            Some("missing-resolver-call"),
            "approval replay marker must remain retryable"
        );
    }

    #[tokio::test]
    async fn latest_plan_consumes_stale_marker_without_tool_start_or_invocation() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let tool = Arc::new(RealOutputTool::new());
        let agent = build_test_agent_with_tool(tmp.path().to_path_buf(), tool.clone()).await;
        let mut session = seed_gated_tool_session("sdk-plan-replay", "plan-call");
        session.metadata.insert(
            PERMISSION_REEXECUTE_METADATA_KEY.to_string(),
            "plan-call".to_string(),
        );

        let mut latest = session.clone();
        let plan_state: bamboo_domain::PlanModeState = serde_json::from_value(serde_json::json!({
            "entered_at": "2026-07-31T00:00:00Z",
            "pre_permission_mode": "default",
            "status": "exploring"
        }))
        .expect("valid plan state");
        latest.agent_runtime_state.as_mut().unwrap().plan_mode = Some(plan_state);
        agent
            .storage()
            .save_session(&latest)
            .await
            .expect("persist latest Plan posture");

        let (event_tx, mut event_rx) = mpsc::channel::<AgentEvent>(16);
        agent
            .reexecute_approved_tool_if_pending(&mut session, &event_tx)
            .await
            .expect("latest Plan is a handled replay denial");
        drop(event_tx);

        assert_eq!(tool.calls.load(Ordering::SeqCst), 0);
        assert!(
            event_rx.try_recv().is_err(),
            "Plan denial emits no ToolStart"
        );
        assert!(!session
            .metadata
            .contains_key(PERMISSION_REEXECUTE_METADATA_KEY));
        let blocked = session
            .messages
            .iter()
            .find(|message| message.tool_call_id.as_deref() == Some("plan-call"))
            .expect("blocked result remains in history");
        assert_eq!(blocked.tool_success, Some(false));
        assert!(blocked.content.contains("Plan mode blocked"));
        assert!(session
            .agent_runtime_state
            .as_ref()
            .is_some_and(|runtime| runtime.plan_mode.is_some()));
    }

    #[tokio::test]
    async fn missing_authoritative_posture_retains_marker_and_aborts_replay() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let tool = Arc::new(RealOutputTool::new());
        let agent = build_test_agent_with_tool(tmp.path().to_path_buf(), tool.clone()).await;
        let mut session = seed_gated_tool_session("sdk-missing-replay", "missing-call");
        session.metadata.insert(
            PERMISSION_REEXECUTE_METADATA_KEY.to_string(),
            "missing-call".to_string(),
        );

        let (event_tx, mut event_rx) = mpsc::channel::<AgentEvent>(16);
        let error = agent
            .reexecute_approved_tool_if_pending(&mut session, &event_tx)
            .await
            .expect_err("missing durable posture must abort resume");
        drop(event_tx);

        assert!(error.to_string().contains("session missing"));
        assert_eq!(tool.calls.load(Ordering::SeqCst), 0);
        assert!(
            event_rx.try_recv().is_err(),
            "failed refresh emits no events"
        );
        assert_eq!(
            session
                .metadata
                .get(PERMISSION_REEXECUTE_METADATA_KEY)
                .map(String::as_str),
            Some("missing-call"),
            "storage failure keeps the approval marker retryable"
        );
    }

    #[tokio::test]
    async fn configured_auto_and_explicit_bypass_reach_real_replay_context() {
        for (mode, expected) in [
            (
                PermissionMode::Auto,
                ToolExecutionSessionFlags {
                    bypass_permissions: false,
                    auto_approve_permissions: true,
                    plan_read_only: false,
                },
            ),
            (
                PermissionMode::BypassPermissions,
                ToolExecutionSessionFlags {
                    bypass_permissions: true,
                    auto_approve_permissions: false,
                    plan_read_only: false,
                },
            ),
        ] {
            let tmp = tempfile::tempdir().expect("tempdir");
            let tool = Arc::new(RealOutputTool::new());
            let agent = build_test_agent_with_tool_and_mode(
                tmp.path().to_path_buf(),
                tool.clone(),
                Some(mode),
            )
            .await;
            let mut session = seed_gated_tool_session("sdk-flags-replay", "flags-call");
            session.metadata.insert(
                PERMISSION_REEXECUTE_METADATA_KEY.to_string(),
                "flags-call".to_string(),
            );
            agent.storage().save_session(&session).await.unwrap();

            let (event_tx, _event_rx) = mpsc::channel::<AgentEvent>(16);
            agent
                .reexecute_approved_tool_if_pending(&mut session, &event_tx)
                .await
                .expect("configured replay should execute");

            assert_eq!(*tool.flags.lock().unwrap(), vec![expected]);
        }
    }

    #[tokio::test]
    async fn rejected_clone_never_enters_approved_mutating_tool_replay() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let config_json = r#"{
            "provider": "anthropic",
            "providers": {
                "anthropic": { "api_key": "test-key", "model": "claude-test" }
            }
        }"#;
        std::fs::write(tmp.path().join("config.json"), config_json).expect("write config");

        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let tool = Arc::new(BlockingRealOutputTool {
            calls: AtomicUsize::new(0),
            entered: entered.clone(),
            release: release.clone(),
        });
        let router = bamboo_engine::SessionActivationRouter::new();
        let agent = AgentBuilder::new()
            .model("claude-test")
            .instruction("test agent")
            .provider(Arc::new(ImmediateDoneProvider))
            .tool_shared(tool.clone())
            .session_delivery(router)
            .with_defaults_for_data_dir(tmp.path().to_path_buf())
            .await
            .expect("defaults should assemble")
            .build()
            .expect("agent should build");

        let mut first_session = seed_gated_tool_session("approved-replay-owner", "approved-call");
        first_session.metadata.insert(
            PERMISSION_REEXECUTE_METADATA_KEY.to_string(),
            "approved-call".to_string(),
        );
        first_session.add_message(Message::user("continue after approval"));
        agent
            .storage()
            .save_session(&first_session)
            .await
            .expect("seed approved session");
        let mut rejected_session = first_session.clone();

        let first_agent = agent.clone();
        let first = tokio::spawn(async move { first_agent.run_session(&mut first_session).await });
        tokio::time::timeout(std::time::Duration::from_secs(5), entered.notified())
            .await
            .expect("first owner must enter approved tool replay");

        let collision = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            agent.run_session(&mut rejected_session),
        )
        .await
        .expect("rejected clone must fail promptly")
        .expect_err("a second logical-session owner must collide");
        assert!(
            collision
                .to_string()
                .contains("session activation owner collision"),
            "unexpected collision error: {collision}"
        );
        assert_eq!(
            tool.calls.load(Ordering::SeqCst),
            1,
            "the rejected clone must collide before entering a mutating tool"
        );

        release.notify_one();
        tokio::time::timeout(std::time::Duration::from_secs(5), first)
            .await
            .expect("first owner must finish")
            .expect("first owner task must not panic")
            .expect("first owner execution must succeed");
        assert_eq!(tool.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn counted_recovery_refusal_precedes_sdk_approved_tool_replay() {
        for status in ["running", "finalizing", "failed"] {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(
                dir.path().join("config.json"),
                r#"{
                "provider":"anthropic",
                "providers":{"anthropic":{"api_key":"test-key","model":"claude-test"}}
            }"#,
            )
            .unwrap();
            let tool = Arc::new(RealOutputTool::new());
            let provider = Arc::new(CountingDoneProvider {
                calls: AtomicUsize::new(0),
            });
            let agent = AgentBuilder::new()
                .model("claude-test")
                .instruction("must not replace the rejected System")
                .provider(provider.clone())
                .tool_shared(tool.clone())
                .session_delivery(bamboo_engine::SessionActivationRouter::new())
                .with_defaults_for_data_dir(dir.path().to_path_buf())
                .await
                .unwrap()
                .build()
                .unwrap();
            let mut session = seed_gated_tool_session("counted-sdk-recovery", "approved-call");
            session.metadata.insert(
                PERMISSION_REEXECUTE_METADATA_KEY.into(),
                "approved-call".into(),
            );
            session.add_message(Message::user("unreplayed approval"));
            session.metadata.insert("runtime.counted_loop".into(), serde_json::json!({
                "schema_version":1, "generation":"00000000-0000-4000-8000-000000000001",
                "revision":4, "objective_revision":1, "owner_execution_id":"old-owner",
                "objective":"bounded fixture", "max_iterations":if status=="failed" {3} else {1}, "max_total_rounds":if status=="failed" {4} else {2},
                "iterations_started":if status=="failed" {3} else {1},
                "iterations_completed":if status=="failed" {2} else if status=="finalizing" {1} else {0},
                "rounds_started":if status=="failed" {3} else {1}, "status":status
            }).to_string());
            let runtime = session.agent_runtime_state.as_mut().unwrap();
            runtime.execution_id = Some("old-owner".into());
            runtime.status = if status == "failed" {
                bamboo_domain::AgentStatusState::Failed
            } else {
                bamboo_domain::AgentStatusState::Running
            };
            if status == "failed" {
                let mut pending = Message::user("bounded fixture");
                pending.metadata = Some(serde_json::json!({
                    "runtime_kind":"counted_loop_iteration",
                    "loop_generation":"00000000-0000-4000-8000-000000000001",
                    "objective_revision":1, "iteration":3
                }));
                session.add_message(pending);
            }
            agent.storage().save_session(&session).await.unwrap();
            let original_messages = session.messages.clone();
            let error = agent.run_session(&mut session).await.unwrap_err();
            assert!(error.to_string().contains("recovery unsupported"));
            assert_eq!(tool.calls.load(Ordering::SeqCst), 0);
            assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
            assert_eq!(
                serde_json::to_value(&session.messages).unwrap(),
                serde_json::to_value(&original_messages).unwrap()
            );
            let durable = agent
                .storage()
                .load_session(&session.id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                serde_json::to_value(&durable.messages).unwrap(),
                serde_json::to_value(&original_messages).unwrap()
            );
            assert_eq!(
                durable
                    .metadata
                    .get(PERMISSION_REEXECUTE_METADATA_KEY)
                    .map(String::as_str),
                Some("approved-call")
            );
            assert_eq!(
                durable.agent_runtime_state.unwrap().status,
                bamboo_domain::AgentStatusState::Failed
            );
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(
                    &durable.metadata["runtime.counted_loop"]
                )
                .unwrap()["status"],
                if status == "failed" {
                    "failed"
                } else {
                    "recovery_unsupported"
                }
            );
        }
    }

    #[tokio::test]
    async fn reexecute_is_noop_without_pending_marker() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let tool = Arc::new(RealOutputTool::new());
        let agent = build_test_agent_with_tool(tmp.path().to_path_buf(), tool.clone()).await;

        let mut session = Session::new("sess-noop".to_string(), "claude-test".to_string());
        session.add_message(Message::user("hi"));

        let (event_tx, _event_rx) = mpsc::channel::<AgentEvent>(16);
        agent
            .reexecute_approved_tool_if_pending(&mut session, &event_tx)
            .await
            .expect("missing marker is a no-op");

        assert_eq!(tool.calls.load(Ordering::SeqCst), 0);
        assert_eq!(session.messages.len(), 1);
    }

    #[tokio::test]
    async fn reexecute_warns_and_clears_marker_when_tool_call_missing() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let tool = Arc::new(RealOutputTool::new());
        let agent = build_test_agent_with_tool(tmp.path().to_path_buf(), tool.clone()).await;

        let mut session = Session::new("sess-missing".to_string(), "claude-test".to_string());
        // Marker set, but no matching tool_calls entry exists in history.
        session.metadata.insert(
            PERMISSION_REEXECUTE_METADATA_KEY.to_string(),
            "ghost-call".to_string(),
        );

        let (event_tx, mut event_rx) = mpsc::channel::<AgentEvent>(16);
        agent
            .reexecute_approved_tool_if_pending(&mut session, &event_tx)
            .await
            .expect("missing tool call clears the marker without replay");
        drop(event_tx);

        assert_eq!(tool.calls.load(Ordering::SeqCst), 0);
        assert!(event_rx.try_recv().is_err(), "no events should be emitted");
        assert!(
            !session
                .metadata
                .contains_key(PERMISSION_REEXECUTE_METADATA_KEY),
            "the marker is removed even when the tool call can't be found, so a \
             missing/pruned call can't wedge every future execution"
        );
    }

    #[tokio::test]
    async fn answer_child_approval_delivers_only_genuinely_pending_requests() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let tool = Arc::new(RealOutputTool::new());
        let agent = build_test_agent_with_tool(tmp.path().to_path_buf(), tool).await;

        // Unregistered pair: rejected, mirroring an unmatched HTTP POST.
        assert!(!agent.answer_child_approval("child-x", "req-unknown", true));

        // A live child connection (as the actor adapter registers for the
        // duration of a running child) plus the pending-approval marker it
        // records just before surfacing `ChildApprovalRequested` — both are
        // process-global engine state, set up here exactly as
        // `external_agents::actor_adapter::drive` would.
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let _live_guard = bamboo_engine::external_agents::live::register("child-x", tx, 0, None);
        let (approval_event_tx, _approval_event_rx) = tokio::sync::mpsc::channel(4);
        bamboo_engine::external_agents::live::observe_pending_approval(
            bamboo_engine::external_agents::live::PendingApprovalObservation {
                registry: None,
                parent_session_id: "parent-x",
                child_id: "child-x",
                child_attempt: 0,
                request_id: "req-1",
                tool_name: "shell",
                permission: "execute",
                resource: "cargo test",
                event_tx: approval_event_tx,
            },
        );

        assert!(agent.answer_child_approval("child-x", "req-1", true));
        match rx.try_recv() {
            Ok(bamboo_subagent::proto::ParentFrame::ApprovalReply { id, approved }) => {
                assert_eq!(id, "req-1");
                assert!(approved);
            }
            other => panic!("expected an ApprovalReply frame, got {other:?}"),
        }

        // One-shot: a replay of the same request_id is rejected.
        assert!(!agent.answer_child_approval("child-x", "req-1", true));
    }

    #[tokio::test]
    async fn execution_input_answer_and_resume_replays_real_tool_with_absent_observation() {
        let tmp = tempfile::tempdir().unwrap();
        std::fs::write(tmp.path().join("config.json"),r#"{"provider":"anthropic","providers":{"anthropic":{"api_key":"fixture","model":"claude-test"}}}"#).unwrap();
        let tool = Arc::new(RealOutputTool::new());
        let agent = Agent::builder()
            .provider(Arc::new(ImmediateDoneProvider))
            .tool_shared(tool.clone())
            .model("claude-test")
            .instruction("existing replay parity")
            .with_defaults_for_data_dir(tmp.path().into())
            .await
            .unwrap()
            .build()
            .unwrap();
        let id = "execution-input-answer-resume";
        let session = seed_gated_tool_session(id, "answer-replay-call");
        agent.storage().save_session(&session).await.unwrap();
        constructor_parity_tests::watch_inputs(id);
        let mut rx = agent.answer_and_resume_stream(id, "Approve").await.unwrap();
        while let Some(event) = rx.recv().await {
            assert!(!matches!(event, AgentEvent::Error { .. }), "{event:?}");
        }
        assert_eq!(
            tool.calls.load(Ordering::SeqCst),
            1,
            "one real approved replay before the canonical execution"
        );
        assert_eq!(
            constructor_parity_tests::take_inputs(id),
            vec![None],
            "answer/replay/resume is not a freshly appended User observation"
        );
        let stored = agent.storage().load_session(id).await.unwrap().unwrap();
        let tool_result = stored
            .messages
            .iter()
            .find(|m| m.tool_call_id.as_deref() == Some("answer-replay-call"))
            .unwrap();
        assert_eq!(tool_result.content, "REAL TOOL OUTPUT #0");
        assert_eq!(tool_result.tool_success, Some(true));
    }
}

#[cfg(test)]
mod constructor_parity_tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Mutex,
    };

    #[derive(Default)]
    struct RecordingProvider(Mutex<Vec<Vec<Message>>>);

    type InputSnapshot = Option<Vec<(String, Option<bamboo_domain::SessionSkillRequest>)>>;
    fn input_taps() -> &'static Mutex<std::collections::HashMap<String, Vec<InputSnapshot>>> {
        static TAPS: std::sync::OnceLock<
            Mutex<std::collections::HashMap<String, Vec<InputSnapshot>>>,
        > = std::sync::OnceLock::new();
        TAPS.get_or_init(Mutex::default)
    }
    pub(super) fn watch_inputs(id: &str) {
        input_taps().lock().unwrap().insert(id.into(), Vec::new());
    }
    pub(super) fn take_inputs(id: &str) -> Vec<InputSnapshot> {
        input_taps().lock().unwrap().remove(id).unwrap()
    }
    pub(super) fn observe_inputs(
        id: &str,
        inputs: Option<&bamboo_engine::config::UntrustedExecutionInputs>,
    ) {
        let mut taps = input_taps().lock().unwrap();
        if let Some(entries) = taps.get_mut(id) {
            entries.push(inputs.map(|inputs| {
                inputs
                    .observations()
                    .iter()
                    .map(|item| (item.input_id().into(), item.request().cloned()))
                    .collect()
            }));
        }
    }

    #[async_trait]
    impl LLMProvider for RecordingProvider {
        async fn chat_stream(
            &self,
            messages: &[Message],
            _tools: &[bamboo_agent_core::tools::ToolSchema],
            _max_output_tokens: Option<u32>,
            _model: &str,
        ) -> Result<bamboo_llm::LLMStream, bamboo_llm::LLMError> {
            self.0.lock().unwrap().push(messages.to_vec());
            Ok(Box::pin(futures::stream::iter([
                Ok(bamboo_llm::LLMChunk::Token(
                    "constructor parity done".into(),
                )),
                Ok(bamboo_llm::LLMChunk::Done),
            ])))
        }
    }

    async fn agent(root: &std::path::Path, provider: Arc<dyn LLMProvider>) -> Agent {
        std::fs::write(root.join("config.json"), r#"{"provider":"anthropic","providers":{"anthropic":{"api_key":"fixture","model":"claude-test"}}}"#).unwrap();
        Agent::builder()
            .provider(provider)
            .session_delivery(bamboo_engine::SessionActivationRouter::new())
            .model("claude-test")
            .instruction("constructor fixture")
            .test_memory_store(bamboo_memory::memory_store::MemoryStore::new(
                root.join("jiandu"),
            ))
            .with_defaults_for_data_dir(root.into())
            .await
            .unwrap()
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn sdk_provider_defers_fresh_child_outcomes_at_the_admission_boundary() {
        struct ManualActivation;

        #[async_trait]
        impl bamboo_engine::SessionActivationSpawner for ManualActivation {
            async fn reserve_activation(
                &self,
                _target_session_id: &str,
                _inbox_generation: u64,
            ) -> Result<bamboo_engine::SessionActivationReserveOutcome, SessionActivationError>
            {
                // This caller drives both boundaries through the public SDK.
                Ok(bamboo_engine::SessionActivationReserveOutcome::NoWork)
            }
        }

        let home = tempfile::tempdir().unwrap();
        std::fs::write(
            home.path().join("config.json"),
            r#"{"provider":"anthropic","providers":{"anthropic":{"api_key":"fixture","model":"claude-test"}}}"#,
        )
        .unwrap();
        let provider = Arc::new(RecordingProvider::default());
        let router = bamboo_engine::SessionActivationRouter::new();
        router.set_spawner(Arc::new(ManualActivation)).await;
        let limit = 8 * 1024;
        let agent = Agent::builder()
            .provider(provider.clone())
            .session_delivery_with_limits(
                router,
                SessionInboxLimits {
                    max_payload_bytes: limit,
                    ..SessionInboxLimits::default()
                },
            )
            .model("claude-test")
            .no_tools()
            .test_memory_store(bamboo_memory::memory_store::MemoryStore::new(
                home.path().join("jiandu"),
            ))
            .with_defaults_for_data_dir(home.path().into())
            .await
            .unwrap()
            .build()
            .unwrap();
        let session_id = "sdk-child-outcome-budget";
        let mut session = agent.new_session(session_id).unwrap();
        session.add_message(Message::user("Summarize the completed tasks."));
        agent.storage().save_session(&session).await.unwrap();

        let outcome = |child_id: &str, result: String| SessionMessageEnvelope {
            id: SessionMessageId::new(),
            source: SessionMessageSource::Runtime {
                subsystem: "child_completion_coordinator".into(),
            },
            target_session_id: session_id.into(),
            kind: SessionMessageKind::ChildOutcome,
            body: SessionMessageBody::ChildOutcome(SessionChildOutcome {
                child_session_id: child_id.into(),
                status: "completed".into(),
                result: Some(result.clone()),
                error: None,
                provider_message: Some(SessionProviderMessage {
                    content: SessionMessageContent {
                        text: result,
                        parts: Vec::new(),
                        skill_request: None,
                    },
                    metadata: Default::default(),
                    never_compress: false,
                }),
            }),
            created_at: session.created_at,
            thread_id: None,
            in_reply_to: None,
            attempt: None,
            correlation_id: Some(format!("child_completion:{child_id}")),
        };
        let replay = outcome("recovered-child", "old result ".repeat(150));
        let first = outcome("first-child", "first result ".repeat(115));
        let input =
            SessionMessageEnvelope::user_input(session_id, "ordinary direction ".repeat(150));
        let second = outcome("second-child", "second result ".repeat(107));
        let deferred = outcome("deferred-child", "deferred result ".repeat(94));
        let tail = outcome("later-child", "small result".into());
        let size = |envelope: &SessionMessageEnvelope| serde_json::to_vec(envelope).unwrap().len();
        let first_outcomes = size(&first) + size(&second);
        assert!(first_outcomes + size(&tail) <= limit);
        for envelope in [&replay, &input, &deferred] {
            assert!(first_outcomes + size(envelope) > limit);
        }

        let queued = [&replay, &first, &input, &second, &deferred, &tail];
        let messenger = agent.session_messenger().unwrap();
        let inbox = messenger.inbox();
        let mut generations = Vec::new();
        for envelope in queued {
            let policy = if envelope.kind == SessionMessageKind::ChildOutcome {
                SessionActivationPolicy::RespectSpecificWait
            } else {
                SessionActivationPolicy::InterruptSpecificWait
            };
            let admission = messenger
                .admit_with_activation_intent(envelope.clone(), policy, None)
                .await
                .unwrap();
            generations.push(admission.delivery.generation);
        }
        // Recreate the persisted transcript and cursor before the exact ACK.
        session.add_message(replay.to_provider_message().unwrap());
        session
            .session_inbox_admission_mut()
            .record(replay.id.clone(), generations[0]);
        agent.storage().save_session(&session).await.unwrap();
        assert!(!inbox.was_admitted(session_id, &replay.id).await.unwrap());

        let visible_ids = |request: usize| {
            provider.0.lock().unwrap()[request]
                .iter()
                .filter(|message| queued.iter().any(|item| message.id == item.id.as_str()))
                .map(|message| message.id.clone())
                .collect::<Vec<_>>()
        };
        agent.run_session(&mut session).await.unwrap();
        assert_eq!(provider.0.lock().unwrap().len(), 1);
        assert_eq!(
            visible_ids(0),
            [&replay, &first, &input, &second].map(|item| item.id.to_string())
        );
        let snapshot = agent
            .storage()
            .load_session(session_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            snapshot
                .session_inbox_admission()
                .unwrap()
                .last_admitted_sequence,
            generations[3]
        );
        assert!(inbox.was_admitted(session_id, &replay.id).await.unwrap());
        let backlog = inbox.inspect(session_id).await.unwrap();
        assert_eq!(backlog.pending + backlog.claimed, 2);
        assert_eq!(backlog.oldest_generation, Some(generations[4]));
        assert!(backlog.activation_pending());
        for item in [&deferred, &tail] {
            assert!(!inbox.was_admitted(session_id, &item.id).await.unwrap());
            assert!(snapshot
                .messages
                .iter()
                .all(|message| message.id != item.id.as_str()));
        }

        agent
            .run(&mut session, "Continue with the remaining results.")
            .await
            .unwrap();
        assert_eq!(provider.0.lock().unwrap().len(), 2);
        assert_eq!(visible_ids(1), queued.map(|item| item.id.to_string()));
        let snapshot = agent
            .storage()
            .load_session(session_id)
            .await
            .unwrap()
            .unwrap();
        let backlog = inbox.inspect(session_id).await.unwrap();
        assert_eq!(backlog.pending + backlog.claimed, 0);
        for item in queued {
            assert!(inbox.was_admitted(session_id, &item.id).await.unwrap());
            let mut matching = snapshot
                .messages
                .iter()
                .filter(|message| message.id == item.id.as_str());
            assert!(bamboo_domain::is_matching_session_message(
                matching.next().unwrap(),
                item
            ));
            assert!(matching.next().is_none());
        }
    }

    #[tokio::test]
    async fn explicit_upstream_retry_preserves_direct_execution_ownership() {
        let root = tempfile::tempdir().unwrap();
        let provider = Arc::new(RecordingProvider::default());
        let agent = agent(root.path(), provider.clone()).await;
        let mut session = Session::new("retry-sdk-owned", "claude-test");
        session.add_message(Message::user("retained"));
        let before = serde_json::to_value(&session).unwrap();
        let lease = agent
            .inner
            .begin_direct_execution(&session.id)
            .await
            .unwrap();
        let (tx, _rx) = mpsc::channel(16);
        let request = ExecuteRequestBuilder::new("", tx, CancellationToken::new()).build();
        let result = agent
            .execute_with_upstream_retry(&mut session, request, UpstreamRetry::UntilCancelled)
            .await;
        assert!(
            result.is_err(),
            "an occupied direct owner must refuse execution"
        );
        assert_eq!(serde_json::to_value(&session).unwrap(), before);
        assert!(provider.0.lock().unwrap().is_empty());
        lease.abandon().await;
    }

    struct ManagedRetrySdkProvider {
        url: String,
        calls: AtomicUsize,
        messages: Mutex<Vec<Vec<Message>>>,
        entered: tokio::sync::Notify,
        resume: tokio::sync::Notify,
    }

    #[async_trait]
    impl LLMProvider for ManagedRetrySdkProvider {
        async fn chat_stream(
            &self,
            messages: &[Message],
            _tools: &[bamboo_agent_core::tools::ToolSchema],
            _max_output_tokens: Option<u32>,
            _model: &str,
        ) -> Result<bamboo_llm::LLMStream, bamboo_llm::LLMError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.messages.lock().unwrap().push(messages.to_vec());
            self.entered.notify_one();
            self.resume.notified().await;

            let retry = bamboo_llm::retry::RetryConfig {
                max_attempts: 1,
                base_delay: std::time::Duration::from_millis(1),
                max_delay: std::time::Duration::from_millis(5),
            };
            // A local proxy and the HTTP client's loopback exclusion disable
            // inherited system proxies without changing process-global config.
            let mut config = bamboo_llm::Config::default();
            config.http_proxy = "http://127.0.0.1:9".into();
            let client = bamboo_llm::http_client::build_http_client(&config)?;
            let response =
                bamboo_llm::retry::send_provider_request(&retry, "sdk-controlled-upstream", || {
                    client.post(&self.url).json(messages)
                })
                .await?;
            if !response.status().is_success() {
                return Err(bamboo_llm::LLMError::RequestFailed(
                    "controlled upstream returned a transient failure".into(),
                ));
            }
            Ok(Box::pin(futures::stream::iter([
                Ok(bamboo_llm::LLMChunk::Token("controlled completion".into())),
                Ok(bamboo_llm::LLMChunk::Done),
            ])))
        }
    }

    async fn read_controlled_sdk_post(socket: &mut tokio::net::TcpStream) -> Vec<u8> {
        use tokio::io::AsyncReadExt;
        let mut request = Vec::new();
        let mut chunk = [0u8; 2048];
        let header_end = loop {
            let count = socket.read(&mut chunk).await.unwrap();
            assert!(count > 0, "request closed before headers");
            request.extend_from_slice(&chunk[..count]);
            if let Some(index) = request.windows(4).position(|part| part == b"\r\n\r\n") {
                break index + 4;
            }
            assert!(
                request.len() < 65_536,
                "request headers exceeded fixture limit"
            );
        };
        let headers = std::str::from_utf8(&request[..header_end]).unwrap();
        assert!(headers.starts_with("POST /controlled HTTP/1.1\r\n"));
        let body_length = headers
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
            .map(|(_, value)| value.trim().parse::<usize>().unwrap())
            .expect("the controlled JSON body has a known length");
        while request.len() < header_end + body_length {
            let count = socket.read(&mut chunk).await.unwrap();
            assert!(count > 0, "request closed before its body");
            request.extend_from_slice(&chunk[..count]);
        }
        request[header_end..header_end + body_length].to_vec()
    }

    #[tokio::test]
    async fn sdk_explicit_upstream_retry_reaches_managed_consumer_under_direct_owner() {
        use tokio::io::AsyncWriteExt;

        fn assert_send<T: Send>(_: &T) {}

        fn assert_original_user_once(messages: &[Message], user_id: &str) {
            let matches: Vec<_> = messages
                .iter()
                .filter(|message| message.id == user_id)
                .collect();
            assert_eq!(matches.len(), 1);
            assert_eq!(matches[0].role, Role::User);
            assert_eq!(matches[0].content, "one retained SDK user");
            assert_eq!(
                messages
                    .iter()
                    .filter(|message| message.role == Role::User
                        && message.content == "one retained SDK user")
                    .count(),
                1
            );
        }

        for continuous in [false, true] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
            let server = tokio::spawn(async move {
                let mut requests = Vec::new();
                loop {
                    tokio::select! {
                        _ = &mut stop_rx => break,
                        accepted = listener.accept() => {
                            let (mut socket, _) = accepted.unwrap();
                            let body = read_controlled_sdk_post(&mut socket).await;
                            let status = if requests.len() < 3 {
                                "503 Service Unavailable"
                            } else {
                                "200 OK"
                            };
                            requests.push(body);
                            let response = format!(
                                "HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            );
                            socket.write_all(response.as_bytes()).await.unwrap();
                        }
                    }
                }
                requests
            });
            let root = tempfile::tempdir().unwrap();
            let provider = Arc::new(ManagedRetrySdkProvider {
                url: format!("http://{address}/controlled"),
                calls: AtomicUsize::new(0),
                messages: Mutex::new(Vec::new()),
                entered: tokio::sync::Notify::new(),
                resume: tokio::sync::Notify::new(),
            });
            let agent = agent(root.path(), provider.clone()).await;
            let mut session =
                Session::new(format!("sdk-managed-retry-{continuous}"), "claude-test");
            let user = Message::user("one retained SDK user");
            let user_id = user.id.clone();
            session.add_message(user);
            agent.storage().save_session(&session).await.unwrap();
            let session_id = session.id.clone();
            let (tx, _rx) = mpsc::channel(EVENT_CHANNEL_CAPACITY);
            let request = ExecuteRequestBuilder::new("", tx, CancellationToken::new())
                .model("claude-test")
                .build();

            let execution = async {
                if continuous {
                    agent
                        .execute_with_upstream_retry(
                            &mut session,
                            request,
                            UpstreamRetry::UntilCancelled,
                        )
                        .await
                } else {
                    agent.execute(&mut session, request).await
                }
            };
            // Both SDK execution branches are held across await by this future.
            assert_send(&execution);
            let verify_owner = async {
                provider.entered.notified().await;
                let competing = agent.inner.begin_direct_execution(&session_id).await;
                assert!(
                    competing.is_err(),
                    "the SDK direct owner must already be held"
                );
                provider.resume.notify_one();
            };
            let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
                tokio::join!(execution, verify_owner)
            })
            .await
            .expect("the controlled SDK execution and owner check must finish");
            if continuous {
                result.expect("the explicit continuous mode must recover");
            } else {
                assert!(matches!(result, Err(AgentError::LLMNonRetryable(_))));
            }

            stop_tx.send(()).unwrap();
            let requests = tokio::time::timeout(std::time::Duration::from_secs(2), server)
                .await
                .expect("the controlled server must finish")
                .unwrap();
            assert_eq!(requests.len(), if continuous { 4 } else { 1 });
            assert!(requests.iter().all(|body| body == &requests[0]));
            let sent: Vec<Message> = serde_json::from_slice(&requests[0]).unwrap();
            assert_original_user_once(&sent, &user_id);
            assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
            let observed = provider.messages.lock().unwrap();
            assert_eq!(observed.len(), 1);
            assert_original_user_once(&observed[0], &user_id);
            drop(observed);

            let persisted = agent
                .storage()
                .load_session(&session_id)
                .await
                .unwrap()
                .unwrap();
            let users = persisted
                .messages
                .iter()
                .filter(|m| m.role == Role::User)
                .collect::<Vec<_>>();
            assert_eq!(users.len(), 1);
            assert_eq!(users[0].id, user_id);
            assert_eq!(users[0].content, "one retained SDK user");
        }
    }

    struct ObservedInput(Arc<AtomicUsize>);
    impl From<ObservedInput> for String {
        fn from(input: ObservedInput) -> Self {
            input.0.fetch_add(1, Ordering::SeqCst);
            "fresh 原样\n\"input\"".into()
        }
    }

    async fn drain(mut rx: mpsc::Receiver<AgentEvent>) {
        let mut complete = 0;
        while let Some(event) = rx.recv().await {
            assert!(!matches!(event, AgentEvent::Error { .. }), "{event:?}");
            complete += usize::from(matches!(event, AgentEvent::Complete { .. }));
        }
        assert_eq!(complete, 1);
    }

    #[test]
    fn constructor_parity_owned_user_can_be_prepared_before_append_without_reminting() {
        let mut session = Session::new("constructor-staged", "model");
        session.add_message(Message::user("history"));
        let before = serde_json::to_value(&session).unwrap();
        let converted = Arc::new(AtomicUsize::new(0));
        let (user, inputs) = Agent::construct_user_input(ObservedInput(converted.clone()));
        let original = serde_json::to_value(&user).unwrap();
        assert_eq!(converted.load(Ordering::SeqCst), 1);
        assert_eq!(serde_json::to_value(&session).unwrap(), before);
        assert_eq!(
            inputs.as_ref().unwrap().observations()[0].input_id(),
            user.id
        );
        assert!(inputs.as_ref().unwrap().observations()[0]
            .request()
            .is_none());
        let prepared = bamboo_engine::session_app::skill_input::prepare_current_skill_input(
            &user,
            Err("no authority or explicit request"),
            None,
        )
        .unwrap();
        assert_eq!(serde_json::to_value(&prepared.message).unwrap(), original);
        let mut invalid = user.clone();
        invalid.role = Role::Assistant;
        assert!(
            bamboo_engine::session_app::skill_input::prepare_current_skill_input(
                &invalid,
                Err("unavailable"),
                None,
            )
            .is_err()
        );
        assert_eq!(serde_json::to_value(&session).unwrap(), before);
        let inputs = Agent::append_constructed_user_input(&mut session, (prepared.message, inputs));
        assert_eq!(
            serde_json::to_value(session.messages.last().unwrap()).unwrap(),
            original
        );
        assert_eq!(session.messages.len(), 2);
        assert_eq!(
            inputs.as_ref().unwrap().observations()[0].input_id(),
            user.id
        );
        assert_eq!(converted.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn constructor_parity_four_sdk_fresh_wrappers_append_once_at_original_boundary() {
        let root = tempfile::tempdir().unwrap();
        let provider = Arc::new(RecordingProvider::default());
        let agent = agent(root.path(), provider.clone()).await;
        for mode in 0..4 {
            provider.0.lock().unwrap().clear();
            let mut session = Session::new(format!("constructor-sdk-fresh-{mode}"), "claude-test");
            watch_inputs(&session.id);
            let historical = Message::user("historical input");
            let historical_id = historical.id.clone();
            session.add_message(historical);
            let converted = Arc::new(AtomicUsize::new(0));
            let input = ObservedInput(converted.clone());
            let before = std::time::SystemTime::now();
            let mut sync_returned = None;
            match mode {
                0 => agent.run(&mut session, input).await.unwrap(),
                1 => agent
                    .run_with_cancel(&mut session, input, CancellationToken::new())
                    .await
                    .unwrap(),
                2 => {
                    let rx = agent.run_stream(session, input);
                    assert_eq!(
                        converted.load(Ordering::SeqCst),
                        1,
                        "stream constructor stays synchronous"
                    );
                    sync_returned = Some(std::time::SystemTime::now());
                    drain(rx).await;
                }
                _ => {
                    let (rx, cancel) = agent.run_stream_cancellable(session, input);
                    assert_eq!(converted.load(Ordering::SeqCst), 1);
                    assert!(!cancel.is_cancelled());
                    sync_returned = Some(std::time::SystemTime::now());
                    drain(rx).await;
                }
            }
            assert_eq!(converted.load(Ordering::SeqCst), 1);
            let persisted = agent
                .storage()
                .load_session(&format!("constructor-sdk-fresh-{mode}"))
                .await
                .unwrap()
                .unwrap();
            let users = persisted
                .messages
                .iter()
                .filter(|m| m.role == Role::User)
                .collect::<Vec<_>>();
            assert_eq!(users.len(), 2);
            assert_eq!(users[0].id, historical_id);
            assert_eq!(users[1].content, "fresh 原样\n\"input\"");
            assert_ne!(users[1].id, historical_id);
            assert_eq!(
                take_inputs(&persisted.id),
                vec![Some(vec![(users[1].id.clone(), None)])],
                "exact newly generated User, no history/text/config request reconstruction"
            );
            assert!(users[1].content_parts.is_none());
            let minted: std::time::SystemTime = users[1].created_at.into();
            assert!(
                minted >= before
                    && minted <= sync_returned.unwrap_or_else(std::time::SystemTime::now)
            );
            let requests = provider.0.lock().unwrap();
            assert!(!requests.is_empty(), "actual provider consumer executed");
            let sent = requests[0]
                .iter()
                .filter(|m| m.role == Role::User && m.id == users[1].id)
                .collect::<Vec<_>>();
            assert_eq!(
                sent.len(),
                1,
                "actual fresh User identity reaches provider once"
            );
            assert_eq!(
                requests[0]
                    .iter()
                    .filter(|m| m.role == Role::User && m.id == historical_id)
                    .count(),
                1
            );
            assert_eq!(
                serde_json::to_value(sent[0]).unwrap(),
                serde_json::to_value(users[1]).unwrap(),
                "minted identity/time/body reach provider and checkpoint unchanged"
            );
        }
    }

    #[tokio::test]
    async fn constructor_parity_fresh_append_remains_before_existing_execution_lease() {
        let root = tempfile::tempdir().unwrap();
        let provider = Arc::new(RecordingProvider::default());
        let agent = agent(root.path(), provider.clone()).await;
        for mode in 0..4 {
            let id = format!("constructor-sdk-prelease-{mode}");
            watch_inputs(&id);
            let mut session = Session::new(&id, "claude-test");
            let lease = agent.inner.begin_direct_execution(&id).await.unwrap();
            let converted = Arc::new(AtomicUsize::new(0));
            let input = ObservedInput(converted.clone());
            match mode {
                0 | 1 => {
                    let result = if mode == 0 {
                        agent.run(&mut session, input).await
                    } else {
                        agent
                            .run_with_cancel(&mut session, input, CancellationToken::new())
                            .await
                    };
                    assert!(
                        result.is_err(),
                        "occupied direct lease must still reject execution"
                    );
                    let users = session
                        .messages
                        .iter()
                        .filter(|m| m.role == Role::User)
                        .collect::<Vec<_>>();
                    assert_eq!(users.len(), 1, "existing fresh append precedes rejection");
                    assert_eq!(users[0].content, "fresh 原样\n\"input\"");
                }
                _ => {
                    let mut rx = if mode == 2 {
                        agent.run_stream(session, input)
                    } else {
                        agent.run_stream_cancellable(session, input).0
                    };
                    assert_eq!(
                        converted.load(Ordering::SeqCst),
                        1,
                        "synchronous conversion cannot move behind spawn/lease"
                    );
                    let mut errors = 0;
                    while let Some(event) = rx.recv().await {
                        errors += usize::from(matches!(event, AgentEvent::Error { .. }));
                        assert!(!matches!(event, AgentEvent::Complete { .. }));
                    }
                    assert_eq!(
                        errors, 0,
                        "original prelease failure closes the stream without an Error event"
                    );
                }
            }
            assert_eq!(converted.load(Ordering::SeqCst), 1);
            assert!(provider.0.lock().unwrap().is_empty());
            assert!(
                take_inputs(&id).is_empty(),
                "startup lease rejection drops the local observation before execution"
            );
            lease.abandon().await;
        }
    }

    #[tokio::test]
    async fn constructor_parity_session_resume_and_execute_do_not_append_fresh_users() {
        let root = tempfile::tempdir().unwrap();
        let provider = Arc::new(RecordingProvider::default());
        let agent = agent(root.path(), provider.clone()).await;
        for mode in 0..10 {
            provider.0.lock().unwrap().clear();
            let id = format!("constructor-sdk-session-only-{mode}");
            watch_inputs(&id);
            let mut session = Session::new(&id, "claude-test");
            let historical = Message::user("original history, never new input");
            let expected = serde_json::to_value(&historical).unwrap();
            session.add_message(historical);
            match mode {
                0 => agent.run_session(&mut session).await.unwrap(),
                1 => agent
                    .run_session_with_cancel(&mut session, CancellationToken::new())
                    .await
                    .unwrap(),
                2 => drain(agent.run_stream_session(session)).await,
                3 => drain(agent.run_stream_session_cancellable(session).0).await,
                4 => {
                    drain(agent.run_stream_session_with_cancel(session, CancellationToken::new()))
                        .await
                }
                5 => agent.resume(&mut session).await.unwrap(),
                6 => agent
                    .resume_with_cancel(&mut session, CancellationToken::new())
                    .await
                    .unwrap(),
                7 => drain(agent.resume_stream(session)).await,
                8 => drain(agent.resume_stream_cancellable(session).0).await,
                _ => {
                    let (tx, mut rx) = mpsc::channel(EVENT_CHANNEL_CAPACITY);
                    let drain = tokio::spawn(async move { while rx.recv().await.is_some() {} });
                    agent
                        .execute(
                            &mut session,
                            ExecuteRequestBuilder::new(
                                "request text cannot append User",
                                tx,
                                CancellationToken::new(),
                            )
                            .model("claude-test")
                            .build(),
                        )
                        .await
                        .unwrap();
                    drain.abort();
                }
            }
            let persisted = agent.storage().load_session(&id).await.unwrap().unwrap();
            let users = persisted
                .messages
                .iter()
                .filter(|m| m.role == Role::User)
                .collect::<Vec<_>>();
            assert_eq!(users.len(), 1);
            assert_eq!(serde_json::to_value(users[0]).unwrap(), expected);
            assert_eq!(
                take_inputs(&id),
                vec![None],
                "all ten session/resume/custom execute paths default to absence"
            );
            let requests = provider.0.lock().unwrap();
            assert!(!requests.is_empty());
            let sent = requests[0]
                .iter()
                .filter(|m| m.role == Role::User && m.id == users[0].id)
                .collect::<Vec<_>>();
            assert_eq!(
                sent.len(),
                1,
                "supplied historical User reaches provider once"
            );
            assert_eq!(serde_json::to_value(sent[0]).unwrap(), expected);
        }
    }

    #[derive(Default)]
    struct PendingProvider {
        requests: Mutex<Vec<Vec<Message>>>,
        started: tokio::sync::Notify,
    }

    #[async_trait]
    impl LLMProvider for PendingProvider {
        async fn chat_stream(
            &self,
            messages: &[Message],
            _tools: &[bamboo_agent_core::tools::ToolSchema],
            _max_output_tokens: Option<u32>,
            _model: &str,
        ) -> Result<bamboo_llm::LLMStream, bamboo_llm::LLMError> {
            self.requests.lock().unwrap().push(messages.to_vec());
            self.started.notify_one();
            Ok(Box::pin(futures::stream::pending()))
        }
    }

    #[tokio::test]
    async fn constructor_parity_sdk_cancellation_keeps_the_consumed_fresh_user() {
        for streaming in [false, true] {
            // Real default assembly must not consume the execution/cancellation budget.
            // The watchdog still covers fresh input, provider startup and durable oracles.
            let root = tempfile::tempdir().unwrap();
            let provider = Arc::new(PendingProvider::default());
            let agent = agent(root.path(), provider.clone()).await;
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                let id = format!("constructor-sdk-cancel-{streaming}");
                watch_inputs(&id);
                let mut session = Session::new(&id, "claude-test");
                let converted = Arc::new(AtomicUsize::new(0));
                let input = ObservedInput(converted.clone());
                if streaming {
                    let (mut rx, cancel) = agent.run_stream_cancellable(session, input);
                    assert_eq!(converted.load(Ordering::SeqCst), 1);
                    provider.started.notified().await;
                    cancel.cancel();
                    let (mut errors, mut complete, mut cancelled) = (0, 0, 0);
                    while let Some(event) = rx.recv().await {
                        errors += usize::from(matches!(event, AgentEvent::Error { .. }));
                        complete += usize::from(matches!(event, AgentEvent::Complete { .. }));
                        cancelled += usize::from(matches!(event, AgentEvent::Cancelled { .. }));
                    }
                    assert_eq!(
                        (errors, complete, cancelled),
                        (0, 0, 0),
                        "original SDK cancellation closes the stream without a terminal event"
                    );
                } else {
                    let cancel = CancellationToken::new();
                    let stop = cancel.clone();
                    let execution = agent.clone();
                    let task = tokio::spawn(async move {
                        execution.run_with_cancel(&mut session, input, cancel).await
                    });
                    provider.started.notified().await;
                    stop.cancel();
                    assert!(matches!(task.await.unwrap(), Err(AgentError::Cancelled)));
                }
                assert_eq!(converted.load(Ordering::SeqCst), 1);
                let persisted = agent.storage().load_session(&id).await.unwrap().unwrap();
                let users = persisted
                    .messages
                    .iter()
                    .filter(|m| m.role == Role::User)
                    .collect::<Vec<_>>();
                assert_eq!(users.len(), 1);
                assert_eq!(users[0].content, "fresh 原样\n\"input\"");
                assert_eq!(
                    take_inputs(&id),
                    vec![Some(vec![(users[0].id.clone(), None)])]
                );
                let requests = provider.requests.lock().unwrap();
                assert_eq!(requests.len(), 1);
                let sent = requests[0]
                    .iter()
                    .filter(|m| m.role == Role::User && m.id == users[0].id)
                    .collect::<Vec<_>>();
                assert_eq!(sent.len(), 1);
                assert_eq!(
                    serde_json::to_value(users[0]).unwrap(),
                    serde_json::to_value(sent[0]).unwrap()
                );
            })
            .await
            .expect("actual provider cancellation must terminate");
        }
    }

    #[tokio::test]
    async fn execution_input_sdk_old_canonical_request_and_fragment_cannot_supply_current_data() {
        let home = tempfile::tempdir().unwrap();
        let provider = Arc::new(RecordingProvider::default());
        let agent = agent(home.path(), provider).await;
        let id = "execution-input-sdk-historical-canonical";
        let mut session = Session::new(id, "claude-test");
        let mut envelope =
            bamboo_domain::SessionMessageEnvelope::user_input(id, "historical canonical input");
        if let bamboo_domain::SessionMessageBody::Content(content) = &mut envelope.body {
            content.skill_request = Some(bamboo_domain::SessionSkillRequest {
                selections: vec![bamboo_domain::SessionSkillSelection {
                    id: "old-selection".into(),
                    source: "user".into(),
                    revision: 8,
                    args: serde_json::json!({"old":"data"}),
                }],
                mode: Some("old-mode".into()),
            });
        }
        let old_id = envelope.id.to_string();
        session.add_message(envelope.to_provider_message().unwrap());
        session.metadata.insert(
            "selected_skill_ids".into(),
            "[\"configured-selection\"]".into(),
        );
        watch_inputs(id);
        agent
            .run(
                &mut session,
                "<skill_request>{\"id\":\"fragment\"}</skill_request>",
            )
            .await
            .unwrap();
        let fresh = session
            .messages
            .iter()
            .filter(|m| m.role == Role::User && m.id != old_id)
            .collect::<Vec<_>>();
        assert_eq!(fresh.len(), 1);
        assert_eq!(
            take_inputs(id),
            vec![Some(vec![(fresh[0].id.clone(), None)])],
            "exact new User identity; no request from old proof/config/text"
        );
        watch_inputs(id);
        agent.run_session(&mut session).await.unwrap();
        assert_eq!(take_inputs(id), vec![None]);
    }
}
