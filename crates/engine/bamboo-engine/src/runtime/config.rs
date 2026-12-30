use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bamboo_agent_core::storage::AttachmentReader;
use bamboo_agent_core::storage::Storage;
use bamboo_agent_core::tools::ToolSchema;
use bamboo_agent_core::GoldConfidence;
use bamboo_compression::TokenBudget;
use bamboo_config::MemoryConfig;
use bamboo_config::PermissionMode;
use bamboo_domain::ReasoningEffort;
use bamboo_domain::RuntimeSessionPersistence;
use bamboo_llm::LLMProvider;
use bamboo_metrics::MetricsCollector;
use bamboo_skills::SkillManager;
use bamboo_tools::ToolRegistry;
use serde::{Deserialize, Serialize};

use super::hooks::HookRunner;

/// The host's clock for an explicitly bounded run. Callers retain responsibility
/// for cancellation. This value is local to the execution and never persisted.
#[derive(Debug, Clone, Copy)]
pub struct RunDeadline {
    started: Instant,
    budget: Duration,
}

impl RunDeadline {
    pub fn new(budget: Duration) -> Self {
        Self {
            started: Instant::now(),
            budget,
        }
    }

    pub fn remaining(self) -> Duration {
        self.budget.saturating_sub(self.started.elapsed())
    }

    pub(crate) fn delivery_reserve(self) -> Duration {
        self.budget / 10
    }
}

/// Default process-wide concurrency ceiling for low-priority auxiliary
/// evaluations sharing one provider/model allocation.
pub(crate) const DEFAULT_AUXILIARY_EVALUATION_MAX_CONCURRENCY: usize = 2;
/// Defensive ceiling for operator-provided auxiliary concurrency. This stays
/// far below Tokio semaphore's implementation maximum and prevents a malformed
/// flattened config value from panicking process startup.
pub(crate) const MAX_AUXILIARY_EVALUATION_MAX_CONCURRENCY: usize = 1024;

pub(crate) fn normalize_auxiliary_evaluation_max_concurrency(value: Option<u64>) -> usize {
    value
        .filter(|value| *value > 0)
        .map(|value| value.min(MAX_AUXILIARY_EVALUATION_MAX_CONCURRENCY as u64) as usize)
        .unwrap_or(DEFAULT_AUXILIARY_EVALUATION_MAX_CONCURRENCY)
}

/// The live disabled tool and skill-id sets resolved at a round boundary.
pub type DisabledFilterSets = (BTreeSet<String>, BTreeSet<String>);

/// Late-bound resolver for disabled tool and skill-id filters.
pub type DisabledFilterResolver = Arc<dyn Fn() -> DisabledFilterSets + Send + Sync>;

/// A per-execution background route. `None` is authoritative for that read.
#[doc(hidden)]
pub type BackgroundModelResolver =
    Arc<dyn Fn(&str) -> Option<bamboo_llm::ResolvedModel> + Send + Sync>;

/// The Connect resume's summary and background routes from one Config read.
#[doc(hidden)]
pub type ResumeAuxiliarySelection = (
    Result<Option<bamboo_llm::ResolvedModel>, bamboo_llm::LLMError>,
    Option<bamboo_llm::ResolvedModel>,
);

/// Per-execution, live summary/background selection for a resumed Connect run.
#[doc(hidden)]
pub type ResumeAuxiliaryResolver = Arc<dyn Fn() -> ResumeAuxiliarySelection + Send + Sync>;

/// One execution's explicitly selected Gold route, installed only by the Host.
/// Resolvers must be nonblocking and free of request side effects: a managed
/// route may re-evaluate policy before and after waiting for an auxiliary slot.
#[doc(hidden)]
pub type GoldTargetResolver =
    Arc<dyn Fn(&str, Arc<dyn LLMProvider>) -> Arc<dyn LLMProvider> + Send + Sync>;

#[derive(Clone, Default)]
pub struct AuxiliaryModelConfig {
    pub fast_model_name: Option<String>,
    pub fast_model_provider: Option<Arc<dyn LLMProvider>>,
    pub background_model_name: Option<String>,
    pub planning_model_name: Option<String>,
    pub search_model_name: Option<String>,
    pub summarization_model_name: Option<String>,
    pub background_model_provider: Option<Arc<dyn LLMProvider>>,
    pub summarization_model_provider: Option<Arc<dyn LLMProvider>>,
    /// A rejected explicit summary role is different from an unset model.
    pub summarization_model_error: Option<String>,
    /// Stable configuration identity for reusable map results. Unset for
    /// injected or otherwise unidentifiable auxiliary providers.
    pub summarization_route_digest: Option<[u8; 32]>,
}

/// Hidden command prompt for a newly set Goal. Only the writer that commits
/// this prompt can supply its startup observation.
pub const GOAL_KICKOFF_KIND: &str = "gold_goal_resume";

fn default_gold_max_output_tokens() -> u32 {
    1024
}

fn default_gold_min_confidence() -> GoldConfidence {
    GoldConfidence::Medium
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct GoldConfig {
    #[serde(default)]
    pub recovery: super::goal_recovery::GoalRecoveryPolicy,
    /// Allow one startup wake from a committed continuation before another
    /// provider round or tool effect was admitted.
    #[serde(default)]
    pub resume_after_restart: bool,
    /// Master switch for Gold observe-only evaluation.
    #[serde(default)]
    pub enabled: bool,
    /// Independent switch for Phase 2 low-risk auto-answer.
    ///
    /// Kept separate from `enabled` so Phase 1 observe-only users do not
    /// implicitly opt into automatic clarification responses.
    #[serde(default)]
    pub auto_answer_enabled: bool,
    /// Independent switch for Phase 3 server-side auto-continue.
    ///
    /// Kept separate from both `enabled` and `auto_answer_enabled` so users can
    /// opt into terminal auto-resume explicitly without enabling other Gold
    /// automation behaviors.
    #[serde(default)]
    pub auto_continue_enabled: bool,
    /// Opt into Gold observations after work rounds in an autonomous Goal.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub post_round_evaluation_enabled: bool,
    /// Optional dedicated model for Gold evaluation. Falls back to fast model,
    /// then the main chat model when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_name: Option<String>,
    /// The user's goal for this session.
    ///
    /// Unlike `evaluation_prompt` (which only tunes the *judge*), the goal is
    /// surfaced to the *main* executing agent as a persistent system-prompt
    /// block so it actively works toward it. The Gold evaluator also measures
    /// progress against this text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub goal: Option<String>,
    /// Optional custom prompt suffix appended to the built-in Gold evaluator
    /// prompt. This tunes the judge only; it does not set the goal.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evaluation_prompt: Option<String>,
    /// Output token limit for the Gold evaluator call.
    #[serde(default = "default_gold_max_output_tokens")]
    pub max_output_tokens: u32,
    /// Legacy field retained for SDK source compatibility.
    /// Automatic continuation follows the terminal review and run guards.
    #[serde(skip)]
    pub max_auto_continuations: u32,
    /// Minimum evaluator confidence required before Gold auto-continues or
    /// auto-answers. Defaults to `medium` so the loop fires on reasonably
    /// confident verdicts rather than only `high`.
    #[serde(default = "default_gold_min_confidence")]
    pub min_auto_continue_confidence: GoldConfidence,
}

impl Default for GoldConfig {
    fn default() -> Self {
        Self {
            recovery: Default::default(),
            resume_after_restart: false,
            enabled: false,
            auto_answer_enabled: false,
            auto_continue_enabled: false,
            post_round_evaluation_enabled: false,
            model_name: None,
            goal: None,
            evaluation_prompt: None,
            max_output_tokens: default_gold_max_output_tokens(),
            max_auto_continuations: 0,
            min_auto_continue_confidence: default_gold_min_confidence(),
        }
    }
}

impl GoldConfig {
    /// The session goal text, falling back to the legacy `evaluation_prompt`
    /// for sessions created before the dedicated `goal` field existed.
    ///
    /// Returns `None` when neither field holds non-empty text.
    pub fn effective_goal(&self) -> Option<&str> {
        self.goal
            .as_deref()
            .or(self.evaluation_prompt.as_deref())
            .map(str::trim)
            .filter(|value| !value.is_empty())
    }
}

fn default_guardian_max_reviews() -> u32 {
    2
}

/// Configuration for the guardian adversarial-review terminal gate.
///
/// Mirrors [`GoldConfig`]: a plain, serde-defaulting struct surfaced per run.
/// When `enabled` is false (the default) the guardian gate is inactive and the
/// terminal completion path is unchanged.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct GuardianConfig {
    /// Master switch for the guardian review gate.
    #[serde(default)]
    pub enabled: bool,
    /// Optional dedicated reviewer model. Falls back to the run's main model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_name: Option<String>,
    /// Maximum guardian review passes per run.
    #[serde(default = "default_guardian_max_reviews")]
    pub max_reviews: u32,
}

impl Default for GuardianConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            model_name: None,
            max_reviews: default_guardian_max_reviews(),
        }
    }
}

/// Late-bound spawner for the guardian reviewer child.
///
/// The runner cannot construct a child directly: the `SpawnScheduler` is built
/// *after* the `Agent` that drives the runner (a construction-order cycle), so
/// the terminal gate spawns the reviewer through this trait object, injected
/// per-request on [`AgentLoopConfig`] exactly like `auxiliary_model_resolver`.
/// The implementation lives in the server (it captures the already-built
/// scheduler + child-session adapter); the engine holds only the trait, keeping
/// the engine free of any dependency on server/AppState types.
#[async_trait::async_trait]
pub trait GuardianSpawner: Send + Sync {
    /// Create a read-only reviewer child for `parent_session_id`, seeded with
    /// `review_prompt`, enqueue it to run, and return its session id so the
    /// caller can register a wait on it.
    async fn spawn_guardian_review(
        &self,
        parent_session: &bamboo_agent_core::Session,
        review_prompt: String,
        model: String,
        disabled_tools: Option<BTreeSet<String>>,
    ) -> Result<String, String>;
}

/// Hidden resume-message `runtime_kind` metadata value for a bash-completion
/// self-resume (issue #84 Phase 2b). Shared by the producer (the self-resume
/// task that appends the resume message) and the consumer (the suspend-
/// finalization discriminant arm that preserves it), so a typo in one cannot
/// desync from the other and silently drop the resume trigger.
pub const BASH_COMPLETION_RESUME_KIND: &str = "bash_completion_resume";

/// Re-exported so peers that already `use crate::runtime::config::{BashResumeHook, …}`
/// (the runtime/spawn threading) can name the completion sink the same way,
/// rather than reaching into `bamboo_agent_core` separately.
pub use bamboo_agent_core::BashCompletionSink;

/// Late-bound hook that arranges a self-resume for a session suspended waiting
/// on background Bash shells (issue #84 Phase 2b). Injected per-request on
/// [`AgentLoopConfig`] exactly like [`GuardianSpawner`]; the implementation
/// lives in the session-app layer (on the completion coordinator) where the
/// resume port ([`crate::session_app::resume::ResumeExecutionPort`]) is
/// reachable.
///
/// The hook spawns a detached task that **polls the live background-shell
/// registry** until every captured shell is no longer running, then clears the
/// wait and resumes the session. Polling — not the one-shot `BashCompleted`
/// event — is the liveness guarantee: even if a shell completes between the
/// suspend snapshot and the hook's first poll, or before any event subscriber
/// exists, the registry will report it as not-running and the session resumes.
pub trait BashResumeHook: Send + Sync {
    fn condition_host(
        &self,
    ) -> Option<Arc<dyn crate::session_app::child_completion_coordinator::HostConditions>> {
        None
    }
    /// Register an observation that does not own the Session suspension.
    fn supports_delivery_watch(&self) -> bool {
        false
    }
    fn arrange_delivery_watch(
        &self,
        _session: &bamboo_domain::Session,
        _watch: bamboo_domain::ConditionSuspension,
    ) {
    }
    fn supports_conditions(&self) -> bool {
        false
    }
    fn arrange_condition_wait(
        &self,
        _session: &bamboo_domain::Session,
        _wait: bamboo_domain::ConditionSuspension,
    ) {
    }
    /// Arrange a detached self-resume for `session_id`, which has just been
    /// durably suspended waiting on the background shells in `bash_ids`.
    fn arrange_bash_self_resume(&self, session_id: String, bash_ids: Vec<String>);

    /// Whether this caller can hand the legacy Bash catalog to a resume hook.
    fn supports_legacy_bash(&self) -> bool {
        true
    }

    /// Older hosts remain pull-only unless they explicitly implement the
    /// owner-checked exec handoff and durable completion delivery below.
    fn supports_background_exec(&self) -> bool {
        false
    }

    /// The Host has bound this unattended execution to a durable continuation
    /// whose owner will be reconstructed when the command completes.
    fn supports_unattended_background_exec(&self) -> bool {
        false
    }

    /// Start monitoring only after the caller commits the durable wait. The
    /// reservation keeps capture alive and prevents duplicate live monitors.
    fn arrange_exec_self_resume(
        &self,
        _job: bamboo_tools::tools::exec_command::BackgroundExecJob,
        _session_created_at: chrono::DateTime<chrono::Utc>,
    ) {
    }

    fn arrange_bound_exec_self_resume(
        &self,
        job: bamboo_tools::tools::exec_command::BackgroundExecJob,
        session: &bamboo_agent_core::Session,
    ) {
        self.arrange_exec_self_resume(job, session.created_at);
    }
}

/// A child sub-agent's request to have a gated tool approved by its parent.
///
/// A non-bypassed child cannot answer its own permission prompt (no human is
/// attached to a child session), so the request is delegated up to the parent.
#[derive(Debug, Clone)]
pub struct ChildApprovalRequest {
    pub child_session_id: String,
    pub parent_session_id: String,
    /// The gated tool call on the child to re-execute once approved.
    pub child_tool_call_id: String,
    pub tool_name: String,
    /// Permission type as a string (e.g. "WriteFile", "ExecuteCommand").
    pub permission_type: String,
    /// The concrete resource the permission applies to (path, command, …).
    pub resource: String,
    /// Human-facing approval question to surface on the parent.
    pub question: String,
    /// The raw `awaiting_permission_approval` payload the child's executor built,
    /// so the parent can reuse the existing grant-extraction path verbatim.
    pub approval_payload: serde_json::Value,
}

/// What the executor should do after delegating a child's approval upward.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildApprovalOutcome {
    /// Registered on the parent; the child must SUSPEND and await the decision.
    Delegated,
    /// Parent policy auto-approved (bypass / existing grant); proceed to execute.
    AutoApproved,
    /// Parent policy auto-denied; the executor must deny the tool.
    AutoDenied,
}

/// Late-bound delegate that routes a child's approval request up to its parent.
///
/// Injected per-request on [`AgentLoopConfig`] exactly like [`GuardianSpawner`];
/// the trait lives in the engine, the implementation in the server (it owns the
/// parent session store + pending-question + notification machinery).
#[async_trait::async_trait]
pub trait ApprovalDelegate: Send + Sync {
    /// Register `request` on its parent (or auto-resolve by policy) and report
    /// what the child's executor should do next.
    async fn delegate_child_approval(
        &self,
        request: ChildApprovalRequest,
    ) -> Result<ChildApprovalOutcome, String>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImageFallbackMode {
    Placeholder,
    Error,
    Ocr,
    /// Use a vision-capable LLM to describe the image, then replace the image
    /// with the textual description so that text-only models can understand
    /// the content.
    Vision,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImageFallbackConfig {
    pub mode: ImageFallbackMode,
    /// Explicit Vision model name for the low-level fallback API. A missing
    /// name is an error there. Host-derived runs can resolve the configured
    /// provider/model pair before invoking the low-level fallback.
    pub vision_model: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PromptMemoryFlags {
    // Legacy prompt-memory switches remain accepted by earlier SDK callers.
    // Task requests retrieve Jiandu memory through tools.
    pub project_prompt_injection: bool,
    pub relevant_recall: bool,
    pub relevant_recall_rerank: bool,
    pub project_first_dream: bool,
    pub ledger_agenda: bool,
}

impl From<&MemoryConfig> for PromptMemoryFlags {
    fn from(value: &MemoryConfig) -> Self {
        Self {
            ledger_agenda: value.ledger_agenda_injection,
            ..Self::default()
        }
    }
}

/// Execution-local adapter for a registered host. Input presence is data,
/// never a Skill grant; each host owns and validates its actual caller policy.
#[async_trait::async_trait]
pub trait SkillExecutionHost: Send + Sync {
    fn observe_current_inputs(
        &self,
        session_id: &str,
        execution_id: &str,
        current: Option<&crate::runtime::managers::lifecycle::BoundedInputRequestBatch>,
    ) -> Result<(), bamboo_agent_core::AgentError>;

    /// Adopt only a scope transition already committed by this registered Host.
    /// Ordinary canonical drift is not authorization to renew a Source.
    async fn refresh_runtime_scope(
        &self,
        _session: &mut bamboo_agent_core::Session,
        _execution_id: &str,
    ) -> Result<(), bamboo_agent_core::AgentError> {
        Ok(())
    }

    async fn render_skill_prompt(
        &self,
        session: &bamboo_agent_core::Session,
        execution_id: &str,
    ) -> Result<String, bamboo_agent_core::AgentError>;

    /// Hosts may omit automatic suggestions for an explicitly named tool.
    /// Keep the normal prompt unless the host can still validate ownership.
    async fn render_direct_tool_prompt(
        &self,
        session: &bamboo_agent_core::Session,
        execution_id: &str,
    ) -> Result<String, bamboo_agent_core::AgentError> {
        self.render_skill_prompt(session, execution_id).await
    }

    fn finish(&self, session_id: &str, execution_id: &str);
}

/// Compatibility name for the default SDK host.
pub use SkillExecutionHost as SdkSkillExecutionHost;

/// Execution-local Host bridge for an already committed Workspace transaction.
/// It carries no Skill policy and cannot activate or replace an execution owner.
#[async_trait::async_trait]
pub trait WorkspaceExecutionHost: Send + Sync {
    async fn refresh_runtime_scope(
        &self,
        session: &mut bamboo_agent_core::Session,
        execution_id: &str,
        persistence: &Arc<dyn bamboo_domain::RuntimeSessionPersistence>,
    ) -> Result<(), bamboo_agent_core::AgentError>;

    /// Close this execution's observation before a successor may be dispatched.
    fn finish(&self);
}

/// One bounded, explicitly supplied input observation. This carries caller data,
/// never proof of currentness, a Source grant, or permission to invoke a Skill.
#[derive(Debug, PartialEq)]
pub struct UntrustedInputObservation {
    input_id: bamboo_domain::SessionMessageId,
    request: Option<bamboo_domain::SessionSkillRequest>,
}

impl UntrustedInputObservation {
    pub fn new(
        input_id: &str,
        request: Option<&bamboo_domain::SessionSkillRequest>,
    ) -> Option<Self> {
        // Bound before the owned ID/request copy. Use the existing canonical ID
        // contract, including its path rules, without trimming or normalizing.
        if input_id.is_empty() || input_id.len() > 256 {
            return None;
        }
        let input_id = bamboo_domain::SessionMessageId::parse(input_id.to_owned()).ok()?;
        if let Some(request) = request {
            request.validate().ok()?;
        }
        Some(Self {
            input_id,
            request: request.cloned(),
        })
    }

    pub fn input_id(&self) -> &str {
        self.input_id.as_str()
    }
    pub fn request(&self) -> Option<&bamboo_domain::SessionSkillRequest> {
        self.request.as_ref()
    }
}

pub use crate::runtime::runner::round_lifecycle::continuity::failed_turn::FailedTurn;

/// Execution-owned transport, with at most one existing Inbox admission batch
/// (128 records), each retaining only an ID and an I-W-bounded request. There
/// is no whole-batch Clone/Arc or body/config/Source snapshot. This is not Q-B's
/// aggregate compact projection or its eventual current-input classification.
pub struct UntrustedExecutionInputs {
    observations: Box<[UntrustedInputObservation]>,
    startup: std::sync::Mutex<Option<StartupInputObservation>>,
    pub(crate) failed_turn: Option<FailedTurn>,
    sdk_execution_id: Option<String>,
    sdk_hook_runner: Option<Arc<HookRunner>>,
    sdk_pending: std::sync::Mutex<Option<SdkPendingInput>>,
}

#[derive(Debug)]
pub(crate) struct SdkPendingInput {
    pub session_id: String,
    pub input_id: String,
    pub header_digest: [u8; 32],
    pub final_digest: Option<[u8; 32]>,
}

impl std::fmt::Debug for UntrustedExecutionInputs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UntrustedExecutionInputs")
            .field("observations", &self.observations)
            .field("sdk_execution_id", &self.sdk_execution_id)
            .finish_non_exhaustive()
    }
}

/// Hash one original record, without retaining a body in the input carrier.
pub(crate) fn sdk_message_digest(message: &bamboo_agent_core::Message) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    let bytes = serde_json::to_vec(message).expect("Message serialization is infallible");
    Sha256::digest(bytes).into()
}

/// F may alter content and the first native Text, while identity and all other
/// original fields must remain bound to the SDK producer.
pub(crate) fn sdk_message_header_digest(message: &bamboo_agent_core::Message) -> [u8; 32] {
    let mut header = message.clone();
    header.content.clear();
    if let Some(parts) = header.content_parts.as_mut() {
        if let Some(bamboo_domain::MessagePart::Text { text }) =
            parts.iter_mut().find(|part| matches!(part, bamboo_domain::MessagePart::Text { text } if text == &message.content))
        {
            text.clear();
        }
    }
    sdk_message_digest(&header)
}

#[derive(Debug)]
struct StartupInputObservation {
    session_id: String,
    execution_id: String,
    observation: crate::runtime::managers::lifecycle::InputObservation,
}

impl UntrustedExecutionInputs {
    pub fn new(observations: Vec<UntrustedInputObservation>) -> Option<Self> {
        if observations.is_empty() || observations.len() > 128 {
            return None;
        }
        let mut ids = std::collections::HashSet::with_capacity(observations.len());
        if observations.iter().any(|item| !ids.insert(item.input_id())) {
            return None;
        }
        Some(Self {
            observations: observations.into_boxed_slice(),
            startup: std::sync::Mutex::new(None),
            failed_turn: None,
            sdk_execution_id: None,
            sdk_hook_runner: None,
            sdk_pending: std::sync::Mutex::new(None),
        })
    }

    /// Exact producer-reserved execution identity; generic carriers have none.
    pub fn sdk_execution_id(&self) -> Option<&str> {
        self.sdk_execution_id.as_deref()
    }

    pub(crate) fn bind_sdk_append(
        mut self,
        execution_id: String,
        pending: SdkPendingInput,
        hook_runner: Option<Arc<HookRunner>>,
    ) -> Self {
        // Reserve the real execution identity even when optional acceptance
        // fails. Identity is not a positive input observation or Source grant.
        self.startup = std::sync::Mutex::new(Some(StartupInputObservation {
            session_id: pending.session_id.clone(),
            execution_id: execution_id.clone(),
            observation: Default::default(),
        }));
        self.sdk_execution_id = Some(execution_id);
        self.sdk_hook_runner = hook_runner;
        self.sdk_pending = std::sync::Mutex::new(Some(pending));
        self
    }

    pub(crate) fn sdk_hook_runner(&self) -> Option<Arc<HookRunner>> {
        self.sdk_hook_runner.clone()
    }

    /// Consume the private append receipt after the real startup hook, then
    /// checkpoint and verify the exact final User before publishing New data.
    pub(crate) async fn seal_sdk_input(
        &self,
        session: &mut bamboo_agent_core::Session,
        persistence: Option<&Arc<dyn RuntimeSessionPersistence>>,
    ) -> Result<(), bamboo_agent_core::AgentError> {
        let pending = self
            .sdk_pending
            .lock()
            .ok()
            .and_then(|mut slot| slot.take());
        let Some(pending) = pending else {
            return Ok(());
        };
        let execution_id = self.sdk_execution_id.as_deref().unwrap_or("");
        let invalid = || {
            bamboo_agent_core::AgentError::Tool("SDK input acceptance could not be verified".into())
        };
        if session.id != pending.session_id || execution_id.is_empty() {
            return Err(invalid());
        }
        let mut matching = session
            .messages
            .iter()
            .filter(|message| message.id == pending.input_id);
        let message = matching.next().ok_or_else(invalid)?;
        if matching.next().is_some()
            || message.role != bamboo_agent_core::Role::User
            || sdk_message_header_digest(message) != pending.header_digest
            || pending
                .final_digest
                .is_some_and(|digest| sdk_message_digest(message) != digest)
        {
            return Err(invalid());
        }
        let final_digest = sdk_message_digest(message);
        let created_at = message.created_at;
        session.validate_conversation_state().map_err(|error| {
            bamboo_agent_core::AgentError::Tool(format!("session_conversation_changed: {error}"))
        })?;
        let requires_canonical_generation = session.conversation_reset.is_some();
        let persistence = persistence.ok_or_else(|| {
            if requires_canonical_generation {
                bamboo_agent_core::AgentError::Tool(
                    "session_conversation_changed: canonical input persistence unavailable".into(),
                )
            } else {
                invalid()
            }
        })?;
        let original_generation = session.conversation_generation_observation();
        let checkpoint = persistence.checkpoint_runtime_session(session).await;
        original_generation
            .check_canonical(session)
            .map_err(|error| {
                bamboo_agent_core::AgentError::Tool(format!(
                    "session_conversation_changed: {error}"
                ))
            })?;
        checkpoint.map_err(|error| {
            bamboo_agent_core::AgentError::Tool(format!("SDK input checkpoint failed: {error}"))
        })?;
        let accepted = persistence
            .load_runtime_session(&session.id)
            .await
            .map_err(|error| {
                bamboo_agent_core::AgentError::Tool(format!(
                    "SDK input verification failed: {error}"
                ))
            })?
            .ok_or_else(|| {
                if requires_canonical_generation {
                    bamboo_agent_core::AgentError::Tool(
                        "session_conversation_changed: canonical input readback unavailable".into(),
                    )
                } else {
                    invalid()
                }
            })?;
        original_generation
            .check_canonical(&accepted)
            .map_err(|error| {
                bamboo_agent_core::AgentError::Tool(format!(
                    "session_conversation_changed: {error}"
                ))
            })?;
        let mut matching = accepted
            .messages
            .iter()
            .filter(|message| message.id == pending.input_id);
        let accepted_user = matching.next().ok_or_else(invalid)?;
        if matching.next().is_some()
            || accepted_user.role != bamboo_agent_core::Role::User
            || sdk_message_digest(accepted_user) != final_digest
        {
            return Err(invalid());
        }
        let observation = self
            .observations
            .iter()
            .find(|item| item.input_id() == pending.input_id)
            .ok_or_else(invalid)?;
        let source = bamboo_domain::SessionMessageSource::User;
        let record = crate::runtime::runner::state_bridge::BorrowedInputRequestRecord {
            input_id: &pending.input_id,
            source: &source,
            kind: bamboo_domain::SessionMessageKind::UserInput,
            wrapper: None,
            created_at,
            request: observation.request(),
        };
        let projection = crate::runtime::runner::state_bridge::project_input_request_batch(
            &session.id,
            execution_id,
            &[record],
        );
        let observation =
            crate::runtime::managers::lifecycle::InputObservation::projected(projection);
        *self.startup.lock().map_err(|_| invalid())? = Some(StartupInputObservation {
            session_id: session.id.clone(),
            execution_id: execution_id.to_owned(),
            observation,
        });
        Ok(())
    }

    pub fn observations(&self) -> &[UntrustedInputObservation] {
        &self.observations
    }

    /// Additive checked boundary companion. Original public refresh layout stays
    /// unchanged; the caller still performs its original error/persist checks.
    /// An unavailable projection changes only this optional data handoff.
    pub async fn admit_with_startup_observation(
        session: &mut bamboo_agent_core::Session,
        storage: Option<&Arc<dyn bamboo_agent_core::storage::Storage>>,
        persistence: Option<&Arc<dyn bamboo_domain::RuntimeSessionPersistence>>,
        inbox: Option<&Arc<dyn bamboo_domain::SessionInboxPort>>,
    ) -> (crate::runtime::runner::TurnBoundaryRefresh, Option<Self>) {
        let execution_id = crate::runtime::runner::round_prelude::new_execution_id();
        let (refresh, observation) =
            crate::runtime::runner::state_bridge::refresh_turn_boundary_with_observation(
                session,
                storage,
                persistence,
                inbox,
                None,
                &execution_id,
                crate::runtime::runner::state_bridge::InboxAdmissionBoundary::Explicit,
            )
            .await;
        let carrier = Self::from_startup_observation(&session.id, execution_id, observation);
        (refresh, carrier)
    }

    /// Supplied once by the Root writer after committing a new Goal. This is
    /// a runtime instruction, with neither an Inbox receipt nor a selection.
    pub(crate) fn from_goal_kickoff(
        session_id: &str,
        kickoff: &bamboo_agent_core::Message,
    ) -> Option<Self> {
        use crate::runtime::managers::lifecycle::{
            project_input_request_batch, BorrowedInputRequestRecord, InputObservation,
        };
        let execution_id = crate::runtime::runner::round_prelude::new_execution_id();
        let record = BorrowedInputRequestRecord {
            input_id: &kickoff.id,
            source: &bamboo_domain::SessionMessageSource::Runtime {
                subsystem: "chat".into(),
            },
            kind: bamboo_domain::SessionMessageKind::RuntimeInstruction,
            wrapper: Some(GOAL_KICKOFF_KIND),
            created_at: kickoff.created_at,
            request: None,
        };
        let projection = project_input_request_batch(session_id, &execution_id, &[record]);
        Self::from_startup_observation(
            session_id,
            execution_id,
            InputObservation::projected(projection),
        )
    }

    fn from_startup_observation(
        session_id: &str,
        execution_id: String,
        observation: crate::runtime::managers::lifecycle::InputObservation,
    ) -> Option<Self> {
        // Compatibility slice is created only after complete aggregate fit.
        // It retains one extra initial IE view: bounded slots and args AST,
        // whose compact payload fits the same cap (not a heap/RSS bound).
        observation
            .new_inputs()
            .and_then(|batch| {
                Self::new(
                    batch
                        .records()
                        .iter()
                        .map(|record| {
                            Some(UntrustedInputObservation {
                                input_id: bamboo_domain::SessionMessageId::parse(
                                    record.input_id.clone(),
                                )
                                .ok()?,
                                request: record.request.clone(),
                            })
                        })
                        .collect::<Option<Vec<_>>>()?,
                )
            })
            .map(|mut carrier| {
                carrier.startup = std::sync::Mutex::new(Some(StartupInputObservation {
                    session_id: session_id.to_owned(),
                    execution_id,
                    observation,
                }));
                carrier
            })
    }

    pub(crate) fn take_startup_observation(
        &self,
        session_id: &str,
    ) -> Option<(
        String,
        crate::runtime::managers::lifecycle::InputObservation,
    )> {
        let startup = self.startup.lock().ok()?.take()?;
        (startup.session_id == session_id
            && (startup.observation.is_unavailable()
                || startup.observation.matches_session(session_id)))
        .then_some((startup.execution_id, startup.observation))
    }

    /// Caller supplies ONLY this call's newly checkpointed messages, after its
    /// ACK/rejection checks. Never call this on stored Session history. The
    /// existing admission producer already checked their envelope proof.
    pub fn from_committed_messages(messages: &[bamboo_agent_core::Message]) -> Option<Self> {
        if messages.len() > 128 {
            return None;
        }
        let mut observations = Vec::with_capacity(messages.len());
        for message in messages {
            if message.role != bamboo_agent_core::Role::User {
                continue;
            }
            let Some(proof) = message
                .metadata
                .as_ref()
                .and_then(|metadata| metadata.get("session_message"))
            else {
                continue;
            };
            if proof.get("id")?.as_str()? != message.id {
                return None;
            }
            let body = proof.get("body")?;
            let request = if proof.get("source")?.get("type")?.as_str()? == "user"
                && proof.get("kind")?.as_str()? == "user_input"
                && body.get("type")?.as_str()? == "content"
            {
                body.get("skill_request")
            } else if proof.get("source")?.get("type")?.as_str()? == "runtime"
                && proof.get("source")?.get("subsystem")?.as_str()? == "chat"
                && proof.get("kind")?.as_str()? == "runtime_instruction"
                && body.get("instruction")?.as_str()? == "root_chat_turn_v1"
            {
                body.get("content")?.get("skill_request")
            } else {
                continue;
            };
            let request = request
                .filter(|value| !value.is_null())
                .map(copy_checked_request)
                .transpose()
                .ok()?;
            if message.id.is_empty() || message.id.len() > 256 {
                return None;
            }
            let input_id = bamboo_domain::SessionMessageId::parse(message.id.clone()).ok()?;
            observations.push(UntrustedInputObservation { input_id, request });
        }
        Self::new(observations)
    }
}

// Read only the exact bounded request, never deserialize/copy the Message,
// images, body, proof, or publication metadata merely to transport caller data.
fn copy_checked_request(
    value: &serde_json::Value,
) -> Result<bamboo_domain::SessionSkillRequest, ()> {
    let selections = value
        .get("selections")
        .and_then(serde_json::Value::as_array)
        .ok_or(())?;
    if selections.is_empty() || selections.len() > 32 {
        return Err(());
    }
    let mode = match value.get("mode") {
        None | Some(serde_json::Value::Null) => None,
        Some(value) => {
            let mode = value.as_str().ok_or(())?;
            if mode.is_empty()
                || mode.len() > 64
                || !mode
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            {
                return Err(());
            }
            Some(mode)
        }
    };
    // Bound every original args tree before copying any selection. Existing
    // I-W validation supplies nonrecursive depth/node/compact-byte checks.
    for selection in selections {
        bamboo_domain::SessionSkillSelection::validate_borrowed(
            selection
                .get("id")
                .and_then(serde_json::Value::as_str)
                .ok_or(())?,
            selection
                .get("source")
                .and_then(serde_json::Value::as_str)
                .ok_or(())?,
            selection
                .get("revision")
                .and_then(serde_json::Value::as_u64)
                .ok_or(())?,
            selection.get("args").unwrap_or(&serde_json::Value::Null),
        )
        .map_err(|_| ())?;
    }
    let request = bamboo_domain::SessionSkillRequest {
        selections: selections
            .iter()
            .map(|selection| bamboo_domain::SessionSkillSelection {
                id: selection["id"].as_str().unwrap().to_owned(),
                source: selection["source"].as_str().unwrap().to_owned(),
                revision: selection["revision"].as_u64().unwrap(),
                args: selection.get("args").cloned().unwrap_or_default(),
            })
            .collect(),
        mode: mode.map(str::to_owned),
    };
    request.validate().map_err(|_| ())?;
    Ok(request)
}

/// Host-only continuation of one still-live Anthropic bootstrap. The offer is
/// produced by the provider and cannot be reconstructed from HTTP/history.
#[async_trait::async_trait]
pub trait LiveBootstrapHost: Send + Sync {
    /// The returned lifetime removes this exact offer when the provider future
    /// ends. Implementations must bind owner, persistence and offer gate.
    async fn register(
        &self,
        owner: bamboo_domain::RootActorRuntimeWrite,
        proof: bamboo_domain::LiveBootstrapProof,
        persistence: Arc<dyn RuntimeSessionPersistence>,
        inbox: Arc<dyn bamboo_domain::SessionInboxPort>,
        offer: bamboo_llm::retry::LiveBootstrapOffer,
    ) -> std::io::Result<Box<dyn Send>>;
}

pub(crate) struct SessionModelRouter {
    pub config: Arc<tokio::sync::RwLock<bamboo_llm::Config>>,
    pub registry: Arc<bamboo_llm::ProviderRegistry>,
    pub sessions: crate::session_cache::SessionCache,
}

/// Configuration for the agent loop.
///
/// Each execution snapshots the global configuration (#44). The interactive
/// Host can apply an explicit Session model or reasoning selection before each
/// primary request. Auxiliary and vision resolvers, validated model limits
/// and the guardian spawner also resolve their targets when used.
#[non_exhaustive]
pub struct AgentLoopConfig {
    /// Keep tool guidance stable while activation updates append to model context.
    pub freeze_tool_exposure_for_cache: bool,
    /// Host-installed exact Assignment/Run permit; never taken from model args.
    pub(crate) ticket_worker_plan: Option<Arc<dyn crate::ticket_worker_plan::WorkerLocalPlan>>,
    pub(crate) system_prompt: Option<String>,
    pub(crate) paced_loop_turn: Option<super::paced_loop_wakeup::PacedLoopTurn>,
    /// Skill IDs that are disabled globally for this execution.
    pub(crate) disabled_skill_ids: BTreeSet<String>,
    /// Optional explicit skill selection for this execution.
    /// When set, only these skill IDs are considered for skill context and allowlists.
    pub(crate) selected_skill_ids: Option<Vec<String>>,
    /// Optional active skill mode for this execution.
    ///
    /// When set, skill discovery prefers `skills-<mode>` directories over generic
    /// directories for the same skill id.
    pub(crate) selected_skill_mode: Option<String>,
    /// Untrusted inputs supplied by this startup call, never inferred.
    pub(crate) initial_untrusted_inputs: Option<UntrustedExecutionInputs>,
    pub(crate) sdk_skill_execution_host: Option<Arc<dyn SdkSkillExecutionHost>>,
    pub(crate) workspace_execution_host: Option<Arc<dyn WorkspaceExecutionHost>>,
    pub(crate) additional_tool_schemas: Vec<ToolSchema>,
    pub(crate) tool_registry: Arc<ToolRegistry>,
    pub(crate) skill_manager: Option<Arc<SkillManager>>,
    /// Stable Project identity/resource resolver. The server wires the
    /// authoritative registry adapter once on `AgentRuntimeBuilder`.
    pub(crate) project_context_resolver:
        Option<Arc<crate::project_context::ProjectContextResolver>>,
    /// If true, skip appending the initial user message (already present in session).
    pub(crate) skip_initial_user_message: bool,
    /// Optional storage for persisting session changes
    pub(crate) storage: Option<Arc<dyn Storage>>,
    /// Optional runtime persistence for non-authoritative session saves.
    /// When set, engine save sites use this instead of `storage` for writes.
    pub(crate) persistence: Option<Arc<dyn RuntimeSessionPersistence>>,
    pub(crate) guidance_active_run_id: Option<String>,
    /// Durable logical-session inbox admitted at safe round boundaries.
    pub(crate) session_inbox: Option<Arc<dyn bamboo_domain::SessionInboxPort>>,
    /// Restricted to the continuing Work owner at provider boundaries.
    pub(crate) work_peer_inbox: Option<Arc<dyn bamboo_domain::SessionInboxPort>>,
    pub(crate) mcp_task_messenger: Option<Arc<crate::SessionMessenger>>,
    pub(crate) live_bootstrap_host: Option<Arc<dyn LiveBootstrapHost>>,
    pub(crate) interrupted_resume_context: bool,
    pub(crate) gold_target_resolver: Option<GoldTargetResolver>,
    pub(crate) host_gold_run: Option<Arc<crate::runtime::host_gold::HostGoldRun>>,
    /// Active-owner wake generation. The loop consumes this at the same safe
    /// boundary where it drains SessionInbox; it never interrupts an in-flight
    /// provider/tool operation.
    pub(crate) session_activation_notifications:
        Option<Arc<parking_lot::Mutex<tokio::sync::watch::Receiver<u64>>>>,
    pub(crate) session_update_router:
        Option<Arc<crate::session_activation::SessionActivationRouter>>,
    /// Optional attachment reader for resolving `bamboo-attachment://...` references
    /// into `data:` URLs for upstream providers. This must not mutate session storage.
    pub(crate) attachment_reader: Option<Arc<dyn AttachmentReader>>,
    /// Optional asynchronous metrics collector
    pub(crate) metrics_collector: Option<MetricsCollector>,
    /// Captured when the selected primary provider, model and effort are applied.
    pub(crate) session_model_revision: Option<u64>,
    pub(crate) session_model_router: Option<Arc<crate::runtime::config::SessionModelRouter>>,
    /// Model name used for metrics attribution
    pub(crate) model_name: Option<String>,
    /// Fast/cheap model for lightweight tasks (task evaluation, search, etc.).
    ///
    /// Call sites may fall back to `model_name` when this is unset.
    pub(crate) fast_model_name: Option<String>,
    /// Optional provider override for lightweight fast-model LLM calls.
    pub(crate) fast_model_provider: Option<Arc<dyn LLMProvider>>,
    /// Process-wide concurrency ceiling for low-priority auxiliary evaluation
    /// requests sharing the same provider allocation and model. Foreground
    /// requests do not acquire this budget.
    pub(crate) auxiliary_evaluation_max_concurrency: usize,
    /// Fast/cheap model for memory/background tasks.
    ///
    /// Resolution follows the shared dedicated → fast → chat fallback chain.
    pub(crate) background_model_name: Option<String>,

    /// Model for planning/coordination tasks (task decomposition, architecture).
    /// Falls back to `model_name` when unset.
    pub(crate) planning_model_name: Option<String>,
    /// Model for search/navigation tasks (grep, file listing, symbol resolution).
    /// Falls back to `fast_model_name` when unset.
    pub(crate) search_model_name: Option<String>,
    /// Custom instructions for conversation summarization, injected into the
    /// LLM summary prompt. Lets users control what the summary focuses on.
    ///
    /// Resolution order: session-level > config-level > built-in defaults.
    pub(crate) compression_instructions: Option<String>,
    /// Desired final summary size relative to the raw source tokens represented
    /// by it. Values are normalized at the compression boundary.
    pub(crate) summary_target_ratio: f64,
    /// Frozen host context-management strategy for this run. Missing public
    /// configuration selects the exact-history retrieval window.
    pub(crate) context_management: bamboo_config::ContextManagementConfig,
    pub(crate) rebuild_summary_part: Option<String>,
    pub(crate) context_compactions: Option<super::context_compaction::ContextCompactions>,
    pub(crate) segment_warmups: Option<super::context_compaction::SegmentWarmups>,
    pub(crate) background_message_summaries:
        Option<super::context_compaction::BackgroundMessageSummaries>,
    /// Most recent automatic summary that timed out during generation or
    /// returned a summary above its archive target. Each Run starts empty.
    pub(crate) automatic_message_summary_no_progress:
        parking_lot::Mutex<Option<super::context_compaction::AutomaticMessageSummaryNoProgress>>,
    /// Safe request ceiling as a percentage of the selected summarization
    /// model's context window.
    pub(crate) summary_safe_window_percent: u8,
    /// Dedicated model for summarization. Falls back to `background_model_name`.
    pub(crate) summarization_model_name: Option<String>,
    /// Optional provider override for memory/background model LLM calls.
    ///
    /// When set, memory recall rerank and other memory/background tasks use this
    /// provider instead of the shared agent loop provider.
    pub(crate) background_model_provider: Option<Arc<dyn LLMProvider>>,
    /// Optional provider override for summarization / context compression calls.
    ///
    /// When set, conversation/task summarization uses this provider instead of
    /// the shared agent loop provider.
    pub(crate) summarization_model_provider: Option<Arc<dyn LLMProvider>>,
    /// Provider routing key used for provider-specific request behavior.
    ///
    /// In multi-instance mode this may be the instance id.
    pub(crate) provider_name: Option<String>,
    /// Underlying provider type (for example `openai`, `anthropic`, `gemini`).
    ///
    /// This is distinct from `provider_name` so provider-specific behavior can
    /// remain correct when routing keys are instance ids.
    pub(crate) provider_type: Option<String>,
    /// Optional request-time reasoning effort override.
    pub(crate) reasoning_effort: Option<ReasoningEffort>,
    /// Bamboo application data directory (typically `~/.bamboo`).
    ///
    /// Used by runtime features that persist auxiliary artifacts outside the
    /// session store, such as durable plan mode files under `~/.bamboo/plan`.
    pub(crate) app_data_dir: Option<PathBuf>,
    /// Tool names that should be excluded from schemas sent to the LLM.
    pub(crate) disabled_tools: BTreeSet<String>,
    /// Token budget for context management (optional, defaults to model's limits)
    pub(crate) token_budget: Option<TokenBudget>,
    /// Host-owned model-limit section. The handle stays stable for the run;
    /// each budget resolution reads its immutable last-known-good snapshot.
    /// Standalone runtimes without this handle retain instance-local file loading.
    pub(crate) model_limits_section:
        Option<Arc<bamboo_config::LiveSection<bamboo_config::ModelLimitsSection>>>,
    /// Legacy `config.json` `model_limits` value, snapshotted from the live
    /// in-memory Config when this loop config is built. Consulted per model when
    /// the host section or standalone `model_limits.json` has no matching entry
    /// or cannot be loaded, so the engine never does a disk-reading `Config::new()`
    /// (which would also clobber the global env-var cache). #38.
    pub(crate) legacy_model_limits: Option<serde_json::Value>,
    /// Optional image fallback behavior applied to *LLM requests only* (never persisted).
    ///
    /// This is intended for text-only provider paths where image parts must be degraded
    /// (placeholder / OCR / error) without leaking into stored session history or UI.
    pub(crate) image_fallback: Option<ImageFallbackConfig>,
    /// Host-owned resolver only for ViewImage tool-result fallback. Direct
    /// conversation uploads/history never invoke it during preparation: a
    /// non-Vision main receives scoped references instead. Only a requested
    /// ViewImage call resolves the target; it never changes the main model.
    pub(crate) vision_model_resolver: Option<super::runner::image_fallback::VisionModelResolver>,
    /// Explicit legacy conversation conversion has a separate target port.
    pub(crate) legacy_vision_model_resolver:
        Option<super::runner::image_fallback::LegacyVisionModelResolver>,
    /// Descriptions already prepared for this round's retained images.
    ///
    /// Request-scoped only: it never persists, never crosses rounds, and is
    /// cleared whenever provider-relevant source state changes. A final-request
    /// checkpoint that changes nothing the provider is asked must not pay for the
    /// same nondeterministic Legacy Vision description again.
    pub(crate) vision_description_reuse:
        std::sync::Arc<super::runner::image_fallback::VisionDescriptionReuse>,
    /// A single stable request head, private to this execution.
    pub(crate) frame_manager: super::runner::round_lifecycle::FrameManager,
    /// Content-checked message digests shared by projections of this run.
    pub(crate) message_digests: super::runner::round_lifecycle::MessageDigests,
    /// Feature flags controlling prompt-time memory injection behavior.
    pub(crate) prompt_memory_flags: PromptMemoryFlags,
    /// The Host's Jiandu store when Project Dream orientation is enabled.
    pub(crate) project_dream_store: Option<bamboo_memory::memory_store::MemoryStore>,
    /// Maximum tool calls allowed per round (default: 80).
    pub(crate) max_tool_calls_per_round: usize,
    /// Maximum consecutive failures per tool before circuit breaker (default: 3).
    pub(crate) max_consecutive_failures_per_tool: usize,
    /// Per-tool execution timeout in seconds (default: 120).
    pub(crate) per_tool_timeout_secs: u64,
    /// Parallel batch execution timeout in seconds (default: 300).
    pub(crate) parallel_batch_timeout_secs: u64,
    /// Resolved LLM stream transport/semantic watchdog policy. The same value
    /// is passed to main response streams and auxiliary silent streams.
    pub(crate) stream_timeout: bamboo_config::StreamTimeoutConfig,
    /// Main bootstrap only; never inherited by auxiliary or child requests.
    pub(crate) upstream_retry: bamboo_llm::retry::UpstreamRetry,
    /// Permission mode for this execution (default: None = use PermissionConfig's mode).
    pub(crate) permission_mode: Option<PermissionMode>,
    /// Live settings also apply to executions without interactive model switching.
    pub(crate) capability_settings: Option<Arc<tokio::sync::RwLock<bamboo_llm::Config>>>,
    /// Read once at the round boundary so budget projection, discovery and
    /// the outgoing request see the same Host facts. Never persisted.
    pub(crate) capability_observations:
        bamboo_orchestration::session_capabilities::HostObservations,
    pub(crate) team_observer:
        Option<std::sync::Weak<dyn crate::session_app::child_session::ChildSessionPort>>,
    pub(crate) prior_team:
        Vec<crate::session_app::child_completion_coordinator::team_continuity::TeamMember>,
    /// Current round only. A schema cannot prove ownership of exec_command.
    pub(crate) native_exec_guidance: bool,
    /// Current request only. Requires a Host-checked local Read assignment
    /// or an explicit dispatch-only parent. Never a grant or a history flag.
    pub(crate) compact_read_context: bool,
    /// Advisory candidate for this round only. Revalidated at request construction.
    pub(crate) team_recheck: Option<bamboo_orchestration::parent_work::TeamReview>,
    /// Optional Gold observe-only evaluator configuration.
    ///
    /// When `None` or `enabled == false`, Gold evaluation is disabled and the
    /// existing execute/respond/resume loop remains unchanged.
    pub(crate) gold_config: Option<GoldConfig>,
    /// Optional guardian adversarial-review gate configuration. When `None` or
    /// `enabled == false`, the guardian terminal gate is inactive.
    pub(crate) guardian_config: Option<GuardianConfig>,
    /// Late-bound spawner for the guardian reviewer child. `None` (the default)
    /// leaves the guardian gate inert even when `guardian_config.enabled` is set,
    /// since the runner cannot create a child without it. Wired by the server.
    pub(crate) guardian_spawner: Option<Arc<dyn GuardianSpawner>>,
    /// Late-bound hook that arranges a self-resume for a session suspended
    /// waiting on background Bash shells (issue #84 Phase 2b). `None` (the
    /// default) leaves the bash suspend gate inert: the gate refuses to suspend
    /// without a wired hook, so a session can never strand itself without a
    /// resume path. Wired by the server (the completion coordinator impl).
    pub(crate) bash_resume_hook: Option<Arc<dyn BashResumeHook>>,
    /// Late-bound sink that pushes a completed background Bash shell's result
    /// into this session's loop (issue #84 Phase 2b follow-up) — injected at the
    /// next round boundary while the loop is actively iterating, or delivered via
    /// resume when it is idle. Threaded onto the tool dispatch context (like
    /// `can_async_resume`) so the Bash tool can hand it to the shell's
    /// completion-poll task. `None` (the default) leaves the push inert; the
    /// durable end-of-turn suspend/poll backstop (`bash_resume_hook`) still runs.
    /// Wired by the server (the completion coordinator impl).
    pub(crate) bash_completion_sink: Option<Arc<dyn bamboo_agent_core::BashCompletionSink>>,
    /// Late-bound delegate that routes a child's gated-tool approval request up
    /// to its parent (Phase 2). `None` (the default) leaves child gating on its
    /// legacy path. Wired by the server.
    pub(crate) approval_delegate: Option<Arc<dyn ApprovalDelegate>>,
    /// Frozen lifecycle-hook registry for this run. The default registry is
    /// empty, and every seam checks `has_hooks_for` before constructing payloads.
    pub(crate) hook_runner: Arc<HookRunner>,
    /// Enable dynamic per-round model routing based on task complexity.
    /// When true, the pipeline classifies complexity at each round end and
    /// stores the result in session metadata.
    pub(crate) features_dynamic_model_routing: bool,
    /// Opt-in, single auxiliary check before publishing a final answer.
    pub(crate) features_final_evidence_check: bool,
    /// Optional per-round resolver for auxiliary model settings that should
    /// follow live global config rather than stay frozen for the whole run.
    ///
    /// The main chat model remains session/request scoped; this hook is only
    /// for fast/background/planning/search/summarization helpers.
    pub(crate) auxiliary_model_resolver:
        Option<Arc<dyn Fn() -> AuxiliaryModelConfig + Send + Sync>>,
    /// Override only the background pair without changing other resolver semantics.
    pub(crate) background_model_resolver: Option<BackgroundModelResolver>,
    /// Resolve resume summary and background using the same live snapshot.
    pub(crate) resume_auxiliary_resolver: Option<ResumeAuxiliaryResolver>,
    /// Optional per-round resolver for the disabled tool/skill sets so they follow
    /// LIVE global config instead of staying frozen for the whole run. Returns the
    /// current `(disabled_tools, disabled_skill_ids)`. When `None`, the snapshotted
    /// `disabled_tools` / `disabled_skill_ids` fields below are used (#44 behavior).
    /// Re-resolved each round at the tool-schema filter, so disabling/re-enabling a
    /// tool mid-run takes effect on the next round. #136.
    pub(crate) disabled_filter_resolver: Option<DisabledFilterResolver>,
    /// Resolve usage guidance against the current session and final request
    /// surface, including changes made by capability discovery or fallback.
    pub(crate) guidance_executor: Option<Arc<dyn bamboo_agent_core::ToolExecutor>>,
    /// Per-run resource guardrails (issue #221): already resolved — the
    /// per-request override merged over the config-level default (see
    /// [`AgentRuntime::execute`](crate::runtime::runtime::AgentRuntime::execute)).
    /// Checked after every round; exceeding a configured limit gracefully
    /// stops the run. Includes the run's round cap (`max_rounds`): `None`
    /// means unlimited rounds (the historical hard-coded 200 was removed);
    /// a configured cap keeps the issue #29 exhaustion contract (metadata
    /// stamp, visible notification, exactly one final summary turn).
    pub(crate) run_budget: bamboo_config::RunBudgetConfig,
    pub(crate) run_deadline: Option<RunDeadline>,
    pub(crate) counted_loop: Option<super::counted_loop::CountedLoopConfig>,
    pub(crate) loop_control: Option<super::loop_control::LoopControlConfig>,
}

impl AgentLoopConfig {
    /// A host-prestarted loop or the sole model-started generation in this run.
    pub(crate) fn effective_counted_loop(&self) -> Option<&super::counted_loop::CountedLoopConfig> {
        self.counted_loop
            .as_ref()
            .or_else(|| self.loop_control.as_ref().and_then(|c| c.active_counted()))
    }

    /// Data-only execution transport. This accessor does not classify or grant.
    pub fn initial_untrusted_inputs(&self) -> Option<&UntrustedExecutionInputs> {
        self.initial_untrusted_inputs.as_ref()
    }
}

impl Default for AgentLoopConfig {
    fn default() -> Self {
        Self {
            freeze_tool_exposure_for_cache: true,
            ticket_worker_plan: None,
            system_prompt: None,
            paced_loop_turn: None,
            disabled_skill_ids: BTreeSet::new(),
            selected_skill_ids: None,
            selected_skill_mode: None,
            initial_untrusted_inputs: None,
            sdk_skill_execution_host: None,
            workspace_execution_host: None,
            additional_tool_schemas: Vec::new(),
            tool_registry: Arc::new(ToolRegistry::new()),
            skill_manager: None,
            project_context_resolver: None,
            skip_initial_user_message: false,
            storage: None,
            persistence: None,
            guidance_active_run_id: None,
            session_inbox: None,
            work_peer_inbox: None,
            mcp_task_messenger: None,
            live_bootstrap_host: None,
            interrupted_resume_context: false,
            gold_target_resolver: None,
            host_gold_run: None,
            session_activation_notifications: None,
            session_update_router: None,
            attachment_reader: None,
            metrics_collector: None,
            session_model_revision: None,
            session_model_router: None,
            model_name: None,
            fast_model_name: None,
            fast_model_provider: None,
            auxiliary_evaluation_max_concurrency: DEFAULT_AUXILIARY_EVALUATION_MAX_CONCURRENCY,
            background_model_name: None,
            planning_model_name: None,
            search_model_name: None,
            compression_instructions: None,
            summary_target_ratio: 0.20,
            context_management: bamboo_config::ContextManagementConfig::default(),
            rebuild_summary_part: None,
            context_compactions: None,
            segment_warmups: None,
            background_message_summaries: None,
            automatic_message_summary_no_progress: Default::default(),
            summary_safe_window_percent: 80,
            summarization_model_name: None,
            background_model_provider: None,
            summarization_model_provider: None,
            provider_name: None,
            provider_type: None,
            reasoning_effort: None,
            app_data_dir: None,
            disabled_tools: BTreeSet::new(),
            token_budget: None,
            model_limits_section: None,
            legacy_model_limits: None,
            image_fallback: None,
            vision_model_resolver: None,
            legacy_vision_model_resolver: None,
            vision_description_reuse: Default::default(),
            frame_manager: Default::default(),
            message_digests: Default::default(),
            prompt_memory_flags: PromptMemoryFlags::default(),
            project_dream_store: None,
            max_tool_calls_per_round: 80,
            max_consecutive_failures_per_tool: 3,
            per_tool_timeout_secs: 120,
            parallel_batch_timeout_secs: 300,
            stream_timeout: bamboo_config::StreamTimeoutConfig::default(),
            upstream_retry: Default::default(),
            permission_mode: None,
            capability_settings: None,
            capability_observations: Default::default(),
            team_observer: None,
            prior_team: Vec::new(),
            native_exec_guidance: false,
            compact_read_context: false,
            team_recheck: None,
            gold_config: None,
            guardian_config: None,
            guardian_spawner: None,
            bash_resume_hook: None,
            bash_completion_sink: None,
            approval_delegate: None,
            hook_runner: Arc::new(HookRunner::new()),
            features_dynamic_model_routing: false,
            features_final_evidence_check: false,
            auxiliary_model_resolver: None,
            background_model_resolver: None,
            resume_auxiliary_resolver: None,
            disabled_filter_resolver: None,
            guidance_executor: None,
            run_budget: bamboo_config::RunBudgetConfig::default(),
            run_deadline: None,
            counted_loop: None,
            loop_control: None,
        }
    }
}

impl AgentLoopConfig {
    /// Resolve one coherent global auxiliary-model snapshot. A live resolver's
    /// empty result is authoritative; only callers without one use the startup
    /// fields (SDK and standalone-loop compatibility).
    pub(crate) fn resolve_auxiliary_models(&self) -> AuxiliaryModelConfig {
        let mut models = self
            .auxiliary_model_resolver
            .as_ref()
            .map(|resolver| resolver())
            .unwrap_or_else(|| AuxiliaryModelConfig {
                fast_model_name: self.fast_model_name.clone(),
                fast_model_provider: self.fast_model_provider.clone(),
                background_model_name: self.background_model_name.clone(),
                planning_model_name: self.planning_model_name.clone(),
                search_model_name: self.search_model_name.clone(),
                summarization_model_name: self.summarization_model_name.clone(),
                background_model_provider: self.background_model_provider.clone(),
                summarization_model_provider: self.summarization_model_provider.clone(),
                summarization_model_error: None,
                summarization_route_digest: None,
            });
        if let Some(resolve) = &self.background_model_resolver {
            let background = resolve(self.provider_name.as_deref().unwrap_or_default());
            models.background_model_name =
                background.as_ref().map(|model| model.model_name.clone());
            models.background_model_provider = background.map(|model| model.provider);
        }
        if let Some(resolve) = &self.resume_auxiliary_resolver {
            models.summarization_route_digest = None;
            let (summary, background) = resolve();
            models.background_model_name =
                background.as_ref().map(|model| model.model_name.clone());
            models.background_model_provider = background.map(|model| model.provider);
            match summary {
                Ok(summary) => {
                    models.summarization_model_name =
                        summary.as_ref().map(|model| model.model_name.clone());
                    models.summarization_model_provider = summary.map(|model| model.provider);
                    models.summarization_model_error = None;
                }
                Err(error) => {
                    models.summarization_model_name = None;
                    models.summarization_model_provider = None;
                    models.summarization_model_error = Some(error.to_string());
                }
            }
        }
        models
    }

    pub fn bind_ticket_worker_plan(
        &mut self,
        plan: Arc<dyn crate::ticket_worker_plan::WorkerLocalPlan>,
    ) {
        self.ticket_worker_plan = Some(plan);
    }
    /// Live `(disabled_tools, disabled_skill_ids)` for the current round: the
    /// resolver if one is wired (#136 — follows live global config between
    /// rounds), else the per-run snapshot (#44 frozen behavior). `Cow` avoids
    /// cloning the snapshot in the common no-resolver path (SDK / tests).
    pub(crate) fn resolve_disabled_filters(
        &self,
    ) -> (
        std::borrow::Cow<'_, BTreeSet<String>>,
        std::borrow::Cow<'_, BTreeSet<String>>,
    ) {
        match &self.disabled_filter_resolver {
            Some(resolver) => {
                let (tools, skills) = resolver();
                (
                    std::borrow::Cow::Owned(tools),
                    std::borrow::Cow::Owned(skills),
                )
            }
            None => (
                std::borrow::Cow::Borrowed(&self.disabled_tools),
                std::borrow::Cow::Borrowed(&self.disabled_skill_ids),
            ),
        }
    }

    /// The active session goal to surface to the main agent, or `None` when
    /// Gold is disabled or no goal is set. Falls back to the legacy
    /// `evaluation_prompt` for back-compat via [`GoldConfig::effective_goal`].
    pub fn active_goal(&self) -> Option<&str> {
        self.gold_config
            .as_ref()
            .filter(|cfg| cfg.enabled)
            .and_then(GoldConfig::effective_goal)
    }

    /// Whether the Codex-style autonomous goal loop is active for this run.
    ///
    /// This requires Gold to be enabled, a goal to be set, AND auto-continue to
    /// be on. Only then is the `update_goal` self-report tool surfaced to the
    /// model and the terminal double-check allowed to veto a premature stop.
    /// Gold observation is controlled independently of terminal continuation.
    pub fn goal_loop_active(&self) -> bool {
        self.gold_config.as_ref().is_some_and(|cfg| {
            cfg.enabled && cfg.auto_continue_enabled && cfg.effective_goal().is_some()
        })
    }

    /// The post-round observer uses the Gold switch for observe-only sessions.
    /// Autonomous Goal sessions explicitly enable post-round observation.
    pub(crate) fn post_round_gold_config(&self) -> Option<&GoldConfig> {
        self.gold_config.as_ref().filter(|gold| {
            gold.enabled && (gold.post_round_evaluation_enabled || !self.goal_loop_active())
        })
    }

    /// Whether the guardian review gate is active for this run: a spawner is
    /// wired (so the runner can actually create the reviewer child) AND the
    /// config is present and enabled.
    pub fn guardian_active(&self) -> bool {
        self.guardian_spawner.is_some()
            && self.guardian_config.as_ref().is_some_and(|cfg| cfg.enabled)
    }

    /// Maximum guardian review passes for this run (the budget). `0` when no
    /// guardian config is set.
    pub fn guardian_max_reviews(&self) -> u32 {
        self.guardian_config
            .as_ref()
            .map_or(0, |cfg| cfg.max_reviews)
    }

    /// The reviewer model override, if a guardian config sets one.
    pub fn guardian_model(&self) -> Option<&str> {
        self.guardian_config
            .as_ref()
            .and_then(|cfg| cfg.model_name.as_deref())
    }

    /// Whether child→parent approval delegation is wired for this run.
    pub fn delegation_active(&self) -> bool {
        self.approval_delegate.is_some()
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod execution_input_tests {
    use super::*;
    fn request() -> bamboo_domain::SessionSkillRequest {
        bamboo_domain::SessionSkillRequest {
            selections: vec![bamboo_domain::SessionSkillSelection {
                id: "exact Case".into(),
                source: "builtin".into(),
                revision: 1,
                args: serde_json::json!({"raw":"保持原样"}),
            }],
            mode: None,
        }
    }
    #[test]
    fn execution_input_owned_bounds_and_old_config_default() {
        assert!(AgentLoopConfig::default()
            .initial_untrusted_inputs()
            .is_none());
        let request = request();
        let input = UntrustedInputObservation::new("exact-input", Some(&request)).unwrap();
        assert_eq!(input.input_id(), "exact-input");
        assert_eq!(input.request(), Some(&request));
        for id in [
            "",
            " leading",
            "trailing ",
            "unsafe/id",
            "unsafe\\id",
            "unsafe..id",
        ] {
            assert!(UntrustedInputObservation::new(id, None).is_none());
        }
        assert!(UntrustedInputObservation::new(&"a".repeat(257), None).is_none());
        assert!(UntrustedExecutionInputs::new(Vec::new()).is_none());
        let batch = UntrustedExecutionInputs::new(
            (0..128)
                .map(|i| {
                    UntrustedInputObservation::new(&format!("input-{i}"), Some(&request)).unwrap()
                })
                .collect(),
        )
        .unwrap();
        assert_eq!(batch.observations().len(), 128);
        assert_eq!(batch.observations()[127].input_id(), "input-127");
        assert!(UntrustedExecutionInputs::new(
            (0..129)
                .map(|i| UntrustedInputObservation::new(&format!("input-{i}"), None).unwrap())
                .collect()
        )
        .is_none());
        assert!(UntrustedExecutionInputs::new(vec![
            UntrustedInputObservation::new("same", None).unwrap(),
            UntrustedInputObservation::new("same", None).unwrap()
        ])
        .is_none());
        let mut malformed = request;
        malformed.selections[0].args = (0..65).fold(serde_json::Value::Null, |v, _| {
            serde_json::Value::Array(vec![v])
        });
        assert!(UntrustedInputObservation::new("deep", Some(&malformed)).is_none());
    }
    #[test]
    fn execution_input_only_explicit_checked_commit_slice_copies_request_fields() {
        let request = request();
        let mut user = bamboo_domain::SessionMessageEnvelope::user_input("target", "ordinary");
        if let bamboo_domain::SessionMessageBody::Content(content) = &mut user.body {
            content.skill_request = Some(request.clone());
        }
        let id = user.id.to_string();
        let plain = user.to_provider_message().unwrap();
        let root = user
            .with_root_chat_prompt("system prompt is not retained".into())
            .unwrap()
            .to_provider_message()
            .unwrap();
        for message in [plain, root] {
            let batch = UntrustedExecutionInputs::from_committed_messages(&[message]).unwrap();
            assert_eq!(batch.observations().len(), 1);
            assert_eq!(batch.observations()[0].input_id(), id);
            assert_eq!(batch.observations()[0].request(), Some(&request));
        }
        let text = bamboo_agent_core::Message::user("{\"skill_request\":\"fragment\"}");
        assert!(UntrustedExecutionInputs::from_committed_messages(&[text]).is_none());
        assert!(UntrustedExecutionInputs::from_committed_messages(&[]).is_none());
    }
}

#[cfg(test)]
mod sdk_acceptance_tests {
    use super::*;
    use crate::runtime::managers::lifecycle::BoundedInputRequestBatch;
    use bamboo_agent_core::{Message, Role, Session};
    use tokio_util::sync::CancellationToken;

    struct Repository {
        stored: std::sync::Mutex<Option<Session>>,
        reject: bool,
        corrupt: bool,
    }
    #[async_trait::async_trait]
    impl RuntimeSessionPersistence for Repository {
        async fn save_runtime_session(&self, session: &mut Session) -> std::io::Result<()> {
            if self.reject {
                return Err(std::io::Error::other("checkpoint refused"));
            }
            let mut accepted = session.clone();
            if self.corrupt {
                accepted
                    .messages
                    .iter_mut()
                    .find(|message| message.role == Role::User)
                    .unwrap()
                    .content
                    .push_str(" changed");
            }
            *self.stored.lock().unwrap() = Some(accepted);
            Ok(())
        }
        async fn checkpoint_runtime_session(&self, session: &mut Session) -> std::io::Result<()> {
            self.save_runtime_session(session).await
        }
        async fn load_runtime_session(&self, _: &str) -> std::io::Result<Option<Session>> {
            Ok(self.stored.lock().unwrap().clone())
        }
    }
    fn repository(reject: bool, corrupt: bool) -> Arc<dyn RuntimeSessionPersistence> {
        Arc::new(Repository {
            stored: Default::default(),
            reject,
            corrupt,
        })
    }

    fn nonzero_conversation(session: &mut Session) {
        session.conversation_reset = Some(bamboo_domain::ConversationResetState {
            schema_version: 1,
            conversation_revision: 1,
            receipts: vec![bamboo_domain::ConversationResetReceipt {
                operation_id: format!("0:{}", uuid::Uuid::new_v4()),
                birth_token: session.root_mode_birth_token(),
                expected_snapshot_sha256: "a".repeat(64),
                previous_revision: 0,
                conversation_revision: 1,
                retained_system_messages: 0,
                reset_at: session.updated_at,
            }],
        });
    }

    struct ConversationChangingRepository {
        stored: std::sync::Mutex<Option<Session>>,
        mutate_caller: bool,
    }
    #[async_trait::async_trait]
    impl RuntimeSessionPersistence for ConversationChangingRepository {
        async fn save_runtime_session(&self, session: &mut Session) -> std::io::Result<()> {
            let mut accepted = session.clone();
            if let Some(state) = accepted.conversation_reset.as_mut() {
                state.receipts[0].expected_snapshot_sha256 = "b".repeat(64);
            } else {
                nonzero_conversation(&mut accepted);
            }
            if self.mutate_caller {
                *session = accepted.clone();
            }
            *self.stored.lock().unwrap() = Some(accepted);
            Ok(())
        }
        async fn checkpoint_runtime_session(&self, session: &mut Session) -> std::io::Result<()> {
            self.save_runtime_session(session).await
        }
        async fn load_runtime_session(&self, _: &str) -> std::io::Result<Option<Session>> {
            Ok(self.stored.lock().unwrap().clone())
        }
    }

    #[async_trait::async_trait]
    impl bamboo_domain::Storage for ConversationChangingRepository {
        async fn save_session(&self, session: &Session) -> std::io::Result<()> {
            *self.stored.lock().unwrap() = Some(session.clone());
            Ok(())
        }
        async fn load_session(&self, _: &str) -> std::io::Result<Option<Session>> {
            Ok(self.stored.lock().unwrap().clone())
        }
        async fn delete_session(&self, _: &str) -> std::io::Result<bool> {
            Err(std::io::Error::other("fixture never deletes a Session"))
        }
    }

    #[derive(Default)]
    struct SealLoopProbe {
        provider_calls: std::sync::atomic::AtomicUsize,
        tool_calls: std::sync::atomic::AtomicUsize,
        setup_calls: std::sync::atomic::AtomicUsize,
    }
    #[async_trait::async_trait]
    impl bamboo_llm::LLMProvider for SealLoopProbe {
        async fn chat_stream(
            &self,
            _: &[Message],
            _: &[bamboo_agent_core::tools::ToolSchema],
            _: Option<u32>,
            _: &str,
        ) -> bamboo_llm::provider::Result<bamboo_llm::LLMStream> {
            self.provider_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(Box::pin(futures::stream::iter(vec![
                Ok(bamboo_llm::LLMChunk::Token("synthetic complete".into())),
                Ok(bamboo_llm::LLMChunk::Done),
            ])))
        }
    }
    #[async_trait::async_trait]
    impl bamboo_agent_core::tools::ToolExecutor for SealLoopProbe {
        async fn execute(
            &self,
            _: &bamboo_agent_core::tools::ToolCall,
        ) -> Result<bamboo_agent_core::tools::ToolResult, bamboo_agent_core::tools::ToolError>
        {
            self.tool_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err(bamboo_agent_core::tools::ToolError::Execution(
                "no fixture tools".into(),
            ))
        }
        fn list_tools(&self) -> Vec<bamboo_agent_core::tools::ToolSchema> {
            vec![]
        }
    }
    #[async_trait::async_trait]
    impl bamboo_agent_core::AgentHook for SealLoopProbe {
        fn point(&self) -> bamboo_domain::AgentHookPoint {
            bamboo_domain::AgentHookPoint::AfterSessionSetup
        }
        async fn run(
            &self,
            _: bamboo_domain::AgentHookPoint,
            _: &bamboo_domain::HookPayload,
            _: &Session,
        ) -> bamboo_domain::HookResult {
            self.setup_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            bamboo_domain::HookResult::Continue
        }
    }

    fn seal_loop_config(
        inputs: UntrustedExecutionInputs,
        persistence: Option<Arc<dyn RuntimeSessionPersistence>>,
        storage: Option<Arc<dyn bamboo_domain::Storage>>,
        probe: &Arc<SealLoopProbe>,
    ) -> AgentLoopConfig {
        let mut hooks = crate::runtime::HookRunner::new();
        hooks.register(probe.clone());
        AgentLoopConfig {
            initial_untrusted_inputs: Some(inputs),
            persistence,
            storage,
            skip_initial_user_message: true,
            model_name: Some("synthetic-seal-model".into()),
            hook_runner: Arc::new(hooks),
            prompt_memory_flags: PromptMemoryFlags {
                project_prompt_injection: false,
                relevant_recall: false,
                relevant_recall_rerank: false,
                project_first_dream: false,
                ledger_agenda: false,
            },
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn full_loop_stops_changed_or_invalid_seal_before_hooks_provider_and_complete() {
        for mutate_caller in [false, true] {
            for generation in ["advance", "same-revision", "invalid"] {
                let mut session = Session::new("sdk-full-seal-refusal", "model");
                if generation == "same-revision" {
                    nonzero_conversation(&mut session);
                }
                if generation == "invalid" {
                    session.conversation_reset = Some(Default::default());
                }
                let user = Message::user("synthetic current input");
                let inputs = producer(&session, &user, true);
                session.add_message(user);
                let repository = Arc::new(ConversationChangingRepository {
                    stored: std::sync::Mutex::new(Some(session.clone())),
                    mutate_caller,
                });
                let probe = Arc::new(SealLoopProbe::default());
                let config = seal_loop_config(
                    inputs,
                    Some(repository.clone()),
                    Some(repository.clone()),
                    &probe,
                );
                let (tx, mut rx) = tokio::sync::mpsc::channel(1024);
                let error = crate::runtime::runner::run_agent_loop_with_config(
                    &mut session,
                    "synthetic current input".into(),
                    tx,
                    probe.clone(),
                    probe.clone(),
                    CancellationToken::new(),
                    config,
                )
                .await
                .unwrap_err();
                assert!(
                    error.to_string().contains("session_conversation_changed:"),
                    "{generation}: {error}"
                );
                assert_eq!(
                    probe
                        .provider_calls
                        .load(std::sync::atomic::Ordering::SeqCst),
                    0
                );
                assert_eq!(
                    probe.tool_calls.load(std::sync::atomic::Ordering::SeqCst),
                    0
                );
                assert_eq!(
                    probe.setup_calls.load(std::sync::atomic::Ordering::SeqCst),
                    0
                );
                while let Ok(event) = rx.try_recv() {
                    assert!(!matches!(
                        event,
                        bamboo_agent_core::AgentEvent::Complete { .. }
                    ));
                }
                // The fake Host's accepted data is preserved, not rolled back
                // or relabelled not-executed by the input-observation consumer.
                assert!(repository
                    .stored
                    .lock()
                    .unwrap()
                    .as_ref()
                    .unwrap()
                    .conversation_reset
                    .is_some());
            }
        }
    }

    #[tokio::test]
    async fn full_loop_preserves_ordinary_optional_seal_failure_behavior() {
        let mut session = Session::new("sdk-optional-seal", "model");
        let user = Message::user("synthetic optional input");
        let inputs = producer(&session, &user, true);
        session.add_message(user);
        let probe = Arc::new(SealLoopProbe::default());
        let config = seal_loop_config(inputs, None, None, &probe);
        let (tx, _rx) = tokio::sync::mpsc::channel(1024);
        crate::runtime::runner::run_agent_loop_with_config(
            &mut session,
            "synthetic optional input".into(),
            tx,
            probe.clone(),
            probe.clone(),
            CancellationToken::new(),
            config,
        )
        .await
        .unwrap();
        assert!(
            probe
                .provider_calls
                .load(std::sync::atomic::Ordering::SeqCst)
                > 0
        );
        assert!(probe.setup_calls.load(std::sync::atomic::Ordering::SeqCst) > 0);
    }

    #[tokio::test]
    async fn sdk_input_seal_freezes_generation_before_a_custom_checkpoint_and_readback() {
        for mutate_caller in [false, true] {
            for same_revision in [false, true] {
                let mut session = Session::new("sdk-generation-seal", "model");
                if same_revision {
                    nonzero_conversation(&mut session);
                }
                let user = Message::user("exact id and digest still cannot cross conversation");
                let inputs = producer(&session, &user, true);
                session.add_message(user);
                let persistence: Arc<dyn RuntimeSessionPersistence> =
                    Arc::new(ConversationChangingRepository {
                        stored: Default::default(),
                        mutate_caller,
                    });
                let error = inputs
                    .seal_sdk_input(&mut session, Some(&persistence))
                    .await
                    .unwrap_err();
                assert!(error.to_string().contains("session_conversation_changed:"));
                assert!(
                    current(&inputs, &session).is_none(),
                    "cannot publish New input from a different conversation"
                );
            }
        }
    }
    fn producer(session: &Session, user: &Message, typed: bool) -> UntrustedExecutionInputs {
        UntrustedExecutionInputs::new(vec![UntrustedInputObservation::new(&user.id, None).unwrap()])
            .unwrap()
            .bind_sdk_append(
                "actual-sdk-execution".into(),
                SdkPendingInput {
                    session_id: session.id.clone(),
                    input_id: user.id.clone(),
                    header_digest: sdk_message_header_digest(user),
                    final_digest: typed.then(|| sdk_message_digest(user)),
                },
                None,
            )
    }
    fn current(
        inputs: &UntrustedExecutionInputs,
        session: &Session,
    ) -> Option<BoundedInputRequestBatch> {
        let (execution_id, observation) = inputs.take_startup_observation(&session.id).unwrap();
        assert_eq!(execution_id, "actual-sdk-execution");
        let mut current = None;
        observation.update_current(&mut current, &session.id, &execution_id);
        assert!(inputs.take_startup_observation(&session.id).is_none());
        current
    }
    #[tokio::test]
    async fn sdk_startup_requires_exact_checkpoint_and_preserves_request_absence_as_new() {
        let mut session = Session::new("sdk-accept", "model");
        let user = Message::user("final prepared");
        let inputs = producer(&session, &user, true);
        session.add_message(user.clone());
        inputs
            .seal_sdk_input(&mut session, Some(&repository(false, false)))
            .await
            .unwrap();
        let batch = current(&inputs, &session).unwrap();
        assert_eq!(batch.records().len(), 1);
        assert_eq!(batch.records()[0].input_id, user.id);
        assert_eq!(
            batch.records()[0].source,
            bamboo_domain::SessionMessageSource::User
        );
        assert!(batch.records()[0].request.is_none());
    }
    #[tokio::test]
    async fn sdk_startup_unknown_checkpoint_or_modified_final_user_stays_unavailable() {
        for (reject, corrupt, mutate, duplicate, wrong_session) in [
            (true, false, false, false, false),
            (false, true, false, false, false),
            (false, false, true, false, false),
            (false, false, false, true, false),
            (false, false, false, false, true),
        ] {
            let mut session = Session::new("sdk-deny", "model");
            let user = Message::user("prepared");
            let inputs = producer(&session, &user, true);
            session.add_message(user.clone());
            if mutate {
                session.messages[0].content.push_str(" changed");
            }
            if duplicate {
                session.add_message(user);
            }
            if wrong_session {
                session.id = "wrong".into();
            }
            assert!(inputs
                .seal_sdk_input(&mut session, Some(&repository(reject, corrupt)))
                .await
                .is_err());
            if wrong_session {
                assert!(inputs.take_startup_observation(&session.id).is_none());
            } else {
                assert!(current(&inputs, &session).is_none());
            }
        }
    }
    #[tokio::test]
    async fn sdk_legacy_hook_rewrite_is_bound_to_original_id_while_generic_history_is_unsealed() {
        let mut session = Session::new("sdk-string", "model");
        let user = Message::user("original");
        let inputs = producer(&session, &user, false);
        session.add_message(user.clone());
        session.messages[0].content = "real portable hook result".into();
        inputs
            .seal_sdk_input(&mut session, Some(&repository(false, false)))
            .await
            .unwrap();
        assert_eq!(
            current(&inputs, &session).unwrap().records()[0].input_id,
            user.id
        );
        let generic =
            UntrustedExecutionInputs::new(vec![
                UntrustedInputObservation::new(&user.id, None).unwrap()
            ])
            .unwrap();
        generic
            .seal_sdk_input(&mut session, Some(&repository(false, false)))
            .await
            .unwrap();
        assert!(generic.sdk_execution_id().is_none());
        assert!(generic.take_startup_observation(&session.id).is_none());
    }
    #[test]
    fn sdk_header_binding_accepts_only_the_canonical_prompt_changes() {
        let mut original = Message::user("canonical");
        original.content_parts = Some(vec![
            bamboo_domain::MessagePart::Text {
                text: "unrelated native text".into(),
            },
            bamboo_domain::MessagePart::Text {
                text: "canonical".into(),
            },
        ]);
        let digest = sdk_message_header_digest(&original);
        let mut prepared = original.clone();
        prepared.content = "canonical plus F".into();
        if let bamboo_domain::MessagePart::Text { text } =
            &mut prepared.content_parts.as_mut().unwrap()[1]
        {
            *text = prepared.content.clone();
        }
        assert_eq!(sdk_message_header_digest(&prepared), digest);
        prepared.id = "different".into();
        assert_ne!(sdk_message_header_digest(&prepared), digest);
        prepared = original;
        if let bamboo_domain::MessagePart::Text { text } =
            &mut prepared.content_parts.as_mut().unwrap()[0]
        {
            *text = "tampered".into();
        }
        assert_ne!(sdk_message_header_digest(&prepared), digest);
    }
}
