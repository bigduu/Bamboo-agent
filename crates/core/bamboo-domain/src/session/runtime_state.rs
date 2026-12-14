//! Structured agent runtime state — the "control plane" persisted alongside a Session.
//!
//! Where `Session.messages` records the *factual* conversation history and
//! `Session.metadata` stores lightweight key-value annotations, `AgentRuntimeState`
//! captures the structured lifecycle state of an agent execution: current phase,
//! round progress, suspension info, child session tracking, and hook checkpoints.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Schema version for forward-compatible deserialization.
pub const AGENT_RUNTIME_STATE_VERSION: u32 = 1;

// ---------------------------------------------------------------------------
// Status
// ---------------------------------------------------------------------------

/// Top-level status of an agent run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum AgentStatusState {
    #[default]
    Idle,
    Initializing,
    Running,
    Suspended,
    Finalizing,
    Completed,
    Cancelled,
    Failed,
}

// ---------------------------------------------------------------------------
// Sub-states
// ---------------------------------------------------------------------------

/// Round-level progress within an agent run.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
pub struct RoundRuntimeState {
    pub current_round: u32,
    /// Run's round cap, `None` = unlimited. Mirrors the budget field
    /// `RunBudgetConfig::max_rounds`; 0 never means unlimited.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rounds: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_round_id: Option<String>,
    /// Cumulative tool calls issued across every round of this run so far.
    /// Consulted by the per-run `max_tool_calls` budget guardrail (issue #221).
    pub total_tool_calls: u32,
    /// Cumulative actual (provider-reported) prompt tokens across every round
    /// of this run so far. Consulted by the per-run `max_total_tokens` budget
    /// guardrail (issue #221).
    pub total_prompt_tokens: u64,
    /// Cumulative actual (provider-reported) completion tokens across every
    /// round of this run so far. Consulted by the per-run `max_total_tokens`
    /// budget guardrail (issue #221).
    pub total_completion_tokens: u64,
    /// Cumulative `SubAgent` create calls issued across every round of this
    /// run so far. Consulted by the per-run `max_subagents` budget guardrail
    /// (issue #221).
    #[serde(default)]
    pub total_subagents_spawned: u32,
}

/// Prompt assembly tracking.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
pub struct PromptRuntimeState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub composer_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub section_flags: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub section_lengths: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub section_layout: Option<String>,
}

/// Tool surface tracking.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
pub struct ToolRuntimeState {
    pub schemas_resolved: bool,
    pub disabled_tool_count: u32,
    pub active_tool_calls: u32,
}

/// Memory and compression tracking.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
pub struct MemoryRuntimeState {
    pub external_memory_injected: bool,
    pub compression_events_count: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_compression_at: Option<DateTime<Utc>>,
    pub overflow_recovery_total: u32,
    pub overflow_recovery_consecutive: u32,
}

/// LLM provider tracking.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
pub struct LlmRuntimeState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub background_model_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fast_model_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub responses_previous_id: Option<String>,
}

/// Child session tracking for spawn/session-tree support.
///
/// These fields are a **derived, in-memory-only** view. The authoritative
/// parent→child relationship and each child's run status already live in the
/// global session index (`parent_session_id` + `last_run_status`), so persisting
/// them here would denormalize that data and force a full parent rewrite on every
/// child state change. They are `#[serde(skip)]`: never written to disk and never
/// read back — callers that need them reconstruct from the index (see
/// `Storage::list_child_run_statuses`). The durable parent-side state is
/// [`WaitingForChildrenState`], which is NOT derivable and IS persisted.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
pub struct ChildSessionRuntimeState {
    #[serde(skip)]
    pub active_children: u32,
    #[serde(skip)]
    pub completed_children: u32,
    #[serde(skip)]
    pub active_ids: Vec<String>,
    #[serde(skip)]
    pub completed_ids: Vec<String>,
}

/// When to release a parent wait. Individual child outcomes may open a
/// reasoning turn while an unfinished wait remains armed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ChildWaitPolicy {
    /// Release the wait when every tracked child reaches a terminal state.
    #[default]
    All,
    /// Release the wait when any tracked child reaches a terminal state.
    Any,
    /// Release the wait immediately on error/timeout/cancelled, otherwise wait
    /// for all children to complete successfully.
    FirstError,
}

impl ChildWaitPolicy {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Any => "any",
            Self::FirstError => "first_error",
        }
    }
}

/// Stable Inbox operations can have multiple overlapping attempts at activation.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChildDeliveryWaitAttempt {
    pub tool_call_id: String,
    pub child_created_at: DateTime<Utc>,
    pub attempt_id: uuid::Uuid,
}

impl ChildDeliveryWaitAttempt {
    pub fn new(tool_call_id: &str, child_created_at: DateTime<Utc>) -> Self {
        Self {
            tool_call_id: tool_call_id.to_owned(),
            child_created_at,
            attempt_id: uuid::Uuid::new_v4(),
        }
    }

    fn same_operation(&self, other: &Self) -> bool {
        self.child_created_at == other.child_created_at && self.tool_call_id == other.tool_call_id
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PendingChildDeliveryWait {
    pub attempt: ChildDeliveryWaitAttempt,
    /// Only a recorded negative activation authorizes a later retry to remove this attempt.
    pub cleanup_pending: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildDeliveryWaitUpdate {
    ActivationReserved,
    MarkUnreserved,
    ReleaseUnreserved,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChildDeliveryWaitOutcome {
    Settled,
    PreviousAttemptUnconfirmed,
    NoWait,
}

impl ChildDeliveryWaitOutcome {
    /// Older backends can observe a wait, but cannot prove who owns its removal.
    pub fn for_untracked_wait(waiting: bool, update: ChildDeliveryWaitUpdate) -> Self {
        if !waiting {
            Self::NoWait
        } else if update == ChildDeliveryWaitUpdate::ReleaseUnreserved {
            Self::PreviousAttemptUnconfirmed
        } else {
            Self::Settled
        }
    }
}

/// Durable parent-side wait state for event-driven child-session orchestration.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct WaitingForChildrenState {
    /// Child sessions this parent is currently waiting on.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub child_session_ids: Vec<String>,
    /// Child Inbox sends that armed a wait before activation. A child
    /// without an entry has an independent wait, including records from older Hosts.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub provisional_deliveries: BTreeMap<String, Vec<PendingChildDeliveryWait>>,
    /// Wait completion policy.
    #[serde(default)]
    pub wait_for: ChildWaitPolicy,
    /// When this wait state was registered.
    pub registered_at: DateTime<Utc>,
    /// Optional parent wait lease. Expiry does not kill children; child runners
    /// own child liveness/timeout decisions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_at: Option<DateTime<Utc>>,
    /// Tool call that registered the wait, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registered_by_tool_call_id: Option<String>,
}

impl WaitingForChildrenState {
    pub fn register_child(
        &mut self,
        child: String,
        tool_call: Option<String>,
        delivery: Option<&ChildDeliveryWaitAttempt>,
    ) {
        let existing = self.child_session_ids.contains(&child);
        if let Some(attempt) = delivery {
            if !existing || self.provisional_deliveries.contains_key(&child) {
                let attempts = self
                    .provisional_deliveries
                    .entry(child.clone())
                    .or_default();
                if !attempts.iter().any(|entry| entry.attempt == *attempt) {
                    attempts.push(PendingChildDeliveryWait {
                        attempt: attempt.clone(),
                        cleanup_pending: false,
                    });
                }
            }
        } else {
            // An ordinary launch or explicit wait establishes its own obligation.
            self.provisional_deliveries.remove(&child);
        }
        if !existing {
            self.child_session_ids.push(child);
        }
        if self.registered_by_tool_call_id.is_none() {
            self.registered_by_tool_call_id = tool_call;
        }
    }

    /// A retry may recover a proven negative outcome for the same delivery.
    /// An older attempt with an unknown outcome still owns its membership.
    pub fn update_delivery(
        &mut self,
        child: &str,
        attempt: &ChildDeliveryWaitAttempt,
        update: ChildDeliveryWaitUpdate,
    ) -> ChildDeliveryWaitOutcome {
        if !self.child_session_ids.iter().any(|id| id == child) {
            return ChildDeliveryWaitOutcome::NoWait;
        }
        let Some(attempts) = self.provisional_deliveries.get_mut(child) else {
            return ChildDeliveryWaitOutcome::Settled;
        };
        match update {
            ChildDeliveryWaitUpdate::ActivationReserved => {
                if !attempts.iter().any(|entry| entry.attempt == *attempt) {
                    return ChildDeliveryWaitOutcome::PreviousAttemptUnconfirmed;
                }
                self.provisional_deliveries.remove(child);
            }
            ChildDeliveryWaitUpdate::MarkUnreserved => {
                if let Some(entry) = attempts.iter_mut().find(|entry| entry.attempt == *attempt) {
                    entry.cleanup_pending = true;
                }
            }
            ChildDeliveryWaitUpdate::ReleaseUnreserved => {
                attempts.retain(|entry| {
                    !(entry.cleanup_pending && entry.attempt.same_operation(attempt))
                });
                if attempts.is_empty() {
                    self.provisional_deliveries.remove(child);
                    self.child_session_ids.retain(|id| id != child);
                } else if attempts
                    .iter()
                    .any(|entry| entry.attempt.same_operation(attempt))
                {
                    return ChildDeliveryWaitOutcome::PreviousAttemptUnconfirmed;
                }
            }
        }
        ChildDeliveryWaitOutcome::Settled
    }

    /// Compatibility constructor for callers using the historical six-hour
    /// default lease. New runtime policies can provide the deadline explicitly.
    pub fn for_children(
        child_session_ids: Vec<String>,
        wait_for: ChildWaitPolicy,
        now: DateTime<Utc>,
    ) -> Self {
        Self::with_deadline(
            child_session_ids,
            wait_for,
            now,
            Some(now + chrono::Duration::hours(6)),
        )
    }

    /// Construct a durable wait record without deciding its lease policy.
    pub fn with_deadline(
        child_session_ids: Vec<String>,
        wait_for: ChildWaitPolicy,
        registered_at: DateTime<Utc>,
        timeout_at: Option<DateTime<Utc>>,
    ) -> Self {
        Self {
            child_session_ids,
            provisional_deliveries: BTreeMap::new(),
            wait_for,
            registered_at,
            timeout_at,
            registered_by_tool_call_id: None,
        }
    }
}

/// Durable wait state for event-driven background-Bash orchestration (issue #84).
///
/// The agent loop opt-in is implicit: a background shell only lands in the
/// session-aware registry (and therefore in `bash_runtime::running_shells_for_session`)
/// when the agent launched it with `run_in_background: true`. Foreground Bash
/// calls are awaited inline and never appear here, so this state never engages
/// for the default foreground path. The wait policy is fixed — "all tracked bash
/// ids must finish" — so, unlike children, no policy enum is needed.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct WaitingForBashState {
    /// Read compatibility for pre-V2 condition waits. New observations
    /// never create a shell lease.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conditions: Option<Box<super::ConditionWait>>,
    /// Background shell ids this session is currently waiting on.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bash_ids: Vec<String>,
    /// When this wait state was registered.
    pub registered_at: DateTime<Utc>,
    /// Optional wait lease. Expiry does not kill shells; the bash coordinator
    /// (Phase 2c) owns liveness/timeout decisions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_at: Option<DateTime<Utc>>,
}

impl WaitingForBashState {
    /// Construct a wait over `bash_ids` with the default 6-hour wait lease
    /// (`timeout_at = now + 6h`), mirroring [`WaitingForChildrenState::for_children`]
    /// so every runner-initiated bash suspend (the end-of-turn safety net) builds
    /// the record identically.
    pub fn for_bash(bash_ids: Vec<String>, now: DateTime<Utc>) -> Self {
        Self {
            conditions: None,
            bash_ids,
            registered_at: now,
            timeout_at: Some(now + chrono::Duration::hours(6)),
        }
    }
}

/// One explicit conversation suspension. Observation selectors may outlive
/// this lease (for example independent delegated Workers). They do not
/// authorize resumption by themselves.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ConditionSuspension {
    pub request: super::ConditionWait,
    pub registered_at: DateTime<Utc>,
}

impl ConditionSuspension {
    pub fn deadline(&self) -> DateTime<Utc> {
        self.registered_at + chrono::Duration::milliseconds(self.request.deadline_ms as i64)
    }

    pub fn legacy(wait: &WaitingForBashState) -> Option<Self> {
        if !wait.bash_ids.is_empty() {
            return None;
        }
        Some(Self {
            request: wait.conditions.as_deref()?.clone(),
            registered_at: wait.registered_at,
        })
    }

    pub fn matches(&self, state: &AgentRuntimeState) -> bool {
        match (&state.waiting_for_conditions, &state.waiting_for_bash) {
            (Some(wait), None) => wait.as_ref() == self,
            (None, Some(old)) => Self::legacy(old).as_ref() == Some(self),
            _ => false,
        }
    }
}

/// Suspension reason and context for resumable runs.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SuspensionState {
    pub reason: String,
    pub suspended_at: DateTime<Utc>,
    pub resumable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hook_point: Option<String>,
}

/// Record of a hook execution for observability and debugging.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct HookCheckpoint {
    pub hook_point: String,
    pub timestamp: DateTime<Utc>,
    pub result: String,
    pub duration_ms: u64,
}

// ---------------------------------------------------------------------------
// Plan mode state
// ---------------------------------------------------------------------------

/// Status within a plan mode session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum PlanModeStatus {
    /// Exploring the codebase with read-only tools.
    #[default]
    Exploring,
    /// Designing the implementation approach.
    Designing,
    /// Reviewing the plan before finalizing.
    Reviewing,
    /// Writing the plan to the plan file.
    Finalizing,
    /// Awaiting user approval to exit plan mode.
    AwaitingApproval,
}

/// Structured state for an active plan mode session.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PlanModeState {
    /// When plan mode was entered.
    pub entered_at: DateTime<Utc>,
    /// The permission mode to restore when exiting plan mode.
    pub pre_permission_mode: String,
    /// Path to the persisted plan file, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_file_path: Option<String>,
    /// Current phase within plan mode.
    #[serde(default)]
    pub status: PlanModeStatus,
}

/// Session-scoped permission behavior.
///
/// `Bypass` preserves the existing behavior: ordinary approval gates are
/// skipped, while hard-dangerous and explicitly configured always-ask
/// operations can still require confirmation. `Auto` is the stronger,
/// explicitly selected mode: no approval request is emitted, while hard policy
/// denials (for example platform or explicit deny rules) remain denials.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum SessionPermissionMode {
    #[default]
    Default,
    Bypass,
    Auto,
}

impl SessionPermissionMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::Bypass => "bypass",
            Self::Auto => "auto",
        }
    }

    pub fn from_audit_str(value: &str) -> Option<Self> {
        match value {
            "default" => Some(Self::Default),
            "bypass" => Some(Self::Bypass),
            "auto" => Some(Self::Auto),
            _ => None,
        }
    }

    fn is_default(&self) -> bool {
        *self == Self::Default
    }
}

// ---------------------------------------------------------------------------
// Top-level state
// ---------------------------------------------------------------------------

/// Structured runtime state persisted alongside a [`Session`](super::Session).
///
/// This is the "control plane" of an agent execution — distinct from the
/// "data plane" (`messages`) and the "annotation plane" (`metadata`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AgentRuntimeState {
    pub version: u32,
    pub run_id: String,
    /// Exact pipeline execution owning a counted loop. Old/ordinary runtimes
    /// omit this; the stable Session/Ticket run_id is not an execution proof.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_id: Option<String>,
    #[serde(default)]
    pub status: AgentStatusState,
    #[serde(default)]
    pub round: RoundRuntimeState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suspension: Option<SuspensionState>,
    #[serde(default)]
    pub prompt: PromptRuntimeState,
    #[serde(default)]
    pub tools: ToolRuntimeState,
    #[serde(default)]
    pub memory: MemoryRuntimeState,
    #[serde(default)]
    pub llm: LlmRuntimeState,
    #[serde(default)]
    pub children: ChildSessionRuntimeState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting_for_children: Option<WaitingForChildrenState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting_for_bash: Option<WaitingForBashState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    // Session is embedded in multiple nested runtime futures. Only a
    // suspended session should pay for the full plan (including legacy data).
    pub waiting_for_conditions: Option<Box<ConditionSuspension>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub checkpoints: Vec<HookCheckpoint>,
    /// Volatile context injected by lifecycle hooks for this run. Request
    /// assembly renders it after conversation history, never into the cached
    /// system prefix.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hook_contexts: Vec<String>,
    /// Number of extra rounds forced by a blocking `Stop` hook in this run.
    #[serde(default)]
    pub stop_hook_forced_continuations: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_mode: Option<PlanModeState>,
    /// Host-seeded, runtime-enforced authority for a read-only child session.
    ///
    /// This is deliberately independent from `subagent_type`: roles are
    /// routing/display labels and must never grant or remove permissions. Root
    /// sessions and ordinary children leave this false. Planner/Guardian spawn
    /// paths set it before the child is persisted, and worker provisioning
    /// treats it as a hard overlay that Auto/Bypass cannot weaken.
    #[serde(default)]
    pub read_only: bool,
    /// First-class session permission mode. Omitted for old/default sessions so
    /// existing runtime files remain compact and backward-compatible.
    #[serde(default, skip_serializing_if = "SessionPermissionMode::is_default")]
    pub permission_mode: SessionPermissionMode,
    /// Legacy compatibility mirror. Old runtime files with `true` are read as
    /// `Bypass`, never `Auto`; new writes keep this true for either non-default
    /// mode so older clients do not misrepresent an active permissive mode.
    #[serde(default)]
    pub bypass_permissions: bool,
    /// When `true`, this run has NO interactive human approver — a headless
    /// `-p` run, a scheduled job, or a deployed broker-agent. #73: child
    /// sub-agents inherit it (alongside `permission_mode`), and a sub-agent's
    /// gated action is then decided by the off-loop model-reviewer locally
    /// instead of escalating to a human who will never answer. Interactive
    /// sessions leave it `false` so approvals reach the human as usual.
    #[serde(default)]
    pub no_human_approver: bool,
    /// Declarative mark of the most recent canonical Human input admitted through
    /// the interactive UI route. Host/tool-routed dispatch (e.g. `session_control`
    /// create/followup) never sets it, so its presence strictly means a human
    /// engaged the session from the user surface. It is an observation fact, not
    /// a takeover verdict or control authority.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_human_input: Option<HumanInputMark>,
}

/// Observed engagement mark for the latest canonical Human UI input.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct HumanInputMark {
    pub at: chrono::DateTime<chrono::Utc>,
    /// Input route. `user` = interactive UI ingress; Host-dispatched first
    /// instructions and tool followups do not record a mark.
    pub source: HumanInputSource,
}

impl HumanInputMark {
    pub fn user(at: chrono::DateTime<chrono::Utc>) -> Self {
        Self {
            at,
            source: HumanInputSource::User,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum HumanInputSource {
    #[default]
    User,
}

impl AgentRuntimeState {
    pub fn has_background_wait(&self) -> bool {
        self.waiting_for_bash.is_some() || self.waiting_for_conditions.is_some()
    }
    pub fn condition_plan(&self) -> Option<&super::ConditionWait> {
        self.waiting_for_conditions
            .as_ref()
            .map(|s| &s.request)
            .or_else(|| self.waiting_for_bash.as_ref()?.conditions.as_deref())
    }

    pub fn new(run_id: impl Into<String>) -> Self {
        Self {
            version: AGENT_RUNTIME_STATE_VERSION,
            run_id: run_id.into(),
            execution_id: None,
            status: AgentStatusState::Idle,
            round: RoundRuntimeState::default(),
            suspension: None,
            prompt: PromptRuntimeState::default(),
            tools: ToolRuntimeState::default(),
            memory: MemoryRuntimeState::default(),
            llm: LlmRuntimeState::default(),
            children: ChildSessionRuntimeState::default(),
            waiting_for_children: None,
            waiting_for_bash: None,
            waiting_for_conditions: None,
            checkpoints: Vec::new(),
            hook_contexts: Vec::new(),
            stop_hook_forced_continuations: 0,
            plan_mode: None,
            read_only: false,
            permission_mode: SessionPermissionMode::Default,
            bypass_permissions: false,
            no_human_approver: false,
            last_human_input: None,
        }
    }

    /// The start of an explicit, resumable child suspension whose wait record
    /// is missing. This observation only describes the parent's saved state.
    pub fn missing_child_wait_since(&self, session: &super::Session) -> Option<DateTime<Utc>> {
        const CHILD_WAIT: &str = "waiting_for_children";
        let reason = session
            .metadata
            .get("runtime.suspend_reason")
            .map(String::as_str);
        if session.last_run_status().as_deref() != Some("suspended")
            || self.status != AgentStatusState::Suspended
            || self.run_id.is_empty()
            || self.waiting_for_children.is_some()
            || self.has_background_wait()
            || session.has_pending_question()
            || session
                .metadata
                .contains_key(super::ONCE_RESPONSE_HANDOFF_KEY)
            || self
                .plan_mode
                .as_ref()
                .is_some_and(|plan| plan.status == PlanModeStatus::AwaitingApproval)
            || reason.is_some_and(|reason| reason != CHILD_WAIT)
        {
            return None;
        }
        match self.suspension.as_ref() {
            Some(suspension)
                if suspension.reason == CHILD_WAIT
                    && suspension.resumable
                    && matches!(
                        suspension.hook_point.as_deref(),
                        None | Some("AfterToolExecution" | "ChildCompletion")
                    ) =>
            {
                Some(suspension.suspended_at)
            }
            None if reason == Some(CHILD_WAIT) => Some(session.updated_at),
            _ => None,
        }
    }

    /// Record the latest canonical Human UI input as the engagement mark.
    pub fn set_last_human_input(&mut self, mark: HumanInputMark) {
        self.last_human_input = Some(mark);
    }

    /// Resolve the new typed mode with the legacy boolean as a bounded fallback.
    pub fn effective_permission_mode(&self) -> SessionPermissionMode {
        if self.permission_mode == SessionPermissionMode::Default && self.bypass_permissions {
            SessionPermissionMode::Bypass
        } else {
            self.permission_mode
        }
    }

    /// Update the typed mode and its legacy compatibility mirror atomically on
    /// the in-memory runtime state.
    pub fn set_permission_mode(&mut self, mode: SessionPermissionMode) {
        self.permission_mode = mode;
        self.bypass_permissions = mode != SessionPermissionMode::Default;
    }
}

impl Default for AgentRuntimeState {
    fn default() -> Self {
        Self {
            version: AGENT_RUNTIME_STATE_VERSION,
            run_id: String::new(),
            execution_id: None,
            status: AgentStatusState::Idle,
            round: RoundRuntimeState::default(),
            suspension: None,
            prompt: PromptRuntimeState::default(),
            tools: ToolRuntimeState::default(),
            memory: MemoryRuntimeState::default(),
            llm: LlmRuntimeState::default(),
            children: ChildSessionRuntimeState::default(),
            waiting_for_children: None,
            waiting_for_bash: None,
            waiting_for_conditions: None,
            checkpoints: Vec::new(),
            hook_contexts: Vec::new(),
            stop_hook_forced_continuations: 0,
            plan_mode: None,
            read_only: false,
            permission_mode: SessionPermissionMode::Default,
            bypass_permissions: false,
            no_human_approver: false,
            last_human_input: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_state_has_correct_defaults() {
        let state = AgentRuntimeState::new("run-001");
        assert_eq!(state.version, AGENT_RUNTIME_STATE_VERSION);
        assert_eq!(state.run_id, "run-001");
        assert_eq!(state.status, AgentStatusState::Idle);
        assert!(state.suspension.is_none());
        assert!(state.waiting_for_children.is_none());
        assert_eq!(state.round.current_round, 0);
        assert!(state.checkpoints.is_empty());
    }

    #[test]
    fn default_impl_matches_new_empty_id() {
        let default_state = AgentRuntimeState::default();
        let new_state = AgentRuntimeState::new("");
        assert_eq!(default_state, new_state);
    }

    #[test]
    fn serialize_deserialize_round_trip() {
        let mut state = AgentRuntimeState::new("run-abc");
        state.status = AgentStatusState::Running;
        state.round.current_round = 3;
        state.round.max_rounds = Some(200);
        state.llm.model_name = Some("gpt-4o".to_string());
        state.memory.overflow_recovery_total = 1;
        state.suspension = Some(SuspensionState {
            reason: "awaiting_user".to_string(),
            suspended_at: Utc::now(),
            resumable: true,
            hook_point: Some("AfterToolExecution".to_string()),
        });
        state.checkpoints.push(HookCheckpoint {
            hook_point: "BeforeLlmCall".to_string(),
            timestamp: Utc::now(),
            result: "Continue".to_string(),
            duration_ms: 42,
        });

        let json = serde_json::to_string(&state).unwrap();
        let restored: AgentRuntimeState = serde_json::from_str(&json).unwrap();
        assert_eq!(state, restored);
    }

    #[test]
    fn old_json_without_new_fields_deserializes() {
        // Simulate JSON that only has version and run_id
        let json = r#"{"version":1,"run_id":"old-run","status":"idle"}"#;
        let state: AgentRuntimeState = serde_json::from_str(json).unwrap();
        assert_eq!(state.version, 1);
        assert_eq!(state.run_id, "old-run");
        assert_eq!(state.status, AgentStatusState::Idle);
        assert!(state.suspension.is_none());
        assert_eq!(state.round.current_round, 0);
        assert_eq!(
            state.effective_permission_mode(),
            SessionPermissionMode::Default
        );
        assert!(
            !state.read_only,
            "legacy runtime state defaults to writable"
        );
    }

    #[test]
    fn typed_read_only_child_authority_round_trips() {
        let mut state = AgentRuntimeState::new("planner-run");
        state.read_only = true;
        state.set_permission_mode(SessionPermissionMode::Auto);

        let serialized = serde_json::to_string(&state).unwrap();
        let restored: AgentRuntimeState = serde_json::from_str(&serialized).unwrap();

        assert!(restored.read_only);
        assert_eq!(
            restored.effective_permission_mode(),
            SessionPermissionMode::Auto,
            "requested permission remains distinct from the read-only overlay"
        );
    }

    #[test]
    fn legacy_bypass_boolean_maps_only_to_bypass() {
        let json = r#"{"version":1,"run_id":"old-run","status":"idle","bypass_permissions":true}"#;
        let state: AgentRuntimeState = serde_json::from_str(json).unwrap();

        assert_eq!(state.permission_mode, SessionPermissionMode::Default);
        assert_eq!(
            state.effective_permission_mode(),
            SessionPermissionMode::Bypass
        );
    }

    #[test]
    fn auto_mode_round_trips_without_legacy_ambiguity() {
        let mut state = AgentRuntimeState::new("run-auto");
        state.set_permission_mode(SessionPermissionMode::Auto);

        let json = serde_json::to_string(&state).unwrap();
        assert!(json.contains(r#""permission_mode":"auto""#));
        assert!(json.contains(r#""bypass_permissions":true"#));

        let restored: AgentRuntimeState = serde_json::from_str(&json).unwrap();
        assert_eq!(
            restored.effective_permission_mode(),
            SessionPermissionMode::Auto
        );
    }

    #[test]
    fn all_status_variants_serialize_correctly() {
        let variants = [
            AgentStatusState::Idle,
            AgentStatusState::Initializing,
            AgentStatusState::Running,
            AgentStatusState::Suspended,
            AgentStatusState::Finalizing,
            AgentStatusState::Completed,
            AgentStatusState::Cancelled,
            AgentStatusState::Failed,
        ];
        for variant in &variants {
            let json = serde_json::to_string(variant).unwrap();
            let restored: AgentStatusState = serde_json::from_str(&json).unwrap();
            assert_eq!(variant, &restored, "round-trip failed for {:?}", variant);
        }
    }

    #[test]
    fn plan_mode_state_serialize_deserialize_round_trip() {
        let state = PlanModeState {
            entered_at: Utc::now(),
            pre_permission_mode: "default".to_string(),
            plan_file_path: Some("/tmp/plans/test-plan.md".to_string()),
            status: PlanModeStatus::Designing,
        };
        let json = serde_json::to_string(&state).unwrap();
        let restored: PlanModeState = serde_json::from_str(&json).unwrap();
        assert_eq!(state, restored);
    }

    #[test]
    fn old_json_without_plan_mode_field_deserializes() {
        // Simulate JSON from before plan_mode was added
        let json = r#"{"version":1,"run_id":"old-run","status":"idle","checkpoints":[]}"#;
        let state: AgentRuntimeState = serde_json::from_str(json).unwrap();
        assert_eq!(state.version, 1);
        assert_eq!(state.run_id, "old-run");
        assert!(state.plan_mode.is_none());
    }

    #[test]
    fn children_view_is_not_persisted() {
        // The derived child-tracking view must never be serialized: it is
        // reconstructed from the session index, not the parent file.
        let mut state = AgentRuntimeState::new("run-children");
        state.children.active_children = 3;
        state.children.completed_children = 1;
        state.children.active_ids = vec!["c-1".to_string(), "c-2".to_string(), "c-3".to_string()];
        state.children.completed_ids = vec!["c-0".to_string()];

        let json = serde_json::to_string(&state).unwrap();
        assert!(
            !json.contains("active_ids") && !json.contains("completed_ids"),
            "children id vectors must not be serialized: {json}"
        );
        assert!(
            !json.contains("active_children") && !json.contains("completed_children"),
            "children counts must not be serialized: {json}"
        );

        // And they come back as the empty default after a round trip.
        let restored: AgentRuntimeState = serde_json::from_str(&json).unwrap();
        assert_eq!(restored.children, ChildSessionRuntimeState::default());
    }

    #[test]
    fn waiting_for_children_round_trip() {
        let mut state = AgentRuntimeState::new("run-wait");
        state.waiting_for_children = Some(WaitingForChildrenState {
            child_session_ids: vec!["child-1".to_string(), "child-2".to_string()],
            wait_for: ChildWaitPolicy::All,
            registered_at: Utc::now(),
            timeout_at: None,
            provisional_deliveries: Default::default(),
            registered_by_tool_call_id: Some("tool-1".to_string()),
        });

        let serialized = serde_json::to_string(&state).expect("serialize");
        let deserialized: AgentRuntimeState =
            serde_json::from_str(&serialized).expect("deserialize");

        let wait = deserialized
            .waiting_for_children
            .expect("wait state should round-trip");
        assert_eq!(wait.child_session_ids.len(), 2);
        assert_eq!(wait.wait_for, ChildWaitPolicy::All);
        assert_eq!(wait.registered_by_tool_call_id.as_deref(), Some("tool-1"));
    }

    #[test]
    fn old_waits_and_ordinary_launches_keep_their_membership_after_an_inbox_retry() {
        let now = Utc::now();
        let attempt = ChildDeliveryWaitAttempt::new("same-tool-call", now);
        let legacy = serde_json::json!({
            "child_session_ids": ["child"], "wait_for": "all", "registered_at": now,
            "registered_by_tool_call_id": "same-tool-call"
        });
        let mut old: WaitingForChildrenState = serde_json::from_value(legacy.clone()).unwrap();
        old.register_child(
            "child".into(),
            Some(attempt.tool_call_id.clone()),
            Some(&attempt),
        );
        old.update_delivery("child", &attempt, ChildDeliveryWaitUpdate::MarkUnreserved);
        old.update_delivery(
            "child",
            &attempt,
            ChildDeliveryWaitUpdate::ReleaseUnreserved,
        );
        assert_eq!(serde_json::to_value(old).unwrap(), legacy);

        let mut live = WaitingForChildrenState::for_children(Vec::new(), ChildWaitPolicy::All, now);
        live.register_child(
            "child".into(),
            Some(attempt.tool_call_id.clone()),
            Some(&attempt),
        );
        live.register_child("child".into(), Some("ordinary-create".into()), None);
        live.update_delivery("child", &attempt, ChildDeliveryWaitUpdate::MarkUnreserved);
        live.update_delivery(
            "child",
            &attempt,
            ChildDeliveryWaitUpdate::ReleaseUnreserved,
        );
        assert_eq!(live.child_session_ids, ["child"]);
        assert!(live.provisional_deliveries.is_empty());
    }

    #[test]
    fn explicit_observation_leases_do_not_encode_shells_or_match_a_replacement() {
        let request: super::super::ConditionWait = serde_json::from_value(serde_json::json!({
            "deadline_ms":1000,"conditions":[{"kind":"child_completed","target":"child"}]
        }))
        .unwrap();
        let now = Utc::now();
        let lease = ConditionSuspension {
            request: request.clone(),
            registered_at: now,
        };
        let mut state = AgentRuntimeState {
            waiting_for_conditions: Some(Box::new(lease.clone())),
            ..Default::default()
        };
        let json = serde_json::to_value(&state).unwrap();
        assert!(json.get("waiting_for_bash").is_none());
        assert!(lease.matches(&serde_json::from_value(json).unwrap()));
        state.waiting_for_conditions.as_mut().unwrap().registered_at +=
            chrono::Duration::seconds(1);
        assert!(!lease.matches(&state));
        state.waiting_for_conditions = None;
        assert!(!lease.matches(&state));
        let mut old = WaitingForBashState::for_bash(vec![], now);
        old.conditions = Some(Box::new(request));
        state.waiting_for_bash = Some(old);
        assert!(lease.matches(&state));
        state
            .waiting_for_bash
            .as_mut()
            .unwrap()
            .bash_ids
            .push("shell".into());
        assert!(!lease.matches(&state));
    }
    #[test]
    fn waiting_for_bash_state_round_trip() {
        let wait = WaitingForBashState {
            conditions: None,
            bash_ids: vec!["shell-1".to_string(), "shell-2".to_string()],
            registered_at: Utc::now(),
            timeout_at: Some(Utc::now()),
        };
        let serialized = serde_json::to_string(&wait).expect("serialize");
        let restored: WaitingForBashState = serde_json::from_str(&serialized).expect("deserialize");
        assert_eq!(wait, restored);
        assert_eq!(restored.bash_ids.len(), 2);
    }

    #[test]
    fn agent_runtime_state_with_waiting_for_bash_round_trip() {
        let mut state = AgentRuntimeState::new("run-bash");
        state.waiting_for_bash = Some(WaitingForBashState {
            conditions: None,
            bash_ids: vec!["bg-1".to_string(), "bg-2".to_string()],
            registered_at: Utc::now(),
            timeout_at: None,
        });

        let serialized = serde_json::to_string(&state).expect("serialize");
        let deserialized: AgentRuntimeState =
            serde_json::from_str(&serialized).expect("deserialize");
        assert_eq!(state, deserialized);

        let wait = deserialized
            .waiting_for_bash
            .expect("bash wait state should round-trip");
        assert_eq!(wait.bash_ids, vec!["bg-1".to_string(), "bg-2".to_string()]);
    }

    #[test]
    fn waiting_for_bash_absent_by_default_and_not_serialized() {
        // A fresh state has no bash wait, and it must not be serialized when absent.
        let state = AgentRuntimeState::new("run-empty");
        assert!(state.waiting_for_bash.is_none());

        let json = serde_json::to_string(&state).unwrap();
        assert!(
            !json.contains("waiting_for_bash"),
            "absent bash wait must be skipped in serialization: {json}"
        );

        // Old JSON without the field still deserializes to None.
        let old = r#"{"version":1,"run_id":"old","status":"idle"}"#;
        let restored: AgentRuntimeState = serde_json::from_str(old).unwrap();
        assert!(restored.waiting_for_bash.is_none());
    }

    #[test]
    fn agent_runtime_state_with_plan_mode_round_trip() {
        let mut state = AgentRuntimeState::new("run-plan");
        state.plan_mode = Some(PlanModeState {
            entered_at: Utc::now(),
            pre_permission_mode: "accept_edits".to_string(),
            plan_file_path: None,
            status: PlanModeStatus::Exploring,
        });

        let json = serde_json::to_string(&state).unwrap();
        let restored: AgentRuntimeState = serde_json::from_str(&json).unwrap();
        assert_eq!(state, restored);
        assert!(restored.plan_mode.is_some());
        let plan = restored.plan_mode.unwrap();
        assert_eq!(plan.pre_permission_mode, "accept_edits");
        assert_eq!(plan.status, PlanModeStatus::Exploring);
    }

    #[test]
    fn all_plan_mode_status_variants_serialize_correctly() {
        let variants = [
            PlanModeStatus::Exploring,
            PlanModeStatus::Designing,
            PlanModeStatus::Reviewing,
            PlanModeStatus::Finalizing,
            PlanModeStatus::AwaitingApproval,
        ];
        for variant in &variants {
            let json = serde_json::to_string(variant).unwrap();
            let restored: PlanModeStatus = serde_json::from_str(&json).unwrap();
            assert_eq!(variant, &restored, "round-trip failed for {:?}", variant);
        }
    }
}

#[cfg(test)]
mod counted_execution_identity_tests {
    use super::*;

    #[test]
    fn counted_execution_identity_round_trips_and_old_snapshots_default_to_none() {
        let old = AgentRuntimeState::new("stable-session-id");
        let old_json = serde_json::to_value(&old).unwrap();
        assert!(old_json.get("execution_id").is_none());
        let decoded: AgentRuntimeState = serde_json::from_value(old_json).unwrap();
        assert_eq!(decoded.execution_id, None);
        let mut counted = old;
        counted.execution_id = Some("actual-pipeline-uuid".into());
        let decoded: AgentRuntimeState =
            serde_json::from_str(&serde_json::to_string(&counted).unwrap()).unwrap();
        assert_eq!(decoded.execution_id, counted.execution_id);
        assert_eq!(decoded.run_id, "stable-session-id");
        assert_eq!(AgentRuntimeState::new(&decoded.run_id).execution_id, None);
    }
}
