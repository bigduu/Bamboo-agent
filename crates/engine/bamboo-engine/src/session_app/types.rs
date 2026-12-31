use std::collections::BTreeSet;
use std::sync::Arc;

use crate::config::GoldConfig;
use crate::ImageFallbackConfig;
use bamboo_domain::reasoning::ReasoningEffort;
use bamboo_domain::ProviderModelRef;
use bamboo_domain::Session;
use bamboo_llm::LLMProvider;

/// Resolved configuration snapshot for execution.
///
/// Built from `Config` in the handler layer and passed to use cases.
/// This avoids leaking `bamboo-infrastructure-config` into the crate.
#[derive(Clone, Default)]
pub struct ExecutionConfigSnapshot {
    pub default_model: Option<String>,
    pub default_model_ref: Option<ProviderModelRef>,
    pub default_reasoning_effort: Option<ReasoningEffort>,
    pub disabled_tools: Vec<String>,
    pub disabled_skill_ids: Vec<String>,
    pub provider_name: String,
    pub provider_type: Option<String>,
    pub fast_model: Option<String>,
    pub fast_model_ref: Option<ProviderModelRef>,
    pub background_model: Option<String>,
    pub background_model_ref: Option<ProviderModelRef>,
    pub summarization_model: Option<String>,
    pub summarization_model_ref: Option<ProviderModelRef>,
    pub image_fallback: Option<ImageFallbackConfig>,
    pub gold_config: Option<GoldConfig>,
    pub provider_model_ref_enabled: bool,
}

// ---- Chat types ----

/// Fallback policy used after request, durable-session, and caller-configured
/// workspace candidates are absent.
///
/// Existing SDK/CLI call paths retain [`Self::Legacy`], including their
/// process-global provider or data-directory config lookup. The server uses
/// [`Self::Authoritative`] because its live config snapshot is authoritative
/// even when it contains no configured default; it supplies the owning
/// AppState's session-root fallback without consulting process-global state.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum ChatWorkspaceFallbackPolicy {
    #[default]
    Legacy,
    Authoritative {
        session_fallback_path: Option<String>,
    },
}

/// Input for the chat turn use case.
pub struct ChatTurnInput {
    pub session_id: String,
    /// Project membership observed and validated by the caller. The
    /// authoritative load inside `prepare_chat_turn` must still match this
    /// value before any prompt/workspace/message mutation. For a genuinely new
    /// session this becomes its initial stable membership.
    pub project_id: Option<bamboo_domain::ProjectId>,
    pub model: String,
    pub model_ref: Option<ProviderModelRef>,
    pub provider: Option<String>,
    /// Explicit reasoning override used when this chat creates a session.
    /// Existing sessions remain authoritative; later changes go through the
    /// session PATCH contract.
    pub reasoning_effort: Option<ReasoningEffort>,
    /// Resolved initial session-scoped permission mode used when this chat
    /// creates a session (explicit request value wins over the durable
    /// permission-policy default, resolved by the caller). Existing sessions
    /// remain authoritative; later changes go through the session PATCH
    /// contract. `None` keeps the runtime default (Default).
    pub permission_mode: Option<bamboo_domain::SessionPermissionMode>,
    pub message: String,
    pub system_prompt: Option<String>,
    pub enhance_prompt: Option<String>,
    /// Explicit, durable root delegation guidance selection. Omission keeps
    /// the current Session value; `false` turns it off.
    pub root_orchestration_prompt: Option<bool>,
    /// Explicit Root tool authority selection. Omission retains the durable
    /// choice; both enable and disable are rejected for Child sessions.
    pub root_orchestration_only: Option<bool>,
    pub workspace_path: Option<String>,
    /// Caller-owned live-config default. This is distinct from an explicit
    /// request field so an omitted workspace can still prefer the freshly
    /// loaded durable session under the transaction lock.
    pub default_workspace_path: Option<String>,
    pub selected_skill_ids: Option<Vec<String>>,
    pub workflow_selection: Option<bamboo_skills::WorkflowSelection>,
    pub orchestration_opt_in: Option<bool>,
    /// Optional data directory for workspace path fallback when neither request
    /// nor metadata provides one.
    pub data_dir: Option<std::path::PathBuf>,
}

/// Outcome of preparing a chat turn.
pub struct PreparedChatTurn {
    pub session: Session,
}

// ---- Execute types ----

/// Input for the execute preparation use case.
#[derive(Default)]
pub struct ExecuteInput {
    pub session_id: String,
    pub request_model: Option<String>,
    pub request_model_ref: Option<ProviderModelRef>,
    pub request_provider: Option<String>,
    pub request_reasoning_effort: Option<ReasoningEffort>,
    pub request_skill_mode: Option<String>,
    pub client_sync: Option<ExecuteClientSync>,
}

/// Client waterline used to detect stale frontend state before execution starts.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct ExecuteClientSync {
    /// Number of messages the client last confirmed from the server.
    pub client_message_count: usize,
    /// Last confirmed backend message id known by the client.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_last_message_id: Option<String>,
    /// Whether the client currently believes the session is waiting for a question response.
    #[serde(default)]
    pub client_has_pending_question: bool,
    /// Tool call id for the currently pending question, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_pending_question_tool_call_id: Option<String>,
}

/// Reason for a sync mismatch between client and server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecuteSyncReason {
    PendingQuestionMismatch,
    MessageCountMismatch,
    LastMessageIdMismatch,
}

impl ExecuteSyncReason {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::PendingQuestionMismatch => "pending_question_mismatch",
            Self::MessageCountMismatch => "message_count_mismatch",
            Self::LastMessageIdMismatch => "last_message_id_mismatch",
        }
    }
}

/// Server-side snapshot of session state used for sync comparison.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerExecuteSnapshot {
    pub message_count: usize,
    pub last_message_id: Option<String>,
    pub has_pending_question: bool,
    pub pending_question_tool_call_id: Option<String>,
    pub has_pending_user_message: bool,
}

/// Sync info to include in execute responses.
#[derive(Debug, Clone)]
pub struct ExecuteSyncInfo {
    pub need_sync: bool,
    pub reason: Option<ExecuteSyncReason>,
    pub server_message_count: usize,
    pub server_last_message_id: Option<String>,
    pub has_pending_question: bool,
    pub pending_question_tool_call_id: Option<String>,
    pub has_pending_user_message: bool,
}

impl ServerExecuteSnapshot {
    pub fn to_sync_info(&self, reason: Option<ExecuteSyncReason>) -> ExecuteSyncInfo {
        ExecuteSyncInfo {
            need_sync: reason.is_some(),
            reason,
            server_message_count: self.message_count,
            server_last_message_id: self.last_message_id.clone(),
            has_pending_question: self.has_pending_question,
            pending_question_tool_call_id: self.pending_question_tool_call_id.clone(),
            has_pending_user_message: self.has_pending_user_message,
        }
    }
}

/// Outcome of preparing an execute.
pub enum ExecutePreparationOutcome {
    /// Session is ready for agent execution.
    Ready {
        session: Box<Session>,
        effective_model: String,
        effective_reasoning_effort: Option<ReasoningEffort>,
        model_source: &'static str,
        reasoning_source: &'static str,
        is_child_session: bool,
        /// The Schedule binding observed before the model cascade. The outer
        /// option distinguishes a Schedule session from an ordinary one.
        scheduled_binding: Option<Option<ProviderModelRef>>,
        /// Original durable Schedule profile for the atomic startup save.
        scheduled_startup_expected: Option<Box<Session>>,
    },
    /// Agent is already running for this session.
    AlreadyRunning {
        server_snapshot: ServerExecuteSnapshot,
    },
    /// No pending user message, nothing to execute.
    NoPendingMessage {
        server_snapshot: ServerExecuteSnapshot,
    },
    /// Client/server state mismatch detected.
    SyncMismatch {
        reason: ExecuteSyncReason,
        server_snapshot: ServerExecuteSnapshot,
    },
    /// No model could be resolved.
    ModelRequired,
    /// Image fallback validation failed.
    ImageFallbackError(String),
}

// ---- Respond types ----

/// Input for the respond use case.
#[derive(Clone)]
pub struct RespondInput {
    pub session_id: String,
    pub user_response: String,
    pub model: Option<String>,
    pub model_ref: Option<ProviderModelRef>,
    pub provider: Option<String>,
    pub reasoning_effort: Option<ReasoningEffort>,
}

/// Outcome of submitting a pending response.
pub struct SubmitResponseOutcome {
    pub session: Session,
    pub user_response: String,
}

// ---- Resume types ----

/// Resolved configuration snapshot for resume execution.
///
/// Captures the subset of config needed to spawn a resumed agent loop,
/// decoupled from the full server config.
#[derive(Clone)]
pub struct ResumeConfigSnapshot {
    pub provider_name: String,
    pub provider_type: Option<String>,
    pub fast_model: Option<String>,
    pub fast_model_ref: Option<ProviderModelRef>,
    pub background_model: Option<String>,
    pub background_model_ref: Option<ProviderModelRef>,
    pub background_model_provider: Option<Arc<dyn LLMProvider>>,
    pub summarization_model: Option<String>,
    pub summarization_model_ref: Option<ProviderModelRef>,
    pub summarization_model_provider: Option<Arc<dyn LLMProvider>>,
    pub disabled_tools: BTreeSet<String>,
    pub disabled_skill_ids: BTreeSet<String>,
    pub image_fallback: Option<ImageFallbackConfig>,
    pub gold_config: Option<GoldConfig>,
}

/// Outcome of a resume attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResumeOutcome {
    /// Execution spawned successfully.
    Started { run_id: String },
    /// A runner is already active for this session.
    AlreadyRunning { run_id: String },
    /// No pending user message, nothing to execute.
    Completed,
    /// Session not found.
    NotFound,
}

impl ResumeOutcome {
    /// Returns the status string (for backward compatibility)
    pub fn as_str(&self) -> &'static str {
        self.status_str()
    }

    pub fn status_str(&self) -> &'static str {
        match self {
            Self::Started { .. } => "started",
            Self::AlreadyRunning { .. } => "already_running",
            Self::Completed => "completed",
            Self::NotFound => "error: session not found",
        }
    }

    pub fn run_id(&self) -> Option<&String> {
        match self {
            Self::Started { run_id } | Self::AlreadyRunning { run_id } => Some(run_id),
            _ => None,
        }
    }
}
