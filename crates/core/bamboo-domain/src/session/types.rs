use crate::provider_model_ref::ProviderModelRef;
use crate::reasoning::ReasoningEffort;
use crate::session::authority::SessionAuthorityIdentity;
use crate::session::budget_types::{TokenBudget, TokenBudgetUsage};
use crate::session::message_part::{ImageUrlRef, MessagePart};
use crate::session::root_mode_transition::RootModeOperationReceipt;
use crate::session::supervisor_management::SupervisorManagementState;
use crate::session::task::{TaskItemStatus, TaskList};
use crate::session::tool_types::ToolCall;
use crate::tool_types::ToolResultImage;
use crate::JsonFields;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use uuid::Uuid;

const MAX_TOOL_MESSAGE_BYTES: usize = 256 * 1024;
const TOOL_MESSAGE_HEAD_BYTES: usize = 160 * 1024;
const TOOL_MESSAGE_TAIL_BYTES: usize = 64 * 1024;
const TOOL_MESSAGE_TRUNCATION_MARKER: &str = "[... tool output truncated ...]";

/// Durable chat origin for sessions created by the Connect bridge.
pub const CONNECT_SESSION_ORIGIN_KEY: &str = "created_by_connect_key";

/// Durable, user-assigned presentation category on a Root Session.
pub const SESSION_CATEGORY_METADATA_KEY: &str = "ui.category.v1";

#[derive(Debug, thiserror::Error)]
#[error("Session category must contain 1–80 characters after trimming and no control characters")]
pub struct InvalidSessionCategory;

pub fn normalize_session_category(value: &str) -> Result<&str, InvalidSessionCategory> {
    let trimmed = value.trim();
    if trimmed.is_empty()
        || trimmed.chars().take(81).count() > 80
        || value.chars().any(char::is_control)
    {
        return Err(InvalidSessionCategory);
    }
    Ok(trimmed)
}

fn default_title_generated() -> bool {
    true
}

fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}

/// Message role in a conversation.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    System,
    User,
    Assistant,
    Tool,
}

impl Role {
    /// Lowercase domain label. Protocols with different roles map them explicitly.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::System => "system",
            Self::User => "user",
            Self::Assistant => "assistant",
            Self::Tool => "tool",
        }
    }
}

/// Assistant message phase used by Responses-style models.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MessagePhase {
    Commentary,
    FinalAnswer,
}

impl MessagePhase {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Commentary => "commentary",
            Self::FinalAnswer => "final_answer",
        }
    }
}

/// Timing and token use recorded when the final reply completes.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FinalReplyTurnStats {
    pub completed_at: DateTime<Utc>,
    pub total_tokens: u64,
}

impl FinalReplyTurnStats {
    pub const METADATA_KEY: &'static str = "turn_stats";
}

/// Message content in a conversation.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum MessageContent {
    Text { text: String },
    ToolCalls { tool_calls: Vec<ToolCall> },
}

/// A single message in a conversation.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Message {
    #[serde(default = "generate_id", skip_serializing_if = "String::is_empty")]
    pub id: String,
    pub role: Role,
    pub content: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<String>,
    /// Provider-minted cryptographic signature covering `reasoning`, when the
    /// turn's thinking arrived as exactly ONE Anthropic `thinking` block (and no
    /// `redacted_thinking`). Real Anthropic only accepts a replayed `thinking`
    /// input block whose signature it minted itself over that exact text — so
    /// this must never be set for reasoning from another provider, and must be
    /// dropped if `reasoning` is ever rewritten (issue #520).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_signature: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_parts: Option<Vec<MessagePart>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image_ocr: Option<Vec<ImageOcrResult>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<MessagePhase>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_calls: Option<Vec<ToolCall>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_success: Option<bool>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub compressed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compressed_by_event_id: Option<String>,
    /// When true, this message is protected from context compression and will
    /// never be moved into the summary set.
    #[serde(default, skip_serializing_if = "is_false")]
    pub never_compress: bool,
    /// Progressive compression level: 0=uncompressed, 1=lightly compacted (head/tail),
    /// 2=heavily compacted. Applied at context preparation time, not persisted.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub compression_level: u8,
    #[serde(default = "Utc::now")]
    pub created_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<serde_json::Value>,
}

/// OCR line with bounding box (pixels relative to the image).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ImageOcrLine {
    pub text: String,
    pub left: i32,
    pub top: i32,
    pub width: i32,
    pub height: i32,
}

/// OCR results for a single image part.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ImageOcrResult {
    pub image_url: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub lines: Vec<ImageOcrLine>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

fn generate_id() -> String {
    Uuid::new_v4().to_string()
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn is_zero(value: &u8) -> bool {
    *value == 0
}

fn is_zero_u32(value: &u32) -> bool {
    *value == 0
}

fn is_zero_usize(value: &usize) -> bool {
    *value == 0
}

impl Message {
    pub fn has_tool_calls(&self) -> bool {
        self.tool_calls
            .as_ref()
            .is_some_and(|calls| !calls.is_empty())
    }

    /// Read one field of the optional raw JSON metadata, including explicit nulls.
    pub fn metadata_value(&self, key: &str) -> Option<&serde_json::Value> {
        self.metadata.as_ref()?.get(key)
    }

    /// Plain content with caller-supplied identity and time. Protocol adapters
    /// can leave the ID empty for later assignment, without inventing a phase.
    pub fn plain(id: String, role: Role, content: String, created_at: DateTime<Utc>) -> Self {
        Self {
            id,
            role,
            content,
            reasoning: None,
            reasoning_signature: None,
            content_parts: None,
            image_ocr: None,
            phase: None,
            tool_calls: None,
            tool_call_id: None,
            tool_success: None,
            compressed: false,
            compressed_by_event_id: None,
            never_compress: false,
            compression_level: 0,
            created_at,
            metadata: None,
        }
    }

    /// Validates the one metadata entry accepted on a Worker final reply.
    pub fn has_only_final_reply_turn_stats(&self) -> bool {
        self.role == Role::Assistant
            && self.phase == Some(MessagePhase::FinalAnswer)
            && self.tool_calls.is_none()
            && self
                .metadata
                .as_ref()
                .and_then(serde_json::Value::as_object)
                .filter(|fields| fields.len() == 1)
                .and_then(|fields| fields.get(FinalReplyTurnStats::METADATA_KEY))
                .is_some_and(|stats| FinalReplyTurnStats::deserialize(stats).is_ok())
    }

    pub fn user(content: impl Into<String>) -> Self {
        Self::plain(generate_id(), Role::User, content.into(), Utc::now())
    }

    pub fn user_with_parts(content: impl Into<String>, parts: Vec<MessagePart>) -> Self {
        Self {
            content_parts: Some(parts),
            ..Self::user(content)
        }
    }

    pub fn assistant(content: impl Into<String>, tool_calls: Option<Vec<ToolCall>>) -> Self {
        Self::assistant_with_reasoning(content, tool_calls, None)
    }

    pub fn assistant_with_reasoning(
        content: impl Into<String>,
        tool_calls: Option<Vec<ToolCall>>,
        reasoning: Option<String>,
    ) -> Self {
        let phase = if tool_calls.as_ref().is_some_and(|calls| !calls.is_empty()) {
            Some(MessagePhase::Commentary)
        } else {
            Some(MessagePhase::FinalAnswer)
        };
        Self {
            reasoning,
            phase,
            tool_calls,
            ..Self::plain(generate_id(), Role::Assistant, content.into(), Utc::now())
        }
    }

    /// Attach a provider-minted signature covering `reasoning` (see the field
    /// doc). Intended for the builder position right after
    /// [`Message::assistant_with_reasoning`].
    pub fn with_reasoning_signature(mut self, signature: Option<String>) -> Self {
        self.reasoning_signature = signature;
        self
    }

    pub fn tool_result(tool_call_id: impl Into<String>, content: impl Into<String>) -> Self {
        Self::tool_result_with_status(tool_call_id, content, true)
    }

    pub fn tool_result_with_status(
        tool_call_id: impl Into<String>,
        content: impl Into<String>,
        success: bool,
    ) -> Self {
        let id = generate_id();
        let content = content.into();
        Self {
            tool_call_id: Some(tool_call_id.into()),
            tool_success: Some(success),
            ..Self::plain(id, Role::Tool, content, Utc::now())
        }
    }

    /// Tool-result message carrying both text and images (e.g. an MCP
    /// `screenshot`). The text goes in `content` (token-capped/persisted as
    /// usual); each image becomes a `MessagePart::ImageUrl` data URL in
    /// `content_parts`, so vision-capable providers receive the real image.
    pub fn tool_result_with_images(
        tool_call_id: impl Into<String>,
        content: impl Into<String>,
        success: bool,
        images: Vec<ToolResultImage>,
    ) -> Self {
        let parts: Vec<MessagePart> = images
            .into_iter()
            .map(|img| MessagePart::ImageUrl {
                image_url: ImageUrlRef {
                    url: format!("data:{};base64,{}", img.mime_type, img.data),
                    detail: None,
                },
            })
            .collect();
        let content_parts = (!parts.is_empty()).then_some(parts);
        Self {
            content_parts,
            ..Self::tool_result_with_status(tool_call_id, content, success)
        }
    }

    pub fn system(content: impl Into<String>) -> Self {
        Self::plain(generate_id(), Role::System, content.into(), Utc::now())
    }
}

/// Model-visible failure notice for an irrecoverable provider tool input.
pub const INVALID_TOOL_CALLS_RUNTIME_KIND: &str = "invalid_tool_calls";

/// Returns true if the message was synthesized by the runtime to resume a
/// suspended session (child completion, retry, clarification, or gold
/// auto-continue).
///
/// Runtime resume messages have one or both of the following stable markers:
/// - `metadata.hidden_from_ui == true`
/// - `metadata.runtime_kind` set to a known resume kind
pub fn is_system_resume_message(message: &Message) -> bool {
    if !matches!(message.role, Role::User) {
        return false;
    }
    let Some(metadata) = message.metadata.as_ref() else {
        return false;
    };

    if metadata.bool_field("hidden_from_ui").unwrap_or(false) {
        return true;
    }

    matches!(
        metadata.str_field("runtime_kind"),
        Some("child_completion_resume")
            | Some("retry_resume")
            | Some("conclusion_with_options_resume")
            | Some("clarification_resume")
            | Some("gold_continue_resume")
            | Some("gold_goal_resume")
    )
}

/// True when the user row starts a request, excluding runtime continuations.
pub fn is_new_user_request(message: &Message) -> bool {
    message.role == Role::User
        && !is_system_resume_message(message)
        && !matches!(
            message
                .metadata_value("runtime_kind")
                .and_then(serde_json::Value::as_str),
            Some(
                "stop_hook_continuation"
                    | "run_budget_summary"
                    | "max_rounds_summary"
                    | "counted_loop_iteration"
            )
        )
}

/// A pending question waiting for user response.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum PendingQuestionSource {
    #[default]
    PauseTool,
    AgenticClarification,
    ExternalAgent,
    Gold,
    /// A local Child has durably routed this question to its direct parent.
    /// Human response and permission replay must not infer authority from its text.
    DirectParent,
}

/// A pending question waiting for user response.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PendingQuestion {
    pub tool_call_id: String,
    /// Name of the tool that created this pending question (e.g. "EnterPlanMode", "ExitPlanMode").
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub tool_name: String,
    pub question: String,
    pub options: Vec<String>,
    pub allow_custom: bool,
    #[serde(default)]
    pub source: PendingQuestionSource,
}

/// Sequence numbers are local to an unchanged archive and strategy.
/// Restore still requires the full revision fence and matching archive.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SummaryVersion {
    pub number: u32,
    pub origin: SummaryOrigin,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restored_from: Option<u32>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SummaryOrigin {
    Generated,
    Exact,
    Edited,
    Restored,
    Rebuilt,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct CompressionProjection {
    pub before: u32,
    pub after: u32,
}

/// Bounded counters from the actual pre-commit check, never parsed from
/// model-authored text or inferred from a later human revision.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SummaryQuality {
    pub sources: u32,
    pub retained: u32,
    pub recovered: u32,
    pub missing: u32,
    pub redirected: u32,
    pub ambiguous: u32,
    pub notes: u32,
    pub generated_tokens: u32,
    pub examples: Vec<SummaryCheck>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SummaryOutcome {
    Retained,
    Recovered,
    Missing,
}

/// No original or summary prose in event metadata. The history reader
/// verifies the source and resolves the identifier only when requested.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SummaryCheck {
    pub source: String,
    pub fingerprint: String,
    pub outcome: SummaryOutcome,
}

/// Previous body bound to the exact archived rows at the time of correction.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SummaryRevision {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_info: Option<SummaryVersion>,
    pub archive: String,
    pub content: String,
    pub updated_at: DateTime<Utc>,
}

/// Ordered provenance for one completed map. No model output is recorded here.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SummaryMapReceipt {
    pub key: String,
    pub first: String,
    pub last: String,
    pub tokens: u32,
    pub reused: bool,
}

/// Summary of conversation context for budget management.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConversationSummary {
    /// Content fingerprint of a MessageSummary produced with private sources
    /// excluded. An edit or restoration must not inherit another body's check.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub visible_prose_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version_info: Option<SummaryVersion>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub previous_versions: Vec<SummaryRevision>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub content: String,
    pub message_count: usize,
    pub token_count: u32,
    /// Number of raw source tokens represented by this summary across all
    /// compression passes. Legacy summaries deserialize as `0`, which signals
    /// that callers must use the conservative existing-summary fallback.
    #[serde(default)]
    pub represented_source_tokens: u32,
    /// Desired summary size for the logical compression pass that produced this
    /// value. `token_count` remains the actual rendered summary token count.
    #[serde(default)]
    pub target_token_count: u32,
    /// Source-to-summary target ratio used by the logical compression pass.
    #[serde(default)]
    pub target_ratio: f64,
    /// Whether model/context capacity or an underfilled model response left the
    /// summary materially below its desired source-derived token budget.
    #[serde(default)]
    pub budget_clamped: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget_clamp_reason: Option<String>,
}

impl ConversationSummary {
    pub fn new(content: impl Into<String>, message_count: usize, token_count: u32) -> Self {
        let now = Utc::now();
        Self {
            created_at: now,
            updated_at: now,
            previous_versions: Vec::new(),
            visible_prose_sha256: None,
            version_info: None,
            content: content.into(),
            message_count,
            token_count,
            represented_source_tokens: 0,
            target_token_count: 0,
            target_ratio: 0.0,
            budget_clamped: false,
            budget_clamp_reason: None,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn with_compression_metrics(
        mut self,
        represented_source_tokens: u32,
        target_token_count: u32,
        target_ratio: f64,
        budget_clamped: bool,
        budget_clamp_reason: Option<String>,
    ) -> Self {
        self.represented_source_tokens = represented_source_tokens;
        self.target_token_count = target_token_count;
        self.target_ratio = target_ratio;
        self.budget_clamped = budget_clamped;
        self.budget_clamp_reason = budget_clamp_reason;
        self
    }

    pub fn update(&mut self, content: impl Into<String>, message_count: usize, token_count: u32) {
        self.content = content.into();
        self.message_count = message_count;
        self.token_count = token_count;
        self.updated_at = Utc::now();
    }
}

/// Trigger type for a compression event.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum CompressionTriggerType {
    #[default]
    Auto,
    Manual,
    CriticalOverflow,
}

/// Durable strategy that produced a context-compression event.
///
/// `Summary` is the compatibility default for events written before the
/// discriminator existed.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum CompressionEventKind {
    #[default]
    Summary,
    /// Only user/assistant message text was summarized; tool context was archived.
    MessageSummary,
    RetrievalWindow,
}

/// Persistent context-compression event.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompressionEvent {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub projection: Option<CompressionProjection>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quality: Option<SummaryQuality>,
    pub id: String,
    pub created_at: DateTime<Utc>,
    #[serde(default)]
    pub kind: CompressionEventKind,
    /// This event starts a fresh archive projection over previously compressed
    /// source rows. Older events remain as audit history.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub rebuilt_from_history: bool,
    pub messages_compressed: usize,
    pub segments_removed: usize,
    #[serde(default)]
    pub usage_before_percent: f64,
    #[serde(default)]
    pub usage_after_percent: f64,
    #[serde(default)]
    pub summary_tokens: u32,
    /// Actual token count of the summary body, excluding the system-envelope
    /// wrapper tracked by the legacy `summary_tokens` field.
    #[serde(default)]
    pub actual_summary_tokens: u32,
    #[serde(default)]
    pub trigger_type: CompressionTriggerType,
    #[serde(default)]
    pub compression_ratio: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_used: Option<String>,
    #[serde(default)]
    pub latency_ms: u64,
    /// Raw source tokens newly archived by this event.
    #[serde(default)]
    pub source_tokens: u32,
    /// Active prompt tokens outside `Session.messages` that were included in
    /// the post-compression target calculation.
    #[serde(default)]
    pub fixed_prompt_tokens: u32,
    /// Source-derived summary budget for the completed logical pass.
    #[serde(default)]
    pub target_summary_tokens: u32,
    /// Configured source-to-summary target ratio.
    #[serde(default)]
    pub summary_target_ratio: f64,
    /// Actual summary/source ratio after the pass.
    #[serde(default)]
    pub actual_summary_ratio: f64,
    /// Whether capacity or output quality left the persisted summary below its
    /// source-derived target.
    #[serde(default)]
    pub summary_budget_clamped: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary_budget_clamp_reason: Option<String>,
    /// This attempt alone was approved above the preferred request target.
    #[serde(default, skip_serializing_if = "is_false")]
    pub compressed_less: bool,
    #[serde(default)]
    pub summarization_map_calls: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub summary_parts: Vec<SummaryMapReceipt>,
    #[serde(default)]
    pub summarization_reduce_calls: u32,
    #[serde(default)]
    pub summarization_fallback_used: bool,
    /// Original transcript length for a background message-summary pass.
    /// Rows appended beyond this boundary were not eligible for this event.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_summary_prefix_len: Option<usize>,
    /// Exact active input tokens before a summary-free retrieval-window
    /// boundary. Zero for summary events and legacy data.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub retrieval_active_tokens_before: u32,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub retrieval_active_message_count_before: usize,
    /// Versioned digest of the token-relevant active message state accepted by
    /// the retrieval-window planner. Absent for summary events and legacy data.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retrieval_active_state_sha256: Option<String>,
    /// Versioned digest of the fixed prompt cost and provider-prepared
    /// per-message token overrides accepted by a retrieval-window boundary.
    /// Absent for summary events and legacy data.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retrieval_token_accounting_sha256: Option<String>,
    /// Exact active input tokens after a summary-free retrieval-window
    /// boundary. Zero for summary events and legacy data.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub retrieval_active_tokens_after: u32,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub retrieval_target_tokens: u32,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub retrieval_target_usage_percent: u8,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub retrieval_archived_group_count: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub retrieval_archived_user_turn_count: usize,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub retrieval_archived_message_tokens: u32,
    /// Provider-visible tokens outside `Session.messages` that the committed
    /// retrieval boundary reclaimed by resetting the model-context/provider
    /// transcript epoch. Zero for summary events and legacy data.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub retrieval_boundary_reclaimed_tokens: u32,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub retrieval_system_message_tokens: u32,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub retrieval_context_window_tokens: u32,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub retrieval_request_input_limit_tokens: u32,
    /// Legacy recent-turn setting. New exact-history plans record this
    /// value for compatibility without enforcing a retention floor.
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub retrieval_min_recent_user_turns: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub retrieval_retained_recent_user_turn_count: usize,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub retrieval_retained_user_turn_count: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retrieval_oldest_retained_message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retrieval_oldest_retained_user_message_id: Option<String>,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub retrieval_provider_message_token_override_count: usize,
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub retrieval_protected_active_tokens: u32,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub retrieval_incomplete_protocol_group_count: usize,
}

impl CompressionEvent {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        messages_compressed: usize,
        segments_removed: usize,
        usage_before_percent: f64,
        usage_after_percent: f64,
        summary_tokens: u32,
        trigger_type: CompressionTriggerType,
        compression_ratio: f64,
        model_used: Option<String>,
        latency_ms: u64,
    ) -> Self {
        Self {
            id: Uuid::new_v4().to_string(),
            created_at: Utc::now(),
            kind: CompressionEventKind::Summary,
            projection: None,
            quality: None,
            rebuilt_from_history: false,
            messages_compressed,
            segments_removed,
            usage_before_percent,
            usage_after_percent,
            summary_tokens,
            actual_summary_tokens: 0,
            trigger_type,
            compression_ratio,
            model_used,
            latency_ms,
            source_tokens: 0,
            fixed_prompt_tokens: 0,
            target_summary_tokens: 0,
            summary_target_ratio: 0.0,
            actual_summary_ratio: 0.0,
            summary_budget_clamped: false,
            summary_budget_clamp_reason: None,
            compressed_less: false,
            summary_parts: Vec::new(),
            summarization_map_calls: 0,
            summarization_reduce_calls: 0,
            summarization_fallback_used: false,
            message_summary_prefix_len: None,
            retrieval_active_tokens_before: 0,
            retrieval_active_message_count_before: 0,
            retrieval_active_state_sha256: None,
            retrieval_token_accounting_sha256: None,
            retrieval_active_tokens_after: 0,
            retrieval_target_tokens: 0,
            retrieval_target_usage_percent: 0,
            retrieval_archived_group_count: 0,
            retrieval_archived_user_turn_count: 0,
            retrieval_archived_message_tokens: 0,
            retrieval_boundary_reclaimed_tokens: 0,
            retrieval_system_message_tokens: 0,
            retrieval_context_window_tokens: 0,
            retrieval_request_input_limit_tokens: 0,
            retrieval_min_recent_user_turns: 0,
            retrieval_retained_recent_user_turn_count: 0,
            retrieval_retained_user_turn_count: 0,
            retrieval_oldest_retained_message_id: None,
            retrieval_oldest_retained_user_message_id: None,
            retrieval_provider_message_token_override_count: 0,
            retrieval_protected_active_tokens: 0,
            retrieval_incomplete_protocol_group_count: 0,
        }
    }
}

/// Prompt-memory observability summary captured during external-memory injection.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct PromptMemoryObservability {
    pub project_prompt_injection_enabled: bool,
    pub relevant_recall_enabled: bool,
    #[serde(default)]
    pub relevant_recall_rerank_enabled: bool,
    pub project_first_dream_enabled: bool,
    pub latest_user_query_present: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_project_key: Option<String>,
    pub session_notes_status: String,
    pub project_memory_index_status: String,
    pub relevant_memory_status: String,
    pub project_dream_status: String,
    pub global_dream_fallback_status: String,
    pub dream_source: String,
    #[serde(default)]
    pub session_topic_count: usize,
    #[serde(default)]
    pub truncated_session_topic_count: usize,
    #[serde(default)]
    pub relevant_memory_count: usize,
    #[serde(default)]
    pub session_note_section_chars: usize,
    #[serde(default)]
    pub project_memory_index_section_chars: usize,
    #[serde(default)]
    pub relevant_memory_section_chars: usize,
    #[serde(default)]
    pub project_dream_section_chars: usize,
    #[serde(default)]
    pub global_dream_fallback_section_chars: usize,
    #[serde(default)]
    pub context_pressure_warning_chars: usize,
    #[serde(default)]
    pub external_memory_section_chars: usize,
}

/// Structured snapshot of the effective system prompt and its major sections.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct PromptSnapshot {
    pub base_system_prompt: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enhancement_prompt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_context: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspace_context: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instruction_context: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub env_context: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub skill_context: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_guide_context: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dream_notebook: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_memory_note: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_memory_index: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub relevant_durable_memories: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_dream: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub global_dream_fallback: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_memory_observability: Option<PromptMemoryObservability>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub external_memory: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_list: Option<String>,
    pub effective_system_prompt: String,
}

/// A complete conversation session with state management.
#[derive(Debug, Serialize, Deserialize)]
pub struct Session {
    pub id: String,
    /// Behavior contract selected at creation. Missing is supported legacy data,
    /// never an automatic upgrade or a permission grant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_version: Option<u32>,
    /// Storage-only observation; Main remains the canonical behavior stamp.
    /// Retaining a conflicting sidecar version prevents a silent downgrade.
    #[serde(skip)]
    pub observed_runtime_session_version: Option<Option<u32>>,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub pinned: bool,
    #[serde(default)]
    pub title_version: u64,
    /// Whether the initial title lifecycle has been finalized. New root
    /// sessions start pending (`false`); generated, fallback, and explicit
    /// manual titles finalize it (`true`). Legacy sessions default to `true`
    /// so an upgrade never overwrites an existing user-authored title.
    #[serde(default = "default_title_generated")]
    pub title_generated: bool,
    /// Authoritative UI metadata revision. Bumped by every authoritative
    /// metadata write (title / pinned / future replayable metadata fields).
    /// Runtime / non-authoritative paths must not bump this; they read it
    /// to detect when their session struct holds stale UI metadata.
    #[serde(default)]
    pub metadata_version: u64,
    /// Host-selected Root execution authority, independent of prompt guidance.
    #[serde(default, skip_serializing_if = "is_false")]
    pub root_orchestration_only: bool,
    /// CAS fence for changing Root execution authority across Store instances.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub root_tool_authority_revision: u64,
    /// Monotonic CAS for terminal Root-mode operations, including fences that
    /// leave the tool policy unchanged. Independent of tool authority revision.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub root_mode_transition_epoch: u64,
    /// Bounded terminal receipts. V2 binds this history into the Root proof.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub root_mode_operations: Vec<RootModeOperationReceipt>,
    #[serde(default)]
    pub kind: SessionKind,
    /// Trusted identity; raw metadata and ordinary persistence cannot assign it.
    #[serde(default, skip_serializing_if = "SessionAuthorityIdentity::is_ordinary")]
    pub authority_identity: SessionAuthorityIdentity,
    /// Trusted host-managed scope and links; ordinary constructors never inherit it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supervisor_management: Option<SupervisorManagementState>,
    /// Canonical conversation-reset generation and bounded operation receipts.
    /// Absence is the original zero generation. Only the separate fenced reset
    /// transaction may advance it; ordinary writers preserve the exact ledger.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conversation_reset: Option<super::ConversationResetState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
    /// Exact direct-parent birth captured at creation, never inferred on activation.
    /// Legacy / ID-only children lack this proof; Roots leave it absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_created_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub root_session_id: String,
    #[serde(default)]
    pub spawn_depth: u32,
    pub messages: Vec<Message>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(
        default,
        rename = "task_list",
        alias = "todo_list",
        skip_serializing_if = "Option::is_none"
    )]
    pub task_list: Option<TaskList>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pending_question: Option<PendingQuestion>,
    #[serde(default)]
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_ref: Option<ProviderModelRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<ReasoningEffort>,
    #[serde(default, skip_serializing_if = "std::collections::HashMap::is_empty")]
    pub metadata: std::collections::HashMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token_budget: Option<TokenBudget>,
    /// Runtime snapshot of the model-limit-derived budget for downstream readers
    /// in the current round, keyed by model. It is never persisted and never
    /// short-circuits the next round's resolution, so live `model_limits.json`
    /// edits and provider-metadata refreshes take effect without reloading the
    /// session. `token_budget` above remains the persisted genuine/child override
    /// that takes priority. (#180, #763)
    #[serde(skip)]
    pub resolved_token_budget: Option<(String, TokenBudget)>,
    /// Project Dream orientation read for the current round. Jiandu owns the
    /// snapshot; the Session transcript and durable state never store its body.
    #[serde(skip)]
    pub project_dream_context: Option<String>,
    /// Only current, host-verified lessons. Recomputed on each request.
    #[serde(skip)]
    pub lesson_context: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token_usage: Option<TokenBudgetUsage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub conversation_summary: Option<ConversationSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_snapshot: Option<PromptSnapshot>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub compression_events: Vec<CompressionEvent>,
    /// Durable, provider-neutral host-context timeline. Synthetic ledger events
    /// are projected only into model requests and never exposed through
    /// `messages` or the existing session API/UI transcript.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_context_state: Option<crate::session::model_context::ModelContextState>,
    /// Durable provider-native discovery history. This is separate from the
    /// user-visible `messages` lane and is replayed only through a matching
    /// provider family/protocol adapter.
    #[serde(
        default,
        skip_serializing_if = "crate::session::provider_transcript::ProviderTranscriptState::is_empty"
    )]
    pub provider_transcript: crate::session::provider_transcript::ProviderTranscriptState,
    /// Custom instructions for conversation summarization at the session level.
    /// Overrides config-level `compression_instructions` when set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compression_instructions: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_runtime_state: Option<crate::session::runtime_state::AgentRuntimeState>,
    /// Typed view over the well-known runtime metadata keys previously smuggled
    /// through `metadata`. Accessed via the symmetric accessor layer
    /// (`runtime_metadata_access`) which dual-writes the legacy `metadata`
    /// strings and falls back to them on read. Additive/optional: old persisted
    /// sessions without this field load cleanly.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_metadata: Option<crate::session::runtime_metadata::SessionRuntimeMetadata>,
    /// Runtime-only flag: when set, the next mid-turn compression check should
    /// force compression regardless of threshold. Set by `compact_context` tool.
    #[serde(skip)]
    pub force_manual_compression: Option<String>,
    /// Runner-produced evidence for its next owned Root terminal save.
    #[serde(skip)]
    pub root_final_message_candidate: Option<Box<super::RootFinalMessageCandidate>>,
    /// Workspace directory for file operations in this session.
    /// For child sessions, this is set from the `workspace` field in `CreateChildInput`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<String>,
}

impl Clone for Session {
    fn clone(&self) -> Self {
        self.clone_with_transcript(self.messages.clone(), self.provider_transcript.clone())
    }
}

/// Session type marker for spawn-session support.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum SessionKind {
    #[default]
    Root,
    Child,
}

impl Session {
    /// A session ID may be reused. A lifetime also requires its creation time.
    pub fn same_birth(&self, other: &Self) -> bool {
        self.id == other.id && self.created_at == other.created_at
    }

    /// Compare this lifetime and tree position. Callers independently enforce
    /// kind, parent birth, authority, project and generation when required.
    pub fn same_birth_and_position(&self, other: &Self) -> bool {
        self.same_birth(other)
            && self.parent_session_id == other.parent_session_id
            && self.root_session_id == other.root_session_id
            && self.spawn_depth == other.spawn_depth
    }

    /// Borrow the exact value in the string map without consulting typed runtime fields.
    pub fn raw_metadata(&self, key: &str) -> Option<&str> {
        self.metadata.get(key).map(String::as_str)
    }

    /// Decode optional, best-effort metadata. Missing or malformed values give None.
    /// Callers that distinguish corrupt data must parse the raw entry directly.
    pub fn metadata_json<'a, T: serde::Deserialize<'a>>(&'a self, key: &str) -> Option<T> {
        serde_json::from_str(self.raw_metadata(key)?).ok()
    }

    /// Replace a string entry. Use the typed setters for fields with a runtime mirror.
    pub fn set_raw_metadata(&mut self, key: &str, value: impl Into<String>) {
        self.metadata.insert(key.to_owned(), value.into());
    }

    /// Copy exactly one legacy entry, clearing stale data if it is absent.
    /// This never copies or creates a typed mirror.
    pub fn copy_raw_metadata_from(&mut self, source: &Self, key: &str) {
        if let Some(value) = source.metadata.get(key) {
            self.set_raw_metadata(key, value.clone());
        } else {
            self.metadata.remove(key);
        }
    }

    /// Resolve the stored permission mode, including legacy bypass state.
    /// Configured policy and the plan overlay are applied separately.
    pub fn runtime_permission_mode(&self) -> super::runtime_state::SessionPermissionMode {
        self.agent_runtime_state
            .as_ref()
            .map(|state| state.effective_permission_mode())
            .unwrap_or_default()
    }

    /// Whether the runtime currently carries a plan-mode overlay.
    pub fn has_plan_overlay(&self) -> bool {
        self.agent_runtime_state
            .as_ref()
            .is_some_and(|state| state.plan_mode.is_some())
    }

    // Like has_plan_overlay these reads use only the typed runtime. Do not
    // resurrect stale waits, execution ids, or flags from a legacy mirror.
    pub fn child_wait(&self) -> Option<&super::runtime_state::WaitingForChildrenState> {
        self.agent_runtime_state
            .as_ref()?
            .waiting_for_children
            .as_ref()
    }

    pub fn runtime_execution_id(&self) -> Option<&str> {
        self.agent_runtime_state.as_ref()?.execution_id.as_deref()
    }

    pub fn runtime_read_only(&self) -> bool {
        self.agent_runtime_state
            .as_ref()
            .is_some_and(|state| state.read_only)
    }

    pub fn runtime_read_only_or_planning(&self) -> bool {
        self.runtime_read_only() || self.has_plan_overlay()
    }

    /// The original suspension marker, without trimming or rewriting it.
    pub fn suspend_reason(&self) -> Option<&str> {
        self.raw_metadata("runtime.suspend_reason")
    }

    /// Last User role in the full transcript, including system resumes.
    /// A human turn boundary instead requires is_new_user_request.
    pub fn last_user_message_index(&self) -> Option<usize> {
        self.messages
            .iter()
            .rposition(|message| message.role == Role::User)
    }

    pub fn last_user_message(&self) -> Option<&Message> {
        self.messages.get(self.last_user_message_index()?)
    }

    pub fn uncompressed_messages(&self) -> impl DoubleEndedIterator<Item = &Message> + Clone {
        self.messages.iter().filter(|message| !message.compressed)
    }

    /// Copy the control state without allocating copies of either transcript.
    pub fn clone_without_transcript(&self) -> Self {
        self.clone_with_transcript(Vec::new(), Default::default())
    }

    fn clone_with_transcript(
        &self,
        messages: Vec<Message>,
        provider_transcript: crate::session::provider_transcript::ProviderTranscriptState,
    ) -> Self {
        Self {
            id: self.id.clone(),
            session_version: self.session_version,
            observed_runtime_session_version: self.observed_runtime_session_version,
            title: self.title.clone(),
            pinned: self.pinned,
            title_version: self.title_version,
            title_generated: self.title_generated,
            metadata_version: self.metadata_version,
            root_orchestration_only: self.root_orchestration_only,
            root_tool_authority_revision: self.root_tool_authority_revision,
            root_mode_transition_epoch: self.root_mode_transition_epoch,
            root_mode_operations: self.root_mode_operations.clone(),
            kind: self.kind,
            authority_identity: self.authority_identity.clone(),
            supervisor_management: self.supervisor_management.clone(),
            conversation_reset: self.conversation_reset.clone(),
            parent_session_id: self.parent_session_id.clone(),
            parent_created_at: self.parent_created_at,
            root_session_id: self.root_session_id.clone(),
            spawn_depth: self.spawn_depth,
            messages,
            created_at: self.created_at,
            updated_at: self.updated_at,
            task_list: self.task_list.clone(),
            pending_question: self.pending_question.clone(),
            model: self.model.clone(),
            model_ref: self.model_ref.clone(),
            reasoning_effort: self.reasoning_effort,
            metadata: self.metadata.clone(),
            token_budget: self.token_budget.clone(),
            resolved_token_budget: self.resolved_token_budget.clone(),
            project_dream_context: self.project_dream_context.clone(),
            lesson_context: self.lesson_context.clone(),
            token_usage: self.token_usage.clone(),
            conversation_summary: self.conversation_summary.clone(),
            prompt_snapshot: self.prompt_snapshot.clone(),
            compression_events: self.compression_events.clone(),
            model_context_state: self.model_context_state.clone(),
            provider_transcript,
            compression_instructions: self.compression_instructions.clone(),
            agent_runtime_state: self.agent_runtime_state.clone(),
            runtime_metadata: self.runtime_metadata.clone(),
            force_manual_compression: self.force_manual_compression.clone(),
            root_final_message_candidate: self.root_final_message_candidate.clone(),
            workspace: self.workspace.clone(),
        }
    }

    pub fn category(&self) -> Option<&str> {
        if self.kind != SessionKind::Root {
            return None;
        }
        normalize_session_category(self.metadata.get(SESSION_CATEGORY_METADATA_KEY)?).ok()
    }

    /// Load-boundary migration: a persisted `Root` session's `token_budget` can
    /// only be a stale pre-#180 resolved-budget cache — genuine budgets flow
    /// through `config.token_budget`, and only a `Child` persists an assigned
    /// sub-budget. Clear it so `resolve_token_budget` re-resolves from the
    /// current `model_limits.json` instead of short-circuiting on the stale
    /// value forever.
    ///
    /// MUST be called only on freshly disk-loaded sessions — never inside
    /// `resolve_token_budget`, which can't tell a stale disk cache from a
    /// legitimate in-memory budget injection (tests, child sub-budgets). (#230)
    pub fn clear_stale_root_token_budget(&mut self) {
        if self.kind == SessionKind::Root {
            self.token_budget = None;
        }
    }

    /// Freshly resolved shared policy takes precedence over its source override.
    /// A host replacement of any actual limit takes effect immediately instead
    /// of being hidden behind an older resolved snapshot.
    /// The execute request can select a model without changing `Session.model`,
    /// so freshness belongs to round-start resolution and model-change invalidation,
    /// rather than a comparison against that persisted conversation label.
    pub fn effective_token_budget(&self) -> Option<&TokenBudget> {
        let resolved = self
            .resolved_token_budget
            .as_ref()
            .map(|(_, budget)| budget);
        let Some(assigned) = self.token_budget.as_ref() else {
            return resolved;
        };
        let Some(resolved) = resolved else {
            return Some(assigned);
        };
        let mut normalized = assigned.clone();
        normalized.compression_trigger_percent = resolved.compression_trigger_percent;
        normalized.compression_target_percent = resolved.compression_target_percent;
        Some(if normalized == *resolved {
            resolved
        } else {
            assigned
        })
    }

    pub fn new(id: impl Into<String>, model: impl Into<String>) -> Self {
        Self::with_title(id, model, "New Session")
    }

    fn with_title(
        id: impl Into<String>,
        model: impl Into<String>,
        title: impl Into<String>,
    ) -> Self {
        let now = Utc::now();
        let id = id.into();
        Self {
            id: id.clone(),
            session_version: Some(super::compatibility::CURRENT_SESSION_VERSION),
            observed_runtime_session_version: None,
            title: title.into(),
            pinned: false,
            title_version: 0,
            title_generated: false,
            metadata_version: 0,
            root_orchestration_only: false,
            root_tool_authority_revision: 0,
            root_mode_transition_epoch: 0,
            root_mode_operations: Vec::new(),
            kind: SessionKind::Root,
            authority_identity: SessionAuthorityIdentity::Ordinary,
            supervisor_management: None,
            conversation_reset: None,
            parent_session_id: None,
            parent_created_at: None,
            root_session_id: id,
            spawn_depth: 0,
            messages: Vec::new(),
            created_at: now,
            updated_at: now,
            task_list: None,
            pending_question: None,
            model: model.into(),
            model_ref: None,
            reasoning_effort: None,
            metadata: std::collections::HashMap::new(),
            token_budget: None,
            resolved_token_budget: None,
            project_dream_context: None,
            lesson_context: None,
            token_usage: None,
            conversation_summary: None,
            prompt_snapshot: None,
            compression_events: Vec::new(),
            model_context_state: None,
            provider_transcript: Default::default(),
            compression_instructions: None,
            agent_runtime_state: None,
            runtime_metadata: None,
            force_manual_compression: None,
            root_final_message_candidate: None,
            workspace: None,
        }
    }

    /// Create a child session directly under `root_session_id` — a flat,
    /// depth-1 child of the root. Use [`Session::new_child_of`] when the parent
    /// may itself be a child (nested sub-agents).
    pub fn new_child(
        id: impl Into<String>,
        root_session_id: impl Into<String>,
        model: impl Into<String>,
        title: impl Into<String>,
    ) -> Self {
        let root_session_id = root_session_id.into();
        Self::new_child_inner(
            id,
            root_session_id.clone(),
            root_session_id,
            1,
            model,
            title,
        )
    }

    /// Create a child session whose parent is `parent`, supporting arbitrary
    /// nesting depth. The child inherits the parent's tree root and sits one
    /// level deeper, so completion/SSE bookkeeping (which keys on
    /// `root_session_id`) sees the whole tree regardless of depth.
    pub fn new_child_of(
        id: impl Into<String>,
        parent: &Session,
        model: impl Into<String>,
        title: impl Into<String>,
    ) -> Self {
        let mut child = Self::new_child_inner(
            id,
            parent.id.clone(),
            parent.root_session_id.clone(),
            parent.spawn_depth.saturating_add(1),
            model,
            title,
        );
        child.parent_created_at = Some(parent.created_at);
        child
    }

    fn new_child_inner(
        id: impl Into<String>,
        parent_session_id: String,
        root_session_id: String,
        spawn_depth: u32,
        model: impl Into<String>,
        title: impl Into<String>,
    ) -> Self {
        Self {
            title_generated: true,
            kind: SessionKind::Child,
            parent_session_id: Some(parent_session_id),
            root_session_id,
            spawn_depth,
            ..Self::with_title(id, model, title)
        }
    }

    pub fn add_message(&mut self, mut message: Message) {
        if matches!(message.role, Role::Tool) {
            if let Some(truncated) = truncate_tool_message_content(&message.content) {
                message.content = truncated;
            }
        }
        self.messages.push(message);
        self.updated_at = Utc::now();
    }

    pub fn compact_oversized_tool_messages(&mut self) -> usize {
        let mut compacted = 0usize;
        for message in &mut self.messages {
            if !matches!(message.role, Role::Tool) {
                continue;
            }
            if let Some(truncated) = truncate_tool_message_content(&message.content) {
                message.content = truncated;
                compacted += 1;
            }
        }
        if compacted > 0 {
            self.updated_at = Utc::now();
        }
        compacted
    }

    /// Verify that each archived source belongs to a complete event in this
    /// session. Callers projecting any of the rows must also check tool chains.
    pub fn validate_compaction_correlations(&self) -> Result<(), &'static str> {
        self.check_compaction_correlations(false)
    }

    /// A count gap in a summary archive prevents reopening it. Its existing
    /// summary can still cover that history while retrieval archives complete
    /// active turns. Never use this weaker check to expose old source rows.
    pub fn can_retain_summary_for_retrieval(&self) -> bool {
        self.conversation_summary
            .as_ref()
            .is_some_and(|summary| !summary.content.trim().is_empty())
            && self.check_compaction_correlations(true).is_ok()
            && super::validate_message_summary_tool_protocol(self).is_ok()
    }

    fn check_compaction_correlations(&self, retain_summary: bool) -> Result<(), &'static str> {
        let mut counts = std::collections::HashMap::new();
        let mut ids = HashSet::new();
        for row in &self.messages {
            if row.id.is_empty() || !ids.insert(&row.id) {
                return Err("ambiguous source message ID");
            }
            match (row.compressed, row.compressed_by_event_id.as_deref()) {
                (true, Some(id)) => *counts.entry(id).or_insert(0usize) += 1,
                (false, None) => {}
                _ => return Err("missing archive correlation"),
            }
        }
        let last = self
            .compression_events
            .last()
            .ok_or("missing source archive")?;
        if let Some(summary) = &self.conversation_summary {
            // Subsequent retrieval events own only their own rows. The retained
            // summary still belongs to the last summary event in this projection.
            let owner = if retain_summary {
                self.compression_events
                    .iter()
                    .rev()
                    .find(|e| {
                        e.rebuilt_from_history || e.kind != CompressionEventKind::RetrievalWindow
                    })
                    .ok_or("missing source archive")?
            } else {
                last
            };
            if owner.kind == CompressionEventKind::RetrievalWindow
                || summary.message_count == 0
                || summary.message_count != owner.messages_compressed
            {
                return Err("summary has no matching archive");
            }
        }
        let mut summary_gap = false;
        let mut event_ids = HashSet::new();
        for event in self.compression_events.iter().rev() {
            if event.id.is_empty() || !event_ids.insert(&event.id) {
                return Err("ambiguous archive event ID");
            }
            if counts.remove(event.id.as_str()).unwrap_or(0) != event.messages_compressed {
                if !retain_summary || event.kind == CompressionEventKind::RetrievalWindow {
                    return Err("incomplete source history");
                }
                summary_gap = true;
            }
            if event.rebuilt_from_history {
                break;
            }
        }
        if retain_summary && !summary_gap {
            return Err("complete summary history requires reopening");
        }
        if !counts.is_empty() {
            return Err("unrecognized archive correlation");
        }
        Ok(())
    }

    /// Reconstruct only the source projection, on a private copy. Callers must
    /// validate the new policy and reset provider continuity before publication.
    /// A legacy/imported summary may be the only record of earlier turns.
    pub fn reopened_compaction_history(&self) -> Result<Box<Self>, &'static str> {
        self.validate_compaction_correlations()?;
        let mut restored = Box::new(self.clone());
        restored.conversation_summary = None;
        for row in &mut restored.messages {
            row.compressed = false;
            row.compressed_by_event_id = None;
        }
        super::validate_message_summary_tool_protocol(&restored)
            .map_err(|_| "unfinished or invalid tool exchange")?;
        Ok(restored)
    }

    /// Clear all ephemeral/derived state that should not persist across turns.
    ///
    /// Resets token usage, compression state, previous response metadata,
    /// and message compression flags. Typically called before a truncation
    /// or when refreshing session state for a new execution.
    pub fn clear_derived_context_state(&mut self) {
        self.token_usage = None;
        self.conversation_summary = None;
        self.compression_events.clear();
        self.metadata.remove("responses.previous_response_id");
        for message in &mut self.messages {
            message.compressed = false;
            message.compressed_by_event_id = None;
        }
        self.reset_model_context_epoch(
            crate::session::model_context::ModelContextResetReason::ExplicitHistoryRewrite,
        );
    }

    /// Mark a deliberate model-history rewrite. The next engine reconciliation
    /// coalesces current host state into this new epoch before dispatch.
    pub fn reset_model_context_epoch(
        &mut self,
        reason: crate::session::model_context::ModelContextResetReason,
    ) {
        self.reset_provider_transcript_for_model_context(reason);
        let state = self
            .model_context_state
            .get_or_insert_with(Default::default);
        let preview_count = state.tool_output_previews.len();
        state.tool_output_previews.retain(|id, preview| {
            self.messages
                .iter()
                .any(|message| message.id == *id && !message.compressed && preview.matches(message))
        });
        // Several repair steps can participate in one deliberate history
        // rewrite before another model request is dispatched. Coalesce those
        // steps into the already-pending boundary instead of advancing through
        // multiple unobservable epochs. The latest reason is the most precise
        // description of the final rewrite that will be seeded next.
        let reset_is_pending = state.cache_scope_sha256.is_none()
            && state.baselines.is_empty()
            && state.events.is_empty()
            && state.transcript_item_sha256.is_empty()
            && state.last_reset_reason.is_some();
        if reset_is_pending {
            if state.last_reset_reason != Some(reason)
                || state.tool_output_previews.len() != preview_count
            {
                state.last_reset_reason = Some(reason);
                state.advance_state_revision();
            }
        } else {
            state.reset_epoch(reason);
        }
    }

    /// Apply a model-context boundary to the provider-native replay lane.
    /// Engine reconciliation uses this when it discovers an implicit boundary;
    /// callers that already declared a full model-context reset use
    /// [`Self::reset_model_context_epoch`] so both lanes move atomically.
    pub fn reset_provider_transcript_for_model_context(
        &mut self,
        reason: crate::session::model_context::ModelContextResetReason,
    ) {
        use crate::session::provider_transcript::ProviderTranscriptResetReason;

        match reason {
            crate::session::model_context::ModelContextResetReason::Compression => self
                .provider_transcript
                .invalidate(ProviderTranscriptResetReason::Compression),
            crate::session::model_context::ModelContextResetReason::HardTruncation => self
                .provider_transcript
                .invalidate(ProviderTranscriptResetReason::HardTruncation),
            crate::session::model_context::ModelContextResetReason::CacheScopeChanged => self
                .provider_transcript
                .invalidate(ProviderTranscriptResetReason::CacheScopeChanged),
            crate::session::model_context::ModelContextResetReason::RetentionLimit => self
                .provider_transcript
                .invalidate(ProviderTranscriptResetReason::RetentionLimit),
            crate::session::model_context::ModelContextResetReason::Rollback => {
                self.prune_provider_transcript();
            }
            // Editing/replacing history can leave every message id intact while
            // changing the meaning of the provider-native chain anchored there.
            // A dangling-anchor prune is therefore insufficient: the complete
            // loading epoch must become unreachable before the rewritten
            // transcript is dispatched again.
            crate::session::model_context::ModelContextResetReason::ExplicitHistoryRewrite => self
                .provider_transcript
                .invalidate(ProviderTranscriptResetReason::ExplicitHistoryRewrite),
            // `activate_provider_transcript_route` already advanced the native
            // epoch. Avoid advancing it twice while resetting the PromptIR/cache
            // ledger at the same provider boundary.
            crate::session::model_context::ModelContextResetReason::ProviderSwitch => {}
        }
    }

    /// Ignore task lists belonging to a different session.
    pub fn own_task_list(&self) -> Option<&TaskList> {
        self.task_list
            .as_ref()
            .filter(|tasks| tasks.session_id == self.id)
    }

    pub fn set_task_list(&mut self, task_list: TaskList) {
        self.task_list = Some(task_list);
        self.updated_at = Utc::now();
    }

    pub fn update_task_item(
        &mut self,
        item_id: &str,
        status: TaskItemStatus,
        notes: Option<&str>,
        criteria_met: Option<&[String]>,
    ) -> Result<String, String> {
        use super::task::missing_completion_criteria;

        if let Some(ref mut task_list) = self.task_list {
            if let Some(item) = task_list.items.iter_mut().find(|i| i.id == item_id) {
                let mut desired_status = status;
                let mut effective_notes = notes.map(str::to_string);
                if matches!(desired_status, TaskItemStatus::Completed)
                    && !matches!(item.status, TaskItemStatus::Completed)
                    && !item.completion_criteria.is_empty()
                {
                    let provided_criteria = criteria_met.unwrap_or(&[]);
                    let missing =
                        missing_completion_criteria(&item.completion_criteria, provided_criteria);
                    if !missing.is_empty() {
                        desired_status = TaskItemStatus::InProgress;
                        let gate_note = format!(
                            "Completion criteria not fully met; keeping task in_progress. Missing: {}",
                            missing.join(" | ")
                        );
                        effective_notes = match effective_notes {
                            Some(mut note) if !note.trim().is_empty() => {
                                note.push('\n');
                                note.push_str(&gate_note);
                                Some(note)
                            }
                            _ => Some(gate_note),
                        };
                    }
                }

                let transitioned =
                    item.transition_to(desired_status, effective_notes.as_deref(), None);
                task_list.updated_at = Utc::now();
                self.updated_at = Utc::now();
                if transitioned {
                    Ok(format!("Updated item '{}' to {:?}", item_id, item.status))
                } else {
                    Ok(format!("Task item '{}' remains {:?}", item_id, item.status))
                }
            } else {
                Err(format!("Task item '{}' not found", item_id))
            }
        } else {
            Err("No task list exists for this session".to_string())
        }
    }

    pub fn format_task_list_for_prompt(&self) -> String {
        let Some(list) = &self.task_list else {
            return String::new();
        };
        let normal = list.format_for_prompt();
        if self.supervisor_incarnation_id().is_some() && list.session_id == self.id {
            if let Some(compact) = list.supervisor_prompt().filter(|s| s.len() < normal.len()) {
                return compact;
            }
        }
        normal
    }

    pub fn set_pending_question(
        &mut self,
        tool_call_id: String,
        tool_name: String,
        question: String,
        options: Vec<String>,
        allow_custom: bool,
    ) {
        self.set_pending_question_with_source(
            tool_call_id,
            tool_name,
            question,
            options,
            allow_custom,
            PendingQuestionSource::PauseTool,
        );
    }

    pub fn set_pending_question_with_source(
        &mut self,
        tool_call_id: String,
        tool_name: String,
        question: String,
        options: Vec<String>,
        allow_custom: bool,
        source: PendingQuestionSource,
    ) {
        self.pending_question = Some(PendingQuestion {
            tool_call_id,
            tool_name,
            question,
            options,
            allow_custom,
            source,
        });
        self.updated_at = Utc::now();
    }

    pub fn clear_pending_question(&mut self) {
        self.pending_question = None;
        self.updated_at = Utc::now();
    }

    pub fn has_pending_question(&self) -> bool {
        self.pending_question.is_some()
    }
}

fn utf8_prefix_by_bytes(text: &str, max_bytes: usize) -> &str {
    if text.len() <= max_bytes {
        return text;
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

fn utf8_suffix_by_bytes(text: &str, max_bytes: usize) -> &str {
    if text.len() <= max_bytes {
        return text;
    }
    let mut start = text.len().saturating_sub(max_bytes);
    while start < text.len() && !text.is_char_boundary(start) {
        start += 1;
    }
    &text[start..]
}

fn truncate_tool_message_content(content: &str) -> Option<String> {
    if content.len() <= MAX_TOOL_MESSAGE_BYTES {
        return None;
    }

    let head = utf8_prefix_by_bytes(content, TOOL_MESSAGE_HEAD_BYTES);
    let tail = utf8_suffix_by_bytes(content, TOOL_MESSAGE_TAIL_BYTES);
    let omitted_bytes = content
        .len()
        .saturating_sub(head.len())
        .saturating_sub(tail.len());

    let marker = format!(
        "\n\n{} original={} bytes omitted={} bytes kept={} bytes\n\n",
        TOOL_MESSAGE_TRUNCATION_MARKER,
        content.len(),
        omitted_bytes,
        head.len().saturating_add(tail.len())
    );

    let mut compacted = String::with_capacity(head.len() + marker.len() + tail.len());
    compacted.push_str(head);
    compacted.push_str(&marker);
    compacted.push_str(tail);
    Some(compacted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn typed_session_reads_do_not_reactivate_the_legacy_mirror() {
        use crate::session::runtime_state::{AgentRuntimeState, WaitingForChildrenState};
        let mut session = Session::new("parent", "model");
        let mut state = AgentRuntimeState::new("run");
        state.read_only = true;
        state.execution_id = Some("execution".into());
        state.waiting_for_children = Some(WaitingForChildrenState {
            child_session_ids: vec!["child".into()],
            provisional_deliveries: Default::default(),
            wait_for: Default::default(),
            registered_at: Utc::now(),
            registered_by_tool_call_id: None,
            timeout_at: None,
        });
        session.agent_runtime_state = Some(state);
        session.sync_runtime_state_mirror();
        assert!(session.runtime_read_only_or_planning());
        assert_eq!(session.runtime_execution_id(), Some("execution"));
        assert_eq!(session.child_wait().unwrap().child_session_ids, ["child"]);
        session.agent_runtime_state = None;
        assert!(session.runtime_state().unwrap().read_only);
        assert!(!session.runtime_read_only_or_planning());
        assert_eq!(session.runtime_execution_id(), None);
        assert!(session.child_wait().is_none());
    }

    #[test]
    fn task_ownership_and_transcript_filters_are_independent() {
        let mut session = Session::new("here", "model");
        session.set_task_list(TaskList::for_test(
            "elsewhere".into(),
            "same".into(),
            Vec::new(),
        ));
        assert!(session.own_task_list().is_none());
        session.task_list.as_mut().unwrap().session_id = session.id.clone();
        assert_eq!(session.own_task_list().unwrap().title, "same");
        let mut resume = Message::user("continue");
        resume.metadata = Some(json!({"runtime_kind":"retry_resume"}));
        resume.compressed = true;
        session.messages = vec![
            Message::user("request"),
            resume,
            Message::assistant("reply", None),
        ];
        assert_eq!(session.last_user_message_index(), Some(1));
        assert!(is_system_resume_message(
            session.last_user_message().unwrap()
        ));
        assert_eq!(
            session
                .uncompressed_messages()
                .rev()
                .map(|row| row.content.as_str())
                .collect::<Vec<_>>(),
            ["reply", "request"]
        );
    }

    #[test]
    fn tool_result_with_images_puts_images_in_content_parts() {
        let msg = Message::tool_result_with_images(
            "call-1",
            "note text",
            true,
            vec![ToolResultImage {
                mime_type: "image/jpeg".to_string(),
                data: "abc".to_string(),
            }],
        );
        assert_eq!(msg.role, Role::Tool);
        assert_eq!(msg.content, "note text");
        assert_eq!(msg.tool_call_id.as_deref(), Some("call-1"));
        assert_eq!(msg.tool_success, Some(true));
        let parts = msg.content_parts.expect("content_parts should be set");
        assert_eq!(parts.len(), 1);
        match &parts[0] {
            MessagePart::ImageUrl { image_url } => {
                assert_eq!(image_url.url, "data:image/jpeg;base64,abc");
            }
            _ => panic!("expected an ImageUrl part"),
        }
    }

    #[test]
    fn tool_result_with_no_images_has_no_content_parts() {
        let msg = Message::tool_result_with_images("call-2", "text", true, vec![]);
        assert!(msg.content_parts.is_none());
    }

    #[test]
    fn message_with_metadata_serializes_and_deserializes() {
        let mut msg = Message::tool_result("call-1", "result");
        let meta = json!({
            "elapsed_ms": 150u64,
            "is_mutating": false,
            "auto_approved": true,
            "tool_name": "Read",
            "success": true,
        });
        msg.metadata = Some(meta.clone());

        let serialized = serde_json::to_string(&msg).unwrap();
        assert!(
            serialized.contains("\"metadata\""),
            "serialized JSON should contain the metadata key"
        );
        assert!(
            serialized.contains("\"elapsed_ms\":150"),
            "serialized JSON should contain elapsed_ms value"
        );

        let deserialized: Message = serde_json::from_str(&serialized).unwrap();
        assert_eq!(deserialized.metadata, Some(meta));
        assert_eq!(deserialized.content, "result");
        assert_eq!(deserialized.tool_call_id, Some("call-1".to_string()));
    }

    #[test]
    fn old_json_without_metadata_field_deserializes_as_none() {
        let json = r#"{
            "id": "msg-1",
            "role": "tool",
            "content": "ok",
            "tool_call_id": "call-1",
            "created_at": "2025-01-01T00:00:00Z"
        }"#;
        let msg: Message = serde_json::from_str(json).unwrap();
        assert!(
            msg.metadata.is_none(),
            "metadata should default to None for old JSON without the field"
        );
    }

    #[test]
    fn metadata_with_null_value_deserializes_as_none() {
        let json = r#"{
            "id": "msg-2",
            "role": "tool",
            "content": "ok",
            "tool_call_id": "call-2",
            "metadata": null,
            "created_at": "2025-01-01T00:00:00Z"
        }"#;
        let msg: Message = serde_json::from_str(json).unwrap();
        assert!(
            msg.metadata.is_none(),
            "metadata should be None when JSON value is null"
        );
    }

    #[test]
    fn message_defaults_omit_unset_metadata_and_compression_fields() {
        for msg in [
            Message::user("hi"),
            Message::system("sys"),
            Message::assistant("resp", None),
            Message::tool_result("call-1", "result"),
            Message::tool_result_with_status("call-2", "result", true),
        ] {
            assert!(msg.metadata.is_none());
            let wire = serde_json::to_value(msg).unwrap();
            for key in ["metadata", "never_compress", "compression_level"] {
                assert!(wire.get(key).is_none(), "{key}: {wire}");
            }
        }
    }

    #[test]
    fn raw_metadata_preserves_whitespace_and_never_updates_the_typed_mirror() {
        let mut session = Session::new("metadata", "model");
        session.set_last_run_status("running");
        session.set_raw_metadata("last_run_status", "  done ");
        assert_eq!(session.raw_metadata("last_run_status"), Some("  done "));
        assert_eq!(session.last_run_status().as_deref(), Some("running"));

        session.set_raw_metadata("key", r#"{"active":true}"#);
        assert_eq!(
            session.metadata_json::<serde_json::Value>("key"),
            Some(serde_json::json!({"active":true}))
        );
        session.set_raw_metadata("key", "{");
        assert_eq!(session.metadata_json::<serde_json::Value>("key"), None);
        assert_eq!(session.raw_metadata("key"), Some("{"));
        assert_eq!(session.raw_metadata("absent"), None);

        let mut copy = Session::new("copy", "model");
        copy.set_last_run_status("waiting");
        copy.copy_raw_metadata_from(&session, "last_run_status");
        assert_eq!(copy.raw_metadata("last_run_status"), Some("  done "));
        session.metadata.remove("last_run_status");
        copy.copy_raw_metadata_from(&session, "last_run_status");
        assert_eq!(copy.raw_metadata("last_run_status"), None);
        assert_eq!(copy.last_run_status().as_deref(), Some("waiting"));
    }

    #[test]
    fn session_add_message_preserves_metadata() {
        let mut session = Session::new("test-session", "test-model");
        let mut msg = Message::tool_result("call-1", "short result");
        msg.metadata = Some(json!({
            "elapsed_ms": 100,
            "is_mutating": false,
        }));

        session.add_message(msg);

        let stored = session.messages.last().unwrap();
        assert!(stored.metadata.is_some());
        let meta = stored.metadata.as_ref().unwrap();
        assert_eq!(meta["elapsed_ms"], 100);
        assert_eq!(meta["is_mutating"], false);
    }

    #[test]
    fn session_serializes_and_deserializes_prompt_snapshot() {
        let mut session = Session::new("session-with-snapshot", "gpt-test");
        session.prompt_snapshot = Some(PromptSnapshot {
            base_system_prompt: "Base prompt".to_string(),
            enhancement_prompt: Some("Extra guidance".to_string()),
            project_context: Some("Project ID: 01JPROJECT".to_string()),
            workspace_context: Some("Workspace path: /tmp/ws".to_string()),
            instruction_context: Some("Instruction block".to_string()),
            env_context: Some("Env block".to_string()),
            skill_context: Some("Skill block".to_string()),
            tool_guide_context: Some("Tool block".to_string()),
            dream_notebook: Some("Dream block".to_string()),
            session_memory_note: Some("Session note block".to_string()),
            project_memory_index: Some("Project index block".to_string()),
            relevant_durable_memories: Some("Relevant memories block".to_string()),
            project_dream: Some("Project dream block".to_string()),
            global_dream_fallback: Some("Global fallback block".to_string()),
            prompt_memory_observability: Some(PromptMemoryObservability {
                project_prompt_injection_enabled: true,
                relevant_recall_enabled: true,
                project_first_dream_enabled: true,
                latest_user_query_present: true,
                resolved_project_key: Some("project-key".to_string()),
                session_notes_status: "loaded".to_string(),
                project_memory_index_status: "loaded".to_string(),
                relevant_memory_status: "lexical".to_string(),
                project_dream_status: "loaded".to_string(),
                global_dream_fallback_status: "skipped_project_memory_or_dream_present".to_string(),
                dream_source: "project".to_string(),
                session_topic_count: 1,
                relevant_memory_count: 2,
                session_note_section_chars: 42,
                project_memory_index_section_chars: 84,
                relevant_memory_section_chars: 126,
                project_dream_section_chars: 64,
                external_memory_section_chars: 320,
                ..Default::default()
            }),
            external_memory: Some("Memory block".to_string()),
            task_list: Some("Task block".to_string()),
            effective_system_prompt: "Effective prompt".to_string(),
        });

        let json = serde_json::to_string(&session).expect("session should serialize");
        let roundtrip: Session = serde_json::from_str(&json).expect("session should deserialize");
        assert_eq!(
            roundtrip
                .prompt_snapshot
                .as_ref()
                .and_then(|snapshot| snapshot.enhancement_prompt.as_deref()),
            Some("Extra guidance")
        );
        assert_eq!(
            roundtrip
                .prompt_snapshot
                .as_ref()
                .map(|snapshot| snapshot.effective_system_prompt.as_str()),
            Some("Effective prompt")
        );
    }

    #[test]
    fn clear_derived_context_state_resets_all_ephemeral_fields() {
        let mut session = Session::new("test-clear-derived", "gpt-5");
        session.token_usage = Some(TokenBudgetUsage {
            system_tokens: 100,
            summary_tokens: 50,
            window_tokens: 200,
            total_tokens: 350,
            max_context_tokens: 1000,
            budget_limit: 800,
            ..Default::default()
        });
        session.conversation_summary = Some(ConversationSummary::new("summary", 5, 100));
        session.compression_events = vec![CompressionEvent::new(
            1,
            2,
            50.0,
            25.0,
            10,
            CompressionTriggerType::Auto,
            2.0,
            None,
            0,
        )];
        session.metadata.insert(
            "responses.previous_response_id".to_string(),
            "resp-123".to_string(),
        );
        session.add_message(Message::system("hello"));
        session.messages[0].compressed = true;
        session.messages[0].compressed_by_event_id = Some("evt-1".to_string());

        session.clear_derived_context_state();

        assert!(session.token_usage.is_none());
        assert!(session.conversation_summary.is_none());
        assert!(session.compression_events.is_empty());
        assert!(!session
            .metadata
            .contains_key("responses.previous_response_id"));
        assert!(!session.messages[0].compressed);
        assert!(session.messages[0].compressed_by_event_id.is_none());
    }

    #[test]
    fn never_compress_field_deserializes_as_false_by_default() {
        let json = r#"{
            "id": "msg-nc",
            "role": "user",
            "content": "test",
            "created_at": "2025-01-01T00:00:00Z"
        }"#;
        let msg: Message = serde_json::from_str(json).unwrap();
        assert!(
            !msg.never_compress,
            "never_compress should default to false"
        );
    }

    #[test]
    fn never_compress_true_preserved_through_roundtrip() {
        let mut msg = Message::user("important");
        msg.never_compress = true;
        let json = serde_json::to_string(&msg).unwrap();
        let back: Message = serde_json::from_str(&json).unwrap();
        assert!(back.never_compress);
    }

    #[test]
    fn compression_level_preserved_through_roundtrip() {
        let mut msg = Message::assistant("analysis", None);
        msg.compression_level = 1;
        let json = serde_json::to_string(&msg).unwrap();
        let back: Message = serde_json::from_str(&json).unwrap();
        assert_eq!(back.compression_level, 1);
    }

    #[test]
    fn compression_trigger_types_use_stable_wire_names() {
        for (variant, name) in [
            (CompressionTriggerType::Auto, "auto"),
            (CompressionTriggerType::Manual, "manual"),
            (
                CompressionTriggerType::CriticalOverflow,
                "critical_overflow",
            ),
        ] {
            let wire = json!(name);
            assert_eq!(serde_json::to_value(&variant).unwrap(), wire);
            assert_eq!(
                serde_json::from_value::<CompressionTriggerType>(wire).unwrap(),
                variant
            );
        }
    }

    #[test]
    fn compression_event_extended_fields_roundtrip() {
        let mut event = CompressionEvent::new(
            42,   // messages_compressed
            10,   // segments_removed
            92.5, // usage_before_percent
            35.2, // usage_after_percent
            500,  // summary_tokens
            CompressionTriggerType::Manual,
            2.63, // compression_ratio
            Some("gpt-5.4-mini".to_string()),
            1500, // latency_ms
        );
        event.source_tokens = 2_500;
        event.fixed_prompt_tokens = 300;
        event.actual_summary_tokens = 480;
        event.target_summary_tokens = 500;
        event.summary_target_ratio = 0.20;
        event.actual_summary_ratio = 0.192;
        event.compressed_less = true;
        event.summary_budget_clamped = true;
        event.summary_budget_clamp_reason =
            Some("model_returned_below_80_percent_of_target".to_string());
        event.summarization_map_calls = 4;
        event.summarization_reduce_calls = 2;
        event.summarization_fallback_used = false;

        let json = serde_json::to_string(&event).unwrap();
        let back: CompressionEvent = serde_json::from_str(&json).unwrap();

        assert!(json.contains("\"kind\":\"summary\""));
        assert!(!json.contains("retrieval_"));
        assert_eq!(back.kind, CompressionEventKind::Summary);
        assert_eq!(back.messages_compressed, 42);
        assert_eq!(back.segments_removed, 10);
        assert!((back.usage_before_percent - 92.5).abs() < 0.01);
        assert!((back.usage_after_percent - 35.2).abs() < 0.01);
        assert_eq!(back.summary_tokens, 500);
        assert_eq!(back.trigger_type, CompressionTriggerType::Manual);
        assert!((back.compression_ratio - 2.63).abs() < 0.01);
        assert_eq!(back.model_used.as_deref(), Some("gpt-5.4-mini"));
        assert_eq!(back.latency_ms, 1500);
        assert_eq!(back.source_tokens, 2_500);
        assert_eq!(back.fixed_prompt_tokens, 300);
        assert_eq!(back.actual_summary_tokens, 480);
        assert_eq!(back.target_summary_tokens, 500);
        assert_eq!(back.summary_target_ratio, 0.20);
        assert_eq!(back.actual_summary_ratio, 0.192);
        assert!(back.compressed_less);
        assert!(back.summary_budget_clamped);
        assert_eq!(
            back.summary_budget_clamp_reason.as_deref(),
            Some("model_returned_below_80_percent_of_target")
        );
        assert_eq!(back.summarization_map_calls, 4);
        assert_eq!(back.summarization_reduce_calls, 2);
        assert!(!back.summarization_fallback_used);
    }

    #[test]
    fn conversation_summary_backward_compat_defaults_compression_metrics() {
        let json = r#"{
            "created_at": "2025-01-01T00:00:00Z",
            "updated_at": "2025-01-01T00:00:00Z",
            "content": "legacy summary",
            "message_count": 10,
            "token_count": 200
        }"#;
        let summary: ConversationSummary = serde_json::from_str(json).unwrap();
        assert_eq!(summary.represented_source_tokens, 0);
        assert_eq!(summary.target_token_count, 0);
        assert_eq!(summary.target_ratio, 0.0);
        assert!(!summary.budget_clamped);
        assert!(summary.budget_clamp_reason.is_none());
    }

    #[test]
    fn compression_event_backward_compat_deserializes_old_format() {
        // Old format without the new extended fields
        let json = r#"{
            "id": "evt-old",
            "created_at": "2025-01-01T00:00:00Z",
            "messages_compressed": 10,
            "segments_removed": 5,
            "usage_before_percent": 80.0,
            "usage_after_percent": 40.0,
            "summary_tokens": 200
        }"#;
        let event: CompressionEvent = serde_json::from_str(json).unwrap();
        assert_eq!(event.trigger_type, CompressionTriggerType::Auto); // default
        assert_eq!(event.kind, CompressionEventKind::Summary); // default
        assert_eq!(event.compression_ratio, 0.0); // default
        assert!(event.model_used.is_none()); // default
        assert_eq!(event.latency_ms, 0); // default
        assert_eq!(event.retrieval_active_tokens_before, 0);
        assert_eq!(event.retrieval_request_input_limit_tokens, 0);
        assert_eq!(event.retrieval_boundary_reclaimed_tokens, 0);
        assert_eq!(event.retrieval_min_recent_user_turns, 0);
        assert!(event.retrieval_active_state_sha256.is_none());
        assert!(event.retrieval_token_accounting_sha256.is_none());
        assert!(event.retrieval_oldest_retained_message_id.is_none());
    }

    #[test]
    fn retrieval_window_compression_event_roundtrips_with_distinct_kind() {
        let mut event = CompressionEvent::new(
            4,
            2,
            80.0,
            40.0,
            0,
            CompressionTriggerType::Auto,
            0.0,
            None,
            0,
        );
        event.kind = CompressionEventKind::RetrievalWindow;
        event.source_tokens = 400;
        event.fixed_prompt_tokens = 50;
        event.retrieval_active_tokens_before = 1_000;
        event.retrieval_active_message_count_before = 8;
        event.retrieval_active_state_sha256 = Some("a".repeat(64));
        event.retrieval_token_accounting_sha256 = Some("b".repeat(64));
        event.retrieval_active_tokens_after = 600;
        event.retrieval_target_tokens = 640;
        event.retrieval_target_usage_percent = 50;
        event.retrieval_archived_group_count = 2;
        event.retrieval_archived_user_turn_count = 2;
        event.retrieval_archived_message_tokens = 400;
        event.retrieval_boundary_reclaimed_tokens = 75;
        event.retrieval_system_message_tokens = 100;
        event.retrieval_context_window_tokens = 1_280;
        event.retrieval_request_input_limit_tokens = 1_024;
        event.retrieval_min_recent_user_turns = 3;
        event.retrieval_retained_recent_user_turn_count = 1;
        event.retrieval_retained_user_turn_count = 1;
        event.retrieval_oldest_retained_message_id = Some("user-3".to_string());
        event.retrieval_oldest_retained_user_message_id = Some("user-3".to_string());
        event.retrieval_provider_message_token_override_count = 1;
        event.retrieval_protected_active_tokens = 300;
        event.retrieval_incomplete_protocol_group_count = 1;

        let json = serde_json::to_string(&event).unwrap();
        let back: CompressionEvent = serde_json::from_str(&json).unwrap();

        assert_eq!(back.kind, CompressionEventKind::RetrievalWindow);
        assert_eq!(back.summary_tokens, 0);
        assert_eq!(back.retrieval_active_tokens_before, 1_000);
        assert_eq!(back.retrieval_active_message_count_before, 8);
        assert_eq!(
            back.retrieval_active_state_sha256.as_deref(),
            Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
        );
        assert_eq!(
            back.retrieval_token_accounting_sha256.as_deref(),
            Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
        );
        assert_eq!(back.retrieval_active_tokens_after, 600);
        assert_eq!(back.retrieval_target_tokens, 640);
        assert_eq!(back.retrieval_target_usage_percent, 50);
        assert_eq!(back.retrieval_archived_group_count, 2);
        assert_eq!(back.retrieval_archived_user_turn_count, 2);
        assert_eq!(back.retrieval_archived_message_tokens, 400);
        assert_eq!(back.retrieval_boundary_reclaimed_tokens, 75);
        assert_eq!(back.retrieval_system_message_tokens, 100);
        assert_eq!(back.retrieval_context_window_tokens, 1_280);
        assert_eq!(back.retrieval_request_input_limit_tokens, 1_024);
        assert_eq!(back.retrieval_min_recent_user_turns, 3);
        assert_eq!(back.retrieval_retained_recent_user_turn_count, 1);
        assert_eq!(back.retrieval_retained_user_turn_count, 1);
        assert_eq!(
            back.retrieval_oldest_retained_message_id.as_deref(),
            Some("user-3")
        );
        assert_eq!(
            back.retrieval_oldest_retained_user_message_id.as_deref(),
            Some("user-3")
        );
        assert_eq!(back.retrieval_provider_message_token_override_count, 1);
        assert_eq!(back.retrieval_protected_active_tokens, 300);
        assert_eq!(back.retrieval_incomplete_protocol_group_count, 1);
    }

    #[test]
    fn session_persists_only_configured_compression_instructions() {
        let mut session = Session::new("test-session", "test-model");
        let initial = serde_json::to_value(&session).unwrap();
        assert!(initial.get("compression_instructions").is_none());
        session.force_manual_compression = Some("keep errors".into());
        session.compression_instructions = Some("Focus on API contracts".into());
        let saved = serde_json::to_value(&session).unwrap();
        assert!(saved.get("force_manual_compression").is_none());
        assert_eq!(saved["compression_instructions"], "Focus on API contracts");
    }

    #[test]
    fn legacy_session_without_model_context_state_deserializes_unchanged() {
        let original = Session::new("legacy-context-ledger", "test-model");
        let mut json = serde_json::to_value(&original).unwrap();
        json.as_object_mut().unwrap().remove("model_context_state");

        let restored: Session = serde_json::from_value(json).unwrap();
        assert!(restored.model_context_state.is_none());
        assert!(restored.messages.is_empty());
        assert_eq!(restored.id, original.id);
        assert_eq!(restored.model, original.model);
    }

    #[test]
    fn new_root_session_starts_with_pending_title_generation() {
        let session = Session::new("root-1", "m");
        assert!(!session.title_generated);

        let json = serde_json::to_value(&session).unwrap();
        assert_eq!(json["title_generated"], serde_json::Value::Bool(false));
    }

    #[test]
    fn legacy_session_without_title_lifecycle_fails_safe_as_generated() {
        let session = Session::new("legacy", "m");
        let mut json = serde_json::to_value(&session).unwrap();
        json.as_object_mut().unwrap().remove("title_generated");

        let restored: Session = serde_json::from_value(json).unwrap();
        assert!(restored.title_generated);
    }

    #[test]
    fn new_child_is_depth_one_under_root() {
        let root = Session::new("root-1", "m");
        let child = Session::new_child_of("child-1", &root, "m", "c");
        assert_eq!(child.kind, SessionKind::Child);
        assert_eq!(child.parent_session_id.as_deref(), Some("root-1"));
        assert_eq!(child.root_session_id, "root-1");
        assert_eq!(child.spawn_depth, 1);
        assert!(child.title_generated);
    }

    #[test]
    fn child_lineage_preserves_fresh_session_defaults_at_max_depth() {
        let mut parent = Session::new_child("parent", "root", "m", "Parent");
        assert_eq!(parent.parent_session_id.as_deref(), Some("root"));
        assert_eq!(parent.spawn_depth, 1);
        assert_eq!(parent.parent_created_at, None);
        parent.spawn_depth = u32::MAX;
        parent.conversation_reset = Some(Default::default());
        parent.pinned = true;
        let child = Session::new_child_of("child", &parent, "other", "Child");
        assert_eq!(child.parent_created_at, Some(parent.created_at));
        assert_eq!(child.spawn_depth, u32::MAX);
        assert_eq!(child.root_session_id, "root");
        assert_eq!(child.title, "Child");
        assert_eq!(child.model, "other");
        assert_eq!(child.created_at, child.updated_at);
        assert!(child.conversation_reset.is_none());
        assert!(!child.pinned);
    }

    #[test]
    fn clear_stale_root_token_budget_clears_root_keeps_child() {
        // #230: a Root's persisted token_budget is a stale pre-#180 cache → clear
        // it on load so it re-resolves. A Child's is a genuine assigned sub-budget
        // → keep it.
        let mut root = Session::new("root-1", "m");
        root.token_budget = Some(crate::TokenBudget::for_model(1000));
        root.clear_stale_root_token_budget();
        assert!(
            root.token_budget.is_none(),
            "Root token_budget cleared on load"
        );

        let parent = Session::new("root-1", "m");
        let mut child = Session::new_child_of("child-1", &parent, "m", "c");
        child.token_budget = Some(crate::TokenBudget::for_model(500));
        child.clear_stale_root_token_budget();
        assert!(
            child.token_budget.is_some(),
            "Child assigned sub-budget preserved on load"
        );
    }

    #[test]
    fn new_child_of_supports_nesting_lineage() {
        // root -> child -> grandchild: parent walks one level, root stays
        // constant, depth increments.
        let root = Session::new("root-1", "m");
        let child = Session::new_child_of("child-1", &root, "m", "c");
        let grandchild = Session::new_child_of("gc-1", &child, "m", "g");
        assert_eq!(grandchild.parent_session_id.as_deref(), Some("child-1"));
        assert_eq!(grandchild.root_session_id, "root-1");
        assert_eq!(grandchild.spawn_depth, 2);
    }

    /// #520: the reasoning signature round-trips through serde and stays
    /// absent from the wire when unset (so pre-existing session files and
    /// consumers are untouched).
    #[test]
    fn message_summary_compression_kind_has_a_distinct_durable_discriminator() {
        let value = serde_json::to_value(CompressionEventKind::MessageSummary).unwrap();
        assert_eq!(value, serde_json::json!("message_summary"));
        assert_eq!(
            serde_json::from_value::<CompressionEventKind>(value).unwrap(),
            CompressionEventKind::MessageSummary
        );
    }

    #[test]
    fn reasoning_signature_serde_round_trip_and_backward_compat() {
        let signed =
            Message::assistant_with_reasoning("answer", None, Some("thinking text".to_string()))
                .with_reasoning_signature(Some("sig_123".to_string()));
        let json = serde_json::to_string(&signed).expect("serialize");
        assert!(json.contains("\"reasoning_signature\":\"sig_123\""));
        let back: Message = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(back.reasoning_signature.as_deref(), Some("sig_123"));

        // Unset → omitted from the wire entirely.
        let unsigned = Message::assistant("answer", None);
        let json = serde_json::to_string(&unsigned).expect("serialize");
        assert!(!json.contains("reasoning_signature"));

        // A legacy persisted message (no field at all) deserializes to None.
        let legacy =
            r#"{"id":"m1","role":"assistant","content":"old","created_at":"2026-01-01T00:00:00Z"}"#;
        let message: Message = serde_json::from_str(legacy).expect("legacy deserializes");
        assert_eq!(message.reasoning_signature, None);
    }
    #[test]
    fn effective_token_budget_prefers_execution_model_policy_snapshot_without_persisting_it() {
        let mut session = Session::new("effective-range", "current");
        let mut durable = crate::TokenBudget::for_model(200_000);
        durable.compression_trigger_percent = 95;
        let mut resolved = durable.clone();
        resolved.compression_trigger_percent = 80;
        session.token_budget = Some(durable);
        session.resolved_token_budget = Some(("execute-request-model".into(), resolved));
        assert_eq!(
            session
                .effective_token_budget()
                .unwrap()
                .compression_trigger_percent,
            80
        );
        assert_eq!(
            session
                .token_budget
                .as_ref()
                .unwrap()
                .compression_trigger_percent,
            95
        );
        session.token_budget = None;
        assert_eq!(
            session
                .effective_token_budget()
                .unwrap()
                .compression_trigger_percent,
            80
        );
        session.resolved_token_budget = None;
        assert!(session.effective_token_budget().is_none());
    }

    #[test]
    fn effective_token_budget_honors_replaced_host_limits_before_next_resolution() {
        let mut original = crate::TokenBudget::for_model(200_000);
        original.max_tool_output_tokens = 512;
        original.compression_trigger_percent = 95;
        let mut resolved = original.clone();
        resolved.compression_trigger_percent = 80;
        for (window, cap) in [(200_000, 64), (200_000, 0), (100_000, 512)] {
            let mut session = Session::new("host-budget-replacement", "stale-model-label");
            let mut replacement = original.clone();
            replacement.max_context_tokens = window;
            replacement.max_tool_output_tokens = cap;
            session.token_budget = Some(replacement.clone());
            session.resolved_token_budget = Some(("execute-model".into(), resolved.clone()));
            assert_eq!(session.effective_token_budget(), Some(&replacement));
        }
    }
}
