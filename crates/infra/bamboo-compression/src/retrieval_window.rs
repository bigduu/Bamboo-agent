//! Pure candidate planning for retrieval-window context management.
//!
//! The planner in this module deliberately stops before any session mutation.
//! It selects provider-safe turns and exchanges that a later lifecycle step
//! may archive after capability and persistence invariants have been verified.

mod recovery;
pub use recovery::recover_archived_turn;
#[cfg(any(test, feature = "local-minilm"))]
pub use recovery::{SemanticRecovery, Unavailable as SemanticUnavailable};

use crate::{TiktokenTokenCounter, TokenBudget, TokenCounter};
use bamboo_domain::{
    sha256_hex, CompressionEvent, CompressionEventKind, CompressionTriggerType, Message,
    MessagePart, ModelContextResetReason, Role, Session, TokenBudgetUsage,
};
use chrono::Utc;
use std::collections::{BTreeMap, HashMap, HashSet};
use thiserror::Error;

/// Planning inputs for an exact-history window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetrievalWindowPolicy {
    /// Legacy receipt field. Never used to prevent archival.
    pub min_recent_user_turns: usize,
    /// Desired percentage of the provider context window after archiving.
    pub target_usage_percent: u8,
}

/// Provider-prepared token estimates supplied to the pure planner.
///
/// Most persisted text messages can be estimated directly. Messages containing
/// images need a model-visible image estimate rather than tokenizing attachment
/// URLs or base64 text. Callers that prepared the request can replace the whole
/// message estimate by its stable message ID.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RetrievalWindowTokenAccounting {
    /// Provider-visible prompt/tool tokens outside `Session.messages` that
    /// remain after the retrieval boundary resets the model-context epoch.
    pub fixed_prompt_tokens: u32,
    /// Provider-visible tokens outside `Session.messages` that are present in
    /// the current request but are deterministically removed when the
    /// retrieval boundary resets the model-context/provider transcript epoch.
    pub boundary_reclaimable_tokens: u32,
    /// Complete provider-visible token cost overrides keyed by message ID.
    pub provider_message_tokens: BTreeMap<String, u32>,
}

/// Immutable evidence describing a safe retrieval-window archive candidate set.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct RetrievalWindowCandidatePlan {
    /// Whether additional evidence groups were protected during selection.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub adaptive_retention: bool,
    /// Message IDs to archive, in authoritative session order.
    pub message_ids_to_archive: Vec<String>,
    /// Number of messages selected for archival.
    pub archive_message_count: usize,
    /// Number of complete logical groups selected, including a preamble group.
    pub archive_group_count: usize,
    /// Number of selected groups anchored by a user message.
    pub archive_user_turn_count: usize,
    /// Tokens represented by `message_ids_to_archive`.
    pub archive_message_tokens: u32,
    /// Number of active messages observed before candidate selection.
    pub active_message_count: usize,
    /// Versioned digest of every token-relevant active message field and its
    /// order at planning time.
    pub active_state_sha256: String,
    /// Versioned digest of the fixed prompt cost and provider-prepared message
    /// token estimate overrides used by this plan.
    pub token_accounting_sha256: String,
    /// Active message plus fixed prompt tokens before candidate selection.
    pub active_tokens_before: u32,
    /// Projected active tokens after the candidate messages are removed.
    pub projected_active_tokens_after: u32,
    /// Compression window, including any tighter independent input ceiling.
    pub context_window_tokens: u32,
    /// Effective provider request-input limit after output and safety reserves.
    pub request_input_limit_tokens: u32,
    /// Effective token target after output/safety reserves are respected.
    pub target_tokens: u32,
    /// Requested target percentage retained for observability.
    pub target_usage_percent: u8,
    /// Legacy recent-turn setting recorded for compatibility.
    pub min_recent_user_turns: usize,
    /// Provider-visible prompt/tool tokens outside `Session.messages`.
    pub fixed_prompt_tokens: u32,
    /// Provider-visible tokens reclaimed once by the committed model-context
    /// boundary, independently of which ordinary message groups are archived.
    pub boundary_reclaimable_tokens: u32,
    /// Tokens contributed by active system messages.
    pub system_message_tokens: u32,
    /// Active messages whose cost came from provider-prepared estimates.
    pub provider_message_token_override_count: usize,
    /// Active message tokens that cannot be selected by this plan.
    pub protected_active_tokens: u32,
    /// Retained user requests within the legacy reporting range.
    pub retained_recent_user_turn_count: usize,
    /// Total user-anchored groups projected to remain active.
    pub retained_user_turn_count: usize,
    /// Oldest projected retained non-system message, if one remains.
    pub oldest_retained_message_id: Option<String>,
    /// User anchor of the oldest projected retained user turn, if one remains.
    pub oldest_retained_user_message_id: Option<String>,
    /// Unsafe protocol groups that constrained selection.
    pub incomplete_protocol_group_count: usize,
    /// Private integrity seal over every caller-visible evidence field.
    ///
    /// The public fields remain inspectable for lifecycle decisions and
    /// observability, but safe external callers cannot update this seal after
    /// mutating a cloned plan. Application verifies it immediately before any
    /// session mutation.
    #[serde(skip)]
    evidence_sha256: String,
}

/// Structured reason why retrieval-window planning could not produce a plan.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RetrievalWindowPlanError {
    #[error("retrieval-window target usage percent must be between 1 and 100 (got {target_usage_percent})")]
    InvalidTargetUsagePercent { target_usage_percent: u8 },
    #[error(
        "invalid token budget for retrieval-window planning (context={context_window_tokens}, request_input={max_request_input_tokens})"
    )]
    InvalidTokenBudget {
        context_window_tokens: u32,
        max_request_input_tokens: u32,
    },
    #[error("token accounting overflow while planning retrieval-window archive candidates")]
    TokenAccountingOverflow,
    #[error("provider-aware token accounting is required for image message {message_id}")]
    MissingProviderMessageTokenEstimate { message_id: String },
    #[error("no active messages are available for retrieval-window planning")]
    NoActiveMessages,
    #[error(
        "retrieval-window target is already satisfied (active={active_tokens}, target={target_tokens})"
    )]
    TargetAlreadySatisfied {
        active_tokens: u32,
        target_tokens: u32,
    },
    #[error(
        "no eligible active logical group can be archived (active={active_tokens}, target={target_tokens}, protected={protected_active_tokens}, incomplete_protocol_groups={incomplete_protocol_group_count})"
    )]
    NothingToArchive {
        active_tokens: u32,
        target_tokens: u32,
        protected_active_tokens: u32,
        incomplete_protocol_group_count: usize,
    },
    #[error(
        "protected active content prevents the retrieval-window target (projected={projected_tokens}, target={target_tokens}, protected={protected_active_tokens}, fixed={fixed_prompt_tokens}, incomplete_protocol_groups={incomplete_protocol_group_count})"
    )]
    ProtectedContentExceedsTarget {
        projected_tokens: u32,
        target_tokens: u32,
        protected_active_tokens: u32,
        fixed_prompt_tokens: u32,
        incomplete_protocol_group_count: usize,
    },
}

/// Result of committing a retrieval-window boundary to an in-memory session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetrievalWindowApplyResult {
    pub event_id: String,
    pub newly_archived_message_count: usize,
    pub idempotent_replay: bool,
}

/// Structured reason why a retrieval-window plan could not be committed.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RetrievalWindowApplyError {
    #[error("retrieval-window plan has no candidate messages")]
    EmptyCandidateSet,
    #[error("retrieval-window plan candidate at index {index} has an empty message ID")]
    EmptyCandidateId { index: usize },
    #[error("retrieval-window plan repeats candidate message ID {message_id}")]
    DuplicateCandidateId { message_id: String },
    #[error("retrieval-window candidate message {message_id} is missing from the session")]
    MissingCandidateMessage { message_id: String },
    #[error("retrieval-window candidate message ID {message_id} is not unique in the session")]
    DuplicateSessionMessageId { message_id: String },
    #[error("retrieval-window candidate message {message_id} is out of session order")]
    CandidateOrderMismatch { message_id: String },
    #[error("retrieval-window plan evidence is inconsistent: {field}")]
    InconsistentPlan { field: &'static str },
    #[error("session already has a conversation summary")]
    PreExistingConversationSummary,
    #[error("retrieval-window plan was only partially applied")]
    PartialApplication,
    #[error("active candidate message {message_id} is already correlated to an archive event")]
    ActiveCandidateAlreadyCorrelated { message_id: String },
    #[error("retrieval-window candidate message {message_id} is a system message")]
    SystemMessageCandidate { message_id: String },
    #[error("retrieval-window candidates do not cover a complete logical group")]
    IncompleteLogicalGroup,
    #[error("retrieval-window candidates contain an unsafe tool call/result chain")]
    UnsafeToolProtocol,
    #[error("retrieval-window candidates include the current user request")]
    CurrentRequestCandidate,
    #[error("retrieval-window plan is stale: {invariant}")]
    StalePlan { invariant: &'static str },
    #[error("retrieval-window replay candidates refer to different archive events")]
    MixedArchiveEvents,
    #[error("retrieval-window replay event {event_id} is missing or duplicated")]
    MissingOrDuplicateArchiveEvent { event_id: String },
    #[error("archive event {event_id} was produced by a different compression strategy")]
    ArchiveEventKindConflict { event_id: String },
    #[error("retrieval-window replay evidence does not match event {event_id}: {field}")]
    ArchiveEventEvidenceMismatch {
        event_id: String,
        field: &'static str,
    },
    #[error("token accounting overflow while applying retrieval-window plan")]
    TokenAccountingOverflow,
}

#[derive(Debug, Clone, Copy)]
struct IndexedMessage<'a> {
    session_index: usize,
    message: &'a Message,
}

#[derive(Debug)]
struct LogicalGroup<'a> {
    messages: Vec<IndexedMessage<'a>>,
    user_message_id: Option<&'a str>,
    protocol_safe: bool,
    required: bool,
    protected: bool,
    token_count: u32,
}

impl<'a> LogicalGroup<'a> {
    fn unanchored(message: IndexedMessage<'a>) -> Self {
        Self {
            messages: vec![message],
            user_message_id: None,
            protocol_safe: true,
            required: false,
            protected: false,
            token_count: 0,
        }
    }

    fn user_turn(message: IndexedMessage<'a>) -> Self {
        Self {
            user_message_id: Some(&message.message.id),
            messages: vec![message],
            protocol_safe: true,
            required: false,
            protected: false,
            token_count: 0,
        }
    }
}

struct RetainedWindow<'a> {
    user_turn_count: usize,
    recent_user_turn_count: usize,
    oldest_message_id: Option<&'a str>,
    oldest_user_message_id: Option<&'a str>,
}

fn retained_window<'a>(
    groups: &[LogicalGroup<'a>],
    selected_group_indexes: &HashSet<usize>,
    min_recent_user_turns: usize,
) -> RetainedWindow<'a> {
    let retained = groups
        .iter()
        .enumerate()
        .filter(|(index, _)| !selected_group_indexes.contains(index))
        .map(|(_, group)| group);
    let mut user_ids = retained.clone().filter_map(|group| group.user_message_id);
    let user_turn_count = user_ids.clone().count();
    RetainedWindow {
        user_turn_count,
        recent_user_turn_count: user_turn_count.min(min_recent_user_turns),
        oldest_message_id: retained
            .flat_map(|group| &group.messages)
            .min_by_key(|indexed| indexed.session_index)
            .map(|indexed| indexed.message.id.as_str()),
        oldest_user_message_id: user_ids.next(),
    }
}

/// Build a pure retrieval-window plan with no fixed prompt cost.
pub fn build_retrieval_window_candidate_plan(
    session: &Session,
    budget: &TokenBudget,
    policy: RetrievalWindowPolicy,
) -> Result<RetrievalWindowCandidatePlan, RetrievalWindowPlanError> {
    build_retrieval_window_candidate_plan_with_token_accounting(
        session,
        budget,
        policy,
        &RetrievalWindowTokenAccounting::default(),
    )
}

/// Build a pure retrieval-window plan while accounting for prompt blocks and
/// tool schemas rendered outside `Session.messages`.
pub fn build_retrieval_window_candidate_plan_with_fixed_tokens(
    session: &Session,
    budget: &TokenBudget,
    policy: RetrievalWindowPolicy,
    fixed_prompt_tokens: u32,
) -> Result<RetrievalWindowCandidatePlan, RetrievalWindowPlanError> {
    build_retrieval_window_candidate_plan_with_token_accounting(
        session,
        budget,
        policy,
        &RetrievalWindowTokenAccounting {
            fixed_prompt_tokens,
            ..RetrievalWindowTokenAccounting::default()
        },
    )
}

/// Build a pure retrieval-window plan with provider-aware message costs.
///
/// An override replaces the complete locally estimated cost of its message. It
/// must therefore be computed after provider-visible transformations such as
/// attachment resolution and image fallback. Any active image message without
/// an override fails closed rather than underestimating the request.
pub fn build_retrieval_window_candidate_plan_with_token_accounting(
    session: &Session,
    budget: &TokenBudget,
    policy: RetrievalWindowPolicy,
    accounting: &RetrievalWindowTokenAccounting,
) -> Result<RetrievalWindowCandidatePlan, RetrievalWindowPlanError> {
    build_retrieval_window_candidate_plan_with_counter(
        session,
        budget,
        policy,
        accounting,
        ArchiveGoal::Target,
        &TiktokenTokenCounter::default(),
    )
}

/// Archive every eligible old group while retaining the protected footprint.
///
/// Used when the desired target cannot be reached or when a provider rejected
/// the locally estimated context size. The protected footprint must still fit
/// the effective provider input limit. The plan records both that footprint
/// and the configured target percentage.
pub fn build_retrieval_window_full_archive_plan_with_token_accounting(
    session: &Session,
    budget: &TokenBudget,
    policy: RetrievalWindowPolicy,
    accounting: &RetrievalWindowTokenAccounting,
) -> Result<RetrievalWindowCandidatePlan, RetrievalWindowPlanError> {
    build_retrieval_window_candidate_plan_with_counter(
        session,
        budget,
        policy,
        accounting,
        ArchiveGoal::Maximum,
        &TiktokenTokenCounter::default(),
    )
}

/// Before dispatch, allow the model to consume the newest tool batch if it
/// fits. In particular, re-reading archived evidence must make progress even
/// when the request alone is above the normal compaction target.
pub fn build_automatic_retrieval_window_plan(
    session: &Session,
    budget: &TokenBudget,
    policy: RetrievalWindowPolicy,
    accounting: &RetrievalWindowTokenAccounting,
) -> Result<RetrievalWindowCandidatePlan, RetrievalWindowPlanError> {
    build_retrieval_window_candidate_plan_with_counter(
        session,
        budget,
        policy,
        accounting,
        ArchiveGoal::Automatic,
        &TiktokenTokenCounter::default(),
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ArchiveGoal {
    Target,
    Automatic,
    Adaptive,
    Maximum,
}

/// Prefer evidence while the retained footprint stays below the automatic
/// trigger. At or above the trigger, use ordinary exact archival so a new
/// window does not immediately need another archive for the same evidence.
pub fn build_adaptive_retrieval_window_plan(
    session: &Session,
    budget: &TokenBudget,
    policy: RetrievalWindowPolicy,
    accounting: &RetrievalWindowTokenAccounting,
) -> Result<RetrievalWindowCandidatePlan, RetrievalWindowPlanError> {
    build_retrieval_window_candidate_plan_with_counter(
        session,
        budget,
        policy,
        accounting,
        ArchiveGoal::Adaptive,
        &TiktokenTokenCounter::default(),
    )
}

impl RetrievalWindowCandidatePlan {
    /// Budget one extra request with all archived text read back. Defer only
    /// when projected savings do not repay that cost and at least a tenth
    /// of the effective request budget remains free. The current request
    /// excludes the prospective history marker included in the archive plan.
    pub fn should_defer_archive(&self, current_input: u32, rounds: std::num::NonZeroU16) -> bool {
        let savings = current_input.saturating_sub(self.projected_active_tokens_after);
        let replay =
            u64::from(self.projected_active_tokens_after) + u64::from(self.archive_message_tokens);
        u64::from(current_input) * 10 < u64::from(self.request_input_limit_tokens) * 9
            && u64::from(savings) * u64::from(rounds.get()) <= replay
    }
}

fn build_retrieval_window_candidate_plan_with_counter(
    session: &Session,
    budget: &TokenBudget,
    policy: RetrievalWindowPolicy,
    accounting: &RetrievalWindowTokenAccounting,
    goal: ArchiveGoal,
    counter: &impl TokenCounter,
) -> Result<RetrievalWindowCandidatePlan, RetrievalWindowPlanError> {
    validate_inputs(budget, policy)?;

    let (system_messages, mut groups, active_message_count) = build_logical_groups(session);
    if active_message_count == 0 {
        return Err(RetrievalWindowPlanError::NoActiveMessages);
    }

    let system_tokens = count_indexed_messages(&system_messages, accounting, counter)?;
    for group in &mut groups {
        group.token_count = count_indexed_messages(&group.messages, accounting, counter)?;
    }
    let group_tokens = checked_sum(groups.iter().map(|group| group.token_count))?;
    let post_boundary_active_tokens = accounting
        .fixed_prompt_tokens
        .checked_add(system_tokens)
        .and_then(|tokens| tokens.checked_add(group_tokens))
        .ok_or(RetrievalWindowPlanError::TokenAccountingOverflow)?;
    let active_tokens_before = post_boundary_active_tokens
        .checked_add(accounting.boundary_reclaimable_tokens)
        .ok_or(RetrievalWindowPlanError::TokenAccountingOverflow)?;

    let trigger_tokens = budget.compression_thresholds().trigger_tokens;
    let mut adaptive_retention = goal == ArchiveGoal::Adaptive;
    if adaptive_retention {
        protect_evidence(&mut groups);
        let footprint = post_boundary_active_tokens
            - checked_sum(
                groups
                    .iter()
                    .filter(|g| !g.protected)
                    .map(|g| g.token_count),
            )?;
        // The provider transcript can be reclaimed only by committing a
        // nonempty archive. Keep ordinary candidates available if retaining
        // every group would prevent recovery or mask an incomplete chain.
        let needs_boundary = active_tokens_before > budget.max_request_input_tokens()
            || groups.iter().any(|group| !group.protocol_safe);
        // A soft target may yield to useful evidence, but a floor at the
        // trigger would repeat the same archive on every subsequent round.
        // Count fixed and system tokens, excluding the one-time epoch reset.
        if footprint >= trigger_tokens
            || (needs_boundary && groups.iter().all(|group| group.protected))
        {
            tracing::debug!(
                footprint,
                trigger_tokens,
                "releasing adaptive evidence preferences for ordinary retrieval archival"
            );
            for group in &mut groups {
                group.protected = group.required;
            }
            adaptive_retention = false;
        }
    }

    let protected_group_tokens = checked_sum(
        groups
            .iter()
            .filter(|group| group.protected)
            .map(|group| group.token_count),
    )?;
    let protected_active_tokens = system_tokens
        .checked_add(protected_group_tokens)
        .ok_or(RetrievalWindowPlanError::TokenAccountingOverflow)?;
    let incomplete_protocol_group_count =
        groups.iter().filter(|group| !group.protocol_safe).count();
    let configured_target_tokens =
        effective_retrieval_window_target_tokens(budget, policy.target_usage_percent);
    let minimum_projected_active_tokens = accounting
        .fixed_prompt_tokens
        .checked_add(protected_active_tokens)
        .ok_or(RetrievalWindowPlanError::TokenAccountingOverflow)?;
    if goal != ArchiveGoal::Target
        && minimum_projected_active_tokens > budget.max_request_input_tokens()
    {
        return Err(RetrievalWindowPlanError::ProtectedContentExceedsTarget {
            projected_tokens: minimum_projected_active_tokens,
            target_tokens: budget.max_request_input_tokens(),
            protected_active_tokens,
            fixed_prompt_tokens: accounting.fixed_prompt_tokens,
            incomplete_protocol_group_count,
        });
    }
    let target_tokens = match goal {
        ArchiveGoal::Maximum => minimum_projected_active_tokens,
        ArchiveGoal::Target => configured_target_tokens,
        ArchiveGoal::Automatic | ArchiveGoal::Adaptive => {
            // Budget the newest exchange only while it fits the actual input
            // limit. Large outputs remain eligible for exact archival, and the
            // next exchange makes its predecessor reclaimable immediately.
            let with_result = groups
                .last()
                .filter(|group| {
                    !group.protected
                        && group.user_message_id.is_none()
                        && group
                            .messages
                            .last()
                            .is_some_and(|m| m.message.role == Role::Tool)
                })
                .and_then(|group| minimum_projected_active_tokens.checked_add(group.token_count))
                .filter(|&tokens| tokens <= budget.max_request_input_tokens());
            // An epoch reset requires a nonempty archive. If there is no
            // earlier exchange to archive, do not count a hypothetical reset
            // as space for this result. Keep the actual request if it fits,
            // otherwise reclaim the batch and reset together.
            match with_result {
                Some(tokens) if tokens == post_boundary_active_tokens => {
                    if active_tokens_before <= budget.max_request_input_tokens() {
                        active_tokens_before
                    } else {
                        minimum_projected_active_tokens
                    }
                }
                _ => configured_target_tokens
                    .max(with_result.unwrap_or(minimum_projected_active_tokens)),
            }
        }
    };

    if matches!(goal, ArchiveGoal::Automatic | ArchiveGoal::Adaptive)
        && target_tokens >= trigger_tokens
        && target_tokens > configured_target_tokens
    {
        // Attribute unresolved pressure without logging content or identifiers.
        tracing::warn!(
            configured_target_tokens,
            target_tokens,
            trigger_tokens,
            fixed_prompt_tokens = accounting.fixed_prompt_tokens,
            system_tokens,
            protected_group_tokens,
            incomplete_protocol_group_count,
            incomplete_protocol_tokens = groups
                .iter()
                .filter(|g| !g.protocol_safe)
                .map(|g| g.token_count)
                .sum::<u32>(),
            above_floor_tokens = target_tokens.saturating_sub(minimum_projected_active_tokens),
            "required retrieval context keeps the window at or above the compression trigger"
        );
    }
    if active_tokens_before <= target_tokens {
        return Err(RetrievalWindowPlanError::TargetAlreadySatisfied {
            active_tokens: active_tokens_before,
            target_tokens,
        });
    }

    let mut selected_group_indexes = HashSet::new();
    let mut message_ids_to_archive = Vec::new();
    let mut archive_message_tokens = 0u32;
    // Every non-empty retrieval-window commit resets the provider-native and
    // model-context epochs before dispatch. Account that one-time reclaim
    // before selecting ordinary message groups, while still requiring at least
    // one eligible group so the boundary cannot exist without an archive.
    let mut projected_active_tokens_after = post_boundary_active_tokens;
    let mut archive_user_turn_count = 0usize;

    for (group_index, group) in groups.iter().enumerate() {
        if projected_active_tokens_after <= target_tokens && !message_ids_to_archive.is_empty() {
            break;
        }
        if group.protected {
            continue;
        }

        selected_group_indexes.insert(group_index);
        archive_message_tokens = archive_message_tokens
            .checked_add(group.token_count)
            .ok_or(RetrievalWindowPlanError::TokenAccountingOverflow)?;
        projected_active_tokens_after = projected_active_tokens_after
            .checked_sub(group.token_count)
            .ok_or(RetrievalWindowPlanError::TokenAccountingOverflow)?;
        if group.user_message_id.is_some() {
            archive_user_turn_count += 1;
        }
        message_ids_to_archive.extend(
            group
                .messages
                .iter()
                .map(|indexed| indexed.message.id.clone()),
        );
    }

    if message_ids_to_archive.is_empty() {
        return Err(RetrievalWindowPlanError::NothingToArchive {
            active_tokens: active_tokens_before,
            target_tokens,
            protected_active_tokens,
            incomplete_protocol_group_count,
        });
    }
    if projected_active_tokens_after > target_tokens {
        return Err(RetrievalWindowPlanError::ProtectedContentExceedsTarget {
            projected_tokens: projected_active_tokens_after,
            target_tokens,
            protected_active_tokens,
            fixed_prompt_tokens: accounting.fixed_prompt_tokens,
            incomplete_protocol_group_count,
        });
    }

    let retained = retained_window(
        &groups,
        &selected_group_indexes,
        policy.min_recent_user_turns,
    );
    let mut plan = RetrievalWindowCandidatePlan {
        adaptive_retention,
        archive_message_count: message_ids_to_archive.len(),
        archive_group_count: selected_group_indexes.len(),
        archive_user_turn_count,
        archive_message_tokens,
        active_message_count,
        active_state_sha256: active_state_sha256(session),
        token_accounting_sha256: token_accounting_sha256(accounting),
        active_tokens_before,
        projected_active_tokens_after,
        context_window_tokens: budget.compression_window_tokens(),
        request_input_limit_tokens: budget.max_request_input_tokens(),
        target_tokens,
        target_usage_percent: policy.target_usage_percent,
        min_recent_user_turns: policy.min_recent_user_turns,
        fixed_prompt_tokens: accounting.fixed_prompt_tokens,
        boundary_reclaimable_tokens: accounting.boundary_reclaimable_tokens,
        system_message_tokens: system_tokens,
        provider_message_token_override_count: system_messages
            .iter()
            .chain(groups.iter().flat_map(|group| group.messages.iter()))
            .filter(|indexed| {
                accounting
                    .provider_message_tokens
                    .contains_key(&indexed.message.id)
            })
            .count(),
        protected_active_tokens,
        retained_recent_user_turn_count: retained.recent_user_turn_count,
        retained_user_turn_count: retained.user_turn_count,
        oldest_retained_message_id: retained.oldest_message_id.map(str::to_owned),
        oldest_retained_user_message_id: retained.oldest_user_message_id.map(str::to_owned),
        incomplete_protocol_group_count,
        message_ids_to_archive,
        evidence_sha256: String::new(),
    };
    plan.evidence_sha256 = plan_evidence_sha256(&plan);
    Ok(plan)
}

#[derive(Debug, Clone, Copy)]
struct ValidatedRetrievalWindowUsage {
    system_tokens: u32,
    window_tokens: u32,
}

/// Atomically archive active rows, preserving any required legacy summary.
///
/// This operation is intentionally separate from [`crate::apply_compression_plan`]:
/// it never creates a summary or recovery message and performs every fallible
/// validation before mutating the session. `current_budget` and
/// `current_accounting` must describe the provider request that will follow the
/// commit. `current_policy` must be the live strategy snapshot that will govern
/// the following request. The function binds those inputs without rerunning
/// provider transforms or attachment I/O.
pub fn apply_retrieval_window_plan(
    session: &mut Session,
    plan: &RetrievalWindowCandidatePlan,
    current_policy: RetrievalWindowPolicy,
    current_budget: &TokenBudget,
    current_accounting: &RetrievalWindowTokenAccounting,
) -> Result<RetrievalWindowApplyResult, RetrievalWindowApplyError> {
    apply_retrieval_window_plan_with_trigger(
        session,
        plan,
        current_policy,
        current_budget,
        current_accounting,
        CompressionTriggerType::Auto,
    )
}

/// Apply a validated retrieval-window plan while preserving the runtime
/// trigger that caused this boundary. The legacy wrapper above remains an
/// automatic trigger for backward-compatible callers.
pub fn apply_retrieval_window_plan_with_trigger(
    session: &mut Session,
    plan: &RetrievalWindowCandidatePlan,
    current_policy: RetrievalWindowPolicy,
    current_budget: &TokenBudget,
    current_accounting: &RetrievalWindowTokenAccounting,
    trigger_type: CompressionTriggerType,
) -> Result<RetrievalWindowApplyResult, RetrievalWindowApplyError> {
    apply_retrieval_window_plan_with_event_id(
        session,
        plan,
        current_policy,
        current_budget,
        current_accounting,
        trigger_type,
        None,
    )
}

/// Apply a plan with the same identity that was used to report its progress.
pub fn apply_retrieval_window_plan_with_event_id(
    session: &mut Session,
    plan: &RetrievalWindowCandidatePlan,
    current_policy: RetrievalWindowPolicy,
    current_budget: &TokenBudget,
    current_accounting: &RetrievalWindowTokenAccounting,
    trigger_type: CompressionTriggerType,
    event_id: Option<&str>,
) -> Result<RetrievalWindowApplyResult, RetrievalWindowApplyError> {
    let usage = validate_apply_plan_arithmetic(plan)?;
    if session.conversation_summary.is_some() && !session.can_retain_summary_for_retrieval() {
        return Err(RetrievalWindowApplyError::PreExistingConversationSummary);
    }
    validate_current_policy(plan, current_policy)?;
    validate_current_token_budget(plan, current_budget)?;
    validate_current_token_accounting(plan, current_accounting)?;

    let candidate_indexes = resolve_candidate_indexes(session, plan)?;
    let active_count = candidate_indexes
        .iter()
        .filter(|index| !session.messages[**index].compressed)
        .count();
    let archived_count = candidate_indexes.len().saturating_sub(active_count);

    if active_count > 0 && archived_count > 0 {
        return Err(RetrievalWindowApplyError::PartialApplication);
    }
    if archived_count == candidate_indexes.len() {
        validate_plan_evidence(plan)?;
        return validate_idempotent_replay(session, plan, &candidate_indexes, &trigger_type);
    }

    for index in &candidate_indexes {
        let message = &session.messages[*index];
        if message.compressed_by_event_id.is_some() {
            return Err(
                RetrievalWindowApplyError::ActiveCandidateAlreadyCorrelated {
                    message_id: message.id.clone(),
                },
            );
        }
        if matches!(message.role, Role::System) {
            return Err(RetrievalWindowApplyError::SystemMessageCandidate {
                message_id: message.id.clone(),
            });
        }
    }

    validate_active_plan_structure(session, plan)?;
    validate_plan_evidence(plan)?;

    let mut event = CompressionEvent::new(
        plan.archive_message_count,
        plan.archive_group_count,
        usage_percentage(plan.active_tokens_before, plan.context_window_tokens),
        usage_percentage(
            plan.projected_active_tokens_after,
            plan.context_window_tokens,
        ),
        0,
        trigger_type,
        0.0,
        None,
        0,
    );
    event.kind = CompressionEventKind::RetrievalWindow;
    if let Some(id) = event_id {
        event.id = id.to_owned();
    }
    event.source_tokens = plan.archive_message_tokens;
    event.fixed_prompt_tokens = plan.fixed_prompt_tokens;
    event.retrieval_active_tokens_before = plan.active_tokens_before;
    event.retrieval_active_message_count_before = plan.active_message_count;
    event.retrieval_active_state_sha256 = Some(plan.active_state_sha256.clone());
    event.retrieval_token_accounting_sha256 = Some(plan.token_accounting_sha256.clone());
    event.retrieval_active_tokens_after = plan.projected_active_tokens_after;
    event.retrieval_target_tokens = plan.target_tokens;
    event.retrieval_target_usage_percent = plan.target_usage_percent;
    event.retrieval_archived_group_count = plan.archive_group_count;
    event.retrieval_archived_user_turn_count = plan.archive_user_turn_count;
    event.retrieval_archived_message_tokens = plan.archive_message_tokens;
    event.retrieval_boundary_reclaimed_tokens = plan.boundary_reclaimable_tokens;
    event.retrieval_system_message_tokens = plan.system_message_tokens;
    event.retrieval_context_window_tokens = plan.context_window_tokens;
    event.retrieval_request_input_limit_tokens = plan.request_input_limit_tokens;
    event.retrieval_min_recent_user_turns = plan.min_recent_user_turns;
    event.retrieval_retained_recent_user_turn_count = plan.retained_recent_user_turn_count;
    event.retrieval_retained_user_turn_count = plan.retained_user_turn_count;
    event
        .retrieval_oldest_retained_message_id
        .clone_from(&plan.oldest_retained_message_id);
    event
        .retrieval_oldest_retained_user_message_id
        .clone_from(&plan.oldest_retained_user_message_id);
    event.retrieval_provider_message_token_override_count =
        plan.provider_message_token_override_count;
    event.retrieval_protected_active_tokens = plan.protected_active_tokens;
    event.retrieval_incomplete_protocol_group_count = plan.incomplete_protocol_group_count;
    let event_id = event.id.clone();

    for index in candidate_indexes {
        session.messages[index].compressed = true;
        session.messages[index].compressed_by_event_id = Some(event_id.clone());
    }
    session.compression_events.push(event);
    let previous_cache_read_input_tokens = session
        .token_usage
        .as_ref()
        .map(|usage| usage.cache_read_input_tokens)
        .unwrap_or(0);
    let previous_provider_prompt_usage = session
        .token_usage
        .as_ref()
        .and_then(|usage| usage.provider_prompt_usage)
        .map(|mut usage| {
            usage.retained_from_previous_call = true;
            usage
        });
    session.token_usage = Some(TokenBudgetUsage {
        system_tokens: usage.system_tokens,
        summary_tokens: 0,
        window_tokens: usage.window_tokens,
        total_tokens: plan.projected_active_tokens_after,
        max_context_tokens: current_budget.max_context_tokens,
        budget_limit: plan.request_input_limit_tokens,
        truncation_occurred: false,
        segments_removed: plan.archive_group_count,
        prompt_cached_tool_outputs: 0,
        prompt_cached_tool_tokens_saved: 0,
        thinking_tokens: 0,
        cache_read_input_tokens: previous_cache_read_input_tokens,
        provider_prompt_usage: previous_provider_prompt_usage,
        context_pressure: current_budget.context_pressure(plan.projected_active_tokens_after),
    });
    session.reset_model_context_epoch(ModelContextResetReason::Compression);
    session.updated_at = Utc::now();

    Ok(RetrievalWindowApplyResult {
        event_id,
        newly_archived_message_count: plan.archive_message_count,
        idempotent_replay: false,
    })
}

fn validate_apply_plan_arithmetic(
    plan: &RetrievalWindowCandidatePlan,
) -> Result<ValidatedRetrievalWindowUsage, RetrievalWindowApplyError> {
    if plan.message_ids_to_archive.is_empty() {
        return Err(RetrievalWindowApplyError::EmptyCandidateSet);
    }
    if plan.archive_message_count != plan.message_ids_to_archive.len() {
        return Err(RetrievalWindowApplyError::InconsistentPlan {
            field: "archive_message_count",
        });
    }
    if plan.archive_group_count == 0 || plan.archive_group_count > plan.archive_message_count {
        return Err(RetrievalWindowApplyError::InconsistentPlan {
            field: "archive_group_count",
        });
    }
    if plan.archive_user_turn_count > plan.archive_group_count {
        return Err(RetrievalWindowApplyError::InconsistentPlan {
            field: "archive_user_turn_count",
        });
    }
    if plan.active_message_count < plan.archive_message_count {
        return Err(RetrievalWindowApplyError::InconsistentPlan {
            field: "active_message_count",
        });
    }
    if !(1..=100).contains(&plan.target_usage_percent) {
        return Err(RetrievalWindowApplyError::InconsistentPlan {
            field: "target_usage_percent",
        });
    }
    if plan.context_window_tokens == 0
        || plan.request_input_limit_tokens == 0
        || plan.request_input_limit_tokens > plan.context_window_tokens
    {
        return Err(RetrievalWindowApplyError::InconsistentPlan {
            field: "request_input_limit_tokens",
        });
    }
    let expected_target = effective_target_tokens(
        plan.context_window_tokens,
        plan.request_input_limit_tokens,
        plan.target_usage_percent,
    );
    // A sealed maximum or automatic plan can exceed the desired target
    // only at its exact retained footprint, within the hard input limit.
    let protected_with_fixed = plan
        .fixed_prompt_tokens
        .checked_add(plan.protected_active_tokens)
        .ok_or(RetrievalWindowApplyError::TokenAccountingOverflow)?;
    let exact_fit = plan.target_tokens <= plan.request_input_limit_tokens
        && plan.projected_active_tokens_after == plan.target_tokens;
    if plan.target_tokens > expected_target && !exact_fit {
        return Err(RetrievalWindowApplyError::InconsistentPlan {
            field: "target_tokens",
        });
    }
    if plan.active_tokens_before <= plan.target_tokens
        || plan.projected_active_tokens_after > plan.target_tokens
        || plan.archive_message_tokens == 0
        || plan
            .active_tokens_before
            .checked_sub(plan.boundary_reclaimable_tokens)
            .and_then(|tokens| tokens.checked_sub(plan.archive_message_tokens))
            != Some(plan.projected_active_tokens_after)
    {
        return Err(RetrievalWindowApplyError::InconsistentPlan {
            field: "active_token_arithmetic",
        });
    }
    if plan.retained_recent_user_turn_count > plan.retained_user_turn_count {
        return Err(RetrievalWindowApplyError::InconsistentPlan {
            field: "retained_recent_user_turn_count",
        });
    }
    if plan.protected_active_tokens < plan.system_message_tokens {
        return Err(RetrievalWindowApplyError::InconsistentPlan {
            field: "protected_active_tokens",
        });
    }

    let system_tokens = plan
        .fixed_prompt_tokens
        .checked_add(plan.system_message_tokens)
        .ok_or(RetrievalWindowApplyError::TokenAccountingOverflow)?;
    if system_tokens > plan.projected_active_tokens_after
        || protected_with_fixed > plan.projected_active_tokens_after
    {
        return Err(RetrievalWindowApplyError::InconsistentPlan {
            field: "projected_active_tokens_after",
        });
    }
    let window_tokens = plan
        .projected_active_tokens_after
        .checked_sub(system_tokens)
        .ok_or(RetrievalWindowApplyError::TokenAccountingOverflow)?;

    Ok(ValidatedRetrievalWindowUsage {
        system_tokens,
        window_tokens,
    })
}

fn resolve_candidate_indexes(
    session: &Session,
    plan: &RetrievalWindowCandidatePlan,
) -> Result<Vec<usize>, RetrievalWindowApplyError> {
    let mut candidate_ids = HashSet::new();
    for (index, message_id) in plan.message_ids_to_archive.iter().enumerate() {
        if message_id.is_empty() {
            return Err(RetrievalWindowApplyError::EmptyCandidateId { index });
        }
        if !candidate_ids.insert(message_id.as_str()) {
            return Err(RetrievalWindowApplyError::DuplicateCandidateId {
                message_id: message_id.clone(),
            });
        }
    }

    let mut indexes_by_id: HashMap<&str, Vec<usize>> = HashMap::new();
    for (index, message) in session.messages.iter().enumerate() {
        if candidate_ids.contains(message.id.as_str()) {
            indexes_by_id
                .entry(message.id.as_str())
                .or_default()
                .push(index);
        }
    }

    let mut indexes = Vec::with_capacity(plan.archive_message_count);
    let mut previous_index = None;
    for message_id in &plan.message_ids_to_archive {
        let matches = indexes_by_id
            .get(message_id.as_str())
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let index = match matches {
            [] => {
                return Err(RetrievalWindowApplyError::MissingCandidateMessage {
                    message_id: message_id.clone(),
                });
            }
            [index] => *index,
            _ => {
                return Err(RetrievalWindowApplyError::DuplicateSessionMessageId {
                    message_id: message_id.clone(),
                });
            }
        };
        if previous_index.is_some_and(|previous| previous >= index) {
            return Err(RetrievalWindowApplyError::CandidateOrderMismatch {
                message_id: message_id.clone(),
            });
        }
        previous_index = Some(index);
        indexes.push(index);
    }
    Ok(indexes)
}

fn usage_percentage(tokens: u32, limit: u32) -> f64 {
    if limit == 0 {
        0.0
    } else {
        (f64::from(tokens) / f64::from(limit)) * 100.0
    }
}

const ACTIVE_STATE_DIGEST_DOMAIN: &[u8] = b"bamboo.retrieval-window.active-state.v2\0";
const TOKEN_ACCOUNTING_DIGEST_DOMAIN: &[u8] = b"bamboo.retrieval-window.token-accounting.v2\0";
const PLAN_EVIDENCE_DIGEST_DOMAIN: &[u8] = b"bamboo.retrieval-window.plan-evidence.v2\0";

fn active_state_sha256(session: &Session) -> String {
    let active_state = session
        .messages
        .iter()
        .filter(|message| !message.compressed)
        .map(|message| {
            serde_json::json!([
                message.id,
                message.role,
                message.content,
                message.reasoning,
                message.reasoning_signature,
                message.content_parts,
                message.image_ocr,
                message.phase,
                message.tool_calls,
                message.tool_call_id,
                message.tool_success,
                bamboo_domain::is_new_user_request(message),
                message.never_compress,
                message.compression_level,
            ])
        })
        .collect::<Vec<_>>();
    let encoded = serde_json::to_vec(&active_state)
        .expect("token-relevant retrieval-window message state must serialize");
    let mut payload = Vec::with_capacity(ACTIVE_STATE_DIGEST_DOMAIN.len() + encoded.len());
    payload.extend_from_slice(ACTIVE_STATE_DIGEST_DOMAIN);
    if let Some(summary) = &session.conversation_summary {
        // Preserve existing digests for ordinary summary-free windows.
        payload.extend_from_slice(&serde_json::to_vec(summary).expect("summary must serialize"));
    }
    payload.extend_from_slice(&encoded);
    sha256_hex(&payload)
}

fn token_accounting_sha256(accounting: &RetrievalWindowTokenAccounting) -> String {
    let encoded = serde_json::to_vec(&(
        accounting.fixed_prompt_tokens,
        accounting.boundary_reclaimable_tokens,
        &accounting.provider_message_tokens,
    ))
    .expect("retrieval-window token accounting must serialize");
    let mut payload = Vec::with_capacity(TOKEN_ACCOUNTING_DIGEST_DOMAIN.len() + encoded.len());
    payload.extend_from_slice(TOKEN_ACCOUNTING_DIGEST_DOMAIN);
    payload.extend_from_slice(&encoded);
    sha256_hex(&payload)
}

fn plan_evidence_sha256(plan: &RetrievalWindowCandidatePlan) -> String {
    let encoded =
        serde_json::to_vec(plan).expect("retrieval-window candidate plan evidence must serialize");
    let mut payload = Vec::with_capacity(PLAN_EVIDENCE_DIGEST_DOMAIN.len() + encoded.len());
    payload.extend_from_slice(PLAN_EVIDENCE_DIGEST_DOMAIN);
    payload.extend_from_slice(&encoded);
    sha256_hex(&payload)
}

fn validate_plan_evidence(
    plan: &RetrievalWindowCandidatePlan,
) -> Result<(), RetrievalWindowApplyError> {
    if plan_evidence_sha256(plan) != plan.evidence_sha256 {
        return Err(RetrievalWindowApplyError::StalePlan {
            invariant: "plan_evidence_sha256",
        });
    }
    Ok(())
}

fn validate_current_token_accounting(
    plan: &RetrievalWindowCandidatePlan,
    current_accounting: &RetrievalWindowTokenAccounting,
) -> Result<(), RetrievalWindowApplyError> {
    if current_accounting.fixed_prompt_tokens != plan.fixed_prompt_tokens
        || token_accounting_sha256(current_accounting) != plan.token_accounting_sha256
    {
        return Err(RetrievalWindowApplyError::StalePlan {
            invariant: "token_accounting_sha256",
        });
    }
    Ok(())
}

fn validate_current_policy(
    plan: &RetrievalWindowCandidatePlan,
    current_policy: RetrievalWindowPolicy,
) -> Result<(), RetrievalWindowApplyError> {
    if current_policy.min_recent_user_turns != plan.min_recent_user_turns
        || current_policy.target_usage_percent != plan.target_usage_percent
    {
        return Err(RetrievalWindowApplyError::StalePlan {
            invariant: "retrieval_window_policy",
        });
    }
    Ok(())
}

fn validate_current_token_budget(
    plan: &RetrievalWindowCandidatePlan,
    current_budget: &TokenBudget,
) -> Result<(), RetrievalWindowApplyError> {
    if current_budget.compression_window_tokens() != plan.context_window_tokens
        || current_budget.max_request_input_tokens() != plan.request_input_limit_tokens
    {
        return Err(RetrievalWindowApplyError::StalePlan {
            invariant: "token_budget",
        });
    }
    Ok(())
}

fn validate_active_plan_structure(
    session: &Session,
    plan: &RetrievalWindowCandidatePlan,
) -> Result<(), RetrievalWindowApplyError> {
    let candidate_ids = plan
        .message_ids_to_archive
        .iter()
        .map(String::as_str)
        .collect::<HashSet<_>>();
    let (_, mut groups, active_message_count) = build_logical_groups(session);
    if plan.adaptive_retention {
        protect_evidence(&mut groups);
    }
    if active_message_count != plan.active_message_count {
        return Err(RetrievalWindowApplyError::StalePlan {
            invariant: "active_message_count",
        });
    }
    if plan.provider_message_token_override_count > active_message_count {
        return Err(RetrievalWindowApplyError::InconsistentPlan {
            field: "provider_message_token_override_count",
        });
    }

    let incomplete_protocol_group_count =
        groups.iter().filter(|group| !group.protocol_safe).count();

    let mut selected_group_indexes = HashSet::new();
    for (group_index, group) in groups.iter().enumerate() {
        let selected_message_count = group
            .messages
            .iter()
            .filter(|indexed| candidate_ids.contains(indexed.message.id.as_str()))
            .count();
        if selected_message_count == 0 {
            continue;
        }
        if selected_message_count != group.messages.len() {
            return Err(RetrievalWindowApplyError::IncompleteLogicalGroup);
        }
        if !group.protocol_safe {
            return Err(RetrievalWindowApplyError::UnsafeToolProtocol);
        }
        if group.protected {
            return Err(RetrievalWindowApplyError::CurrentRequestCandidate);
        }
        selected_group_indexes.insert(group_index);
    }

    if incomplete_protocol_group_count != plan.incomplete_protocol_group_count {
        return Err(RetrievalWindowApplyError::StalePlan {
            invariant: "incomplete_protocol_group_count",
        });
    }

    if selected_group_indexes.len() != plan.archive_group_count {
        return Err(RetrievalWindowApplyError::StalePlan {
            invariant: "archive_group_count",
        });
    }
    let selected_ids_in_session_order = groups
        .iter()
        .enumerate()
        .filter(|(index, _)| selected_group_indexes.contains(index))
        .flat_map(|(_, group)| &group.messages)
        .map(|indexed| &indexed.message.id);
    if selected_ids_in_session_order.ne(&plan.message_ids_to_archive) {
        return Err(RetrievalWindowApplyError::StalePlan {
            invariant: "candidate_group_order",
        });
    }

    let Some(&last_selected_group_index) = selected_group_indexes.iter().max() else {
        return Err(RetrievalWindowApplyError::IncompleteLogicalGroup);
    };
    if groups
        .iter()
        .enumerate()
        .take(last_selected_group_index + 1)
        .any(|(index, group)| !group.protected && !selected_group_indexes.contains(&index))
    {
        return Err(RetrievalWindowApplyError::StalePlan {
            invariant: "oldest_first_selection",
        });
    }

    let archive_user_turn_count = selected_group_indexes
        .iter()
        .filter(|index| groups[**index].user_message_id.is_some())
        .count();
    if archive_user_turn_count != plan.archive_user_turn_count {
        return Err(RetrievalWindowApplyError::StalePlan {
            invariant: "archive_user_turn_count",
        });
    }
    let retained = retained_window(&groups, &selected_group_indexes, plan.min_recent_user_turns);
    if plan.retained_recent_user_turn_count != retained.recent_user_turn_count {
        return Err(RetrievalWindowApplyError::InconsistentPlan {
            field: "retained_recent_user_turn_count",
        });
    }
    if retained.user_turn_count != plan.retained_user_turn_count {
        return Err(RetrievalWindowApplyError::StalePlan {
            invariant: "retained_user_turn_count",
        });
    }

    if retained.oldest_message_id != plan.oldest_retained_message_id.as_deref() {
        return Err(RetrievalWindowApplyError::StalePlan {
            invariant: "oldest_retained_message_id",
        });
    }
    if retained.oldest_user_message_id != plan.oldest_retained_user_message_id.as_deref() {
        return Err(RetrievalWindowApplyError::StalePlan {
            invariant: "oldest_retained_user_message_id",
        });
    }
    if active_state_sha256(session) != plan.active_state_sha256 {
        return Err(RetrievalWindowApplyError::StalePlan {
            invariant: "active_state_sha256",
        });
    }
    Ok(())
}

fn validate_idempotent_replay(
    session: &Session,
    plan: &RetrievalWindowCandidatePlan,
    candidate_indexes: &[usize],
    trigger_type: &CompressionTriggerType,
) -> Result<RetrievalWindowApplyResult, RetrievalWindowApplyError> {
    let Some(event_id) = candidate_indexes
        .first()
        .and_then(|index| session.messages[*index].compressed_by_event_id.as_deref())
    else {
        return Err(RetrievalWindowApplyError::MixedArchiveEvents);
    };
    if candidate_indexes
        .iter()
        .any(|index| session.messages[*index].compressed_by_event_id.as_deref() != Some(event_id))
    {
        return Err(RetrievalWindowApplyError::MixedArchiveEvents);
    }

    let matching_events = session
        .compression_events
        .iter()
        .filter(|event| event.id == event_id)
        .collect::<Vec<_>>();
    let [event] = matching_events.as_slice() else {
        return Err(RetrievalWindowApplyError::MissingOrDuplicateArchiveEvent {
            event_id: event_id.to_string(),
        });
    };
    if event.kind != CompressionEventKind::RetrievalWindow {
        return Err(RetrievalWindowApplyError::ArchiveEventKindConflict {
            event_id: event_id.to_string(),
        });
    }

    let correlated_message_ids = session
        .messages
        .iter()
        .filter(|message| message.compressed_by_event_id.as_deref() == Some(event_id))
        .map(|message| message.id.as_str())
        .collect::<Vec<_>>();
    if correlated_message_ids
        != plan
            .message_ids_to_archive
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
    {
        return Err(replay_evidence_mismatch(event_id, "message_correlation"));
    }

    macro_rules! require_event_evidence {
        ($actual:expr, $expected:expr, $field:literal) => {
            if $actual != $expected {
                return Err(replay_evidence_mismatch(event_id, $field));
            }
        };
    }

    require_event_evidence!(
        event.messages_compressed,
        plan.archive_message_count,
        "messages_compressed"
    );
    require_event_evidence!(
        event.segments_removed,
        plan.archive_group_count,
        "segments_removed"
    );
    require_event_evidence!(event.summary_tokens, 0, "summary_tokens");
    require_event_evidence!(event.actual_summary_tokens, 0, "actual_summary_tokens");
    require_event_evidence!(&event.trigger_type, trigger_type, "trigger_type");
    require_event_evidence!(
        event.compression_ratio.to_bits(),
        0.0f64.to_bits(),
        "compression_ratio"
    );
    require_event_evidence!(event.model_used.as_ref(), None, "model_used");
    require_event_evidence!(event.latency_ms, 0, "latency_ms");
    require_event_evidence!(
        event.source_tokens,
        plan.archive_message_tokens,
        "source_tokens"
    );
    require_event_evidence!(
        event.fixed_prompt_tokens,
        plan.fixed_prompt_tokens,
        "fixed_prompt_tokens"
    );
    require_event_evidence!(event.target_summary_tokens, 0, "target_summary_tokens");
    require_event_evidence!(
        event.summary_target_ratio.to_bits(),
        0.0f64.to_bits(),
        "summary_target_ratio"
    );
    require_event_evidence!(
        event.actual_summary_ratio.to_bits(),
        0.0f64.to_bits(),
        "actual_summary_ratio"
    );
    require_event_evidence!(
        event.summary_budget_clamped,
        false,
        "summary_budget_clamped"
    );
    require_event_evidence!(
        event.summary_budget_clamp_reason.as_ref(),
        None,
        "summary_budget_clamp_reason"
    );
    require_event_evidence!(event.compressed_less, false, "compressed_less");
    require_event_evidence!(event.summarization_map_calls, 0, "summarization_map_calls");
    require_event_evidence!(
        event.summarization_reduce_calls,
        0,
        "summarization_reduce_calls"
    );
    require_event_evidence!(
        event.summarization_fallback_used,
        false,
        "summarization_fallback_used"
    );
    require_event_evidence!(
        event.retrieval_active_tokens_before,
        plan.active_tokens_before,
        "retrieval_active_tokens_before"
    );
    require_event_evidence!(
        event.retrieval_active_message_count_before,
        plan.active_message_count,
        "retrieval_active_message_count_before"
    );
    require_event_evidence!(
        event.retrieval_active_state_sha256.as_deref(),
        Some(plan.active_state_sha256.as_str()),
        "retrieval_active_state_sha256"
    );
    require_event_evidence!(
        event.retrieval_token_accounting_sha256.as_deref(),
        Some(plan.token_accounting_sha256.as_str()),
        "retrieval_token_accounting_sha256"
    );
    require_event_evidence!(
        event.retrieval_active_tokens_after,
        plan.projected_active_tokens_after,
        "retrieval_active_tokens_after"
    );
    require_event_evidence!(
        event.retrieval_target_tokens,
        plan.target_tokens,
        "retrieval_target_tokens"
    );
    require_event_evidence!(
        event.retrieval_target_usage_percent,
        plan.target_usage_percent,
        "retrieval_target_usage_percent"
    );
    require_event_evidence!(
        event.retrieval_archived_group_count,
        plan.archive_group_count,
        "retrieval_archived_group_count"
    );
    require_event_evidence!(
        event.retrieval_archived_user_turn_count,
        plan.archive_user_turn_count,
        "retrieval_archived_user_turn_count"
    );
    require_event_evidence!(
        event.retrieval_archived_message_tokens,
        plan.archive_message_tokens,
        "retrieval_archived_message_tokens"
    );
    require_event_evidence!(
        event.retrieval_boundary_reclaimed_tokens,
        plan.boundary_reclaimable_tokens,
        "retrieval_boundary_reclaimed_tokens"
    );
    require_event_evidence!(
        event.retrieval_system_message_tokens,
        plan.system_message_tokens,
        "retrieval_system_message_tokens"
    );
    require_event_evidence!(
        event.retrieval_context_window_tokens,
        plan.context_window_tokens,
        "retrieval_context_window_tokens"
    );
    require_event_evidence!(
        event.retrieval_request_input_limit_tokens,
        plan.request_input_limit_tokens,
        "retrieval_request_input_limit_tokens"
    );
    require_event_evidence!(
        event.retrieval_min_recent_user_turns,
        plan.min_recent_user_turns,
        "retrieval_min_recent_user_turns"
    );
    require_event_evidence!(
        event.retrieval_retained_recent_user_turn_count,
        plan.retained_recent_user_turn_count,
        "retrieval_retained_recent_user_turn_count"
    );
    require_event_evidence!(
        event.retrieval_retained_user_turn_count,
        plan.retained_user_turn_count,
        "retrieval_retained_user_turn_count"
    );
    require_event_evidence!(
        event.retrieval_oldest_retained_message_id.as_ref(),
        plan.oldest_retained_message_id.as_ref(),
        "retrieval_oldest_retained_message_id"
    );
    require_event_evidence!(
        event.retrieval_oldest_retained_user_message_id.as_ref(),
        plan.oldest_retained_user_message_id.as_ref(),
        "retrieval_oldest_retained_user_message_id"
    );
    require_event_evidence!(
        event.retrieval_provider_message_token_override_count,
        plan.provider_message_token_override_count,
        "retrieval_provider_message_token_override_count"
    );
    require_event_evidence!(
        event.retrieval_protected_active_tokens,
        plan.protected_active_tokens,
        "retrieval_protected_active_tokens"
    );
    require_event_evidence!(
        event.retrieval_incomplete_protocol_group_count,
        plan.incomplete_protocol_group_count,
        "retrieval_incomplete_protocol_group_count"
    );
    require_event_evidence!(
        event.usage_before_percent.to_bits(),
        usage_percentage(plan.active_tokens_before, plan.context_window_tokens).to_bits(),
        "usage_before_percent"
    );
    require_event_evidence!(
        event.usage_after_percent.to_bits(),
        usage_percentage(
            plan.projected_active_tokens_after,
            plan.context_window_tokens
        )
        .to_bits(),
        "usage_after_percent"
    );

    Ok(RetrievalWindowApplyResult {
        event_id: event_id.to_string(),
        newly_archived_message_count: 0,
        idempotent_replay: true,
    })
}

fn replay_evidence_mismatch(event_id: &str, field: &'static str) -> RetrievalWindowApplyError {
    RetrievalWindowApplyError::ArchiveEventEvidenceMismatch {
        event_id: event_id.to_string(),
        field,
    }
}

fn validate_inputs(
    budget: &TokenBudget,
    policy: RetrievalWindowPolicy,
) -> Result<(), RetrievalWindowPlanError> {
    if !(1..=100).contains(&policy.target_usage_percent) {
        return Err(RetrievalWindowPlanError::InvalidTargetUsagePercent {
            target_usage_percent: policy.target_usage_percent,
        });
    }
    let max_request_input_tokens = budget.max_request_input_tokens();
    if budget.max_context_tokens == 0 || max_request_input_tokens == 0 {
        return Err(RetrievalWindowPlanError::InvalidTokenBudget {
            context_window_tokens: budget.max_context_tokens,
            max_request_input_tokens,
        });
    }
    Ok(())
}

/// Resolve the planner's configured target against the provider's actual
/// request-input limit.
///
/// Runtime trigger routing uses the same value so integer rounding and the
/// request-input cap cannot make the first archive attempt target an already
/// satisfied token count.
pub fn effective_retrieval_window_target_tokens(
    budget: &TokenBudget,
    target_usage_percent: u8,
) -> u32 {
    effective_target_tokens(
        budget.compression_window_tokens(),
        budget.max_request_input_tokens(),
        target_usage_percent,
    )
}

fn effective_target_tokens(
    context_window_tokens: u32,
    request_input_limit_tokens: u32,
    target_usage_percent: u8,
) -> u32 {
    let percentage_target =
        ((u64::from(context_window_tokens) * u64::from(target_usage_percent)) / 100).max(1) as u32;
    percentage_target.min(request_input_limit_tokens)
}

fn checked_sum(values: impl IntoIterator<Item = u32>) -> Result<u32, RetrievalWindowPlanError> {
    values.into_iter().try_fold(0u32, |total, value| {
        total
            .checked_add(value)
            .ok_or(RetrievalWindowPlanError::TokenAccountingOverflow)
    })
}

fn count_indexed_messages(
    messages: &[IndexedMessage<'_>],
    accounting: &RetrievalWindowTokenAccounting,
    counter: &impl TokenCounter,
) -> Result<u32, RetrievalWindowPlanError> {
    messages.iter().try_fold(0u32, |total, indexed| {
        total
            .checked_add(count_provider_visible_message_tokens(
                indexed.message,
                accounting,
                counter,
            )?)
            .ok_or(RetrievalWindowPlanError::TokenAccountingOverflow)
    })
}

fn count_provider_visible_message_tokens(
    message: &Message,
    accounting: &RetrievalWindowTokenAccounting,
    counter: &impl TokenCounter,
) -> Result<u32, RetrievalWindowPlanError> {
    if let Some(provider_tokens) = accounting.provider_message_tokens.get(&message.id) {
        return Ok(*provider_tokens);
    }

    let mut tokens = counter.count_message(message);

    // Reasoning replay is provider- and request-dependent. This pure planner
    // cannot safely assume stored assistant reasoning will be omitted, so
    // account for it as potentially provider-visible.
    if matches!(message.role, Role::Assistant) {
        if let Some(reasoning) = message
            .reasoning
            .as_deref()
            .filter(|reasoning| !reasoning.is_empty())
        {
            tokens = tokens
                .checked_add(counter.count_text(reasoning))
                .ok_or(RetrievalWindowPlanError::TokenAccountingOverflow)?;
        }
    }

    // Provider lowering differs by role: some adapters replace `content` with
    // these parts, while tool-result adapters can expose both. Text can be
    // counted conservatively here. Image cost depends on provider preparation
    // and attachment resolution, so it must come from a whole-message estimate
    // override rather than the persisted URL text.
    if let Some(parts) = message.content_parts.as_deref() {
        for part in parts {
            let part_tokens = match part {
                MessagePart::Text { text } => counter.count_text(text),
                MessagePart::ImageUrl { .. } => {
                    return Err(
                        RetrievalWindowPlanError::MissingProviderMessageTokenEstimate {
                            message_id: message.id.clone(),
                        },
                    );
                }
            };
            tokens = tokens
                .checked_add(part_tokens)
                .ok_or(RetrievalWindowPlanError::TokenAccountingOverflow)?;
        }
    }

    Ok(tokens)
}

fn build_logical_groups(
    session: &Session,
) -> (Vec<IndexedMessage<'_>>, Vec<LogicalGroup<'_>>, usize) {
    group_rows(
        session
            .messages
            .iter()
            .enumerate()
            .filter(|(_, row)| !row.compressed),
    )
}

fn group_rows<'a>(
    rows: impl DoubleEndedIterator<Item = (usize, &'a Message)> + Clone,
) -> (Vec<IndexedMessage<'a>>, Vec<LogicalGroup<'a>>, usize) {
    // A runtime continuation is also a User row. Keep the originating
    // request and the latest continuation, without pinning their exchanges.
    let latest_user = rows
        .clone()
        .rfind(|(_, message)| message.role == Role::User)
        .map(|(index, _)| index);
    let current_request = rows
        .clone()
        .rfind(|(_, message)| bamboo_domain::is_new_user_request(message))
        .map(|(index, _)| index)
        .or(latest_user);
    let mut system_messages = Vec::new();
    let mut groups = Vec::new();
    let mut active_message_count = 0usize;

    for (session_index, message) in rows {
        active_message_count += 1;
        let indexed = IndexedMessage {
            session_index,
            message,
        };

        match message.role {
            Role::System => system_messages.push(indexed),
            Role::User => {
                let mut group = LogicalGroup::user_turn(indexed);
                group.required =
                    current_request == Some(session_index) || latest_user == Some(session_index);
                groups.push(group);
            }
            // Older turns leave whole. In the live turn an assistant message
            // starts an atomic batch with all of its parallel tool results.
            Role::Assistant if current_request.is_some_and(|i| session_index > i) => {
                groups.push(LogicalGroup::unanchored(indexed));
            }
            Role::Assistant | Role::Tool => match groups.last_mut() {
                Some(group) => group.messages.push(indexed),
                None => groups.push(LogicalGroup::unanchored(indexed)),
            },
        }
    }

    // Planning and transactional application must agree on the same units.
    mark_protocol_safety(&mut groups);
    for group in &mut groups {
        group.required |= !group.protocol_safe;
        group.protected = group.required;
    }
    (system_messages, groups, active_message_count)
}

fn mark_protocol_safety(groups: &mut [LogicalGroup<'_>]) {
    #[derive(Default)]
    struct ToolOccurrences {
        calls: Vec<(usize, usize)>,
        results: Vec<(usize, usize)>,
    }

    let mut occurrences: HashMap<&str, ToolOccurrences> = HashMap::new();
    for (group_index, group) in groups.iter_mut().enumerate() {
        let mut pending_call_ids = HashSet::new();

        for indexed in &group.messages {
            let message = indexed.message;
            match message.role {
                Role::Assistant => {
                    if message.tool_call_id.is_some() || !pending_call_ids.is_empty() {
                        group.protocol_safe = false;
                    }
                    pending_call_ids.clear();
                    for call in message.tool_calls.iter().flatten() {
                        if !pending_call_ids.insert(call.id.as_str()) || call.id.is_empty() {
                            group.protocol_safe = false;
                        }
                        occurrences
                            .entry(&call.id)
                            .or_default()
                            .calls
                            .push((group_index, indexed.session_index));
                    }
                }
                Role::Tool => {
                    if message
                        .tool_calls
                        .as_ref()
                        .is_some_and(|calls| !calls.is_empty())
                    {
                        group.protocol_safe = false;
                    }
                    match message.tool_call_id.as_deref() {
                        Some(call_id) if !call_id.is_empty() => {
                            occurrences
                                .entry(call_id)
                                .or_default()
                                .results
                                .push((group_index, indexed.session_index));
                            if !pending_call_ids.remove(call_id) {
                                group.protocol_safe = false;
                            }
                        }
                        _ => group.protocol_safe = false,
                    }
                }
                Role::User => {
                    if !pending_call_ids.is_empty()
                        || message.tool_call_id.is_some()
                        || message
                            .tool_calls
                            .as_ref()
                            .is_some_and(|calls| !calls.is_empty())
                    {
                        group.protocol_safe = false;
                        pending_call_ids.clear();
                    }
                }
                Role::System => unreachable!("system messages are not placed in logical groups"),
            }
        }

        if !pending_call_ids.is_empty() {
            group.protocol_safe = false;
        }
    }

    for ToolOccurrences { calls, results } in occurrences.values() {
        let valid = calls.len() == 1
            && results.len() == 1
            && calls[0].0 == results[0].0
            && calls[0].1 < results[0].1;
        if valid {
            continue;
        }
        for (group_index, _) in calls.iter().chain(results.iter()) {
            groups[*group_index].protocol_safe = false;
        }
    }
}

// Apply the same structural rules during selection and stale-plan checks.
// No prompt parsing or scoring labels. User-dominated plain turns are a
// proxy for constraints. These preferences yield at the automatic trigger.
fn protect_evidence(groups: &mut [LogicalGroup<'_>]) {
    if let Some(first) = groups.iter_mut().find(|g| g.user_message_id.is_some()) {
        first.protected = true;
    }
    let mut seen_result = false;
    for group in groups.iter_mut().rev() {
        let mut user_bytes = 0;
        let mut assistant_bytes = 0;
        let mut has_result = false;
        for indexed in &group.messages {
            let message = indexed.message;
            group.protected |= message.never_compress;
            match message.role {
                Role::Tool => {
                    has_result = true;
                    group.protected |= !seen_result || message.tool_success == Some(false);
                    seen_result = true;
                }
                Role::User => user_bytes += message.content.len(),
                Role::Assistant => assistant_bytes += message.content.len(),
                Role::System => {}
            }
        }
        group.protected |= !has_result && user_bytes > assistant_bytes;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::{
        provider_transcript_boundary_sha256, ConversationSummary, FunctionCall, ModelContextState,
        ProviderFamily, ProviderProtocol, ProviderTranscriptAuthor, ProviderTranscriptItem,
        ProviderTranscriptOrigin, ProviderTranscriptResetReason, ToolCall,
    };

    #[derive(Debug)]
    struct CharacterTokenCounter;

    impl TokenCounter for CharacterTokenCounter {
        fn count_message(&self, message: &Message) -> u32 {
            message.content.chars().count() as u32
        }

        fn count_text(&self, text: &str) -> u32 {
            text.chars().count() as u32
        }
    }

    fn budget(context_window: u32) -> TokenBudget {
        let mut budget = TokenBudget::for_model(context_window);
        budget.max_output_tokens = 0;
        budget.safety_margin = 0;
        budget
    }

    fn policy(min_recent_user_turns: usize, target_usage_percent: u8) -> RetrievalWindowPolicy {
        RetrievalWindowPolicy {
            min_recent_user_turns,
            target_usage_percent,
        }
    }

    fn identified(mut message: Message, id: &str, tokens: usize) -> Message {
        message.id = id.to_string();
        message.content = "x".repeat(tokens);
        message
    }

    fn system(id: &str, tokens: usize) -> Message {
        identified(Message::system(""), id, tokens)
    }

    fn user(id: &str, tokens: usize) -> Message {
        identified(Message::user(""), id, tokens)
    }

    fn assistant(id: &str, tokens: usize) -> Message {
        identified(Message::assistant("", None), id, tokens)
    }

    fn tool_call(message_id: &str, call_id: &str, tokens: usize, name: &str) -> Message {
        let mut message = assistant(message_id, tokens);
        message.tool_calls = Some(vec![ToolCall {
            id: call_id.to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: name.to_string(),
                arguments: "{}".to_string(),
            },
        }]);
        message
    }

    fn tool_result(message_id: &str, call_id: &str, tokens: usize) -> Message {
        identified(Message::tool_result(call_id, ""), message_id, tokens)
    }

    fn add_turn(session: &mut Session, prefix: &str, tokens_per_message: usize) {
        session.add_message(user(&format!("{prefix}-u"), tokens_per_message));
        session.add_message(assistant(&format!("{prefix}-a"), tokens_per_message));
    }

    #[test]
    fn adaptive_protections_are_revalidated_for_whole_turns() {
        let mut session = Session::new("adaptive", "test-model");
        session.messages = vec![
            user("first", 2),
            assistant("intro", 5),
            user("rule", 6),
            assistant("ack", 1),
            user("check", 2),
            tool_call("attempt", "a", 2, "Read"),
            tool_result("failed", "a", 4),
            user("noise", 2),
            assistant("long", 38),
            user("verify", 2),
            tool_call("retry", "b", 2, "Read"),
            tool_result("latest", "b", 5),
            user("final", 5),
        ];
        session.messages[6].tool_success = Some(false);
        let accounting = RetrievalWindowTokenAccounting::default();
        let plan = build_retrieval_window_candidate_plan_with_counter(
            &session,
            &budget(100),
            policy(1, 30),
            &accounting,
            ArchiveGoal::Adaptive,
            &CharacterTokenCounter,
        )
        .unwrap();
        assert!(plan.adaptive_retention);
        assert_eq!(plan.message_ids_to_archive, ["noise", "long"]);
        assert_eq!(plan.projected_active_tokens_after, 36);
        assert_eq!(plan.target_tokens, 36);
        let one = std::num::NonZeroU16::MIN;
        assert!(plan.should_defer_archive(76, one));
        assert!(!plan.should_defer_archive(76, std::num::NonZeroU16::new(2).unwrap()));
        assert!(!plan.should_defer_archive(90, one));

        let apply = |s: &mut Session, p: &RetrievalWindowCandidatePlan| {
            apply_retrieval_window_plan(s, p, policy(1, 30), &budget(100), &accounting)
        };
        let mut tampered = plan.clone();
        tampered.adaptive_retention = false;
        assert!(apply(&mut session, &tampered).is_err());
        session.messages[6].tool_success = Some(true);
        assert!(apply(&mut session, &plan).is_err());
        session.messages[6].tool_success = Some(false);
        assert!(!apply(&mut session, &plan).unwrap().idempotent_replay);
        assert!(apply(&mut session, &plan).unwrap().idempotent_replay);
        assert_eq!(session.messages.iter().filter(|m| m.compressed).count(), 2);
    }

    #[test]
    fn adaptive_pressure_releases_old_preferences_before_the_window_stalls() {
        // Synthetic notifications and sticky discovery pairs. Every tool call
        // has its own result. Keep costs explicit so the input mirrors #5205.
        let mut session = Session::new("notifications", "test-model");
        session.messages.push(system("system", 69));
        for i in 0..289 {
            if i < 136 {
                let id = format!("call-{i}");
                let mut call = tool_call(&format!("request-{i}"), &id, 60, "Discover");
                let mut result = tool_result(&format!("result-{i}"), &id, 110);
                call.never_compress = true;
                result.never_compress = true;
                session
                    .messages
                    .extend([user(&format!("notice-{i}"), 3000), call, result]);
            } else {
                session.messages.push(user(&format!("notice-{i}"), 3170));
            }
        }
        session.messages.extend([
            tool_call("recent-call", "new", 50, "Read"),
            tool_result("recent-result", "new", 250),
            assistant("finished", 774),
        ]);
        let mut budget = budget(1_048_576);
        budget.compression_trigger_percent = 80;
        budget.compression_target_percent = 55;
        budget.safety_margin = 10_485;
        let accounting = RetrievalWindowTokenAccounting {
            fixed_prompt_tokens: 21_529,
            ..Default::default()
        };
        let policy = policy(3, 55);
        for goal in [ArchiveGoal::Automatic, ArchiveGoal::Adaptive] {
            let plan = build_retrieval_window_candidate_plan_with_counter(
                &session,
                &budget,
                policy,
                &accounting,
                goal,
                &CharacterTokenCounter,
            )
            .unwrap();
            assert_eq!(plan.incomplete_protocol_group_count, 0);
            assert_eq!(plan.active_tokens_before, 938_802);
            assert_eq!(plan.target_tokens, 576_716);
            assert!(plan.projected_active_tokens_after <= plan.target_tokens);
            assert_eq!(plan.archive_user_turn_count, 115);
            let mut applied = session.clone();
            apply_retrieval_window_plan(&mut applied, &plan, policy, &budget, &accounting).unwrap();
            assert!(applied.messages[1..4].iter().all(|row| row.compressed));
            assert!(applied
                .messages
                .iter()
                .rev()
                .take(4)
                .all(|row| !row.compressed));
            assert!(
                apply_retrieval_window_plan(&mut applied, &plan, policy, &budget, &accounting)
                    .unwrap()
                    .idempotent_replay
            );
        }
    }

    #[test]
    fn adaptive_notification_stream_advances_across_successive_archives() {
        let mut session = Session::new("stream", "test-model");
        let budget = budget(1000);
        let policy = policy(3, 55);
        let accounting = RetrievalWindowTokenAccounting::default();
        let mut next = 0;
        let mut oldest = None;
        for _ in 0..5 {
            while session
                .messages
                .iter()
                .filter(|row| !row.compressed)
                .count()
                < 90
            {
                session.messages.push(user(&format!("notice-{next}"), 10));
                next += 1;
            }
            let plan = build_retrieval_window_candidate_plan_with_counter(
                &session,
                &budget,
                policy,
                &accounting,
                ArchiveGoal::Adaptive,
                &CharacterTokenCounter,
            )
            .unwrap();
            assert!(!plan.should_defer_archive(900, std::num::NonZeroU16::MIN));
            assert_eq!(plan.retained_user_turn_count, 55);
            assert_ne!(oldest, plan.oldest_retained_user_message_id);
            apply_retrieval_window_plan(&mut session, &plan, policy, &budget, &accounting).unwrap();
            oldest = plan.oldest_retained_user_message_id;
        }
        assert_eq!(session.messages.len(), 230);
        assert!(session
            .messages
            .iter()
            .all(|row| row.content == "xxxxxxxxxx"));
    }

    #[test]
    fn adaptive_retention_yields_at_the_effective_trigger_including_fixed_costs() {
        // A tighter working reserve moves the trigger from 80 to 70.
        let mut budget = budget(100);
        budget.working_reserve_tokens = 30;
        assert_eq!(budget.compression_thresholds().trigger_tokens, 70);
        let mut session = Session::new("trigger", "test-model");
        session.messages = vec![
            user("first", 54),
            user("noise", 1),
            assistant("reply", 24),
            user("live", 10),
        ];
        for (fixed_prompt_tokens, retained, target) in [(5, true, 69), (6, false, 40)] {
            let accounting = RetrievalWindowTokenAccounting {
                fixed_prompt_tokens,
                ..Default::default()
            };
            let plan = build_retrieval_window_candidate_plan_with_counter(
                &session,
                &budget,
                policy(3, 40),
                &accounting,
                ArchiveGoal::Adaptive,
                &CharacterTokenCounter,
            )
            .unwrap();
            assert_eq!(plan.adaptive_retention, retained);
            assert_eq!(plan.target_tokens, target);
            assert_eq!(
                plan.message_ids_to_archive.contains(&"first".to_string()),
                !retained
            );
        }
    }

    #[test]
    fn adaptive_pressure_still_preserves_the_live_tool_response_and_unsafe_groups() {
        let mut session = Session::new("live", "test-model");
        session.messages = vec![
            user("first", 12),
            user("incomplete", 2),
            tool_call("pending", "a", 5, "Read"),
            user("live", 10),
            tool_call("check", "b", 5, "Read"),
            tool_result("latest", "b", 60),
        ];
        let accounting = RetrievalWindowTokenAccounting::default();
        let plan = build_retrieval_window_candidate_plan_with_counter(
            &session,
            &budget(100),
            policy(3, 55),
            &accounting,
            ArchiveGoal::Adaptive,
            &CharacterTokenCounter,
        )
        .unwrap();
        assert!(!plan.adaptive_retention);
        assert_eq!(plan.incomplete_protocol_group_count, 1);
        assert_eq!(plan.message_ids_to_archive, ["first"]);
        assert_eq!(plan.projected_active_tokens_after, 82);
        apply_retrieval_window_plan(
            &mut session,
            &plan,
            policy(3, 55),
            &budget(100),
            &accounting,
        )
        .unwrap();
    }

    #[test]
    fn adaptive_preferences_yield_to_input_ceiling() {
        let mut session = Session::new("pressure", "test-model");
        session.messages = vec![user("first", 60), user("pin", 10), user("recent", 10)];
        session.messages[1].never_compress = true;
        let accounting = RetrievalWindowTokenAccounting {
            fixed_prompt_tokens: 5,
            ..Default::default()
        };
        let plan = build_retrieval_window_candidate_plan_with_counter(
            &session,
            &budget(80),
            policy(1, 50),
            &accounting,
            ArchiveGoal::Adaptive,
            &CharacterTokenCounter,
        )
        .unwrap();
        assert!(!plan.adaptive_retention);
        assert_eq!(plan.message_ids_to_archive, ["first"]);
        assert!(!plan.should_defer_archive(85, std::num::NonZeroU16::MIN));
        apply_retrieval_window_plan(&mut session, &plan, policy(1, 50), &budget(80), &accounting)
            .unwrap();
        assert!(!session.messages[1].compressed);
    }

    #[test]
    fn adaptive_retrieval_requires_a_boundary_to_reclaim_native_replay() {
        let mut session = Session::new("native-pressure", "test-model");
        session.messages = vec![user("first", 20), user("recent", 20)];
        let accounting = RetrievalWindowTokenAccounting {
            boundary_reclaimable_tokens: 80,
            ..Default::default()
        };
        let plan = build_retrieval_window_candidate_plan_with_counter(
            &session,
            &budget(100),
            policy(1, 30),
            &accounting,
            ArchiveGoal::Adaptive,
            &CharacterTokenCounter,
        )
        .unwrap();
        assert_eq!(plan.active_tokens_before, 120);
        assert_eq!(plan.projected_active_tokens_after, 20);
        assert_eq!(plan.message_ids_to_archive, ["first"]);
        apply_retrieval_window_plan(
            &mut session,
            &plan,
            policy(1, 30),
            &budget(100),
            &accounting,
        )
        .unwrap();
    }

    fn basic_session_and_plan() -> (Session, RetrievalWindowCandidatePlan) {
        let mut session = Session::new("retrieval-window-apply", "test-model");
        session.add_message(system("system", 5));
        for turn in 1..=4 {
            add_turn(&mut session, &format!("t{turn}"), 10);
        }
        let plan = plan_with_counter(&session, 50, 2, 5).expect("plan should build");
        (session, plan)
    }

    fn safe_tool_session_and_plan() -> (Session, RetrievalWindowCandidatePlan) {
        let mut session = Session::new("retrieval-window-apply-tool", "test-model");
        session.add_message(system("system", 5));
        session.add_message(user("old-u", 5));
        session.add_message(tool_call("old-call-1", "call-1", 5, "Read"));
        session.add_message(tool_result("old-result-1", "call-1", 5));
        session.add_message(tool_call("old-call-2", "call-2", 5, "Grep"));
        session.add_message(tool_result("old-result-2", "call-2", 5));
        session.add_message(assistant("old-final", 5));
        add_turn(&mut session, "recent", 10);
        let plan = plan_with_counter(&session, 50, 1, 0).expect("tool plan should build");
        (session, plan)
    }

    fn accounting_for_plan(plan: &RetrievalWindowCandidatePlan) -> RetrievalWindowTokenAccounting {
        RetrievalWindowTokenAccounting {
            fixed_prompt_tokens: plan.fixed_prompt_tokens,
            boundary_reclaimable_tokens: plan.boundary_reclaimable_tokens,
            ..RetrievalWindowTokenAccounting::default()
        }
    }

    fn policy_for_plan(plan: &RetrievalWindowCandidatePlan) -> RetrievalWindowPolicy {
        RetrievalWindowPolicy {
            min_recent_user_turns: plan.min_recent_user_turns,
            target_usage_percent: plan.target_usage_percent,
        }
    }

    fn apply_test_plan(
        session: &mut Session,
        plan: &RetrievalWindowCandidatePlan,
    ) -> Result<RetrievalWindowApplyResult, RetrievalWindowApplyError> {
        apply_retrieval_window_plan(
            session,
            plan,
            policy_for_plan(plan),
            &budget(100),
            &accounting_for_plan(plan),
        )
    }

    #[test]
    fn retrieval_receipt_and_usage_keep_their_respective_windows() {
        let (mut session, plan) = basic_session_and_plan();
        let current_budget = TokenBudget {
            max_input_tokens: Some(100),
            ..budget(1_000_000)
        };
        apply_retrieval_window_plan(
            &mut session,
            &plan,
            policy_for_plan(&plan),
            &current_budget,
            &accounting_for_plan(&plan),
        )
        .unwrap();

        let event = &session.compression_events[0];
        assert_eq!(event.retrieval_context_window_tokens, 100);
        let usage = session.token_usage.unwrap();
        assert_eq!(usage.max_context_tokens, 1_000_000);
        assert_eq!(usage.budget_limit, 100);
    }

    fn assert_apply_error_without_mutation(
        session: &mut Session,
        plan: &RetrievalWindowCandidatePlan,
        expected: RetrievalWindowApplyError,
    ) {
        let before = serde_json::to_vec(session).expect("session should serialize");
        assert_eq!(apply_test_plan(session, plan), Err(expected));
        assert_eq!(
            serde_json::to_vec(session).expect("session should serialize"),
            before,
            "failed application must not mutate durable session state"
        );
    }

    fn plan_with_counter(
        session: &Session,
        target_usage_percent: u8,
        min_recent_user_turns: usize,
        fixed_prompt_tokens: u32,
    ) -> Result<RetrievalWindowCandidatePlan, RetrievalWindowPlanError> {
        plan_with_counter_and_accounting(
            session,
            target_usage_percent,
            min_recent_user_turns,
            &RetrievalWindowTokenAccounting {
                fixed_prompt_tokens,
                ..RetrievalWindowTokenAccounting::default()
            },
        )
    }

    fn plan_with_counter_and_accounting(
        session: &Session,
        target_usage_percent: u8,
        min_recent_user_turns: usize,
        accounting: &RetrievalWindowTokenAccounting,
    ) -> Result<RetrievalWindowCandidatePlan, RetrievalWindowPlanError> {
        build_retrieval_window_candidate_plan_with_counter(
            session,
            &budget(100),
            policy(min_recent_user_turns, target_usage_percent),
            accounting,
            ArchiveGoal::Target,
            &CharacterTokenCounter,
        )
    }

    #[test]
    fn retrieval_window_recovers_reported_pressure_inside_one_turn() {
        let mut session = Session::new("retrieval-pressure", "test-model");
        session.add_message(system("system", 20));
        session.add_message(user("request", 100));
        session.add_message(tool_call("call", "load", 50, "load_skill"));
        let mut result = tool_result("result", "load", 5);
        result.never_compress = true;
        session.add_message(result);
        session.add_message(tool_call("tail", "read", 50, "Read"));
        session.add_message(tool_result("evidence", "read", 400));
        let accounting = RetrievalWindowTokenAccounting {
            fixed_prompt_tokens: 9_868,
            provider_message_tokens: BTreeMap::from([("result".into(), 3_245_000)]),
            ..Default::default()
        };
        let budget = budget(1_038_091);
        let policy = policy(3, 25);
        let plan = build_retrieval_window_candidate_plan_with_counter(
            &session,
            &budget,
            policy,
            &accounting,
            ArchiveGoal::Target,
            &CharacterTokenCounter,
        )
        .expect("the current request fits after archiving the completed exchange");
        assert_eq!(plan.active_tokens_before, 3_255_488);
        assert_eq!(plan.message_ids_to_archive, ["call", "result"]);
        assert_eq!(plan.projected_active_tokens_after, 10_438);
        assert_eq!(plan.archive_user_turn_count, 0);
        assert_eq!(plan.protected_active_tokens, 120);
        let overflow = build_retrieval_window_candidate_plan_with_counter(
            &session,
            &budget,
            policy,
            &accounting,
            ArchiveGoal::Maximum,
            &CharacterTokenCounter,
        )
        .expect("even a provider overflow can reclaim every completed exchange");
        assert_eq!(overflow.request_input_limit_tokens, 1_038_091);
        assert_eq!(
            overflow.message_ids_to_archive,
            ["call", "result", "tail", "evidence"]
        );
        assert_eq!(overflow.projected_active_tokens_after, 9_988);
        let original = session.messages[3].content.clone();
        for replay in [false, true] {
            let applied =
                apply_retrieval_window_plan(&mut session, &plan, policy, &budget, &accounting)
                    .unwrap();
            assert_eq!(applied.idempotent_replay, replay);
            assert_eq!(session.messages[3].content, original);
            assert!(session.messages[3].never_compress);
            assert!(session.messages[3].compressed);
            assert!(!session.messages[1].compressed);
            assert!(!session.messages[5].compressed);
        }
    }

    #[test]
    fn automatic_window_never_assumes_a_free_epoch_reset_for_the_last_tool_batch() {
        let mut session = Session::new("replay-pressure", "test-model");
        session.add_message(user("request", 60));
        session.add_message(tool_call("slice", "a", 5, "session_history_current"));
        session.add_message(tool_result("result", "a", 5));
        let mut accounting = RetrievalWindowTokenAccounting {
            boundary_reclaimable_tokens: 5,
            ..Default::default()
        };
        let budget = budget(100);
        let policy = policy(0, 25);
        let plan = |session: &Session, accounting: &RetrievalWindowTokenAccounting| {
            build_retrieval_window_candidate_plan_with_counter(
                session,
                &budget,
                policy,
                accounting,
                ArchiveGoal::Automatic,
                &CharacterTokenCounter,
            )
        };
        assert!(matches!(
            plan(&session, &accounting),
            Err(RetrievalWindowPlanError::TargetAlreadySatisfied {
                active_tokens: 75,
                ..
            })
        ));
        accounting.boundary_reclaimable_tokens = 40;
        let overflow = plan(&session, &accounting).unwrap();
        assert_eq!(overflow.target_tokens, 60);
        assert_eq!(overflow.projected_active_tokens_after, 60);
        apply_retrieval_window_plan(&mut session, &overflow, policy, &budget, &accounting).unwrap();
    }

    #[test]
    fn runtime_continuations_do_not_replace_the_actual_request() {
        for metadata in [
            serde_json::json!({"hidden_from_ui": true, "runtime_kind": "invalid_tool_calls"}),
            serde_json::json!({"runtime_kind": "stop_hook_continuation"}),
        ] {
            let mut session = Session::new("continued", "test-model");
            session.add_message(user("request", 10));
            session.add_message(tool_call("done", "a", 5, "Read"));
            session.add_message(tool_result("evidence", "a", 100));
            let mut continuation = user("resume", 10);
            continuation.metadata = Some(metadata);
            session.add_message(continuation);
            let plan = plan_with_counter(&session, 50, 0, 0).unwrap();
            assert_eq!(plan.message_ids_to_archive, ["done", "evidence"]);
            apply_test_plan(&mut session, &plan).unwrap();
            assert!(!session.messages[0].compressed);
            assert!(!session.messages[3].compressed);
        }
    }

    #[test]
    fn unfinished_current_batch_does_not_pin_a_completed_predecessor() {
        let mut session = Session::new("pending-suffix", "test-model");
        session.add_message(user("request", 10));
        session.add_message(tool_call("done", "a", 5, "Read"));
        session.add_message(tool_result("evidence", "a", 100));
        session.add_message(tool_call("pending", "b", 5, "Read"));
        let plan = plan_with_counter(&session, 50, 0, 0).unwrap();
        assert_eq!(plan.incomplete_protocol_group_count, 1);
        assert_eq!(plan.message_ids_to_archive, ["done", "evidence"]);
        assert_eq!(plan.protected_active_tokens, 15);
        apply_test_plan(&mut session, &plan).unwrap();
        assert!(!session.messages.last().unwrap().compressed);
        session.add_message(tool_result("more", "b", 100));
        let next = plan_with_counter(&session, 50, 0, 0).unwrap();
        assert_eq!(next.incomplete_protocol_group_count, 0);
        assert_eq!(next.message_ids_to_archive, ["pending", "more"]);
        apply_test_plan(&mut session, &next).unwrap();
        assert!(!session.messages[0].compressed);
        assert_eq!(session.compression_events.len(), 2);
    }

    #[test]
    fn selects_oldest_complete_turns_deterministically_without_mutation() {
        let mut session = Session::new("retrieval-window-basic", "test-model");
        session.add_message(system("system", 5));
        for turn in 1..=4 {
            add_turn(&mut session, &format!("t{turn}"), 10);
        }
        let before = serde_json::to_value(&session).expect("session should serialize");

        let first = plan_with_counter(&session, 50, 2, 5).expect("plan should build");
        let second = plan_with_counter(&session, 50, 2, 5).expect("plan should repeat");

        assert_eq!(first, second);
        assert_eq!(
            first.message_ids_to_archive,
            vec!["t1-u", "t1-a", "t2-u", "t2-a"]
        );
        assert_eq!(first.archive_message_count, 4);
        assert_eq!(first.archive_group_count, 2);
        assert_eq!(first.archive_user_turn_count, 2);
        assert_eq!(first.archive_message_tokens, 40);
        assert_eq!(first.active_message_count, 9);
        assert_eq!(first.active_state_sha256.len(), 64);
        assert_eq!(first.token_accounting_sha256.len(), 64);
        assert_eq!(first.active_tokens_before, 90);
        assert_eq!(first.projected_active_tokens_after, 50);
        assert_eq!(first.context_window_tokens, 100);
        assert_eq!(first.request_input_limit_tokens, 100);
        assert_eq!(first.min_recent_user_turns, 2);
        assert_eq!(first.fixed_prompt_tokens, 5);
        assert_eq!(first.system_message_tokens, 5);
        assert_eq!(first.protected_active_tokens, 15);
        assert_eq!(first.retained_recent_user_turn_count, 2);
        assert_eq!(first.retained_user_turn_count, 2);
        assert_eq!(first.oldest_retained_message_id.as_deref(), Some("t3-u"));
        assert_eq!(
            first.oldest_retained_user_message_id.as_deref(),
            Some("t3-u")
        );
        assert_eq!(
            serde_json::to_value(&session).expect("session should serialize"),
            before,
            "planning must not mutate the authoritative session"
        );
    }

    #[test]
    fn keeps_multiple_tool_rounds_atomic_with_their_user_turn() {
        let mut session = Session::new("retrieval-window-tools", "test-model");
        session.add_message(system("system", 5));
        session.add_message(user("old-u", 5));
        session.add_message(tool_call("old-call-1", "call-1", 5, "Read"));
        session.add_message(tool_result("old-result-1", "call-1", 5));
        session.add_message(tool_call("old-call-2", "call-2", 5, "Grep"));
        session.add_message(tool_result("old-result-2", "call-2", 5));
        session.add_message(assistant("old-final", 5));
        add_turn(&mut session, "recent", 10);

        let plan = plan_with_counter(&session, 50, 1, 0).expect("tool turn is safe");

        assert_eq!(
            plan.message_ids_to_archive,
            vec![
                "old-u",
                "old-call-1",
                "old-result-1",
                "old-call-2",
                "old-result-2",
                "old-final"
            ]
        );
        assert_eq!(plan.archive_group_count, 1);
        assert_eq!(plan.archive_user_turn_count, 1);
        assert_eq!(plan.incomplete_protocol_group_count, 0);
    }

    #[test]
    fn incomplete_tool_chain_is_protected_and_reported() {
        let mut session = Session::new("retrieval-window-incomplete", "test-model");
        session.add_message(system("system", 5));
        session.add_message(user("old-u", 10));
        session.add_message(tool_call("old-call", "missing-result", 10, "Read"));
        session.add_message(user("request", 30));

        let error = plan_with_counter(&session, 50, 1, 0).expect_err("chain is incomplete");

        assert_eq!(
            error,
            RetrievalWindowPlanError::NothingToArchive {
                active_tokens: 55,
                target_tokens: 50,
                protected_active_tokens: 55,
                incomplete_protocol_group_count: 1,
            }
        );
    }

    #[test]
    fn reused_call_id_protects_both_complete_turns() {
        let mut session = Session::new("reused-call", "test-model");
        session.messages = vec![
            user("first", 5),
            tool_call("read", "shared", 5, "Read"),
            tool_result("one", "shared", 5),
            user("second", 5),
            tool_call("retry", "shared", 5, "Read"),
            tool_result("two", "shared", 5),
            user("eligible", 30),
            user("request", 10),
        ];

        let plan = plan_with_counter(&session, 50, 1, 0).unwrap();
        assert_eq!(plan.message_ids_to_archive, ["eligible"]);
        assert_eq!(plan.incomplete_protocol_group_count, 2);
        assert_eq!(plan.protected_active_tokens, 40);
    }

    #[test]
    fn duplicate_tool_results_make_the_whole_turn_ambiguous() {
        let mut session = Session::new("retrieval-window-ambiguous", "test-model");
        session.add_message(system("system", 5));
        session.add_message(user("old-u", 5));
        session.add_message(tool_call("old-call", "duplicate-result", 5, "Read"));
        session.add_message(tool_result("old-result-1", "duplicate-result", 5));
        session.add_message(tool_result("old-result-2", "duplicate-result", 5));
        session.add_message(user("request", 30));

        let error = plan_with_counter(&session, 50, 1, 0).expect_err("chain is ambiguous");

        assert_eq!(
            error,
            RetrievalWindowPlanError::NothingToArchive {
                active_tokens: 55,
                target_tokens: 50,
                protected_active_tokens: 55,
                incomplete_protocol_group_count: 1,
            }
        );
    }

    #[test]
    fn summary_pins_do_not_prevent_exact_archival() {
        let mut session = Session::new("retrieval-window-protected", "test-model");
        session.add_message(system("system", 5));
        let mut protected = user("protected-u", 10);
        protected.never_compress = true;
        session.add_message(protected);
        session.add_message(assistant("protected-a", 10));
        add_turn(&mut session, "eligible", 10);
        add_turn(&mut session, "recent", 10);

        for legacy_setting in [0, 1, 3, usize::MAX] {
            let plan = plan_with_counter(&session, 50, legacy_setting, 0).unwrap();
            assert_eq!(plan.message_ids_to_archive, ["protected-u", "protected-a"]);
            assert_eq!(plan.protected_active_tokens, 15);
            assert_eq!(
                plan.oldest_retained_user_message_id.as_deref(),
                Some("eligible-u")
            );
        }
    }

    #[test]
    fn leading_non_system_preamble_is_an_explicit_candidate_group() {
        let mut session = Session::new("retrieval-window-preamble", "test-model");
        session.add_message(system("system", 5));
        session.add_message(assistant("preamble", 20));
        add_turn(&mut session, "old", 10);
        add_turn(&mut session, "recent", 10);

        let plan = plan_with_counter(&session, 50, 1, 0).expect("preamble should archive");

        assert_eq!(plan.message_ids_to_archive, vec!["preamble"]);
        assert_eq!(plan.archive_group_count, 1);
        assert_eq!(plan.archive_user_turn_count, 0);
        assert_eq!(plan.oldest_retained_message_id.as_deref(), Some("old-u"));
    }

    #[test]
    fn already_archived_messages_are_ignored_on_repeated_planning() {
        let mut session = Session::new("retrieval-window-repeat", "test-model");
        session.add_message(system("system", 5));
        for turn in 1..=4 {
            add_turn(&mut session, &format!("t{turn}"), 10);
        }

        let first = plan_with_counter(&session, 50, 2, 5).expect("first plan should build");
        let archived_ids = first
            .message_ids_to_archive
            .iter()
            .map(String::as_str)
            .collect::<HashSet<_>>();
        for message in &mut session.messages {
            if archived_ids.contains(message.id.as_str()) {
                message.compressed = true;
            }
        }

        assert_eq!(
            plan_with_counter(&session, 50, 2, 5),
            Err(RetrievalWindowPlanError::TargetAlreadySatisfied {
                active_tokens: 50,
                target_tokens: 50,
            })
        );
    }

    #[test]
    fn fixed_and_protected_content_over_target_returns_typed_error() {
        let mut session = Session::new("retrieval-window-fixed-overflow", "test-model");
        session.add_message(system("system", 5));
        add_turn(&mut session, "old", 10);
        add_turn(&mut session, "recent", 10);

        let error =
            plan_with_counter(&session, 50, 1, 60).expect_err("fixed prompt cost prevents target");

        assert_eq!(
            error,
            RetrievalWindowPlanError::ProtectedContentExceedsTarget {
                projected_tokens: 75,
                target_tokens: 50,
                protected_active_tokens: 15,
                fixed_prompt_tokens: 60,
                incomplete_protocol_group_count: 0,
            }
        );
    }

    #[test]
    fn boundary_reclaim_is_subtracted_once_and_still_commits_an_archive_group() {
        let mut session = Session::new("retrieval-window-boundary-reclaim", "test-model");
        session.add_message(system("system", 5));
        add_turn(&mut session, "old", 10);
        add_turn(&mut session, "recent", 10);
        let accounting = RetrievalWindowTokenAccounting {
            fixed_prompt_tokens: 5,
            boundary_reclaimable_tokens: 40,
            ..RetrievalWindowTokenAccounting::default()
        };

        let plan = plan_with_counter_and_accounting(&session, 50, 1, &accounting)
            .expect("one archive group should commit the boundary reclaim");

        assert_eq!(plan.active_tokens_before, 90);
        assert_eq!(plan.boundary_reclaimable_tokens, 40);
        assert_eq!(plan.message_ids_to_archive, vec!["old-u", "old-a"]);
        assert_eq!(plan.archive_message_tokens, 20);
        assert_eq!(plan.projected_active_tokens_after, 30);

        apply_retrieval_window_plan(
            &mut session,
            &plan,
            policy_for_plan(&plan),
            &budget(100),
            &accounting,
        )
        .expect("boundary-aware plan should apply");
        let event = session
            .compression_events
            .last()
            .expect("retrieval event should be recorded");
        assert_eq!(event.retrieval_boundary_reclaimed_tokens, 40);
        assert_eq!(event.retrieval_active_tokens_after, 30);
        assert_eq!(session.token_usage.as_ref().unwrap().total_tokens, 30);
    }

    #[test]
    fn stored_assistant_reasoning_counts_with_its_logical_group() {
        let mut session = Session::new("retrieval-window-reasoning", "test-model");
        session.add_message(system("system", 5));
        session.add_message(user("old-u", 5));
        let mut reasoned = assistant("old-a", 5);
        reasoned.reasoning = Some("r".repeat(40));
        reasoned.reasoning_signature = Some("provider-signature".to_string());
        session.add_message(reasoned);
        add_turn(&mut session, "recent", 10);

        let plan = plan_with_counter(&session, 50, 1, 0)
            .expect("provider-visible reasoning should put the session over target");

        assert_eq!(plan.active_tokens_before, 75);
        assert_eq!(plan.message_ids_to_archive, vec!["old-u", "old-a"]);
        assert_eq!(plan.archive_message_tokens, 50);
        assert_eq!(plan.projected_active_tokens_after, 25);
    }

    #[test]
    fn provider_prepared_multimodal_cost_counts_with_its_logical_group() {
        let mut session = Session::new("retrieval-window-multimodal", "test-model");
        session.add_message(system("system", 5));
        let mut multimodal = user("old-u", 0);
        multimodal.content_parts = Some(vec![
            MessagePart::Text {
                text: "t".repeat(20),
            },
            MessagePart::ImageUrl {
                image_url: bamboo_domain::ImageUrlRef {
                    url: "i".repeat(20),
                    detail: Some("high".to_string()),
                },
            },
        ]);
        session.add_message(multimodal);
        session.add_message(assistant("old-a", 5));
        add_turn(&mut session, "recent", 10);

        let mut accounting = RetrievalWindowTokenAccounting::default();
        accounting
            .provider_message_tokens
            .insert("old-u".to_string(), 44);

        let plan = plan_with_counter_and_accounting(&session, 50, 1, &accounting)
            .expect("provider-visible multimodal parts should exceed the target");

        assert_eq!(plan.active_tokens_before, 74);
        assert_eq!(plan.message_ids_to_archive, vec!["old-u", "old-a"]);
        assert_eq!(plan.archive_message_tokens, 49);
        assert_eq!(plan.projected_active_tokens_after, 25);
        assert_eq!(plan.provider_message_token_override_count, 1);
    }

    #[test]
    fn image_without_provider_prepared_cost_fails_closed() {
        let mut session = Session::new("retrieval-window-attachment", "test-model");
        session.add_message(system("system", 5));
        let mut image = user("old-u", 0);
        image.content_parts = Some(vec![MessagePart::ImageUrl {
            image_url: bamboo_domain::ImageUrlRef {
                url: "bamboo-attachment://retrieval-window-attachment/image-1".to_string(),
                detail: Some("high".to_string()),
            },
        }]);
        session.add_message(image);
        session.add_message(assistant("old-a", 5));
        add_turn(&mut session, "recent", 10);

        assert_eq!(
            plan_with_counter(&session, 50, 1, 0),
            Err(
                RetrievalWindowPlanError::MissingProviderMessageTokenEstimate {
                    message_id: "old-u".to_string(),
                }
            )
        );
    }

    #[test]
    fn oversized_latest_turn_returns_protected_content_error() {
        let mut session = Session::new("retrieval-window-latest-overflow", "test-model");
        session.add_message(system("system", 5));
        add_turn(&mut session, "old", 10);
        session.add_message(user("recent-u", 60));

        let error = plan_with_counter(&session, 50, 1, 0)
            .expect_err("latest protected turn cannot meet target");

        assert_eq!(
            error,
            RetrievalWindowPlanError::ProtectedContentExceedsTarget {
                projected_tokens: 65,
                target_tokens: 50,
                protected_active_tokens: 65,
                fixed_prompt_tokens: 0,
                incomplete_protocol_group_count: 0,
            }
        );
    }

    #[test]
    fn invalid_policy_and_already_satisfied_target_are_explicit() {
        let mut session = Session::new("retrieval-window-inputs", "test-model");
        session.add_message(system("system", 5));
        add_turn(&mut session, "one", 10);
        add_turn(&mut session, "two", 10);

        assert_eq!(
            build_retrieval_window_candidate_plan_with_counter(
                &session,
                &budget(100),
                policy(1, 0),
                &RetrievalWindowTokenAccounting::default(),
                ArchiveGoal::Target,
                &CharacterTokenCounter,
            ),
            Err(RetrievalWindowPlanError::InvalidTargetUsagePercent {
                target_usage_percent: 0,
            })
        );
        assert_eq!(
            plan_with_counter(&session, 50, 1, 0),
            Err(RetrievalWindowPlanError::TargetAlreadySatisfied {
                active_tokens: 45,
                target_tokens: 50,
            })
        );
    }

    #[test]
    fn critical_provider_overflow_archives_every_eligible_group_below_configured_target() {
        let mut session = Session::new("retrieval-window-provider-overflow", "test-model");
        session.add_message(system("system", 5));
        add_turn(&mut session, "one", 10);
        add_turn(&mut session, "two", 10);
        add_turn(&mut session, "three", 10);
        add_turn(&mut session, "four", 10);

        let plan = build_retrieval_window_candidate_plan_with_counter(
            &session,
            &budget(200),
            policy(1, 50),
            &RetrievalWindowTokenAccounting::default(),
            ArchiveGoal::Maximum,
            &CharacterTokenCounter,
        )
        .expect("provider overflow must override a locally satisfied target");

        assert_eq!(plan.active_tokens_before, 85);
        assert_eq!(plan.target_tokens, 15);
        assert_eq!(plan.archive_group_count, 4);
        assert_eq!(plan.retained_user_turn_count, 1);
        assert!(plan.projected_active_tokens_after <= plan.target_tokens);
        let mut committed = session;
        apply_retrieval_window_plan(
            &mut committed,
            &plan,
            policy(1, 50),
            &budget(200),
            &RetrievalWindowTokenAccounting::default(),
        )
        .expect("the sealed emergency target must remain valid at application");
        assert!(committed.messages.iter().any(|message| message.compressed));
    }

    #[test]
    fn critical_provider_overflow_archives_every_eligible_group_above_configured_target() {
        let mut session = Session::new("retrieval-window-provider-overflow-above", "test-model");
        session.add_message(system("system", 5));
        add_turn(&mut session, "one", 10);
        add_turn(&mut session, "two", 10);
        add_turn(&mut session, "three", 10);
        add_turn(&mut session, "four", 10);

        // The current request plus system text (15 tokens) is itself above the
        // configured 10-token target. A provider overflow still needs to
        // archive all four eligible groups before its sole retry.
        let plan = build_retrieval_window_candidate_plan_with_counter(
            &session,
            &budget(100),
            policy(1, 10),
            &RetrievalWindowTokenAccounting::default(),
            ArchiveGoal::Maximum,
            &CharacterTokenCounter,
        )
        .expect("provider overflow must maximize safe headroom above the local target");

        assert_eq!(plan.active_tokens_before, 85);
        assert_eq!(plan.target_tokens, 15);
        assert_eq!(plan.projected_active_tokens_after, 15);
        assert_eq!(plan.archive_group_count, 4);
        assert_eq!(plan.retained_user_turn_count, 1);
        let mut committed = session;
        apply_retrieval_window_plan_with_trigger(
            &mut committed,
            &plan,
            policy(1, 10),
            &budget(100),
            &RetrievalWindowTokenAccounting::default(),
            CompressionTriggerType::CriticalOverflow,
        )
        .expect("the sealed protected-floor target must remain valid at application");
        assert_eq!(
            committed
                .compression_events
                .last()
                .expect("critical overflow event")
                .retrieval_archived_group_count,
            4
        );
    }

    #[test]
    fn critical_provider_overflow_rejects_a_protected_floor_above_the_hard_input_limit() {
        let mut session = Session::new(
            "retrieval-window-provider-overflow-hard-limit",
            "test-model",
        );
        session.add_message(system("system", 5));
        add_turn(&mut session, "old", 10);
        session.add_message(user("recent-u", 60));

        let error = build_retrieval_window_candidate_plan_with_counter(
            &session,
            &budget(50),
            policy(1, 20),
            &RetrievalWindowTokenAccounting::default(),
            ArchiveGoal::Maximum,
            &CharacterTokenCounter,
        )
        .expect_err("a provider retry cannot fit protected content beyond the hard input limit");

        assert_eq!(
            error,
            RetrievalWindowPlanError::ProtectedContentExceedsTarget {
                projected_tokens: 65,
                target_tokens: 50,
                protected_active_tokens: 65,
                fixed_prompt_tokens: 0,
                incomplete_protocol_group_count: 0,
            }
        );
    }

    #[test]
    fn applies_summary_free_boundary_and_exact_replay_is_a_noop() {
        let (mut session, plan) = basic_session_and_plan();
        let transcript_before = session
            .messages
            .iter()
            .map(|message| {
                (
                    message.id.clone(),
                    message.role.clone(),
                    message.content.clone(),
                )
            })
            .collect::<Vec<_>>();

        session.model_context_state = Some(ModelContextState {
            prefix_epoch: 7,
            cache_scope_sha256: Some("prepared-scope".to_string()),
            ..ModelContextState::default()
        });
        let provider_boundary =
            provider_transcript_boundary_sha256(Some("provider-a"), Some("openai"))
                .expect("provider boundary");
        session
            .activate_provider_transcript_route(
                ProviderFamily::OpenAi,
                ProviderProtocol::OpenAiResponsesV1,
                &provider_boundary,
            )
            .expect("route should activate");
        let model_epoch_before = session
            .model_context_state
            .as_ref()
            .expect("model context")
            .prefix_epoch;
        let provider_epoch_before = session.provider_transcript.epoch();

        let result = apply_test_plan(&mut session, &plan).expect("plan should apply");

        assert!(!result.idempotent_replay);
        assert_eq!(result.newly_archived_message_count, 4);
        assert_eq!(session.messages.len(), transcript_before.len());
        assert_eq!(
            session
                .messages
                .iter()
                .map(|message| {
                    (
                        message.id.clone(),
                        message.role.clone(),
                        message.content.clone(),
                    )
                })
                .collect::<Vec<_>>(),
            transcript_before,
            "archive flags must not rewrite authoritative transcript content or order"
        );
        assert!(session.conversation_summary.is_none());
        assert_eq!(session.compression_events.len(), 1);

        let event = &session.compression_events[0];
        assert_eq!(event.id, result.event_id);
        assert_eq!(event.kind, CompressionEventKind::RetrievalWindow);
        assert_eq!(event.messages_compressed, 4);
        assert_eq!(event.segments_removed, 2);
        assert_eq!(event.summary_tokens, 0);
        assert_eq!(event.actual_summary_tokens, 0);
        assert!(event.model_used.is_none());
        assert_eq!(event.retrieval_active_tokens_before, 90);
        assert_eq!(event.retrieval_active_message_count_before, 9);
        assert_eq!(
            event.retrieval_active_state_sha256.as_deref(),
            Some(plan.active_state_sha256.as_str())
        );
        assert_eq!(
            event.retrieval_token_accounting_sha256.as_deref(),
            Some(plan.token_accounting_sha256.as_str())
        );
        assert_eq!(event.retrieval_active_tokens_after, 50);
        assert_eq!(event.retrieval_target_tokens, 50);
        assert_eq!(event.retrieval_archived_message_tokens, 40);
        assert_eq!(event.retrieval_boundary_reclaimed_tokens, 0);
        assert_eq!(event.retrieval_system_message_tokens, 5);
        assert_eq!(event.retrieval_context_window_tokens, 100);
        assert_eq!(event.retrieval_request_input_limit_tokens, 100);
        assert_eq!(event.retrieval_min_recent_user_turns, 2);

        let archived_ids = plan
            .message_ids_to_archive
            .iter()
            .map(String::as_str)
            .collect::<HashSet<_>>();
        for message in &session.messages {
            if archived_ids.contains(message.id.as_str()) {
                assert!(message.compressed);
                assert_eq!(
                    message.compressed_by_event_id.as_deref(),
                    Some(result.event_id.as_str())
                );
            } else {
                assert!(!message.compressed);
                assert!(message.compressed_by_event_id.is_none());
            }
        }

        let usage = session.token_usage.as_ref().expect("token usage snapshot");
        assert_eq!(usage.system_tokens, 10);
        assert_eq!(usage.summary_tokens, 0);
        assert_eq!(usage.window_tokens, 40);
        assert_eq!(usage.total_tokens, 50);
        assert_eq!(usage.max_context_tokens, 100);
        assert_eq!(usage.budget_limit, 100);
        assert_eq!(usage.segments_removed, 2);

        assert_eq!(
            session
                .model_context_state
                .as_ref()
                .expect("model context")
                .prefix_epoch,
            model_epoch_before + 1
        );
        assert_eq!(
            session.provider_transcript.epoch(),
            provider_epoch_before + 1
        );
        assert_eq!(
            session.provider_transcript.last_reset_reason(),
            Some(ProviderTranscriptResetReason::Compression)
        );

        let round_trip: Session = serde_json::from_slice(
            &serde_json::to_vec(&session).expect("session should serialize"),
        )
        .expect("session should deserialize");
        assert_eq!(
            round_trip.compression_events[0].kind,
            CompressionEventKind::RetrievalWindow
        );
        assert_eq!(
            round_trip.compression_events[0].retrieval_active_tokens_after,
            50
        );

        let serialized_after_first =
            serde_json::to_vec(&session).expect("session should serialize");
        let model_epoch_after_first = session
            .model_context_state
            .as_ref()
            .expect("model context")
            .prefix_epoch;
        let provider_epoch_after_first = session.provider_transcript.epoch();
        let replay =
            apply_test_plan(&mut session, &plan).expect("exact replay should be idempotent");
        assert!(replay.idempotent_replay);
        assert_eq!(replay.event_id, result.event_id);
        assert_eq!(replay.newly_archived_message_count, 0);
        assert_eq!(
            serde_json::to_vec(&session).expect("session should serialize"),
            serialized_after_first
        );
        assert_eq!(
            session
                .model_context_state
                .as_ref()
                .expect("model context")
                .prefix_epoch,
            model_epoch_after_first
        );
        assert_eq!(
            session.provider_transcript.epoch(),
            provider_epoch_after_first
        );
    }

    #[test]
    fn trigger_aware_boundary_resets_provider_replay_across_family_restart_matrix() {
        let routes = [
            (
                ProviderFamily::OpenAi,
                ProviderProtocol::OpenAiResponsesV1,
                "openai",
            ),
            (
                ProviderFamily::Anthropic,
                ProviderProtocol::AnthropicMessages2023_06_01,
                "anthropic",
            ),
            (
                ProviderFamily::Copilot,
                ProviderProtocol::OpenAiResponsesV1,
                "copilot",
            ),
        ];

        for (family, protocol, provider_type) in routes {
            let (mut session, plan) = basic_session_and_plan();
            let boundary = provider_transcript_boundary_sha256(
                Some(&format!("{provider_type}-retrieval-test")),
                Some(provider_type),
            )
            .expect("provider boundary");
            session
                .activate_provider_transcript_route(family, protocol, &boundary)
                .expect("provider route should activate");
            let items = if family == ProviderFamily::Anthropic {
                vec![
                    ProviderTranscriptItem::try_from_payload(
                        family,
                        protocol,
                        ProviderTranscriptOrigin::Provider,
                        ProviderTranscriptAuthor::Model,
                        serde_json::json!({
                            "type":"server_tool_use",
                            "id":"srvtoolu_archive_matrix",
                            "name":"tool_search_tool_regex",
                            "input":{"pattern":"history"}
                        }),
                    )
                    .expect("anthropic search call"),
                    ProviderTranscriptItem::try_from_payload(
                        family,
                        protocol,
                        ProviderTranscriptOrigin::Provider,
                        ProviderTranscriptAuthor::ToolResult,
                        serde_json::json!({
                            "type":"tool_search_tool_result",
                            "tool_use_id":"srvtoolu_archive_matrix",
                            "content":{
                                "type":"tool_search_tool_search_result",
                                "tool_references":[{
                                    "type":"tool_reference",
                                    "tool_name":"session_history_current"
                                }]
                            }
                        }),
                    )
                    .expect("anthropic search result"),
                ]
            } else {
                vec![ProviderTranscriptItem::try_from_payload(
                    family,
                    protocol,
                    ProviderTranscriptOrigin::Provider,
                    ProviderTranscriptAuthor::Model,
                    serde_json::json!({
                        "type":"tool_search_call",
                        "id":"tsc_archive_matrix",
                        "execution":"client",
                        "call_id":"search_archive_matrix",
                        "status":"completed",
                        "arguments":{"query":"history"}
                    }),
                )
                .expect("OpenAI-family search call")]
            };
            session
                .append_provider_transcript_group("t4-a", None, items)
                .expect("provider-native group should append");
            assert_eq!(
                session
                    .provider_transcript
                    .replayable_groups(family, protocol, &boundary)
                    .len(),
                1
            );
            let provider_epoch_before = session.provider_transcript.epoch();

            apply_retrieval_window_plan_with_trigger(
                &mut session,
                &plan,
                policy_for_plan(&plan),
                &budget(100),
                &accounting_for_plan(&plan),
                CompressionTriggerType::CriticalOverflow,
            )
            .expect("trigger-aware boundary should apply");

            assert_eq!(
                session
                    .compression_events
                    .last()
                    .expect("retrieval event")
                    .trigger_type,
                CompressionTriggerType::CriticalOverflow
            );
            assert_eq!(
                session.provider_transcript.epoch(),
                provider_epoch_before + 1
            );
            assert!(session
                .provider_transcript
                .replayable_groups(family, protocol, &boundary)
                .is_empty());

            let restarted: Session = serde_json::from_slice(
                &serde_json::to_vec(&session).expect("session should serialize"),
            )
            .expect("session should reload");
            assert_eq!(
                restarted.provider_transcript.last_reset_reason(),
                Some(ProviderTranscriptResetReason::Compression)
            );
            assert!(restarted
                .provider_transcript
                .replayable_groups(family, protocol, &boundary)
                .is_empty());
        }
    }

    #[test]
    fn trigger_aware_idempotent_replay_requires_the_original_trigger() {
        let (mut session, plan) = basic_session_and_plan();
        let first = apply_retrieval_window_plan_with_trigger(
            &mut session,
            &plan,
            policy_for_plan(&plan),
            &budget(100),
            &accounting_for_plan(&plan),
            CompressionTriggerType::Manual,
        )
        .expect("manual boundary should apply");
        assert_eq!(
            session.compression_events[0].trigger_type,
            CompressionTriggerType::Manual
        );

        let replay = apply_retrieval_window_plan_with_trigger(
            &mut session,
            &plan,
            policy_for_plan(&plan),
            &budget(100),
            &accounting_for_plan(&plan),
            CompressionTriggerType::Manual,
        )
        .expect("the same manual request should be idempotent");
        assert!(replay.idempotent_replay);
        assert_eq!(replay.event_id, first.event_id);

        assert!(matches!(
            apply_retrieval_window_plan(
                &mut session,
                &plan,
                policy_for_plan(&plan),
                &budget(100),
                &accounting_for_plan(&plan),
            ),
            Err(RetrievalWindowApplyError::ArchiveEventEvidenceMismatch {
                field: "trigger_type",
                ..
            })
        ));
    }

    #[test]
    fn later_plan_archives_additional_groups_without_reassigning_old_messages() {
        let (mut session, first_plan) = basic_session_and_plan();
        let first = apply_test_plan(&mut session, &first_plan).expect("first plan should apply");
        add_turn(&mut session, "t5", 10);
        add_turn(&mut session, "t6", 10);

        let second_plan = plan_with_counter(&session, 50, 2, 5).expect("second plan should build");
        assert_eq!(
            second_plan.message_ids_to_archive,
            vec!["t3-u", "t3-a", "t4-u", "t4-a"]
        );
        let second = apply_test_plan(&mut session, &second_plan).expect("second plan should apply");

        assert_ne!(second.event_id, first.event_id);
        assert_eq!(session.compression_events.len(), 2);
        for message_id in &first_plan.message_ids_to_archive {
            let message = session
                .messages
                .iter()
                .find(|message| &message.id == message_id)
                .expect("first message remains exact");
            assert_eq!(
                message.compressed_by_event_id.as_deref(),
                Some(first.event_id.as_str())
            );
        }
        for message_id in &second_plan.message_ids_to_archive {
            let message = session
                .messages
                .iter()
                .find(|message| &message.id == message_id)
                .expect("second message remains exact");
            assert_eq!(
                message.compressed_by_event_id.as_deref(),
                Some(second.event_id.as_str())
            );
        }
    }

    #[test]
    fn missing_duplicate_system_and_never_compress_candidates_fail_transactionally() {
        let (mut session, mut plan) = basic_session_and_plan();
        plan.message_ids_to_archive[0] = "missing".to_string();
        assert_apply_error_without_mutation(
            &mut session,
            &plan,
            RetrievalWindowApplyError::MissingCandidateMessage {
                message_id: "missing".to_string(),
            },
        );

        let (mut session, mut plan) = basic_session_and_plan();
        plan.message_ids_to_archive[1] = plan.message_ids_to_archive[0].clone();
        assert_apply_error_without_mutation(
            &mut session,
            &plan,
            RetrievalWindowApplyError::DuplicateCandidateId {
                message_id: "t1-u".to_string(),
            },
        );

        let (mut session, plan) = basic_session_and_plan();
        session
            .messages
            .iter_mut()
            .find(|message| message.id == "t4-a")
            .expect("retained message")
            .id = "t1-u".to_string();
        assert_apply_error_without_mutation(
            &mut session,
            &plan,
            RetrievalWindowApplyError::DuplicateSessionMessageId {
                message_id: "t1-u".to_string(),
            },
        );

        let (mut session, mut plan) = basic_session_and_plan();
        plan.message_ids_to_archive[0] = "system".to_string();
        assert_apply_error_without_mutation(
            &mut session,
            &plan,
            RetrievalWindowApplyError::SystemMessageCandidate {
                message_id: "system".to_string(),
            },
        );

        let (mut session, plan) = basic_session_and_plan();
        session
            .messages
            .iter_mut()
            .find(|message| message.id == "t1-u")
            .expect("candidate message")
            .never_compress = true;
        assert_apply_error_without_mutation(
            &mut session,
            &plan,
            RetrievalWindowApplyError::StalePlan {
                invariant: "active_state_sha256",
            },
        );
    }

    #[test]
    fn inconsistent_summary_and_stale_plans_fail_before_mutation() {
        let (mut session, mut plan) = basic_session_and_plan();
        plan.archive_message_tokens += 1;
        assert_apply_error_without_mutation(
            &mut session,
            &plan,
            RetrievalWindowApplyError::InconsistentPlan {
                field: "active_token_arithmetic",
            },
        );

        let (mut session, plan) = basic_session_and_plan();
        session.conversation_summary = Some(ConversationSummary::new("existing", 1, 1));
        assert_apply_error_without_mutation(
            &mut session,
            &plan,
            RetrievalWindowApplyError::PreExistingConversationSummary,
        );

        let (mut session, plan) = basic_session_and_plan();
        add_turn(&mut session, "newer", 10);
        assert_apply_error_without_mutation(
            &mut session,
            &plan,
            RetrievalWindowApplyError::StalePlan {
                invariant: "active_message_count",
            },
        );

        let (mut session, plan) = basic_session_and_plan();
        session
            .messages
            .iter_mut()
            .find(|message| message.id == "t1-u")
            .expect("candidate message")
            .content
            .push_str("changed-after-planning");
        assert_apply_error_without_mutation(
            &mut session,
            &plan,
            RetrievalWindowApplyError::StalePlan {
                invariant: "active_state_sha256",
            },
        );
    }

    #[test]
    fn authenticated_plan_rejects_self_consistent_candidate_token_tampering() {
        let (mut session, mut plan) = basic_session_and_plan();

        // Keep only the first selected group while preserving the original
        // archived-token total and adjusting every structural field that the
        // active session can independently verify. Without the private plan
        // seal this would underreport the retained request by one full turn.
        plan.message_ids_to_archive.truncate(2);
        plan.archive_message_count = 2;
        plan.archive_group_count = 1;
        plan.archive_user_turn_count = 1;
        plan.retained_user_turn_count = 3;
        plan.oldest_retained_message_id = Some("t2-u".to_string());
        plan.oldest_retained_user_message_id = Some("t2-u".to_string());

        assert_apply_error_without_mutation(
            &mut session,
            &plan,
            RetrievalWindowApplyError::StalePlan {
                invariant: "plan_evidence_sha256",
            },
        );
    }

    #[test]
    fn active_state_digest_covers_provider_visible_message_fields() {
        let (session, _) = safe_tool_session_and_plan();
        let original = active_state_sha256(&session);

        let mut reasoning_changed = session.clone();
        reasoning_changed.messages[1].reasoning = Some("new reasoning".to_string());
        assert_ne!(active_state_sha256(&reasoning_changed), original);

        let mut parts_changed = session.clone();
        parts_changed.messages[1].content_parts = Some(vec![MessagePart::Text {
            text: "provider-visible part".to_string(),
        }]);
        assert_ne!(active_state_sha256(&parts_changed), original);

        let mut tool_arguments_changed = session;
        tool_arguments_changed.messages[2]
            .tool_calls
            .as_mut()
            .and_then(|calls| calls.first_mut())
            .expect("tool call")
            .function
            .arguments = "{\"changed\":true}".to_string();
        assert_ne!(active_state_sha256(&tool_arguments_changed), original);
    }

    #[test]
    fn token_accounting_digest_covers_fixed_boundary_and_provider_message_costs() {
        let mut accounting = RetrievalWindowTokenAccounting {
            fixed_prompt_tokens: 5,
            ..RetrievalWindowTokenAccounting::default()
        };
        accounting
            .provider_message_tokens
            .insert("t1-u".to_string(), 10);
        let original = token_accounting_sha256(&accounting);

        let mut fixed_changed = accounting.clone();
        fixed_changed.fixed_prompt_tokens += 1;
        assert_ne!(token_accounting_sha256(&fixed_changed), original);

        let mut boundary_changed = accounting.clone();
        boundary_changed.boundary_reclaimable_tokens += 1;
        assert_ne!(token_accounting_sha256(&boundary_changed), original);

        let mut override_changed = accounting.clone();
        override_changed
            .provider_message_tokens
            .insert("t1-u".to_string(), 11);
        assert_ne!(token_accounting_sha256(&override_changed), original);

        let mut override_added = accounting;
        override_added
            .provider_message_tokens
            .insert("t2-u".to_string(), 10);
        assert_ne!(token_accounting_sha256(&override_added), original);
    }

    #[test]
    fn changed_token_accounting_fails_before_mutation() {
        let mut session = Session::new("retrieval-window-accounting-stale", "test-model");
        session.add_message(system("system", 5));
        for turn in 1..=4 {
            add_turn(&mut session, &format!("t{turn}"), 10);
        }
        let mut accounting = RetrievalWindowTokenAccounting {
            fixed_prompt_tokens: 5,
            ..RetrievalWindowTokenAccounting::default()
        };
        accounting
            .provider_message_tokens
            .insert("t1-u".to_string(), 10);
        let plan = plan_with_counter_and_accounting(&session, 50, 2, &accounting)
            .expect("provider-prepared plan should build");
        let before = serde_json::to_vec(&session).expect("session should serialize");

        let mut changed_override = accounting.clone();
        changed_override
            .provider_message_tokens
            .insert("t1-u".to_string(), 11);
        assert_eq!(
            apply_retrieval_window_plan(
                &mut session,
                &plan,
                policy_for_plan(&plan),
                &budget(100),
                &changed_override,
            ),
            Err(RetrievalWindowApplyError::StalePlan {
                invariant: "token_accounting_sha256",
            })
        );
        assert_eq!(
            serde_json::to_vec(&session).expect("session should serialize"),
            before
        );

        let mut changed_boundary = accounting.clone();
        changed_boundary.boundary_reclaimable_tokens += 1;
        assert_eq!(
            apply_retrieval_window_plan(
                &mut session,
                &plan,
                policy_for_plan(&plan),
                &budget(100),
                &changed_boundary,
            ),
            Err(RetrievalWindowApplyError::StalePlan {
                invariant: "token_accounting_sha256",
            })
        );
        assert_eq!(
            serde_json::to_vec(&session).expect("session should serialize"),
            before
        );

        let mut changed_fixed = accounting;
        changed_fixed.fixed_prompt_tokens += 1;
        assert_eq!(
            apply_retrieval_window_plan(
                &mut session,
                &plan,
                policy_for_plan(&plan),
                &budget(100),
                &changed_fixed,
            ),
            Err(RetrievalWindowApplyError::StalePlan {
                invariant: "token_accounting_sha256",
            })
        );
        assert_eq!(
            serde_json::to_vec(&session).expect("session should serialize"),
            before
        );
    }

    #[test]
    fn changed_retrieval_window_policy_fails_before_mutation() {
        let (mut session, plan) = basic_session_and_plan();
        let accounting = accounting_for_plan(&plan);
        let before = serde_json::to_vec(&session).expect("session should serialize");
        let changed_policies = [
            RetrievalWindowPolicy {
                min_recent_user_turns: plan.min_recent_user_turns + 1,
                target_usage_percent: plan.target_usage_percent,
            },
            RetrievalWindowPolicy {
                min_recent_user_turns: plan.min_recent_user_turns,
                target_usage_percent: plan.target_usage_percent - 1,
            },
        ];

        for current_policy in changed_policies {
            assert_eq!(
                apply_retrieval_window_plan(
                    &mut session,
                    &plan,
                    current_policy,
                    &budget(100),
                    &accounting,
                ),
                Err(RetrievalWindowApplyError::StalePlan {
                    invariant: "retrieval_window_policy",
                })
            );
            assert_eq!(
                serde_json::to_vec(&session).expect("session should serialize"),
                before
            );
        }
    }

    #[test]
    fn changed_token_budget_fails_before_mutation() {
        let (mut session, plan) = basic_session_and_plan();
        let accounting = accounting_for_plan(&plan);
        let before = serde_json::to_vec(&session).expect("session should serialize");

        let smaller_context = budget(64);
        let mut larger_output_reserve = budget(100);
        larger_output_reserve.max_output_tokens = 10;
        let mut larger_safety_margin = budget(100);
        larger_safety_margin.safety_margin = 5;

        for current_budget in [smaller_context, larger_output_reserve, larger_safety_margin] {
            assert_eq!(
                apply_retrieval_window_plan(
                    &mut session,
                    &plan,
                    policy_for_plan(&plan),
                    &current_budget,
                    &accounting,
                ),
                Err(RetrievalWindowApplyError::StalePlan {
                    invariant: "token_budget",
                })
            );
            assert_eq!(
                serde_json::to_vec(&session).expect("session should serialize"),
                before
            );
        }
    }

    #[test]
    fn mixed_skill_batches_reject_stale_and_incomplete_plans() {
        let mut session = Session::new("mixed-retrieval-skill", "test-model");
        session.add_message(system("system", 5));
        session.add_message(user("old-u", 10));
        let mut mixed = tool_call("mixed-call", "skill-call", 10, "Read");
        mixed.tool_calls.as_mut().unwrap().push(ToolCall {
            id: "other-call".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "Grep".into(),
                arguments: "{}".into(),
            },
        });
        session.add_message(mixed);
        session.add_message(tool_result("skill-result", "skill-call", 10));
        session.add_message(tool_result("other-result", "other-call", 10));
        session.add_message(assistant("old-final", 10));
        add_turn(&mut session, "recent", 10);
        let plan = plan_with_counter(&session, 50, 1, 0).unwrap();
        assert_eq!(
            plan.message_ids_to_archive,
            [
                "old-u",
                "mixed-call",
                "skill-result",
                "other-result",
                "old-final"
            ]
        );
        for name in ["namespace::LoAd_SkIlL", "READ_SKILL_RESOURCE"] {
            let mut candidate = session.clone();
            candidate.messages[2].tool_calls.as_mut().unwrap()[0]
                .function
                .name = name.into();
            assert_apply_error_without_mutation(
                &mut candidate,
                &plan,
                RetrievalWindowApplyError::StalePlan {
                    invariant: "active_state_sha256",
                },
            );
            let mut partial = plan.clone();
            partial
                .message_ids_to_archive
                .retain(|id| id != "other-result");
            partial.archive_message_count -= 1;
            assert_apply_error_without_mutation(
                &mut candidate,
                &partial,
                RetrievalWindowApplyError::IncompleteLogicalGroup,
            );
            candidate.messages[4].tool_call_id = Some("missing-call".into());
            assert_apply_error_without_mutation(
                &mut candidate,
                &plan,
                RetrievalWindowApplyError::UnsafeToolProtocol,
            );
        }
    }

    #[test]
    fn incomplete_tool_and_skill_groups_fail_before_mutation() {
        let (mut session, mut plan) = basic_session_and_plan();
        plan.message_ids_to_archive.remove(1);
        plan.archive_message_count -= 1;
        assert_apply_error_without_mutation(
            &mut session,
            &plan,
            RetrievalWindowApplyError::IncompleteLogicalGroup,
        );

        let (mut session, plan) = safe_tool_session_and_plan();
        session
            .messages
            .iter_mut()
            .find(|message| message.id == "old-result-1")
            .expect("tool result")
            .tool_call_id = Some("wrong-call".to_string());
        assert_apply_error_without_mutation(
            &mut session,
            &plan,
            RetrievalWindowApplyError::UnsafeToolProtocol,
        );

        let (mut session, plan) = safe_tool_session_and_plan();
        session
            .messages
            .iter_mut()
            .find(|message| message.id == "old-call-1")
            .and_then(|message| message.tool_calls.as_mut())
            .and_then(|calls| calls.first_mut())
            .expect("tool call")
            .function
            .name = "namespace::load_skill".to_string();
        assert_apply_error_without_mutation(
            &mut session,
            &plan,
            RetrievalWindowApplyError::StalePlan {
                invariant: "active_state_sha256",
            },
        );
    }

    #[test]
    fn partial_mixed_and_wrong_strategy_replays_are_typed_conflicts() {
        let (mut session, plan) = basic_session_and_plan();
        session
            .messages
            .iter_mut()
            .find(|message| message.id == "t1-u")
            .expect("candidate")
            .compressed = true;
        assert_apply_error_without_mutation(
            &mut session,
            &plan,
            RetrievalWindowApplyError::PartialApplication,
        );

        let (mut session, plan) = basic_session_and_plan();
        apply_test_plan(&mut session, &plan).expect("plan should apply");
        session
            .messages
            .iter_mut()
            .find(|message| message.id == "t1-a")
            .expect("candidate")
            .compressed_by_event_id = Some("different-event".to_string());
        assert_apply_error_without_mutation(
            &mut session,
            &plan,
            RetrievalWindowApplyError::MixedArchiveEvents,
        );

        let (mut session, plan) = basic_session_and_plan();
        let result = apply_test_plan(&mut session, &plan).expect("plan should apply");
        session.compression_events[0].kind = CompressionEventKind::Summary;
        assert_apply_error_without_mutation(
            &mut session,
            &plan,
            RetrievalWindowApplyError::ArchiveEventKindConflict {
                event_id: result.event_id,
            },
        );

        let (mut session, plan) = basic_session_and_plan();
        let result = apply_test_plan(&mut session, &plan).expect("plan should apply");
        session.compression_events.clear();
        assert_apply_error_without_mutation(
            &mut session,
            &plan,
            RetrievalWindowApplyError::MissingOrDuplicateArchiveEvent {
                event_id: result.event_id,
            },
        );

        let (mut session, plan) = basic_session_and_plan();
        let result = apply_test_plan(&mut session, &plan).expect("plan should apply");
        session.compression_events[0].retrieval_target_tokens += 1;
        assert_apply_error_without_mutation(
            &mut session,
            &plan,
            RetrievalWindowApplyError::ArchiveEventEvidenceMismatch {
                event_id: result.event_id,
                field: "retrieval_target_tokens",
            },
        );
    }

    #[test]
    fn skill_loading_turn_is_archived_in_order() {
        let mut session = Session::new("retrieval-window-skill", "test-model");
        session.add_message(system("system", 5));
        session.add_message(user("skill-u", 5));
        session.add_message(tool_call("skill-call", "load", 5, "default::LoAd_SkIlL"));
        session.add_message(tool_result("skill-result", "load", 5));
        session.add_message(assistant("skill-final", 5));
        add_turn(&mut session, "eligible", 10);
        add_turn(&mut session, "recent", 10);

        let plan = plan_with_counter(&session, 50, 1, 0).expect("eligible turn should archive");

        assert_eq!(
            plan.message_ids_to_archive,
            vec!["skill-u", "skill-call", "skill-result", "skill-final"]
        );
        assert_eq!(
            plan.oldest_retained_user_message_id.as_deref(),
            Some("eligible-u")
        );
    }
}
