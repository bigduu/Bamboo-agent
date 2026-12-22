use crate::llm_summarizer::{LlmSummarizer, SummaryRequestBudget};
use crate::runtime::config::AgentLoopConfig;
use crate::runtime::context_compaction::{
    AutomaticMessageSummaryAttempt, AutomaticMessageSummaryNoProgress, BackgroundSummaryPoll,
    CompactionPhase, ContextCompaction, AUTOMATIC_MESSAGE_SUMMARY_DEADLINE,
};
use crate::runtime::runner::session_setup::prompt_envelope::{
    build_active_workflow_context_block, build_external_memory_context_block,
    build_history_boundary_reservation_context_block, build_plan_mode_context_block,
    build_plan_runtime_context_block, build_project_resources_context_block,
    build_task_list_context_block,
};
use bamboo_agent_core::tools::ToolSchema;
use bamboo_agent_core::{
    AgentError, AgentEvent, CompressionTriggerType, ContextBlock, Message, MessagePart, Role,
    Session, ToolResult,
};
use bamboo_compression::retrieval_window::{
    apply_retrieval_window_plan_with_event_id, build_automatic_retrieval_window_plan,
};
use bamboo_compression::{
    active_messages_for_budget, apply_compression_plan,
    build_forced_compression_candidate_plan_with_input_costs,
    build_message_summary_candidate_plan_with_input_costs,
    build_retrieval_window_candidate_plan_with_token_accounting,
    build_retrieval_window_full_archive_plan_with_token_accounting,
    estimate_context_compression_exposure_with_fixed_tokens,
    estimate_prompt_cache_savings_with_fixed_tokens, finalize_compression_candidate_plan,
    prepare_hybrid_context_with_fixed_tokens, BudgetError, CompressionPlan, CompressionPlanError,
    PreparedContext, RetrievalWindowPlanError, RetrievalWindowPolicy,
    RetrievalWindowTokenAccounting, TiktokenTokenCounter, TokenBudget, TokenCounter,
};
use bamboo_config::{
    ContextManagementConfig, ContextManagementFallbackStrategy, ContextManagementStrategy,
};
use bamboo_domain::{
    AgentHookPoint, AgentRuntimeState, ContextBlockType, HookPayload, ModelContextResetReason,
    ResponseOccurrence, RetrievalWindowCheckpointOutcome, TokenUsageBreakdown,
    MAX_MODEL_CONTEXT_EVENTS, MAX_MODEL_CONTEXT_RENDERED_BYTES,
};
use bamboo_llm::provider::{queued_identity_for, queued_snapshot_for, QueuedRouteIdentity};
use bamboo_llm::LLMProvider;
use base64::Engine as _;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::super::prompt_context::{
    strip_existing_env_context, strip_existing_skill_context, strip_existing_tool_guide_context,
};
use super::stream_execution::ProjectionContextHashes;

use crate::runtime::context_compaction::recovery::{
    Dispatch, Pressure, Reason, Recovery, RecoveryAction,
};
mod background_summary;
mod logging;
mod ocr_cache;
mod summary_recovery;
pub(super) mod tool_output_pruning;
mod transforms;

const FORCE_CONTEXT_COMPRESSION_PERCENT: f64 = 98.0;
const MODEL_CONTEXT_RETENTION_PERCENT: u32 = 25;
const MAX_PROJECTED_REQUEST_REFIT_PASSES: usize = 3;
const MAX_RETRIEVAL_WINDOW_CHECKPOINT_REBASE_RETRIES: usize = 2;
// Match Codex's coarse image estimate: 7,373 model-visible bytes at four
// bytes/token. Original-detail inline images use 32px patches; references
// without known dimensions use its maximum patch estimate. These are budgeting
// estimates, not billing data.
const RESIZED_IMAGE_TOKEN_ESTIMATE: u32 = 1_844;
const ORIGINAL_IMAGE_MAX_PATCHES: u32 = 10_000;
const ORIGINAL_IMAGE_PATCH_SIZE: usize = 32;
const MAX_INLINE_IMAGE_HEADER_BASE64_BYTES: usize = 256 * 1024;
const LAST_MANUAL_ARCHIVE_OCCURRENCE_KEY: &str =
    "context_management.last_manual_archive_occurrence.v1";
const MANUAL_ARCHIVE_REJECTIONS_KEY: &str = "context_management.manual_archive_rejections.v1";
const MAX_MANUAL_ARCHIVE_REJECTIONS: usize = 64;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct ManualArchiveRejection {
    occurrence: ResponseOccurrence,
    reason: String,
}

fn manual_archive_rejections(session: &Session) -> Vec<ManualArchiveRejection> {
    session
        .metadata
        .get(MANUAL_ARCHIVE_REJECTIONS_KEY)
        .and_then(|value| serde_json::from_str(value).ok())
        .unwrap_or_default()
}

/// Session-metadata key holding the last emitted context-pressure level, so
/// `ContextPressureNotification` is deduplicated across rounds on a per-level-
/// transition basis (mirrors the prefix-drift `session.metadata` key style).
const LAST_PRESSURE_LEVEL_KEY: &str = "context_pressure_last_level";

fn pending_manual_archive_request(session: &Session) -> Option<ResponseOccurrence> {
    let last_consumed = session
        .metadata
        .get(LAST_MANUAL_ARCHIVE_OCCURRENCE_KEY)
        .and_then(|value| serde_json::from_str::<ResponseOccurrence>(value).ok());
    let mut current_batch = HashMap::new();
    let mut latest_completed = None;

    // A manual request belongs to the current user-anchored turn. Each
    // assistant message starts a new result-correlation batch: provider call
    // IDs may be reused in later rounds, including by a different tool, so a
    // result must never match an older assistant batch merely by ID.
    let tail_start = session
        .messages
        .iter()
        .rposition(|message| message.role == Role::User)
        .map_or(0, |index| index + 1);
    for message in &session.messages[tail_start..] {
        match message.role {
            Role::Assistant => {
                current_batch.clear();
                for call in message.tool_calls.iter().flatten() {
                    current_batch.insert(
                        call.id.clone(),
                        bamboo_domain::canonical_tool_name(&call.function.name)
                            == "archive_context",
                    );
                }
            }
            Role::Tool => {
                let Some(call_id) = message.tool_call_id.as_deref() else {
                    continue;
                };
                let Some(is_archive_context) = current_batch.remove(call_id) else {
                    continue;
                };
                if is_archive_context {
                    latest_completed = Some((
                        ResponseOccurrence {
                            tool_call_id: call_id.to_string(),
                            tool_result_message_id: message.id.clone(),
                            permission_generation: None,
                        },
                        message.tool_success != Some(false),
                    ));
                }
            }
            Role::User | Role::System => {}
        }
    }
    // The newest completed request is the ordering fence. If it is already
    // consumed, every older request in this turn is older than the durable
    // fence and must not be replayed.
    latest_completed.and_then(|(occurrence, successful)| {
        (successful && last_consumed.as_ref() != Some(&occurrence)).then_some(occurrence)
    })
}

fn mark_manual_archive_request_consumed(
    session: &mut Session,
    request: &ResponseOccurrence,
) -> Result<(), AgentError> {
    let serialized = serde_json::to_string(request).map_err(|error| {
        AgentError::Budget(format!(
            "failed to serialize archive_context occurrence marker: {error}"
        ))
    })?;
    session
        .metadata
        .insert(LAST_MANUAL_ARCHIVE_OCCURRENCE_KEY.to_string(), serialized);
    Ok(())
}

fn surface_manual_archive_rejection(
    session: &mut Session,
    request: &ResponseOccurrence,
    reason: &str,
) -> Result<(), AgentError> {
    let Some(result) = session.messages.iter_mut().find(|message| {
        message.id == request.tool_result_message_id
            && message.tool_call_id.as_deref() == Some(request.tool_call_id.as_str())
            && message.role == Role::Tool
    }) else {
        return Err(AgentError::Budget(format!(
            "archive_context result occurrence {} is missing; request remains retryable",
            request.tool_result_message_id
        )));
    };
    result.tool_success = Some(false);
    result.content = format!("archive_context rejected: {reason}");
    let mut rejections = manual_archive_rejections(session);
    rejections.retain(|rejection| rejection.occurrence != *request);
    rejections.push(ManualArchiveRejection {
        occurrence: request.clone(),
        reason: reason.to_string(),
    });
    if rejections.len() > MAX_MANUAL_ARCHIVE_REJECTIONS {
        rejections.drain(..rejections.len() - MAX_MANUAL_ARCHIVE_REJECTIONS);
    }
    let serialized = serde_json::to_string(&rejections).map_err(|error| {
        AgentError::Budget(format!(
            "failed to serialize archive_context rejection ledger: {error}"
        ))
    })?;
    session
        .metadata
        .insert(MANUAL_ARCHIVE_REJECTIONS_KEY.to_string(), serialized);
    Ok(())
}

fn apply_manual_archive_rejection_overlays(
    rejections: &[ManualArchiveRejection],
    messages: &mut [Message],
) {
    for rejection in rejections {
        if let Some(result) = messages.iter_mut().find(|message| {
            message.id == rejection.occurrence.tool_result_message_id
                && message.tool_call_id.as_deref()
                    == Some(rejection.occurrence.tool_call_id.as_str())
                && message.role == Role::Tool
        }) {
            result.tool_success = Some(false);
            result.content = format!("archive_context rejected: {}", rejection.reason);
        }
    }
}

async fn emit_manual_archive_rejection_correction(
    event_tx: Option<&mpsc::Sender<AgentEvent>>,
    request: &ResponseOccurrence,
    reason: &str,
) {
    let Some(tx) = event_tx else { return };
    let _ = tx
        .send(AgentEvent::ToolComplete {
            tool_call_id: request.tool_call_id.clone(),
            result: ToolResult::text(false, format!("archive_context rejected: {reason}")),
        })
        .await;
}

fn checkpoint_manual_archive_outcome<'a>(
    session: &'a mut Session,
    config: &'a AgentLoopConfig,
    request: &'a ResponseOccurrence,
    rejection_reason: Option<&'a str>,
    event_tx: Option<&'a mpsc::Sender<AgentEvent>>,
) -> Pin<Box<dyn Future<Output = Result<(), AgentError>> + Send + 'a>> {
    // This path carries multiple complete Session snapshots across persistence
    // awaits. Keep that state on the heap so merely compiling the manual
    // archive branch does not inflate every ordinary agent-run stack frame.
    Box::pin(async move {
        let Some(persistence) = config.persistence.as_ref() else {
            return Err(AgentError::Budget(
            "archive_context requires RuntimeSessionPersistence to durably consume a retrieval-window request"
                .to_string(),
        ));
        };
        let Some(reason) = rejection_reason else {
            let mut candidate_base = session.clone();
            for attempt in 0..=MAX_RETRIEVAL_WINDOW_CHECKPOINT_REBASE_RETRIES {
                if attempt > 0
                    && pending_manual_archive_request(&candidate_base).as_ref() != Some(request)
                {
                    let already_committed = candidate_base
                        .metadata
                        .get(LAST_MANUAL_ARCHIVE_OCCURRENCE_KEY)
                        .and_then(|value| serde_json::from_str::<ResponseOccurrence>(value).ok())
                        .as_ref()
                        == Some(request);
                    *session = candidate_base;
                    if already_committed {
                        return Ok(());
                    }
                    return Err(AgentError::Budget(
                        "archive_context consumption checkpoint observed a newer durable outcome; the stale request was not overwritten"
                            .to_string(),
                    ));
                }

                let expected_base = candidate_base;
                let mut staged = expected_base.clone();
                mark_manual_archive_request_consumed(&mut staged, request)?;
                match persistence
                    .checkpoint_manual_archive_consumption(&expected_base, &mut staged)
                    .await
                    .map_err(|error| {
                        AgentError::Budget(format!(
                            "archive_context outcome checkpoint failed; request remains retryable: {error}"
                        ))
                    })? {
                    RetrievalWindowCheckpointOutcome::Committed => {
                        *session = staged;
                        return Ok(());
                    }
                    RetrievalWindowCheckpointOutcome::Rebased
                        if attempt < MAX_RETRIEVAL_WINDOW_CHECKPOINT_REBASE_RETRIES =>
                    {
                        candidate_base = staged;
                        *session = candidate_base.clone();
                    }
                    RetrievalWindowCheckpointOutcome::Rebased => {
                        *session = staged;
                        return Err(AgentError::Budget(format!(
                            "archive_context consumption checkpoint could not stabilize after {} durable rebase retries",
                            MAX_RETRIEVAL_WINDOW_CHECKPOINT_REBASE_RETRIES
                        )));
                    }
                }
            }

            unreachable!("bounded archive_context consumption checkpoint loop must return")
        };

        let mut candidate_base = session.clone();
        for attempt in 0..=MAX_RETRIEVAL_WINDOW_CHECKPOINT_REBASE_RETRIES {
            if attempt > 0
                && pending_manual_archive_request(&candidate_base).as_ref() != Some(request)
            {
                let already_committed = candidate_base
                    .metadata
                    .get(LAST_MANUAL_ARCHIVE_OCCURRENCE_KEY)
                    .and_then(|value| serde_json::from_str::<ResponseOccurrence>(value).ok())
                    .as_ref()
                    == Some(request)
                    && candidate_base.messages.iter().any(|message| {
                        message.id == request.tool_result_message_id
                            && message.tool_call_id.as_deref()
                                == Some(request.tool_call_id.as_str())
                            && message.tool_success == Some(false)
                            && message.content == format!("archive_context rejected: {reason}")
                    });
                *session = candidate_base;
                if already_committed {
                    emit_manual_archive_rejection_correction(event_tx, request, reason).await;
                    return Ok(());
                }
                return Err(AgentError::Budget(
                "archive_context rejection checkpoint observed a newer durable outcome; the stale request was not overwritten"
                    .to_string(),
            ));
            }

            let expected_base = candidate_base;
            let mut staged = expected_base.clone();
            surface_manual_archive_rejection(&mut staged, request, reason)?;
            mark_manual_archive_request_consumed(&mut staged, request)?;
            staged
                .metadata
                .remove(super::stream_execution::SESSION_RESPONSES_PREVIOUS_RESPONSE_ID_KEY);
            staged.reset_model_context_epoch(ModelContextResetReason::ExplicitHistoryRewrite);
            match persistence
            .checkpoint_manual_archive_rejection(&expected_base, &mut staged)
            .await
            .map_err(|error| {
                AgentError::Budget(format!(
                    "archive_context rejection checkpoint failed; request remains retryable: {error}"
                ))
            })? {
            RetrievalWindowCheckpointOutcome::Committed => {
                *session = staged;
                emit_manual_archive_rejection_correction(event_tx, request, reason).await;
                return Ok(());
            }
            RetrievalWindowCheckpointOutcome::Rebased
                if attempt < MAX_RETRIEVAL_WINDOW_CHECKPOINT_REBASE_RETRIES =>
            {
                candidate_base = staged;
                *session = candidate_base.clone();
            }
            RetrievalWindowCheckpointOutcome::Rebased => {
                *session = staged;
                return Err(AgentError::Budget(format!(
                    "archive_context rejection checkpoint could not stabilize after {} durable rebase retries",
                    MAX_RETRIEVAL_WINDOW_CHECKPOINT_REBASE_RETRIES
                )));
            }
        }
        }

        unreachable!("bounded archive_context rejection checkpoint loop must return")
    })
}

#[derive(Debug)]
pub(super) struct EvidenceCandidate {
    pub context: PreparedContext,
    pub input_ceiling: u32,
}

#[derive(Debug)]
pub(super) struct PreparedRoundContext {
    pub evidence: Option<EvidenceCandidate>,
    pub prepared_context: PreparedContext,
    pub budget: TokenBudget,
}

pub(super) use crate::runtime::context_compaction::recovery::RoundSummaryDeadline;

/// One request can be prepared more than once while checkpoints converge.
#[derive(Default)]
pub(super) struct RoundPreparation {
    pub deadline: RoundSummaryDeadline,
    semantic: bamboo_compression::retrieval_window::SemanticRecovery,
    // Standalone fits and evidence selection need a projection before returning.
    // A normal dispatch can instead fit the very IR it will send.
    pub(super) fit_at_dispatch: bool,
}

impl RoundPreparation {
    pub(super) fn for_request(fit_at_dispatch: bool) -> Self {
        Self {
            fit_at_dispatch,
            ..Self::default()
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct ModelContextLedgerUsage {
    tokens: u32,
    rendered_bytes: usize,
}

fn model_context_ledger_usage(
    session: &Session,
    counter: &dyn TokenCounter,
) -> ModelContextLedgerUsage {
    let Some(state) = session.model_context_state.as_ref() else {
        return ModelContextLedgerUsage::default();
    };
    let messages = state
        .events
        .iter()
        .map(bamboo_domain::ModelContextEvent::render_message)
        .collect::<Vec<_>>();
    ModelContextLedgerUsage {
        tokens: counter.count_messages(&messages),
        rendered_bytes: state.events.iter().fold(0usize, |total, event| {
            total.saturating_add(event.rendered_text.len())
        }),
    }
}

/// Bound superseded ledger history before ordinary message fitting. A single
/// current snapshot is treated as fixed authority and either fits (with the
/// conversation trimmed around it) or fails the final request guard; only
/// historical growth is coalesced automatically into a new prefix epoch.
fn enforce_model_context_ledger_retention(
    session: &mut Session,
    budget: &TokenBudget,
    counter: &dyn TokenCounter,
) -> ModelContextLedgerUsage {
    let Some(state) = session.model_context_state.as_ref() else {
        return ModelContextLedgerUsage::default();
    };
    // Legacy epochs include memory snapshots that the current request will
    // discard. Reset before reserving their tokens for compression or fitting.
    if state
        .events
        .iter()
        .any(|event| event.block_type == ContextBlockType::ExternalMemory)
    {
        session.reset_model_context_epoch(ModelContextResetReason::CacheScopeChanged);
        return ModelContextLedgerUsage::default();
    }

    let usage = model_context_ledger_usage(session, counter);
    let token_limit = budget
        .max_request_input_tokens()
        .saturating_mul(MODEL_CONTEXT_RETENTION_PERCENT)
        / 100;
    let has_superseded_history = state.events.len() > state.baselines.len();
    let retention_exceeded = state.events.len() > MAX_MODEL_CONTEXT_EVENTS
        || usage.rendered_bytes > MAX_MODEL_CONTEXT_RENDERED_BYTES
        || (has_superseded_history && usage.tokens > token_limit);
    if !retention_exceeded {
        return usage;
    }

    tracing::info!(
        session_id = %session.id,
        ledger_events = state.events.len(),
        ledger_tokens = usage.tokens,
        ledger_token_limit = token_limit,
        ledger_rendered_bytes = usage.rendered_bytes,
        ledger_byte_limit = MAX_MODEL_CONTEXT_RENDERED_BYTES,
        "model-context ledger retention limit reached; starting a coalesced prefix epoch"
    );
    session.reset_model_context_epoch(ModelContextResetReason::RetentionLimit);
    ModelContextLedgerUsage::default()
}

fn refit_transformed_context(
    session: &Session,
    config: &AgentLoopConfig,
    previous: PreparedContext,
    budget: &TokenBudget,
    counter: &dyn TokenCounter,
    additional_fixed_tokens: u32,
) -> Result<PreparedContext, AgentError> {
    // Image fallback and attachment resolution may perform I/O or a paid
    // auxiliary model call. Refit the already-transformed candidate rather than
    // rerunning those transforms on every bounded projection pass.
    let mut refit_session = session.clone();
    // A prepared candidate already contains the synthetic summary carrier. Drop
    // that carrier from the bounded subset and let the fitter re-inject the same
    // durable summary exactly once, preserving its summary-token attribution.
    refit_session.messages = previous
        .messages
        .iter()
        .filter(|message| {
            !(matches!(message.role, Role::System)
                && message
                    .content
                    .contains("<!-- CONVERSATION_SUMMARY_START -->"))
        })
        .cloned()
        .collect();

    let mut refitted = fit_context(
        &refit_session,
        config,
        budget,
        counter,
        additional_fixed_tokens,
    )?;
    refitted.truncation_occurred |= previous.truncation_occurred;
    refitted.segments_removed = refitted
        .segments_removed
        .saturating_add(previous.segments_removed);
    refitted.prompt_cached_tool_outputs = refitted
        .prompt_cached_tool_outputs
        .saturating_add(previous.prompt_cached_tool_outputs);
    refitted.prompt_cached_tool_tokens_saved = refitted
        .prompt_cached_tool_tokens_saved
        .saturating_add(previous.prompt_cached_tool_tokens_saved);
    let mut compressed_message_ids = previous.compressed_message_ids;
    for message_id in refitted.compressed_message_ids.drain(..) {
        if !compressed_message_ids.contains(&message_id) {
            compressed_message_ids.push(message_id);
        }
    }
    refitted.compressed_message_ids = compressed_message_ids;
    Ok(refitted)
}

fn fit_context(
    session: &Session,
    config: &AgentLoopConfig,
    budget: &TokenBudget,
    counter: &dyn TokenCounter,
    fixed_tokens: u32,
) -> Result<PreparedContext, AgentError> {
    let result = if tool_output_pruning::enabled(session, config) {
        bamboo_compression::preparation::prepare_hybrid_context_preserving_tool_outputs(
            session,
            budget,
            counter,
            fixed_tokens,
        )
    } else {
        prepare_hybrid_context_with_fixed_tokens(session, budget, counter, fixed_tokens)
    };
    result.map_err(|error| AgentError::Budget(error.to_string()))
}

fn observe_compaction(
    config: &AgentLoopConfig,
    session: &Session,
    manual_snapshot: bool,
    strategy: ContextManagementStrategy,
) -> Option<Arc<ContextCompaction>> {
    let registry = config.context_compactions.as_ref()?;
    let attempt = if manual_snapshot {
        registry.current(&session.id)?
    } else {
        registry.begin(session)
    };
    attempt.select_strategy(strategy);
    Some(attempt)
}

fn publish_compaction_pressure(
    session: &Session,
    event_tx: Option<&mpsc::Sender<AgentEvent>>,
    budget: &TokenBudget,
    estimated_input_tokens: u32,
    usage_percent: f64,
) {
    let (Some(tx), Some(mut pressure)) =
        (event_tx, budget.context_pressure(estimated_input_tokens))
    else {
        return;
    };
    pressure.usage_percent = usage_percent;
    // This display update shares the progress queue and leaves model-call
    // counters intact.
    let mut usage = session.token_usage.clone().unwrap_or_default();
    usage.context_pressure = Some(pressure);
    let _ = tx.try_send(AgentEvent::TokenBudgetUpdated { usage });
}

fn publish_applied_compaction_usage(session: &Session, tx: &mpsc::Sender<AgentEvent>) {
    if let Some(usage) = session
        .token_usage
        .as_ref()
        .filter(|usage| usage.context_pressure.is_some())
    {
        let _ = tx.try_send(AgentEvent::TokenBudgetUpdated {
            usage: usage.clone(),
        });
    }
}

fn summary_trigger_label(trigger: &CompressionTriggerType) -> &'static str {
    match trigger {
        CompressionTriggerType::Auto => "auto",
        CompressionTriggerType::Manual => "manual",
        CompressionTriggerType::CriticalOverflow => "critical",
    }
}

// Progress consumers need the legacy string field, but only an explicit
// history read should return prose. Accept counts and percentages only.
fn summary_receipt(
    messages_summarized: usize,
    tokens_saved: u32,
    usage_before_percent: f64,
    usage_after_percent: f64,
    trigger: &CompressionTriggerType,
) -> AgentEvent {
    AgentEvent::ContextSummarized {
        summary: String::new(),
        messages_summarized,
        tokens_saved,
        usage_before_percent,
        usage_after_percent,
        trigger_type: summary_trigger_label(trigger).to_owned(),
    }
}

fn context_compression_status(phase_label: &str, status: &str) -> AgentEvent {
    AgentEvent::ContextCompressionStatus {
        phase: phase_label.to_owned(),
        status: status.to_owned(),
    }
}

async fn emit_context_compression_status(
    event_tx: Option<&mpsc::Sender<AgentEvent>>,
    phase_label: &str,
    status: &str,
) {
    let Some(tx) = event_tx else {
        return;
    };
    let _ = tx
        .send(context_compression_status(phase_label, status))
        .await;
}

enum SummaryInterruption {
    Cancelled,
    Deadline,
}

async fn await_summary_step<T>(
    step: impl Future<Output = T>,
    cancel: Option<&CancellationToken>,
    deadline: Option<tokio::time::Instant>,
) -> Result<T, SummaryInterruption> {
    tokio::select! {
        biased;
        _ = async {
            match cancel {
                Some(cancel) => cancel.cancelled().await,
                None => std::future::pending().await,
            }
        } => Err(SummaryInterruption::Cancelled),
        _ = async {
            match deadline {
                Some(deadline) => tokio::time::sleep_until(deadline).await,
                None => std::future::pending().await,
            }
        } => Err(SummaryInterruption::Deadline),
        result = step => Ok(result),
    }
}

async fn start_summary_events<'a>(
    event_tx: Option<&'a mpsc::Sender<AgentEvent>>,
    phase_label: &str,
    reserve_terminal: bool,
) -> Option<mpsc::Permit<'a, AgentEvent>> {
    let tx = event_tx?;
    if !reserve_terminal || tx.max_capacity() < 2 {
        emit_context_compression_status(Some(tx), phase_label, "started").await;
        return None;
    }
    // Admit the start and its interruption receipt together. Ordinary
    // progress uses the other slots and cannot fill the reserved one.
    let mut slots = tx.reserve_many(2).await.ok()?;
    slots
        .next()?
        .send(context_compression_status(phase_label, "started"));
    slots.next()
}

// Recognize explicit provider refusals for display only. Never change the
// selected effort or replay an inference on the basis of diagnostic text.
fn summary_reasoning_rejected(error: &BudgetError) -> bool {
    let BudgetError::SummaryGenerationError(detail) = error else {
        return false;
    };
    let lower = detail.to_ascii_lowercase();
    let message = if let Some(reply) = lower
        .find('{')
        .and_then(|i| serde_json::from_str::<serde_json::Value>(&lower[i..]).ok())
    {
        let error = reply.get("error").unwrap_or(&reply);
        if let Some(param) = error.get("param").and_then(|v| v.as_str()) {
            if !matches!(
                param,
                "reasoning_effort"
                    | "reasoning.effort"
                    | "enable_thinking"
                    | "thinking_budget"
                    | "thinking.type"
                    | "thinking.budget_tokens"
                    | "output_config.effort"
                    | "generationconfig.thinkingconfig.thinkinglevel"
                    | "generationconfig.thinkingconfig.thinkingbudget"
            ) {
                return false;
            }
            if matches!(
                error.get("code").and_then(|v| v.as_str()),
                Some("unsupported_value" | "invalid_value" | "unsupported_parameter")
            ) {
                return true;
            }
        }
        error
            .get("message")
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .to_owned()
    } else {
        lower
    };
    [
        "reasoning effort",
        "reasoning_effort",
        "reasoning.effort",
        "enable_thinking",
        "thinking_budget",
        "thinking.type",
        "thinking.budget_tokens",
        "output_config.effort",
        "thinkingconfig.thinkinglevel",
        "thinkingconfig.thinkingbudget",
    ]
    .iter()
    .any(|name| message.contains(name))
        && [
            "unsupported",
            "not support",
            "not allowed",
            "invalid value",
            "unknown parameter",
        ]
        .iter()
        .any(|reason| message.contains(reason))
}

fn finish_interrupted_summary(
    round_deadline: &RoundSummaryDeadline,
    timing: &logging::SummaryTiming,
    activity: Option<&ContextCompaction>,
    event_tx: Option<&mpsc::Sender<AgentEvent>>,
    phase_label: &str,
    terminal: Option<mpsc::Permit<'_, AgentEvent>>,
    interruption: SummaryInterruption,
) -> Result<bool, AgentError> {
    let (status, result) = match interruption {
        SummaryInterruption::Cancelled => ("cancelled", Err(AgentError::Cancelled)),
        SummaryInterruption::Deadline => ("failed_summary_deadline", Ok(false)),
    };
    if matches!(interruption, SummaryInterruption::Deadline) {
        round_deadline.protect_after_timeout();
    }
    timing.interrupted(phase_label, status);
    if let Some(activity) = activity {
        if matches!(interruption, SummaryInterruption::Deadline) {
            activity.timed_out(
                &timing.current_stage(),
                timing.elapsed_ms(),
                Some(round_deadline),
            );
        }
        activity.record_outcome(match interruption {
            SummaryInterruption::Deadline => "timed_out",
            SummaryInterruption::Cancelled => "cancelled",
        });
    }
    send_summary_terminal_status(event_tx, phase_label, terminal, status);
    result
}

fn send_summary_terminal_status(
    event_tx: Option<&mpsc::Sender<AgentEvent>>,
    phase_label: &str,
    terminal: Option<mpsc::Permit<'_, AgentEvent>>,
    status: &str,
) {
    let event = context_compression_status(phase_label, status);
    if let Some(terminal) = terminal {
        terminal.send(event);
    } else if let Some(tx) = event_tx {
        let _ = tx.try_send(event);
    }
}

async fn emit_summary_terminal_status(
    event_tx: Option<&mpsc::Sender<AgentEvent>>,
    phase_label: &str,
    terminal: Option<mpsc::Permit<'_, AgentEvent>>,
    status: &str,
    nonblocking: bool,
) {
    if nonblocking {
        send_summary_terminal_status(event_tx, phase_label, terminal, status);
    } else {
        drop(terminal);
        emit_context_compression_status(event_tx, phase_label, status).await;
    }
}

fn start_round_summary_deadline(
    automatic: bool,
    round_deadline: &RoundSummaryDeadline,
) -> Option<tokio::time::Instant> {
    automatic.then(|| {
        *round_deadline
            .deadline
            .get_or_init(|| tokio::time::Instant::now() + AUTOMATIC_MESSAGE_SUMMARY_DEADLINE)
    })
}

fn summary_interruption(
    cancel: Option<&CancellationToken>,
    deadline: Option<tokio::time::Instant>,
) -> Option<SummaryInterruption> {
    if cancel.is_some_and(CancellationToken::is_cancelled) {
        Some(SummaryInterruption::Cancelled)
    } else if deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline) {
        Some(SummaryInterruption::Deadline)
    } else {
        None
    }
}

pub(super) fn effective_context_pressure_strategy(
    session: &Session,
    context_management: &ContextManagementConfig,
) -> ContextManagementStrategy {
    if context_management.strategy.archives_exact_history()
        && context_management.retrieval_window.fallback_strategy
            == ContextManagementFallbackStrategy::Summary
        && session.conversation_summary.is_some()
        && !session.can_retain_summary_for_retrieval()
    {
        ContextManagementStrategy::Summary
    } else {
        context_management.strategy
    }
}

fn emit_context_pressure_notification(
    session: &mut Session,
    event_tx: Option<&mpsc::Sender<AgentEvent>>,
    strategy: ContextManagementStrategy,
) {
    let Some(tx) = event_tx else { return };
    let Some(usage) = session.token_usage.as_ref() else {
        return;
    };
    let denominator = if usage.max_context_tokens > 0 {
        usage.max_context_tokens
    } else {
        usage.budget_limit
    };
    if denominator == 0 {
        return;
    }

    let pct = (usage.total_tokens as f64 / denominator as f64) * 100.0;
    // `usage`'s immutable borrow ends here; the metadata mutations below need it.

    let level = if pct >= 90.0 {
        "critical"
    } else if pct >= 70.0 {
        "warning"
    } else {
        // Pressure dropped below the warning threshold: clear the stored level so
        // that re-entering pressure later re-notifies. Dedup is per level
        // transition, not once-forever.
        session.metadata.remove(LAST_PRESSURE_LEVEL_KEY);
        return;
    };
    let message = match (strategy, level) {
        (ContextManagementStrategy::RetrievalWindow | ContextManagementStrategy::StateFirst, _)
            if bamboo_tools::tools::exec_command::evaluation::enabled() => format!(
                "Context window filling up (~{pct:.0}%). Use session_history_current to recover earlier commands and results from this request before repeating work."
            ),
        (ContextManagementStrategy::RetrievalWindow | ContextManagementStrategy::StateFirst, "critical") => format!(
            "Context window is critically full (~{pct:.0}%). Retrieval-window archival is \
             imminent: older complete turns will be archived exactly and remain recoverable \
             through session_history_current. Use memory session_replace for concise live decisions, \
             paths, progress, and blockers. Do not copy raw transcript into \
             durable memory."
        ),
        (ContextManagementStrategy::RetrievalWindow | ContextManagementStrategy::StateFirst, _) => format!(
            "Context window filling up (~{pct:.0}%). Retrieval-window management will archive \
             older complete turns exactly; recover them through session_history_current. Use \
             memory session_replace for concise live decisions, paths, progress, and blockers. Do not \
             copy raw transcript into durable memory."
        ),
        (ContextManagementStrategy::Summary, "critical") => format!(
            "Context window is critically full (~{pct:.0}%). Auto-compression is imminent. \
             Consider using compact_context to compress on your terms."
        ),
        (ContextManagementStrategy::Summary, _) => format!(
            "Context window filling up (~{pct:.0}%). Consider using compact_context \
             to compress older conversation history before auto-compression triggers."
        ),
        (ContextManagementStrategy::MessageSummary, _) => format!(
            "Context window filling up (~{pct:.0}%). Message-summary compression will summarize \
             historical user and assistant text and discard completed tool context. Use \
             compact_context to request this at a task boundary."
        ),
    };

    let strategy_label = match strategy {
        ContextManagementStrategy::Summary => "summary",
        ContextManagementStrategy::MessageSummary => "message_summary",
        ContextManagementStrategy::RetrievalWindow => "retrieval_window",
        ContextManagementStrategy::StateFirst => "state_first",
    };
    let dedup_key = format!("{strategy_label}:{level}");
    if session
        .metadata
        .get(LAST_PRESSURE_LEVEL_KEY)
        .map(String::as_str)
        == Some(dedup_key.as_str())
    {
        return;
    }
    session
        .metadata
        .insert(LAST_PRESSURE_LEVEL_KEY.to_string(), dedup_key);

    let _ = tx.try_send(AgentEvent::ContextPressureNotification {
        percent: pct,
        level: level.to_string(),
        message,
    });
}

type DegradationStripFn = fn(&str) -> String;
type DegradationLevel = (&'static str, DegradationStripFn);

// External memory and task list no longer live in the system message (they ride
// volatile blocks built from session state/field), so they are not strippable
// here — overflow sheds them via conversation/tail compression instead.
const DEGRADATION_LEVELS: &[DegradationLevel] = &[
    ("tool_guide", strip_existing_tool_guide_context),
    ("skill_context", strip_existing_skill_context),
    ("env_context", strip_existing_env_context),
];

fn degrade_prompt_context_sections_for_overflow(session: &mut Session) -> Option<&'static str> {
    let system_message = session
        .messages
        .iter_mut()
        .find(|message| matches!(message.role, Role::System))?;

    for &(label, strip_fn) in DEGRADATION_LEVELS {
        let stripped = strip_fn(&system_message.content);
        if stripped != system_message.content {
            system_message.content = stripped;
            return Some(label);
        }
    }

    None
}

async fn checkpoint_retrieval_overflow_prompt_degradation(
    session: &mut Session,
    config: &AgentLoopConfig,
) -> Result<Vec<&'static str>, AgentError> {
    let mut candidate_base = session.clone();
    let mut observed_sections = Vec::new();

    for attempt in 0..=MAX_RETRIEVAL_WINDOW_CHECKPOINT_REBASE_RETRIES {
        let expected_base = candidate_base;
        let mut staged = expected_base.clone();
        let mut changed = false;
        while let Some(section) = degrade_prompt_context_sections_for_overflow(&mut staged) {
            changed = true;
            if !observed_sections.contains(&section) {
                observed_sections.push(section);
            }
        }
        if !changed {
            *session = staged;
            return Ok(observed_sections);
        }

        // Prompt degradation rewrites provider-visible history even when forced
        // archival later proves unnecessary. Fence every native replay lane at
        // the same durable compare-and-rewrite checkpoint so an append-safe
        // transcript merge cannot silently restore the old System message.
        staged
            .metadata
            .remove(super::stream_execution::SESSION_RESPONSES_PREVIOUS_RESPONSE_ID_KEY);
        staged.reset_model_context_epoch(ModelContextResetReason::ExplicitHistoryRewrite);

        let Some(persistence) = config.persistence.as_ref() else {
            return Err(AgentError::Budget(
                "retrieval-window overflow recovery requires RuntimeSessionPersistence to durably checkpoint prompt degradation before archive planning"
                    .to_string(),
            ));
        };
        match persistence
            .checkpoint_prompt_rewrite(&expected_base, &mut staged)
            .await
            .map_err(|error| {
                AgentError::Budget(format!(
                    "retrieval-window prompt degradation checkpoint failed; overflow recovery remains retryable: {error}"
                ))
            })? {
            RetrievalWindowCheckpointOutcome::Committed => {
                *session = staged;
                return Ok(observed_sections);
            }
            RetrievalWindowCheckpointOutcome::Rebased
                if attempt < MAX_RETRIEVAL_WINDOW_CHECKPOINT_REBASE_RETRIES =>
            {
                candidate_base = staged;
            }
            RetrievalWindowCheckpointOutcome::Rebased => {
                return Err(AgentError::Budget(format!(
                    "retrieval-window prompt degradation could not stabilize after {} durable rebase retries",
                    MAX_RETRIEVAL_WINDOW_CHECKPOINT_REBASE_RETRIES
                )));
            }
        }
    }

    unreachable!("bounded degradation checkpoint loop must return")
}

fn build_compression_context_blocks(
    session: &Session,
    app_data_dir: Option<&std::path::Path>,
) -> Vec<ContextBlock> {
    let mut blocks = Vec::new();
    if let Some(block) = build_active_workflow_context_block(session) {
        blocks.push(block);
    }
    if let Some(block) = build_task_list_context_block(session) {
        blocks.push(block);
    }
    if let Some(block) = build_external_memory_context_block(session) {
        blocks.push(block);
    }
    if let Some(block) = build_project_resources_context_block(session) {
        blocks.push(block);
    }
    // Plan blocks come straight from session state, not reparsed markers.
    if let Some(block) = build_plan_runtime_context_block(session, app_data_dir) {
        blocks.push(block);
    }
    if let Some(block) = build_plan_mode_context_block(session) {
        blocks.push(block);
    }
    blocks
}

fn merge_compression_instructions(
    base: Option<String>,
    hook_contexts: Vec<String>,
) -> Option<String> {
    let hook_contexts = hook_contexts
        .into_iter()
        .map(|text| text.trim().to_string())
        .filter(|text| !text.is_empty())
        .collect::<Vec<_>>();
    if hook_contexts.is_empty() {
        return base;
    }

    let hook_section = format!(
        "## PreCompact Hook Instructions\n\n{}",
        hook_contexts.join("\n\n---\n\n")
    );
    Some(match base {
        Some(base) if !base.trim().is_empty() => format!("{}\n\n{}", base.trim(), hook_section),
        _ => hook_section,
    })
}

fn all_active_prepared_context(
    session: &Session,
    budget: &TokenBudget,
    counter: &dyn TokenCounter,
) -> PreparedContext {
    let messages = active_messages_for_budget(session);
    let system_tokens = messages
        .iter()
        .filter(|message| matches!(message.role, Role::System))
        .fold(0u32, |total, message| {
            total.saturating_add(counter.count_message(message))
        });
    let window_tokens = messages
        .iter()
        .filter(|message| !matches!(message.role, Role::System))
        .fold(0u32, |total, message| {
            total.saturating_add(counter.count_message(message))
        });
    PreparedContext {
        messages,
        token_usage: TokenUsageBreakdown {
            system_tokens,
            summary_tokens: 0,
            window_tokens,
            total_tokens: system_tokens.saturating_add(window_tokens),
            budget_limit: budget.max_request_input_tokens(),
        },
        truncation_occurred: false,
        segments_removed: 0,
        compressed_message_ids: Vec::new(),
        prompt_cached_tool_outputs: 0,
        prompt_cached_tool_tokens_saved: 0,
    }
}

/// Counts the fields a provider may lower from a prepared message. Use this
/// for request projection and refitting in the same units as the dispatch guard.
pub(super) struct ProviderPreparedTokenCounter<'a>(pub(super) &'a dyn TokenCounter);

impl TokenCounter for ProviderPreparedTokenCounter<'_> {
    fn count_message(&self, message: &Message) -> u32 {
        provider_prepared_message_tokens(message, self.0)
    }

    fn count_messages(&self, messages: &[Message]) -> u32 {
        messages.iter().fold(0u32, |total, message| {
            total.saturating_add(self.count_message(message))
        })
    }

    fn count_text(&self, text: &str) -> u32 {
        self.0.count_text(text)
    }
}

fn provider_prepared_message_tokens(message: &Message, counter: &dyn TokenCounter) -> u32 {
    counter
        .count_message(message)
        .saturating_add(provider_message_extra_tokens(message, counter, true))
}

// Both summary planners already count base text and tool protocol fields.
// Only charge the extra fields on rows that survive archive selection.
fn provider_message_extra_tokens(
    message: &Message,
    counter: &dyn TokenCounter,
    native_images: bool,
) -> u32 {
    let mut tokens = 0u32;
    if let Some(reasoning) = message.reasoning.as_deref() {
        tokens = tokens.saturating_add(counter.count_text(reasoning));
    }
    if let Some(signature) = message.reasoning_signature.as_deref() {
        tokens = tokens.saturating_add(counter.count_text(signature));
    }
    if let Some(parts) = message.content_parts.as_deref() {
        // Chat stores the user text in both the legacy field and its first
        // multipart text block. Charge that mirror once and any extra parts
        // separately. Tool results can send the legacy field and all parts.
        let mut mirrored_user_text =
            (message.role == Role::User).then_some(message.content.as_str());
        for part in parts {
            match part {
                MessagePart::Text { text } if mirrored_user_text == Some(text.as_str()) => {
                    mirrored_user_text = None;
                }
                MessagePart::Text { text } => {
                    tokens = tokens.saturating_add(counter.count_text(text));
                }
                MessagePart::ImageUrl { image_url } if native_images => {
                    tokens = tokens.saturating_add(estimate_image_tokens(image_url));
                }
                MessagePart::ImageUrl { .. } => {}
            }
        }
    }
    tokens
}

fn estimate_image_tokens(image_url: &bamboo_domain::ImageUrlRef) -> u32 {
    if image_url.detail.as_deref() == Some("original") {
        estimate_inline_original_image_patches(&image_url.url).unwrap_or(ORIGINAL_IMAGE_MAX_PATCHES)
    } else {
        RESIZED_IMAGE_TOKEN_ESTIMATE
    }
}

fn estimate_inline_original_image_patches(url: &str) -> Option<u32> {
    let (header, encoded) = url.trim().split_once(',')?;
    let mime = header.strip_prefix("data:")?.split(';').next()?;
    if !mime.starts_with("image/")
        || !header
            .split(';')
            .skip(1)
            .any(|part| part.eq_ignore_ascii_case("base64"))
    {
        return None;
    }
    // Image dimensions live in the header for supported formats. Decode only a
    // bounded, four-character-aligned prefix; unusual oversized metadata falls
    // back to the conservative original-image estimate.
    let encoded = encoded.trim();
    let prefix_len = encoded.len().min(MAX_INLINE_IMAGE_HEADER_BASE64_BYTES) / 4 * 4;
    let encoded_prefix = encoded.get(..prefix_len)?;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(encoded_prefix)
        .ok()?;
    estimate_original_image_patches(&bytes)
}

fn estimate_original_image_patches(bytes: &[u8]) -> Option<u32> {
    let size = imagesize::blob_size(bytes).ok()?;
    if size.width == 0 || size.height == 0 {
        return None;
    }
    let patches = size
        .width
        .div_ceil(ORIGINAL_IMAGE_PATCH_SIZE)
        .saturating_mul(size.height.div_ceil(ORIGINAL_IMAGE_PATCH_SIZE));
    Some(patches.min(ORIGINAL_IMAGE_MAX_PATCHES as usize) as u32)
}

struct StoredOriginalImage<'a> {
    message_id: &'a str,
    session_id: &'a str,
    attachment_id: &'a str,
}

async fn summary_provider_input_costs<'a>(
    session: &'a Session,
    config: &AgentLoopConfig,
    llm: &dyn LLMProvider,
    model_name: &str,
    counter: &dyn TokenCounter,
) -> (HashMap<&'a str, u32>, Vec<StoredOriginalImage<'a>>) {
    let active = session
        .messages
        .iter()
        .filter(|message| !message.compressed);
    let native_images = active.clone().any(transforms::has_image_parts)
        && transforms::image_projection(config, llm, model_name)
            .await
            .keeps_native_images();
    let mut costs = HashMap::new();
    let mut stored_originals = Vec::new();
    for message in active {
        let id = message.id.as_str();
        let extra_tokens = provider_message_extra_tokens(message, counter, native_images);
        if extra_tokens == 0 {
            continue;
        }
        costs.insert(id, extra_tokens);
        if !native_images || config.attachment_reader.is_none() {
            continue;
        }
        for part in message.content_parts.iter().flatten() {
            let MessagePart::ImageUrl { image_url } = part else {
                continue;
            };
            if image_url.detail.as_deref() != Some("original") {
                continue;
            }
            if let Some((session_id, attachment_id)) =
                super::super::image_fallback::parse_bamboo_attachment_url(&image_url.url)
            {
                stored_originals.push(StoredOriginalImage {
                    message_id: id,
                    session_id,
                    attachment_id,
                });
            }
        }
    }
    (costs, stored_originals)
}

pub(super) fn late_bound_tool_schema_reserve(
    session: &Session,
    tool_schemas: &[ToolSchema],
    projected: &super::stream_execution::ProjectedRequestUsage,
    counter: &dyn TokenCounter,
) -> Result<u32, AgentError> {
    if projected.tool_schema_late_bound_segment_count == 0 {
        return Ok(0);
    }
    let effective = super::stream_execution::effective_tool_schemas(session, tool_schemas);
    let serialized = serde_json::to_string(effective.as_ref()).map_err(|error| {
        AgentError::Budget(format!(
            "retrieval-window could not serialize late-bound effective tool schemas: {error}"
        ))
    })?;
    Ok(counter
        .count_text(&serialized)
        .saturating_add((effective.len() as u32).saturating_mul(4)))
}

struct RetrievalWindowAccountingFrame {
    accounting: RetrievalWindowTokenAccounting,
    active_tokens_without_boundary: u32,
    current_projected_tokens: u32,
    current_ledger_rendered_bytes: usize,
    #[cfg(test)]
    existing_history_boundary_tokens: u32,
    #[cfg(test)]
    fixed_prompt_tokens_before_boundary_reserve: u32,
    #[cfg(test)]
    history_boundary_reserve_tokens: u32,
}

impl RetrievalWindowAccountingFrame {
    fn planning_failure(
        &self,
        error: &RetrievalWindowPlanError,
        session: &Session,
        input_limit: u32,
    ) -> String {
        let (protected, incomplete) = match error {
            RetrievalWindowPlanError::NothingToArchive {
                protected_active_tokens,
                incomplete_protocol_group_count,
                ..
            }
            | RetrievalWindowPlanError::ProtectedContentExceedsTarget {
                protected_active_tokens,
                incomplete_protocol_group_count,
                ..
            } => (*protected_active_tokens, *incomplete_protocol_group_count),
            _ => return error.to_string(),
        };

        // Only report aggregate provider costs. The originating request stays
        // protected even if a runtime continuation is the newest User row.
        let active = session.messages.iter().filter(|m| !m.compressed);
        let cost = |m: &Message| self.accounting.provider_message_tokens[&m.id];
        let system_tokens: u32 = active
            .clone()
            .filter(|m| m.role == Role::System)
            .map(cost)
            .sum();
        let request_tokens = active
            .clone()
            .rfind(|m| bamboo_domain::is_new_user_request(m))
            .or_else(|| active.rev().find(|m| m.role == Role::User))
            .map_or(0, cost);
        let other_protected_tokens = protected
            .saturating_sub(system_tokens)
            .saturating_sub(request_tokens);
        let fixed = self.accounting.fixed_prompt_tokens;
        let guidance = if incomplete > 0 {
            "Resolve unfinished or inconsistent tool exchanges before archiving, or start a new session."
        } else if fixed.saturating_add(system_tokens) >= protected.saturating_sub(system_tokens) {
            "Reduce system instructions or enabled tools, or use a model with a larger input limit."
        } else if request_tokens >= other_protected_tokens {
            "Shorten the current request or split its attachments across smaller requests in a new session."
        } else {
            "Start a new session with less retained context, or use a model with a larger input limit."
        };
        format!(
            "{error}. {guidance} Planning costs (request_tokens={request_tokens}, system_tokens={system_tokens}, \
             other_protected_tokens={other_protected_tokens}, fixed_tokens={fixed}, input_limit={input_limit})"
        )
    }
}

struct RetrievalWindowPreflight {
    active_tokens: u32,
    ledger_rendered_bytes: usize,
    history_slice_callable: bool,
}

enum RetrievalWindowPreparationOutcome {
    Archived(PreparedContext),
    NotNeeded,
    Deferred,
}

fn retrieval_trigger_label(trigger_type: &CompressionTriggerType) -> &'static str {
    match trigger_type {
        CompressionTriggerType::Auto => "auto",
        CompressionTriggerType::Manual => "manual",
        CompressionTriggerType::CriticalOverflow => "critical_overflow",
    }
}

#[allow(clippy::too_many_arguments)]
async fn retrieval_window_preflight(
    session: &Session,
    config: &AgentLoopConfig,
    model_name: &str,
    tool_schemas: &[ToolSchema],
    llm: &Arc<dyn LLMProvider>,
    budget: &TokenBudget,
    counter: &dyn TokenCounter,
) -> Result<RetrievalWindowPreflight, AgentError> {
    // This mutation-free, no-model-call gate runs before capability validation.
    // Native images use the same coarse estimate as candidate accounting so
    // their presence alone does not force an archive below the trigger.
    let prepared = all_active_prepared_context(session, budget, counter);
    let projected = super::stream_execution::project_request_usage(
        session,
        &prepared,
        config,
        tool_schemas,
        model_name,
        llm,
    )
    .await?;
    let late_bound_tool_tokens =
        late_bound_tool_schema_reserve(session, tool_schemas, &projected, counter)?;
    Ok(RetrievalWindowPreflight {
        active_tokens: projected
            .input_tokens
            .saturating_add(late_bound_tool_tokens),
        ledger_rendered_bytes: projected.ledger_rendered_bytes,
        history_slice_callable: projected.history_slice_callable,
    })
}

// Both planners stage a compression epoch reset. Its first snapshot per
// type is revision one with no predecessor, even for a replaced boundary.
// Reserve full epoch and sequence widths and alternate letters and digits
// to avoid the multi-digit tokens produced by zero padding.
fn snapshot_reservation(counter: &dyn TokenCounter, block: &ContextBlock) -> u32 {
    let snapshot = bamboo_domain::render_model_context_snapshot(
        &format!("ctx_{}", "a0".repeat(32)),
        u64::MAX,
        u64::MAX,
        block,
        1,
        None,
    );
    counter.count_message(&Message::user(snapshot))
}

// Removing earlier visible users can materialize a source card, or expand
// an existing one, even when the fixed system prompt has not changed.
// The retrieval planner protects the latest user. Model the largest eligible
// removal without copying a transcript or introducing another provider call.
fn source_snapshot_growth(
    counter: &dyn TokenCounter,
    session: &Session,
    visible: &[Message],
) -> u32 {
    let Some(last) = visible.iter().rposition(|row| row.role == Role::User) else {
        return 0;
    };
    if !visible[..last].iter().any(|row| row.role == Role::User) {
        return 0;
    }
    let sources = |rows: &[Message], reader| {
        super::continuity::user_sources(
            session,
            ContextManagementStrategy::StateFirst,
            reader,
            rows,
        )
    };
    let Some(after) = sources(&visible[last..], true) else {
        return 0;
    };
    let before = sources(visible, true);
    if before.as_ref().is_some_and(|b| b.content == after.content) {
        return 0;
    }
    // A reader might only become available after reset. Subtract only the
    // content already present even without its instructions.
    let existing = sources(visible, false).map_or(0, |b| {
        let snapshot = bamboo_domain::render_model_context_snapshot("ctx_", 0, 0, &b, 1, None);
        counter.count_message(&Message::user(snapshot))
    });
    snapshot_reservation(counter, &after).saturating_sub(existing)
}

#[allow(clippy::too_many_arguments)]
async fn build_retrieval_window_accounting_frame(
    session: &Session,
    config: &AgentLoopConfig,
    model_name: &str,
    session_id: &str,
    tool_schemas: &[ToolSchema],
    llm: &Arc<dyn LLMProvider>,
    budget: &TokenBudget,
    counter: &dyn TokenCounter,
) -> Result<RetrievalWindowAccountingFrame, AgentError> {
    let active_messages = active_messages_for_budget(session);
    let mut active_ids = HashSet::new();
    for message in &active_messages {
        if message.id.is_empty() || !active_ids.insert(message.id.clone()) {
            return Err(AgentError::Budget(format!(
                "retrieval-window requires unique non-empty active message IDs (invalid ID: {:?})",
                message.id
            )));
        }
    }

    let mut prepared = all_active_prepared_context(session, budget, counter);
    transforms::apply_message_transforms(config, &mut prepared, llm, session_id, model_name)
        .await?;

    let mut transformed_by_id = BTreeMap::new();
    for message in &prepared.messages {
        if !active_ids.contains(&message.id) {
            continue;
        }
        if transformed_by_id
            .insert(message.id.clone(), message)
            .is_some()
        {
            return Err(AgentError::Budget(format!(
                "retrieval-window provider preparation duplicated active message ID {}",
                message.id
            )));
        }
    }

    let mut provider_message_tokens = BTreeMap::new();
    let mut provider_message_token_total = 0u32;
    for message in &active_messages {
        let tokens = match transformed_by_id.get(&message.id) {
            Some(prepared_message) => provider_prepared_message_tokens(prepared_message, counter),
            // Tool-chain normalization may remove an orphan result. It is not
            // provider-visible in this accounting frame, so its complete
            // provider cost is exactly zero.
            None => 0,
        };
        provider_message_token_total = provider_message_token_total.saturating_add(tokens);
        provider_message_tokens.insert(message.id.clone(), tokens);
    }

    let current_projected = super::stream_execution::project_request_usage(
        session,
        &prepared,
        config,
        tool_schemas,
        model_name,
        llm,
    )
    .await?;

    // A committed retrieval boundary resets both the model-context ledger and
    // provider-native replay lane. Plan against that exact post-reset request;
    // otherwise replayable reasoning/tool-search payloads are misclassified as
    // permanently fixed prompt cost even though the boundary removes them.
    // Keep the second shadow session off the async state machine's stack. A
    // `Session` is intentionally rich, and retaining an inline clone across
    // the projection await can overflow callers with otherwise ordinary test
    // thread stacks.
    let mut post_boundary_session = Box::new(session.clone());
    post_boundary_session.reset_model_context_epoch(ModelContextResetReason::Compression);
    post_boundary_session
        .metadata
        .remove(super::stream_execution::SESSION_RESPONSES_PREVIOUS_RESPONSE_ID_KEY);
    let post_boundary_projected = super::stream_execution::project_request_usage(
        &post_boundary_session,
        &prepared,
        config,
        tool_schemas,
        model_name,
        llm,
    )
    .await?;
    // Isolated invocations cannot fall back to peer history or discovery.
    // Recheck the actual post-reset wire on every optimistic checkpoint retry.
    if bamboo_tools::tools::exec_command::evaluation::enabled()
        && (!current_projected.history_slice_callable
            || !post_boundary_projected.history_slice_callable)
    {
        return Err(AgentError::Budget(
            "retrieval-window requires a callable session_history_current read_slice on the isolated request".into(),
        ));
    }
    if post_boundary_projected.ledger_rendered_bytes > MAX_MODEL_CONTEXT_RENDERED_BYTES {
        return Err(AgentError::Budget(format!(
            "retrieval-window post-boundary accounting projection exceeds model-context ledger byte limit: ledger_bytes={}, ledger_byte_limit={MAX_MODEL_CONTEXT_RENDERED_BYTES}",
            post_boundary_projected.ledger_rendered_bytes
        )));
    }

    let current_late_bound_tool_tokens =
        late_bound_tool_schema_reserve(session, tool_schemas, &current_projected, counter)?;
    let post_boundary_late_bound_tool_tokens = late_bound_tool_schema_reserve(
        &post_boundary_session,
        tool_schemas,
        &post_boundary_projected,
        counter,
    )?;
    let current_projected_tokens = current_projected
        .input_tokens
        .saturating_add(current_late_bound_tool_tokens);
    let post_boundary_projected_tokens = post_boundary_projected
        .input_tokens
        .saturating_add(post_boundary_late_bound_tool_tokens);
    let boundary_reclaimable_tokens =
        current_projected_tokens.saturating_sub(post_boundary_projected_tokens);
    let fixed_without_boundary = post_boundary_projected
        .input_tokens
        .saturating_sub(post_boundary_projected.prepared_message_input_tokens)
        .saturating_add(post_boundary_late_bound_tool_tokens);
    let boundary_reserve =
        snapshot_reservation(counter, &build_history_boundary_reservation_context_block());
    let source_growth =
        if config.context_management.strategy == ContextManagementStrategy::StateFirst {
            source_snapshot_growth(counter, session, &prepared.messages)
        } else {
            0
        };
    // The post-reset projection already contains the current HistoryBoundary
    // on every archive after the first. Reserve only enough to grow that
    // replacement snapshot to the maximum-width form; adding the whole block
    // again would double-count it and could archive an extra complete turn.
    let boundary_reserve_increment =
        boundary_reserve.saturating_sub(post_boundary_projected.history_boundary_input_tokens);
    let active_tokens_without_boundary = fixed_without_boundary
        .saturating_add(provider_message_token_total)
        .saturating_add(boundary_reclaimable_tokens);
    let accounting = RetrievalWindowTokenAccounting {
        fixed_prompt_tokens: fixed_without_boundary
            .saturating_add(boundary_reserve_increment)
            .saturating_add(source_growth),
        boundary_reclaimable_tokens,
        provider_message_tokens,
    };

    Ok(RetrievalWindowAccountingFrame {
        accounting,
        active_tokens_without_boundary,
        current_projected_tokens,
        current_ledger_rendered_bytes: current_projected.ledger_rendered_bytes,
        #[cfg(test)]
        existing_history_boundary_tokens: post_boundary_projected.history_boundary_input_tokens,
        #[cfg(test)]
        fixed_prompt_tokens_before_boundary_reserve: fixed_without_boundary,
        #[cfg(test)]
        history_boundary_reserve_tokens: boundary_reserve,
    })
}

async fn archived_evidence_candidate(
    round: &RoundPreparation,
    session: &Session,
    prepared: &PreparedContext,
    projected: &super::stream_execution::ProjectedRequestUsage,
    config: &AgentLoopConfig,
    budget: &TokenBudget,
    counter: &dyn TokenCounter,
) -> Option<EvidenceCandidate> {
    config
        .context_management
        .retrieval_window
        .adaptive_remaining_rounds?;
    if config.context_management.strategy == ContextManagementStrategy::StateFirst
        || !projected.history_slice_callable
        || config.interrupted_resume_context
        || session
            .metadata
            .contains_key(super::stream_execution::SESSION_RESPONSES_PREVIOUS_RESPONSE_ID_KEY)
    {
        return None;
    }
    let input_ceiling = retrieval_window_trigger_tokens(config, budget)
        .saturating_sub(1)
        .min(budget.max_request_input_tokens())
        .min(
            projected
                .input_tokens
                .saturating_add((budget.max_request_input_tokens() / 10).min(512)),
        );
    let allowance = input_ceiling.saturating_sub(projected.input_tokens);
    let context = if config.context_management.retrieval_window.semantic_recovery {
        round
            .semantic
            .recover(session, prepared, allowance, counter)
            .await
            .ok()
            .flatten()
    } else {
        bamboo_compression::retrieval_window::recover_archived_turn(
            session, prepared, allowance, counter,
        )
    }?;
    Some(EvidenceCandidate {
        context,
        input_ceiling,
    })
}

fn retrieval_window_trigger_tokens(config: &AgentLoopConfig, budget: &TokenBudget) -> u32 {
    config
        .context_management
        .apply_compression_policy(budget.clone())
        .compression_thresholds()
        .trigger_tokens
}

fn ensure_compression_range(budget: &TokenBudget) -> Result<(), AgentError> {
    let range = budget.compression_thresholds();
    if range.target_usage_percent == 0
        || range.target_tokens == 0
        || range.target_tokens >= range.trigger_tokens
        || range.trigger_tokens >= range.input_limit
    {
        return Err(AgentError::Budget(format!(
            "context compression range is infeasible: context={}, input_limit={}, headroom={}, trigger={}, target={}",
            budget.max_context_tokens, range.input_limit, range.headroom,
            range.trigger_tokens, range.target_tokens,
        )));
    }
    Ok(())
}

fn retrieval_window_fallback_is_summary(config: &AgentLoopConfig) -> bool {
    config.context_management.retrieval_window.fallback_strategy
        == ContextManagementFallbackStrategy::Summary
}

// Keep a useful tail. The actual post-reset projection must still save
// at least a fifth of the current input before any history can move.
fn review_target(active: u32, window: u32, configured: u8) -> Option<u8> {
    if active < 12 * 1024 || window == 0 || configured == 0 {
        return None;
    }
    let target = u64::from(active) * 2 / 3;
    let percent = (target * 100).div_ceil(u64::from(window));
    Some(percent.clamp(1, u64::from(configured)) as u8)
}

#[allow(clippy::too_many_arguments)]
async fn maybe_prepare_retrieval_window_context(
    session: &mut Session,
    config: &AgentLoopConfig,
    model_name: &str,
    session_id: &str,
    tool_schemas: &[ToolSchema],
    llm: &Arc<dyn LLMProvider>,
    budget: &TokenBudget,
    event_tx: Option<&mpsc::Sender<AgentEvent>>,
    trigger_type: CompressionTriggerType,
    manual_archive_request: Option<&ResponseOccurrence>,
    stage_only: bool,
) -> Result<RetrievalWindowPreparationOutcome, AgentError> {
    let budget = config
        .context_management
        .apply_compression_policy(budget.clone());
    let budget = &budget;
    ensure_compression_range(budget)?;
    let range = budget.compression_thresholds();
    // Only a retained incomplete summary can coexist with a new archive.
    // This is a permanent precondition failure for this specific manual call,
    // even when summary fallback is explicitly allowed for other routes. Consume
    // it durably so restart cannot trap the Session in the same rejected call.
    // Checkpoint failures still return before publication and remain retryable.
    if let Some(request) = manual_archive_request.filter(|_| {
        session.conversation_summary.is_some() && !session.can_retain_summary_for_retrieval()
    }) {
        let reason = "cannot create a retrieval-window boundary for a Session that already has a conversation summary";
        checkpoint_manual_archive_outcome(session, config, request, Some(reason), event_tx).await?;
        return Err(AgentError::Budget(format!(
            "archive_context {reason}; the rejected request was surfaced and durably consumed"
        )));
    }

    // An explicit workflow selection requires the model's first step to be a
    // lone `load_skill` call. During that setup round the effective callable
    // catalog intentionally excludes `session_history_current`; defer archival
    // until activation completes instead of misclassifying the temporary tool
    // restriction as a missing retrieval capability.
    if crate::runtime::runner::session_setup::legacy_instruction::explicit_activation_pending(
        session,
    ) {
        tracing::debug!(
            session_id = %session_id,
            "retrieval-window archival deferred until explicit skill activation completes"
        );
        return Ok(RetrievalWindowPreparationOutcome::Deferred);
    }

    let counter = TiktokenTokenCounter::default();
    let trigger_tokens = retrieval_window_trigger_tokens(config, budget);
    let target_tokens = range.target_tokens;
    let automatic = trigger_type == CompressionTriggerType::Auto;
    let best_effort = automatic || stage_only;
    let critical_overflow = matches!(&trigger_type, CompressionTriggerType::CriticalOverflow);
    let preflight = retrieval_window_preflight(
        session,
        config,
        model_name,
        tool_schemas,
        llm,
        budget,
        &counter,
    )
    .await?;
    let below_boundary = if critical_overflow {
        false
    } else if !automatic {
        preflight.active_tokens <= target_tokens
    } else {
        preflight.active_tokens < trigger_tokens
    };
    let should_rebuild = |base: &Session| {
        // Re-evaluate after a checkpoint rebase. An incomplete summary stays
        // in the fixed prompt; only its active suffix is eligible for archival.
        manual_archive_request.is_none()
            && !base.can_retain_summary_for_retrieval()
            && (base.conversation_summary.is_some()
                || base
                    .compression_events
                    .last()
                    .is_some_and(|e| e.kind == bamboo_domain::CompressionEventKind::MessageSummary))
    };
    let mut review = None;
    let mut target_percent = range.target_usage_percent;
    if below_boundary && !should_rebuild(session) {
        // Never replace manual or critical recovery. Without durable storage
        // and the effective wire reader, keep the already fitting request.
        if !automatic
            || stage_only
            || manual_archive_request.is_some()
            || config.context_management.strategy != ContextManagementStrategy::StateFirst
            || config.persistence.is_none()
            || !preflight.history_slice_callable
            || preflight.ledger_rendered_bytes > MAX_MODEL_CONTEXT_RENDERED_BYTES
        {
            return Ok(RetrievalWindowPreparationOutcome::NotNeeded);
        }
        let Some(scope) = bamboo_tools::tools::exec_command::ExecCommandScope::current()
            .filter(|scope| scope.review_archive_due(session_id))
        else {
            return Ok(RetrievalWindowPreparationOutcome::NotNeeded);
        };
        let Some(target) = review_target(
            preflight.active_tokens,
            budget.compression_window_tokens(),
            target_percent,
        ) else {
            return Ok(RetrievalWindowPreparationOutcome::NotNeeded);
        };
        if !scope.claim_review_archive(session_id) {
            return Ok(RetrievalWindowPreparationOutcome::NotNeeded);
        }
        target_percent = target;
        review = Some(scope);
    }
    let policy = RetrievalWindowPolicy {
        min_recent_user_turns: config
            .context_management
            .retrieval_window
            .min_recent_user_turns,
        target_usage_percent: target_percent,
    };
    let progress = observe_compaction(
        config,
        session,
        stage_only,
        config.context_management.strategy,
    );
    let mut candidate_base = session.clone();

    for attempt in 0..=MAX_RETRIEVAL_WINDOW_CHECKPOINT_REBASE_RETRIES {
        let effective_tool_schemas =
            super::stream_execution::effective_tool_schemas(&candidate_base, tool_schemas);
        let history_tool_available = candidate_base
            .allows_model_tool_execution("session_history_current")
            && effective_tool_schemas.iter().any(|schema| {
                schema.function.name == "session_history_current"
                    && schema.schema_type == "function"
            });
        if !history_tool_available {
            if review.is_some() {
                return Ok(RetrievalWindowPreparationOutcome::NotNeeded);
            }
            return Err(AgentError::Budget(
                "retrieval-window requires the effective callable tool session_history_current before archiving any messages"
                    .to_string(),
            ));
        }

        // OCR caching is an existing durable Session side effect. Populate it
        // only on the candidate base so a failure leaves live state intact and
        // a successful archive commits it in the same transaction.
        ocr_cache::cache_ocr_results_in_session(&mut candidate_base, config).await;
        let rebuilding = should_rebuild(&candidate_base);
        let mut staged = if rebuilding {
            candidate_base
                .reopened_compaction_history()
                .map_err(|reason| {
                    AgentError::Budget(format!(
                        "Cannot switch to retrieval window safely: {reason}. Restore the complete source history or start a new session with the necessary context."
                    ))
                })?
        } else {
            Box::new(candidate_base.clone())
        };
        let frame = match build_retrieval_window_accounting_frame(
            &staged,
            config,
            model_name,
            session_id,
            tool_schemas,
            llm,
            budget,
            &counter,
        )
        .await
        {
            Ok(frame) => frame,
            Err(error) if review.is_some() => {
                tracing::debug!(%session_id, %error, "keeping fitting request after optional review accounting failed");
                return Ok(RetrievalWindowPreparationOutcome::NotNeeded);
            }
            Err(error) => return Err(error),
        };
        let below_boundary = if critical_overflow {
            false
        } else if !automatic {
            frame.active_tokens_without_boundary <= target_tokens
        } else {
            frame.active_tokens_without_boundary < trigger_tokens
        };
        if below_boundary && !rebuilding && review.is_none() {
            // A rebase is authoritative durable state. Publish the fully
            // prepared candidate too so OCR caching performed on the retry is
            // not lost when the new suffix removes the need for an archive.
            if attempt > 0 {
                *session = candidate_base;
            }
            return Ok(RetrievalWindowPreparationOutcome::NotNeeded);
        }
        let persistence = config.persistence.as_ref();
        if !stage_only && persistence.is_none() {
            return Err(AgentError::Budget(
                "retrieval-window requires RuntimeSessionPersistence for a durable pre-dispatch checkpoint"
                    .to_string(),
            ));
        }

        // The exact post-OCR base is the optimistic compare value. All archive
        // mutations and provider preparation happen on a separate staged clone.
        let expected_base = candidate_base;
        let adaptive_rounds = config
            .context_management
            .retrieval_window
            .adaptive_remaining_rounds
            .filter(|_| {
                // A ledger that already exceeds its byte limit needs the
                // ordinary archive path even if all text fits the token cap.
                automatic
                    && review.is_none()
                    && !rebuilding
                    && manual_archive_request.is_none()
                    && frame.current_ledger_rendered_bytes <= MAX_MODEL_CONTEXT_RENDERED_BYTES
            });
        // A strategy switch reopens exact history. Apply the ordinary target
        // to it so that recent work fitting the new window remains visible.
        // Only a provider overflow requires maximum headroom unconditionally.
        let plan_result = if critical_overflow {
            build_retrieval_window_full_archive_plan_with_token_accounting(
                &staged,
                budget,
                policy,
                &frame.accounting,
            )
        } else if let Some(rounds) = adaptive_rounds {
            let candidate =
                bamboo_compression::retrieval_window::build_adaptive_retrieval_window_plan(
                    &staged,
                    budget,
                    policy,
                    &frame.accounting,
                );
            if candidate.as_ref().is_ok_and(|plan| {
                plan.should_defer_archive(frame.active_tokens_without_boundary, rounds)
            }) {
                tracing::debug!(%session_id, %rounds, "deferring automatic retrieval archive within input budget");
                if attempt > 0 {
                    *session = expected_base;
                }
                return Ok(RetrievalWindowPreparationOutcome::NotNeeded);
            }
            candidate
        } else if automatic {
            build_automatic_retrieval_window_plan(&staged, budget, policy, &frame.accounting)
        } else {
            build_retrieval_window_candidate_plan_with_token_accounting(
                &staged,
                budget,
                policy,
                &frame.accounting,
            )
        };
        if review.is_some()
            && !plan_result.as_ref().is_ok_and(|plan| {
                plan.archive_group_count > 0
                    && plan.projected_active_tokens_after < frame.current_projected_tokens
            })
        {
            return Ok(RetrievalWindowPreparationOutcome::NotNeeded);
        }
        let plan_result = match plan_result {
            // The planner reserves a history marker for a prospective archive.
            // When only that reservation would exceed the input limit, keep
            // the intact request and let final provider projection validate it.
            Err(RetrievalWindowPlanError::ProtectedContentExceedsTarget {
                incomplete_protocol_group_count: 0,
                ..
            }) if automatic
                && !rebuilding
                && manual_archive_request.is_none()
                && frame.active_tokens_without_boundary <= budget.max_request_input_tokens()
                && frame.current_projected_tokens <= budget.max_request_input_tokens()
                && frame.current_ledger_rendered_bytes <= MAX_MODEL_CONTEXT_RENDERED_BYTES =>
            {
                if attempt > 0 {
                    *session = expected_base;
                }
                return Ok(RetrievalWindowPreparationOutcome::NotNeeded);
            }
            // The user command and automatic compaction can still archive safe
            // history when the desired target is below the protected footprint.
            Err(RetrievalWindowPlanError::ProtectedContentExceedsTarget { .. }) if best_effort => {
                build_retrieval_window_full_archive_plan_with_token_accounting(
                    &staged,
                    budget,
                    policy,
                    &frame.accounting,
                )
            }
            result => result,
        };
        let plan = match plan_result {
            Ok(plan) => plan,
            // A reopened transcript may already fit. Restore it without
            // inventing an archive candidate.
            Err(
                RetrievalWindowPlanError::TargetAlreadySatisfied { .. }
                | RetrievalWindowPlanError::NothingToArchive {
                    incomplete_protocol_group_count: 0,
                    ..
                },
            ) if rebuilding => {
                let mut event = bamboo_domain::CompressionEvent::new(
                    0,
                    0,
                    bamboo_compression::context_window_usage_percent(
                        preflight.active_tokens,
                        budget.compression_window_tokens(),
                    ),
                    0.0,
                    0,
                    trigger_type.clone(),
                    0.0,
                    None,
                    0,
                );
                if let Some(attempt) = &progress {
                    attempt.set_phase(CompactionPhase::Validating);
                    event.id.clone_from(&attempt.id);
                }
                event.kind = bamboo_domain::CompressionEventKind::RetrievalWindow;
                event.rebuilt_from_history = true;
                staged
                    .metadata
                    .remove(super::stream_execution::SESSION_RESPONSES_PREVIOUS_RESPONSE_ID_KEY);
                staged.reset_model_context_epoch(ModelContextResetReason::Compression);
                staged.compression_events.push(event);
                let mut retained = all_active_prepared_context(&staged, budget, &counter);
                transforms::apply_message_transforms(
                    config,
                    &mut retained,
                    llm,
                    session_id,
                    model_name,
                )
                .await?;
                let projected = super::stream_execution::project_request_usage(
                    &staged,
                    &retained,
                    config,
                    tool_schemas,
                    model_name,
                    llm,
                )
                .await?;
                let input = projected
                    .input_tokens
                    .saturating_add(late_bound_tool_schema_reserve(
                        &staged,
                        tool_schemas,
                        &projected,
                        &counter,
                    )?);
                if input > budget.max_request_input_tokens()
                    || projected.ledger_rendered_bytes > MAX_MODEL_CONTEXT_RENDERED_BYTES
                {
                    return Err(AgentError::Budget(
                        "Restored request exceeds the input limit".into(),
                    ));
                }
                let event = staged
                    .compression_events
                    .last_mut()
                    .expect("restored projection");
                event.usage_after_percent = bamboo_compression::context_window_usage_percent(
                    input,
                    budget.compression_window_tokens(),
                );
                event.retrieval_active_tokens_before = preflight.active_tokens;
                event.retrieval_active_tokens_after = input;
                event.retrieval_target_tokens = target_tokens.max(input);
                event.retrieval_request_input_limit_tokens = budget.max_request_input_tokens();
                set_compaction_usage(&mut staged, &retained, budget, input);
                if !stage_only {
                    if let Some(attempt) = &progress {
                        attempt.saving();
                    }
                    let outcome = persistence
                        .expect("checked persistence")
                        .checkpoint_retrieval_window(&expected_base, &mut staged)
                        .await
                        .map_err(|error| {
                            AgentError::Budget(format!(
                                "Restored history checkpoint failed: {error}"
                            ))
                        })?;
                    if outcome == RetrievalWindowCheckpointOutcome::Rebased {
                        *session = *staged;
                        if attempt == MAX_RETRIEVAL_WINDOW_CHECKPOINT_REBASE_RETRIES {
                            return Err(AgentError::Budget(
                                "History changed while switching strategy".into(),
                            ));
                        }
                        candidate_base = session.clone();
                        continue;
                    }
                }
                *session = *staged;
                if let Some(tx) = event_tx {
                    publish_applied_compaction_usage(session, tx);
                }
                return Ok(RetrievalWindowPreparationOutcome::Archived(retained));
            }
            Err(
                RetrievalWindowPlanError::TargetAlreadySatisfied { .. }
                | RetrievalWindowPlanError::NothingToArchive {
                    incomplete_protocol_group_count: 0,
                    ..
                },
            ) if best_effort
                && !rebuilding
                && frame.active_tokens_without_boundary <= budget.max_request_input_tokens()
                && frame.current_ledger_rendered_bytes <= MAX_MODEL_CONTEXT_RENDERED_BYTES =>
            {
                // A prior archive may leave only protected content. Keep the
                // intact window if it fits and avoid a second checkpoint.
                return Ok(RetrievalWindowPreparationOutcome::NotNeeded);
            }
            Err(error)
                if manual_archive_request.is_some()
                    && matches!(
                        &error,
                        RetrievalWindowPlanError::NothingToArchive { .. }
                            | RetrievalWindowPlanError::ProtectedContentExceedsTarget { .. }
                    ) =>
            {
                let request = manual_archive_request
                    .expect("guarded manual archive request must remain available");
                let error =
                    frame.planning_failure(&error, &staged, budget.max_request_input_tokens());
                let reason = format!("retrieval-window candidate planning failed: {error}");
                checkpoint_manual_archive_outcome(
                    session,
                    config,
                    request,
                    Some(&reason),
                    event_tx,
                )
                .await?;
                return Err(AgentError::Budget(format!(
                    "retrieval-window candidate planning permanently rejected archive_context: {error}; the rejected request was surfaced and durably consumed"
                )));
            }
            Err(error) => {
                let error =
                    frame.planning_failure(&error, &staged, budget.max_request_input_tokens());
                return Err(AgentError::Budget(format!(
                    "retrieval-window candidate planning failed: {error}"
                )));
            }
        };

        if let Some(progress) = &progress {
            progress.set_phase(CompactionPhase::Validating);
        }
        // An early archive is speculative until the complete replacement
        // request fits. Checkpoint failures below are always authoritative.
        let projection = async {
            let applied = apply_retrieval_window_plan_with_event_id(
                &mut staged,
                &plan,
                policy,
                budget,
                &frame.accounting,
                trigger_type.clone(),
                progress.as_ref().map(|attempt| attempt.id.as_str()),
            )
            .map_err(|error| {
                AgentError::Budget(format!(
                    "retrieval-window staged application failed: {error}"
                ))
            })?;
            if applied.idempotent_replay {
                return Err(AgentError::Budget(
                    "retrieval-window automatic route unexpectedly produced an idempotent replay"
                        .to_string(),
                ));
            }
            if rebuilding {
                staged
                    .compression_events
                    .last_mut()
                    .expect("archive event")
                    .rebuilt_from_history = true;
            }
            let mut staged = *staged;
            // A retrieval boundary rewrites the provider-visible transcript. Bind
            // Responses continuation invalidation to the same staged checkpoint.
            staged
                .metadata
                .remove(super::stream_execution::SESSION_RESPONSES_PREVIOUS_RESPONSE_ID_KEY);
            if let Some(request) = manual_archive_request {
                mark_manual_archive_request_consumed(&mut staged, request)?;
            }

            // The provider projection already reserved the summary in the
            // context ledger. Hybrid fitting counts its system message separately.
            let summary_tokens = staged.summary_for_prompt().map_or(0, |summary| {
                counter.count_message(&bamboo_compression::compression_summary_message(
                    &summary.content,
                ))
            });
            let mut retained = prepare_hybrid_context_with_fixed_tokens(
                &staged,
                budget,
                &counter,
                plan.fixed_prompt_tokens.saturating_sub(summary_tokens),
            )
            .map_err(|error| {
                AgentError::Budget(format!(
                    "retrieval-window retained context preparation failed: {error}"
                ))
            })?;
            if retained.truncation_occurred || !retained.compressed_message_ids.is_empty() {
                return Err(AgentError::Budget(format!(
                    "retrieval-window retained context required an additional transient hard-limit fit (removed_segments={}, removed_messages={})",
                    retained.segments_removed,
                    retained.compressed_message_ids.len()
                )));
            }
            transforms::apply_message_transforms(config, &mut retained, llm, session_id, model_name)
                .await?;
            let projected = super::stream_execution::project_request_usage(
                &staged,
                &retained,
                config,
                tool_schemas,
                model_name,
                llm,
            )
            .await?;
            let late_bound_tool_tokens =
                late_bound_tool_schema_reserve(&staged, tool_schemas, &projected, &counter)?;
            let projected_input_tokens = projected
                .input_tokens
                .saturating_add(late_bound_tool_tokens);
            if projected_input_tokens > plan.target_tokens
                || projected_input_tokens > budget.max_request_input_tokens()
                || projected.ledger_rendered_bytes > MAX_MODEL_CONTEXT_RENDERED_BYTES
            {
                return Err(AgentError::Budget(format!(
                    "retrieval-window estimated retained request exceeds its committed limits: input_tokens={projected_input_tokens}, target_tokens={}, input_limit={}, late_bound_tool_tokens={late_bound_tool_tokens}, ledger_bytes={}, ledger_byte_limit={MAX_MODEL_CONTEXT_RENDERED_BYTES}",
                    plan.target_tokens,
                    budget.max_request_input_tokens(),
                    projected.ledger_rendered_bytes,
                )));
            }

            Ok((
                staged,
                retained,
                projected_input_tokens,
                projected.history_slice_callable,
                applied.event_id,
            ))
        }
        .await;
        let (mut staged, retained, projected_input_tokens, reader, archive_event_id) =
            match projection {
                Ok(prepared) => prepared,
                Err(error) if review.is_some() => {
                    tracing::debug!(%session_id, %error, "keeping fitting request after optional review projection failed");
                    return Ok(RetrievalWindowPreparationOutcome::NotNeeded);
                }
                Err(error) => return Err(error),
            };
        if let Some(scope) = &review {
            if !reader
                || !scope.review_pressure(session_id)
                || projected_input_tokens > preflight.active_tokens - preflight.active_tokens / 5
            {
                return Ok(RetrievalWindowPreparationOutcome::NotNeeded);
            }
        }
        if let Some(usage) = staged.token_usage.as_mut() {
            usage.context_pressure = budget.context_pressure(projected_input_tokens);
        }
        if stage_only {
            // The user-command adapter owns the exact idle Session writer.
            // Publish neither a checkpoint nor an event until it commits.
            set_compaction_usage(&mut staged, &retained, budget, projected_input_tokens);
            *session = staged;
            return Ok(RetrievalWindowPreparationOutcome::Archived(retained));
        }
        if let Some(progress) = &progress {
            progress.saving();
        }
        match persistence
            .expect("durable retrieval requires persistence")
            .checkpoint_retrieval_window(&expected_base, &mut staged)
            .await
            .map_err(|error| {
                AgentError::Budget(format!(
                    "retrieval-window durable checkpoint failed before provider dispatch: {error}"
                ))
            })? {
            RetrievalWindowCheckpointOutcome::Rebased => {
                // `staged` is no longer the speculative archive candidate here:
                // the persistence boundary replaced it with the latest durable
                // Session. Publish that authority immediately so any later
                // planning error or explicit summary fallback cannot operate on
                // the runner's stale pre-rebase snapshot.
                candidate_base = staged;
                *session = candidate_base.clone();
                if review.is_some() {
                    // Never carry a speculative early target into a new base.
                    return Ok(RetrievalWindowPreparationOutcome::Deferred);
                }
                if attempt == MAX_RETRIEVAL_WINDOW_CHECKPOINT_REBASE_RETRIES {
                    return Err(AgentError::Budget(format!(
                        "retrieval-window durable checkpoint could not stabilize after {} attempts with concurrent transcript changes",
                        MAX_RETRIEVAL_WINDOW_CHECKPOINT_REBASE_RETRIES + 1
                    )));
                }
                continue;
            }
            RetrievalWindowCheckpointOutcome::Committed => {}
        }

        if let Some(scope) = review.as_ref() {
            scope.review_archive_committed(session_id);
        }
        let (model_context_epoch, reset_reason) = staged
            .model_context_state
            .as_ref()
            .map(|state| {
                (
                    state.prefix_epoch,
                    state
                        .last_reset_reason
                        .map(ModelContextResetReason::as_str)
                        .unwrap_or("unknown")
                        .to_string(),
                )
            })
            .unwrap_or_else(|| (0, "unknown".to_string()));

        // Publish only the exact candidate that persistence committed. Every
        // fallible step above operated on an immutable base or staged clone.
        *session = staged;

        if let Some(tx) = event_tx {
            let _ = tx
                .send(AgentEvent::ContextArchived {
                    archive_event_id,
                    trigger_type: retrieval_trigger_label(&trigger_type).to_string(),
                    messages_archived: plan.archive_message_count,
                    groups_archived: plan.archive_group_count,
                    user_turns_archived: plan.archive_user_turn_count,
                    active_tokens_before: plan.active_tokens_before,
                    active_tokens_after: plan.projected_active_tokens_after,
                    target_tokens: plan.target_tokens,
                    retained_recent_user_turns: plan.retained_recent_user_turn_count,
                    oldest_retained_message_id: plan.oldest_retained_message_id,
                    oldest_retained_user_message_id: plan.oldest_retained_user_message_id,
                    model_context_epoch,
                    reset_reason,
                })
                .await;
            publish_applied_compaction_usage(session, tx);
        }

        tracing::info!(
            session_id = %session_id,
            archive_event_id = %session.compression_events.last().map(|event| event.id.as_str()).unwrap_or("unknown"),
            messages_archived = plan.archive_message_count,
            groups_archived = plan.archive_group_count,
            active_tokens_before = plan.active_tokens_before,
            active_tokens_after = plan.projected_active_tokens_after,
            target_tokens = plan.target_tokens,
            checkpoint_attempt = attempt + 1,
            "retrieval-window context boundary durably committed"
        );

        return Ok(RetrievalWindowPreparationOutcome::Archived(retained));
    }

    unreachable!("bounded retrieval-window checkpoint loop must return")
}

/// Count provider-visible fixed cost after the same reset a summary commits.
/// Keeping only System rows in this projection avoids charging archiveable history
/// as fixed, while the provider seam still includes tools and runtime capsules.
#[allow(clippy::too_many_arguments)]
async fn summary_boundary_fixed_tokens(
    session: &Session,
    config: &AgentLoopConfig,
    model_name: &str,
    tool_schemas: &[ToolSchema],
    llm: &Arc<dyn LLMProvider>,
    budget: &TokenBudget,
    counter: &dyn TokenCounter,
    context_hashes: Option<&mut ProjectionContextHashes>,
) -> Result<u32, AgentError> {
    let mut staged = Box::new(session.clone());
    staged.reset_model_context_epoch(ModelContextResetReason::Compression);
    staged
        .metadata
        .remove(super::stream_execution::SESSION_RESPONSES_PREVIOUS_RESPONSE_ID_KEY);
    staged.conversation_summary = None;
    staged
        .messages
        .retain(|message| message.role == Role::System && !message.compressed);
    let prepared = all_active_prepared_context(&staged, budget, counter);
    let projected = super::stream_execution::project_request_usage_with_context_hash(
        &staged,
        &prepared,
        config,
        tool_schemas,
        model_name,
        llm,
        context_hashes,
    )
    .await?;
    let late_bound = late_bound_tool_schema_reserve(&staged, tool_schemas, &projected, counter)?;
    let boundary_reserve =
        snapshot_reservation(counter, &build_history_boundary_reservation_context_block())
            .saturating_sub(projected.history_boundary_input_tokens);
    Ok(projected
        .input_tokens
        .saturating_sub(projected.prepared_message_input_tokens)
        .saturating_add(late_bound)
        .saturating_add(boundary_reserve))
}

#[allow(clippy::too_many_arguments)]
async fn projected_summary_request_tokens(
    session: &Session,
    plan: &CompressionPlan,
    config: &AgentLoopConfig,
    model_name: &str,
    session_id: &str,
    tool_schemas: &[ToolSchema],
    llm: &Arc<dyn LLMProvider>,
    budget: &TokenBudget,
    counter: &dyn TokenCounter,
    context_hashes: Option<&mut ProjectionContextHashes>,
) -> Result<(u32, PreparedContext), AgentError> {
    let mut staged = Box::new(session.clone());
    apply_compression_plan(&mut staged, plan.clone());
    staged
        .metadata
        .remove(super::stream_execution::SESSION_RESPONSES_PREVIOUS_RESPONSE_ID_KEY);
    let ledger = enforce_model_context_ledger_retention(&mut staged, budget, counter);
    let mut prepared = fit_context(&staged, config, budget, counter, ledger.tokens)?;
    transforms::apply_message_transforms(config, &mut prepared, llm, session_id, model_name)
        .await?;
    let projected = super::stream_execution::project_request_usage_with_context_hash(
        &staged,
        &prepared,
        config,
        tool_schemas,
        model_name,
        llm,
        context_hashes,
    )
    .await?;
    let late_bound = late_bound_tool_schema_reserve(&staged, tool_schemas, &projected, counter)?;
    let native_delta = prepared.messages.iter().fold(0u32, |total, message| {
        total.saturating_add(provider_message_extra_tokens(message, counter, true))
    });
    prepared.token_usage.window_tokens = prepared
        .token_usage
        .window_tokens
        .saturating_add(native_delta);
    prepared.token_usage.total_tokens = prepared
        .token_usage
        .total_tokens
        .saturating_add(native_delta);
    if projected.ledger_rendered_bytes > MAX_MODEL_CONTEXT_RENDERED_BYTES {
        return Err(AgentError::Budget(
            "Projected summary would exceed the model context ledger limit".into(),
        ));
    }
    let projected_tokens = projected.input_tokens.saturating_add(late_bound);
    let target_tokens = budget.compression_thresholds().target_tokens;
    if projected_tokens > target_tokens {
        tracing::warn!(
            planned_input_tokens = plan.planned_input_tokens,
            planned_retained_tokens = plan.planned_retained_tokens,
            fixed_prompt_tokens = plan.fixed_prompt_tokens,
            actual_summary_tokens = plan.actual_summary_content_tokens,
            message_input_tokens = projected.message_input_tokens,
            tool_schema_input_tokens = projected.tool_schema_input_tokens,
            late_bound_tool_tokens = late_bound,
            projected_tokens,
            target_tokens,
            "Summary leaves the complete provider request above its compression target"
        );
    }
    Ok((projected_tokens, prepared))
}

struct PrimarySummaryProjectionRoute {
    snapshot: Arc<dyn LLMProvider>,
    identity: Arc<dyn LLMProvider>,
}

impl PrimarySummaryProjectionRoute {
    fn capture(llm: &Arc<dyn LLMProvider>) -> Option<Self> {
        let snapshot = queued_snapshot_for(llm.clone()).ok()?;
        let QueuedRouteIdentity::Stable(identity) = queued_identity_for(&snapshot) else {
            return None;
        };
        Some(Self { snapshot, identity })
    }

    fn is_current(&self, llm: &Arc<dyn LLMProvider>) -> bool {
        Self::capture(llm).is_some_and(|current| Arc::ptr_eq(&current.identity, &self.identity))
    }
}

const SUMMARY_PRIMARY_ROUTE_CHANGED: &str = "cancelled_primary_route_changed";

fn summary_projection_attempt(
    context_hashes: ProjectionContextHashes,
    session: &Session,
    tool_schemas: &[ToolSchema],
    budget: &TokenBudget,
    config: &AgentLoopConfig,
    route: &PrimarySummaryProjectionRoute,
) -> Option<(AutomaticMessageSummaryAttempt, [u8; 32])> {
    let mut hasher = DefaultHasher::new();
    let (fixed_context, live_context) = context_hashes.finish();
    fixed_context?.hash(&mut hasher);
    live_context.hash(&mut hasher);
    // The summary candidate owns the original messages. The provider's native
    // transcript groups and retained tool previews live alongside those rows.
    serde_json::to_vec(&(
        tool_schemas,
        budget,
        session.provider_transcript.groups(),
        session
            .model_context_state
            .as_ref()
            .map(|state| &state.tool_output_previews)
            .filter(|previews| !previews.is_empty()),
    ))
    .ok()?
    .hash(&mut hasher);
    (
        config.interrupted_resume_context,
        config.image_fallback.as_ref().map(|fallback| {
            (
                std::mem::discriminant(&fallback.mode),
                fallback.vision_model.as_deref(),
            )
        }),
    )
        .hash(&mut hasher);
    Some((
        AutomaticMessageSummaryAttempt::new(hasher.finish(), &route.identity),
        live_context,
    ))
}

fn summary_prepared_provider_state(session: &Session) -> Result<serde_json::Value, AgentError> {
    let mut state = serde_json::to_value(session).map_err(|error| {
        AgentError::Budget(format!("cannot snapshot prepared summary state: {error}"))
    })?;
    // These fields record UI/usage bookkeeping; all transcript, authority,
    // runtime-context and provider replay fields remain in the comparison.
    if let Some(object) = state.as_object_mut() {
        for key in ["updated_at", "token_usage", "prompt_snapshot"] {
            object.remove(key);
        }
    }
    Ok(state)
}

fn set_compaction_usage(
    session: &mut Session,
    prepared: &PreparedContext,
    budget: &TokenBudget,
    total_tokens: u32,
) {
    let usage = &prepared.token_usage;
    session.token_usage = Some(bamboo_agent_core::TokenBudgetUsage {
        system_tokens: usage.system_tokens,
        summary_tokens: usage.summary_tokens,
        window_tokens: total_tokens
            .saturating_sub(usage.system_tokens.saturating_add(usage.summary_tokens)),
        total_tokens,
        max_context_tokens: budget.max_context_tokens,
        budget_limit: usage.budget_limit,
        truncation_occurred: false,
        segments_removed: 0,
        prompt_cached_tool_outputs: prepared.prompt_cached_tool_outputs,
        prompt_cached_tool_tokens_saved: prepared.prompt_cached_tool_tokens_saved,
        thinking_tokens: 0,
        cache_read_input_tokens: 0,
        provider_prompt_usage: None,
        context_pressure: budget.context_pressure(total_tokens),
    });
}

struct SummaryModelRoute {
    digest: Option<[u8; 32]>,
    model: String,
    provider: Arc<dyn LLMProvider>,
}

fn resolve_summary_model_route(
    config: &AgentLoopConfig,
    llm: &Arc<dyn LLMProvider>,
) -> Result<Option<SummaryModelRoute>, String> {
    // Resolve the name and provider together. The global resolver already
    // applies task_summary -> fast -> chat; Connect resume allows its admitted
    // background pair only if the summary role is unset.
    let models = config.resolve_auxiliary_models();
    if let Some(error) = models.summarization_model_error {
        return Err(error);
    }
    let legacy_background_fallback =
        config.auxiliary_model_resolver.is_none() || config.resume_auxiliary_resolver.is_some();
    let model = models.summarization_model_name.as_deref().or_else(|| {
        legacy_background_fallback
            .then_some(models.background_model_name.as_deref())
            .flatten()
    });
    Ok(model
        .map(str::trim)
        .filter(|model| !model.is_empty())
        .map(|model| SummaryModelRoute {
            digest: models.summarization_route_digest,
            model: model.to_string(),
            provider: models
                .summarization_model_provider
                .or_else(|| {
                    legacy_background_fallback
                        .then_some(models.background_model_provider)
                        .flatten()
                })
                .unwrap_or_else(|| llm.clone()),
        }))
}

fn base_compression_instructions(session: &Session, config: &AgentLoopConfig) -> Option<String> {
    session
        .compression_instructions
        .as_deref()
        .or(config.compression_instructions.as_deref())
        .map(str::trim)
        .filter(|instructions| !instructions.is_empty())
        .map(str::to_owned)
}

fn make_context_summarizer(
    provider: Arc<dyn LLMProvider>,
    model: String,
    existing_summary: Option<String>,
    instructions: Option<String>,
    context_blocks: Vec<ContextBlock>,
) -> LlmSummarizer {
    let mode = if existing_summary.is_some() {
        crate::llm_summarizer::SummaryMode::IncrementalMerge
    } else {
        crate::llm_summarizer::SummaryMode::FullRewrite
    };
    LlmSummarizer::new(provider, model, existing_summary, None)
        .with_heuristic_fallback_on_error(false)
        .with_context_blocks(context_blocks)
        .with_custom_instructions(instructions)
        .with_summary_mode(mode)
}

/// Prepare an explicit user compaction on an isolated Session snapshot.
/// The caller owns the idle reservation and atomic commit of this result.
pub(crate) async fn stage_user_context_compaction(
    session: &mut Session,
    config: &AgentLoopConfig,
    model: &str,
    tools: &[ToolSchema],
    provider: &Arc<dyn LLMProvider>,
) -> Result<bool, AgentError> {
    debug_assert!(config.persistence.is_none());
    if bamboo_domain::ChildContextBinding::from_session(session)
        .map_err(|error| AgentError::Budget(error.to_string()))?
        .is_some()
    {
        return Err(AgentError::Budget(
            "Lossy compaction is unavailable for required one-shot context".into(),
        ));
    }
    // Idle compaction has no round refresh to establish the current Project's
    // memory. Do not use a saved rendering even for preflight accounting.
    session
        .metadata
        .remove(super::super::prompt_context::EXTERNAL_MEMORY_RENDERED_KEY);
    let id = session.id.clone();
    let budget =
        super::token_budget::resolve_token_budget(session, config, model, provider.as_ref()).await;
    let staged = if config.context_management.strategy.archives_exact_history() {
        matches!(
            Box::pin(maybe_prepare_retrieval_window_context(
                session,
                config,
                model,
                &id,
                tools,
                provider,
                &budget,
                None,
                CompressionTriggerType::Manual,
                None,
                true,
            ))
            .await?,
            RetrievalWindowPreparationOutcome::Archived(_)
        )
    } else {
        let mut prepared = None;
        let applied = Box::pin(maybe_apply_summary_context_compression_with_budget(
            session,
            config,
            model,
            &id,
            tools,
            provider,
            &budget,
            None,
            "user-command",
            Some(CompressionTriggerType::Manual),
            Some(&mut prepared),
            None,
            &RoundSummaryDeadline::new(),
        ))
        .await?;
        if let Some(prepared) = prepared {
            session
                .metadata
                .remove(super::stream_execution::SESSION_RESPONSES_PREVIOUS_RESPONSE_ID_KEY);
            let event = session
                .compression_events
                .last()
                .expect("summary appended a compression event");
            let total_tokens =
                (event.usage_after_percent * f64::from(budget.compression_window_tokens()) / 100.0)
                    .round() as u32;
            set_compaction_usage(session, &prepared, &budget, total_tokens);
        }
        applied
    };
    Ok(staged)
}

#[allow(clippy::too_many_arguments)]
async fn maybe_apply_summary_context_compression_with_budget(
    session: &mut Session,
    config: &AgentLoopConfig,
    model_name: &str,
    session_id: &str,
    tool_schemas: &[ToolSchema],
    llm: &Arc<dyn LLMProvider>,
    budget: &TokenBudget,
    event_tx: Option<&mpsc::Sender<AgentEvent>>,
    phase_label: &str,
    forced_trigger_type: Option<CompressionTriggerType>,
    prepared_output: Option<&mut Option<PreparedContext>>,
    cancel_token: Option<&CancellationToken>,
    round_deadline: &RoundSummaryDeadline,
) -> Result<bool, AgentError> {
    if cancel_token.is_some_and(CancellationToken::is_cancelled) {
        return Err(AgentError::Cancelled);
    }
    let budget = config
        .context_management
        .apply_compression_policy(budget.clone());
    let budget = &budget;
    ensure_compression_range(budget)?;
    let range = budget.compression_thresholds();
    let message_summary =
        config.context_management.strategy == ContextManagementStrategy::MessageSummary;
    let manual_requested = session.force_manual_compression.is_some()
        || matches!(forced_trigger_type, Some(CompressionTriggerType::Manual));
    let automatic_summary = !manual_requested
        && matches!(
            forced_trigger_type,
            None | Some(CompressionTriggerType::Auto)
        );
    let automatic_message_summary = message_summary && automatic_summary;
    // Reconciliation may prepare this same round again. Once we have fallen
    // back to intact input or offered a one-turn decision, never start new
    // optional work, even when the raw preflight exceeds the request limit.
    // Manual and explicit overflow recovery retain their own admission.
    if automatic_summary && round_deadline.requires_intact_input() {
        return Ok(false);
    }
    if automatic_summary
        && round_deadline
            .deadline
            .get()
            .is_some_and(|deadline| tokio::time::Instant::now() >= *deadline)
    {
        return Ok(false);
    }
    let counter = TiktokenTokenCounter::default();
    let ledger_usage = enforce_model_context_ledger_retention(session, budget, &counter);
    // All strategies admit maintenance against the same complete request.
    // This pure preflight includes schemas/native content without paid image
    // transforms; reported exposure remains a conservative stale-usage floor.
    let preflight = retrieval_window_preflight(
        session,
        config,
        model_name,
        tool_schemas,
        llm,
        budget,
        &counter,
    )
    .await?;
    let user_command = matches!(forced_trigger_type, Some(CompressionTriggerType::Manual));
    let background_jobs = config
        .background_message_summaries
        .as_ref()
        .filter(|_| config.persistence.is_some());
    let can_schedule_background = background_jobs.is_some()
        && message_summary
        && forced_trigger_type.is_none()
        && prepared_output.is_some()
        && preflight.active_tokens < range.input_limit
        && !bamboo_domain::message_summary_tool_work_pending(session);
    if let Some(jobs) = background_jobs {
        if !message_summary || user_command {
            jobs.discard(session_id);
        } else if !bamboo_domain::message_summary_tool_work_pending(session) {
            match jobs.poll(session) {
                BackgroundSummaryPoll::Ready(output) => {
                    let adopted = Box::pin(background_summary::adopt(
                        session,
                        config,
                        model_name,
                        tool_schemas,
                        llm,
                        budget,
                        &counter,
                        preflight.active_tokens,
                        phase_label,
                        event_tx,
                        cancel_token,
                        *output,
                    ))
                    .await?;
                    if let Some(prepared) = adopted {
                        jobs.discard(session_id);
                        if let Some(output) = prepared_output {
                            *output = Some(prepared);
                        }
                        return Ok(true);
                    }
                    if can_schedule_background {
                        session.force_manual_compression = None;
                        return Ok(false);
                    }
                }
                BackgroundSummaryPoll::PendingOrSettled if can_schedule_background => {
                    // An advisory compact_context call can share work already
                    // queued for this session.
                    session.force_manual_compression = None;
                    return Ok(false);
                }
                _ => {}
            }
            if !can_schedule_background {
                // No headroom (or the provider reported an overflow). The
                // synchronous fallback owns the current, complete request.
                jobs.discard(session_id);
            }
        }
    }
    let switching_summary = (user_command && config.rebuild_summary_part.is_some())
        || session.compression_events.last().is_some_and(|event| {
            match config.context_management.strategy {
                ContextManagementStrategy::MessageSummary => {
                    event.kind != bamboo_domain::CompressionEventKind::MessageSummary
                }
                ContextManagementStrategy::Summary => {
                    event.kind != bamboo_domain::CompressionEventKind::Summary
                }
                _ => false,
            }
        });
    if user_command && !switching_summary && preflight.active_tokens <= range.target_tokens {
        tracing::debug!(
            session_id,
            active_tokens = preflight.active_tokens,
            target_tokens = range.target_tokens,
            "Context already fits the command's target"
        );
        return Ok(false);
    }
    let exposure = estimate_context_compression_exposure_with_fixed_tokens(
        session,
        model_name,
        Some(budget),
        ledger_usage.tokens,
    );
    let pruning = tool_output_pruning::enabled(session, config) && preflight.history_slice_callable;
    let active_tokens = exposure.active_tokens.max(preflight.active_tokens);
    let compression_window = budget.compression_window_tokens();
    let usage_percent =
        exposure
            .active_usage_percent
            .max(bamboo_compression::context_window_usage_percent(
                preflight.active_tokens,
                compression_window,
            ));
    let auto_threshold =
        bamboo_compression::context_window_usage_percent(range.trigger_tokens, compression_window);
    let forced_requested = forced_trigger_type.is_some();
    let host_auto_requested = usage_percent >= auto_threshold
        || matches!(
            forced_trigger_type.as_ref(),
            Some(CompressionTriggerType::Auto)
        );
    let critical_fallback_requested = usage_percent >= FORCE_CONTEXT_COMPRESSION_PERCENT
        || matches!(
            forced_trigger_type.as_ref(),
            Some(CompressionTriggerType::CriticalOverflow)
        );
    if !host_auto_requested && !critical_fallback_requested && !manual_requested {
        return Ok(false);
    }
    let legacy_vision_images = config
        .image_fallback
        .as_ref()
        .is_some_and(|fallback| fallback.mode == crate::ImageFallbackMode::Vision)
        && session
            .messages
            .iter()
            .filter(|message| !message.compressed)
            .any(transforms::has_image_parts);
    if prepared_output.is_none()
        && legacy_vision_images
        && llm.supports_vision(model_name).await
        && llm.vision_support_override(model_name).await != Some(true)
    {
        session
            .force_manual_compression
            .get_or_insert_with(String::new);
        emit_context_compression_status(event_tx, phase_label, "deferred_vision_transform").await;
        // Overflow recovery may retry through pre-turn preparation, which now
        // owns the sole paid transform and can reuse it for actual dispatch.
        return Ok(matches!(
            forced_trigger_type.as_ref(),
            Some(CompressionTriggerType::CriticalOverflow)
        ));
    }

    // Running tasks do not postpone maintenance past the shared trigger.
    // Message/tool protocol completeness is still checked by the planner.
    tracing::debug!(
        session_id,
        phase_label,
        input_limit = range.input_limit,
        headroom = range.headroom,
        trigger_tokens = range.trigger_tokens,
        target_tokens = range.target_tokens,
        "Resolved shared dynamic context compression range"
    );

    if pruning
        && !legacy_vision_images
        && host_auto_requested
        && !forced_requested
        && !manual_requested
        && Box::pin(tool_output_pruning::try_apply(
            session,
            config,
            model_name,
            tool_schemas,
            llm,
            budget,
            &counter,
            preflight.active_tokens,
        ))
        .await?
    {
        return Ok(false);
    }

    // Cheap estimates cannot attest a paid legacy rewrite or provider-native
    // replay. Those paths use the complete staged projection below instead.
    let cheap_shortcuts = !legacy_vision_images && session.provider_transcript.groups().is_empty();
    // The two shortcuts inspect the same retained fields. Only materialize
    // the active rows if either shortcut actually has savings to check.
    let mut cached_delta = None;
    let mut native_delta = |session: &Session| {
        *cached_delta.get_or_insert_with(|| {
            active_messages_for_budget(session)
                .iter()
                .fold(0u32, |total, message| {
                    total.saturating_add(provider_message_extra_tokens(message, &counter, true))
                })
        })
    };
    // For auto-triggered (non-critical, non-manual) compression, try lightweight
    // prompt section degradation first. If a section can be stripped, skip the
    // expensive LLM summarization pass entirely.
    if !message_summary
        && !pruning
        && cheap_shortcuts
        && host_auto_requested
        && !critical_fallback_requested
        && !manual_requested
        && !forced_requested
    {
        if let Some(degraded) = degrade_prompt_context_sections_for_overflow(session) {
            let after = estimate_context_compression_exposure_with_fixed_tokens(
                session,
                model_name,
                Some(budget),
                ledger_usage.tokens,
            );
            tracing::info!(
                session_id,
                phase_label,
                degraded,
                active_tokens = after.active_tokens,
                target_tokens = range.target_tokens,
                "Pre-summarization degradation checked against shared target"
            );
            let fixed = summary_boundary_fixed_tokens(
                session,
                config,
                model_name,
                tool_schemas,
                llm,
                budget,
                &counter,
                None,
            )
            .await?;
            if after
                .active_tokens
                .saturating_add(native_delta(session))
                .saturating_add(fixed)
                <= range.target_tokens
            {
                emit_context_compression_status(event_tx, phase_label, "degraded_sections").await;
                return Ok(true);
            }
        }
    }

    // Microcompact-first: estimate how many tokens prompt cache compaction would save.
    // Only skip the model when prompt-side compaction reaches the shared target.
    // Merely falling below the trigger would leave the context near capacity.
    if !message_summary
        && !pruning
        && cheap_shortcuts
        && host_auto_requested
        && !critical_fallback_requested
        && !manual_requested
        && !forced_requested
    {
        let summary_tokens = session
            .summary_for_prompt()
            .map(|s| counter.count_message(&bamboo_agent_core::Message::system(&s.content)))
            .unwrap_or(0);
        let savings = estimate_prompt_cache_savings_with_fixed_tokens(
            session,
            budget,
            &counter,
            summary_tokens,
            ledger_usage.tokens,
        );
        if savings > 0 {
            let fixed = summary_boundary_fixed_tokens(
                session,
                config,
                model_name,
                tool_schemas,
                llm,
                budget,
                &counter,
                None,
            )
            .await?;
            let projected = exposure
                .active_tokens
                .saturating_sub(savings)
                .saturating_add(native_delta(session))
                .saturating_add(fixed);
            let projected_pct =
                bamboo_compression::context_window_usage_percent(projected, compression_window);
            if projected <= range.target_tokens {
                tracing::info!(
                    "[{}] {} microcompact-first: skipping LLM summarization, prompt cache saves {} tokens (projected {:.1}%, target_tokens={})",
                    session_id, phase_label, savings, projected_pct, range.target_tokens
                );
                return Ok(false);
            }
        }
    }

    let trigger_type = if let Some(forced) = forced_trigger_type {
        forced
    } else if manual_requested {
        CompressionTriggerType::Manual
    } else if critical_fallback_requested {
        CompressionTriggerType::CriticalOverflow
    } else {
        CompressionTriggerType::Auto
    };

    let trigger_type_clone = trigger_type.clone();
    if can_schedule_background {
        // This request is advisory. Consume it at the boundary even when
        // candidate planning finds that there is nothing eligible to archive.
        session.force_manual_compression = None;
    }
    let activity = (!can_schedule_background)
        .then(|| {
            observe_compaction(
                config,
                session,
                user_command,
                if message_summary {
                    ContextManagementStrategy::MessageSummary
                } else {
                    ContextManagementStrategy::Summary
                },
            )
        })
        .flatten();
    let logical_pass_id = activity.as_ref().map_or_else(
        || uuid::Uuid::new_v4().to_string(),
        |attempt| attempt.id.clone(),
    );

    // Full summaries need the original tool exchanges, even if retrieval or
    // prose-only compaction hid them. A manual mode change must also work
    // without a new turn. Keep the original intact until the checkpoint.
    let rebuild = switching_summary && (!message_summary || user_command);
    let mut rebuilt;
    let mut destination = None;
    let session = if rebuild {
        rebuilt = session.reopened_compaction_history().map_err(|reason| {
            AgentError::Budget(format!("Cannot rebuild summary safely: {reason}"))
        })?;
        destination = Some(session);
        &mut *rebuilt
    } else {
        session
    };
    let active_non_system_count = session
        .messages
        .iter()
        .filter(|message| !message.compressed)
        .filter(|message| !matches!(message.role, Role::System))
        .count();
    if !message_summary && active_non_system_count < 3 {
        tracing::warn!(
            "[{}] {} context compression skipped: usage={:.1}%, auto_threshold={:.1}%, critical_threshold={}%, not enough active messages ({})",
            session_id,
            phase_label,
            usage_percent,
            auto_threshold,
            FORCE_CONTEXT_COMPRESSION_PERCENT,
            active_non_system_count
        );
        return Ok(false);
    }

    let compression_context_blocks =
        build_compression_context_blocks(session, config.app_data_dir.as_deref());
    // Only synchronous automatic summary attempts use the bound projection
    // and its no-progress memo. Background adoption keeps its own validation.
    let live_llm = llm;
    let projection_route = if automatic_summary
        && !can_schedule_background
        && (message_summary || session.supervisor_incarnation_id().is_some())
    {
        PrimarySummaryProjectionRoute::capture(live_llm)
    } else {
        None
    };
    let llm = projection_route
        .as_ref()
        .map_or(live_llm, |route| &route.snapshot);
    let mut projection_context_hashes = projection_route
        .as_ref()
        .filter(|_| automatic_message_summary)
        .map(|_| ProjectionContextHashes::fixed_projection());
    let additional_fixed_tokens = compression_context_blocks
        .iter()
        .fold(0u32, |total, block| {
            total.saturating_add(counter.count_message(&block.render_runtime_context_message()))
        })
        .saturating_add(
            super::stream_execution::build_exec_session_continuation_context_block(
                session,
                tool_schemas,
                config,
                // Reserve for a full catalog; deferred loading can only
                // make the continuation snapshot shorter.
                bamboo_domain::CapabilityLoadingMode::LegacyFullCatalog,
            )
            .map(|block| counter.count_message(&block.render_runtime_context_message()))
            .unwrap_or(0),
        )
        .max(
            summary_boundary_fixed_tokens(
                session,
                config,
                model_name,
                tool_schemas,
                llm,
                budget,
                &counter,
                projection_context_hashes.as_mut(),
            )
            .await?,
        );
    let (mut input_costs, stored_originals) =
        summary_provider_input_costs(session, config, llm.as_ref(), model_name, &counter).await;
    let build_candidate = if message_summary {
        build_message_summary_candidate_plan_with_input_costs
    } else {
        build_forced_compression_candidate_plan_with_input_costs
    };
    let plan_candidate = |input_costs: &HashMap<&str, u32>| {
        build_candidate(
            session,
            model_name,
            Some(budget),
            config.summary_target_ratio,
            trigger_type_clone.clone(),
            additional_fixed_tokens,
            input_costs,
        )
    };
    let mut candidate = plan_candidate(&input_costs);
    let can_refine_originals = !stored_originals.is_empty()
        && matches!(
            candidate,
            Err(CompressionPlanError::ProtectedContentExceedsTarget { .. })
        );
    if let Some(reader) = config
        .attachment_reader
        .as_deref()
        .filter(|_| can_refine_originals)
    {
        // Try without the unknown stored-image costs to find the rows that
        // would survive. The draft is used only to select local reads.
        let mut draft_costs = input_costs.clone();
        for original in &stored_originals {
            let tokens = draft_costs.entry(original.message_id).or_default();
            *tokens = tokens.saturating_sub(ORIGINAL_IMAGE_MAX_PATCHES);
        }
        if let Ok(archived) = plan_candidate(&draft_costs).map(|draft| {
            draft
                .compressed_message_ids
                .into_iter()
                .collect::<HashSet<_>>()
        }) {
            for original in stored_originals {
                if archived.contains(original.message_id) {
                    continue;
                }
                let Ok(Some((bytes, mime))) = reader
                    .read_attachment(original.session_id, original.attachment_id)
                    .await
                else {
                    continue;
                };
                if mime.starts_with("image/") {
                    let prefix_len = bytes
                        .len()
                        .min(MAX_INLINE_IMAGE_HEADER_BASE64_BYTES / 4 * 3);
                    if let Some(patches) = estimate_original_image_patches(&bytes[..prefix_len]) {
                        let tokens = input_costs.entry(original.message_id).or_default();
                        *tokens = tokens
                            .saturating_sub(ORIGINAL_IMAGE_MAX_PATCHES)
                            .saturating_add(patches);
                    }
                }
            }
            candidate = plan_candidate(&input_costs);
        }
    }
    let candidate = match candidate {
        Ok(candidate) => candidate,
        Err(reason @ CompressionPlanError::MessageSummaryPendingToolResults) => {
            tracing::debug!(
                session_id,
                phase_label,
                "Message summary deferred until the current tool batch is complete"
            );
            emit_context_compression_status(event_tx, phase_label, "deferred_tool_protocol").await;
            if user_command {
                return Err(AgentError::Budget(reason.to_string()));
            }
            return Ok(false);
        }
        Err(
            reason @ (CompressionPlanError::ProtectedContentExceedsTarget { .. }
            | CompressionPlanError::MessageSummaryToolProtocol { .. }),
        ) if user_command => return Err(AgentError::Budget(reason.to_string())),
        Err(reason) => {
            if let CompressionPlanError::ProtectedContentExceedsTarget {
                projected_tokens, ..
            } = &reason
            {
                // Planning runs even without a summary route. Preserve the
                // existing bounded-window refit for ordinary requests that
                // never had optional summary recovery to decline.
                if automatic_summary
                    && (session.supervisor_incarnation_id().is_some()
                        || matches!(resolve_summary_model_route(config, llm), Ok(Some(_))))
                {
                    round_deadline.protect();
                    if let Some(attempt) = activity.clone().or_else(|| {
                        config
                            .context_compactions
                            .as_ref()
                            .map(|r| r.begin(session))
                    }) {
                        attempt.diagnostic(round_deadline.track(Recovery::new(
                            session,
                            config.context_management.strategy,
                            phase_label,
                            budget,
                            preflight.active_tokens,
                            Some(*projected_tokens),
                        )));
                        attempt.record_outcome("skipped");
                    }
                }
            }
            tracing::warn!(
                "[{}] {} context compression pass {} candidate planning failed before summarization: {}",
                session_id,
                phase_label,
                logical_pass_id,
                reason
            );
            let status = format!("failed_candidate_plan:{reason}");
            emit_context_compression_status(event_tx, phase_label, &status).await;
            return Ok(false);
        }
    };
    let diagnostic = Recovery::new(
        session,
        config.context_management.strategy,
        phase_label,
        budget,
        preflight.active_tokens,
        Some(candidate.planned_floor()),
    );
    if let Some(attempt) = activity.as_ref().filter(|_| automatic_summary) {
        attempt.arm_deadline(diagnostic.clone());
    }
    let automatic_cancel = cancel_token.filter(|_| automatic_summary);
    let timing = logging::SummaryTiming::start(&logical_pass_id);

    // Small, verified prose can be retained without a model call. An
    // advisory pass still has to wait for the next adoption boundary.
    let exact = if message_summary
        && base_compression_instructions(session, config).is_none()
        && !config
            .hook_runner
            .has_hooks_for(AgentHookPoint::BeforeCompression)
    {
        super::continuity::exact_prose(session, &candidate, budget)
    } else {
        None
    };
    let assembled = exact.is_some();
    if message_summary
        && (candidate.messages_to_summarize.is_empty() || (assembled && !can_schedule_background))
    {
        let summary = if let Some(content) = exact {
            content
        } else if candidate.merge_existing_summary {
            session
                .summary_for_prompt()
                .map(|summary| summary.content.clone())
                .unwrap_or_default()
        } else {
            String::new()
        };
        let mut plan = finalize_compression_candidate_plan(session, candidate, summary)
            .map_err(|error| AgentError::Budget(error.to_string()))?;
        timing.stage("validating");
        plan.exact_prose = assembled;
        plan.logical_pass_id = Some(logical_pass_id);
        if let Some(activity) = &activity {
            activity.set_phase(CompactionPhase::Validating);
        }
        let deadline = start_round_summary_deadline(automatic_summary, round_deadline);
        let projected_tokens = projected_summary_request_tokens(
            session,
            &plan,
            config,
            model_name,
            session_id,
            tool_schemas,
            live_llm,
            budget,
            &counter,
            None,
        );
        let projected_tokens =
            match await_summary_step(projected_tokens, automatic_cancel, deadline).await {
                Ok(projected) => projected,
                Err(interruption) => {
                    return finish_interrupted_summary(
                        round_deadline,
                        &timing,
                        activity.as_deref(),
                        event_tx,
                        phase_label,
                        None,
                        interruption,
                    );
                }
            };
        let (projected_tokens, prepared_context) = match projected_tokens {
            Ok(prepared) => prepared,
            Err(error) => {
                emit_summary_terminal_status(
                    event_tx,
                    phase_label,
                    None,
                    &format!("failed_postcondition:{error}"),
                    automatic_summary,
                )
                .await;
                return Err(error);
            }
        };
        if assembled
            && (prepared_context.truncation_occurred || projected_tokens >= preflight.active_tokens)
        {
            emit_context_compression_status(event_tx, phase_label, "skipped").await;
            return Ok(false);
        }
        if projected_tokens > range.target_tokens {
            emit_summary_terminal_status(
                event_tx, phase_label, None,
                &format!("failed_postcondition:provider request exceeds target (projected={projected_tokens}, target={})", range.target_tokens),
                automatic_summary,
            ).await;
            return command_target_outcome(user_command, projected_tokens, range.target_tokens);
        }
        plan.active_usage_after_percent =
            bamboo_compression::context_window_usage_percent(projected_tokens, compression_window);
        plan.projection = Some(bamboo_domain::CompressionProjection {
            before: preflight.active_tokens,
            after: projected_tokens,
        });
        plan.context_pressure_after = budget.context_pressure(projected_tokens);
        plan.active_usage_before_percent = usage_percent;
        if let Some(interruption) = summary_interruption(cancel_token, deadline) {
            return finish_interrupted_summary(
                round_deadline,
                &timing,
                activity.as_deref(),
                event_tx,
                phase_label,
                None,
                interruption,
            );
        }
        if !user_command {
            if let Some(activity) = &activity {
                activity.saving();
            }
        }
        let changed = match commit_message_summary_plan(session, config, &plan).await {
            Ok(changed) => changed,
            Err(error) => {
                if let Some(activity) = &activity {
                    activity.record_outcome("failed_checkpoint");
                }
                emit_context_compression_status(event_tx, phase_label, "failed_checkpoint").await;
                return Err(error);
            }
        };
        if changed > 0 {
            if let Some(live) = destination {
                session
                    .compression_events
                    .last_mut()
                    .expect("summary event")
                    .rebuilt_from_history = true;
                *live = session.clone();
            }
            if let Some(output) = prepared_output {
                *output = Some(prepared_context);
            }
            emit_context_compression_status(event_tx, phase_label, "completed").await;
            let tokens_saved = archived_message_tokens_saved(session, &plan);
            if let Some(tx) = event_tx {
                let _ = tx
                    .send(summary_receipt(
                        changed,
                        tokens_saved,
                        usage_percent,
                        plan.active_usage_after_percent,
                        &plan.trigger_type,
                    ))
                    .await;
                publish_applied_compaction_usage(session, tx);
            }
            if let Some(collector) = config.metrics_collector.as_ref() {
                collector.context_compressed(
                    session_id,
                    session
                        .agent_runtime_state
                        .as_ref()
                        .and_then(|state| state.round.last_round_id.clone())
                        .unwrap_or_else(|| session_id.to_string()),
                    changed as u32,
                    tokens_saved,
                    usage_percent,
                    plan.active_usage_after_percent,
                    summary_trigger_label(&plan.trigger_type),
                    0,
                );
            }
        }
        return Ok(changed > 0);
    }

    let route = match resolve_summary_model_route(config, llm) {
        Ok(Some(route)) => route,
        Ok(None) => {
            emit_summary_terminal_status(
                event_tx,
                phase_label,
                None,
                "skipped_no_background_model",
                automatic_summary || can_schedule_background,
            )
            .await;
            if user_command {
                return Err(AgentError::Budget(
                    "No task-summary model is available".into(),
                ));
            }
            return Ok(false);
        }
        Err(error) => {
            emit_summary_terminal_status(
                event_tx,
                phase_label,
                None,
                &format!("failed_model_resolution:{error}"),
                automatic_summary || can_schedule_background,
            )
            .await;
            if can_schedule_background {
                return Ok(false);
            }
            return Err(AgentError::Budget(format!(
                "Task-summary model resolution failed: {error}"
            )));
        }
    };

    let mut hook_compression_instructions = Vec::new();
    if config
        .hook_runner
        .has_hooks_for(AgentHookPoint::BeforeCompression)
    {
        let trigger = match &trigger_type {
            CompressionTriggerType::Manual => "manual",
            CompressionTriggerType::CriticalOverflow => "forced_overflow_recovery",
            CompressionTriggerType::Auto => "threshold",
        };
        let payload = HookPayload::Compression {
            estimated_tokens: active_tokens,
            usage_percent,
            max_context_tokens: compression_window,
            trigger_context_tokens: range.trigger_tokens,
            trigger: trigger.to_string(),
            phase: phase_label.to_string(),
        };
        let mut hook_runtime_state = session
            .agent_runtime_state
            .clone()
            .unwrap_or_else(|| AgentRuntimeState::new(session_id));
        let hook_outcome = config
            .hook_runner
            .run_observer_hooks(
                AgentHookPoint::BeforeCompression,
                &payload,
                session,
                &mut hook_runtime_state,
                event_tx,
            )
            .await;
        if !message_summary {
            hook_compression_instructions = hook_outcome.injected_contexts;
        }
        session.agent_runtime_state = Some(hook_runtime_state);
    }

    let existing_summary = session
        .summary_for_prompt()
        .filter(|_| candidate.merge_existing_summary)
        .map(|summary| summary.content.clone());
    // Legacy summary honors compact_context instructions. MessageSummary
    // discards tool arguments, including this out-of-band copy of them.
    let compression_instructions = session
        .force_manual_compression
        .as_deref()
        .filter(|_| !message_summary)
        .filter(|v| !v.trim().is_empty())
        .map(String::from)
        .or_else(|| base_compression_instructions(session, config));
    let compression_instructions =
        merge_compression_instructions(compression_instructions, hook_compression_instructions);

    let pressure = if automatic_summary && config.context_compactions.is_some() {
        summary_recovery::pressure(
            session,
            config,
            model_name,
            &route,
            &compression_instructions,
            diagnostic.clone(),
        )
    } else {
        None
    };
    if let (Some(registry), Some(pressure)) = (&config.context_compactions, &pressure) {
        if let Some(deferred) = registry.deferred(session, pressure) {
            let attempt = activity.clone().unwrap_or_else(|| registry.begin(session));
            attempt.diagnostic(round_deadline.track(deferred));
            attempt.record_outcome("skipped");
            if let Some(tx) = event_tx {
                let _ = tx.try_send(context_compression_status(
                    phase_label,
                    "deferred_no_progress",
                ));
            }
            return Ok(false);
        }
    }
    if let Some(jobs) = background_jobs.filter(|_| can_schedule_background) {
        publish_compaction_pressure(
            session,
            event_tx,
            budget,
            preflight.active_tokens,
            usage_percent,
        );
        Box::pin(background_summary::start(
            jobs,
            session,
            config,
            candidate,
            pressure,
            route,
            exact,
            existing_summary,
            compression_instructions,
            logical_pass_id,
            cancel_token,
            event_tx,
        ))
        .await;
        return Ok(false);
    }

    // BeforeCompression observers retain their own execution and timeout policy.
    let start = Instant::now();
    let deadline = start_round_summary_deadline(automatic_summary, round_deadline);
    let summary_model = route.model.as_str();
    let summary_provider = &route.provider;
    let summary_model_budget = super::token_budget::resolve_auxiliary_token_budget(
        config,
        summary_model,
        summary_provider.as_ref(),
    );
    let summary_model_budget =
        match await_summary_step(summary_model_budget, automatic_cancel, deadline).await {
            Ok(budget) => budget,
            Err(SummaryInterruption::Cancelled) => {
                timing.interrupted(phase_label, "cancelled");
                return Err(AgentError::Cancelled);
            }
            Err(interruption) => {
                return finish_interrupted_summary(
                    round_deadline,
                    &timing,
                    activity.as_deref(),
                    event_tx,
                    phase_label,
                    None,
                    interruption,
                );
            }
        };
    let summary_request_budget = SummaryRequestBudget::from_token_budget(
        &summary_model_budget,
        config.summary_safe_window_percent,
        candidate.target_summary_tokens,
        candidate.summary_target_ratio,
    );
    let attempt = if automatic_message_summary {
        candidate
            .message_summary_fingerprint()
            .and_then(|candidate| {
                let QueuedRouteIdentity::Stable(provider) = queued_identity_for(summary_provider)
                else {
                    return None;
                };
                // Compression dispatches through the live handle. Suppression
                // needs a route whose identity stays valid through that dispatch.
                if !matches!(summary_provider.queued_provider_snapshot(), Ok(None)) {
                    return None;
                }
                let mut hasher = DefaultHasher::new();
                (
                    candidate,
                    &session.id,
                    session.created_at,
                    session.conversation_revision(),
                    model_name,
                    summary_model,
                    summary_provider.default_compression_reasoning_effort(summary_model),
                    &compression_instructions,
                )
                    .hash(&mut hasher);
                (
                    summary_request_budget.context_window_tokens,
                    summary_request_budget.context_window_is_estimate,
                    summary_request_budget.max_input_tokens,
                    summary_request_budget.max_output_tokens,
                    summary_request_budget.safety_margin_tokens,
                    summary_request_budget.safe_window_percent,
                    summary_request_budget.target_summary_tokens,
                    summary_request_budget.target_ratio.to_bits(),
                )
                    .hash(&mut hasher);
                Some(AutomaticMessageSummaryAttempt::new(
                    hasher.finish(),
                    &provider,
                ))
            })
    } else {
        None
    };
    if projection_route
        .as_ref()
        .is_some_and(|route| !route.is_current(live_llm))
    {
        emit_summary_terminal_status(
            event_tx,
            phase_label,
            None,
            SUMMARY_PRIMARY_ROUTE_CHANGED,
            automatic_summary,
        )
        .await;
        return Ok(false);
    }
    let projection = attempt.as_ref().and_then(|_| {
        summary_projection_attempt(
            projection_context_hashes?,
            session,
            tool_schemas,
            budget,
            config,
            projection_route.as_ref()?,
        )
    });
    let mut resume_maps = HashSet::new();
    let repeated = attempt.as_ref().and_then(|attempt| {
        let mut previous = config.automatic_message_summary_no_progress.lock();
        match previous.as_mut() {
            Some(AutomaticMessageSummaryNoProgress::AboveTarget(previous))
                if previous.matches(attempt) =>
            {
                Some(Reason::AboveTarget)
            }
            Some(AutomaticMessageSummaryNoProgress::ProviderRequestAboveTarget {
                summary,
                projection: previous,
            }) if summary.matches(attempt)
                && projection
                    .as_ref()
                    .is_some_and(|(current, _)| previous.matches(current)) =>
            {
                Some(Reason::AboveTarget)
            }
            Some(AutomaticMessageSummaryNoProgress::TimedOut {
                summary,
                resume_maps: saved,
            }) if summary.matches(attempt) => {
                // Claim at most one continuation. The existing round deadline
                // prevents a timeout from starting another pass in this round.
                resume_maps = std::mem::take(saved);
                resume_maps.is_empty().then_some(Reason::Deadline)
            }
            _ => None,
        }
    });
    if let Some(reason) = repeated {
        if cancel_token.is_some_and(CancellationToken::is_cancelled) {
            return Err(AgentError::Cancelled);
        }
        if reason == Reason::Deadline {
            // A timed-out attempt has a terminal receipt already.
            round_deadline.protect_after_timeout();
            return Ok(false);
        }
        round_deadline.protect();
        if let Some(tx) = event_tx {
            let _ = tx.try_send(context_compression_status(
                phase_label,
                "deferred_no_progress",
            ));
        }
        return Ok(false);
    }
    // A bounded pass is a single archive transaction even when it uses several
    // provider requests. Any failed map/reduce stage must surface without
    // substituting a heuristic summary, otherwise the caller could archive a
    // candidate set after only part of the source was successfully processed.
    // The mid-turn caller treats this as best-effort (#238). Pre-turn may
    // continue after a recoverable automatic failure if the whole prompt fits.
    let summarizer = make_context_summarizer(
        Arc::clone(summary_provider),
        summary_model.to_string(),
        existing_summary,
        compression_instructions,
        if message_summary {
            Vec::new()
        } else {
            // Current external memory is counted for normal inference, while
            // copying it into a durable summary would defeat later withdrawal.
            compression_context_blocks
                .into_iter()
                .filter(|block| block.block_type != bamboo_domain::ContextBlockType::ExternalMemory)
                .collect()
        },
    )
    .with_request_budget(summary_request_budget);
    let mut summarizer =
        summarizer.with_logical_pass_context(logical_pass_id.clone(), phase_label.to_string());
    summarizer.rebuild_part = config.rebuild_summary_part.clone();
    summarizer.segments = crate::llm_summarizer::SegmentHistory::new(
        config.storage.clone(),
        session,
        route.digest,
        message_summary,
        activity.as_ref().map(|a| a.reused_parts.clone()),
    );
    if let Some(registry) = &config.context_compactions {
        summarizer.enable_resume(
            registry.parts.clone(),
            session,
            &candidate.messages_to_summarize,
        );
    }
    let cached_maps = attempt
        .as_ref()
        .map(|_| summarizer.completed_retry_maps())
        .unwrap_or_default();
    if !resume_maps.is_empty() && !summarizer.pin_retry_maps(&resume_maps) {
        // Expired, evicted or no longer bound to this request. Do not pay
        // to regenerate the original maps on a timeout continuation.
        round_deadline.protect_after_timeout();
        return Ok(false);
    }
    {
        let stage = timing.clone();
        let progress_tx = event_tx.cloned();
        let observed = activity.clone();
        let progress_phase = phase_label.to_string();
        summarizer = summarizer.with_progress_callback(Arc::new(
            move |progress: &crate::llm_summarizer::SummarizationProgress| {
                stage.stage(&progress.stage);
                if let Some(observed) = &observed {
                    let part = progress.stage_index;
                    let total = progress.stage_count;
                    let phase = if progress.stage.ends_with("reduce") {
                        CompactionPhase::Merging { part, total }
                    } else {
                        CompactionPhase::Summarizing { part, total }
                    };
                    observed.set_phase(phase);
                }
                if let Some(progress_tx) = &progress_tx {
                    let status = format!(
                        "{}:{}/{} input={} output={} safe={} model_limit={}",
                        progress.stage,
                        progress.stage_index,
                        progress.stage_count,
                        progress.estimated_input_tokens,
                        progress.max_output_tokens,
                        progress.safe_request_tokens,
                        progress.model_context_tokens,
                    );
                    let _ = progress_tx.try_send(AgentEvent::ContextCompressionStatus {
                        phase: progress_phase.clone(),
                        status,
                    });
                }
            },
        ));
    }
    let start_events = start_summary_events(
        event_tx,
        phase_label,
        cancel_token.is_some() || deadline.is_some(),
    );
    let terminal = match await_summary_step(start_events, cancel_token, deadline).await {
        Ok(terminal) => terminal,
        Err(SummaryInterruption::Cancelled) => {
            timing.interrupted(phase_label, "cancelled");
            return Err(AgentError::Cancelled);
        }
        Err(interruption) => {
            return finish_interrupted_summary(
                round_deadline,
                &timing,
                activity.as_deref(),
                event_tx,
                phase_label,
                None,
                interruption,
            );
        }
    };
    publish_compaction_pressure(
        session,
        event_tx,
        budget,
        preflight.active_tokens,
        usage_percent,
    );
    // A durable event supersedes this provisional outcome. It is only
    // exposed on drop if the base has not changed.
    if let Some(activity) = &activity {
        activity.record_outcome("failed");
    }
    let summarize = summarizer.summarize_with_report(&candidate.messages_to_summarize);
    let summary = match await_summary_step(summarize, cancel_token, deadline).await {
        Ok(summary) => summary,
        Err(interruption) => {
            // Preserve the timeout across the tool-to-next-round boundary
            // when the actual summary request remains the same.
            if let Some(attempt) =
                attempt.filter(|_| matches!(&interruption, SummaryInterruption::Deadline))
            {
                let completed = summarizer.completed_retry_maps();
                // A completed map is useful progress even if reduction timed
                // out. Another stalled reduction alone never earns a retry.
                *config.automatic_message_summary_no_progress.lock() =
                    Some(AutomaticMessageSummaryNoProgress::TimedOut {
                        summary: attempt,
                        resume_maps: if completed.len() > cached_maps.len()
                            && completed.is_superset(&cached_maps)
                        {
                            completed
                        } else {
                            HashSet::new()
                        },
                    });
            }
            return finish_interrupted_summary(
                round_deadline,
                &timing,
                activity.as_deref(),
                event_tx,
                phase_label,
                terminal,
                interruption,
            );
        }
    };
    let summary_report = match summary {
        Ok(report) => report,
        Err(error) => {
            tracing::warn!(
                logical_pass_id = %logical_pass_id,
                phase = phase_label,
                error = %error,
                "Bounded context compression failed before commit"
            );
            let (status, error) = match error {
                ref reason if summary_reasoning_rejected(reason) => {
                    if let Some(activity) = &activity {
                        activity.record_outcome("reasoning_unsupported");
                    }
                    (
                        "failed_summary_reasoning".to_string(),
                        AgentError::ContextSummaryReasoningUnsupported,
                    )
                }
                BudgetError::EmptySummaryResponse { .. }
                | BudgetError::IncompleteSummaryResponse { .. } => (
                    "failed_empty_summary".to_string(),
                    AgentError::EmptyContextSummary,
                ),
                BudgetError::SummaryOutputLimitMissing { model } => (
                    "failed_missing_output_limit".to_string(),
                    AgentError::ContextSummaryOutputLimitMissing { model },
                ),
                error => {
                    let detail = error.to_string();
                    let status = format!("failed:{detail}");
                    let error = if automatic_summary && phase_label == "pre-turn" {
                        AgentError::ContextSummaryGeneration(detail)
                    } else {
                        AgentError::Budget(detail)
                    };
                    (status, error)
                }
            };
            emit_summary_terminal_status(
                event_tx,
                phase_label,
                terminal,
                &status,
                automatic_summary,
            )
            .await;
            return Err(error);
        }
    };

    if let Some(activity) = &activity {
        activity.set_phase(CompactionPhase::Validating);
    }
    timing.stage("validating");
    let (checked, quality) = super::continuity::review::generated(
        session,
        &candidate,
        budget.compression_window_tokens(),
        summary_report.content,
    );
    // Only the originating, observed turn can wait for a choice. A legacy
    // client, background job, manual command or real overflow never waits.
    let observed = activity.as_deref().filter(|attempt| {
        automatic_summary
            && phase_label == "pre-turn"
            && prepared_output.is_some()
            && !switching_summary
            && !legacy_vision_images
            && config.persistence.is_some()
            && projection_route.is_some()
            && attempt.watched()
            && session.supervisor_incarnation_id().is_some()
    });
    let finalized = if observed.is_some() {
        candidate.preview_above_target(session, checked)
    } else {
        finalize_compression_candidate_plan(session, candidate, checked).map(|plan| (plan, 0))
    };
    let (mut plan, estimated) = match finalized {
        Ok(plan) => plan,
        Err(reason) => {
            if let Some(attempt) = attempt
                .filter(|_| matches!(&reason, CompressionPlanError::SummaryExceedsTarget { .. }))
            {
                *config.automatic_message_summary_no_progress.lock() =
                    Some(AutomaticMessageSummaryNoProgress::AboveTarget(attempt));
            }
            tracing::warn!(
                "[{}] {} context compression attempted (usage={:.1}%) but plan build failed: {}",
                session_id,
                phase_label,
                usage_percent,
                reason
            );
            if let CompressionPlanError::SummaryExceedsTarget {
                projected_tokens, ..
            } = &reason
            {
                summary_recovery::reject(
                    session,
                    config,
                    activity.as_deref(),
                    pressure,
                    round_deadline.track(diagnostic.rejected("finalization", *projected_tokens)),
                );
            }
            let status = format!("failed_postcondition:{reason}");
            emit_summary_terminal_status(
                event_tx,
                phase_label,
                terminal,
                &status,
                automatic_summary,
            )
            .await;
            if user_command {
                if let CompressionPlanError::SummaryExceedsTarget {
                    projected_tokens,
                    target_tokens,
                } = reason
                {
                    return command_target_outcome(true, projected_tokens, target_tokens);
                }
                return Err(AgentError::Budget(reason.to_string()));
            }
            return Ok(false);
        }
    };
    let mut final_context_hashes = projection
        .as_ref()
        .map(|_| ProjectionContextHashes::final_projection());
    let projected_tokens = projected_summary_request_tokens(
        session,
        &plan,
        config,
        model_name,
        session_id,
        tool_schemas,
        llm,
        budget,
        &counter,
        final_context_hashes.as_mut(),
    );
    let projected_tokens =
        match await_summary_step(projected_tokens, automatic_cancel, deadline).await {
            Ok(projected) => projected,
            Err(interruption) => {
                return finish_interrupted_summary(
                    round_deadline,
                    &timing,
                    activity.as_deref(),
                    event_tx,
                    phase_label,
                    terminal,
                    interruption,
                );
            }
        };
    if projection_route
        .as_ref()
        .is_some_and(|route| !route.is_current(live_llm))
    {
        emit_summary_terminal_status(
            event_tx,
            phase_label,
            terminal,
            SUMMARY_PRIMARY_ROUTE_CHANGED,
            automatic_summary,
        )
        .await;
        return Ok(false);
    }
    let (projected_tokens, mut prepared_context) = match projected_tokens {
        Ok(prepared) => prepared,
        Err(error) => {
            emit_summary_terminal_status(
                event_tx,
                phase_label,
                terminal,
                &format!("failed_postcondition:{error}"),
                automatic_summary,
            )
            .await;
            return Err(error);
        }
    };
    let misses_target = projected_tokens > range.target_tokens || estimated > range.target_tokens;
    let mut less = false;
    if let Some(attempt) = observed.filter(|_| {
        misses_target
            && !prepared_context.truncation_occurred
            && projected_tokens > range.target_tokens
            && estimated < range.input_limit
    }) {
        // A concurrent append can invalidate even an approved preview.
        // Keep all original evidence through rebase, late refit and dispatch.
        round_deadline.protect();
        timing.stage("decision");
        let decision = Box::pin(summary_recovery::choose(
            attempt,
            diagnostic.clone().rejected("projection", projected_tokens),
            session,
            config,
            model_name,
            tool_schemas,
            llm,
            budget,
            &counter,
            &plan,
            projected_tokens,
            event_tx,
        ));
        let result = await_summary_step(decision, automatic_cancel, deadline).await;
        attempt.stop_offer();
        match result {
            Ok(Some(rechecked))
                if projection_route
                    .as_ref()
                    .is_some_and(|route| route.is_current(live_llm))
                    && summary_recovery::model_is_current(session, config) =>
            {
                // A durable archive supersedes this provisional diagnostic.
                // A rebase leaves it observable through the intact fit check.
                attempt.diagnostic(
                    round_deadline
                        .track(diagnostic.clone().rejected("projection", projected_tokens)),
                );
                prepared_context = rechecked;
                less = true;
            }
            Err(interruption) => {
                return finish_interrupted_summary(
                    round_deadline,
                    &timing,
                    activity.as_deref(),
                    event_tx,
                    phase_label,
                    terminal,
                    interruption,
                )
            }
            _ => {}
        }
    }
    if misses_target && !less {
        summary_recovery::reject(
            session,
            config,
            activity.as_deref(),
            pressure,
            round_deadline.track(if projected_tokens > range.target_tokens {
                diagnostic.rejected("projection", projected_tokens)
            } else {
                diagnostic.rejected("finalization", estimated)
            }),
        );
        let unchanged_projection = projection.zip(final_context_hashes).and_then(
            |((attempt, live_context), final_context)| {
                // A rejection under changed live inputs says nothing about the
                // earlier request and must not suppress a future attempt there.
                (live_context == final_context.finish().1).then_some(attempt)
            },
        );
        if let Some((summary, projection)) = attempt.zip(unchanged_projection) {
            *config.automatic_message_summary_no_progress.lock() = Some(
                AutomaticMessageSummaryNoProgress::ProviderRequestAboveTarget {
                    summary,
                    projection,
                },
            );
        }
        emit_summary_terminal_status(
            event_tx, phase_label, terminal,
            &format!("failed_postcondition:provider request exceeds target (projected={projected_tokens}, target={})", range.target_tokens),
            automatic_summary,
        ).await;
        return command_target_outcome(user_command, projected_tokens, range.target_tokens);
    }
    plan.active_usage_after_percent =
        bamboo_compression::context_window_usage_percent(projected_tokens, compression_window);
    plan.projection = Some(bamboo_domain::CompressionProjection {
        before: preflight.active_tokens,
        after: projected_tokens,
    });
    plan.context_pressure_after = budget.context_pressure(projected_tokens);
    plan.active_usage_before_percent = usage_percent;
    plan.summary_budget_clamped |= summary_report.budget_clamped;
    plan.summary_budget_clamp_reason = summary_report
        .budget_clamp_reason
        .or(plan.summary_budget_clamp_reason);
    plan.quality = quality;
    plan.summary_parts = summarizer.take_map_receipts();
    plan.summarization_map_calls = summary_report.map_calls;
    plan.summarization_reduce_calls = summary_report.reduce_calls;
    plan.summarization_fallback_used = summary_report.fallback_used;
    plan.compressed_less = less;
    plan.logical_pass_id = Some(logical_pass_id);

    let elapsed = start.elapsed();
    let latency_ms = elapsed.as_millis() as u64;
    let compression_ratio = if plan.active_usage_after_percent > 0.0 {
        plan.active_usage_before_percent / plan.active_usage_after_percent
    } else {
        0.0
    };
    plan.compression_ratio = compression_ratio;
    plan.model_used = Some(summary_model.to_string());
    plan.latency_ms = latency_ms;

    // Once the existing checkpoint starts, let it finish its fenced write.
    if let Some(interruption) = summary_interruption(cancel_token, deadline) {
        return finish_interrupted_summary(
            round_deadline,
            &timing,
            activity.as_deref(),
            event_tx,
            phase_label,
            terminal,
            interruption,
        );
    }
    if !user_command {
        if let Some(activity) = &activity {
            activity.saving();
            activity.record_outcome("failed_checkpoint");
        }
    }
    if less {
        // The live turn can still contain the permission and tool exposure
        // bookkeeping normally checkpointed just before provider dispatch.
        // Synchronize via that same append-safe writer, then *reject* the
        // preview if any provider-relevant state was adopted during the save.
        let before = summary_prepared_provider_state(session)?;
        let mut staged = Box::new(session.clone());
        let persistence = config
            .persistence
            .as_ref()
            .expect("observed recovery requires a writer");
        if let Err(error) = persistence.checkpoint_runtime_session(&mut staged).await {
            send_summary_terminal_status(event_tx, phase_label, terminal, "failed_checkpoint");
            return Err(AgentError::Budget(format!(
                "Could not stabilize the current turn for summary recovery: {error}"
            )));
        }
        *session = *staged;
        if summary_prepared_provider_state(session)? != before
            || !summary_recovery::model_is_current(session, config)
            || projection_route
                .as_ref()
                .is_none_or(|route| !route.is_current(live_llm))
        {
            if let Some(attempt) = &activity {
                attempt.record_outcome("skipped");
            }
            send_summary_terminal_status(event_tx, phase_label, terminal, "skipped");
            return Ok(false);
        }
        if let Some(interruption) = summary_interruption(cancel_token, deadline) {
            return finish_interrupted_summary(
                round_deadline,
                &timing,
                activity.as_deref(),
                event_tx,
                phase_label,
                terminal,
                interruption,
            );
        }
    }
    let commit = if message_summary {
        commit_message_summary_plan(session, config, &plan).await
    } else {
        commit_full_summary_plan(
            session,
            config,
            &plan,
            prepared_output.is_some(),
            destination.take(),
        )
        .await
    };
    let compressed_count = match commit {
        Ok(0) => {
            if let Some(activity) = &activity {
                activity.record_outcome("skipped");
            }
            emit_summary_terminal_status(
                event_tx,
                phase_label,
                terminal,
                "skipped",
                automatic_summary,
            )
            .await;
            return Ok(false);
        }
        Ok(count) => count,
        Err(error) => {
            emit_summary_terminal_status(
                event_tx,
                phase_label,
                terminal,
                &format!("failed_postcondition:{error}"),
                automatic_summary,
            )
            .await;
            return Err(error);
        }
    };
    if let Some(live) = destination {
        session
            .compression_events
            .last_mut()
            .expect("summary event")
            .rebuilt_from_history = true;
        *live = session.clone();
    }
    if let Some(output) = prepared_output {
        *output = Some(prepared_context);
    }

    tracing::info!(
        "[{}] {} context compression applied: usage={:.1}%, auto_threshold={:.1}%, critical_threshold={}%, compressed_messages={}, usage_after_context_window={:.1}%",
        session_id,
        phase_label,
        usage_percent,
        auto_threshold,
        FORCE_CONTEXT_COMPRESSION_PERCENT,
        compressed_count,
        plan.active_usage_after_percent
    );
    emit_summary_terminal_status(
        event_tx,
        phase_label,
        terminal,
        "completed",
        automatic_summary,
    )
    .await;

    let saved_counter = TiktokenTokenCounter::default();
    let tokens_saved = if message_summary {
        archived_message_tokens_saved(session, &plan)
    } else {
        saved_counter
            .count_messages(&plan.messages_to_summarize)
            .saturating_sub(plan.summary_tokens)
    };

    if let Some(tx) = event_tx {
        let _ = tx
            .send(summary_receipt(
                compressed_count,
                tokens_saved,
                usage_percent,
                plan.active_usage_after_percent,
                &trigger_type,
            ))
            .await;
        publish_applied_compaction_usage(session, tx);
    }

    // Emit metrics event for observability.
    if let Some(collector) = config.metrics_collector.as_ref() {
        collector.context_compressed(
            session_id,
            session
                .agent_runtime_state
                .as_ref()
                .and_then(|state| state.round.last_round_id.clone())
                .unwrap_or_else(|| session_id.to_string()),
            compressed_count as u32,
            tokens_saved,
            usage_percent,
            plan.active_usage_after_percent,
            summary_trigger_label(&trigger_type),
            latency_ms,
        );
    }

    // Clear manual compression flag after successful compression.
    session.force_manual_compression = None;
    Ok(true)
}

fn command_target_outcome(
    user_command: bool,
    projected_tokens: u32,
    target_tokens: u32,
) -> Result<bool, AgentError> {
    if user_command {
        return Err(AgentError::ContextSummaryTarget {
            projected: projected_tokens,
            target: target_tokens,
        });
    }
    Ok(false)
}

fn archived_message_tokens_saved(session: &Session, plan: &CompressionPlan) -> u32 {
    let ids = plan.compressed_message_ids.iter().collect::<HashSet<_>>();
    let originals = session
        .messages
        .iter()
        .filter(|message| ids.contains(&message.id))
        .cloned()
        .collect::<Vec<_>>();
    TiktokenTokenCounter::default()
        .count_messages(&originals)
        .saturating_sub(plan.summary_tokens)
}

/// The runtime writer can merge newly admitted state. Do not expose a
/// speculative projection on failed I/O or reuse a stale prepared request.
async fn commit_full_summary_plan(
    session: &mut Session,
    config: &AgentLoopConfig,
    plan: &CompressionPlan,
    prepared: bool,
    destination: Option<&mut Session>,
) -> Result<usize, AgentError> {
    let mut staged = Box::new(session.clone());
    let changed = apply_compression_plan(&mut staged, plan.clone());
    if changed == 0 {
        return Ok(0);
    }
    staged
        .compression_events
        .last_mut()
        .expect("summary event")
        .rebuilt_from_history = destination.is_some();
    staged
        .metadata
        .remove(super::stream_execution::SESSION_RESPONSES_PREVIOUS_RESPONSE_ID_KEY);
    staged.force_manual_compression = None;
    let expected = (prepared && config.persistence.is_some())
        .then(|| summary_prepared_provider_state(&staged))
        .transpose()?;
    if let Some(persistence) = config.persistence.as_ref() {
        persistence
            .save_runtime_session(&mut staged)
            .await
            .map_err(|error| {
                AgentError::Budget(format!(
                    "summary checkpoint failed before publication: {error}"
                ))
            })?;
    }
    *session = *staged;
    // A successful checkpoint is authoritative even when a concurrent write
    // invalidated the prepared request. Publish to the live session first.
    if let Some(live) = destination {
        *live = session.clone();
    }
    if expected.is_some_and(|before| {
        summary_prepared_provider_state(session).map_or(true, |after| before != after)
    }) {
        return Err(AgentError::Budget(
            "prepared summary became stale during persistence; adopted context retained, provider request not sent".into()));
    }
    Ok(changed)
}

/// Publish this lossy projection through the existing archive checkpoint.
/// The canonical transcript remains intact; only archive flags and the summary
/// change, and stale provider continuations cannot replay discarded tool items.
async fn commit_message_summary_plan(
    session: &mut Session,
    config: &AgentLoopConfig,
    plan: &CompressionPlan,
) -> Result<usize, AgentError> {
    let mut staged = session.clone();
    let changed = apply_compression_plan(&mut staged, plan.clone());
    if changed == 0 {
        return Ok(0);
    }
    staged.metadata.remove("responses.previous_response_id");
    staged.force_manual_compression = None;
    if let Some(persistence) = config.persistence.as_ref() {
        let outcome = persistence
            .checkpoint_retrieval_window(session, &mut staged)
            .await
            .map_err(|error| {
                AgentError::Budget(format!(
                    "message-summary checkpoint failed before publication: {error}"
                ))
            })?;
        if outcome == RetrievalWindowCheckpointOutcome::Rebased {
            // A concurrent durable change invalidates both source selection and
            // the generated summary. Publish the uncompressed rebase and let the
            // next natural trigger plan from it, rather than archive stale data.
            *session = staged;
            return Ok(0);
        }
    }
    *session = staged;
    Ok(changed)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn maybe_apply_host_context_compression(
    session: &mut Session,
    config: &AgentLoopConfig,
    model_name: &str,
    session_id: &str,
    tool_schemas: &[ToolSchema],
    llm: &Arc<dyn LLMProvider>,
    event_tx: Option<&mpsc::Sender<AgentEvent>>,
    phase_label: &str,
) -> Result<bool, AgentError> {
    if bamboo_domain::ChildContextBinding::from_session(session)
        .map_err(|error| AgentError::Budget(error.to_string()))?
        .is_some()
    {
        if session.force_manual_compression.is_some()
            || pending_manual_archive_request(session).is_some()
        {
            return Err(AgentError::Budget("required_child_context_unsupported: lossy compaction is unavailable for required one-shot context".into()));
        }
        return Ok(false);
    }
    if config.context_management.strategy == ContextManagementStrategy::MessageSummary
        && config.background_message_summaries.is_some()
        && config.persistence.is_some()
    {
        // The ordinary request boundary has the current schema, request
        // headroom, and cancellation token. Keep the tool's advisory flag
        // intact until that boundary can admit or apply the summary.
        return Ok(false);
    }
    let manual_archive_request = pending_manual_archive_request(session);
    if !config.context_management.strategy.archives_exact_history() {
        if let Some(request) = manual_archive_request.as_ref() {
            let reason = "requires context_management.strategy=retrieval_window or state_first. Use compact_context for a summary strategy";
            if config.persistence.is_some() {
                checkpoint_manual_archive_outcome(
                    session,
                    config,
                    request,
                    Some(reason),
                    event_tx,
                )
                    .await
                    .map_err(|error| {
                        AgentError::Budget(format!(
                            "archive_context requires context_management.strategy=retrieval_window or state_first. Failed to persist the rejected request marker: {error}"
                        ))
                    })?;
            } else {
                surface_manual_archive_rejection(session, request, reason)?;
                mark_manual_archive_request_consumed(session, request)?;
                session
                    .metadata
                    .remove(super::stream_execution::SESSION_RESPONSES_PREVIOUS_RESPONSE_ID_KEY);
                session.reset_model_context_epoch(ModelContextResetReason::ExplicitHistoryRewrite);
                emit_manual_archive_rejection_correction(event_tx, request, reason).await;
            }
            return Err(AgentError::Budget(format!("archive_context {reason}")));
        }
    } else {
        if let Some(request) = manual_archive_request.as_ref() {
            let budget = super::token_budget::resolve_token_budget(
                session,
                config,
                model_name,
                llm.as_ref(),
            )
            .await;
            return match Box::pin(maybe_prepare_retrieval_window_context(
                session,
                config,
                model_name,
                session_id,
                tool_schemas,
                llm,
                &budget,
                event_tx,
                CompressionTriggerType::Manual,
                Some(request),
                false,
            ))
            .await?
            {
                RetrievalWindowPreparationOutcome::Archived(_) => Ok(true),
                RetrievalWindowPreparationOutcome::NotNeeded => {
                    checkpoint_manual_archive_outcome(session, config, request, None, event_tx)
                        .await?;
                    Ok(false)
                }
                RetrievalWindowPreparationOutcome::Deferred => Ok(false),
            };
        }

        if session.force_manual_compression.is_none() {
            // Retrieval-window v1 commits only at the ordinary pre-turn
            // boundary. Explicit summary fallback is not an alternate
            // automatic policy: a mid-turn pressure check must defer until an
            // actual retrieval failure or overflow recovery requests it.
            return Ok(false);
        }
        if !retrieval_window_fallback_is_summary(config) {
            session.force_manual_compression = None;
            return Err(AgentError::Budget(
                "compact_context requests summary compression, which is unsupported with exact history (state_first or retrieval_window). Configure fallback_strategy=summary to opt into summary fallback"
                    .to_string(),
            ));
        }

        let budget =
            super::token_budget::resolve_token_budget(session, config, model_name, llm.as_ref())
                .await;
        let applied = maybe_apply_summary_context_compression_with_budget(
            session,
            config,
            model_name,
            session_id,
            tool_schemas,
            llm,
            &budget,
            event_tx,
            phase_label,
            None,
            None,
            None,
            &RoundSummaryDeadline::new(),
        )
        .await?;
        if !applied {
            return Err(AgentError::Budget(
                "explicit summary fallback could not satisfy the compact_context request"
                    .to_string(),
            ));
        }
        return Ok(true);
    }

    let budget =
        super::token_budget::resolve_token_budget(session, config, model_name, llm.as_ref()).await;
    maybe_apply_summary_context_compression_with_budget(
        session,
        config,
        model_name,
        session_id,
        tool_schemas,
        llm,
        &budget,
        event_tx,
        phase_label,
        None,
        None,
        None,
        &RoundSummaryDeadline::new(),
    )
    .await
}

pub(crate) async fn force_overflow_context_recovery(
    session: &mut Session,
    config: &AgentLoopConfig,
    model_name: &str,
    session_id: &str,
    tool_schemas: &[ToolSchema],
    llm: &Arc<dyn LLMProvider>,
    event_tx: Option<&mpsc::Sender<AgentEvent>>,
) -> Result<bool, AgentError> {
    if bamboo_domain::ChildContextBinding::from_session(session)
        .map_err(|error| AgentError::Budget(error.to_string()))?
        .is_some()
    {
        return Err(AgentError::Budget(
            bamboo_domain::ChildContextPacketError::Budget.to_string(),
        ));
    }
    let degraded_sections =
        if config.context_management.strategy == ContextManagementStrategy::MessageSummary {
            // This mode commits one prose-only boundary; do not first mutate
            // the System prompt outside that checkpoint.
            Vec::new()
        } else if config.context_management.strategy.archives_exact_history() {
            checkpoint_retrieval_overflow_prompt_degradation(session, config).await?
        } else {
            degrade_prompt_context_sections_for_overflow(session)
                .into_iter()
                .collect()
        };
    let degraded_prompt = !degraded_sections.is_empty();
    for degraded_section in degraded_sections {
        tracing::info!(
            "[{}] Overflow recovery pre-pass degraded prompt section: {}",
            session_id,
            degraded_section,
        );
        emit_context_compression_status(event_tx, "overflow-recovery", "degraded_sections").await;
    }

    // Summary mode preserves the existing one-section-per-recovery behavior.
    // Retrieval-window recovery checkpointed every bounded degradation above
    // and must now reach forced archive planning during this same invocation.
    if degraded_prompt && !config.context_management.strategy.archives_exact_history() {
        return Ok(true);
    }

    if config.context_management.strategy.archives_exact_history() {
        let budget =
            super::token_budget::resolve_token_budget(session, config, model_name, llm.as_ref())
                .await;
        let retrieval_result = Box::pin(maybe_prepare_retrieval_window_context(
            session,
            config,
            model_name,
            session_id,
            tool_schemas,
            llm,
            &budget,
            event_tx,
            CompressionTriggerType::CriticalOverflow,
            None,
            false,
        ))
        .await;

        match retrieval_result {
            Ok(RetrievalWindowPreparationOutcome::Archived(_)) => return Ok(true),
            Ok(RetrievalWindowPreparationOutcome::Deferred) if degraded_prompt => {
                tracing::warn!(
                    session_id = %session_id,
                    "retrieval-window archival was deferred after durable prompt degradation; retrying the provider with the degraded prompt"
                );
                return Ok(true);
            }
            Ok(RetrievalWindowPreparationOutcome::Deferred) => {
                return Err(AgentError::Budget(
                    "retrieval-window critical overflow recovery was deferred by a required setup boundary"
                        .to_string(),
                ));
            }
            Ok(RetrievalWindowPreparationOutcome::NotNeeded) if degraded_prompt => {
                tracing::info!(
                    session_id = %session_id,
                    "retrieval-window critical recovery needed prompt degradation only"
                );
                return Ok(true);
            }
            Ok(RetrievalWindowPreparationOutcome::NotNeeded)
                if !retrieval_window_fallback_is_summary(config) =>
            {
                return Err(AgentError::Budget(
                    "retrieval-window critical overflow recovery could not reduce context because the provider-prepared request is already at or below the configured archive target"
                        .to_string(),
                ));
            }
            Err(error) if degraded_prompt && !retrieval_window_fallback_is_summary(config) => {
                tracing::warn!(
                    session_id = %session_id,
                    error = %error,
                    "retrieval-window archival failed after durable prompt degradation; retrying the provider with the degraded prompt"
                );
                return Ok(true);
            }
            Err(error) if !retrieval_window_fallback_is_summary(config) => return Err(error),
            Ok(RetrievalWindowPreparationOutcome::NotNeeded) => {
                tracing::warn!(
                    session_id = %session_id,
                    "retrieval-window critical recovery found no archive candidate; applying explicitly configured summary fallback"
                );
            }
            Err(error) => {
                tracing::warn!(
                    session_id = %session_id,
                    error = %error,
                    "retrieval-window critical recovery failed; applying explicitly configured summary fallback"
                );
            }
        }
    }

    let budget =
        super::token_budget::resolve_token_budget(session, config, model_name, llm.as_ref()).await;
    maybe_apply_summary_context_compression_with_budget(
        session,
        config,
        model_name,
        session_id,
        tool_schemas,
        llm,
        &budget,
        event_tx,
        "overflow-recovery",
        Some(CompressionTriggerType::CriticalOverflow),
        None,
        None,
        &RoundSummaryDeadline::new(),
    )
    .await
}

/// Preserve the current active transcript and let the final wire preflight
/// enforce the window. A recovery request must not start an unreserved compaction.
pub(super) async fn prepare_output_limit_recovery_context(
    session: &mut Session,
    config: &AgentLoopConfig,
    model_name: &str,
    session_id: &str,
    tool_schemas: &[ToolSchema],
    llm: &Arc<dyn LLMProvider>,
) -> Result<PreparedRoundContext, AgentError> {
    if bamboo_domain::ChildContextBinding::from_session(session)
        .map_err(|error| AgentError::Budget(error.to_string()))?
        .is_some()
    {
        return prepare_round_context(
            session,
            config,
            model_name,
            session_id,
            tool_schemas,
            llm,
            None,
        )
        .await;
    }
    let budget =
        super::token_budget::resolve_token_budget(session, config, model_name, llm.as_ref()).await;
    let counter = TiktokenTokenCounter::default();
    let mut prepared_context = all_active_prepared_context(session, &budget, &counter);
    transforms::apply_message_transforms_with_vision_budget(
        config,
        &mut prepared_context,
        llm,
        session_id,
        model_name,
        false,
    )
    .await?;
    Ok(PreparedRoundContext {
        evidence: None,
        prepared_context,
        budget,
    })
}

pub(super) async fn prepare_round_context(
    session: &mut Session,
    config: &AgentLoopConfig,
    model_name: &str,
    session_id: &str,
    tool_schemas: &[ToolSchema],
    llm: &Arc<dyn LLMProvider>,
    active_run: Option<(&mpsc::Sender<AgentEvent>, &CancellationToken)>,
) -> Result<PreparedRoundContext, AgentError> {
    prepare_round_context_with_summary_deadline(
        session,
        config,
        model_name,
        session_id,
        tool_schemas,
        llm,
        active_run,
        &RoundPreparation::default(),
    )
    .await
}

pub(super) fn verify_fitted_history(
    session: &Session,
    prepared_context: &PreparedContext,
    round_deadline: &RoundSummaryDeadline,
    automatic_summary_failure: &mut Option<AgentError>,
) -> Result<(), AgentError> {
    if !prepared_context.truncation_occurred {
        return Ok(());
    }
    if round_deadline.requires_intact_input() {
        round_deadline.finish(Dispatch::CannotFit);
        let message = if round_deadline.summary_timed_out() {
            "Context summary interrupted because the time limit was reached. The original request is too large to send intact. Retry the turn or shorten the input."
        } else {
            "The original request does not fit after automatic compaction was declined"
        };
        return Err(AgentError::Budget(message.into()));
    }
    // Failed compaction never authorizes dropping messages from this
    // request. Check both the initial fit and every exact provider refit.
    if let Some(error) = automatic_summary_failure.take() {
        return Err(error);
    }
    let latest_user_id = session
        .messages
        .iter()
        .rev()
        .find(|message| {
            message.role == Role::User
                && !message.compressed
                && !bamboo_domain::is_system_resume_message(message)
        })
        .map(|message| message.id.as_str());

    if latest_user_id.is_some_and(|id| {
        !prepared_context
            .messages
            .iter()
            .any(|message| message.id == id)
    }) {
        return Err(AgentError::Budget(
            "the latest user message does not fit in the model input budget".into(),
        ));
    }
    Ok(())
}

/// Use only the transformed messages that produced this projection. Never
/// repeat an image transform or fit against an uncommitted request ledger.
pub(super) fn refit_provider_request(
    session: &Session,
    config: &AgentLoopConfig,
    prepared_context: PreparedContext,
    budget: &TokenBudget,
    projected: &super::stream_execution::ProjectedRequestUsage,
    refit_pass: &mut usize,
    round_deadline: &RoundSummaryDeadline,
) -> Result<PreparedContext, AgentError> {
    let request_input_limit = budget.max_request_input_tokens();
    let cannot_fit = |_: &AgentError| round_deadline.finish(Dispatch::CannotFit);
    let counter = TiktokenTokenCounter::default();
    let refit_counter = ProviderPreparedTokenCounter(&counter);
    if *refit_pass >= MAX_PROJECTED_REQUEST_REFIT_PASSES {
        round_deadline.finish(Dispatch::CannotFit);
        return Err(AgentError::Budget(format!(
                "projected known provider-visible request remains over budget after {refit_pass} refit passes: message_input_tokens={}, tool_schema_input_tokens={}, input_tokens={}, input_limit={request_input_limit}, tool_schema_late_bound_segments={}",
                projected.message_input_tokens,
                projected.tool_schema_input_tokens,
                projected.input_tokens,
                projected.tool_schema_late_bound_segment_count,
            )));
    }

    let deficit_tokens = projected.input_tokens.saturating_sub(request_input_limit);
    let prepared_message_tokens = projected.prepared_message_input_tokens;
    // The projection is the transformed messages plus provider-visible
    // material outside that vector. Subtract the messages directly to get
    // the exact fixed reservation. Deriving it via unused input-window space
    // would over-reserve when Vision expansion makes the transformed
    // candidate itself larger than the input limit.
    let refit_fixed_tokens = projected
        .input_tokens
        .saturating_sub(prepared_message_tokens);
    *refit_pass += 1;
    tracing::info!(
        session_id = %session.id,
        refit_pass = *refit_pass,
        projected_input_tokens = projected.input_tokens,
        message_input_tokens = projected.message_input_tokens,
        tool_schema_input_tokens = projected.tool_schema_input_tokens,
        tool_schema_late_bound_segments = projected.tool_schema_late_bound_segment_count,
        request_input_limit,
        deficit_tokens,
        prepared_message_tokens,
        refit_fixed_tokens,
        "projected model-context snapshots exceeded the exact PromptIR window; refitting transformed transcript"
    );
    refit_transformed_context(
            session,
            config,
            prepared_context,
            budget,
            &refit_counter,
            refit_fixed_tokens,
        )
        .inspect_err(cannot_fit).map_err(|error| {
            AgentError::Budget(format!(
                "known provider-visible request cannot be refitted: message_input_tokens={}, tool_schema_input_tokens={}, input_tokens={}, input_limit={request_input_limit}, tool_schema_late_bound_segments={}, cause={error}",
                projected.message_input_tokens,
                projected.tool_schema_input_tokens,
                projected.input_tokens,
                projected.tool_schema_late_bound_segment_count,
            ))
        })
}

pub(super) async fn prepare_round_context_with_summary_deadline(
    session: &mut Session,
    config: &AgentLoopConfig,
    model_name: &str,
    session_id: &str,
    tool_schemas: &[ToolSchema],
    llm: &Arc<dyn LLMProvider>,
    active_run: Option<(&mpsc::Sender<AgentEvent>, &CancellationToken)>,
    round: &RoundPreparation,
) -> Result<PreparedRoundContext, AgentError> {
    let round_deadline = &round.deadline;
    let (event_tx, cancel_token) =
        active_run.map_or((None, None), |(events, stop)| (Some(events), Some(stop)));
    if cancel_token.is_some_and(CancellationToken::is_cancelled) {
        return Err(AgentError::Cancelled);
    }
    if let Some(binding) = bamboo_domain::ChildContextBinding::from_session(session)
        .map_err(|error| AgentError::Budget(error.to_string()))?
    {
        // Required one-shot context has no lossy compression path. Project the
        // complete final IR, then omit optional background only as whole units.
        // Later rounds also fail closed when complete history no longer fits.
        let mut model_session = session.clone();
        model_session.token_budget = None;
        let mut budget = super::token_budget::resolve_child_token_budget(
            &mut model_session,
            config,
            model_name,
            llm.as_ref(),
        )
        .await;
        if let Some(host) = binding.payload.token_budget.as_ref() {
            let input_limit = host
                .max_request_input_tokens()
                .min(budget.max_request_input_tokens());
            budget.max_output_tokens = budget.max_output_tokens.min(host.max_output_tokens);
            budget.safety_margin = budget.safety_margin.min(host.safety_margin);
            budget.max_input_tokens = (input_limit != u32::MAX)
                .then_some(input_limit.saturating_add(budget.safety_margin));
            if let Some(joint_limit) = budget
                .joint_context_limit()
                .into_iter()
                .chain(host.joint_context_limit())
                .min()
            {
                budget.max_context_tokens = joint_limit;
                budget.context_window_is_estimate = false;
            }
        }
        if budget.output_token_limit().is_some() {
            budget.output_reserve_tokens = None;
        }
        let counter = TiktokenTokenCounter::default();
        let mut shadow = session.clone();
        let mut omitted = 0usize;
        loop {
            let mut prepared_context = all_active_prepared_context(&shadow, &budget, &counter);
            prepared_context.truncation_occurred = omitted > 0;
            prepared_context.segments_removed = omitted;
            binding
                .validate_messages(&session.id, &prepared_context.messages)
                .map_err(|error| AgentError::Budget(error.to_string()))?;
            let projected = super::stream_execution::project_request_usage(
                session,
                &prepared_context,
                config,
                tool_schemas,
                model_name,
                llm,
            )
            .await?;
            if projected.input_tokens <= budget.max_request_input_tokens()
                && projected.ledger_rendered_bytes <= MAX_MODEL_CONTEXT_RENDERED_BYTES
            {
                session.metadata.insert(
                    "child.context_packet.provider_background_omitted.v1".into(),
                    omitted.to_string(),
                );
                return Ok(PreparedRoundContext {
                    evidence: None,
                    prepared_context,
                    budget,
                });
            }
            let Some(index) = shadow
                .messages
                .iter()
                .rposition(|message| binding.is_background(message))
            else {
                return Err(AgentError::Budget(
                    bamboo_domain::ChildContextPacketError::Budget.to_string(),
                ));
            };
            shadow.messages.remove(index);
            omitted += 1;
        }
    }
    let retrieval_window_enabled = config.context_management.strategy.archives_exact_history();
    let manual_archive_request = pending_manual_archive_request(session);
    if !retrieval_window_enabled {
        if let Some(request) = manual_archive_request.as_ref() {
            let reason = "requires context_management.strategy=retrieval_window or state_first. Use compact_context for a summary strategy";
            if config.persistence.is_some() {
                checkpoint_manual_archive_outcome(session, config, request, Some(reason), event_tx)
                    .await?;
            } else {
                surface_manual_archive_rejection(session, request, reason)?;
                mark_manual_archive_request_consumed(session, request)?;
                session
                    .metadata
                    .remove(super::stream_execution::SESSION_RESPONSES_PREVIOUS_RESPONSE_ID_KEY);
                session.reset_model_context_epoch(ModelContextResetReason::ExplicitHistoryRewrite);
                emit_manual_archive_rejection_correction(event_tx, request, reason).await;
            }
            return Err(AgentError::Budget(format!("archive_context {reason}")));
        }
    }
    // Let a pending manual call reach the dedicated rejection path so its
    // permanent precondition failure is durably consumed instead of replayed.
    if retrieval_window_enabled
        && session.conversation_summary.is_some()
        && manual_archive_request.is_none()
        && !retrieval_window_fallback_is_summary(config)
        && session.compression_events.is_empty()
    {
        return Err(AgentError::Budget(
            "retrieval-window cannot start for a Session that already has a conversation summary without recoverable source history; keep the summary strategy"
                .to_string(),
        ));
    }
    if !retrieval_window_enabled {
        // Preserve the legacy summary/default ordering exactly.
        ocr_cache::maybe_cache_ocr_results(session, config, session_id).await;
    }

    let budget =
        super::token_budget::resolve_token_budget(session, config, model_name, llm.as_ref()).await;
    ensure_compression_range(&budget)?;

    let counter = TiktokenTokenCounter::default();
    let mut boundary_prepared = None;
    let mut automatic_summary_failure = None;

    if retrieval_window_enabled {
        if let Some(jobs) = config.background_message_summaries.as_ref() {
            jobs.discard(session_id);
        }
        if session.force_manual_compression.is_some() {
            if !retrieval_window_fallback_is_summary(config) {
                session.force_manual_compression = None;
                return Err(AgentError::Budget(
                    "compact_context requests summary compression, which is unsupported with exact history (state_first or retrieval_window). Configure fallback_strategy=summary to opt into summary fallback"
                        .to_string(),
                ));
            }
            ocr_cache::maybe_cache_ocr_results(session, config, session_id).await;
            let fallback_applied = maybe_apply_summary_context_compression_with_budget(
                session,
                config,
                model_name,
                session_id,
                tool_schemas,
                llm,
                &budget,
                event_tx,
                "pre-turn",
                None,
                Some(&mut boundary_prepared),
                cancel_token,
                round_deadline,
            )
            .await?;
            if !fallback_applied {
                return Err(AgentError::Budget(
                    "explicit summary fallback could not satisfy the compact_context request"
                        .to_string(),
                ));
            }
            tracing::debug!(
                "[{}] Recomputing prepared context after explicit summary fallback",
                session_id
            );
        } else if let Some(request) = manual_archive_request.as_ref() {
            match Box::pin(maybe_prepare_retrieval_window_context(
                session,
                config,
                model_name,
                session_id,
                tool_schemas,
                llm,
                &budget,
                event_tx,
                CompressionTriggerType::Manual,
                Some(request),
                false,
            ))
            .await?
            {
                RetrievalWindowPreparationOutcome::Archived(prepared) => {
                    boundary_prepared = Some(prepared)
                }
                RetrievalWindowPreparationOutcome::NotNeeded => {
                    checkpoint_manual_archive_outcome(session, config, request, None, event_tx)
                        .await?;
                    ocr_cache::maybe_cache_ocr_results(session, config, session_id).await;
                }
                RetrievalWindowPreparationOutcome::Deferred => {
                    ocr_cache::maybe_cache_ocr_results(session, config, session_id).await;
                }
            }
        } else {
            // Retrieval preparation carries shadow sessions and provider
            // projections across awaits. Heap-box this opt-in branch so its
            // future does not inflate every ordinary agent run's stack frame.
            match Box::pin(maybe_prepare_retrieval_window_context(
                session,
                config,
                model_name,
                session_id,
                tool_schemas,
                llm,
                &budget,
                event_tx,
                CompressionTriggerType::Auto,
                None,
                false,
            ))
            .await
            {
                Ok(RetrievalWindowPreparationOutcome::Archived(prepared)) => {
                    boundary_prepared = Some(prepared)
                }
                Ok(
                    RetrievalWindowPreparationOutcome::NotNeeded
                    | RetrievalWindowPreparationOutcome::Deferred,
                ) => {
                    // OCR caching is an existing durable side effect. Delay it
                    // until retrieval preflight has established there is no
                    // archive transaction, so retrieval failures leave the live
                    // Session byte-identical.
                    ocr_cache::maybe_cache_ocr_results(session, config, session_id).await;
                }
                Err(error) if retrieval_window_fallback_is_summary(config) => {
                    tracing::warn!(
                        session_id = %session_id,
                        error = %error,
                        "retrieval-window pre-turn route failed; applying explicitly configured summary fallback"
                    );
                    ocr_cache::maybe_cache_ocr_results(session, config, session_id).await;
                    let fallback_applied = maybe_apply_summary_context_compression_with_budget(
                        session,
                        config,
                        model_name,
                        session_id,
                        tool_schemas,
                        llm,
                        &budget,
                        event_tx,
                        "pre-turn-retrieval-fallback",
                        Some(CompressionTriggerType::Auto),
                        Some(&mut boundary_prepared),
                        cancel_token,
                        round_deadline,
                    )
                    .await?;
                    if !fallback_applied {
                        return Err(AgentError::Budget(format!(
                            "retrieval-window pre-turn route failed ({error}); explicitly configured summary fallback did not apply"
                        )));
                    }
                    tracing::debug!(
                        "[{}] Recomputing prepared context after automatic summary fallback",
                        session_id
                    );
                }
                Err(error) => return Err(error),
            }
        }
    } else {
        let automatic = session.force_manual_compression.is_none();
        match maybe_apply_summary_context_compression_with_budget(
            session,
            config,
            model_name,
            session_id,
            tool_schemas,
            llm,
            &budget,
            event_tx,
            "pre-turn",
            None,
            Some(&mut boundary_prepared),
            cancel_token,
            round_deadline,
        )
        .await
        {
            Ok(true) => tracing::debug!(
                "[{}] Recomputing prepared context after forced compression fallback",
                session_id
            ),
            Ok(false) => {}
            Err(
                error @ (AgentError::EmptyContextSummary
                | AgentError::ContextSummaryGeneration(_)
                | AgentError::ContextSummaryReasoningUnsupported
                | AgentError::ContextSummaryOutputLimitMissing { .. }),
            ) if automatic => {
                automatic_summary_failure = Some(error);
            }
            Err(error) => return Err(error),
        }
    }

    // Compression may have reset/coalesced the ledger, so measure it again at
    // the exact fitting boundary. Historical context is a fixed part of the
    // provider-visible transcript and must reduce the ordinary message window.
    let ledger_usage = enforce_model_context_ledger_retention(session, &budget, &counter);
    let request_input_limit = budget.max_request_input_tokens();
    let cannot_fit = |_: &AgentError| round_deadline.finish(Dispatch::CannotFit);
    let mut refit_pass = 0usize;
    let mut prepared_context = if let Some(prepared) = boundary_prepared {
        prepared
    } else {
        let mut prepared = fit_context(session, config, &budget, &counter, ledger_usage.tokens)
            .inspect_err(cannot_fit)?;
        // The hybrid fitter counts raw calls. Before dropping complete pairs,
        // try the recoverable wire representation used by the archive planner.
        // Limit this to plain text: never repeat an image transform or replace
        // a summary carrier. The normal post-transform dispatch guard remains.
        if (prepared.truncation_occurred || prepared.prompt_cached_tool_outputs > 0)
            && config.context_management.strategy == ContextManagementStrategy::StateFirst
            && session.conversation_summary.is_none()
            && session
                .messages
                .iter()
                .all(|m| m.compressed || m.content_parts.is_none())
            && bamboo_tools::tools::exec_command::ExecCommandScope::current()
                .is_some_and(|scope| scope.has_receipt_archive(session_id))
        {
            let mut full = all_active_prepared_context(session, &budget, &counter);
            let usage = Box::pin(super::stream_execution::project_request_usage(
                session,
                &full,
                config,
                tool_schemas,
                model_name,
                llm,
            ))
            .await?;
            if usage.history_slice_callable
                && usage.input_tokens <= request_input_limit
                && usage.prepared_message_input_tokens < full.token_usage.total_tokens
            {
                full.token_usage.window_tokens = usage
                    .prepared_message_input_tokens
                    .saturating_sub(full.token_usage.system_tokens);
                full.token_usage.system_tokens = full
                    .token_usage
                    .system_tokens
                    .saturating_add(ledger_usage.tokens);
                full.token_usage.total_tokens = full
                    .token_usage
                    .window_tokens
                    .saturating_add(full.token_usage.system_tokens);
                prepared = full;
            }
        }
        transforms::apply_message_transforms(config, &mut prepared, llm, session_id, model_name)
            .await?;
        prepared
    };
    let manual_archive_rejections = manual_archive_rejections(session);
    apply_manual_archive_rejection_overlays(
        &manual_archive_rejections,
        &mut prepared_context.messages,
    );

    let evidence = loop {
        verify_fitted_history(
            session,
            &prepared_context,
            round_deadline,
            &mut automatic_summary_failure,
        )?;
        if round.fit_at_dispatch && automatic_summary_failure.is_none() {
            break None;
        }
        // Reconciliation may append snapshots that did not exist when the
        // durable ledger was measured above, especially after retention or
        // hard-truncation starts a fresh epoch. Project the exact final IR on a
        // shadow session and feed any deficit back into message fitting before
        // the provider-bound reconciliation mutates or checkpoints live state.
        let projected = super::stream_execution::project_request_usage(
            session,
            &prepared_context,
            config,
            tool_schemas,
            model_name,
            llm,
        )
        .await?;
        if projected.ledger_rendered_bytes > MAX_MODEL_CONTEXT_RENDERED_BYTES {
            round_deadline.finish(Dispatch::CannotFit);
            return Err(AgentError::Budget(format!(
                "projected model-context ledger exceeds byte limit: ledger_bytes={}, ledger_byte_limit={MAX_MODEL_CONTEXT_RENDERED_BYTES}",
                projected.ledger_rendered_bytes,
            )));
        }

        // Use the exact final PromptIR deficit, not total ledger size:
        // session-stable workspace/env/instruction/skill content may already be
        // present in the fitted System message and then merely relocated into the
        // ledger by the final envelope. Always close any exact-wire gap here, even
        // when reconciliation itself is unchanged, so execute cannot discover an
        // avoidable terminal Budget error after preparation.
        if projected.input_tokens <= request_input_limit {
            // Keep the dispatchable request separate. Actual tool authority
            // and final input cost are only known at wire assembly.
            break if retrieval_window_enabled
                && session.id == session_id
                && manual_archive_request.is_none()
                && refit_pass == 0
            {
                archived_evidence_candidate(
                    round,
                    session,
                    &prepared_context,
                    &projected,
                    config,
                    &budget,
                    &counter,
                )
                .await
            } else {
                None
            };
        }
        prepared_context = refit_provider_request(
            session,
            config,
            prepared_context,
            &budget,
            &projected,
            &mut refit_pass,
            round_deadline,
        )?;
    };

    if matches!(
        automatic_summary_failure,
        Some(AgentError::ContextSummaryOutputLimitMissing { .. })
    ) {
        emit_context_compression_status(event_tx, "pre-turn", "deferred_missing_output_limit")
            .await;
    }
    logging::log_context_truncation(session_id, &prepared_context);

    // Dedup state for pressure notifications lives in session.metadata so it
    // persists across rounds (see LAST_PRESSURE_LEVEL_KEY).
    let pressure_strategy =
        effective_context_pressure_strategy(session, &config.context_management);
    emit_context_pressure_notification(session, event_tx, pressure_strategy);

    Ok(PreparedRoundContext {
        evidence,
        prepared_context,
        budget,
    })
}

#[cfg(test)]
mod tests;
