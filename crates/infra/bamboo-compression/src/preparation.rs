//! Context preparation for budget management.
//!
//! Implements the hybrid context preparation algorithm that enforces token
//! budgets while preserving tool-call chain atomicity.

use crate::counter::TokenCounter;
use crate::segmenter::{MessageSegment, MessageSegmenter};
use crate::skill_history::{is_skill_tool_name, SkillNameMatch};
use crate::types::{BudgetError, PreparedContext, TokenBudget, TokenUsageBreakdown};
use bamboo_domain::{Message, Role, Session};
use std::collections::{HashMap, HashSet};

// Safety ceilings on the budget-configurable prompt-cache policy values. These
// bound otherwise user-supplied settings so a misconfiguration cannot make
// prompt-side compaction pathological:
// - MIN_TOOL_OUTPUT_CHARS (200k): never treat an output below this as compactable
//   even if a config sets a higher floor; keeps the threshold within one window.
// - EXCERPT_CHARS (20k): hard cap on a single head/tail excerpt so the "compacted"
//   summary can never approach the size of the original output.
// - RECENT_USER_TURNS / RECENT_TOOL_CHAINS (64): cap how many recent turns/chains
//   are protected from compaction so the protected set stays a small suffix.
const PROMPT_CACHE_MAX_MIN_TOOL_OUTPUT_CHARS: usize = 200_000;
const PROMPT_CACHE_MAX_EXCERPT_CHARS: usize = 20_000;
const PROMPT_CACHE_MAX_RECENT_USER_TURNS: usize = 64;
const PROMPT_CACHE_MAX_RECENT_TOOL_CHAINS: usize = 64;
const PROMPT_CACHE_MARKER: &str = "[cached_tool_output]";
const PROTECTED_HISTORY_OMISSION_KIND: &str = "protected_history_omission";
const PROTECTED_HISTORY_OMISSION_TEXT: &str =
    "[Host context] Key messages omitted by the model input limit.";

/// Identify the request-only omission notice in a prepared message list.
pub fn is_protected_history_omission_notice(message: &Message) -> bool {
    message.role == Role::System
        && message.content == PROTECTED_HISTORY_OMISSION_TEXT
        && message
            .metadata
            .as_ref()
            .and_then(|metadata| metadata.get("runtime_kind"))
            .and_then(serde_json::Value::as_str)
            == Some(PROTECTED_HISTORY_OMISSION_KIND)
}

fn protected_history_omission_notice() -> Message {
    // Keep the notice in the fixed budget across refits. The request builder
    // sends it alongside the other transient context.
    let mut message = Message::system(PROTECTED_HISTORY_OMISSION_TEXT);
    message.metadata = Some(serde_json::json!({
        "runtime_kind": PROTECTED_HISTORY_OMISSION_KIND,
    }));
    message
}

/// Prepare context for LLM call with budget enforcement.
///
/// This function implements the hybrid token budget strategy:
/// 1. Extract and always include system messages
/// 2. Validate system prompt fits within budget
/// 3. Segment remaining messages (keeping tool chains atomic)
/// 4. Select recent segments from the end until budget is filled
/// 5. Return prepared messages (NOT mutating session)
///
/// # Arguments
///
/// * `session` - The session containing all messages
/// * `budget` - Token budget configuration
/// * `counter` - Token counter implementation
///
/// # Returns
///
/// * `Ok(PreparedContext)` - Truncated messages and usage info
/// * `Err(BudgetError)` - If system prompt is too large
///
/// # Example
///
/// ```ignore
/// use crate::{TokenBudget, TiktokenTokenCounter, prepare_hybrid_context};
///
/// let budget = TokenBudget::for_model(128_000);
/// let counter = TiktokenTokenCounter::default();
/// let prepared = prepare_hybrid_context(&session, &budget, &counter)?;
///
/// // Use prepared.messages for LLM call
/// // Full session.messages is preserved in storage
/// ```
pub fn prepare_hybrid_context(
    session: &Session,
    budget: &TokenBudget,
    counter: &dyn TokenCounter,
) -> Result<PreparedContext, BudgetError> {
    prepare_hybrid_context_with_fixed_tokens(session, budget, counter, 0)
}

/// Prepare context while reserving tokens for provider-visible fixed content
/// stored outside `Session::messages` (such as historical context-ledger
/// events). The returned usage includes that reservation in `system_tokens` and
/// `total_tokens`, while the returned message vector remains unchanged.
pub fn prepare_hybrid_context_with_fixed_tokens(
    session: &Session,
    budget: &TokenBudget,
    counter: &dyn TokenCounter,
    additional_fixed_tokens: u32,
) -> Result<PreparedContext, BudgetError> {
    prepare_hybrid_context_with_tool_policy(session, budget, counter, additional_fixed_tokens, true)
}

/// Fit the transcript without transiently rewriting tool results. The
/// caller has selected any durable tool-output previews before this step.
pub fn prepare_hybrid_context_preserving_tool_outputs(
    session: &Session,
    budget: &TokenBudget,
    counter: &dyn TokenCounter,
    additional_fixed_tokens: u32,
) -> Result<PreparedContext, BudgetError> {
    prepare_hybrid_context_with_tool_policy(
        session,
        budget,
        counter,
        additional_fixed_tokens,
        false,
    )
}

fn prepare_hybrid_context_with_tool_policy(
    session: &Session,
    budget: &TokenBudget,
    counter: &dyn TokenCounter,
    additional_fixed_tokens: u32,
    transient_tool_compaction: bool,
) -> Result<PreparedContext, BudgetError> {
    let segmenter = MessageSegmenter::new();
    let summary_message = session
        .conversation_summary
        .as_ref()
        .map(|summary| crate::compression_tooling::compression_summary_message(&summary.content));
    let summary_tokens = summary_message
        .as_ref()
        .map(|message| counter.count_messages(std::slice::from_ref(message)))
        .unwrap_or(0);
    let active_messages = crate::compression_tooling::active_messages_for_budget(session);
    let fixed_tokens = summary_tokens.saturating_add(additional_fixed_tokens);
    let prompt_cache_result = if transient_tool_compaction {
        maybe_compact_old_tool_outputs_for_prompt(
            session,
            active_messages,
            budget,
            counter,
            fixed_tokens,
        )
    } else {
        PromptCacheCompactionResult {
            total_tokens_after: counter
                .count_messages(&active_messages)
                .saturating_add(fixed_tokens),
            messages: active_messages,
            compacted_tool_outputs: 0,
            tokens_saved: 0,
        }
    };
    let total_tokens_after_cache = prompt_cache_result.total_tokens_after;
    let active_messages = prompt_cache_result.messages;

    // Compact verbose old assistant analysis messages (lightweight head/tail
    // excerpt). Only when context is actually under pressure — the post-cache
    // total tells us whether prompt-side tool compaction already relieved it.
    let active_messages =
        maybe_compact_old_assistant_analysis(active_messages, budget, total_tokens_after_cache);

    // 1. Extract system messages (always included) - takes ownership, no clone needed
    let (mut system_messages, mut segments) = segmenter.segment_with_system(active_messages);

    // 2. Count system tokens
    let mut system_tokens = counter
        .count_messages(&system_messages)
        .saturating_add(additional_fixed_tokens);

    // 3. Check if the system prompt alone exceeds the request input limit.
    // The provider's context window covers input + output, so reserve the
    // configured output allowance and tokenizer safety margin before fitting
    // prompt messages.
    let hard_limit = budget.max_request_input_tokens();
    let required_prompt_tokens = system_tokens.saturating_add(summary_tokens);
    if required_prompt_tokens > hard_limit {
        return Err(BudgetError::SystemPromptTooLarge {
            system_tokens: required_prompt_tokens,
            available_tokens: hard_limit,
        });
    }

    // 4. Calculate remaining budget after system messages and any existing
    // summary. Automatic trimming here is hard-limit safety fitting only.
    // Proactive trigger/target thresholds are handled by the host-side
    // compression pipeline before this stage.
    let hard_remaining_budget = hard_limit
        .saturating_sub(system_tokens)
        .saturating_sub(summary_tokens);

    // 5. Count tokens for each segment
    for segment in &mut segments {
        segment.token_estimate = counter.count_messages(&segment.messages);
    }

    let pre_window_tokens: u32 = segments.iter().fold(0u32, |acc, segment| {
        acc.saturating_add(segment.token_estimate)
    });
    let hard_fit_needed = pre_window_tokens > hard_remaining_budget;
    if hard_fit_needed {
        let pre_total_tokens = system_tokens
            .saturating_add(summary_tokens)
            .saturating_add(pre_window_tokens);
        let pre_usage_pct = if hard_limit == 0 {
            0.0
        } else {
            (pre_total_tokens as f64 / hard_limit as f64) * 100.0
        };
        tracing::info!(
            "[{}] Context hard-limit fit needed: pre_total={} (system={}, summary={}, window={}), hard_limit={}, usage={:.1}%",
            session.id,
            pre_total_tokens,
            system_tokens,
            summary_tokens,
            pre_window_tokens,
            hard_limit,
            pre_usage_pct
        );
    }

    // 6. Select segments, reserving the notice only if an anchor must be dropped.
    let notice = (hard_fit_needed
        && !system_messages
            .iter()
            .any(is_protected_history_omission_notice))
    .then(protected_history_omission_notice);
    let notice_tokens = notice
        .as_ref()
        .map_or(0, |message| counter.count_message(message));
    let selection = select_segments_within_budget(segments, hard_remaining_budget, notice_tokens);
    if selection.protected_segments_removed > 0 {
        tracing::warn!(
            session_id = %session.id,
            protected_segments_removed = selection.protected_segments_removed,
            input_limit = hard_limit,
            "Hard input limit omitted protected conversation segments"
        );
        if let Some(notice) = notice {
            if notice_tokens > hard_remaining_budget {
                return Err(BudgetError::SystemPromptTooLarge {
                    system_tokens: required_prompt_tokens.saturating_add(notice_tokens),
                    available_tokens: hard_limit,
                });
            }
            system_tokens = system_tokens.saturating_add(notice_tokens);
            system_messages.push(notice);
        }
    }
    let mut selected_segments = selection.selected;
    let removed_count = selection.removed.len();
    let removed_messages_count: usize = selection.removed.iter().map(|s| s.messages.len()).sum();
    let removed_tool_segments_count = selection
        .removed
        .iter()
        .filter(|segment| segment.is_tool_chain)
        .count();
    let removed_tokens: u32 = selection.removed.iter().fold(0u32, |acc, segment| {
        acc.saturating_add(segment.token_estimate)
    });
    let compressed_message_ids: Vec<String> = selection
        .removed
        .iter()
        .flat_map(|segment| segment.messages.iter())
        .map(|message| message.id.clone())
        .collect();

    // 7. Build final message list
    let mut prepared_messages = system_messages;

    // Inject conversation summary between system messages and the window.
    // This preserves context from earlier (compressed) parts of the conversation.
    if let Some(summary_message) = summary_message {
        prepared_messages.push(summary_message);
    }

    // Add selected segments - use take to avoid cloning
    for segment in &mut selected_segments {
        prepared_messages.append(&mut segment.messages);
    }

    // 8. Calculate final token usage
    let window_tokens: u32 = selected_segments
        .iter()
        .fold(0u32, |acc, s| acc.saturating_add(s.token_estimate));
    let kept_messages_count: usize = selected_segments.iter().map(|s| s.messages.len()).sum();

    let total_tokens = system_tokens
        .saturating_add(summary_tokens)
        .saturating_add(window_tokens);

    let token_usage = TokenUsageBreakdown {
        system_tokens,
        summary_tokens,
        window_tokens,
        total_tokens,
        budget_limit: hard_limit,
    };

    let truncation_occurred = removed_count > 0;
    if truncation_occurred {
        tracing::info!(
            "[{}] Context hard-limit fit result: removed_segments={}, removed_messages={}, removed_tool_segments={}, removed_tokens={}, kept_segments={}, kept_messages={}, final_total={} / {} ({:.1}%)",
            session.id,
            removed_count,
            removed_messages_count,
            removed_tool_segments_count,
            removed_tokens,
            selected_segments.len(),
            kept_messages_count,
            total_tokens,
            hard_limit,
            token_usage.usage_percentage()
        );
    }

    Ok(PreparedContext {
        messages: prepared_messages,
        token_usage,
        truncation_occurred,
        segments_removed: removed_count,
        compressed_message_ids,
        prompt_cached_tool_outputs: prompt_cache_result.compacted_tool_outputs,
        prompt_cached_tool_tokens_saved: prompt_cache_result.tokens_saved,
    })
}

/// Select message segments within the remaining budget.
///
/// Takes segments from the end (most recent) until budget is filled.
/// Respects tool-chain atomicity - never splits tool calls from their results.
fn select_segments_within_budget(
    segments: Vec<MessageSegment>,
    remaining_budget: u32,
    protected_omission_notice_tokens: u32,
) -> SegmentSelectionResult {
    let total_tokens = segments.iter().fold(0u32, |acc, segment| {
        acc.saturating_add(segment.token_estimate)
    });
    if total_tokens <= remaining_budget {
        return SegmentSelectionResult {
            selected: segments,
            removed: Vec::new(),
            protected_segments_removed: 0,
        };
    }

    let mut keep_flags = vec![true; segments.len()];
    let mut protected_flags = vec![false; segments.len()];
    let mut current_tokens = total_tokens;

    // Prefer preserving the original question and latest textual outcome.
    if let Some(first_user_index) = segments.iter().position(segment_contains_user) {
        protected_flags[first_user_index] = true;
    }
    let latest_user_index = segments.iter().rposition(segment_contains_user);
    if let Some(index) = latest_user_index {
        protected_flags[index] = true;
    }
    // The runtime may append a resume message with the User role after the
    // latest actual user input. Protect that input before optional trimming.
    let current_user_index = segments
        .iter()
        .rposition(|segment| {
            segment.messages.iter().any(|message| {
                message.role == Role::User && !bamboo_domain::is_system_resume_message(message)
            })
        })
        .or(latest_user_index);
    if let Some(index) = current_user_index {
        protected_flags[index] = true;
    }
    if let Some(last_assistant_text_index) =
        segments.iter().rposition(segment_contains_assistant_text)
    {
        protected_flags[last_assistant_text_index] = true;
    }

    // Phase 1: drop oldest tool chains first (usually intermediate execution traces).
    for index in 0..segments.len() {
        if current_tokens <= remaining_budget {
            break;
        }
        if !keep_flags[index] || protected_flags[index] {
            continue;
        }
        if segments[index].is_tool_chain {
            if segment_contains_skill_tool_chain(&segments[index]) {
                continue;
            }
            keep_flags[index] = false;
            current_tokens = current_tokens.saturating_sub(segments[index].token_estimate);
        }
    }

    // Phase 2: if still over, drop oldest non-tool segments except protected anchors.
    for index in 0..segments.len() {
        if current_tokens <= remaining_budget {
            break;
        }
        if !keep_flags[index] || protected_flags[index] {
            continue;
        }
        if !segments[index].is_tool_chain {
            keep_flags[index] = false;
            current_tokens = current_tokens.saturating_sub(segments[index].token_estimate);
        }
    }

    // Phase 3: remove any remaining non-protected segments.
    for index in 0..segments.len() {
        if current_tokens <= remaining_budget {
            break;
        }
        if !keep_flags[index] || protected_flags[index] {
            continue;
        }
        keep_flags[index] = false;
        current_tokens = current_tokens.saturating_sub(segments[index].token_estimate);
    }

    // Reserve the omission notice in the fallback. Try the other protected
    // segments first so the current user input can stay whenever it fits.
    let mut protected_segments_removed = 0;
    if current_tokens > remaining_budget {
        let remaining_budget = remaining_budget.saturating_sub(protected_omission_notice_tokens);
        let indices = (0..segments.len())
            .filter(|index| Some(*index) != current_user_index)
            .chain(current_user_index);
        for index in indices {
            if current_tokens <= remaining_budget {
                break;
            }
            if !keep_flags[index] || !protected_flags[index] {
                continue;
            }
            keep_flags[index] = false;
            current_tokens = current_tokens.saturating_sub(segments[index].token_estimate);
            protected_segments_removed += 1;
        }
    }

    let mut selected = Vec::new();
    let mut removed = Vec::new();
    for (index, segment) in segments.into_iter().enumerate() {
        if keep_flags[index] {
            selected.push(segment);
        } else {
            removed.push(segment);
        }
    }

    SegmentSelectionResult {
        selected,
        removed,
        protected_segments_removed,
    }
}

struct SegmentSelectionResult {
    selected: Vec<MessageSegment>,
    removed: Vec<MessageSegment>,
    protected_segments_removed: usize,
}

struct PromptCacheCompactionResult {
    messages: Vec<bamboo_domain::Message>,
    compacted_tool_outputs: usize,
    tokens_saved: u32,
    /// Best-known total context tokens (messages + summary) after this step.
    /// Used by downstream compaction passes to gate on actual context pressure.
    total_tokens_after: u32,
}

#[derive(Clone, Copy)]
struct PromptCachePolicy {
    min_tool_output_chars: usize,
    head_chars: usize,
    tail_chars: usize,
    recent_user_turns: usize,
    recent_tool_chains: usize,
}

struct PromptCacheCandidate {
    index: usize,
    cached_summary: String,
    old_tokens: u32,
    new_tokens: u32,
    saved_tokens: u32,
}

fn maybe_compact_old_tool_outputs_for_prompt(
    session: &Session,
    mut active_messages: Vec<bamboo_domain::Message>,
    budget: &TokenBudget,
    counter: &dyn TokenCounter,
    summary_tokens: u32,
) -> PromptCacheCompactionResult {
    // Count the active window once. This is the single source of truth for the
    // post-step total reported to downstream compaction passes.
    let mut total_tokens = counter
        .count_messages(&active_messages)
        .saturating_add(summary_tokens);

    let no_op = |messages: Vec<bamboo_domain::Message>, total: u32| PromptCacheCompactionResult {
        messages,
        compacted_tool_outputs: 0,
        tokens_saved: 0,
        total_tokens_after: total,
    };

    if active_messages.is_empty() {
        return no_op(active_messages, total_tokens);
    }
    let policy = prompt_cache_policy_from_budget(budget);

    let context_window = budget.max_context_tokens;
    if context_window == 0 {
        return no_op(active_messages, total_tokens);
    }

    // Keep the configured number of latest user turns unmodified when
    // compacting older tool traces. conclusion_with_options tool calls do not create
    // Role::User messages, so they are naturally excluded from this
    // turn boundary.
    let Some(protected_turn_start) =
        recent_user_turn_start_index(&active_messages, policy.recent_user_turns)
    else {
        return no_op(active_messages, total_tokens);
    };

    let trigger_limit = budget.compression_trigger_context_tokens();
    if total_tokens <= trigger_limit {
        return no_op(active_messages, total_tokens);
    }

    let usage_before = (total_tokens as f64 / context_window as f64) * 100.0;
    let tool_call_names = tool_call_name_index(&active_messages);
    let protected_recent_calls =
        collect_recent_tool_call_ids(&active_messages, policy.recent_tool_chains);
    let mut candidates = build_prompt_cache_candidates(
        &active_messages,
        protected_turn_start,
        &protected_recent_calls,
        &tool_call_names,
        policy,
        counter,
    );

    if candidates.is_empty() {
        return no_op(active_messages, total_tokens);
    }

    // Compact highest-yield candidates first so we minimize how many messages
    // are rewritten while still getting below the trigger threshold.
    sort_prompt_cache_candidates(&mut candidates);

    let mut compacted_count = 0usize;
    let mut saved_tokens_total = 0u32;

    for candidate in candidates {
        if total_tokens <= trigger_limit {
            break;
        }
        let message = &mut active_messages[candidate.index];
        message.content = candidate.cached_summary;

        compacted_count += 1;
        saved_tokens_total = saved_tokens_total.saturating_add(candidate.saved_tokens);
        total_tokens = total_tokens
            .saturating_sub(candidate.old_tokens)
            .saturating_add(candidate.new_tokens);
    }

    if compacted_count > 0 {
        let usage_after = (total_tokens as f64 / context_window as f64) * 100.0;
        tracing::info!(
            "[{}] Prompt-side tool output cache applied: compacted_messages={}, saved_tokens={}, usage_before={:.1}%, usage_after={:.1}%, trigger={:.1}%, trigger_tokens={}",
            session.id,
            compacted_count,
            saved_tokens_total,
            usage_before,
            usage_after,
            (trigger_limit as f64 / context_window as f64) * 100.0,
            trigger_limit
        );
    }

    PromptCacheCompactionResult {
        messages: active_messages,
        compacted_tool_outputs: compacted_count,
        tokens_saved: saved_tokens_total,
        total_tokens_after: total_tokens,
    }
}

/// Order prompt-cache candidates highest-yield first (ties broken by original
/// position). Both the savings estimate and the apply pass compact in this
/// order, so they must share it to stay consistent.
fn sort_prompt_cache_candidates(candidates: &mut [PromptCacheCandidate]) {
    candidates.sort_by(|a, b| {
        b.saved_tokens
            .cmp(&a.saved_tokens)
            .then_with(|| a.index.cmp(&b.index))
    });
}

/// Estimate how many tokens prompt cache compaction could save without modifying any messages.
///
/// This is used by the microcompact-first pass to decide whether lightweight prompt
/// section stripping or prompt cache compaction alone can bring usage below the trigger
/// threshold, avoiding an expensive LLM summarization call.
pub fn estimate_prompt_cache_savings(
    session: &Session,
    budget: &TokenBudget,
    counter: &dyn TokenCounter,
    summary_tokens: u32,
) -> u32 {
    estimate_prompt_cache_savings_with_fixed_tokens(session, budget, counter, summary_tokens, 0)
}

/// Fixed-token-aware variant of [`estimate_prompt_cache_savings`].
pub fn estimate_prompt_cache_savings_with_fixed_tokens(
    session: &Session,
    budget: &TokenBudget,
    counter: &dyn TokenCounter,
    summary_tokens: u32,
    additional_fixed_tokens: u32,
) -> u32 {
    let active_messages = crate::compression_tooling::active_messages_for_budget(session);
    if active_messages.is_empty() {
        return 0;
    }
    let policy = prompt_cache_policy_from_budget(budget);
    let context_window = budget.max_context_tokens;
    if context_window == 0 {
        return 0;
    }
    let Some(protected_turn_start) =
        recent_user_turn_start_index(&active_messages, policy.recent_user_turns)
    else {
        return 0;
    };

    // The apply pass (maybe_compact_old_tool_outputs_for_prompt) only compacts
    // when over the trigger and stops as soon as it drops back below it. Mirror
    // that exactly here so the microcompact-first decision does not over-estimate
    // savings and skip a summarization that was actually required.
    let trigger_limit = budget.compression_trigger_context_tokens();
    let mut total_tokens = counter
        .count_messages(&active_messages)
        .saturating_add(summary_tokens)
        .saturating_add(additional_fixed_tokens);
    if total_tokens <= trigger_limit {
        return 0;
    }

    let tool_call_names = tool_call_name_index(&active_messages);
    let protected_recent_calls =
        collect_recent_tool_call_ids(&active_messages, policy.recent_tool_chains);
    let mut candidates = build_prompt_cache_candidates(
        &active_messages,
        protected_turn_start,
        &protected_recent_calls,
        &tool_call_names,
        policy,
        counter,
    );
    sort_prompt_cache_candidates(&mut candidates);

    let mut saved_tokens_total = 0u32;
    for candidate in candidates {
        if total_tokens <= trigger_limit {
            break;
        }
        saved_tokens_total = saved_tokens_total.saturating_add(candidate.saved_tokens);
        total_tokens = total_tokens
            .saturating_sub(candidate.old_tokens)
            .saturating_add(candidate.new_tokens);
    }
    saved_tokens_total
}

fn build_prompt_cache_candidates(
    messages: &[bamboo_domain::Message],
    protected_turn_start: usize,
    protected_recent_calls: &HashSet<String>,
    tool_call_names: &HashMap<String, String>,
    policy: PromptCachePolicy,
    counter: &dyn TokenCounter,
) -> Vec<PromptCacheCandidate> {
    let mut candidates = Vec::new();

    for (index, message) in messages.iter().enumerate() {
        if index >= protected_turn_start || message.role != Role::Tool {
            continue;
        }

        let Some(tool_call_id) = message.tool_call_id.as_deref() else {
            continue;
        };
        if protected_recent_calls.contains(tool_call_id) {
            continue;
        }

        let Some(tool_name) = tool_call_names.get(tool_call_id) else {
            continue;
        };
        if !is_cacheable_tool_name(tool_name) {
            continue;
        }

        let original_char_count = message.content.chars().count();
        if original_char_count < policy.min_tool_output_chars {
            continue;
        }

        let cached_summary = build_cached_tool_output_summary(
            tool_name,
            &message.content,
            policy.head_chars,
            policy.tail_chars,
        );
        if cached_summary.chars().count() >= original_char_count {
            continue;
        }

        let old_tokens = counter.count_message(message);
        if old_tokens == 0 {
            continue;
        }

        let mut preview_message = message.clone();
        preview_message.content = cached_summary.clone();
        let new_tokens = counter.count_message(&preview_message);
        if new_tokens >= old_tokens {
            continue;
        }

        candidates.push(PromptCacheCandidate {
            index,
            cached_summary,
            old_tokens,
            new_tokens,
            saved_tokens: old_tokens.saturating_sub(new_tokens),
        });
    }

    candidates
}

fn recent_user_turn_start_index(
    messages: &[bamboo_domain::Message],
    keep_recent_turns: usize,
) -> Option<usize> {
    if keep_recent_turns == 0 {
        return Some(0);
    }
    let user_indices: Vec<usize> = messages
        .iter()
        .enumerate()
        .filter_map(|(index, message)| (message.role == Role::User).then_some(index))
        .collect();
    if user_indices.len() < keep_recent_turns {
        return None;
    }
    Some(user_indices[user_indices.len() - keep_recent_turns])
}

fn tool_call_name_index(messages: &[bamboo_domain::Message]) -> HashMap<String, String> {
    let mut index = HashMap::new();
    for message in messages {
        if message.role != Role::Assistant {
            continue;
        }
        let Some(tool_calls) = message.tool_calls.as_ref() else {
            continue;
        };
        for call in tool_calls {
            if call.id.trim().is_empty() {
                continue;
            }
            index.insert(call.id.clone(), call.function.name.clone());
        }
    }
    index
}

fn collect_recent_tool_call_ids(
    messages: &[bamboo_domain::Message],
    keep_recent_calls: usize,
) -> HashSet<String> {
    let mut result = HashSet::new();
    if keep_recent_calls == 0 {
        return result;
    }

    for message in messages.iter().rev() {
        if message.role != Role::Assistant {
            continue;
        }
        let Some(tool_calls) = message.tool_calls.as_ref() else {
            continue;
        };
        for call in tool_calls.iter().rev() {
            if !call.id.trim().is_empty() {
                result.insert(call.id.clone());
            }
            if result.len() >= keep_recent_calls {
                return result;
            }
        }
    }

    result
}

fn is_cacheable_tool_name(tool_name: &str) -> bool {
    matches!(
        tool_name,
        "Read" | "Grep" | "Bash" | "BashOutput" | "WebFetch"
    )
}

fn prompt_cache_policy_from_budget(budget: &TokenBudget) -> PromptCachePolicy {
    let min_tool_output_chars = (budget.prompt_cache_min_tool_output_chars as usize)
        .min(PROMPT_CACHE_MAX_MIN_TOOL_OUTPUT_CHARS);
    let head_chars = (budget.prompt_cache_head_chars as usize).min(PROMPT_CACHE_MAX_EXCERPT_CHARS);
    let tail_chars = (budget.prompt_cache_tail_chars as usize).min(PROMPT_CACHE_MAX_EXCERPT_CHARS);
    let recent_user_turns =
        (budget.prompt_cache_recent_user_turns as usize).min(PROMPT_CACHE_MAX_RECENT_USER_TURNS);
    let recent_tool_chains =
        (budget.prompt_cache_recent_tool_chains as usize).min(PROMPT_CACHE_MAX_RECENT_TOOL_CHAINS);

    PromptCachePolicy {
        min_tool_output_chars,
        head_chars,
        tail_chars,
        recent_user_turns,
        recent_tool_chains,
    }
}

fn build_cached_tool_output_summary(
    tool_name: &str,
    content: &str,
    head_chars: usize,
    tail_chars: usize,
) -> String {
    let line_count = content.lines().count();
    let char_count = content.chars().count();

    // Scale the preserved excerpt with the output size so large outputs keep a
    // meaningful slice instead of a fixed sliver: ~2% head + ~1% tail, floored
    // at the configured sizes and capped so the summary can never rival the
    // original. (A 200K-char output keeps ~4K+2K instead of 280+180.)
    let head_chars = (char_count / 50)
        .max(head_chars)
        .min(PROMPT_CACHE_MAX_EXCERPT_CHARS);
    let tail_chars = (char_count / 100)
        .max(tail_chars)
        .min(PROMPT_CACHE_MAX_EXCERPT_CHARS);
    let head = take_first_chars(content, head_chars);
    let tail = take_last_chars(content, tail_chars);

    let semantic_section = if char_count > 5000 {
        let excerpt = extract_semantic_lines(content, 300);
        if excerpt.is_empty() {
            String::new()
        } else {
            format!("semantic_excerpt:\n{excerpt}\n")
        }
    } else {
        String::new()
    };

    // tool_call_id is intentionally omitted: the message retains it in its
    // structured `tool_call_id` field, so repeating it in the text only wastes
    // tokens. The model correlates calls via the structured field.
    format!(
        "{PROMPT_CACHE_MARKER}\n\
tool: {tool_name}\n\
original_chars: {char_count}\n\
original_lines: {line_count}\n\
head_excerpt:\n\
{head}\n\
{semantic_section}\
tail_excerpt:\n\
{tail}\n\
note: Full output remains in session history and UI; this compact summary is used for context efficiency."
    )
}

fn extract_semantic_lines(content: &str, max_chars: usize) -> String {
    let patterns = [
        "error",
        "warning",
        "fail",
        "panic",
        "exception",
        "timeout",
        "not found",
        "permission denied",
        "conflict",
        "src/",
        "crates/",
        ".rs:",
        ".ts:",
        ".js:",
        ".toml:",
        "file:",
        "path:",
    ];
    let mut seen = std::collections::HashSet::new();
    let mut result = String::new();
    for line in content.lines() {
        let lower = line.to_lowercase();
        if !patterns.iter().any(|p| lower.contains(p)) || line.trim().is_empty() {
            continue;
        }
        let trimmed = line.trim();
        if seen.insert(trimmed.to_string()) {
            if !result.is_empty() {
                result.push('\n');
            }
            result.push_str(trimmed);
            if result.chars().count() >= max_chars {
                break;
            }
        }
    }
    result
}

fn take_first_chars(value: &str, max_chars: usize) -> String {
    value.chars().take(max_chars).collect()
}

fn take_last_chars(value: &str, max_chars: usize) -> String {
    let mut tail: Vec<char> = value.chars().rev().take(max_chars).collect();
    tail.reverse();
    tail.into_iter().collect()
}

fn segment_contains_user(segment: &MessageSegment) -> bool {
    segment
        .messages
        .iter()
        .any(|message| message.role == Role::User)
}

fn segment_contains_assistant_text(segment: &MessageSegment) -> bool {
    segment.messages.iter().any(|message| {
        message.role == Role::Assistant
            && !message.content.trim().is_empty()
            && message
                .tool_calls
                .as_ref()
                .is_none_or(|calls| calls.is_empty())
    })
}

fn segment_contains_skill_tool_chain(segment: &MessageSegment) -> bool {
    segment.messages.iter().any(|message| {
        if message.role != Role::Assistant {
            return false;
        }
        message.tool_calls.as_ref().is_some_and(|calls| {
            calls
                .iter()
                .any(|call| is_skill_tool_name(&call.function.name, SkillNameMatch::Exact))
        })
    })
}

/// Lightweight per-message compression for verbose old assistant analysis.
///
/// Identifies assistant messages before the protected turn window that:
/// - Have no tool calls (pure analysis/commentary)
/// - Exceed a character threshold
///
/// Replaces them with head/tail excerpts similar to prompt-side tool cache.
/// This is applied at context preparation time only — original messages
/// remain intact in the session store.
///
/// `total_tokens` is the current context total (messages + summary). Compaction
/// only runs when that exceeds the compression trigger: below the trigger there
/// is no pressure, and discarding earlier reasoning/analysis would degrade the
/// model for no benefit.
fn maybe_compact_old_assistant_analysis(
    messages: Vec<Message>,
    budget: &TokenBudget,
    total_tokens: u32,
) -> Vec<Message> {
    const MIN_CHARS: usize = 2000;
    const HEAD_CHARS: usize = 400;
    const TAIL_CHARS: usize = 200;

    // Pressure gate: leave analysis intact unless the context is actually over
    // the trigger threshold.
    let trigger_limit = budget.compression_trigger_context_tokens();
    if total_tokens <= trigger_limit {
        return messages;
    }

    // Match the tool-cache path: when there are fewer than the configured number
    // of user turns, protect everything (compact nothing) rather than treating
    // the whole conversation as old.
    let Some(protected_turn_start) =
        recent_user_turn_start_index(&messages, budget.prompt_cache_recent_user_turns as usize)
    else {
        return messages;
    };

    messages
        .into_iter()
        .enumerate()
        .map(|(index, mut message)| {
            if index >= protected_turn_start {
                return message;
            }
            if message.role != Role::Assistant {
                return message;
            }
            if message
                .tool_calls
                .as_ref()
                .is_some_and(|calls| !calls.is_empty())
            {
                return message;
            }
            let original_chars = message.content.chars().count();
            if original_chars < MIN_CHARS {
                return message;
            }

            let head = take_first_chars(&message.content, HEAD_CHARS);
            let tail = take_last_chars(&message.content, TAIL_CHARS);
            message.content = format!(
                "[compacted_assistant_analysis]\n\
                 original_chars: {original_chars}\n\
                 head_excerpt:\n{head}\n\
                 [... analysis compacted ...]\n\
                 tail_excerpt:\n{tail}\n\
                 note: Full analysis remains in session history. This compact summary is for context efficiency."
            );
            message
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compression_summary_message;
    use crate::counter::TiktokenTokenCounter;
    use crate::counter::TokenCounter;
    use crate::types::BudgetStrategy;
    use bamboo_domain::{ConversationSummary, Message, Role};
    use bamboo_domain::{FunctionCall, ToolCall};
    use std::collections::HashMap;

    struct DeterministicCounter {
        message_tokens: HashMap<String, u32>,
        text_tokens: HashMap<String, u32>,
        default_message_tokens: u32,
    }

    impl DeterministicCounter {
        fn new(default_message_tokens: u32) -> Self {
            Self {
                message_tokens: HashMap::new(),
                text_tokens: HashMap::new(),
                default_message_tokens,
            }
        }

        fn with_message_token(mut self, content: impl Into<String>, tokens: u32) -> Self {
            self.message_tokens.insert(content.into(), tokens);
            self
        }
    }

    impl TokenCounter for DeterministicCounter {
        fn count_message(&self, message: &Message) -> u32 {
            self.message_tokens
                .get(&message.content)
                .copied()
                .unwrap_or(self.default_message_tokens)
        }

        fn count_text(&self, text: &str) -> u32 {
            self.text_tokens.get(text).copied().unwrap_or(0)
        }
    }

    fn create_tool_call(id: &str) -> ToolCall {
        create_named_tool_call(id, "test")
    }

    fn create_named_tool_call(id: &str, name: &str) -> ToolCall {
        ToolCall {
            id: id.to_string(),
            tool_type: "function".to_string(),
            function: FunctionCall {
                name: name.to_string(),
                arguments: "{}".to_string(),
            },
        }
    }

    fn make_session_with_messages(messages: Vec<Message>) -> Session {
        let mut session = Session::new("test-session", "test-model");
        session.messages = messages;
        session
    }

    #[test]
    fn returns_all_messages_when_within_budget() {
        let counter = TiktokenTokenCounter::default();
        let budget = TokenBudget::for_model(128_000);

        let messages = vec![
            Message::system("You are helpful"),
            Message::user("Hello"),
            Message::assistant("Hi there", None),
        ];
        let session = make_session_with_messages(messages);

        let prepared = prepare_hybrid_context(&session, &budget, &counter).unwrap();

        assert!(!prepared.truncation_occurred);
        assert_eq!(prepared.messages.len(), 3);
        assert_eq!(prepared.segments_removed, 0);
    }

    #[test]
    fn always_includes_system_messages() {
        let counter = TiktokenTokenCounter::default();
        let budget = TokenBudget::for_model(128_000);

        let messages = vec![
            Message::system("System prompt"),
            Message::user("User message"),
        ];
        let session = make_session_with_messages(messages);

        let prepared = prepare_hybrid_context(&session, &budget, &counter).unwrap();

        assert!(prepared
            .messages
            .iter()
            .any(|m| m.role == bamboo_domain::Role::System));
    }

    #[test]
    fn truncates_when_budget_exceeded() {
        let counter = TiktokenTokenCounter::default();

        // Small budget to force truncation
        let budget = TokenBudget::new(500, 200, BudgetStrategy::Window { size: 50 });

        // Create many messages to exceed budget
        let mut messages = vec![Message::system("System")];
        for i in 0..50 {
            messages.push(Message::user(format!(
                "Message number {} with some content",
                i
            )));
            messages.push(Message::assistant(format!("Response {}", i), None));
        }

        let session = make_session_with_messages(messages.clone());

        let prepared = prepare_hybrid_context(&session, &budget, &counter).unwrap();

        assert!(prepared.truncation_occurred, "Should have truncated");
        assert!(
            prepared.messages.len() < messages.len(),
            "Should have fewer messages"
        );
        assert!(
            prepared.segments_removed > 0,
            "Should have removed some segments"
        );
    }

    #[test]
    fn fixed_provider_context_reduces_window_and_is_included_in_usage() {
        let counter = DeterministicCounter::new(20).with_message_token("system", 10);
        let budget =
            TokenBudget::with_safety_margin(100, 0, BudgetStrategy::Window { size: 50 }, 0);
        let session = make_session_with_messages(vec![
            Message::system("system"),
            Message::user("u1"),
            Message::assistant("a1", None),
            Message::user("u2"),
            Message::assistant("a2", None),
        ]);

        let prepared =
            prepare_hybrid_context_with_fixed_tokens(&session, &budget, &counter, 40).unwrap();

        assert!(prepared.truncation_occurred);
        assert_eq!(prepared.token_usage.system_tokens, 70);
        assert!(prepared.token_usage.total_tokens <= budget.max_request_input_tokens());
        assert!(prepared.messages.len() < session.messages.len());
        assert_eq!(prepared.messages.last().unwrap().content, "u2");
        assert!(prepared
            .compressed_message_ids
            .contains(&session.messages[4].id));
    }

    #[test]
    fn protected_history_omission_is_disclosed_and_budgeted_only_when_needed() {
        let counter = DeterministicCounter::new(15)
            .with_message_token("system", 10)
            .with_message_token("first user request", 60)
            .with_message_token("old answer", 10)
            .with_message_token("intermediate request", 20)
            .with_message_token("latest answer", 15)
            .with_message_token("latest user request", 20);
        let session = make_session_with_messages(vec![
            Message::system("system"),
            Message::user("first user request"),
            Message::assistant("old answer", None),
            Message::user("intermediate request"),
            Message::assistant("latest answer", None),
            Message::user("latest user request"),
        ]);
        let first_user_id = session.messages[1].id.clone();
        let retained = serde_json::to_vec(&session).unwrap();
        let budget =
            |limit| TokenBudget::with_safety_margin(limit, 0, BudgetStrategy::default(), 0);
        let ordinary = prepare_hybrid_context(&session, &budget(115), &counter).unwrap();
        assert!(ordinary.truncation_occurred);
        assert!(!ordinary.compressed_message_ids.contains(&first_user_id));
        assert_eq!(ordinary.token_usage.system_tokens, 10);

        let hard_fit = prepare_hybrid_context(&session, &budget(65), &counter).unwrap();
        assert!(hard_fit.compressed_message_ids.contains(&first_user_id));
        let notices: Vec<_> = hard_fit
            .messages
            .iter()
            .filter(|message| {
                message
                    .content
                    .contains("Key messages omitted by the model input limit")
            })
            .collect();
        assert_eq!(notices.len(), 1);
        assert_eq!(hard_fit.token_usage.system_tokens, 25);
        assert_eq!(hard_fit.token_usage.total_tokens, 60);
        assert_eq!(
            hard_fit.messages.last().unwrap().content,
            "latest user request"
        );
        assert_eq!(retained, serde_json::to_vec(&session).unwrap());

        assert!(matches!(
            prepare_hybrid_context(&session, &budget(15), &counter),
            Err(BudgetError::SystemPromptTooLarge {
                system_tokens: 25,
                available_tokens: 15
            })
        ));
    }

    #[test]
    fn omission_notice_leaves_room_for_the_user_before_a_runtime_resume_message() {
        let counter = DeterministicCounter::new(10)
            .with_message_token("original task", 30)
            .with_message_token("runtime resume", 30);
        let mut resume = Message::user("runtime resume");
        resume.metadata = Some(serde_json::json!({"runtime_kind": "child_completion_resume"}));
        assert!(bamboo_domain::is_system_resume_message(&resume));
        let session = make_session_with_messages(vec![
            Message::user("original task"),
            Message::user("current task"),
            Message::assistant("earlier answer", None),
            resume,
        ]);
        let budget = TokenBudget::with_safety_margin(25, 0, BudgetStrategy::default(), 0);
        let prepared = prepare_hybrid_context(&session, &budget, &counter).unwrap();
        assert!(prepared
            .messages
            .iter()
            .any(is_protected_history_omission_notice));
        assert_eq!(prepared.messages.last().unwrap().content, "current task");
        assert_eq!(prepared.token_usage.total_tokens, 20);
    }

    #[test]
    fn preserves_recent_messages_when_truncating() {
        let counter = TiktokenTokenCounter::default();
        let budget = TokenBudget::new(500, 200, BudgetStrategy::Window { size: 50 });

        let messages = vec![
            Message::system("System"),
            Message::user("Oldest message"),
            Message::assistant("Old response", None),
            Message::user("Recent message"),
            Message::assistant("Recent response", None),
        ];

        let session = make_session_with_messages(messages);

        let prepared = prepare_hybrid_context(&session, &budget, &counter).unwrap();

        // Recent messages should be preserved
        let last_user = prepared
            .messages
            .iter()
            .rev()
            .find(|m| m.role == bamboo_domain::Role::User);
        assert!(last_user.is_some());
        assert!(last_user.unwrap().content.contains("Recent"));
    }

    #[test]
    fn preserves_tool_call_chains() {
        let counter = TiktokenTokenCounter::default();
        let budget = TokenBudget::new(500, 200, BudgetStrategy::Window { size: 50 });

        let messages = vec![
            Message::system("System"),
            Message::user("Search"),
            Message::assistant("I'll search", Some(vec![create_tool_call("call_1")])),
            Message::tool_result("call_1", "Results"),
        ];

        let session = make_session_with_messages(messages);

        let prepared = prepare_hybrid_context(&session, &budget, &counter).unwrap();

        // If tool call is included, tool result must also be included
        let has_tool_call = prepared.messages.iter().any(|m| {
            m.tool_calls
                .as_ref()
                .is_some_and(|tc| tc.iter().any(|c| c.id == "call_1"))
        });
        let has_tool_result = prepared
            .messages
            .iter()
            .any(|m| m.tool_call_id.as_deref() == Some("call_1"));

        // Either both are present or neither is
        assert_eq!(
            has_tool_call, has_tool_result,
            "Tool call and result must stay together"
        );
    }

    #[test]
    fn errors_on_system_prompt_too_large() {
        let counter = TiktokenTokenCounter::default();

        // Tiny budget
        let budget = TokenBudget::new(100, 50, BudgetStrategy::default());

        // Huge system prompt
        let huge_system = "x".repeat(1000); // Way more than 50 tokens
        let messages = vec![Message::system(huge_system)];
        let session = make_session_with_messages(messages);

        let result = prepare_hybrid_context(&session, &budget, &counter);

        assert!(matches!(
            result,
            Err(BudgetError::SystemPromptTooLarge { .. })
        ));
    }

    #[test]
    fn calculates_token_usage_correctly() {
        let counter = TiktokenTokenCounter::default();
        let budget = TokenBudget::for_model(128_000);

        let messages = vec![
            Message::system("System"),
            Message::user("Hello"),
            Message::assistant("Hi", None),
        ];
        let session = make_session_with_messages(messages);

        let prepared = prepare_hybrid_context(&session, &budget, &counter).unwrap();

        // Verify usage breakdown sums correctly
        let expected_total = prepared.token_usage.system_tokens
            + prepared.token_usage.summary_tokens
            + prepared.token_usage.window_tokens;

        assert_eq!(prepared.token_usage.total_tokens, expected_total);
        assert!(prepared.token_usage.total_tokens <= prepared.token_usage.budget_limit);
    }

    #[test]
    fn summary_tokens_contribute_to_hard_limit_fitting() {
        let summary_text = "summary-budget-test";
        let summary_message = compression_summary_message(summary_text);
        let counter = DeterministicCounter::new(1)
            .with_message_token("System", 10)
            .with_message_token("Older user", 20)
            .with_message_token("Older assistant", 20)
            .with_message_token("Recent user", 20)
            .with_message_token("Recent assistant", 20)
            .with_message_token("Latest user", 20)
            .with_message_token(summary_message.content.clone(), 30);

        let mut budget = TokenBudget::with_safety_margin(
            130,
            50,
            BudgetStrategy::Hybrid {
                window_size: 20,
                enable_summarization: true,
            },
            0,
        );
        budget.compression_trigger_percent = 80;
        budget.compression_target_percent = 50;

        let mut session = make_session_with_messages(vec![
            Message::system("System"),
            Message::user("Older user"),
            Message::assistant("Older assistant", None),
            Message::user("Recent user"),
            Message::assistant("Recent assistant", None),
            Message::user("Latest user"),
        ]);
        session.conversation_summary = Some(ConversationSummary::new(summary_text, 2, 30));

        let prepared = prepare_hybrid_context(&session, &budget, &counter).unwrap();
        let hard_limit = budget.max_request_input_tokens();

        assert!(
            prepared.truncation_occurred,
            "summary reserve should contribute to hard-limit fitting when it pushes total context over the model context window"
        );
        assert_eq!(prepared.token_usage.summary_tokens, 30);
        assert!(
            prepared.token_usage.total_tokens <= hard_limit,
            "total tokens {} should stay within context window {} when summary is included",
            prepared.token_usage.total_tokens,
            hard_limit
        );
        assert!(
            10 + 30 + 100 > hard_limit,
            "test setup should exceed the hard limit only when summary tokens are counted"
        );
        assert!(
            prepared
                .messages
                .iter()
                .any(|message| message.content.contains(summary_text)),
            "prepared context should include the conversation summary"
        );
    }

    #[test]
    fn required_summary_and_system_prompt_must_fit_reserved_input_limit() {
        let summary_text = "oversized-required-summary";
        let summary_message = compression_summary_message(summary_text);
        let counter = DeterministicCounter::new(1)
            .with_message_token("System", 10)
            .with_message_token(summary_message.content, 55);
        let budget = TokenBudget::with_safety_margin(
            100,
            40,
            BudgetStrategy::Hybrid {
                window_size: 20,
                enable_summarization: true,
            },
            0,
        );
        let mut session = make_session_with_messages(vec![Message::system("System")]);
        session.conversation_summary = Some(ConversationSummary::new(summary_text, 1, 55));

        let result = prepare_hybrid_context(&session, &budget, &counter);

        assert!(matches!(
            result,
            Err(BudgetError::SystemPromptTooLarge {
                system_tokens: 65,
                available_tokens: 60
            })
        ));
    }

    #[test]
    fn handles_empty_session() {
        let counter = TiktokenTokenCounter::default();
        let budget = TokenBudget::for_model(128_000);

        let session = Session::new("empty", "test-model");
        let prepared = prepare_hybrid_context(&session, &budget, &counter).unwrap();

        assert!(!prepared.truncation_occurred);
        assert!(prepared.messages.is_empty());
        assert_eq!(prepared.token_usage.total_tokens, 0);
    }

    #[test]
    fn handles_session_with_only_system() {
        let counter = TiktokenTokenCounter::default();
        let budget = TokenBudget::for_model(128_000);

        let messages = vec![Message::system("System prompt")];
        let session = make_session_with_messages(messages);

        let prepared = prepare_hybrid_context(&session, &budget, &counter).unwrap();

        assert!(!prepared.truncation_occurred);
        assert_eq!(prepared.messages.len(), 1);
        assert!(prepared.token_usage.system_tokens > 0);
        assert_eq!(prepared.token_usage.window_tokens, 0);
    }

    #[test]
    fn enforces_budget_limit_never_exceeds() {
        // Test that prepared context never exceeds budget limit
        let counter = TiktokenTokenCounter::default();
        let budget = TokenBudget::new(300, 100, BudgetStrategy::Window { size: 50 });

        // Create messages that would exceed budget
        let messages = vec![
            Message::system("System prompt here"),
            Message::user("First user message with some content"),
            Message::assistant("First assistant response with more content here", None),
            Message::user("Second user message with some content"),
            Message::assistant("Second assistant response with more content here", None),
        ];
        let session = make_session_with_messages(messages);

        let prepared = prepare_hybrid_context(&session, &budget, &counter).unwrap();

        // Total should never exceed budget limit
        assert!(
            prepared.token_usage.total_tokens <= prepared.token_usage.budget_limit,
            "Total tokens {} should not exceed budget limit {}",
            prepared.token_usage.total_tokens,
            prepared.token_usage.budget_limit
        );
        assert_eq!(
            prepared.token_usage.budget_limit,
            budget.max_request_input_tokens()
        );
        assert!(
            prepared
                .token_usage
                .total_tokens
                .saturating_add(budget.max_output_tokens)
                .saturating_add(budget.safety_margin)
                <= budget.max_context_tokens,
            "Prepared input + output reserve + safety margin must fit the total context window"
        );
    }

    #[test]
    fn skips_oversized_segments() {
        // Test that segments exceeding remaining budget are skipped
        let counter = TiktokenTokenCounter::default();
        // Tight budget: large message should not fit, but small message should.
        let budget =
            TokenBudget::with_safety_margin(100, 50, BudgetStrategy::Window { size: 50 }, 0);

        // Use diverse text — BPE tokenizers compress repeated chars (e.g. "xxx...")
        // into very few tokens, so varied words produce a reliably large token count.
        let large_text: String = (0..50)
            .map(|i| format!("This is sentence number {i} with various words. "))
            .collect();
        let messages = vec![
            Message::system("System"),
            Message::user(&large_text),
            Message::user("Small message"),
        ];
        let session = make_session_with_messages(messages);

        let prepared = prepare_hybrid_context(&session, &budget, &counter).unwrap();

        // The large message should be skipped, small message should be included
        let has_large_message = prepared
            .messages
            .iter()
            .any(|m| m.content.contains("sentence number"));
        let has_small_message = prepared
            .messages
            .iter()
            .any(|m| m.content.contains("Small"));

        assert!(!has_large_message, "Oversized segment should be skipped");
        assert!(
            has_small_message,
            "Small message within budget should be included"
        );
    }

    #[test]
    fn handles_zero_remaining_budget() {
        // Test behavior when system prompt alone exceeds a tiny context window.
        let counter = TiktokenTokenCounter::default();
        let budget = TokenBudget::new(10, 50, BudgetStrategy::Window { size: 50 });

        let messages = vec![
            Message::system("System prompt that uses most of the budget"),
            Message::user("User message"),
        ];
        let session = make_session_with_messages(messages);

        // Should fail with SystemPromptTooLarge since system prompt exceeds
        // context window.
        let result = prepare_hybrid_context(&session, &budget, &counter);
        assert!(matches!(
            result,
            Err(BudgetError::SystemPromptTooLarge { .. })
        ));
    }

    #[test]
    fn handles_small_budget_with_fitting_system() {
        // Test with budget large enough for system but tight for additional messages
        let counter = TiktokenTokenCounter::default();
        // Budget: 200 total, 50 for output, 100 safety = 50 for system+window
        let budget = TokenBudget::new(200, 50, BudgetStrategy::Window { size: 50 });

        let messages = vec![
            Message::system(
                "This is a longer system prompt that uses up more of the available budget space",
            ),
            Message::user("User message"),
        ];
        let session = make_session_with_messages(messages);

        let prepared = prepare_hybrid_context(&session, &budget, &counter).unwrap();

        // System message should always be present
        let has_system = prepared
            .messages
            .iter()
            .any(|m| m.role == bamboo_domain::Role::System);
        assert!(has_system, "System message should always be included");

        // Budget should be enforced
        assert!(
            prepared.token_usage.total_tokens <= prepared.token_usage.budget_limit,
            "Total tokens should not exceed budget limit"
        );
    }

    #[test]
    fn excludes_precompressed_messages_from_llm_context() {
        let counter = TiktokenTokenCounter::default();
        let budget = TokenBudget::for_model(128_000);

        let mut archived = Message::user("Archived context");
        archived.compressed = true;
        archived.compressed_by_event_id = Some("evt-1".to_string());

        let messages = vec![
            Message::system("System"),
            archived,
            Message::user("Active message"),
            Message::assistant("Active response", None),
        ];
        let session = make_session_with_messages(messages);

        let prepared = prepare_hybrid_context(&session, &budget, &counter).unwrap();
        assert!(
            prepared
                .messages
                .iter()
                .all(|message| !message.content.contains("Archived context")),
            "Compressed messages must be excluded from LLM context"
        );
    }

    #[test]
    fn returns_newly_compressed_message_ids_when_truncated() {
        let counter = TiktokenTokenCounter::default();
        let budget = TokenBudget::new(500, 200, BudgetStrategy::Window { size: 50 });

        let mut messages = vec![Message::system("System")];
        for i in 0..24 {
            messages.push(Message::user(format!("Older message {}", i)));
            messages.push(Message::assistant(format!("Older response {}", i), None));
        }

        let session = make_session_with_messages(messages);
        let prepared = prepare_hybrid_context(&session, &budget, &counter).unwrap();

        assert!(prepared.truncation_occurred);
        assert!(
            !prepared.compressed_message_ids.is_empty(),
            "Truncation should return IDs for archived messages"
        );
    }

    #[test]
    fn prefers_purging_intermediate_tool_traces_under_budget_pressure() {
        let counter = TiktokenTokenCounter::default();
        let mut budget =
            TokenBudget::with_safety_margin(800, 200, BudgetStrategy::Window { size: 50 }, 100);
        budget.compression_trigger_percent = 70;

        let messages = vec![
            Message::system("System"),
            Message::user("How do we migrate database schema safely?"),
            Message::assistant(
                "Running analysis step 1",
                Some(vec![create_tool_call("call_1")]),
            ),
            Message::tool_result("call_1", "intermediate-tool-output-1 ".repeat(180)),
            Message::assistant(
                "Running analysis step 2",
                Some(vec![create_tool_call("call_2")]),
            ),
            Message::tool_result("call_2", "intermediate-tool-output-2 ".repeat(180)),
            Message::assistant(
                "Final answer: use an online migration with backfill and cutover.",
                None,
            ),
        ];
        let session = make_session_with_messages(messages);

        let prepared = prepare_hybrid_context(&session, &budget, &counter).unwrap();
        let has_question = prepared.messages.iter().any(|message| {
            message.role == Role::User && message.content.contains("migrate database schema")
        });
        let has_final_answer = prepared.messages.iter().any(|message| {
            message.role == Role::Assistant
                && message
                    .tool_calls
                    .as_ref()
                    .is_none_or(|calls| calls.is_empty())
                && message.content.contains("Final answer")
        });
        let tool_results_kept = prepared
            .messages
            .iter()
            .filter(|message| message.role == Role::Tool)
            .count();

        assert!(prepared.truncation_occurred);
        assert!(has_question, "Original user question should be preserved");
        assert!(
            has_final_answer,
            "Final assistant conclusion should be preserved"
        );
        assert!(
            tool_results_kept < 2,
            "At least one intermediate tool result should be purged"
        );
    }

    #[test]
    fn legacy_skill_preparation_requires_assistant_and_exact_names() {
        for role in [Role::Assistant, Role::User, Role::Tool, Role::System] {
            for (name, exact) in [
                ("load_skill", true),
                ("read_skill_resource", true),
                ("LOAD_SKILL", false),
                ("namespace::read_skill_resource", false),
                ("load_skill_extra", false),
            ] {
                let mut message = Message::assistant(
                    "",
                    Some(vec![create_named_tool_call("candidate-call", name)]),
                );
                message.role = role.clone();
                let segment = MessageSegment::from_message(message);
                assert_eq!(
                    segment_contains_skill_tool_chain(&segment),
                    role == Role::Assistant && exact,
                    "{role:?}/{name}"
                );
            }
        }
    }

    #[test]
    fn legacy_skill_phase_one_keeps_complete_mixed_chain_before_generic_chain() {
        for (name, exact) in [
            ("load_skill", true),
            ("read_skill_resource", true),
            ("namespace::load_skill", false),
        ] {
            let mut mixed = MessageSegment::from_message(Message::assistant(
                "",
                Some(vec![
                    create_named_tool_call("skill-call", name),
                    create_named_tool_call("other-call", "Read"),
                ]),
            ));
            mixed
                .messages
                .push(Message::tool_result("skill-call", "skill"));
            mixed
                .messages
                .push(Message::tool_result("other-call", "other"));
            mixed.token_estimate = 120;
            let mixed_bytes = serde_json::to_vec(&mixed.messages).unwrap();
            let mut generic = MessageSegment::from_message(Message::assistant(
                "",
                Some(vec![create_named_tool_call("generic-call", "Grep")]),
            ));
            generic
                .messages
                .push(Message::tool_result("generic-call", "generic"));
            generic.token_estimate = 120;
            let generic_bytes = serde_json::to_vec(&generic.messages).unwrap();
            let selection = select_segments_within_budget(vec![mixed, generic], 120, 0);
            assert_eq!(selection.selected.len(), 1);
            assert_eq!(selection.removed.len(), 1);
            let (expected_kept, expected_removed) = if exact {
                (mixed_bytes, generic_bytes)
            } else {
                (generic_bytes, mixed_bytes)
            };
            assert_eq!(
                serde_json::to_vec(&selection.selected[0].messages).unwrap(),
                expected_kept
            );
            assert_eq!(
                serde_json::to_vec(&selection.removed[0].messages).unwrap(),
                expected_removed
            );
        }
    }

    #[test]
    fn phase_one_preserves_skill_tool_chains_before_other_tool_chains() {
        let mut skill_segment = MessageSegment::from_message(Message::assistant(
            "Loading skill instructions",
            Some(vec![create_named_tool_call("call_skill", "load_skill")]),
        ));
        skill_segment.messages.push(Message::tool_result(
            "call_skill",
            "skill instructions payload",
        ));
        skill_segment.token_estimate = 120;

        let mut other_segment = MessageSegment::from_message(Message::assistant(
            "Running non-skill tool",
            Some(vec![create_named_tool_call("call_other", "Grep")]),
        ));
        other_segment
            .messages
            .push(Message::tool_result("call_other", "other output payload"));
        other_segment.token_estimate = 120;

        let selection = select_segments_within_budget(vec![skill_segment, other_segment], 120, 0);

        let selected_has_skill = selection.selected.iter().any(|segment| {
            segment
                .messages
                .iter()
                .any(|message| message.tool_call_id.as_deref() == Some("call_skill"))
        });
        let selected_has_other = selection.selected.iter().any(|segment| {
            segment
                .messages
                .iter()
                .any(|message| message.tool_call_id.as_deref() == Some("call_other"))
        });

        assert!(selected_has_skill, "load_skill chain should be preserved");
        assert!(
            !selected_has_other,
            "non-skill tool chain should be removed first in phase one"
        );
    }

    #[test]
    fn trigger_percent_does_not_force_auto_truncation_before_hard_limit() {
        let counter = TiktokenTokenCounter::default();
        let mut trigger_fifty_budget =
            TokenBudget::with_safety_margin(400, 100, BudgetStrategy::Window { size: 50 }, 100);
        trigger_fifty_budget.compression_trigger_percent = 50;

        let mut trigger_hundred_budget = trigger_fifty_budget.clone();
        trigger_hundred_budget.compression_trigger_percent = 100;

        let messages = vec![
            Message::system("System"),
            Message::user("Message A with enough content to consume noticeable token budget."),
            Message::assistant(
                "Response A with enough content to consume noticeable token budget.",
                None,
            ),
            Message::user("Message B with enough content to consume noticeable token budget."),
            Message::assistant(
                "Response B with enough content to consume noticeable token budget.",
                None,
            ),
            Message::user("Message C with enough content to consume noticeable token budget."),
            Message::assistant(
                "Response C with enough content to consume noticeable token budget.",
                None,
            ),
        ];
        let session = make_session_with_messages(messages);

        let trigger_fifty =
            prepare_hybrid_context(&session, &trigger_fifty_budget, &counter).unwrap();
        let trigger_hundred =
            prepare_hybrid_context(&session, &trigger_hundred_budget, &counter).unwrap();

        assert!(
            !trigger_fifty.truncation_occurred,
            "Crossing the configured tool exposure trigger should not auto-truncate context before the hard limit"
        );
        assert!(
            !trigger_hundred.truncation_occurred,
            "Hard-limit-only budget should also keep this context"
        );
        assert_eq!(trigger_fifty.messages.len(), trigger_hundred.messages.len());
        assert_eq!(
            trigger_fifty.token_usage.total_tokens,
            trigger_hundred.token_usage.total_tokens
        );
    }

    #[test]
    fn prompt_cache_compacts_old_tool_output_after_trigger_and_preserves_recent_turns() {
        let old_tool_output = "old-read-output ".repeat(120);
        let recent_tool_output = "recent-read-output ".repeat(120);

        let counter = DeterministicCounter::new(6)
            .with_message_token("System", 20)
            .with_message_token("User turn 1", 15)
            .with_message_token("Reading old files", 10)
            .with_message_token(old_tool_output.clone(), 220)
            .with_message_token("Old analysis", 10)
            .with_message_token("Need confirmation", 10)
            .with_message_token("User selected: OK", 8)
            .with_message_token("User turn 2", 15)
            .with_message_token("Reading recent files", 10)
            .with_message_token(recent_tool_output.clone(), 220)
            .with_message_token("Recent analysis", 10)
            .with_message_token("User turn 3", 15)
            .with_message_token("Current conclusion", 10);

        let mut budget =
            TokenBudget::with_safety_margin(650, 100, BudgetStrategy::Window { size: 60 }, 0);
        budget.compression_trigger_percent = 80;

        let messages = vec![
            Message::system("System"),
            Message::user("User turn 1"),
            Message::assistant(
                "Reading old files",
                Some(vec![create_named_tool_call("call_old", "Read")]),
            ),
            Message::tool_result("call_old", old_tool_output.clone()),
            Message::assistant("Old analysis", None),
            Message::assistant(
                "Need confirmation",
                Some(vec![create_named_tool_call(
                    "call_ask",
                    "conclusion_with_options",
                )]),
            ),
            Message::tool_result("call_ask", "User selected: OK"),
            Message::user("User turn 2"),
            Message::assistant(
                "Reading recent files",
                Some(vec![create_named_tool_call("call_recent", "Read")]),
            ),
            Message::tool_result("call_recent", recent_tool_output.clone()),
            Message::assistant("Recent analysis", None),
            Message::user("User turn 3"),
            Message::assistant("Current conclusion", None),
        ];
        let session = make_session_with_messages(messages);
        let prepared = prepare_hybrid_context(&session, &budget, &counter).unwrap();

        let old_tool = prepared
            .messages
            .iter()
            .find(|message| message.tool_call_id.as_deref() == Some("call_old"))
            .expect("old tool output should stay in prepared context");
        assert!(
            old_tool.content.contains(PROMPT_CACHE_MARKER),
            "older tool output should be replaced with cached summary once trigger is exceeded"
        );

        let recent_tool = prepared
            .messages
            .iter()
            .find(|message| message.tool_call_id.as_deref() == Some("call_recent"))
            .expect("recent tool output should stay in prepared context");
        assert!(
            recent_tool.content.contains("recent-read-output"),
            "recent-turn tool output should remain unmodified"
        );
    }

    #[test]
    fn prompt_cache_turn_boundary_is_based_on_user_messages_not_conclusion_with_options_calls() {
        let turn_one_tool_output = "turn-one-output ".repeat(120);
        let turn_two_tool_output = "turn-two-output ".repeat(120);

        let counter = DeterministicCounter::new(6)
            .with_message_token("System", 20)
            .with_message_token("First request", 15)
            .with_message_token("Turn one read", 10)
            .with_message_token(turn_one_tool_output.clone(), 220)
            .with_message_token("Need confirmation", 10)
            .with_message_token("User selected: Need changes", 8)
            .with_message_token("Second request", 15)
            .with_message_token("Turn two read", 10)
            .with_message_token(turn_two_tool_output.clone(), 220)
            .with_message_token("Third request", 15)
            .with_message_token("Done", 10);

        let mut budget =
            TokenBudget::with_safety_margin(680, 100, BudgetStrategy::Window { size: 60 }, 0);
        budget.compression_trigger_percent = 80;

        let messages = vec![
            Message::system("System"),
            Message::user("First request"),
            Message::assistant(
                "Turn one read",
                Some(vec![create_named_tool_call("call_turn_one", "Read")]),
            ),
            Message::tool_result("call_turn_one", turn_one_tool_output.clone()),
            Message::assistant(
                "Need confirmation",
                Some(vec![create_named_tool_call(
                    "call_ask",
                    "conclusion_with_options",
                )]),
            ),
            Message::tool_result("call_ask", "User selected: Need changes"),
            Message::user("Second request"),
            Message::assistant(
                "Turn two read",
                Some(vec![create_named_tool_call("call_turn_two", "Read")]),
            ),
            Message::tool_result("call_turn_two", turn_two_tool_output.clone()),
            Message::user("Third request"),
            Message::assistant("Done", None),
        ];
        let session = make_session_with_messages(messages);
        let prepared = prepare_hybrid_context(&session, &budget, &counter).unwrap();

        let turn_one_tool = prepared
            .messages
            .iter()
            .find(|message| message.tool_call_id.as_deref() == Some("call_turn_one"))
            .expect("turn one tool output should stay in prepared context");
        assert!(
            turn_one_tool.content.contains(PROMPT_CACHE_MARKER),
            "older turn should be cache-compacted when trigger is exceeded"
        );

        let turn_two_tool = prepared
            .messages
            .iter()
            .find(|message| message.tool_call_id.as_deref() == Some("call_turn_two"))
            .expect("turn two tool output should stay in prepared context");
        assert!(
            turn_two_tool.content.contains("turn-two-output"),
            "latest user turn should stay untouched; conclusion_with_options chain must not count as a separate user turn"
        );
    }

    #[test]
    fn prompt_cache_prioritizes_highest_token_savings_first() {
        let small_tool_output = "small-output ".repeat(120);
        let large_tool_output = "large-output ".repeat(240);

        let counter = DeterministicCounter::new(6)
            .with_message_token("System", 20)
            .with_message_token("Turn one", 15)
            .with_message_token("Read smaller file", 10)
            .with_message_token(small_tool_output.clone(), 120)
            .with_message_token("Read larger file", 10)
            .with_message_token(large_tool_output.clone(), 280)
            .with_message_token("Early analysis", 10)
            .with_message_token("Turn two", 15)
            .with_message_token("Read recent files 1", 10)
            .with_message_token("recent-output-1", 8)
            .with_message_token("Second turn analysis", 10)
            .with_message_token("Turn three", 15)
            .with_message_token("Read recent files 2", 10)
            .with_message_token("recent-output-2", 8)
            .with_message_token("Current conclusion", 10);

        let mut budget =
            TokenBudget::with_safety_margin(650, 100, BudgetStrategy::Window { size: 60 }, 0);
        budget.compression_trigger_percent = 80;

        let messages = vec![
            Message::system("System"),
            Message::user("Turn one"),
            Message::assistant(
                "Read smaller file",
                Some(vec![create_named_tool_call("call_small", "Read")]),
            ),
            Message::tool_result("call_small", small_tool_output.clone()),
            Message::assistant(
                "Read larger file",
                Some(vec![create_named_tool_call("call_large", "Read")]),
            ),
            Message::tool_result("call_large", large_tool_output.clone()),
            Message::assistant("Early analysis", None),
            Message::user("Turn two"),
            Message::assistant(
                "Read recent files 1",
                Some(vec![create_named_tool_call("call_recent_one", "Read")]),
            ),
            Message::tool_result("call_recent_one", "recent-output-1"),
            Message::assistant("Second turn analysis", None),
            Message::user("Turn three"),
            Message::assistant(
                "Read recent files 2",
                Some(vec![create_named_tool_call("call_recent_two", "Read")]),
            ),
            Message::tool_result("call_recent_two", "recent-output-2"),
            Message::assistant("Current conclusion", None),
        ];

        let session = make_session_with_messages(messages);
        let prepared = prepare_hybrid_context(&session, &budget, &counter).unwrap();

        let small_tool = prepared
            .messages
            .iter()
            .find(|message| message.tool_call_id.as_deref() == Some("call_small"))
            .expect("small tool output should stay in prepared context");
        assert!(
            small_tool.content.contains("small-output"),
            "smaller candidate should remain untouched when larger candidate can satisfy trigger"
        );

        let large_tool = prepared
            .messages
            .iter()
            .find(|message| message.tool_call_id.as_deref() == Some("call_large"))
            .expect("large tool output should stay in prepared context");
        assert!(
            large_tool.content.contains(PROMPT_CACHE_MARKER),
            "largest savings candidate should be compacted first"
        );

        assert_eq!(
            prepared.prompt_cached_tool_outputs, 1,
            "only one compaction should be required when highest-savings candidate is selected first"
        );
    }

    #[test]
    fn prompt_cache_respects_budget_min_tool_output_chars_setting() {
        let old_tool_output = "old-read-output ".repeat(120);
        let recent_tool_output = "recent-read-output ".repeat(120);

        let counter = DeterministicCounter::new(6)
            .with_message_token("System", 20)
            .with_message_token("User turn 1", 15)
            .with_message_token("Reading old files", 10)
            .with_message_token(old_tool_output.clone(), 220)
            .with_message_token("Old analysis", 10)
            .with_message_token("User turn 2", 15)
            .with_message_token("Reading recent files", 10)
            .with_message_token(recent_tool_output.clone(), 220)
            .with_message_token("Recent analysis", 10)
            .with_message_token("User turn 3", 15)
            .with_message_token("Current conclusion", 10);

        let mut budget =
            TokenBudget::with_safety_margin(700, 100, BudgetStrategy::Window { size: 60 }, 0);
        budget.compression_trigger_percent = 80;
        budget.prompt_cache_min_tool_output_chars = 10_000;

        let messages = vec![
            Message::system("System"),
            Message::user("User turn 1"),
            Message::assistant(
                "Reading old files",
                Some(vec![create_named_tool_call("call_old", "Read")]),
            ),
            Message::tool_result("call_old", old_tool_output.clone()),
            Message::assistant("Old analysis", None),
            Message::user("User turn 2"),
            Message::assistant(
                "Reading recent files",
                Some(vec![create_named_tool_call("call_recent", "Read")]),
            ),
            Message::tool_result("call_recent", recent_tool_output.clone()),
            Message::assistant("Recent analysis", None),
            Message::user("User turn 3"),
            Message::assistant("Current conclusion", None),
        ];

        let session = make_session_with_messages(messages);
        let prepared = prepare_hybrid_context(&session, &budget, &counter).unwrap();

        let old_tool = prepared
            .messages
            .iter()
            .find(|message| message.tool_call_id.as_deref() == Some("call_old"))
            .expect("old tool output should stay in prepared context");
        assert!(
            old_tool.content.contains("old-read-output"),
            "raising min_tool_output_chars should suppress prompt-side cache compaction"
        );
        assert_eq!(prepared.prompt_cached_tool_outputs, 0);
    }

    #[test]
    fn hard_limit_fit_stays_within_budget_limit_and_keeps_latest_goal() {
        let counter = TiktokenTokenCounter::default();
        let mut budget =
            TokenBudget::with_safety_margin(900, 200, BudgetStrategy::Window { size: 80 }, 100);
        budget.compression_trigger_percent = 80;
        budget.compression_target_percent = 50;

        let mut messages = vec![Message::system("System prompt")];
        for i in 0..20 {
            messages.push(Message::user(format!(
                "Question {} with enough content to pressure token usage in the context window.",
                i
            )));
            messages.push(Message::assistant(
                format!(
                    "Answer {} with enough content to pressure token usage in the context window.",
                    i
                ),
                None,
            ));
        }

        let session = make_session_with_messages(messages);
        let prepared = prepare_hybrid_context(&session, &budget, &counter).unwrap();
        let keeps_latest_goal = prepared
            .messages
            .iter()
            .any(|message| message.role == Role::User && message.content.contains("Question 19"));

        assert!(prepared.truncation_occurred);
        assert!(
            prepared.token_usage.total_tokens <= prepared.token_usage.budget_limit,
            "Hard-limit fitting should keep total tokens within the model context window"
        );
        assert!(
            keeps_latest_goal,
            "Latest user goal/request should survive hard-limit fitting"
        );
    }

    #[test]
    fn semantic_extraction_finds_error_lines_in_large_output() {
        let content = "line 1\nline 2\nerror: missing semicolon at src/main.rs:42\nline 4\n"
            .to_string()
            .repeat(1500); // ~6000+ chars
        let excerpt = extract_semantic_lines(&content, 300);
        assert!(
            excerpt.contains("error: missing semicolon at src/main.rs:42"),
            "should extract the error line"
        );
    }

    #[test]
    fn semantic_extraction_empty_for_no_matches() {
        let content = "hello world\nfoo bar\nbaz qux\n".repeat(2000);
        let excerpt = extract_semantic_lines(&content, 300);
        assert!(excerpt.is_empty(), "no pattern matches → empty excerpt");
    }

    #[test]
    fn cached_summary_includes_semantic_excerpt_for_large_output() {
        let content = "normal line\n".repeat(600); // ~7200 chars
        let summary = build_cached_tool_output_summary("Bash", &content, 280, 180);
        // No matching patterns → no semantic_excerpt
        assert!(
            !summary.contains("semantic_excerpt"),
            "no semantic patterns → no semantic_excerpt section"
        );
    }

    #[test]
    fn cached_summary_includes_semantic_excerpt_with_errors() {
        let mut content = String::new();
        for i in 0..500 {
            content.push_str(&format!("output line {i}\n"));
        }
        content.push_str("error: compilation failed at src/lib.rs:10\n");
        content.push_str("warning: unused variable in crates/mod.rs:5\n");
        for i in 500..1000 {
            content.push_str(&format!("more output {i}\n"));
        }
        let summary = build_cached_tool_output_summary("Bash", &content, 280, 180);
        assert!(
            summary.contains("semantic_excerpt"),
            "large output with errors should have semantic_excerpt"
        );
        assert!(
            summary.contains("error: compilation failed"),
            "semantic excerpt should contain the error line"
        );
        assert!(
            summary.contains("warning: unused variable"),
            "semantic excerpt should contain the warning line"
        );
    }

    #[test]
    fn assistant_analysis_not_compacted_below_trigger() {
        // Context well under the trigger: verbose old analysis must be left intact
        // (no pressure → no value in discarding reasoning).
        let mut budget =
            TokenBudget::with_safety_margin(1000, 100, BudgetStrategy::Window { size: 50 }, 0);
        budget.compression_trigger_percent = 80; // trigger = 800 tokens

        let big_analysis = "analysis ".repeat(400); // ~3600 chars, > MIN_CHARS
        let messages = vec![
            Message::user("u1"),
            Message::assistant(big_analysis.clone(), None),
            Message::user("u2"),
            Message::user("u3"),
        ];

        // total_tokens (500) <= trigger (800): gate should short-circuit.
        let result = maybe_compact_old_assistant_analysis(messages, &budget, 500);

        assert_eq!(
            result[1].content, big_analysis,
            "old assistant analysis must not be compacted when context is below the trigger"
        );
    }

    #[test]
    fn assistant_analysis_compacted_above_trigger() {
        let mut budget =
            TokenBudget::with_safety_margin(1000, 100, BudgetStrategy::Window { size: 50 }, 0);
        budget.compression_trigger_percent = 80; // trigger = 800 tokens

        let big_analysis = "analysis ".repeat(400); // ~3600 chars, > MIN_CHARS
        let messages = vec![
            Message::user("u1"),
            Message::assistant(big_analysis.clone(), None),
            Message::user("u2"),
            Message::user("u3"),
        ];

        // total_tokens (900) > trigger (800): older analysis should be compacted.
        let result = maybe_compact_old_assistant_analysis(messages, &budget, 900);

        assert!(
            result[1].content.contains("[compacted_assistant_analysis]"),
            "old assistant analysis should be compacted once context exceeds the trigger"
        );
        assert!(
            result[1].content.len() < big_analysis.len(),
            "compacted analysis should be smaller than the original"
        );
    }

    #[test]
    fn estimate_prompt_cache_savings_matches_applied_savings_with_early_stop() {
        // Two old compactable tool outputs, but compacting the larger one alone
        // drops the context back under the trigger. The estimate must reflect the
        // same early stop as the apply pass (i.e. only the larger candidate),
        // otherwise microcompact-first would skip a required summarization.
        let small_tool_output = "small-output ".repeat(120);
        let large_tool_output = "large-output ".repeat(240);

        let counter = DeterministicCounter::new(6)
            .with_message_token("System", 20)
            .with_message_token("Turn one", 15)
            .with_message_token("Read smaller file", 10)
            .with_message_token(small_tool_output.clone(), 120)
            .with_message_token("Read larger file", 10)
            .with_message_token(large_tool_output.clone(), 280)
            .with_message_token("Early analysis", 10)
            .with_message_token("Turn two", 15)
            .with_message_token("Read recent files 1", 10)
            .with_message_token("recent-output-1", 8)
            .with_message_token("Second turn analysis", 10)
            .with_message_token("Turn three", 15)
            .with_message_token("Read recent files 2", 10)
            .with_message_token("recent-output-2", 8)
            .with_message_token("Current conclusion", 10);

        let mut budget =
            TokenBudget::with_safety_margin(650, 100, BudgetStrategy::Window { size: 60 }, 0);
        budget.compression_trigger_percent = 80;

        let messages = vec![
            Message::system("System"),
            Message::user("Turn one"),
            Message::assistant(
                "Read smaller file",
                Some(vec![create_named_tool_call("call_small", "Read")]),
            ),
            Message::tool_result("call_small", small_tool_output.clone()),
            Message::assistant(
                "Read larger file",
                Some(vec![create_named_tool_call("call_large", "Read")]),
            ),
            Message::tool_result("call_large", large_tool_output.clone()),
            Message::assistant("Early analysis", None),
            Message::user("Turn two"),
            Message::assistant(
                "Read recent files 1",
                Some(vec![create_named_tool_call("call_recent_one", "Read")]),
            ),
            Message::tool_result("call_recent_one", "recent-output-1"),
            Message::assistant("Second turn analysis", None),
            Message::user("Turn three"),
            Message::assistant(
                "Read recent files 2",
                Some(vec![create_named_tool_call("call_recent_two", "Read")]),
            ),
            Message::tool_result("call_recent_two", "recent-output-2"),
            Message::assistant("Current conclusion", None),
        ];

        let session = make_session_with_messages(messages);

        let estimated = estimate_prompt_cache_savings(&session, &budget, &counter, 0);
        let prepared = prepare_hybrid_context(&session, &budget, &counter).unwrap();

        assert_eq!(
            prepared.prompt_cached_tool_outputs, 1,
            "only the largest candidate should be compacted to satisfy the trigger"
        );
        assert!(estimated > 0, "estimate should report the savings it found");
        assert_eq!(
            estimated, prepared.prompt_cached_tool_tokens_saved,
            "savings estimate must equal the savings actually applied (same early-stop loop)"
        );
    }

    #[test]
    fn estimate_prompt_cache_savings_is_zero_below_trigger() {
        let old_tool_output = "old-read-output ".repeat(120);

        let counter = DeterministicCounter::new(6)
            .with_message_token("System", 20)
            .with_message_token("User turn 1", 15)
            .with_message_token("Reading old files", 10)
            .with_message_token(old_tool_output.clone(), 220)
            .with_message_token("Old analysis", 10)
            .with_message_token("User turn 2", 15)
            .with_message_token("Current conclusion", 10);

        // Large context window so the small conversation stays well below trigger.
        let mut budget =
            TokenBudget::with_safety_margin(100_000, 100, BudgetStrategy::Window { size: 60 }, 0);
        budget.compression_trigger_percent = 80;

        let messages = vec![
            Message::system("System"),
            Message::user("User turn 1"),
            Message::assistant(
                "Reading old files",
                Some(vec![create_named_tool_call("call_old", "Read")]),
            ),
            Message::tool_result("call_old", old_tool_output.clone()),
            Message::assistant("Old analysis", None),
            Message::user("User turn 2"),
            Message::assistant("Current conclusion", None),
        ];
        let session = make_session_with_messages(messages);

        assert_eq!(
            estimate_prompt_cache_savings(&session, &budget, &counter, 0),
            0,
            "no savings should be reported when context is below the trigger"
        );
    }

    #[test]
    fn cached_summary_omits_redundant_tool_call_id() {
        let content = "line\n".repeat(100);
        let summary = build_cached_tool_output_summary("Read", &content, 280, 180);
        assert!(
            !summary.contains("tool_call_id"),
            "tool_call_id is carried in the structured field and should not be duplicated in text"
        );
        assert!(summary.contains("tool: Read"));
    }

    #[test]
    fn assistant_analysis_not_compacted_when_fewer_user_turns_than_configured() {
        // With fewer user turns than prompt_cache_recent_user_turns, the protected
        // window covers the whole conversation, so nothing should be compacted —
        // even above the trigger. (Matches the tool-cache path's behaviour.)
        let mut budget =
            TokenBudget::with_safety_margin(1000, 100, BudgetStrategy::Window { size: 50 }, 0);
        budget.compression_trigger_percent = 80; // trigger = 800
                                                 // default prompt_cache_recent_user_turns is 2; provide only one user turn.

        let big_analysis = "analysis ".repeat(400);
        let messages = vec![
            Message::user("only-user-turn"),
            Message::assistant(big_analysis.clone(), None),
        ];

        // Well above trigger, but only one user turn exists.
        let result = maybe_compact_old_assistant_analysis(messages, &budget, 950);

        assert_eq!(
            result[1].content, big_analysis,
            "analysis must be preserved when there are fewer user turns than the protected window"
        );
    }

    #[test]
    fn prepare_hybrid_context_gates_assistant_analysis_on_post_cache_total() {
        // Integration test: verifies prepare_hybrid_context threads the real
        // post-tool-cache total into the assistant-analysis pass, compacting an
        // old verbose analysis only when the whole context is over the trigger.
        let big_analysis = "analysis-detail ".repeat(300); // > MIN_CHARS (2000)

        // Counter weights chosen so the active window sits above the 800-token
        // trigger but below the 1000-token hard limit (no truncation).
        let counter = DeterministicCounter::new(6)
            .with_message_token("System", 20)
            .with_message_token("u1", 6)
            .with_message_token(big_analysis.clone(), 770)
            .with_message_token("u2", 6)
            .with_message_token("u3", 6);

        let mut budget =
            TokenBudget::with_safety_margin(1000, 100, BudgetStrategy::Window { size: 60 }, 0);
        budget.compression_trigger_percent = 80; // trigger = 800

        let messages = vec![
            Message::system("System"),
            Message::user("u1"),
            Message::assistant(big_analysis.clone(), None),
            Message::user("u2"),
            Message::user("u3"),
        ];
        let session = make_session_with_messages(messages);
        let prepared = prepare_hybrid_context(&session, &budget, &counter).unwrap();

        assert!(
            !prepared.truncation_occurred,
            "test should exercise analysis compaction, not hard-limit truncation"
        );
        assert!(
            prepared
                .messages
                .iter()
                .any(|m| m.content.contains("[compacted_assistant_analysis]")),
            "old assistant analysis should be compacted when post-cache total exceeds the trigger"
        );
    }

    #[test]
    fn prepare_hybrid_context_preserves_assistant_analysis_below_trigger() {
        // Same shape as above, but total stays under the trigger: the verbose
        // analysis must be passed through verbatim.
        let big_analysis = "analysis-detail ".repeat(300); // > MIN_CHARS (2000)

        let counter = DeterministicCounter::new(6)
            .with_message_token("System", 20)
            .with_message_token("u1", 6)
            .with_message_token(big_analysis.clone(), 100)
            .with_message_token("u2", 6)
            .with_message_token("u3", 6);

        let mut budget =
            TokenBudget::with_safety_margin(1000, 100, BudgetStrategy::Window { size: 60 }, 0);
        budget.compression_trigger_percent = 80; // trigger = 800; total here ~138

        let messages = vec![
            Message::system("System"),
            Message::user("u1"),
            Message::assistant(big_analysis.clone(), None),
            Message::user("u2"),
            Message::user("u3"),
        ];
        let session = make_session_with_messages(messages);
        let prepared = prepare_hybrid_context(&session, &budget, &counter).unwrap();

        assert!(
            prepared.messages.iter().any(|m| m.content == big_analysis),
            "assistant analysis should be untouched when context is below the trigger"
        );
        assert!(
            prepared
                .messages
                .iter()
                .all(|m| !m.content.contains("[compacted_assistant_analysis]")),
            "no analysis should be compacted below the trigger"
        );
    }

    #[test]
    fn cached_summary_excerpt_respects_max_cap() {
        // Output far larger than the cap: proportional sizing (head 2% / tail 1%)
        // would request 60k/30k chars, but both must be clamped to the 20k cap so
        // the summary can never approach the original size.
        let content = "x".repeat(3_000_000);
        let summary = build_cached_tool_output_summary("Bash", &content, 280, 180);
        let summary_len = summary.chars().count();

        // Uncapped this would be ~90k chars of excerpt; capped it is ~40k + overhead.
        assert!(
            summary_len < 2 * PROMPT_CACHE_MAX_EXCERPT_CHARS + 1000,
            "excerpt must be clamped to PROMPT_CACHE_MAX_EXCERPT_CHARS (got {summary_len} chars)"
        );
        assert!(
            summary_len < content.chars().count(),
            "summary must remain smaller than the original"
        );
    }

    #[test]
    fn cached_summary_excerpt_scales_with_large_output() {
        // ~60k chars: proportional sizing should preserve far more than the
        // fixed 280/180 floor (head ~2%, tail ~1%).
        let content = "x".repeat(60_000);
        let summary = build_cached_tool_output_summary("Bash", &content, 280, 180);
        // head ~= 60000/50 = 1200, tail ~= 60000/100 = 600 → summary clearly
        // larger than the fixed-floor (~460) version, but still far below original.
        assert!(
            summary.chars().count() > 1500,
            "large output should retain a proportional excerpt, not a fixed sliver"
        );
        assert!(
            summary.chars().count() < content.chars().count(),
            "summary must remain smaller than the original output"
        );
    }
}
