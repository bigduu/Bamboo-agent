use super::request::{MessagesPrompt, PreparedAnthropicContent};
use super::turns::PreparedAnthropicTurn;
use crate::cache::{
    AnthropicHistoryCache, CacheTtl, PromptCachePlan, MAX_ANTHROPIC_CACHE_BREAKPOINTS,
};
use bamboo_domain::{CapabilityLoadingMode, ProviderProtocol, ProviderTranscriptGroup, Role};
use serde_json::{json, Value};
use std::collections::HashSet;

pub(super) fn place_breakpoints(
    content: &mut PreparedAnthropicContent,
    prompt: &MessagesPrompt<'_>,
    plan: &PromptCachePlan,
) {
    let PreparedAnthropicContent {
        system,
        messages: anthropic_messages,
        tools: tools_json,
        ..
    } = content;
    let ttl = plan.ttl;
    let pin_history_prefix = prompt.compatible_gateway && plan.anthropic_history.is_some();
    let mut budget = MAX_ANTHROPIC_CACHE_BREAKPOINTS;
    if plan.cache_system {
        if let Some(last_block) = system
            .as_mut()
            .and_then(|blocks| blocks.last_mut())
            .and_then(|block| block.as_object_mut())
        {
            last_block.insert("cache_control".to_string(), cache_control_value(ttl));
            budget -= 1;
        }
    }

    // A system breakpoint includes the tools in its prefix. On compatible
    // routes, use that slot for the history checkpoint so both rolling
    // boundaries can still fit, even after appends beyond the lookback window.
    let system_cached = budget < MAX_ANTHROPIC_CACHE_BREAKPOINTS;
    if plan.cache_tools && !(pin_history_prefix && system_cached) {
        if let Some(last_tool) = tools_json.iter_mut().rev().find_map(|tool| {
            let object = tool.as_object_mut()?;
            (!object
                .get("defer_loading")
                .and_then(Value::as_bool)
                .unwrap_or(false))
            .then_some(object)
        }) {
            last_tool.insert("cache_control".to_string(), cache_control_value(ttl));
            budget -= 1;
        }
    }

    if budget > 0 && (!plan.breakpoint_message_ids.is_empty() || plan.anthropic_history.is_some()) {
        let mut breakpoint_targets: Vec<(usize, usize)> = anthropic_messages
            .iter()
            .enumerate()
            .filter_map(|(message_idx, turn)| {
                // When several marked sources coalesce into one output message,
                // the last marked source closes the largest stable prefix.
                turn.sources
                    .iter()
                    .rev()
                    .find(|span| plan.is_breakpoint(&span.id) && span.end_block > span.start_block)
                    .map(|span| (message_idx, span.end_block - 1))
            })
            .collect();
        if pin_history_prefix {
            // Reserve the same slots from the first request. Filling a spare
            // slot with a guide marker and removing it on a later append would
            // also change the cached history prefix on these gateways.
            let fixed_budget = budget.saturating_sub(3);
            let excess = breakpoint_targets.len().saturating_sub(fixed_budget);
            breakpoint_targets.drain(..excess);
        }
        if let Some(history) = &plan.anthropic_history {
            // The prior history write remains an explicit target, including
            // when it falls outside the provider's 20-block lookback.
            let history_targets = history_cache_targets(
                anthropic_messages,
                history,
                prompt.native_groups,
                prompt.mode,
                pin_history_prefix,
            );
            breakpoint_targets.retain(|target| !history_targets.contains(target));
            breakpoint_targets.extend(history_targets);
        }
        for (message_idx, block_idx) in breakpoint_targets.into_iter().rev().take(budget) {
            add_cache_control_to_block(
                &mut anthropic_messages[message_idx].content,
                block_idx,
                ttl,
            );
        }
    }
}

/// Map history boundaries to cacheable blocks before any native replacements.
/// A boundary on omitted, thinking-only, or provider-owned content falls back
/// to the nearest preceding block. History targets can share a coalesced
/// message with each other or with the stable tool guide.
fn history_cache_targets(
    messages: &[PreparedAnthropicTurn],
    history: &AnthropicHistoryCache,
    native_groups: &[ProviderTranscriptGroup],
    capability_loading_mode: CapabilityLoadingMode,
    pin_history_prefix: bool,
) -> Vec<(usize, usize)> {
    let native_anchors: HashSet<_> = native_groups
        .iter()
        .filter(|group| {
            capability_loading_mode == CapabilityLoadingMode::Progressive
                && group.protocol() == ProviderProtocol::AnthropicMessages2023_06_01
        })
        .map(ProviderTranscriptGroup::anchor_message_id)
        .collect();
    let mut targets = Vec::with_capacity(3);
    let mut last_cacheable = None;
    let mut stable_prefix = true;
    let mut checkpoint = None;
    let mut prefix_size = 0usize;
    let mut next_checkpoint_size = 0;
    for (message_idx, turn) in messages.iter().enumerate() {
        let blocks = &turn.content;
        for span in &turn.sources {
            let id = span.id.as_str();
            // The retained screenshots in the newest tool batch can be
            // omitted as soon as a later tool batch produces images.
            let retained_tool_image = span.role == Role::Tool
                && blocks
                    .get(span.start_block)
                    .is_some_and(|block| block["content"].is_array());
            stable_prefix &=
                history.external_memory_message_id.as_deref() != Some(id) && !retained_tool_image;
            if stable_prefix && !native_anchors.contains(id) {
                for (offset, block) in blocks[span.start_block..span.end_block].iter().enumerate() {
                    if !matches!(
                        block["type"].as_str(),
                        Some("text" | "image" | "document" | "tool_use" | "tool_result")
                    ) {
                        continue;
                    }
                    let target = (message_idx, span.start_block + offset);
                    last_cacheable = Some(target);
                    if pin_history_prefix {
                        prefix_size += history_block_size_hint(block);
                        if prefix_size >= next_checkpoint_size {
                            checkpoint = Some(target);
                            // Grow by at least 32 KiB or one eighth of the
                            // current history. Replaying this scan gives the
                            // same checkpoint after retry or process restart.
                            next_checkpoint_size = prefix_size + (prefix_size / 8).max(32 * 1024);
                        }
                    }
                }
            }
            if id == history.newest_message_id || history.previous_message_id.as_deref() == Some(id)
            {
                if let Some(target) = last_cacheable.filter(|target| targets.last() != Some(target))
                {
                    targets.push(target);
                }
            }
            if id == history.newest_message_id {
                if let Some(checkpoint) = checkpoint {
                    // Rolling markers before this checkpoint would change its
                    // cache key when they move. Only advance markers after it.
                    targets.retain(|target| *target > checkpoint);
                    targets.push(checkpoint);
                }
                return targets;
            }
        }
    }
    targets
}

/// Approximate wire size without copying or re-encoding large tool results.
fn history_block_size_hint(block: &Value) -> usize {
    match block {
        Value::String(text) => text.len(),
        Value::Array(items) => items.iter().map(history_block_size_hint).sum(),
        Value::Object(fields) => fields
            .iter()
            .map(|(key, value)| key.len() + history_block_size_hint(value))
            .sum(),
        _ => 1,
    }
}

/// Build a `cache_control` value, honoring an optional extended TTL.
fn cache_control_value(ttl: CacheTtl) -> Value {
    match ttl.anthropic_ttl() {
        Some(ttl) => json!({"type": "ephemeral", "ttl": ttl}),
        None => json!({"type": "ephemeral"}),
    }
}

/// Add a breakpoint to a specific source-owned block. If a malformed/changed
/// rendering makes the recorded index invalid, fall back defensively to the
/// message's last block rather than dropping caching entirely.
pub(super) fn add_cache_control_to_block(blocks: &mut [Value], block_idx: usize, ttl: CacheTtl) {
    let target = if block_idx < blocks.len() {
        blocks.get_mut(block_idx)
    } else {
        blocks.last_mut()
    };
    if let Some(block) = target.and_then(Value::as_object_mut) {
        block.insert("cache_control".to_string(), cache_control_value(ttl));
    }
}
