use super::tools::{anthropic_reference_names, eligible_tools_by_name};
use super::turns::PreparedAnthropicTurn;
use bamboo_domain::{
    CapabilityLoadingMode, ProviderFamily, ProviderProtocol, ProviderTranscriptGroup,
    ProviderTranscriptItemKind, ProviderTranscriptOrigin, Role, ToolSchema,
};
use serde_json::Value;
use std::collections::{BTreeSet, HashMap};

/// Replace only the normalized source contribution owned by each anchor. Cache
/// markers are calculated first; an exact provider-owned block deliberately
/// replaces (and therefore cannot inherit) a generated marker.
pub(super) fn apply_anthropic_native_groups(
    messages: &mut [PreparedAnthropicTurn],
    groups: &[ProviderTranscriptGroup],
    thinking_enabled: bool,
    eligible_tools: &[ToolSchema],
    capability_loading_mode: CapabilityLoadingMode,
) {
    struct Replacement {
        message_index: usize,
        span_index: usize,
        start: usize,
        end: usize,
        items: Vec<Value>,
    }

    if capability_loading_mode != CapabilityLoadingMode::Progressive {
        return;
    }

    let eligible_execution_names: BTreeSet<_> = eligible_tools_by_name(eligible_tools)
        .map(|(name, _)| name)
        .collect();
    let mut groups_by_anchor: HashMap<&str, Vec<&ProviderTranscriptGroup>> = HashMap::new();
    for group in groups.iter().filter(|group| {
        group.family() == ProviderFamily::Anthropic
            && group.protocol() == ProviderProtocol::AnthropicMessages2023_06_01
    }) {
        groups_by_anchor
            .entry(group.anchor_message_id())
            .or_default()
            .push(group);
    }

    let mut replacements = Vec::new();
    for (anchor, mut anchor_groups) in groups_by_anchor {
        let Some((message_index, span_index)) =
            messages
                .iter()
                .enumerate()
                .find_map(|(message_index, turn)| {
                    turn.sources
                        .iter()
                        .position(|span| span.id == anchor)
                        .map(|span_index| (message_index, span_index))
                })
        else {
            continue;
        };
        let spans = &messages[message_index].sources;
        let span = &spans[span_index];
        let start = span.start_block;
        let end = span.end_block;

        anchor_groups.sort_by_key(|group| group.sequence());
        let items = anchor_groups
            .into_iter()
            .flat_map(|group| group.items().iter().cloned())
            .collect::<Vec<_>>();
        if ProviderTranscriptGroup::validate_items(&items).is_err() {
            continue;
        }
        let custom_host_result = items.iter().all(|item| {
            item.origin() == ProviderTranscriptOrigin::HostToolSearch
                && item.kind() == ProviderTranscriptItemKind::AnthropicToolResult
        });
        if custom_host_result {
            if span.role != Role::Tool {
                continue;
            }
        } else if span.role != Role::Assistant {
            continue;
        }
        if items
            .iter()
            .flat_map(anthropic_reference_names)
            .any(|reference| !eligible_execution_names.contains(reference))
        {
            // Anthropic resolves the literal reference against this request's
            // top-level catalog. Keep the normalized anchor instead of sending
            // a native group that the provider would reject with a 400.
            continue;
        }
        let thinking_positions = items
            .iter()
            .enumerate()
            .filter_map(|(index, item)| {
                matches!(
                    item.payload().get("type").and_then(Value::as_str),
                    Some("thinking" | "redacted_thinking")
                )
                .then_some(index)
            })
            .collect::<Vec<_>>();
        let native_starts_with_thinking = thinking_positions.first() == Some(&0);
        let normalized_starts_with_thinking = messages
            .get(message_index)
            .and_then(|message| message.content.get(start))
            .is_some_and(|block| {
                matches!(
                    block.get("type").and_then(Value::as_str),
                    Some("thinking" | "redacted_thinking")
                )
            });
        let invalid_thinking_replay = thinking_positions.len() > 1
            || thinking_positions
                .first()
                .is_some_and(|index| *index != 0 || span_index > 0 || !thinking_enabled)
            || (normalized_starts_with_thinking && !native_starts_with_thinking);
        if invalid_thinking_replay {
            // Consecutive assistant sources are coalesced to satisfy Anthropic's
            // alternation rule, and thinking is legal only as the one leading
            // block of a thinking-enabled assistant turn. Keep the normalized
            // fallback for this entire anchor rather than replaying a partial
            // or request-incompatible native group.
            continue;
        }

        replacements.push(Replacement {
            message_index,
            span_index,
            start,
            end,
            items: items
                .into_iter()
                .map(|item| item.payload().clone())
                .collect(),
        });
    }

    // Source spans were calculated before replacement. Apply later spans first
    // so inserting a multi-block native group cannot shift an earlier index that
    // another replacement still needs.
    replacements.sort_by(|left, right| {
        right
            .message_index
            .cmp(&left.message_index)
            .then_with(|| right.span_index.cmp(&left.span_index))
    });
    for replacement in replacements {
        let content = &mut messages[replacement.message_index].content;
        if replacement.start <= replacement.end && replacement.end <= content.len() {
            content.splice(replacement.start..replacement.end, replacement.items);
        }
    }
}
