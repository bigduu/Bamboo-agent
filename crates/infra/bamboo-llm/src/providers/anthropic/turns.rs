use super::tool_input::ToolInputWarnings;
use bamboo_domain::{Message, MessagePart, PromptBlock, Role};
use serde_json::{json, Value};

/// Render Bamboo's canonical structured system blocks as one text block per non-empty
/// [`PromptBlock`]. Returns `None` when there are no non-empty blocks, so callers
/// fall back to the legacy joined-text path.
fn system_blocks_to_anthropic_blocks(system_blocks: &[PromptBlock]) -> Option<Vec<Value>> {
    let blocks: Vec<Value> = system_blocks
        .iter()
        .filter(|b| !b.text.trim().is_empty())
        .map(|b| json!({ "type": "text", "text": b.text }))
        .collect();
    (!blocks.is_empty()).then_some(blocks)
}

#[derive(serde::Serialize)]
pub(super) struct PreparedAnthropicTurn {
    #[serde(skip)]
    pub(super) sources: Vec<SourceSpan>,
    pub(super) role: &'static str,
    pub(super) content: Vec<Value>,
}

#[derive(Clone)]
pub(super) struct SourceSpan {
    pub(super) id: String,
    pub(super) role: Role,
    pub(super) start_block: usize,
    pub(super) end_block: usize,
}

/// Prepare Anthropic turns and their source spans for cache placement and
/// provider transcript replay. Structured system blocks take precedence over
/// joined system-message text.
pub(super) fn prepare_anthropic_turns(
    messages: &[Message],
    system_blocks: &[PromptBlock],
    thinking_enabled: bool,
    thinking_replay_always: bool,
    external_memory_message_id: Option<&str>,
) -> (Option<Vec<Value>>, Vec<PreparedAnthropicTurn>) {
    let mut system_parts: Vec<&str> = Vec::new();
    let mut out: Vec<PreparedAnthropicTurn> = Vec::new();
    let mut ordered_messages = messages.iter().collect::<Vec<_>>();
    if let Some(id) = external_memory_message_id {
        let source = messages.iter().position(|message| message.id == id);
        let last_user_block = messages.iter().rposition(|message| {
            matches!(message.role, Role::User | Role::Tool) && message.id != id
        });
        // Tool results are user blocks on this wire. Put memory after them
        // and any other user blocks, preserving a trailing assistant prefill.
        if let Some((source, last_user_block)) = source
            .zip(last_user_block)
            .filter(|(source, last)| source < last)
        {
            ordered_messages[source..=last_user_block].rotate_left(1);
        }
    }

    // Keep every image in the latest tool-result batch. Parallel ViewImage
    // calls must all reach their first subsequent request. Older batches retain
    // the existing explicit omission marker to bound accumulated screenshots.
    // User-attached images are untouched.
    let last_image_tool_idx = ordered_messages
        .iter()
        .enumerate()
        .filter(|(_, m)| matches!(m.role, Role::Tool) && message_has_image(m))
        .map(|(i, _)| i)
        .next_back();
    let latest_image_batch_start = last_image_tool_idx.map(|last| {
        ordered_messages[..last]
            .iter()
            .rposition(|m| !matches!(m.role, Role::Tool | Role::System))
            .map_or(0, |idx| idx + 1)
    });

    let mut warnings = ToolInputWarnings::default();
    for (idx, m) in ordered_messages.into_iter().enumerate() {
        match m.role {
            Role::System => system_parts.push(m.content.as_str()),
            Role::User | Role::Assistant | Role::Tool => {
                let keep_image = latest_image_batch_start.is_some_and(|start| idx >= start);
                let Some(turn) = prepare_anthropic_turn(
                    m,
                    keep_image,
                    thinking_enabled,
                    thinking_replay_always,
                    &mut warnings,
                ) else {
                    continue;
                };
                let (target, start_block) = match out.last_mut() {
                    Some(last) if last.role == turn.role => {
                        // Thinking is valid only at the start of an assistant turn.
                        let start = last.content.len();
                        last.content
                            .extend(turn.content.into_iter().filter(|block| {
                                block.get("type").and_then(Value::as_str) != Some("thinking")
                            }));
                        (last, start)
                    }
                    _ => (out.push_mut(turn), 0),
                };
                target.sources.push(SourceSpan {
                    id: m.id.clone(),
                    role: m.role.clone(),
                    start_block,
                    end_block: target.content.len(),
                });
            }
        }
    }

    warnings.report();

    let system = system_blocks_to_anthropic_blocks(system_blocks).or_else(|| {
        (!system_parts.is_empty())
            .then(|| vec![json!({ "type": "text", "text": system_parts.join("\n\n") })])
    });

    (system, out)
}

/// Whether a message carries at least one image in its content parts.
fn message_has_image(message: &Message) -> bool {
    message.content_parts.as_ref().is_some_and(|parts| {
        parts
            .iter()
            .any(|p| matches!(p, MessagePart::ImageUrl { .. }))
    })
}

/// `keep_image`: when false, a tool result's images are dropped (replaced by a
/// short note) so only the most recent screenshot is sent — see
/// `prepare_anthropic_turns`.
///
/// Returns `None` for a stray `System` message (which should have been routed
/// into the top-level `system` field by the caller). Skipping it — rather than
/// panicking — keeps a malformed/legacy conversation from crashing the process
/// during an LLM call (issue #22). Callers consume this with `filter_map` /
/// `let-else` so a skipped message is omitted entirely, never turned into a
/// `null`/empty entry in the `messages` array.
///
/// `thinking_enabled`/`thinking_replay_always` gate whether `message.reasoning`
/// is replayed as a `thinking` content block — see
/// [`build_anthropic_request_with_cache_blocks`] (#520).
fn prepare_anthropic_turn(
    message: &Message,
    keep_image: bool,
    thinking_enabled: bool,
    thinking_replay_always: bool,
    warnings: &mut ToolInputWarnings,
) -> Option<PreparedAnthropicTurn> {
    match message.role {
        // A System message belongs in the top-level `system` field, not the
        // `messages` array; the caller (`prepare_anthropic_turns`) routes it
        // there. But a malformed/legacy session loaded from storage, or a future
        // bug in system extraction, could surface one here — so log and skip it
        // instead of bringing down the whole process mid-call (issue #22).
        Role::System => {
            tracing::warn!(target: super::LOG_TARGET,
                "Anthropic conversion received a System message in the conversation array; \
                 skipping it (system messages belong in the top-level `system` field)"
            );
            None
        }
        Role::User => Some(PreparedAnthropicTurn {
            sources: Vec::new(),
            role: "user",
            content: user_content_to_anthropic_blocks(message),
        }),
        Role::Assistant => {
            let mut blocks: Vec<Value> = Vec::new();

            // Replay `message.reasoning` as a `thinking` content block ONLY
            // when the current request has thinking enabled AND either:
            // - the turn carries the provider-minted `signature` captured at
            //   stream time (`reasoning_signature`), which real Anthropic
            //   verifies covers this exact text — the case that keeps
            //   pure-Claude extended-thinking tool loops working (#520); or
            // - the upstream is explicitly known to require the block
            //   unconditionally and not validate signatures
            //   (`thinking_replay_always`, e.g. a GLM-style anthropic-compat
            //   upstream).
            //
            // An UNSIGNED block is otherwise never replayed: it is either
            // foreign (minted by a different provider after a mid-session
            // model switch, #520) or a copy of Claude's own prior turn whose
            // signature was not captured. Real Anthropic 400s on both, and
            // also 400s if a thinking block is sent while thinking is disabled
            // for the current request. Anthropic does not require prior-turn
            // thinking to continue a plain conversation, so the safe default
            // is to omit unsigned material. The selected effort is unchanged;
            // upstream history validation failures are returned to the caller.
            if thinking_enabled {
                if let Some(reasoning) = &message.reasoning {
                    if !reasoning.is_empty() {
                        if let Some(signature) = message
                            .reasoning_signature
                            .as_deref()
                            .filter(|s| !s.is_empty())
                        {
                            blocks.push(json!({
                                "type": "thinking",
                                "thinking": reasoning,
                                "signature": signature,
                            }));
                        } else if thinking_replay_always {
                            blocks.push(json!({
                                "type": "thinking",
                                "thinking": reasoning,
                            }));
                        }
                    }
                }
            }

            if !message.content.is_empty() {
                blocks.push(json!({
                    "type": "text",
                    "text": message.content,
                }));
            }

            if let Some(tool_calls) = &message.tool_calls {
                for tc in tool_calls {
                    blocks.push(tool_call_to_tool_use_block(&message.id, tc, warnings));
                }
            }

            Some(PreparedAnthropicTurn {
                sources: Vec::new(),
                role: "assistant",
                content: blocks,
            })
        }
        Role::Tool => {
            let Some(tool_use_id) = message.tool_call_id.as_deref() else {
                tracing::warn!(target: super::LOG_TARGET,
                    "Anthropic conversion received tool message without tool_call_id; emitting plain text block"
                );
                return Some(PreparedAnthropicTurn {
                    sources: Vec::new(),
                    role: "user",
                    content: vec![json!({"type": "text", "text": message.content})],
                });
            };

            // Tool results that carry images (e.g. an MCP `screenshot`) embed the
            // picture as blocks; Anthropic's tool_result `content` accepts an
            // array of text + image blocks. Only the most recent screenshot is
            // kept (keep_image); older ones are dropped to control context size.
            let image_blocks: Vec<Value> = if keep_image {
                message
                    .content_parts
                    .as_ref()
                    .map(|parts| {
                        parts
                            .iter()
                            .filter(|p| matches!(p, MessagePart::ImageUrl { .. }))
                            .filter_map(content_part_to_anthropic_block)
                            .collect()
                    })
                    .unwrap_or_default()
            } else {
                Vec::new()
            };

            let tool_result_content = if !image_blocks.is_empty() {
                let mut blocks = Vec::with_capacity(image_blocks.len() + 1);
                if !message.content.is_empty() {
                    blocks.push(json!({ "type": "text", "text": message.content }));
                }
                blocks.extend(image_blocks);
                json!(blocks)
            } else if !keep_image && message_has_image(message) {
                // This tool result had a screenshot we dropped — note it.
                json!(format!(
                    "{}\n[earlier screenshot omitted to save context; take a new one if needed]",
                    message.content
                ))
            } else {
                json!(message.content)
            };

            Some(PreparedAnthropicTurn {
                sources: Vec::new(),
                role: "user",
                content: vec![json!({
                    "type": "tool_result",
                    "tool_use_id": tool_use_id,
                    "content": tool_result_content,
                })],
            })
        }
    }
}

#[cfg(test)]
pub(super) fn message_to_anthropic_json(
    message: &Message,
    keep_image: bool,
    thinking_enabled: bool,
    thinking_replay_always: bool,
) -> Option<Value> {
    let mut warnings = ToolInputWarnings::default();
    let turn = prepare_anthropic_turn(
        message,
        keep_image,
        thinking_enabled,
        thinking_replay_always,
        &mut warnings,
    );
    warnings.report();
    turn.map(|turn| json!(turn))
}

#[cfg(test)]
pub(super) fn messages_to_anthropic_json(
    messages: &[Message],
    system_blocks: &[PromptBlock],
    thinking_enabled: bool,
    thinking_replay_always: bool,
    external_memory_message_id: Option<&str>,
) -> (Option<Value>, Vec<Value>, Vec<Vec<SourceSpan>>) {
    let (system, turns) = prepare_anthropic_turns(
        messages,
        system_blocks,
        thinking_enabled,
        thinking_replay_always,
        external_memory_message_id,
    );
    let spans = turns.iter().map(|t| t.sources.clone()).collect();
    (
        system.map(Value::Array),
        turns.into_iter().map(|turn| json!(turn)).collect(),
        spans,
    )
}

fn user_content_to_anthropic_blocks(message: &Message) -> Vec<Value> {
    if let Some(parts) = message.content_parts.as_ref() {
        let mut blocks = Vec::new();
        for part in parts {
            if let Some(block) = content_part_to_anthropic_block(part) {
                blocks.push(block);
            }
        }
        if blocks.is_empty() {
            blocks.push(json!({
                "type": "text",
                "text": message.content,
            }));
        }
        return blocks;
    }

    vec![json!({
        "type": "text",
        "text": message.content,
    })]
}

fn content_part_to_anthropic_block(part: &MessagePart) -> Option<Value> {
    match part {
        MessagePart::Text { text } => Some(json!({
            "type": "text",
            "text": text,
        })),
        MessagePart::ImageUrl { image_url } => image_url_to_anthropic_block(&image_url.url),
    }
}

fn image_url_to_anthropic_block(url: &str) -> Option<Value> {
    let trimmed = url.trim();
    if trimmed.is_empty() {
        return None;
    }

    if let Some((media_type, data)) = parse_data_url_base64(trimmed) {
        return Some(json!({
            "type": "image",
            "source": {
                "type": "base64",
                "media_type": media_type,
                "data": data,
            }
        }));
    }

    Some(json!({
        "type": "image",
        "source": {
            "type": "url",
            "url": trimmed,
        }
    }))
}

fn parse_data_url_base64(url: &str) -> Option<(String, String)> {
    let rest = url.strip_prefix("data:")?;
    let (meta, data) = rest.split_once(',')?;
    let data = data.trim();
    if data.is_empty() {
        return None;
    }

    let mut media_type = "application/octet-stream";
    let mut is_base64 = false;

    for (idx, seg) in meta.split(';').enumerate() {
        let segment = seg.trim();
        if idx == 0 && !segment.is_empty() && !segment.eq_ignore_ascii_case("base64") {
            media_type = segment;
        }
        if segment.eq_ignore_ascii_case("base64") {
            is_base64 = true;
        }
    }

    if !is_base64 {
        return None;
    }

    Some((media_type.to_string(), data.to_string()))
}

fn tool_call_to_tool_use_block(
    message_id: &str,
    tool_call: &bamboo_domain::ToolCall,
    warnings: &mut ToolInputWarnings,
) -> Value {
    json!({
        "type": "tool_use",
        "id": tool_call.id,
        "name": tool_call.function.name,
        "input": warnings.input(message_id, &tool_call.id, &tool_call.function.name, &tool_call.function.arguments),
    })
}
