use crate::cache::PromptCachePlan;
use bamboo_domain::{Message, MessagePart, MessagePhase, ProviderTranscriptGroup, Role};
use serde_json::{json, Value};
use std::collections::HashSet;

/// Convert internal [`Message`] values to a Responses API `input` array.
///
/// The Responses API uses a heterogeneous input array containing:
/// - `{"type": "message", "role": "...", "content": "..."}` for regular messages
/// - `{"type": "function_call", "call_id": "...", "name": "...", "arguments": "..."}` for tool invocations
/// - `{"type": "function_call_output", "call_id": "...", "output": "..."}` for tool results
///
/// This function properly serializes the full tool-call chain so the model
/// maintains structured context across rounds, instead of degrading tool
/// interactions into plain-text user messages.
///
/// For assistant messages that contain `tool_calls`, we:
/// 1. Emit a `message` item for any text content the assistant produced.
/// 2. Emit a `function_call` item for each tool call.
///
/// For tool-result messages (`Role::Tool`), we emit a `function_call_output` item.
pub fn messages_to_responses_input_json(messages: &[Message]) -> Vec<Value> {
    render_input(messages, None, &[]).0
}

fn explicit_breakpoint_message_ids(
    messages: &[Message],
    cache_plan: Option<&PromptCachePlan>,
) -> HashSet<String> {
    let Some(cache_plan) = cache_plan.filter(|plan| plan.is_enabled()) else {
        return HashSet::new();
    };

    let mut selected = HashSet::new();
    for requested_id in &cache_plan.breakpoint_message_ids {
        let Some(requested_index) = messages
            .iter()
            .position(|message| message.id == *requested_id)
        else {
            continue;
        };
        // Responses only permits markers on input_text/input_image/input_file.
        // When a provider-neutral plan ends on an assistant/function item,
        // select the nearest preceding cacheable input block rather than
        // emitting an invalid marker or expanding the prefix past the target.
        if let Some(message) = messages[..=requested_index]
            .iter()
            .rev()
            .find(|message| matches!(message.role, Role::System | Role::User | Role::Tool))
        {
            selected.insert(message.id.clone());
        }
    }
    selected
}

fn add_explicit_breakpoint(content: &mut Value) -> bool {
    let marker = json!({"mode": "explicit"});
    match content {
        Value::String(text) => {
            let text = std::mem::take(text);
            *content = json!([{
                "type": "input_text",
                "text": text,
                "prompt_cache_breakpoint": marker,
            }]);
            true
        }
        Value::Array(parts) => {
            let Some(part) = parts.iter_mut().rev().find(|part| {
                matches!(
                    part.get("type").and_then(Value::as_str),
                    Some("input_text" | "input_image" | "input_file")
                )
            }) else {
                return false;
            };
            part["prompt_cache_breakpoint"] = marker;
            true
        }
        _ => false,
    }
}

/// Returns the wire items and whether we generated any explicit cache markers.
pub(super) fn render_input(
    messages: &[Message],
    cache_plan: Option<&PromptCachePlan>,
    native_groups: &[ProviderTranscriptGroup],
) -> (Vec<Value>, bool) {
    // If any message contains image parts, emit a "typed" content array shape so
    // multimodal inputs have a chance to reach upstream Responses implementations.
    let has_images = messages.iter().any(message_has_images);
    let mut out = Vec::with_capacity(messages.len());
    let breakpoint_message_ids = explicit_breakpoint_message_ids(messages, cache_plan);
    let mut marked = false;
    for m in messages {
        let (mut item, field) = match m.role {
            Role::Assistant => {
                append_assistant(m, has_images, native_groups, &mut out);
                continue;
            }
            Role::Tool => tool_result(m),
            Role::System | Role::User => {
                let role = if m.role == Role::System {
                    "system"
                } else {
                    "user"
                };
                (
                    json!({
                        "type": "message",
                        "role": role,
                        "content": build_content_value(m, has_images, "input_text"),
                    }),
                    "content",
                )
            }
        };
        if breakpoint_message_ids.contains(&m.id) {
            marked |= add_explicit_breakpoint(&mut item[field]);
        }
        out.push(item);
    }
    (out, marked)
}

fn append_assistant(
    m: &Message,
    has_images: bool,
    native_groups: &[ProviderTranscriptGroup],
    out: &mut Vec<Value>,
) {
    let mut anchored_groups = native_groups
        .iter()
        .filter(|group| group.anchor_message_id() == m.id)
        .collect::<Vec<_>>();
    anchored_groups.sort_by_key(|group| group.sequence());
    if !anchored_groups.is_empty() {
        out.extend(
            anchored_groups
                .into_iter()
                .flat_map(|group| group.items())
                .map(|item| item.payload().clone()),
        );
        return;
    }
    // Emit assistant text content as a message item (even if empty, for completeness).
    let has_text = !m.content.trim().is_empty();
    if has_text || m.tool_calls.is_none() {
        let content = build_content_value(m, has_images, "output_text");
        let mut message_item = json!({
            "type": "message",
            "role": "assistant",
            "content": content,
        });
        if let Some(phase) = assistant_phase_for_responses_input(m) {
            message_item["phase"] = json!(phase);
        }
        out.push(message_item);
    }

    // Emit each tool call as a structured function_call item.
    if let Some(calls) = m.tool_calls.as_ref() {
        for c in calls {
            out.push(json!({
                "type": "function_call",
                "call_id": c.id,
                "name": c.function.name,
                "arguments": c.function.arguments,
            }));
        }
    }
}

fn tool_result(m: &Message) -> (Value, &'static str) {
    if let Some(call_id) = m.tool_call_id.as_deref().filter(|id| !id.is_empty()) {
        return (
            json!({
                "type": "function_call_output",
                "call_id": call_id,
                "output": tool_output_value(m),
            }),
            "output",
        );
    }
    // Without a call ID, retain images alongside the user-visible fallback.
    let prefixed = format!("[tool_result]\n{}", m.content);
    let content = if message_has_images(m) {
        let mut parts = vec![json!({"type": "input_text", "text": prefixed})];
        push_input_image_parts(m, &mut parts);
        Value::Array(parts)
    } else {
        Value::String(prefixed)
    };
    (
        json!({"type": "message", "role": "user", "content": content}),
        "content",
    )
}

fn assistant_phase_for_responses_input(message: &Message) -> Option<&'static str> {
    if let Some(phase) = message.phase.as_ref() {
        return Some(phase.as_str());
    }

    if message
        .tool_calls
        .as_ref()
        .is_some_and(|calls| !calls.is_empty())
    {
        return Some(MessagePhase::Commentary.as_str());
    }

    if !message.content.trim().is_empty() {
        return Some(MessagePhase::FinalAnswer.as_str());
    }

    None
}

/// Whether a message carries any image content part.
fn message_has_images(m: &Message) -> bool {
    m.content_parts.as_ref().is_some_and(|parts| {
        parts
            .iter()
            .any(|p| matches!(p, MessagePart::ImageUrl { .. }))
    })
}

/// Append this message's `input_image` content parts to `parts`.
fn push_input_image_parts(m: &Message, parts: &mut Vec<Value>) {
    if let Some(content_parts) = m.content_parts.as_ref() {
        for part in content_parts {
            if let MessagePart::ImageUrl { image_url } = part {
                parts.push(json!({"type": "input_image", "image_url": image_url.url}));
            }
        }
    }
}

/// Build the `output` value for a `function_call_output` item.
///
/// When the tool result carries image parts (e.g. an MCP screenshot), the
/// Responses API accepts an array of typed content parts (`input_text` /
/// `input_image`) in place of a plain string, so the image reaches the model
/// instead of being silently dropped. Text-only results stay a plain string.
/// (#237 finding 6)
///
/// Note: for tool results the text lives in `m.content` while images live in
/// `content_parts` (see `Message::tool_result_with_images`), so we build the
/// array by hand rather than via `build_content_value` (which would emit only
/// the image parts and drop the text).
fn tool_output_value(m: &Message) -> Value {
    if message_has_images(m) {
        let mut parts = Vec::new();
        if !m.content.trim().is_empty() {
            parts.push(json!({"type": "input_text", "text": m.content}));
        }
        // Any text parts that happen to live in content_parts, then images.
        if let Some(content_parts) = m.content_parts.as_ref() {
            for part in content_parts {
                if let MessagePart::Text { text } = part {
                    parts.push(json!({"type": "input_text", "text": text}));
                }
            }
        }
        push_input_image_parts(m, &mut parts);
        Value::Array(parts)
    } else {
        json!(m.content)
    }
}

/// Build the `content` value for a message item.
///
/// If `has_images` is true, uses typed content array.
/// `text_part_type` should be `input_text` for user/system and `output_text` for assistant.
/// Otherwise, uses a plain string value.
fn build_content_value(m: &Message, has_images: bool, text_part_type: &str) -> Value {
    if has_images {
        let mut parts = Vec::new();
        if let Some(content_parts) = m.content_parts.as_ref() {
            for part in content_parts {
                match part {
                    MessagePart::Text { text } => {
                        parts.push(json!({"type": text_part_type, "text": text}));
                    }
                    MessagePart::ImageUrl { image_url } => {
                        parts.push(json!({"type": "input_image", "image_url": image_url.url}));
                    }
                }
            }
        } else {
            let text = &m.content;
            parts.push(json!({"type": text_part_type, "text": text}));
        }
        Value::Array(parts)
    } else {
        let text = &m.content;
        json!(text)
    }
}
