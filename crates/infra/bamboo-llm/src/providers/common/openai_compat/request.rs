use crate::providers::common::tool_schema::sanitize_openai_function_parameters_schema;
use bamboo_domain::ReasoningEffort;
use bamboo_domain::ToolSchema;
use bamboo_domain::{Message, MessagePart, Role};
#[cfg(feature = "litellm-wire-types")]
use bamboo_litellm_llms_types::formats::chat_completions::ReasoningEffort as LiteLLMEffort;
#[cfg(feature = "litellm-wire-types")]
use bamboo_litellm_llms_types::formats::chat_completions::{ChatMessage, ChatMessageContent};
use serde::Serialize;
use serde_json::{json, Map, Value};

impl<P> crate::providers::Inference<'_, P> {
    pub(in crate::providers) fn chat_body(
        &self,
        choice: Option<Value>,
        #[cfg(feature = "litellm-wire-types")] typed: bool,
    ) -> Value {
        let build = build_openai_compat_body;
        #[cfg(feature = "litellm-wire-types")]
        let build = if typed {
            build_litellm_chat_body
        } else {
            build
        };
        build(
            self.model,
            self.messages,
            self.tools,
            choice,
            self.limit,
            self.effort,
            self.options.and_then(|o| o.parallel_tool_calls),
        )
    }
}

/// Convert internal [`Message`] values to an OpenAI-compatible JSON array.
///
/// This intentionally omits internal fields like `id` and `created_at`.
pub fn messages_to_openai_compat_json(messages: &[Message]) -> Vec<Value> {
    render_chat_messages(messages, |role, content, extra| {
        let mut fields = Map::from_iter([
            ("role".into(), json!(role)),
            ("content".into(), json!(content)),
        ]);
        fields.extend(extra);
        Value::Object(fields)
    })
}

#[cfg(feature = "litellm-wire-types")]
fn messages_to_litellm_chat_messages(messages: &[Message]) -> Vec<ChatMessage> {
    render_chat_messages(messages, |role, content, extra| ChatMessage {
        role: role.into(),
        content: Some(match content {
            ChatContent::Text(text) => ChatMessageContent::Text(text.into()),
            ChatContent::Parts(parts) => ChatMessageContent::Parts(parts),
        }),
        name: None,
        extra,
    })
}

#[derive(Serialize)]
#[serde(untagged)]
enum ChatContent<'a> {
    Text(&'a str),
    Parts(Vec<Value>),
}

/// A `role:tool` message can only carry string content on the Chat Completions
/// API — there is no place for an image (e.g. an MCP screenshot) the way the
/// Responses / Anthropic paths have. Rather than silently drop it (#412, sibling
/// of #237 finding 6), we relay any tool-result images as a synthetic `role:user`
/// message. The API also requires that all tool replies for a turn stay
/// CONSECUTIVE before any other role, so the images are buffered and flushed as a
/// single user message once the tool block ends (before the next non-tool
/// message, or at the end) — never interleaved between two tool messages.
fn render_chat_messages<T>(
    messages: &[Message],
    render: impl Fn(&str, ChatContent<'_>, Map<String, Value>) -> T,
) -> Vec<T> {
    let flush_relayed_images = |out: &mut Vec<T>, pending: &mut Vec<Value>| {
        if pending.is_empty() {
            return;
        }
        let mut content = vec![json!({
            "type": "text",
            "text": "Image output from the preceding tool result(s).",
        })];
        content.append(pending);
        out.push(render("user", ChatContent::Parts(content), Map::new()));
    };

    let mut out = Vec::with_capacity(messages.len());
    let mut pending_tool_images: Vec<Value> = Vec::new();

    for m in messages {
        // A non-tool message closes any open tool block: relay buffered images
        // first so they land AFTER the whole block, keeping tool replies contiguous.
        if !matches!(m.role, Role::Tool) {
            flush_relayed_images(&mut out, &mut pending_tool_images);
        }

        let role = match m.role {
            Role::System => "system",
            Role::User => "user",
            Role::Assistant => "assistant",
            Role::Tool => "tool",
        };

        // OpenAI-compatible APIs accept either a string content, or an array of
        // typed parts for multimodal messages. A `role:tool` message stays a
        // string (its images are relayed separately, below).
        let content = match (&m.role, m.content_parts.as_deref()) {
            (Role::Tool, _) | (_, None) => ChatContent::Text(&m.content),
            (_, Some(parts)) => ChatContent::Parts(parts.iter().map(|part| json!(part)).collect()),
        };

        // LiteLLM's ChatMessage retains these fields in its flattened map.
        let mut extra = Map::new();
        if let Some(tool_call_id) = &m.tool_call_id {
            extra.insert("tool_call_id".into(), json!(tool_call_id));
        }

        if let Some(tool_calls) = &m.tool_calls {
            extra.insert("tool_calls".into(), json!(tool_calls));
        }

        out.push(render(role, content, extra));

        // Buffer this tool message's images (if any) to relay after the block.
        if matches!(m.role, Role::Tool) {
            if let Some(parts) = m.content_parts.as_ref() {
                for part in parts {
                    if matches!(part, MessagePart::ImageUrl { .. }) {
                        // Reuse MessagePart's serde shape — identical to how user
                        // multimodal images are emitted on this path.
                        pending_tool_images.push(json!(part));
                    }
                }
            }
        }
    }

    // Relay any images from a trailing tool block.
    flush_relayed_images(&mut out, &mut pending_tool_images);
    out
}

/// Convert internal [`ToolSchema`] values to the OpenAI `tools` array JSON.
pub fn tools_to_openai_compat_json(tools: &[ToolSchema]) -> Vec<Value> {
    tools
        .iter()
        .map(|t| {
            json!({
                "type": t.schema_type,
                "function": {
                    "name": t.function.name,
                    "description": t.function.description,
                    "parameters": sanitize_openai_function_parameters_schema(&t.function.parameters),
                }
            })
        })
        .collect()
}

fn set_openai_compat_token_limit(
    body: &mut Value,
    max_output_tokens: Option<u32>,
    reasoning_enabled: bool,
) {
    let Some(max_tokens) = max_output_tokens else {
        return;
    };

    // Reasoning models count hidden reasoning and visible answer tokens in the
    // Chat Completions `max_completion_tokens` limit. The legacy `max_tokens`
    // field is incompatible with o-series models, but remains the
    // broadest-compatible field for ordinary chat requests.
    let field = if reasoning_enabled {
        "max_completion_tokens"
    } else {
        "max_tokens"
    };
    body[field] = json!(max_tokens);
}

/// Build a standard OpenAI-compatible streaming chat request body.
pub fn build_openai_compat_body(
    model: &str,
    messages: &[Message],
    tools: &[ToolSchema],
    tool_choice: Option<Value>,
    max_output_tokens: Option<u32>,
    reasoning_effort: Option<ReasoningEffort>,
    parallel_tool_calls: Option<bool>,
) -> Value {
    build_openai_compat_body_with_messages(
        model,
        messages_to_openai_compat_json(messages),
        tools,
        tool_choice,
        max_output_tokens,
        reasoning_effort.map(ReasoningEffort::as_str),
        parallel_tool_calls,
    )
}

#[cfg(feature = "litellm-wire-types")]
fn build_litellm_chat_body(
    model: &str,
    messages: &[Message],
    tools: &[ToolSchema],
    tool_choice: Option<Value>,
    max_output_tokens: Option<u32>,
    reasoning_effort: Option<ReasoningEffort>,
    parallel_tool_calls: Option<bool>,
) -> Value {
    let reasoning_effort = reasoning_effort.map(|effort| match effort {
        ReasoningEffort::Disabled => LiteLLMEffort::None,
        ReasoningEffort::Low => LiteLLMEffort::Low,
        ReasoningEffort::Medium => LiteLLMEffort::Medium,
        ReasoningEffort::High => LiteLLMEffort::High,
        ReasoningEffort::Xhigh => LiteLLMEffort::Xhigh,
        ReasoningEffort::Max => LiteLLMEffort::Max,
    });
    build_openai_compat_body_with_messages(
        model,
        messages_to_litellm_chat_messages(messages),
        tools,
        tool_choice,
        max_output_tokens,
        reasoning_effort,
        parallel_tool_calls,
    )
}

fn build_openai_compat_body_with_messages(
    model: &str,
    messages: impl Serialize,
    tools: &[ToolSchema],
    tool_choice: Option<Value>,
    max_output_tokens: Option<u32>,
    reasoning_effort: Option<impl Serialize>,
    parallel_tool_calls: Option<bool>,
) -> Value {
    let mut body = json!({
        "model": model,
        "messages": messages,
        "stream": true,
        // Ask for a final usage chunk so we can report prompt-cache hits
        // (`prompt_tokens_details.cached_tokens`). Standard OpenAI-compatible APIs
        // ignore options they do not support.
        "stream_options": { "include_usage": true },
        "tools": tools_to_openai_compat_json(tools),
    });

    if let Some(tool_choice) = tool_choice {
        body["tool_choice"] = tool_choice;
    }

    set_openai_compat_token_limit(&mut body, max_output_tokens, reasoning_effort.is_some());

    if let Some(effort) = reasoning_effort {
        body["reasoning_effort"] = json!(effort);
    }

    if let Some(parallel_tool_calls) = parallel_tool_calls {
        body["parallel_tool_calls"] = json!(parallel_tool_calls);
    }

    body
}
