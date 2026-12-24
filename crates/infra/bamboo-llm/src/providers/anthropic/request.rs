#[cfg(feature = "litellm-wire-types")]
use super::litellm;
use super::{
    cache, replay,
    tools::tools_to_anthropic_json,
    turns::{prepare_anthropic_turns, PreparedAnthropicTurn},
};
use crate::cache::PromptCachePlan;
use crate::provider::Result;
use bamboo_domain::{
    CapabilityLoadingMode, Message, PromptBlock, ProviderTranscriptGroup, ReasoningEffort,
    ToolSchema,
};
use serde_json::{json, Value};

pub(super) struct MessagesPrompt<'a> {
    pub(super) messages: &'a [Message],
    pub(super) tools: &'a [ToolSchema],
    pub(super) system_blocks: &'a [PromptBlock],
    pub(super) native_groups: &'a [ProviderTranscriptGroup],
    pub(super) mode: CapabilityLoadingMode,
    pub(super) cache: Option<&'a PromptCachePlan>,
    pub(super) parallel_tool_calls: Option<bool>,
    pub(super) thinking_replay_always: bool,
    pub(super) compatible_gateway: bool,
}

impl<'a> MessagesPrompt<'a> {
    pub(super) fn new(messages: &'a [Message], tools: &'a [ToolSchema]) -> Self {
        Self {
            messages,
            tools,
            system_blocks: &[],
            native_groups: &[],
            mode: CapabilityLoadingMode::LegacyFullCatalog,
            cache: None,
            parallel_tool_calls: None,
            thinking_replay_always: false,
            compatible_gateway: false,
        }
    }

    pub(super) fn prepare(&self, thinking_enabled: bool) -> PreparedAnthropicContent {
        let default_plan = PromptCachePlan {
            cache_tools: true,
            cache_system: true,
            ..Default::default()
        };
        let plan = self.cache.unwrap_or(&default_plan);
        let (system, messages) = prepare_anthropic_turns(
            self.messages,
            self.system_blocks,
            thinking_enabled,
            self.thinking_replay_always,
            plan.anthropic_history
                .as_ref()
                .and_then(|h| h.external_memory_message_id.as_deref()),
        );
        let mut content = PreparedAnthropicContent {
            system,
            messages,
            tools: tools_to_anthropic_json(self.tools, self.mode),
            tool_choice: self
                .parallel_tool_calls
                .filter(|_| !self.tools.is_empty())
                .map(|parallel| json!({"type":"auto","disable_parallel_tool_use":!parallel})),
        };
        cache::place_breakpoints(&mut content, self, plan);
        replay::apply_anthropic_native_groups(
            &mut content.messages,
            self.native_groups,
            thinking_enabled,
            self.tools,
            self.mode,
        );
        content
    }

    pub(super) fn body(
        &self,
        model: &str,
        max_tokens: u32,
        stream: bool,
        effort: Option<ReasoningEffort>,
    ) -> Value {
        let thinking = effort.is_some_and(|e| e != ReasoningEffort::Disabled);
        serialize_anthropic_request(self.prepare(thinking), model, max_tokens, stream, effort)
    }

    pub(super) fn streaming_body(
        &self,
        model: &str,
        max_tokens: u32,
        effort: Option<ReasoningEffort>,
        #[cfg(feature = "litellm-wire-types")] use_litellm_controls: bool,
    ) -> Result<Value> {
        #[cfg(feature = "litellm-wire-types")]
        if use_litellm_controls {
            let content = self.prepare(litellm::thinking_replay_enabled(model, effort));
            let request = litellm::messages_request(content, model, max_tokens, true, effort)?;
            return Ok(serde_json::to_value(request)?);
        }
        Ok(self.body(model, max_tokens, true, effort))
    }
}

pub(super) struct PreparedAnthropicContent {
    pub(super) system: Option<Vec<Value>>,
    pub(super) messages: Vec<PreparedAnthropicTurn>,
    pub(super) tools: Vec<Value>,
    pub(super) tool_choice: Option<Value>,
}

pub(super) fn serialize_anthropic_request(
    content: PreparedAnthropicContent,
    model: &str,
    max_tokens: u32,
    stream: bool,
    reasoning_effort: Option<ReasoningEffort>,
) -> Value {
    let mut body = json!({
        "model": model,
        "max_tokens": max_tokens,
        "stream": stream,
        "messages": content.messages,
        "tools": content.tools,
    });

    if let Some(system) = content.system {
        body["system"] = Value::Array(system);
    }

    if let Some(effort) = reasoning_effort {
        // Messages represents explicit disable with thinking.type. The effort
        // field is reserved for the enabled reasoning levels.
        if effort != ReasoningEffort::Disabled {
            body["output_config"] = json!({"effort": effort.as_str()});
        }
        body["thinking"] = json!({
            "type": if effort == ReasoningEffort::Disabled { "disabled" } else { "adaptive" }
        });
    }

    if let Some(tool_choice) = content.tool_choice {
        body["tool_choice"] = tool_choice;
    }

    body
}

/// Build an Anthropic Messages API request body from internal message/tool types.
///
/// This is a pure conversion helper: it does no I/O and intentionally omits internal fields
/// like message `id`/`created_at`.
pub fn build_anthropic_request(
    messages: &[Message],
    tools: &[ToolSchema],
    model: &str,
    max_tokens: u32,
    stream: bool,
    reasoning_effort: Option<ReasoningEffort>,
    parallel_tool_calls: Option<bool>,
) -> Value {
    build_anthropic_request_with_cache(
        messages,
        tools,
        model,
        max_tokens,
        stream,
        reasoning_effort,
        parallel_tool_calls,
        None,
    )
}

/// Build an Anthropic Messages API request body, placing prompt-cache
/// breakpoints according to a provider-agnostic [`PromptCachePlan`].
///
/// When `cache` is `None`, falls back to caching the stable system prompt and
/// tool definitions (always safe, since both are constant across a session).
/// Message-level breakpoints require the engine's knowledge of which messages
/// end a stable prefix, so they are opt-in via the plan's
/// `breakpoint_message_ids`. The total number of `cache_control` markers is
/// clamped to [`crate::cache::MAX_ANTHROPIC_CACHE_BREAKPOINTS`]; when there are more
/// candidates than the budget, the breakpoints nearest the end of the
/// conversation win (they cover the largest stable prefix).
/// Delegates to [`build_anthropic_request_with_cache_blocks`] with no structured
/// system blocks, so the system field is rendered from the `System` messages in
/// `messages` exactly as before.
#[allow(clippy::too_many_arguments)]
pub fn build_anthropic_request_with_cache(
    messages: &[Message],
    tools: &[ToolSchema],
    model: &str,
    max_tokens: u32,
    stream: bool,
    reasoning_effort: Option<ReasoningEffort>,
    parallel_tool_calls: Option<bool>,
    cache: Option<&PromptCachePlan>,
) -> Value {
    build_anthropic_request_with_cache_blocks(
        messages,
        &[],
        tools,
        model,
        max_tokens,
        stream,
        reasoning_effort,
        parallel_tool_calls,
        cache,
        false,
    )
}

pub(in crate::providers) fn build_anthropic_proxy_request(
    messages: &[Message],
    tools: &[ToolSchema],
    model: &str,
    max_tokens: u32,
    effort: Option<ReasoningEffort>,
    cache: Option<&PromptCachePlan>,
    #[cfg(feature = "litellm-wire-types")] use_litellm_controls: bool,
) -> Result<Value> {
    MessagesPrompt {
        cache,
        compatible_gateway: true,
        ..MessagesPrompt::new(messages, tools)
    }
    .streaming_body(
        model,
        max_tokens,
        effort,
        #[cfg(feature = "litellm-wire-types")]
        use_litellm_controls,
    )
}

#[cfg(feature = "litellm-wire-types")]
pub(in crate::providers) fn finalize_litellm_anthropic_proxy_request(
    body: &mut Value,
    model: &str,
    prepared_budget: Option<u64>,
) -> Result<()> {
    if let Some(budget) = litellm::retained_thinking_budget(body, model, prepared_budget) {
        litellm::clamp_thinking_budget(body, budget)?;
    }
    litellm::normalize_claude_tool_ids(body, false);
    Ok(())
}

/// Like [`build_anthropic_request_with_cache`] but renders the `system` field
/// from Bamboo's canonical structured `system_blocks` — one Anthropic system text
/// block per [`PromptBlock`] — when they are present. The single system
/// `cache_control` breakpoint still lands on the last block, so caching behavior
/// is unchanged; only the structure (N text blocks vs one joined block) differs.
/// With empty `system_blocks` this is byte-identical to the legacy path.
///
/// `thinking_replay_always`: see [`super::AnthropicProvider::with_thinking_replay_always`]
/// (issue #520) — when `false` (the default for real Anthropic), replay requires
/// either Bamboo's captured provider signature or an exact validated native
/// thinking/redacted-thinking block. When `true`, prior `reasoning` text is
/// unconditionally re-emitted as a `thinking` block whenever the current request
/// has thinking enabled, matching the legacy behavior some Anthropic-compatible
/// upstreams (e.g. GLM) require.
#[allow(clippy::too_many_arguments)]
pub fn build_anthropic_request_with_cache_blocks(
    messages: &[Message],
    system_blocks: &[PromptBlock],
    tools: &[ToolSchema],
    model: &str,
    max_tokens: u32,
    stream: bool,
    reasoning_effort: Option<ReasoningEffort>,
    parallel_tool_calls: Option<bool>,
    cache: Option<&PromptCachePlan>,
    thinking_replay_always: bool,
) -> Value {
    MessagesPrompt {
        system_blocks,
        parallel_tool_calls,
        cache,
        thinking_replay_always,
        ..MessagesPrompt::new(messages, tools)
    }
    .body(model, max_tokens, stream, reasoning_effort)
}
