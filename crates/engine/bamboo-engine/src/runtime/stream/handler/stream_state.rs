use bamboo_agent_core::tools::ToolCallAccumulator;
use chrono::Utc;
use uuid::Uuid;

use super::{
    InterruptedStreamOutput, PartialToolCallSnapshot, ProviderUsageSnapshot, StreamHandlingOutput,
    VisibleMessageIdentity,
};

#[derive(Default)]
pub(super) struct StreamAccumulationState {
    pub(super) output: StreamHandlingOutput,
    // Interrupted streams preserve partial fragments without finalizing calls.
    pub(super) tool_calls: ToolCallAccumulator,
    reasoning_signature_invalidated: bool,
    non_text_protocol_output: bool,
}

impl StreamAccumulationState {
    pub(super) fn ensure_visible_message(&mut self) -> Option<VisibleMessageIdentity> {
        if self.output.visible_message.is_some() {
            return None;
        }
        let identity = VisibleMessageIdentity {
            message_id: Uuid::new_v4().to_string(),
            created_at: Utc::now(),
        };
        self.output.visible_message = Some(identity.clone());
        Some(identity)
    }

    pub(super) fn append_token(&mut self, token: &str) {
        self.output.token_count += token.len();
        self.output.content.push_str(token);
    }

    /// Record a provider-minted reasoning signature (#520). An empty string is
    /// the parser's invalidation marker — the turn produced multiple thinking
    /// blocks (or a redacted one), so no single signature covers the
    /// accumulated reasoning text and none may be persisted.
    pub(super) fn record_reasoning_signature(&mut self, signature: String) {
        if signature.is_empty() {
            self.output.reasoning_signature = None;
            self.reasoning_signature_invalidated = true;
        } else if !self.reasoning_signature_invalidated {
            self.output.reasoning_signature = Some(signature);
        }
    }

    pub(super) fn observe_responses_event(&mut self, event_type: &str, data: &serde_json::Value) {
        let plain_text = match event_type {
            "response.created"
            | "response.in_progress"
            | "response.output_text.delta"
            | "response.output_text.done" => true,
            "response.output_item.added" | "response.output_item.done" => {
                data["item"]["type"] == "message"
            }
            "response.content_part.added" | "response.content_part.done" => {
                data["part"]["type"] == "output_text"
            }
            _ => false,
        };
        self.non_text_protocol_output |= !plain_text;
    }

    pub(super) fn into_output(self) -> StreamHandlingOutput {
        StreamHandlingOutput {
            tool_calls: self.tool_calls.finalize(),
            ..self.output
        }
    }

    pub(super) fn into_interrupted_output(self) -> InterruptedStreamOutput {
        let plain_text_only = !self.output.content.is_empty()
            && self.output.reasoning_content.is_empty()
            && self.output.reasoning_signature.is_none()
            && !self.reasoning_signature_invalidated
            && self.tool_calls.parts().is_empty()
            && self.output.provider_transcript_items.is_empty()
            && !self.non_text_protocol_output;
        InterruptedStreamOutput {
            visible_message: self.output.visible_message,
            content: self.output.content,
            reasoning_content: self.output.reasoning_content,
            partial_tool_calls: self
                .tool_calls
                .parts()
                .iter()
                .map(PartialToolCallSnapshot::from)
                .collect(),
            plain_text_only,
            private_stream_retry: Err("interrupted"),
            provider_usage: self.output.provider_usage,
            input_tokens: self.output.input_tokens,
            output_tokens: self.output.output_tokens,
        }
    }
}

impl StreamHandlingOutput {
    pub(super) fn record_usage(&mut self, output_tokens: u64, thinking_tokens: u64) {
        let provider_usage = self.provider_usage.unwrap_or_default();
        if provider_usage.output_tokens.is_none() {
            self.output_tokens = output_tokens;
        }
        if provider_usage.reasoning_tokens.is_none() {
            self.thinking_tokens = thinking_tokens;
        }
    }

    pub(super) fn record_cache(&mut self, creation: u64, read: u64, input: u64) {
        self.cache_creation_input_tokens =
            self.cache_creation_input_tokens.saturating_add(creation);
        self.cache_read_input_tokens = self.cache_read_input_tokens.saturating_add(read);
        // input_tokens is the (fixed) fresh prompt size, reported once in
        // message_start. Take the max rather than accumulating so a delta that
        // echoes it does not double-count.
        self.input_tokens = self.input_tokens.max(input);
        self.refresh_usage_counters();
    }

    /// Replace a provider-local cumulative snapshot, including explicit
    /// invalidations. Legacy counters have no unknown representation; clear
    /// stale values so later compatibility fallbacks do not reuse them as
    /// provider-reported measurements.
    pub(super) fn replace_provider_usage(
        &mut self,
        usage: bamboo_llm::types::ProviderUsageReplacement,
    ) {
        let previous = self.provider_usage.unwrap_or_default();
        self.provider_usage = Some(usage.into());
        if usage.invalid_fields.input_tokens
            || (previous.input_tokens.is_some() && usage.input_tokens.is_none())
        {
            self.input_tokens = 0;
        }
        if usage.invalid_fields.output_tokens
            || (previous.output_tokens.is_some() && usage.output_tokens.is_none())
        {
            self.output_tokens = 0;
        }
        if usage.invalid_fields.reasoning_tokens
            || (previous.reasoning_tokens.is_some() && usage.reasoning_tokens.is_none())
        {
            self.thinking_tokens = 0;
        }
        if usage.invalid_fields.cache_creation_input_tokens
            || (previous.cache_creation_input_tokens.is_some()
                && usage.cache_creation_input_tokens.is_none())
        {
            self.cache_creation_input_tokens = 0;
        }
        if usage.invalid_fields.cache_read_input_tokens
            || (previous.cache_read_input_tokens.is_some()
                && usage.cache_read_input_tokens.is_none())
        {
            self.cache_read_input_tokens = 0;
        }
        self.refresh_usage_counters();
    }

    /// Record an authoritative provider usage snapshot.
    ///
    /// Snapshot values replace previously observed values rather than being
    /// summed. OpenAI-compatible terminal usage objects are cumulative for the
    /// request, so addition would double-count if an upstream repeats a final
    /// frame. Omitted fields leave existing state untouched; an explicit zero
    /// remains authoritative.
    pub(super) fn record_provider_usage(&mut self, usage: ProviderUsageSnapshot) {
        self.provider_usage
            .get_or_insert_default()
            .merge_reported(usage);
        self.refresh_usage_counters();
    }

    /// Normalize the historical flat counters without mutating the raw provider
    /// snapshot.
    ///
    /// Cache counts must form a subset of the authoritative prompt total so
    /// legacy analytics can continue using
    /// `fresh + cache_read + cache_creation`. Cache-read is retained first
    /// because it carries the cache-hit/badge semantics; cache-creation is
    /// clamped to the remaining total, and fresh input receives the remainder.
    /// This also handles malformed `cache > input` reports without inflating
    /// the normalized prompt beyond the provider total.
    fn refresh_usage_counters(&mut self) {
        let Some(snapshot) = self.provider_usage else {
            return;
        };

        self.output_tokens = snapshot.output_tokens.unwrap_or(self.output_tokens);
        self.thinking_tokens = snapshot.reasoning_tokens.unwrap_or(self.thinking_tokens);

        // Provider cache fields are independently authoritative even when the
        // provider omitted its input total. Restore them before considering
        // legacy cache deltas so arrival order cannot turn one cumulative
        // provider value into an accidental sum.
        if let Some(cache_read_input_tokens) = snapshot.cache_read_input_tokens {
            self.cache_read_input_tokens = cache_read_input_tokens;
        }
        if let Some(cache_creation_input_tokens) = snapshot.cache_creation_input_tokens {
            self.cache_creation_input_tokens = cache_creation_input_tokens;
        }

        let Some(total_input_tokens) = snapshot.input_tokens else {
            return;
        };

        self.cache_read_input_tokens = self.cache_read_input_tokens.min(total_input_tokens);
        let after_cache_read = total_input_tokens - self.cache_read_input_tokens;
        self.cache_creation_input_tokens = self.cache_creation_input_tokens.min(after_cache_read);
        self.input_tokens = after_cache_read - self.cache_creation_input_tokens;
    }
}
