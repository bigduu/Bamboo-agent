use bamboo_domain::ToolCall;

/// Numeric evidence reported by a provider. Fields can be absent even when
/// other counters in the same response are known.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ProviderUsageSnapshot {
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub total_tokens: Option<u64>,
    pub reasoning_tokens: Option<u64>,
    pub cache_creation_input_tokens: Option<u64>,
    pub cache_read_input_tokens: Option<u64>,
    pub cache_write_input_tokens: Option<u64>,
}

impl ProviderUsageSnapshot {
    /// Merge a cumulative provider update. Omitted values preserve known
    /// fields, and an explicit zero replaces the previous count.
    pub fn merge_reported(&mut self, usage: Self) {
        self.input_tokens = usage.input_tokens.or(self.input_tokens);
        self.output_tokens = usage.output_tokens.or(self.output_tokens);
        self.total_tokens = usage.total_tokens.or(self.total_tokens);
        self.reasoning_tokens = usage.reasoning_tokens.or(self.reasoning_tokens);
        self.cache_creation_input_tokens = usage
            .cache_creation_input_tokens
            .or(self.cache_creation_input_tokens);
        self.cache_read_input_tokens = usage
            .cache_read_input_tokens
            .or(self.cache_read_input_tokens);
        self.cache_write_input_tokens = usage
            .cache_write_input_tokens
            .or(self.cache_write_input_tokens);
    }
}

impl From<ProviderUsageReplacement> for ProviderUsageSnapshot {
    fn from(usage: ProviderUsageReplacement) -> Self {
        Self {
            input_tokens: usage.input_tokens,
            output_tokens: usage.output_tokens,
            total_tokens: usage.total_tokens,
            reasoning_tokens: usage.reasoning_tokens,
            cache_creation_input_tokens: usage.cache_creation_input_tokens,
            cache_read_input_tokens: usage.cache_read_input_tokens,
            cache_write_input_tokens: usage.cache_write_input_tokens,
        }
    }
}

/// Fields a provider explicitly reported in an invalid form. Missing fields
/// are distinct from invalid fields and do not by themselves set these flags.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ProviderUsageInvalidFields {
    pub input_tokens: bool,
    pub output_tokens: bool,
    pub total_tokens: bool,
    pub reasoning_tokens: bool,
    pub cache_creation_input_tokens: bool,
    pub cache_read_input_tokens: bool,
    pub cache_write_input_tokens: bool,
}

impl ProviderUsageInvalidFields {
    pub fn any(self) -> bool {
        self.input_tokens
            || self.output_tokens
            || self.total_tokens
            || self.reasoning_tokens
            || self.cache_creation_input_tokens
            || self.cache_read_input_tokens
            || self.cache_write_input_tokens
    }
}

/// Complete provider-local usage state. `None` replaces an earlier value;
/// `invalid_fields` distinguishes malformed evidence from never-reported
/// fields for conservative budget settlement.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ProviderUsageReplacement {
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub total_tokens: Option<u64>,
    pub reasoning_tokens: Option<u64>,
    pub cache_creation_input_tokens: Option<u64>,
    pub cache_read_input_tokens: Option<u64>,
    pub cache_write_input_tokens: Option<u64>,
    /// Safe lower bounds from the current provider frame. Unlike exact
    /// counters, they can remain known when a combined count is incomplete.
    pub input_floor: Option<u64>,
    pub output_floor: Option<u64>,
    pub invalid_fields: ProviderUsageInvalidFields,
}

impl ProviderUsageReplacement {
    /// Legacy snapshot for consumers that do not yet handle replacement.
    pub fn legacy_chunk(self) -> Option<LLMChunk> {
        if self.input_tokens.is_none()
            && self.output_tokens.is_none()
            && self.total_tokens.is_none()
            && self.reasoning_tokens.is_none()
            && self.cache_creation_input_tokens.is_none()
            && self.cache_read_input_tokens.is_none()
            && self.cache_write_input_tokens.is_none()
        {
            return None;
        }
        Some(LLMChunk::ProviderUsage {
            input_tokens: self.input_tokens,
            output_tokens: self.output_tokens,
            total_tokens: self.total_tokens,
            reasoning_tokens: self.reasoning_tokens,
            cache_creation_input_tokens: self.cache_creation_input_tokens,
            cache_read_input_tokens: self.cache_read_input_tokens,
            cache_write_input_tokens: self.cache_write_input_tokens,
        })
    }
}

#[derive(Debug, Clone)]
pub enum LLMChunk {
    /// A valid provider transport frame that intentionally carried no semantic
    /// model output (for example an SSE ping or lifecycle event).
    ///
    /// Consumers must not expose or persist this marker. It exists so stream
    /// watchdogs can distinguish a live connection from a silent socket even
    /// when provider parsers filter the frame's payload (#618).
    TransportActivity,
    ResponseId(String),
    /// Original OpenAI Responses protocol event, retained alongside Bamboo's
    /// provider-neutral chunks.
    ///
    /// Compatibility endpoints can forward this structure without collapsing
    /// multiple message/reasoning/function items. Agent/runtime consumers ignore
    /// it and continue using the normalized Token/ToolCalls/usage variants.
    ResponsesEvent {
        event_type: String,
        data: Box<serde_json::Value>,
    },
    /// One validated provider-native discovery item. The engine buffers these
    /// until the ordinary assistant message for the round commits, then stores
    /// the complete ordered set as one atomic transcript group.
    ProviderTranscriptItem(bamboo_domain::ProviderTranscriptItem),
    Token(String),
    ReasoningToken(String),
    /// Provider-minted cryptographic signature covering the turn's accumulated
    /// reasoning text (Anthropic `signature_delta`). Emitted once, after the
    /// turn's single `thinking` block closes; an EMPTY string is an
    /// invalidation marker (the turn produced multiple thinking blocks or a
    /// `redacted_thinking` block, so no single signature covers the
    /// accumulated reasoning and any previously captured one must be
    /// discarded). Consumers that don't replay thinking ignore this. (#520)
    ReasoningSignature(String),
    ToolCalls(Vec<ToolCall>),
    /// Tool-call deltas that carry the provider's `index` field, so the engine
    /// accumulator can route argument-only continuation fragments to the correct
    /// call even when an upstream/aggregator interleaves fragments across indices.
    ///
    /// The chat-completions path (`parse_openai_compat_chunk`) emits this instead
    /// of [`LLMChunk::ToolCalls`] because every OpenAI-compatible tool-call delta
    /// carries an `index`. Providers whose wire format has no per-fragment index
    /// (Gemini, the Responses API, etc.) keep using [`LLMChunk::ToolCalls`] and its
    /// positional accumulation. `u32` is the tool-call index; the paired
    /// [`ToolCall`] is the (possibly partial) delta. #236.
    ToolCallsIndexed(Vec<(u32, ToolCall)>),
    /// Anthropic prompt cache token usage from `message_start` or `message_delta`.
    CacheUsage {
        cache_creation_input_tokens: u64,
        cache_read_input_tokens: u64,
        /// Non-cached "fresh" input tokens billed at the base rate — disjoint
        /// from the cache read/creation counts. With all three, the precise
        /// prompt size is `input + cache_read + cache_creation` and the exact
        /// cache-hit ratio is `cache_read / that_sum`. `0` when the provider
        /// does not report it on this event.
        input_tokens: u64,
    },
    /// Authoritative token-usage snapshot reported by one provider event.
    ///
    /// Every field is optional so parsers preserve the distinction between a
    /// provider reporting `0` and omitting a field entirely. Cache counts are
    /// carried alongside normalized input/output totals. Anthropic's disjoint
    /// input components and Gemini's separate candidate/thought outputs are
    /// combined only when the required component values are known.
    ///
    /// `reasoning_tokens` is a subset of the normalized `output_tokens` when
    /// both are known. Consumers must not add it to the output total.
    ProviderUsage {
        input_tokens: Option<u64>,
        output_tokens: Option<u64>,
        /// Provider-reported request total. This is preserved independently
        /// instead of being reconstructed from input/output so compatibility
        /// endpoints can forward the authoritative wire value.
        total_tokens: Option<u64>,
        reasoning_tokens: Option<u64>,
        cache_creation_input_tokens: Option<u64>,
        cache_read_input_tokens: Option<u64>,
        /// OpenAI Responses `input_tokens_details.cache_write_tokens`.
        ///
        /// This is deliberately distinct from Anthropic cache creation:
        /// OpenAI does not define it as a disjoint prompt subset that can be
        /// folded into Bamboo's historical fresh/read/creation counters.
        cache_write_input_tokens: Option<u64>,
    },
    /// Complete, presence-aware usage state that replaces the prior snapshot.
    /// Consumers must not forward this bookkeeping event as model content.
    /// A compatible [`LLMChunk::ProviderUsage`] follows when any value is known.
    ProviderUsageReplace(ProviderUsageReplacement),
    /// Token usage summary at the end of an Anthropic response.
    UsageSummary {
        output_tokens: u64,
        thinking_tokens: u64,
    },
    Done,
}

impl LLMChunk {
    /// Output already received from the provider that must settle before a
    /// reasoning-only attempt can be discarded.
    pub fn blocks_reasoning_cutoff(&self) -> bool {
        use bamboo_domain::ProviderTranscriptItemKind;

        match self {
            Self::Token(text) => !text.trim().is_empty(),
            Self::ToolCalls(calls) => !calls.is_empty(),
            Self::ToolCallsIndexed(calls) => !calls.is_empty(),
            Self::ProviderTranscriptItem(item) => !matches!(
                item.kind(),
                ProviderTranscriptItemKind::OpenAiReasoning
                    | ProviderTranscriptItemKind::AnthropicThinking
                    | ProviderTranscriptItemKind::AnthropicRedactedThinking
            ),
            Self::Done => true,
            _ => false,
        }
    }

    /// Whether this chunk advances model-authored content or tool state.
    /// Protocol metadata, usage, completion, and transport-only markers are
    /// deliberately excluded from semantic-progress deadlines.
    pub fn is_semantic_progress(&self) -> bool {
        match self {
            Self::Token(value) | Self::ReasoningToken(value) => !value.is_empty(),
            Self::ToolCalls(calls) => !calls.is_empty(),
            Self::ToolCallsIndexed(calls) => !calls.is_empty(),
            Self::TransportActivity
            | Self::ResponseId(_)
            | Self::ResponsesEvent { .. }
            | Self::ProviderTranscriptItem(_)
            | Self::ReasoningSignature(_)
            | Self::CacheUsage { .. }
            | Self::ProviderUsage { .. }
            | Self::ProviderUsageReplace(_)
            | Self::UsageSummary { .. }
            | Self::Done => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_llm_chunk_token() {
        let chunk = LLMChunk::Token("Hello".to_string());
        match chunk {
            LLMChunk::Token(s) => assert_eq!(s, "Hello"),
            _ => panic!("Expected Token variant"),
        }
    }

    #[test]
    fn transport_activity_is_not_semantic_progress() {
        assert!(!LLMChunk::TransportActivity.is_semantic_progress());
        assert!(!LLMChunk::ResponseId("resp_123".to_string()).is_semantic_progress());
        assert!(LLMChunk::ReasoningToken("thinking".to_string()).is_semantic_progress());
    }

    #[test]
    fn test_llm_chunk_reasoning_token() {
        let chunk = LLMChunk::ReasoningToken("Thinking...".to_string());
        match chunk {
            LLMChunk::ReasoningToken(s) => assert_eq!(s, "Thinking..."),
            _ => panic!("Expected ReasoningToken variant"),
        }
    }

    #[test]
    fn test_llm_chunk_response_id() {
        let chunk = LLMChunk::ResponseId("resp_123".to_string());
        match chunk {
            LLMChunk::ResponseId(id) => assert_eq!(id, "resp_123"),
            _ => panic!("Expected ResponseId variant"),
        }
    }

    #[test]
    fn test_llm_chunk_tool_calls() {
        let chunk = LLMChunk::ToolCalls(vec![]);
        match chunk {
            LLMChunk::ToolCalls(calls) => assert!(calls.is_empty()),
            _ => panic!("Expected ToolCalls variant"),
        }
    }

    #[test]
    fn test_llm_chunk_done() {
        let chunk = LLMChunk::Done;
        match chunk {
            LLMChunk::Done => (),
            _ => panic!("Expected Done variant"),
        }
    }

    #[test]
    fn test_llm_chunk_clone() {
        let chunk1 = LLMChunk::Token("test".to_string());
        let chunk2 = chunk1.clone();
        match (chunk1, chunk2) {
            (LLMChunk::Token(s1), LLMChunk::Token(s2)) => assert_eq!(s1, s2),
            _ => panic!("Clone failed"),
        }
    }

    #[test]
    fn test_llm_chunk_debug() {
        let chunk = LLMChunk::Token("test".to_string());
        let debug_str = format!("{:?}", chunk);
        assert!(debug_str.contains("Token"));
        assert!(debug_str.contains("test"));
    }

    #[test]
    fn test_llm_chunk_debug_response_id() {
        let chunk = LLMChunk::ResponseId("resp_123".to_string());
        let debug_str = format!("{:?}", chunk);
        assert!(debug_str.contains("ResponseId"));
        assert!(debug_str.contains("resp_123"));
    }

    #[test]
    fn test_llm_chunk_debug_reasoning() {
        let chunk = LLMChunk::ReasoningToken("thinking".to_string());
        let debug_str = format!("{:?}", chunk);
        assert!(debug_str.contains("ReasoningToken"));
    }

    #[test]
    fn test_llm_chunk_debug_tool_calls() {
        let chunk = LLMChunk::ToolCalls(vec![]);
        let debug_str = format!("{:?}", chunk);
        assert!(debug_str.contains("ToolCalls"));
    }

    #[test]
    fn test_llm_chunk_debug_done() {
        let chunk = LLMChunk::Done;
        let debug_str = format!("{:?}", chunk);
        assert!(debug_str.contains("Done"));
    }

    #[test]
    fn test_llm_chunk_with_empty_string() {
        let chunk = LLMChunk::Token("".to_string());
        match chunk {
            LLMChunk::Token(s) => assert_eq!(s, ""),
            _ => panic!("Expected Token variant"),
        }
    }

    #[test]
    fn test_llm_chunk_with_multiline_string() {
        let chunk = LLMChunk::Token("Line1\nLine2\nLine3".to_string());
        match chunk {
            LLMChunk::Token(s) => assert!(s.contains("\n")),
            _ => panic!("Expected Token variant"),
        }
    }
}
