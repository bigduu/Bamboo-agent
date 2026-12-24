use super::CompletionDiagnostics;
use crate::types::{LLMChunk, ProviderUsageReplacement, ProviderUsageSnapshot};
use bamboo_domain::ProviderProtocol;

impl CompletionDiagnostics {
    pub(crate) fn record_pending_usage(
        &self,
        protocol: ProviderProtocol,
        usage: ProviderUsageReplacement,
    ) {
        let mut state = self.state();
        state.pending_usage = Some((protocol, usage));
        state.observed_provider_usage = Some(usage.into());
    }

    /// Counters already reported on this Messages response before cancellation.
    pub fn pending_messages_usage(&self) -> Option<ProviderUsageReplacement> {
        let state = self.state();
        let (protocol, usage) = state.pending_usage?;
        (protocol == ProviderProtocol::AnthropicMessages2023_06_01).then_some(usage)
    }

    /// Current numeric evidence parsed by this dispatch's adapter. The
    /// stream can end locally before delivering every chunk from a frame.
    pub fn observed_provider_usage(&self) -> Option<ProviderUsageSnapshot> {
        self.state().observed_provider_usage
    }

    pub(crate) fn observe_provider_usage_frame(&self, chunks: &[LLMChunk]) {
        let mut state = None;
        for chunk in chunks {
            let (snapshot, replaces_snapshot) = match *chunk {
                LLMChunk::ProviderUsageReplace(usage) => (usage.into(), true),
                LLMChunk::ProviderUsage {
                    input_tokens,
                    output_tokens,
                    total_tokens,
                    reasoning_tokens,
                    cache_creation_input_tokens,
                    cache_read_input_tokens,
                    cache_write_input_tokens,
                } => (
                    ProviderUsageSnapshot {
                        input_tokens,
                        output_tokens,
                        total_tokens,
                        reasoning_tokens,
                        cache_creation_input_tokens,
                        cache_read_input_tokens,
                        cache_write_input_tokens,
                    },
                    false,
                ),
                _ => continue,
            };
            let state = state.get_or_insert_with(|| self.state());
            if replaces_snapshot {
                state.observed_provider_usage = Some(snapshot);
            } else {
                state
                    .observed_provider_usage
                    .get_or_insert_default()
                    .merge_reported(snapshot);
            }
        }
    }

    pub fn take_pending_usage(&self) -> Option<LLMChunk> {
        self.state()
            .pending_usage
            .take()
            .and_then(|(_, usage)| usage.legacy_chunk())
    }

    /// Gemini's legacy usage chunks report candidates and thoughts separately.
    pub fn legacy_counts_reasoning_separately(&self) -> bool {
        self.state().endpoint
            == Some(crate::providers::common::request_overrides::ENDPOINT_STREAM_GENERATE_CONTENT)
    }

    /// Gemini frame counts from the stream decoder when it finishes or is dropped.
    pub fn gemini_decode_counts(&self) -> Option<(u64, u64)> {
        self.state().gemini_decode_counts
    }

    pub(crate) fn record_gemini_decode_counts(&self, text_frames: u64, json_frames: u64) {
        let mut state = self.state();
        let counts = state.gemini_decode_counts.get_or_insert((0, 0));
        counts.0 = counts.0.saturating_add(text_frames);
        counts.1 = counts.1.saturating_add(json_frames);
    }
}
