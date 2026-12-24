use crate::provider::CompletionDiagnostics;
use crate::providers::common::log_identity;
use crate::types::LLMChunk;
use bamboo_domain::ProviderProtocol;
use serde_json::{Map, Value};
use std::sync::atomic::{AtomicU64, Ordering};

// Count stops, not lost replies. The runner may recover a capped attempt.
// Keep no per-model or per-session state and avoid one warning per response.
static MAX_TOKENS_STOPS: AtomicU64 = AtomicU64::new(0);

pub(super) fn max_tokens_summary(stops: &AtomicU64) -> Option<u64> {
    let total = stops.fetch_add(1, Ordering::Relaxed).wrapping_add(1);
    (total == 1 || total.is_multiple_of(32)).then_some(total)
}

/// Anthropic reports uncached input, cache read and cache creation as disjoint
/// fields. Keep their presence until the terminal event; omitted is not zero.
#[derive(Default)]
pub(super) struct AnthropicUsageSnapshot {
    fresh_input: Option<u64>,
    cache_creation: Option<u64>,
    cache_read: Option<u64>,
    output: Option<u64>,
    reasoning: Option<u64>,
    emitted: bool,
}

impl AnthropicUsageSnapshot {
    pub(super) fn message_event(
        &mut self,
        event_type: &str,
        data: &str,
        diagnostics: Option<&CompletionDiagnostics>,
        saw_thinking_signal: &mut bool,
    ) -> Option<LLMChunk> {
        let start = event_type == "message_start";
        let value = match serde_json::from_str::<Value>(data) {
            Ok(value) => Some(value),
            Err(error) => {
                if !start && !data.is_empty() {
                    tracing::debug!(target: super::LOG_TARGET,
                        "Failed to parse Anthropic message_delta payload for logging: error_kind={:?} payload_len={}",
                        error.classify(),
                        data.len()
                    );
                }
                None
            }
        };
        let usage = value
            .as_ref()
            .and_then(|value| {
                if start {
                    value
                        .get("message")
                        .and_then(|message| message.get("usage"))
                        .or_else(|| value.get("usage"))
                } else {
                    value.get("usage")
                }
            })
            .and_then(Value::as_object);
        if let Some(usage) = usage {
            self.observe(event_type, usage);
        }
        if let Some(diagnostics) = diagnostics {
            diagnostics
                .record_pending_usage(ProviderProtocol::AnthropicMessages2023_06_01, self.usage());
        }
        if !start {
            let v = value.as_ref()?;
            if let Some(diagnostics) = diagnostics {
                diagnostics.observe_event(event_type, v);
            }
            log_stop_reason(v);
        }
        let usage = usage?;
        let tokens = |key: &str| usage.get(key).and_then(Value::as_u64);
        let cache_creation = tokens("cache_creation_input_tokens").unwrap_or_default();
        let cache_read = tokens("cache_read_input_tokens").unwrap_or_default();
        let input_tokens = tokens("input_tokens").unwrap_or_default();
        let output_tokens = tokens("output_tokens");
        let thinking_tokens = tokens("thinking_tokens").or_else(|| tokens("reasoning_tokens"));
        if !start {
            if let Some(thinking_tokens) = thinking_tokens {
                *saw_thinking_signal = true;
                tracing::info!(target: super::LOG_TARGET,
                    "Anthropic stream usage output_tokens={} thinking_tokens={}",
                    output_tokens.unwrap_or(0),
                    thinking_tokens
                );
            } else if let Some(output_tokens) = output_tokens {
                tracing::debug!(target: super::LOG_TARGET,
                    "Anthropic stream usage output_tokens={output_tokens}"
                );
            }
        }
        if cache_creation > 0 || cache_read > 0 || (start && input_tokens > 0) {
            if start {
                tracing::info!(target: super::LOG_TARGET,
                    "Anthropic stream message_start input={} cache_creation={} cache_read={}",
                    input_tokens,
                    cache_creation,
                    cache_read,
                );
            }
            return Some(LLMChunk::CacheUsage {
                cache_creation_input_tokens: cache_creation,
                cache_read_input_tokens: cache_read,
                input_tokens,
            });
        }
        if start {
            return None;
        }
        output_tokens.map(|output_tokens| LLMChunk::UsageSummary {
            output_tokens,
            thinking_tokens: thinking_tokens.unwrap_or_default(),
        })
    }

    fn observe(&mut self, event_type: &str, usage: &Map<String, Value>) {
        fn update(field: &mut Option<u64>, usage: &serde_json::Map<String, Value>, key: &str) {
            if let Some(value) = usage.get(key) {
                *field = value.as_u64();
            }
        }
        update(&mut self.fresh_input, usage, "input_tokens");
        update(
            &mut self.cache_creation,
            usage,
            "cache_creation_input_tokens",
        );
        update(&mut self.cache_read, usage, "cache_read_input_tokens");
        // Output usage on message_start is an intermediate value; deltas are
        // cumulative and the last observed delta is used at message_stop.
        if event_type == "message_delta" {
            update(&mut self.output, usage, "output_tokens");
            if let Some(details) = usage.get("output_tokens_details") {
                self.reasoning = details.get("thinking_tokens").and_then(Value::as_u64);
            } else if let Some(value) = usage
                .get("thinking_tokens")
                .or_else(|| usage.get("reasoning_tokens"))
            {
                self.reasoning = value.as_u64();
            }
        }
    }

    pub(super) fn take_terminal(&mut self) -> Option<LLMChunk> {
        if std::mem::replace(&mut self.emitted, true) {
            return None;
        }
        self.usage().legacy_chunk()
    }

    fn usage(&self) -> crate::types::ProviderUsageReplacement {
        let input_tokens = self.fresh_input.and_then(|fresh| {
            fresh
                .checked_add(self.cache_creation?)?
                .checked_add(self.cache_read?)
        });
        crate::types::ProviderUsageReplacement {
            input_tokens,
            output_tokens: self.output,
            reasoning_tokens: self.reasoning,
            cache_creation_input_tokens: self.cache_creation,
            cache_read_input_tokens: self.cache_read,
            ..Default::default()
        }
    }
}

fn log_stop_reason(v: &Value) {
    if let Some(stop_reason) = v
        .get("delta")
        .and_then(|delta| delta.get("stop_reason"))
        .and_then(|reason| reason.as_str())
    {
        if stop_reason == "max_tokens" {
            if let Some(total) = max_tokens_summary(&MAX_TOKENS_STOPS) {
                tracing::warn!(target: super::LOG_TARGET,
                    max_tokens_stops = total,
                    "Anthropic streams stopped at the output limit since startup"
                );
            }
        } else {
            tracing::debug!(target: super::LOG_TARGET, stop_reason_hash = %log_identity(stop_reason), "Anthropic stream stop reason");
        }
    }
}
