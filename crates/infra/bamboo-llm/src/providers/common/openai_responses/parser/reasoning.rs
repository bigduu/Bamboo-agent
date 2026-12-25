use crate::providers::common::log_identity;
use crate::types::LLMChunk;
use bamboo_domain::ReasoningEffort;
use serde_json::Value;
use std::collections::HashMap;

#[derive(Default)]
struct Stream {
    text: String,
    summary_started: bool,
}

#[derive(Default)]
pub(super) struct Reasoning {
    streams: HashMap<String, Stream>,
    unkeyed_delta: bool,
    emitted: String,
    events: usize,
    chars: usize,
}

impl Reasoning {
    pub(super) fn event(&mut self, kind: &str, event: &Value) -> Option<LLMChunk> {
        let summary = kind.starts_with("response.reasoning_summary_");
        let done = kind.ends_with(".done");
        let text = match kind {
            "response.reasoning_summary_part.added" => String::new(),
            "response.reasoning_summary_part.done" => Self::reasoning_summary_part_text(event),
            "response.reasoning_summary_text.delta"
            | "response.reasoning_summary_text.done"
            | "response.reasoning.delta"
            | "response.reasoning_text.delta"
            | "response.reasoning.done"
            | "response.reasoning_text.done" => {
                let fields = if done {
                    ["text", "delta", "summary"]
                } else {
                    ["delta", "text", "summary"]
                };
                let text = fields
                    .into_iter()
                    .find_map(|field| event[field].as_str())
                    .unwrap_or_default();
                if text.is_empty() && (!summary || done) {
                    Self::reasoning_item_summary_text(event)
                } else {
                    text.to_owned()
                }
            }
            _ => return None,
        };
        self.events = self.events.saturating_add(1);
        self.chars = self.chars.saturating_add(text.len());
        let id = super::item_id(event);
        let key = if summary {
            Self::reasoning_summary_stream_key(event).or_else(|| id.map(|id| format!("item:{id}")))
        } else {
            id.map(str::to_owned)
        };
        self.emit(key, text, summary, done)
    }

    pub(super) fn fallback(&mut self, item: &Value, id: Option<&str>) -> Option<LLMChunk> {
        if !self.emitted.is_empty() {
            return None;
        }
        self.emit(
            id.map(str::to_owned),
            Self::reasoning_item_summary_text(item),
            false,
            false,
        )
    }

    fn emit(
        &mut self,
        key: Option<String>,
        text: String,
        summary: bool,
        done: bool,
    ) -> Option<LLMChunk> {
        if text.is_empty() {
            return None;
        }
        let chunk = if let Some(key) = key {
            let stream = self.streams.entry(key).or_default();
            if summary && done && stream.summary_started {
                return None;
            }
            let new_block = summary && !stream.summary_started;
            stream.summary_started |= summary;
            // Gateways may send cumulative snapshots, repeated tails, or real deltas.
            let suffix = if let Some(suffix) = text.strip_prefix(stream.text.as_str()) {
                if suffix.is_empty() {
                    return None;
                }
                suffix
            } else if stream.text.ends_with(&text) {
                return None;
            } else {
                &text
            };
            stream.text.push_str(suffix);
            if new_block {
                self.with_separator(suffix)
            } else {
                suffix.to_owned()
            }
        } else {
            if done && self.unkeyed_delta {
                return None;
            }
            self.unkeyed_delta |= !done;
            text
        };
        self.emitted.push_str(&chunk);
        Some(LLMChunk::ReasoningToken(chunk))
    }

    fn with_separator(&self, chunk: &str) -> String {
        if self.emitted.is_empty() {
            return chunk.to_owned();
        }
        let trimmed_output = self.emitted.trim_end_matches([' ', '\t', '\r']);
        let trailing_newlines = trimmed_output
            .chars()
            .rev()
            .take_while(|&c| c == '\n')
            .count();
        let leading_newlines = chunk
            .chars()
            .take_while(|&c| c == '\n' || c == '\r')
            .filter(|&c| c == '\n')
            .count();
        let missing_newlines = 2usize.saturating_sub(trailing_newlines + leading_newlines);

        if missing_newlines == 0 {
            return chunk.to_string();
        }

        format!("{}{}", "\n".repeat(missing_newlines), chunk)
    }

    fn reasoning_item_summary_text(item: &Value) -> String {
        let mut out = String::new();

        if let Some(summary) = item.get("summary") {
            if let Some(text) = summary.as_str() {
                out.push_str(text);
            } else if let Some(parts) = summary.as_array() {
                for part in parts {
                    let maybe_text = part
                        .get("text")
                        .and_then(|value| value.as_str())
                        .or_else(|| part.as_str());
                    let Some(text) = maybe_text else {
                        continue;
                    };
                    if text.is_empty() {
                        continue;
                    }
                    if !out.is_empty() {
                        out.push_str("\n\n");
                    }
                    out.push_str(text);
                }
            }
        }

        if out.is_empty() {
            if let Some(text) = item.get("text").and_then(|value| value.as_str()) {
                out.push_str(text);
            }
        }

        out
    }

    fn reasoning_summary_part_text(v: &Value) -> String {
        let part = v
            .get("part")
            .or_else(|| v.get("summary_part"))
            .unwrap_or(&Value::Null);
        let part_type = part
            .get("type")
            .and_then(|value| value.as_str())
            .unwrap_or("");
        if part_type != "summary_text" {
            return String::new();
        }
        part.get("text")
            .and_then(|value| value.as_str())
            .or_else(|| part.get("delta").and_then(|value| value.as_str()))
            .unwrap_or("")
            .to_string()
    }

    fn reasoning_summary_stream_key(v: &Value) -> Option<String> {
        let output_index = v.get("output_index").and_then(|value| value.as_i64());
        let summary_index = v.get("summary_index").and_then(|value| value.as_i64());
        match (output_index, summary_index) {
            (Some(output_index), Some(summary_index)) => {
                Some(format!("summary:{output_index}:{summary_index}"))
            }
            (Some(output_index), None) => Some(format!("summary:{output_index}:_")),
            (None, Some(summary_index)) => Some(format!("summary:_:{}", summary_index)),
            (None, None) => None,
        }
    }

    pub(super) fn log_summary(
        &self,
        provider: &str,
        model: &str,
        effort: Option<ReasoningEffort>,
        usage: Option<&Value>,
    ) {
        if effort.is_none() && self.events == 0 {
            return;
        }
        let reasoning_tokens = usage
            .and_then(|value| value.get("output_tokens_details"))
            .and_then(|details| details.get("reasoning_tokens"))
            .and_then(|tokens| tokens.as_u64())
            .or_else(|| {
                usage
                    .and_then(|value| value.get("reasoning_tokens"))
                    .and_then(|tokens| tokens.as_u64())
            });

        tracing::info!(
            target: super::super::LOG_TARGET,
            "{} responses reasoning summary: model_hash={} requested_effort={} request_reasoning_enabled={} observed_reasoning_signal={} reasoning_event_count={} reasoning_text_chars={} reasoning_tokens={}",
            provider,
            log_identity(model),
            effort
                .map(ReasoningEffort::as_str)
                .unwrap_or("none"),
            effort.is_some(),
            self.events != 0,
            self.events,
            self.chars,
            reasoning_tokens
                .map(|tokens| tokens.to_string())
                .unwrap_or_else(|| "none".to_string())
        );
    }
}
