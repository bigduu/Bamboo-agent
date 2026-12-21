//! Size of decoded text at the final Chat Completions request boundary.
//! Never retain values, tool names, ids, arguments or per-message hashes.
use super::CompletionDiagnostics;
use serde::Serialize;
use serde_json::Value;

/// Aggregated over accepted chat streams. Counts UTF-8 text bytes, excluding
/// JSON escaping, attachments, schemas and protocol framing. Not token usage.
#[derive(Debug, Clone, Copy, Default, Serialize)]
pub struct ChatInput {
    streams: usize,
    tool_rows: usize,
    tool_bytes: usize,
    argument_bytes: usize,
    reasoning_bytes: usize,
    other_text_bytes: usize,
    peak_tool_bytes: usize,
}

impl ChatInput {
    /// Decoded message payload only. Do not treat this as billed token usage.
    pub fn decoded_bytes(&self) -> usize {
        self.argument_bytes
            .saturating_add(self.tool_bytes)
            .saturating_add(self.other_text_bytes)
            .saturating_add(self.reasoning_bytes)
    }

    pub fn include(&mut self, sample: Self) {
        self.streams = self.streams.saturating_add(sample.streams);
        self.tool_rows = self.tool_rows.saturating_add(sample.tool_rows);
        self.tool_bytes = self.tool_bytes.saturating_add(sample.tool_bytes);
        self.argument_bytes = self.argument_bytes.saturating_add(sample.argument_bytes);
        self.reasoning_bytes = self.reasoning_bytes.saturating_add(sample.reasoning_bytes);
        self.other_text_bytes = self
            .other_text_bytes
            .saturating_add(sample.other_text_bytes);
        self.peak_tool_bytes = self.peak_tool_bytes.max(sample.peak_tool_bytes);
    }

    fn measure(body: &Value) -> Option<Self> {
        let rows = body.get("messages")?.as_array()?;
        let mut sample = Self {
            streams: 1,
            ..Self::default()
        };
        for row in rows {
            let bytes = text_bytes(&row["content"]);
            if row["role"] == "tool" {
                sample.tool_rows += 1;
                sample.tool_bytes += bytes;
            } else {
                sample.other_text_bytes += bytes;
            }
            if let Some(calls) = row["tool_calls"].as_array() {
                for call in calls {
                    sample.argument_bytes +=
                        call["function"]["arguments"].as_str().map_or(0, str::len);
                }
            }
            for key in ["reasoning_content", "reasoning"] {
                sample.reasoning_bytes += text_bytes(&row[key]);
            }
        }
        sample.peak_tool_bytes = sample.tool_bytes;
        Some(sample)
    }
}

fn text_bytes(value: &Value) -> usize {
    match value {
        Value::String(s) => s.len(),
        Value::Array(parts) => parts
            .iter()
            .filter_map(|v| v["text"].as_str())
            .map(str::len)
            .sum(),
        _ => 0,
    }
}

impl CompletionDiagnostics {
    pub fn with_chat_input_measurement(mut self, enabled: bool) -> Self {
        self.measure_chat_input = enabled;
        self
    }

    pub fn chat_input(&self) -> Option<ChatInput> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .chat_input
    }

    pub(crate) fn observe_chat_input(&self, body: &Value) {
        if self.measure_chat_input {
            let sample = ChatInput::measure(body);
            self.state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .chat_input = sample;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn chat_input_counts_only_rendered_text_and_separates_peak_from_repetition() {
        let body = json!({"messages":[
            {"role":"user","content":[{"text":"你好"},{"image_url":"private"}]},
            {"role":"assistant","tool_calls":[{"function":{"name":"private","arguments":"{}"}}],"reasoning_content":"private"},
            {"role":"tool","content":"a\n🙂"}
        ],"tools":[{"name":"private"}]});
        let d = CompletionDiagnostics::for_agent_round(None);
        d.observe_chat_input(&body);
        assert!(d.chat_input().is_none());
        let d = d.with_chat_input_measurement(true);
        d.observe_chat_input(&json!({}));
        assert!(d.chat_input().is_none());
        d.observe_chat_input(&body);
        let mut total = d.chat_input().unwrap();
        total.include(
            ChatInput::measure(&json!({"messages":[{"role":"tool","content":"ok"}]})).unwrap(),
        );
        assert_eq!(
            json!(total),
            json!({"streams":2,"tool_rows":2,"tool_bytes":8,"peak_tool_bytes":6,"argument_bytes":2,"reasoning_bytes":7,"other_text_bytes":6})
        );
    }
}
