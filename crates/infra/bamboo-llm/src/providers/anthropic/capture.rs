use crate::types::LLMChunk;
use bamboo_domain::{
    ProviderFamily, ProviderProtocol, ProviderTranscriptAuthor, ProviderTranscriptGroup,
    ProviderTranscriptItem, ProviderTranscriptOrigin,
};
use serde_json::Value;
use std::collections::BTreeMap;

/// Per-response resource ceilings for the optional provider-native transcript
/// lane. The normalized token/tool stream is intentionally independent of
/// these budgets and continues when native capture is discarded.
///
/// Byte ceilings count retained UTF-8 bytes: a block's initial JSON plus later
/// string fragments. They are deliberately larger than an ordinary Anthropic
/// response while still placing a fixed upper bound on provider-controlled
/// capture state.
pub(super) const ANTHROPIC_NATIVE_CAPTURE_MAX_BLOCKS: usize = 128;
pub(super) const ANTHROPIC_NATIVE_CAPTURE_MAX_TEXT_BYTES_PER_BLOCK: usize = 1024 * 1024;
pub(super) const ANTHROPIC_NATIVE_CAPTURE_MAX_THINKING_BYTES_PER_BLOCK: usize = 1024 * 1024;
pub(super) const ANTHROPIC_NATIVE_CAPTURE_MAX_INPUT_JSON_BYTES_PER_BLOCK: usize = 1024 * 1024;
pub(super) const ANTHROPIC_NATIVE_CAPTURE_MAX_TOTAL_BYTES: usize = 8 * 1024 * 1024;

#[derive(Clone, Copy)]
enum Limit {
    BlockCount,
    TextBytes,
    ThinkingBytes,
    InputJsonBytes,
    TotalBytes,
}

impl Limit {
    const fn as_str(self) -> &'static str {
        match self {
            Self::BlockCount => "block_count",
            Self::TextBytes => "text_bytes",
            Self::ThinkingBytes => "thinking_bytes",
            Self::InputJsonBytes => "input_json_bytes",
            Self::TotalBytes => "total_bytes",
        }
    }

    fn check(self, observed_count: usize, observed_bytes: usize) -> Option<()> {
        let exceeded = match self {
            Self::BlockCount => observed_count > ANTHROPIC_NATIVE_CAPTURE_MAX_BLOCKS,
            Self::TextBytes => observed_bytes > ANTHROPIC_NATIVE_CAPTURE_MAX_TEXT_BYTES_PER_BLOCK,
            Self::ThinkingBytes => {
                observed_bytes > ANTHROPIC_NATIVE_CAPTURE_MAX_THINKING_BYTES_PER_BLOCK
            }
            Self::InputJsonBytes => {
                observed_bytes > ANTHROPIC_NATIVE_CAPTURE_MAX_INPUT_JSON_BYTES_PER_BLOCK
            }
            Self::TotalBytes => observed_bytes > ANTHROPIC_NATIVE_CAPTURE_MAX_TOTAL_BYTES,
        };
        if !exceeded {
            return Some(());
        }
        tracing::warn!(target: super::LOG_TARGET,
            metric = "anthropic_native_capture_limit_exceeded",
            limit_kind = self.as_str(),
            observed_count,
            observed_bytes,
            "Anthropic native transcript capture exceeded its resource budget"
        );

        None
    }
}

#[derive(Default)]
pub(super) struct NativeCapture {
    blocks: BTreeMap<usize, Block>,
    bytes: usize,
    invalid: bool,
}

struct Block {
    payload: Value,
    partial_input: Option<String>,
    closed: bool,
}

impl Block {
    fn kind(&self) -> Option<&str> {
        self.payload.get("type")?.as_str()
    }

    fn append(&mut self, delta: &Value, count: usize, bytes: &mut usize) -> Option<()> {
        let (field, fragment, limit) = match (self.kind()?, delta.get("type")?.as_str()?) {
            ("text", "text_delta") => ("text", delta.get("text")?, Some(Limit::TextBytes)),
            ("thinking", "thinking_delta") => (
                "thinking",
                delta.get("thinking").or_else(|| delta.get("text"))?,
                Some(Limit::ThinkingBytes),
            ),
            ("thinking", "signature_delta") => ("signature", delta.get("signature")?, None),
            ("server_tool_use" | "tool_use", "input_json_delta") => (
                "input",
                delta.get("partial_json")?,
                Some(Limit::InputJsonBytes),
            ),
            _ => return None,
        };
        let fragment = fragment.as_str()?;
        let current = if field == "input" {
            self.partial_input.get_or_insert_with(String::new)
        } else {
            let value = self
                .payload
                .as_object_mut()?
                .entry(field)
                .or_insert_with(|| Value::String(String::new()));
            let Value::String(current) = value else {
                return None;
            };
            current
        };
        if let Some(limit) = limit {
            limit.check(count, current.len().saturating_add(fragment.len()))?;
        }
        *bytes = bytes.saturating_add(fragment.len());
        Limit::TotalBytes.check(count, *bytes)?;
        current.push_str(fragment);
        Some(())
    }

    fn close(&mut self) -> Option<()> {
        if let Some(input) = self.partial_input.take() {
            let input: Value = serde_json::from_str(&input).ok()?;
            if !input.is_object() {
                return None;
            }
            self.payload["input"] = input;
        }
        self.closed = true;
        Some(())
    }
}

impl NativeCapture {
    pub(super) fn is_server_tool(&self, index: usize) -> bool {
        self.blocks.get(&index).and_then(Block::kind) == Some("server_tool_use")
    }

    pub(super) fn invalidate(&mut self) {
        self.invalid = true;
        self.blocks.clear();
        self.bytes = 0;
    }

    pub(super) fn observe(&mut self, event_type: &str, index: Option<usize>, value: &Value) {
        if !self.invalid
            && index
                .and_then(|index| self.apply(event_type, index, value))
                .is_none()
        {
            self.invalidate();
        }
    }

    fn apply(&mut self, event_type: &str, index: usize, value: &Value) -> Option<()> {
        if event_type == "content_block_start" {
            return self.start(index, value.get("content_block")?);
        }
        let count = self.blocks.len();
        let block = self.blocks.get_mut(&index).filter(|block| !block.closed)?;
        match event_type {
            "content_block_delta" => block.append(value.get("delta")?, count, &mut self.bytes),
            "content_block_stop" => block.close(),
            _ => None,
        }
    }

    fn start(&mut self, index: usize, payload: &Value) -> Option<()> {
        if self.blocks.contains_key(&index) {
            return None;
        }
        let count = self.blocks.len() + 1;
        Limit::BlockCount.check(count, self.bytes)?;
        let kind = payload.get("type")?.as_str()?;
        let limit = match kind {
            "text" => Some(Limit::TextBytes),
            "thinking" => Some(Limit::ThinkingBytes),
            "redacted_thinking" | "server_tool_use" | "tool_search_tool_result" | "tool_use" => {
                None
            }
            _ => return None,
        };
        if let Some(limit) = limit {
            let initial = payload
                .get(kind)
                .and_then(Value::as_str)
                .unwrap_or_default();
            limit.check(count, initial.len())?;
        }
        self.bytes = self
            .bytes
            .saturating_add(serde_json::to_vec(payload).ok()?.len());
        Limit::TotalBytes.check(count, self.bytes)?;
        self.blocks.insert(
            index,
            Block {
                payload: payload.clone(),
                partial_input: None,
                closed: false,
            },
        );
        Some(())
    }

    pub(super) fn take_items(&mut self) -> Vec<LLMChunk> {
        let Self {
            blocks, invalid, ..
        } = std::mem::take(self);
        if invalid
            || blocks.values().any(|block| !block.closed)
            || !blocks.values().any(|block| {
                matches!(
                    block.kind(),
                    Some("server_tool_use" | "tool_search_tool_result")
                )
            })
        {
            return Vec::new();
        }
        let mut items = Vec::with_capacity(blocks.len());
        for Block { payload, .. } in blocks.into_values() {
            let author = match payload.get("type").and_then(Value::as_str) {
                Some("tool_search_tool_result") => ProviderTranscriptAuthor::ToolResult,
                _ => ProviderTranscriptAuthor::Model,
            };
            let Ok(item) = ProviderTranscriptItem::try_from_payload(
                ProviderFamily::Anthropic,
                ProviderProtocol::AnthropicMessages2023_06_01,
                ProviderTranscriptOrigin::Provider,
                author,
                payload,
            ) else {
                tracing::warn!(target: super::LOG_TARGET, "Anthropic discovery transcript failed closed during validation");
                return Vec::new();
            };
            items.push(item);
        }
        if ProviderTranscriptGroup::validate_items(&items).is_err() {
            tracing::warn!(target: super::LOG_TARGET, "Anthropic discovery transcript failed closed during group validation");
            return Vec::new();
        }
        items
            .into_iter()
            .map(LLMChunk::ProviderTranscriptItem)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::super::fixtures::{redacted_thinking_block_with_exact_bytes, EVENT_CAPTURE_LOCK};
    use super::*;
    use serde_json::json;

    #[test]
    fn native_capture_enforces_exact_block_and_total_byte_boundaries() {
        let _limit_log_lock = EVENT_CAPTURE_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut capture = NativeCapture::default();
        let text = json!({"content_block":{"type":"text","text":""}});
        for index in 0..ANTHROPIC_NATIVE_CAPTURE_MAX_BLOCKS {
            capture.observe("content_block_start", Some(index), &text);
            capture.observe("content_block_stop", Some(index), &Value::Null);
        }
        assert!(!capture.invalid);
        assert_eq!(capture.blocks.len(), ANTHROPIC_NATIVE_CAPTURE_MAX_BLOCKS);
        capture.observe(
            "content_block_start",
            Some(ANTHROPIC_NATIVE_CAPTURE_MAX_BLOCKS),
            &text,
        );
        assert!(capture.invalid && capture.blocks.is_empty());
        capture.take_items();
        assert!(!capture.invalid);
        assert_eq!(capture.bytes, 0);

        for excess in [0, 1] {
            let mut capture = NativeCapture::default();
            let size = ANTHROPIC_NATIVE_CAPTURE_MAX_TOTAL_BYTES + excess;
            capture.observe(
                "content_block_start",
                Some(0),
                &json!({"content_block":redacted_thinking_block_with_exact_bytes(size)}),
            );
            assert_eq!(capture.invalid, excess > 0);
            assert_eq!(capture.bytes, if excess == 0 { size } else { 0 });
            assert_eq!(capture.blocks.is_empty(), excess > 0);
        }
    }
}
