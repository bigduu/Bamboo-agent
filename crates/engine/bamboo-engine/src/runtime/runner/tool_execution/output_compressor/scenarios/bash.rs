//! The Bash scenarios differ in what they keep. Envelope handling is shared.

use super::super::{filters, CompressionResult};
use serde_json::Value;

/// The threshold is the byte length of the complete, unmodified result.
pub(super) const MIN_COMPRESS_LEN: usize = 1500;
pub(super) type Streams = (String, String);

pub(super) struct BashOutput<'a> {
    pub(super) raw: &'a str,
    parsed: Value,
    pub(super) stdout: String,
    pub(super) stderr: String,
}

pub(super) fn unchanged(raw: &str) -> CompressionResult {
    CompressionResult {
        compressed: raw.to_owned(),
        was_compressed: false,
    }
}

pub(super) fn compress(
    raw: &str,
    plain: fn(&str) -> CompressionResult,
    handle: fn(BashOutput<'_>) -> CompressionResult,
) -> CompressionResult {
    if raw.len() < MIN_COMPRESS_LEN {
        return unchanged(raw);
    }
    let Ok(parsed) = serde_json::from_str::<Value>(raw) else {
        return plain(raw);
    };
    handle(BashOutput {
        raw,
        stdout: filters::strip_ansi(field(&parsed, "stdout")),
        stderr: filters::strip_ansi(field(&parsed, "stderr")),
        parsed,
    })
}

fn field<'a>(parsed: &'a Value, name: &str) -> &'a str {
    parsed.get(name).and_then(Value::as_str).unwrap_or_default()
}

impl BashOutput<'_> {
    pub(super) fn original(&self, name: &str) -> &str {
        field(&self.parsed, name)
    }

    pub(super) fn exit_code(&self) -> i64 {
        self.parsed
            .get("exit_code")
            .and_then(Value::as_i64)
            .unwrap_or(-1)
    }

    pub(super) fn combined(&self) -> String {
        format!("{}\n{}", self.stdout, self.stderr)
    }

    pub(super) fn replace(self, streams: Streams) -> CompressionResult {
        self.replace_with(streams, |out, _| out.to_owned())
    }

    // Move the streams into the existing map. Extra metadata and key order survive.
    pub(super) fn replace_with(
        mut self,
        (stdout, stderr): Streams,
        on_error: impl FnOnce(&str, &str) -> String,
    ) -> CompressionResult {
        if let Some(map) = self.parsed.as_object_mut() {
            map.insert("stdout".into(), Value::String(stdout));
            map.insert("stderr".into(), Value::String(stderr));
        }
        let compressed = serde_json::to_string(&self.parsed)
            .unwrap_or_else(|_| on_error(self.original("stdout"), self.original("stderr")));
        CompressionResult {
            compressed,
            was_compressed: true,
        }
    }
}

pub(super) fn cap_text(raw: &str, clean: &str, max_lines: usize) -> CompressionResult {
    let (capped, lines) = filters::cap_lines(clean, max_lines);
    let (compressed, bytes) = filters::cap_bytes(&capped, filters::DEFAULT_MAX_BYTES);
    CompressionResult {
        was_compressed: lines || bytes || compressed.len() != raw.len(),
        compressed,
    }
}
