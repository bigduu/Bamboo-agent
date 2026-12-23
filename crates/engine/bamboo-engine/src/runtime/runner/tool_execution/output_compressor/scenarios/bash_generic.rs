//! Generic Bash output compression: ANSI strip + blank-line collapse + line/byte cap.
//!
//! Applied to any Bash command that doesn't match a more specific scenario.

mod json_rows;

#[cfg(test)]
mod json_rows_tests;

use crate::runtime::runner::tool_execution::output_compressor::filters;
use crate::runtime::runner::tool_execution::output_compressor::CompressionResult;
use crate::runtime::runner::tool_execution::output_compressor::CompressionTier;

/// Minimum result length (chars) before compression kicks in.
const MIN_COMPRESS_LEN: usize = 1500;

/// Max lines for stdout in generic mode.
const MAX_STDOUT_LINES: usize = 200;

/// Max lines for stderr in generic mode.
const MAX_STDERR_LINES: usize = 80;

pub(crate) fn compress(raw_result: &str, tier: CompressionTier) -> CompressionResult {
    let _ = tier;
    if raw_result.len() < MIN_COMPRESS_LEN {
        return CompressionResult {
            compressed: raw_result.to_string(),
            was_compressed: false,
        };
    }

    // Parse the Bash JSON envelope
    let parsed: serde_json::Value = match serde_json::from_str(raw_result) {
        Ok(v) => v,
        Err(_) => {
            // Not valid JSON — apply text-level compression
            return compress_plain_text(raw_result);
        }
    };

    let stdout = parsed.get("stdout").and_then(|v| v.as_str()).unwrap_or("");
    let stderr = parsed.get("stderr").and_then(|v| v.as_str()).unwrap_or("");

    // Stage 1: Strip ANSI
    let clean_stdout = filters::strip_ansi(stdout);
    let clean_stderr = filters::strip_ansi(stderr);

    // Stage 2: Collapse blank lines
    let collapsed_stdout = filters::collapse_blank_lines(&clean_stdout);
    let collapsed_stderr = filters::collapse_blank_lines(&clean_stderr);

    // JSON rows retain their scalar spelling and multiplicity. Only the text
    // fallback collapses duplicate lines (stack frames, repeated log lines).
    let tabular_stdout = (stdout.len() >= MIN_COMPRESS_LEN)
        .then(|| json_rows::compact(stdout))
        .flatten();
    let deduped_stdout =
        tabular_stdout.unwrap_or_else(|| filters::collapse_duplicate_lines(&collapsed_stdout, 3));
    let deduped_stderr = filters::collapse_duplicate_lines(&collapsed_stderr, 3);

    // Stage 3: Cap lines
    let (capped_stdout, stdout_capped) = filters::cap_lines(&deduped_stdout, MAX_STDOUT_LINES);
    let (capped_stderr, stderr_capped) = filters::cap_lines(&deduped_stderr, MAX_STDERR_LINES);

    // Stage 4: Cap bytes (safety net for extremely long lines)
    let (final_stdout, stdout_byte_capped) =
        filters::cap_bytes(&capped_stdout, filters::DEFAULT_MAX_BYTES);
    let (final_stderr, stderr_byte_capped) =
        filters::cap_bytes(&capped_stderr, filters::DEFAULT_MAX_BYTES);

    let any_change = stdout_capped
        || stderr_capped
        || stdout_byte_capped
        || stderr_byte_capped
        || deduped_stdout.len() != collapsed_stdout.len()
        || deduped_stderr.len() != collapsed_stderr.len()
        || final_stdout.len() != stdout.len()
        || final_stderr.len() != stderr.len();

    if !any_change {
        return CompressionResult {
            compressed: raw_result.to_string(),
            was_compressed: false,
        };
    }

    // Rebuild JSON with compressed fields
    let mut obj = parsed.clone();
    if let Some(map) = obj.as_object_mut() {
        map.insert(
            "stdout".to_string(),
            serde_json::Value::String(final_stdout),
        );
        map.insert(
            "stderr".to_string(),
            serde_json::Value::String(final_stderr),
        );
    }

    let compressed = serde_json::to_string(&obj).unwrap_or_else(|_| raw_result.to_string());

    CompressionResult {
        compressed,
        was_compressed: true,
    }
}

/// Fallback for non-JSON Bash-like output (e.g. from BashOutput).
fn compress_plain_text(text: &str) -> CompressionResult {
    let clean = filters::strip_ansi(text);
    let collapsed = filters::collapse_blank_lines(&clean);
    let deduped = filters::collapse_duplicate_lines(&collapsed, 3);
    let (capped, line_capped) = filters::cap_lines(&deduped, MAX_STDOUT_LINES);
    let (final_text, byte_capped) = filters::cap_bytes(&capped, filters::DEFAULT_MAX_BYTES);

    let any_change = line_capped
        || byte_capped
        || deduped.len() != collapsed.len()
        || final_text.len() != text.len();

    CompressionResult {
        compressed: final_text,
        was_compressed: any_change,
    }
}

// ── Tests ──────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::super::tests::make_bash_json;
    use super::*;

    fn compressed(stdout: &str, stderr: &str, code: i64) -> serde_json::Value {
        let input = make_bash_json("ls -la", stdout, stderr, code);
        let result = compress(&input, CompressionTier::Standard);
        assert!(result.was_compressed);
        let parsed: serde_json::Value = serde_json::from_str(&result.compressed).unwrap();
        assert_eq!(parsed["exit_code"], code);
        parsed
    }

    #[test]
    fn cleans_both_streams_and_plain_text() {
        let frames = "    at foo::bar::baz (src/lib.rs:42)\n".repeat(100);
        let text = format!("\x1b[32mstart\x1b[0m\n\n\n\n\n{frames}end\n");
        let json = compressed(&text, &text, 0);
        let plain = compress(&text, CompressionTier::Standard);
        assert!(plain.was_compressed);
        for output in [
            json["stdout"].as_str().unwrap(),
            json["stderr"].as_str().unwrap(),
            &plain.compressed,
        ] {
            assert!(output.starts_with("start\n\n\n    at foo"));
            assert!(output.trim_end().ends_with("end"));
            assert!(!output.contains("\x1b["));
            assert!(output.contains("identical lines collapsed"));
        }
    }

    #[test]
    fn caps_streams_independently_on_success_and_failure() {
        let lines = |label: &str, count: usize| {
            (0..count)
                .map(|i| format!("{label} line {i}\n"))
                .collect::<String>()
        };
        for (out, err, code) in [(500, 0, 0), (1, 200, 0), (300, 0, 1), (300, 200, 0)] {
            let json = compressed(&lines("out", out), &lines("err", err), code);
            for (key, label, count, limit) in [
                ("stdout", "out", out, MAX_STDOUT_LINES),
                ("stderr", "err", err, MAX_STDERR_LINES),
            ] {
                let text = json[key].as_str().unwrap();
                if count <= limit {
                    assert_eq!(text, lines(label, count));
                } else {
                    assert!(text.starts_with(&format!("{label} line 0\n")));
                    assert!(text.ends_with(&format!("{label} line {}", count - 1)));
                    assert!(text.contains(&format!("{} lines omitted", count - limit)));
                    assert!(text.lines().count() <= limit + 5);
                }
            }
        }
    }

    #[test]
    fn byte_cap_safety() {
        let json = compressed(&"x".repeat(100_000), "", 0);
        let stdout = json["stdout"].as_str().unwrap();
        assert!(stdout.contains("output truncated"));
        assert!(stdout.len() <= filters::DEFAULT_MAX_BYTES);
    }
}
