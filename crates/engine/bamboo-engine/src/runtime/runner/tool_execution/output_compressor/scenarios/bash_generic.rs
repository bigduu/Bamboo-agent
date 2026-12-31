//! Generic Bash output compression: ANSI strip + blank-line collapse + line/byte cap.
//!
//! Applied to any Bash command that doesn't match a more specific scenario.

mod json_rows;

#[cfg(test)]
mod json_rows_tests;

use super::filters;
use super::CompressionResult;

use super::bash::MIN_COMPRESS_LEN;
use super::bash::{self, BashOutput};

/// Max lines for stdout in generic mode.
const MAX_STDOUT_LINES: usize = 200;

/// Max lines for stderr in generic mode.
const MAX_STDERR_LINES: usize = 80;

pub(crate) fn compress(raw_result: &str) -> CompressionResult {
    bash::compress(raw_result, compress_plain_text, compress_json)
}

pub(super) fn compress_json(output: BashOutput<'_>) -> CompressionResult {
    let stdout = output.original("stdout");
    // Only stdout is eligible for structured rows. Preserve the original
    // spelling and multiplicity of scalar values when that path succeeds.
    let table = (stdout.len() >= MIN_COMPRESS_LEN)
        .then(|| json_rows::compact(stdout))
        .flatten();
    let stdout = compress_stream(stdout, &output.stdout, table, MAX_STDOUT_LINES);
    let stderr = compress_stream(
        output.original("stderr"),
        &output.stderr,
        None,
        MAX_STDERR_LINES,
    );
    if !stdout.was_compressed && !stderr.was_compressed {
        return CompressionResult::unchanged(output.raw);
    }
    let raw = output.raw;
    output.replace_with((stdout.compressed, stderr.compressed), |_, _| {
        raw.to_owned()
    })
}

fn compress_plain_text(text: &str) -> CompressionResult {
    compress_stream(text, &filters::strip_ansi(text), None, MAX_STDOUT_LINES)
}

fn compress_stream(
    raw: &str,
    clean: &str,
    table: Option<String>,
    lines: usize,
) -> CompressionResult {
    let collapsed = filters::collapse_blank_lines(clean);
    let deduped = table.unwrap_or_else(|| filters::collapse_duplicate_lines(&collapsed, 3));
    let mut result = bash::cap_text(raw, &deduped, lines);
    result.was_compressed |= deduped.len() != collapsed.len();
    result
}

// ── Tests ──────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::super::tests::make_bash_json;
    use super::*;

    fn compressed(stdout: &str, stderr: &str, code: i64) -> serde_json::Value {
        let input = make_bash_json("ls -la", stdout, stderr, code);
        let result = compress(&input);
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
        let plain = compress(&text);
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
