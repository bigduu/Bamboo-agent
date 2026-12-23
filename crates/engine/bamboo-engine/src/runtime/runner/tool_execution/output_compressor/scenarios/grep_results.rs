//! Compression for `Grep` tool output.
//!
//! **Strategy:**
//! - Cap total matches to avoid overwhelming context with grep results.
//! - Collapse duplicate file paths when many matches in the same file.
//! - Preserve enough context for the LLM to understand where matches are.

use regex::Regex;
use std::sync::LazyLock;

use crate::runtime::runner::tool_execution::output_compressor::filters;
use crate::runtime::runner::tool_execution::output_compressor::CompressionResult;
use crate::runtime::runner::tool_execution::output_compressor::CompressionTier;

/// Minimum result length (chars) before compression kicks in.
const MIN_COMPRESS_LEN: usize = 4_000;

/// Maximum lines in compressed grep output.
const MAX_LINES: usize = 200;

/// Maximum matches per file before summarizing.
const MAX_MATCHES_PER_FILE: usize = 15;

/// Matches grep output with file path: `path/to/file.rs:42:matched text`
/// or `path/to/file.rs-42-context line`
static GREP_FILE_LINE_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^(\S+?)[:]\d+[:-]").expect("grep file line regex"));

/// Extracts the line number from grep output: `path/to/file.rs:42:matched`
static GREP_LINE_NUM_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\S+?[:](\d+)[:-]").expect("grep line number regex"));

// ── Public Entry Point ─────────────────────────────────────────────────────

pub(crate) fn compress(raw_result: &str, tier: CompressionTier) -> CompressionResult {
    let _ = tier;
    if raw_result.len() < MIN_COMPRESS_LEN {
        return CompressionResult {
            compressed: raw_result.to_string(),
            was_compressed: false,
        };
    }

    let compressed = compress_grep_output(raw_result);
    let (capped, was_capped) = filters::cap_lines(&compressed, MAX_LINES);

    let was_compressed = was_capped || compressed.len() < raw_result.len();

    if !was_compressed {
        return CompressionResult {
            compressed: raw_result.to_string(),
            was_compressed: false,
        };
    }

    CompressionResult {
        compressed: capped,
        was_compressed: true,
    }
}

// ── Grep Output Compression ──────────────────────────────────────────────────

fn compress_grep_output(text: &str) -> String {
    let lines: Vec<&str> = text.lines().collect();
    let mut result = String::with_capacity(text.len());

    let mut current_file: Option<String> = None;
    let mut file_match_count: usize = 0;
    let mut hidden_count: usize = 0;
    let mut hidden_first_line: Option<usize> = None;
    let mut hidden_last_line: Option<usize> = None;

    let flush_hidden =
        |result: &mut String, count: usize, first: Option<usize>, last: Option<usize>| {
            let range_hint = match (first, last) {
                (Some(f), Some(l)) if f != l => format!(" at lines {}-{}", f, l),
                (Some(f), _) => format!(" at line {}", f),
                _ => String::new(),
            };
            result.push_str(&format!(
                "  ... ({} more matches hidden{})\n",
                count, range_hint
            ));
        };

    for line in &lines {
        // Try to extract file path from the line
        if let Some(cap) = GREP_FILE_LINE_RE.captures(line) {
            let file = cap
                .get(1)
                .map(|m| m.as_str().to_string())
                .unwrap_or_default();

            if Some(&file) != current_file.as_ref() {
                // Flush hidden count for previous file
                if hidden_count > 0 {
                    flush_hidden(
                        &mut result,
                        hidden_count,
                        hidden_first_line,
                        hidden_last_line,
                    );
                    hidden_count = 0;
                    hidden_first_line = None;
                    hidden_last_line = None;
                }
                current_file = Some(file);
                file_match_count = 0;
            }

            file_match_count += 1;

            if file_match_count <= MAX_MATCHES_PER_FILE {
                result.push_str(line);
                result.push('\n');
            } else {
                hidden_count += 1;
                let line_num = GREP_LINE_NUM_RE
                    .captures(line)
                    .and_then(|c| c.get(1))
                    .and_then(|m| m.as_str().parse::<usize>().ok());
                if hidden_first_line.is_none() {
                    hidden_first_line = line_num;
                }
                hidden_last_line = line_num;
            }
        } else {
            // Non-match lines (e.g., context separators `--`)
            if hidden_count > 0 {
                flush_hidden(
                    &mut result,
                    hidden_count,
                    hidden_first_line,
                    hidden_last_line,
                );
                hidden_count = 0;
                hidden_first_line = None;
                hidden_last_line = None;
            }
            result.push_str(line);
            result.push('\n');
        }
    }

    // Final flush
    if hidden_count > 0 {
        flush_hidden(
            &mut result,
            hidden_count,
            hidden_first_line,
            hidden_last_line,
        );
    }

    result
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn per_file_caps_keep_independent_ranges_and_context() {
        let mut input = String::new();
        for (name, count) in [("a", 30), ("b", 20)] {
            for i in 0..count {
                input.push_str(&format!("src/{name}.rs:{i}:match {}\n", "x".repeat(80)));
            }
        }
        input.push_str("--\nsrc/b.rs-20-context line\n");
        let result = compress(&input, CompressionTier::Standard);
        assert!(result.was_compressed);
        let text = result.compressed;
        for name in ["a", "b"] {
            assert_eq!(text.matches(&format!("src/{name}.rs:")).count(), 15);
            assert!(text.contains(&format!("src/{name}.rs:0:")));
            assert!(text.contains(&format!("src/{name}.rs:14:")));
        }
        assert!(text.contains("15 more matches hidden at lines 15-29)\nsrc/b.rs:0:"));
        assert!(
            text.ends_with("5 more matches hidden at lines 15-19)\n--\nsrc/b.rs-20-context line\n")
        );
    }

    // ── Edge cases ──

    #[test]
    fn hidden_matches_single_line_range() {
        let input = format!("src/file.rs:50:match {}\n", "x".repeat(250)).repeat(16);
        let result = compress(&input, CompressionTier::Standard);
        assert!(result.was_compressed);
        assert!(result
            .compressed
            .ends_with("1 more matches hidden at line 50)\n"));
    }
}
