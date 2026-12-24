//! Low-level text filters shared by all scenario compressors.

use regex::Regex;
use std::sync::LazyLock;

// ── ANSI Strip ──────────────────────────────────────────────────────────────

/// Matches ANSI escape sequences: CSI (ESC [ … m) and OSC (ESC ] … ST).
static ANSI_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(\x1b\[[0-9;]*[A-Za-z]|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)|\x1b[()][A-B012])")
        .expect("ANSI regex must compile")
});

/// Strip all ANSI escape sequences from the input string.
pub(crate) fn strip_ansi(input: &str) -> String {
    ANSI_RE.replace_all(input, "").into_owned()
}

// ── Line Capping ────────────────────────────────────────────────────────────

/// Default maximum number of output lines before truncation.
pub(crate) const DEFAULT_MAX_LINES: usize = 200;

/// Cap the number of lines, keeping the first `head` and last `tail` lines
/// when the total exceeds `max_lines`.
///
/// Returns `(capped_text, was_capped)`.
pub(crate) fn cap_lines(input: &str, max_lines: usize) -> (String, bool) {
    let lines: Vec<&str> = input.lines().collect();
    if lines.len() <= max_lines {
        return (input.to_string(), false);
    }

    let head = max_lines / 2;
    let tail = max_lines - head;
    let omitted = lines.len() - head - tail;

    let mut result = String::with_capacity(input.len() / 2);
    for line in &lines[..head] {
        result.push_str(line);
        result.push('\n');
    }
    result.push_str(&format!("\n... ({omitted} lines omitted) ...\n\n"));
    for (i, line) in lines[lines.len() - tail..].iter().enumerate() {
        result.push_str(line);
        if i < tail - 1 {
            result.push('\n');
        }
    }

    (result, true)
}

// ── Byte Capping ────────────────────────────────────────────────────────────

/// Default maximum byte size before truncation.
pub(crate) const DEFAULT_MAX_BYTES: usize = 64 * 1024; // 64 KB

/// Cap the byte length of the output, keeping a head portion and a tail
/// portion with an omission marker in between.
///
/// Returns `(capped_text, was_capped)`.
pub(crate) fn cap_bytes(input: &str, max_bytes: usize) -> (String, bool) {
    if input.len() <= max_bytes {
        return (input.to_string(), false);
    }

    let marker = "\n... (output truncated) ...\n";
    let usable = max_bytes.saturating_sub(marker.len());
    let head_bytes = usable / 2;
    let tail_bytes = usable - head_bytes;

    // Find char-boundary-safe split points.
    let head_end = char_boundary_floor(input, head_bytes);
    let tail_start = char_boundary_ceil(input, input.len() - tail_bytes);

    let mut result = String::with_capacity(max_bytes + 64);
    result.push_str(&input[..head_end]);
    result.push_str(marker);
    result.push_str(&input[tail_start..]);

    (result, true)
}

/// Find the largest index ≤ `pos` that is a valid char boundary.
fn char_boundary_floor(s: &str, pos: usize) -> usize {
    let mut idx = pos.min(s.len());
    while idx > 0 && !s.is_char_boundary(idx) {
        idx -= 1;
    }
    idx
}

/// Find the smallest index ≥ `pos` that is a valid char boundary.
fn char_boundary_ceil(s: &str, pos: usize) -> usize {
    let mut idx = pos.min(s.len());
    while idx < s.len() && !s.is_char_boundary(idx) {
        idx += 1;
    }
    idx
}

// ── Consecutive Blank Line Collapse ─────────────────────────────────────────

/// Collapse runs of 3+ consecutive blank lines into a single blank line.
pub(crate) fn collapse_blank_lines(input: &str) -> String {
    let mut result = String::with_capacity(input.len());
    let mut blank_run = 0u32;

    for line in input.lines() {
        if line.trim().is_empty() {
            blank_run += 1;
            if blank_run <= 2 {
                result.push('\n');
            }
        } else {
            blank_run = 0;
            result.push_str(line);
            result.push('\n');
        }
    }

    // Remove trailing whitespace
    let trimmed = result.trim_end().len();
    result.truncate(trimmed);
    if !result.is_empty() {
        result.push('\n');
    }

    result
}

// ── Duplicate Line Collapse ──────────────────────────────────────────────────

/// Collapse runs of identical consecutive lines into a single instance with a count.
///
/// When `window` or more identical lines appear consecutively, only the first
/// occurrence is kept and a count annotation is added.
pub(crate) fn collapse_duplicate_lines(input: &str, window: usize) -> String {
    if window < 2 {
        return input.to_string();
    }

    let lines: Vec<&str> = input.lines().collect();
    let mut result = String::with_capacity(input.len());
    let mut i = 0;

    while i < lines.len() {
        let current = lines[i];
        let mut run_len = 1;

        while i + run_len < lines.len() && lines[i + run_len] == current {
            run_len += 1;
        }

        if run_len >= window {
            result.push_str(current);
            result.push('\n');
            if run_len > 1 {
                result.push_str(&format!(
                    "  ... ({} identical lines collapsed)\n",
                    run_len - 1
                ));
            }
            i += run_len;
        } else {
            result.push_str(current);
            result.push('\n');
            i += 1;
        }
    }

    result
}

// ── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strip_ansi_keeps_visible_text() {
        for (input, expected) in [
            ("", ""),
            ("plain text", "plain text"),
            (
                "\x1b[31mERROR\x1b[0m: something failed",
                "ERROR: something failed",
            ),
            ("\x1b[1m\x1b[32mPASSED\x1b[0m", "PASSED"),
            (
                "\x1b[38;5;196mred\x1b[0m \x1b[48;2;0;128;0mgreen bg\x1b[0m",
                "red green bg",
            ),
            (
                "\x1b[1;32;40mbold green on black\x1b[0m normal",
                "bold green on black normal",
            ),
        ] {
            assert_eq!(strip_ansi(input), expected, "{input:?}");
        }
    }

    #[test]
    fn caps_preserve_inputs_up_to_and_including_the_limit() {
        for input in ["", "line1\nline2\nline3\n", "中文\n🔥"] {
            for extra in [0, 1] {
                assert_eq!(
                    cap_lines(input, input.lines().count() + extra),
                    (input.to_owned(), false)
                );
                assert_eq!(
                    cap_bytes(input, input.len() + extra),
                    (input.to_owned(), false)
                );
            }
        }
    }

    #[test]
    fn cap_lines_over_limit() {
        let input = (0..20).map(|i| format!("line {i}\n")).collect::<String>();
        let (result, capped) = cap_lines(&input, 6);
        assert!(capped);
        assert_eq!(
            result,
            "line 0\nline 1\nline 2\n\n... (14 lines omitted) ...\n\nline 17\nline 18\nline 19"
        );
    }

    #[test]
    fn cap_bytes_preserves_both_ends_within_budget() {
        for (body, limit) in [("a".repeat(1000), 200), ("🔥".repeat(100), 100)] {
            let (result, capped) = cap_bytes(&format!("head{body}tail"), limit);
            assert!(capped);
            assert!(result.len() <= limit);
            assert!(result.starts_with("head") && result.ends_with("tail"));
            assert!(result.contains("output truncated"));
        }
    }

    #[test]
    fn collapse_blank_lines_limits_runs_to_two() {
        for input in ["a\nb\nc\n", "a\n\nb\n", "a\n\n\nb\n"] {
            assert_eq!(collapse_blank_lines(input), input);
        }
        assert_eq!(collapse_blank_lines("a\n\n\n\n\nb\n"), "a\n\n\nb\n");
    }

    #[test]
    fn duplicate_filter_preserves_short_runs_and_disabled_windows() {
        for (input, window) in [
            ("", 3),
            ("hello\n", 3),
            ("a\na\nb\n", 3),
            ("a\nb\nc\n", 2),
            ("a\na\n", 1),
        ] {
            assert_eq!(collapse_duplicate_lines(input, window), input);
        }
    }

    #[test]
    fn duplicate_filter_counts_each_run_including_the_last() {
        let input = format!("x\nx\nx\ny\n{}", "    at foo::bar\n".repeat(50));
        assert_eq!(collapse_duplicate_lines(&input, 3),
            "x\n  ... (2 identical lines collapsed)\ny\n    at foo::bar\n  ... (49 identical lines collapsed)\n");
    }
}
