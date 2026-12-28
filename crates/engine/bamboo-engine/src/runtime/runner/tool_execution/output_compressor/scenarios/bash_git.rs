//! Compression for git command output: `git status`, `git diff`, `git log`, etc.
//!
//! **Strategy:**
//! - `git status` clean → `"✅ Working tree clean"`
//! - `git status` dirty → compact summary: `"main | 3M 1? 1A"`
//! - `git diff` → keep diff stats + hunks, drop redundant context lines
//! - `git log` → cap entries, keep summary

use regex::Regex;
use std::sync::LazyLock;

use crate::runtime::runner::tool_execution::output_compressor::filters;
use crate::runtime::runner::tool_execution::output_compressor::CompressionResult;
use crate::runtime::runner::tool_execution::output_compressor::CompressionTier;

use super::bash::MIN_COMPRESS_LEN;
use super::bash::{self, BashOutput};

/// Max lines for compressed git diff output.
const MAX_DIFF_LINES: usize = 200;

/// Max lines for compressed git log output.
const MAX_LOG_LINES: usize = 100;

/// Matches: `On branch main` or `On branch feature/foo`
static GIT_BRANCH_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"On branch\s+(\S+)").expect("GIT_BRANCH_RE must compile"));

/// Matches: `nothing to commit, working tree clean`
static GIT_CLEAN_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"nothing to commit").expect("GIT_CLEAN_RE must compile"));

/// Matches git status short format: `M  src/main.rs` or `?? new_file.txt`
static GIT_STATUS_SHORT_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^\s*([MADRCU?! ]{1,2})\s+(.+)").expect("GIT_STATUS_SHORT_RE must compile")
});

/// Matches diff stat lines: ` src/main.rs | 42 +++---`
static DIFF_STAT_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\s+\S+.*\|\s+\d+").expect("DIFF_STAT_RE must compile"));

/// Matches diff summary: `3 files changed, 10 insertions(+), 5 deletions(-)`
static DIFF_SUMMARY_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\d+ files? changed").expect("DIFF_SUMMARY_RE must compile"));

/// Matches diff hunk header: `@@ -10,5 +10,7 @@ fn something`
static DIFF_HUNK_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^@@\s+[-+]\d+").expect("DIFF_HUNK_RE must compile"));

/// Matches diff file header: `diff --git a/file b/file`
static DIFF_FILE_HEADER_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^diff --git").expect("DIFF_FILE_HEADER_RE must compile"));

/// Matches git log commit line: `commit abc123...`
static LOG_COMMIT_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^commit [0-9a-f]{7,40}").expect("LOG_COMMIT_RE must compile"));

// ── Public Entry Point ─────────────────────────────────────────────────────

pub(crate) fn compress(raw_result: &str, _tier: CompressionTier) -> CompressionResult {
    bash::compress(raw_result, compress_plain_git_text, compress_json)
}

fn compress_json(output: BashOutput<'_>) -> CompressionResult {
    let command = output.original("command");
    let stdout = &output.stdout;
    // Prefer the command, then fall back to evidence in the output.
    type Handler = fn(&str) -> Option<String>;
    let handlers: [(bool, Handler); 3] = [
        (command.contains("git status"), compress_git_status),
        (command.contains("git diff"), compress_git_diff),
        (
            command.contains("git log") || command.contains("git show"),
            compress_git_log,
        ),
    ];
    for (_, handler) in handlers.into_iter().filter(|(enabled, _)| *enabled) {
        if let Some(summary) = handler(stdout) {
            return output.replace((summary, String::new()));
        }
    }
    if GIT_BRANCH_RE.is_match(stdout) && stdout.contains("Changes") {
        if let Some(summary) = compress_git_status(stdout) {
            return output.replace((summary, String::new()));
        }
    }
    if DIFF_FILE_HEADER_RE.is_match(stdout) {
        if let Some(summary) = compress_git_diff(stdout) {
            return output.replace((summary, String::new()));
        }
    }
    let (capped, was_capped) = filters::cap_lines(&output.combined(), MAX_DIFF_LINES);
    if !was_capped {
        return bash::unchanged(output.raw);
    }
    output.replace((capped, String::new()))
}

// ── Git Status ──────────────────────────────────────────────────────────────

fn compress_git_status(stdout: &str) -> Option<String> {
    let branch = GIT_BRANCH_RE
        .captures(stdout)
        .map(|c| c[1].to_string())
        .unwrap_or_else(|| "?".to_string());

    // Clean working tree
    if GIT_CLEAN_RE.is_match(stdout) {
        return Some(format!("✅ On branch {} — working tree clean", branch));
    }

    // Dirty: count file statuses
    let mut modified = 0u32;
    let mut added = 0u32;
    let mut deleted = 0u32;
    let mut untracked = 0u32;
    let mut renamed = 0u32;
    let mut files: Vec<String> = Vec::new();

    for line in stdout.lines() {
        if let Some(cap) = GIT_STATUS_SHORT_RE.captures(line) {
            let status = cap[1].trim();
            let file = &cap[2];

            match status {
                s if s.contains('M') => {
                    modified += 1;
                    files.push(format!("  M  {}", file));
                }
                s if s.contains('A') => {
                    added += 1;
                    files.push(format!("  A  {}", file));
                }
                s if s.contains('D') => {
                    deleted += 1;
                    files.push(format!("  D  {}", file));
                }
                s if s.contains('R') => {
                    renamed += 1;
                    files.push(format!("  R  {}", file));
                }
                s if s.contains('?') => {
                    untracked += 1;
                    files.push(format!("  ?  {}", file));
                }
                _ => {
                    files.push(format!("  {}  {}", status, file));
                }
            }
        }
    }

    // Build compact summary
    let mut summary = format!("On branch {}", branch);
    let mut parts = Vec::new();
    if modified > 0 {
        parts.push(format!("{}M", modified));
    }
    if added > 0 {
        parts.push(format!("{}A", added));
    }
    if deleted > 0 {
        parts.push(format!("{}D", deleted));
    }
    if renamed > 0 {
        parts.push(format!("{}R", renamed));
    }
    if untracked > 0 {
        parts.push(format!("{}?", untracked));
    }

    if !parts.is_empty() {
        summary.push_str(" | ");
        summary.push_str(&parts.join(" "));
    }
    summary.push('\n');

    // List files (capped)
    let total_files = files.len();
    if total_files <= 30 {
        for f in &files {
            summary.push_str(f);
            summary.push('\n');
        }
    } else {
        for f in &files[..15] {
            summary.push_str(f);
            summary.push('\n');
        }
        summary.push_str(&format!("  ... ({} more files)\n", total_files - 30));
        for f in &files[total_files - 15..] {
            summary.push_str(f);
            summary.push('\n');
        }
    }

    Some(summary)
}

// ── Git Diff ────────────────────────────────────────────────────────────────

fn compress_git_diff(stdout: &str) -> Option<String> {
    let lines: Vec<&str> = stdout.lines().collect();
    if lines.is_empty() {
        return None;
    }

    // If output has --stat format, keep it as-is (already compact)
    if DIFF_STAT_RE.is_match(lines.first().unwrap_or(&"")) || DIFF_SUMMARY_RE.is_match(stdout) {
        let (capped, was_capped) = filters::cap_lines(stdout, MAX_DIFF_LINES);
        if !was_capped && stdout.len() < MIN_COMPRESS_LEN {
            return None;
        }
        return Some(capped);
    }

    // Full diff: keep file headers, hunk headers, and +/- lines; reduce context
    let mut result = String::with_capacity(stdout.len() / 2);
    let mut context_count = 0u32;
    let max_context = 3u32; // Keep max 3 context lines around changes

    for line in &lines {
        if DIFF_FILE_HEADER_RE.is_match(line) {
            result.push_str(line);
            result.push('\n');
            context_count = 0;
            continue;
        }

        // Always keep: +++ / --- headers, hunk headers
        if line.starts_with("+++") || line.starts_with("---") || DIFF_HUNK_RE.is_match(line) {
            result.push_str(line);
            result.push('\n');
            context_count = 0;
            continue;
        }

        // Keep change lines
        if line.starts_with('+') || line.starts_with('-') {
            result.push_str(line);
            result.push('\n');
            context_count = 0;
            continue;
        }

        // Context lines: keep up to max_context
        if line.starts_with(' ') {
            context_count += 1;
            if context_count <= max_context {
                result.push_str(line);
                result.push('\n');
            } else if context_count == max_context + 1 {
                result.push_str("  ...\n");
            }
            continue;
        }

        // Summary lines (diff --stat at end)
        if DIFF_SUMMARY_RE.is_match(line) || DIFF_STAT_RE.is_match(line) {
            result.push_str(line);
            result.push('\n');
        }
    }

    let (capped, _) = filters::cap_lines(&result, MAX_DIFF_LINES);
    Some(capped)
}

// ── Git Log ─────────────────────────────────────────────────────────────────

fn compress_git_log(stdout: &str) -> Option<String> {
    let (capped, was_capped) = filters::cap_lines(stdout, MAX_LOG_LINES);

    if !was_capped {
        return None; // Already small enough
    }

    // Count commits
    let commit_count = stdout.lines().filter(|l| LOG_COMMIT_RE.is_match(l)).count();
    let shown = capped.lines().filter(|l| LOG_COMMIT_RE.is_match(l)).count();

    let mut result = capped;
    if commit_count > shown {
        result.push_str(&format!(
            "\n... (showing {} of {} commits)\n",
            shown, commit_count
        ));
    }

    Some(result)
}

// ── Helpers ─────────────────────────────────────────────────────────────────

fn compress_plain_git_text(text: &str) -> CompressionResult {
    let clean = filters::strip_ansi(text);
    bash::cap_text(text, &clean, MAX_DIFF_LINES)
}

// ── Tests ──────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::super::tests::make_bash_json;
    use super::*;

    fn pad(s: &str) -> String {
        format!("{}{}", s, "x".repeat(MIN_COMPRESS_LEN))
    }

    // ── git status ──

    #[test]
    fn git_status_clean() {
        let stdout = &pad("On branch main\nnothing to commit, working tree clean\n");
        let input = make_bash_json("git status", stdout, "", 0);
        let result = compress(&input, CompressionTier::Standard);
        assert!(result.was_compressed);
        assert!(result.compressed.contains("✅"));
        assert!(result.compressed.contains("main"));
        assert!(result.compressed.contains("clean"));
    }

    #[test]
    fn git_status_dirty() {
        let stdout = &pad("\
On branch feature/foo
Changes not staged for commit:
  (use \"git add <file>...\" to update what will be committed)

 M src/main.rs
 M src/lib.rs

Untracked files:
  (use \"git add <file>...\" to include in what will be committed)

?? new_file.txt

");
        let input = make_bash_json("git status", stdout, "", 0);
        let result = compress(&input, CompressionTier::Standard);
        assert!(result.was_compressed);
        assert!(result.compressed.contains("feature/foo"));
        // Should have compact counts
        assert!(result.compressed.contains("2M 1?"));
    }

    // ── git diff ──

    #[test]
    fn git_diff_stat() {
        let stdout = &pad("\
 src/main.rs | 10 ++++------
 src/lib.rs  |  5 ++---
 2 files changed, 6 insertions(+), 9 deletions(-)
");
        let input = make_bash_json("git diff --stat", stdout, "", 0);
        let result = compress(&input, CompressionTier::Standard);
        assert!(result.was_compressed);
        assert!(result.compressed.contains("files changed"));
    }

    #[test]
    fn git_diff_full_reduces_context() {
        let mut lines = vec![
            "diff --git a/src/main.rs b/src/main.rs".to_string(),
            "--- a/src/main.rs".to_string(),
            "+++ b/src/main.rs".to_string(),
            "@@ -1,20 +1,20 @@".to_string(),
        ];
        // Add 10 context lines, then a change, then 10 more context
        for i in 0..10 {
            lines.push(format!(" context line {}", i));
        }
        lines.push("+added line".to_string());
        lines.push("-removed line".to_string());
        for i in 0..10 {
            lines.push(format!(" more context {}", i));
        }

        let stdout = &pad(&lines.join("\n"));
        let input = make_bash_json("git diff", stdout, "", 0);
        let result = compress(&input, CompressionTier::Standard);
        assert!(result.was_compressed);
        // Should still contain the changes
        assert!(result.compressed.contains("+added line") || result.compressed.contains("added"));
    }

    // ── git log ──

    #[test]
    fn git_log_capped() {
        let mut log = String::new();
        for i in 0..50 {
            log.push_str(&format!(
                "commit {0:07x}{0:07x}{0:07x}{0:07x}{0:07x}{0:05x}\nAuthor: Test <test@test.com>\nDate:   Mon Jan 1 00:00:00 2024\n\n    commit message {1}\n\n",
                i, i
            ));
        }
        let stdout = &pad(&log);
        let input = make_bash_json("git log", stdout, "", 0);
        let result = compress(&input, CompressionTier::Standard);
        assert!(result.was_compressed);
    }

    // ── Fallback ──
}
