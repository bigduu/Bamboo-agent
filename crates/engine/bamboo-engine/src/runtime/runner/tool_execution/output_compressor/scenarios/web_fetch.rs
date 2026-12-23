//! Compression for `WebFetch` tool output.
//!
//! **Strategy:**
//! - Strip navigation elements, footers, cookie banners, and other boilerplate.
//! - Collapse long sequences of blank lines.
//! - Cap total lines to avoid huge HTML pages consuming context.
//! - Strip repetitive link-list sections.

use regex::Regex;
use std::sync::LazyLock;

use crate::runtime::runner::tool_execution::output_compressor::filters;
use crate::runtime::runner::tool_execution::output_compressor::CompressionResult;
use crate::runtime::runner::tool_execution::output_compressor::CompressionTier;

/// Minimum result length (chars) before compression kicks in.
const MIN_COMPRESS_LEN: usize = 6_000;

/// Maximum lines in compressed output.
const MAX_LINES: usize = 300;

/// Maximum consecutive very-short lines (nav/menu noise) before collapsing.
const MAX_SHORT_LINE_RUN: usize = 10;

/// Lines shorter than this in a short-line-run are considered nav noise.
const SHORT_LINE_THRESHOLD: usize = 40;

/// Matches common web noise patterns (nav, footer, cookie, etc.)
static WEB_NOISE_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
    r"(?i)(?:cookie(?:s?\s+(?:policy|settings|preferences|notice))|privacy\s+policy|terms\s+(?:of\s+(?:use|service))|all\s+rights?\s+reserved|©\s*\d{4}|powered\s+by|sign\s+(?:in|up)\s+(?:with|to)|(?:follow|share|tweet|like)\s+(?:us|on)|loading\.{3}|skip\s+to\s+(?:main\s+)?content)"
).expect("web noise regex")
});

/// Matches breadcrumb-style navigation: `Home > Products > Widgets`
static BREADCRUMB_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?m)^(?:\w[\w\s]+\s*(?:>|›|»|/)\s*){2,}").expect("breadcrumb regex")
});

// ── Public Entry Point ─────────────────────────────────────────────────────

pub(crate) fn compress(raw_result: &str, tier: CompressionTier) -> CompressionResult {
    let _ = tier;
    if raw_result.len() < MIN_COMPRESS_LEN {
        return CompressionResult {
            compressed: raw_result.to_string(),
            was_compressed: false,
        };
    }

    // Stage 1: Strip web noise lines
    let stripped = strip_noise_lines(raw_result);

    // Stage 2: Collapse consecutive blank lines
    let collapsed = filters::collapse_blank_lines(&stripped);

    // Stage 3: Collapse long runs of short lines (nav menus)
    let nav_cleaned = collapse_short_line_runs(&collapsed);

    // Stage 4: Cap total lines
    let (capped, was_capped) = filters::cap_lines(&nav_cleaned, MAX_LINES);

    let was_compressed = was_capped
        || nav_cleaned.len() < collapsed.len()
        || collapsed.len() < stripped.len()
        || stripped.len() < raw_result.len();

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

// ── Noise Stripping ──────────────────────────────────────────────────────────

fn strip_noise_lines(text: &str) -> String {
    let mut result = String::with_capacity(text.len());
    let mut stripped_count = 0;

    for line in text.lines() {
        let trimmed = line.trim();

        // Skip empty lines (will be handled by blank line collapse)
        if trimmed.is_empty() {
            result.push('\n');
            continue;
        }

        // Skip common web noise
        if WEB_NOISE_RE.is_match(trimmed) {
            stripped_count += 1;
            continue;
        }

        // Skip pure breadcrumbs
        if BREADCRUMB_RE.is_match(trimmed) {
            stripped_count += 1;
            continue;
        }

        result.push_str(line);
        result.push('\n');
    }

    if stripped_count > 0 {
        result.push_str(&format!(
            "\n[{} web noise/navigation lines stripped]\n",
            stripped_count
        ));
    }

    result
}

// ── Short Line Run Collapse ──────────────────────────────────────────────────

/// Collapse long runs of very short lines (typical of navigation menus)
/// into a single summary line.
fn collapse_short_line_runs(text: &str) -> String {
    let lines: Vec<&str> = text.lines().collect();
    let mut result = String::with_capacity(text.len());
    let mut short_run_start: Option<usize> = None;
    let mut i = 0;

    while i < lines.len() {
        let trimmed = lines[i].trim();
        let is_short = !trimmed.is_empty() && trimmed.len() < SHORT_LINE_THRESHOLD;

        if is_short {
            if short_run_start.is_none() {
                short_run_start = Some(i);
            }
            i += 1;
            continue;
        }

        // End of short run
        if let Some(start) = short_run_start {
            let run_len = i - start;
            if run_len > MAX_SHORT_LINE_RUN {
                // Keep first 3 lines
                for line in &lines[start..start.saturating_add(3).min(i)] {
                    result.push_str(line);
                    result.push('\n');
                }
                result.push_str(&format!(
                    "  ... ({} short navigation/menu lines collapsed)\n",
                    run_len - 3
                ));
            } else {
                for line in &lines[start..i] {
                    result.push_str(line);
                    result.push('\n');
                }
            }
            short_run_start = None;
        }

        result.push_str(lines[i]);
        result.push('\n');
        i += 1;
    }

    // Handle trailing short run
    if let Some(start) = short_run_start {
        let run_len = lines.len() - start;
        if run_len > MAX_SHORT_LINE_RUN {
            for line in &lines[start..start.saturating_add(3).min(lines.len())] {
                result.push_str(line);
                result.push('\n');
            }
            result.push_str(&format!(
                "  ... ({} short navigation/menu lines collapsed)\n",
                run_len - 3
            ));
        } else {
            for line in &lines[start..] {
                result.push_str(line);
                result.push('\n');
            }
        }
    }

    result
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    fn pad(s: &str) -> String {
        let needed = MIN_COMPRESS_LEN.saturating_sub(s.len()) + 100;
        format!("{}{}", s, "\n".repeat(needed))
    }

    #[test]
    fn navigation_collapses_only_above_the_limit() {
        let content =
            "This is the actual important documentation content that spans a much longer line.\n";
        for count in [5, MAX_SHORT_LINE_RUN, MAX_SHORT_LINE_RUN + 1, 20] {
            let menu: String = (0..count).map(|i| format!("Item {i}\n")).collect();
            let result = compress(&pad(&format!("{menu}{content}")), CompressionTier::Standard);
            assert!(result.compressed.ends_with(content));
            if count <= MAX_SHORT_LINE_RUN {
                assert_eq!(result.compressed, format!("{menu}{content}"));
            } else {
                assert!(result.compressed.starts_with("Item 0\nItem 1\nItem 2\n"));
                assert!(result.compressed.contains(&format!(
                    "{} short navigation/menu lines collapsed",
                    count - 3
                )));
            }
        }
    }

    #[test]
    fn web_noise_is_removed_without_losing_surrounding_content() {
        let noise = [
            "Home > Documentation > API Reference > Authentication",
            "Cookie Policy - We use cookies to improve your experience.",
            "© 2024 All Rights Reserved.",
            "Terms of Service agreement",
            "Products › Security › OAuth2 Setup Guide",
        ];
        let input = format!(
            "API endpoint documentation\n{}\nCritical error handling guide\n{}\nTroubleshooting\n",
            noise[..2].join("\n"),
            noise[2..].join("\n")
        );
        let result = compress(&pad(&input), CompressionTier::Standard);
        assert!(result.was_compressed);
        assert!(result.compressed.starts_with(
            "API endpoint documentation\nCritical error handling guide\nTroubleshooting\n"
        ));
        assert!(result.compressed.contains("5 web noise"));
        for line in noise {
            assert!(!result.compressed.contains(line));
        }
    }

    #[test]
    fn only_noise_lines() {
        let input = "Cookie Policy - We use cookies\n".repeat(200);
        let result = compress(&input, CompressionTier::Standard);
        assert!(result.was_compressed);
        assert!(!result.compressed.contains("Cookie Policy"));
        assert!(result.compressed.contains("200 web noise"));
    }

    #[test]
    fn preserves_markdown_and_unicode_while_collapsing_blank_lines() {
        let markdown = "# API Documentation\n\n## Authentication\n\nUse Bearer tokens for authentication.\n\n```bash\ncurl -H \"Authorization: Bearer TOKEN\" https://api.example.com\n```";
        let unicode = "日本語のコンテンツ\n中文内容\n한국어 콘텐츠\nEmoji: 🎉🚀";
        let input = pad(&format!("{markdown}\n\n\n\n\n{unicode}"));
        let result = compress(&input, CompressionTier::Standard);
        assert!(result.was_compressed);
        assert_eq!(result.compressed, format!("{markdown}\n\n\n{unicode}\n"));
    }
}
