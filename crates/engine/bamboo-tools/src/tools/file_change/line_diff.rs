use super::{CONTEXT_LINES, MAX_DIFF_CHARS, MAX_DIFF_LINES};
use imara_diff::{Algorithm, Diff, InternedInput};
use serde_json::{json, Value};
use std::ops::Range;
use std::path::Path;

// Bound the extra token table even for files containing millions of short
// lines. Outside this window keep the original conservative span.
const MAX_DIFF_TOKENS: usize = 128 * 1024;

#[derive(Debug, PartialEq)]
struct Change {
    old: Range<usize>,
    new: Range<usize>,
}

fn changes(old: &[&str], new: &[&str]) -> Vec<Change> {
    let prefix = old.iter().zip(new).take_while(|(a, b)| a == b).count();
    let suffix = old[prefix..]
        .iter()
        .rev()
        .zip(new[prefix..].iter().rev())
        .take_while(|(a, b)| a == b)
        .count();
    let old = &old[prefix..old.len() - suffix];
    let new = &new[prefix..new.len() - suffix];
    if old.is_empty() && new.is_empty() {
        return Vec::new();
    }
    if old.is_empty() || new.is_empty() || old.len() + new.len() > MAX_DIFF_TOKENS {
        return vec![Change {
            old: prefix..prefix + old.len(),
            new: prefix..prefix + new.len(),
        }];
    }

    // Use the existing line semantics (LF/CRLF equivalent, final newline
    // reported separately). Myers keeps common lines between distant edits.
    let mut input = InternedInput::default();
    input.update_before(old.iter().copied());
    input.update_after(new.iter().copied());
    let at = |range: Range<u32>| prefix + range.start as usize..prefix + range.end as usize;
    Diff::compute(Algorithm::Myers, &input)
        .hunks()
        .map(|hunk| Change {
            old: at(hunk.before),
            new: at(hunk.after),
        })
        .collect()
}

pub(crate) struct LineDiff<'a> {
    old: Vec<&'a str>,
    new: Vec<&'a str>,
    old_newline: bool,
    new_newline: bool,
    changes: Vec<Change>,
}

impl<'a> LineDiff<'a> {
    pub(crate) fn new(before: &'a str, after: &'a str) -> Self {
        let old: Vec<_> = before.lines().collect();
        let new: Vec<_> = after.lines().collect();
        let changes = changes(&old, &new);
        Self {
            old,
            new,
            changes,
            old_newline: before.ends_with('\n'),
            new_newline: after.ends_with('\n'),
        }
    }

    pub(crate) fn used_span_fallback(&self) -> bool {
        matches!(self.changes.as_slice(), [change] if !change.old.is_empty()
            && !change.new.is_empty() && change.old.len() + change.new.len() > MAX_DIFF_TOKENS)
    }

    pub(crate) fn touched_lines(&self) -> usize {
        self.changes
            .iter()
            .map(|change| change.old.len() + change.new.len())
            .sum()
    }

    pub(crate) fn payload(
        self,
        operation: &str,
        path: &Path,
        message: String,
        checkpoint: Value,
    ) -> Value {
        let label = bamboo_config::paths::path_to_display_string(path);
        json!({
            "operation": operation,
            "message": message,
            "file_path": label,
            "workspace": super::workspace_for_file(path),
            "checkpoint": checkpoint,
            "diff": self.unified(&label)
        })
    }

    pub(super) fn unified(&self, label: &str) -> Value {
        let mut out = Preview::default();
        out.push("--- a/", label);
        out.push("+++ b/", label);
        if self.changes.is_empty() {
            out.push("", "@@ -1,0 +1,0 @@");
        }
        // Overlapping context belongs to one hunk. Count context in the
        // header ranges, never in the number of modified lines.
        for group in self
            .changes
            .chunk_by(|a, b| b.old.start - a.old.end <= 2 * CONTEXT_LINES)
        {
            let first = &group[0];
            let last = &group[group.len() - 1];
            let leading = CONTEXT_LINES.min(first.old.start);
            let trailing = CONTEXT_LINES.min(self.old.len() - last.old.end);
            let old = first.old.start - leading..last.old.end + trailing;
            let new = first.new.start - leading..last.new.end + trailing;
            out.push(
                "",
                &format!(
                    "@@ -{},{} +{},{} @@",
                    old.start + 1,
                    old.len(),
                    new.start + 1,
                    new.len()
                ),
            );
            let mut pos = old.start;
            for change in group {
                out.lines(" ", &self.old[pos..change.old.start]);
                out.lines("-", &self.old[change.old.clone()]);
                out.lines("+", &self.new[change.new.clone()]);
                pos = change.old.end;
            }
            out.lines(" ", &self.old[pos..old.end]);
        }
        if self.old_newline != self.new_newline {
            if self.old_newline {
                out.push("-", "[old had trailing newline]");
                out.push("+", "[new missing trailing newline]");
            } else {
                out.push("-", "[old missing trailing newline]");
                out.push("+", "[new has trailing newline]");
            }
        }
        let added: usize = self.changes.iter().map(|c| c.new.len()).sum();
        let removed: usize = self.changes.iter().map(|c| c.old.len()).sum();
        let (unified, truncated) = out.finish();
        json!({
            "format": "unified", "unified": unified,
            "old_line_count": self.old.len(), "new_line_count": self.new.len(),
            "added_lines": added, "removed_lines": removed,
            "old_trailing_newline": self.old_newline,
            "new_trailing_newline": self.new_newline,
            "truncated": truncated
        })
    }
}

// Limit retained bytes while rendering. Continue counting omitted lines so
// the truncation message and numeric totals describe the entire edit.
#[derive(Default)]
struct Preview {
    text: String,
    lines: usize,
    clipped: bool,
}

impl Preview {
    fn lines(&mut self, prefix: &str, lines: &[&str]) {
        for line in lines {
            self.push(prefix, line);
        }
    }

    fn push(&mut self, prefix: &str, line: &str) {
        self.lines += 1;
        if self.lines > MAX_DIFF_LINES || self.clipped {
            return;
        }
        let separator = if self.lines == 1 { "" } else { "\n" };
        for part in [separator, prefix, line] {
            let remaining = MAX_DIFF_CHARS - self.text.len();
            if part.len() > remaining {
                self.text
                    .push_str(&part[..part.floor_char_boundary(remaining)]);
                self.clipped = true;
                return;
            }
            self.text.push_str(part);
        }
    }

    fn finish(mut self) -> (String, bool) {
        if self.clipped {
            self.text
                .push_str("\n... diff truncated (content too long)");
        } else if self.lines > MAX_DIFF_LINES {
            self.text.push_str(&format!(
                "\n... diff truncated ({} more lines)",
                self.lines - MAX_DIFF_LINES
            ));
        }
        (self.text, self.clipped || self.lines > MAX_DIFF_LINES)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distant_insert_and_delete_use_independent_hunk_coordinates() {
        let common = "a\nb\nc\nd\ne\nf\ng\nh\n";
        let before = format!("head\n{common}remove\ntail\n");
        let after = format!("head\ninsert\n{common}tail\n");
        let diff = LineDiff::new(&before, &after);
        assert_eq!(diff.touched_lines(), 2);
        let receipt = diff.unified("demo");
        assert_eq!(receipt["added_lines"], 1);
        assert_eq!(receipt["removed_lines"], 1);
        assert_eq!(
            receipt["unified"],
            concat!(
                "--- a/demo\n+++ b/demo\n",
                "@@ -1,4 +1,5 @@\n head\n+insert\n a\n b\n c\n",
                "@@ -7,5 +8,4 @@\n f\n g\n h\n-remove\n tail"
            )
        );
    }

    #[test]
    fn gaps_do_not_increase_scope() {
        for distance in [0, 6, 40, 60, 100, 1000] {
            let gap = "gap\n".repeat(distance);
            let before = format!("first\n{gap}last\n");
            let after = format!("start\n{gap}end\n");
            assert_eq!(LineDiff::new(&before, &after).touched_lines(), 4);
        }
    }

    #[test]
    fn touching_context_is_shown_once_but_never_charged() {
        let before = "x\n1\n2\n3\n4\n5\n6\ny\n";
        let after = "a\n1\n2\n3\n4\n5\n6\nb\n";
        let diff = LineDiff::new(before, after);
        assert_eq!(diff.touched_lines(), 4);
        assert_eq!(
            diff.unified("x")["unified"],
            "--- a/x\n+++ b/x\n@@ -1,8 +1,8 @@\n-x\n+a\n 1\n 2\n 3\n 4\n 5\n 6\n-y\n+b"
        );
    }

    #[test]
    fn repeated_lines_preserve_all_unchanged_gaps() {
        // Reconstruct every short pair from just the reported replacements.
        let samples: Vec<Vec<_>> = (1u32..64)
            .map(|bits| {
                (0..bits.ilog2())
                    .map(|n| if bits & (1 << n) == 0 { "x" } else { "y" })
                    .collect()
            })
            .collect();
        for old in &samples {
            for new in &samples {
                let mut restored = old.clone();
                for change in changes(old, new).into_iter().rev() {
                    restored.splice(change.old, new[change.new].iter().copied());
                }
                assert_eq!(restored, *new);
            }
        }
    }

    #[test]
    fn receipt_limits_do_not_reduce_scope_counts_or_split_utf8() {
        let many = "x\n".repeat(MAX_DIFF_LINES);
        let result = LineDiff::new("", &many).unified("x");
        assert_eq!(result["added_lines"], MAX_DIFF_LINES);
        assert_eq!(result["truncated"], true);
        assert!(result["unified"]
            .as_str()
            .unwrap()
            .ends_with("(5 more lines)"));
        let long = "汉".repeat(MAX_DIFF_CHARS);
        let result = LineDiff::new(&long, "").unified("x");
        assert_eq!(result["removed_lines"], 1);
        assert_eq!(result["truncated"], true);
        let text = result["unified"].as_str().unwrap();
        assert!(text.ends_with("(content too long)") && text.len() < MAX_DIFF_CHARS + 64);
    }

    #[test]
    fn very_large_unmatched_windows_stay_conservative() {
        let gap = "x\n".repeat(MAX_DIFF_TOKENS / 2);
        let before = format!("a\n{gap}a\n");
        let after = format!("b\n{gap}b\n");
        let diff = LineDiff::new(&before, &after);
        assert!(diff.used_span_fallback());
        assert_eq!(diff.touched_lines(), MAX_DIFF_TOKENS + 4);
        // Equal edges never consume the token budget.
        assert_eq!(
            LineDiff::new(&before, &format!("a\n{gap}b\n")).touched_lines(),
            2
        );
    }
}
