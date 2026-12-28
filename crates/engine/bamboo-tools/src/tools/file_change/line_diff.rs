use super::{CONTEXT_LINES, MAX_DIFF_CHARS, MAX_DIFF_LINES};
use serde_json::{json, Value};
use std::ops::Range;
use std::path::Path;

// Search beyond both Edit limits, but never keep an unbounded edit graph.
// A large rewrite can still use the original span for a conservative preview.
const MAX_DISTANCE: usize = 128;
const COMPARISON_BUDGET: usize = 64 * 1024 * 1024;

#[derive(Debug, PartialEq)]
struct Change {
    old: Range<usize>,
    new: Range<usize>,
}

fn changes(old: &[&str], new: &[&str]) -> (Vec<Change>, bool) {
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
        return (Vec::new(), false);
    }
    let two_sided = !old.is_empty() && !new.is_empty();
    if two_sided && old.len().abs_diff(new.len()) <= MAX_DISTANCE {
        if let Some(exact) = shortest_changes(old, new, prefix, COMPARISON_BUDGET) {
            return (exact, false);
        }
    }
    (
        vec![Change {
            old: prefix..prefix + old.len(),
            new: prefix..prefix + new.len(),
        }],
        two_sided,
    )
}

// A path ends after the matching lines following one insertion or deletion.
#[derive(Clone, Copy)]
struct Step {
    old: usize,
    new: usize,
    parent: usize,
    inserted: bool,
}

// Bounded Myers search. Common edges have already been stripped, so the
// zero-edit path ends at (0, 0). On each diagonal keep only the furthest
// path. Unlike frequency-based pruning this also preserves repeated lines.
fn shortest_changes(
    old: &[&str],
    new: &[&str],
    prefix: usize,
    mut budget: usize,
) -> Option<Vec<Change>> {
    let mut paths = vec![Step {
        old: 0,
        new: 0,
        parent: 0,
        inserted: false,
    }];
    let mut frontier = vec![Some(0usize)];
    for distance in 1..=MAX_DISTANCE {
        let mut next = vec![None; distance + 1];
        // At a fixed distance, the insertion count identifies a diagonal.
        for (adds, slot) in next.iter_mut().enumerate() {
            let delete = frontier
                .get(adds)
                .copied()
                .flatten()
                .filter(|&i| paths[i].old < old.len());
            let insert = adds
                .checked_sub(1)
                .and_then(|a| frontier[a])
                .filter(|&i| paths[i].new < new.len());
            let (parent, inserted) = match (delete, insert) {
                (Some(d), Some(i)) if paths[i].old > paths[d].old => (i, true),
                (Some(d), _) => (d, false),
                (None, Some(i)) => (i, true),
                (None, None) => continue,
            };
            let mut x = paths[parent].old + usize::from(!inserted);
            let mut y = paths[parent].new + usize::from(inserted);
            while x < old.len() && y < new.len() {
                // Charge for each visited line and for bytes we may compare.
                // Even millions of empty lines consume the work budget.
                budget = budget.checked_sub(16 + old[x].len().min(new[y].len()))?;
                if old[x] != new[y] {
                    break;
                }
                x += 1;
                y += 1;
            }
            *slot = Some(paths.len());
            paths.push(Step {
                old: x,
                new: y,
                parent,
                inserted,
            });
            if x == old.len() && y == new.len() {
                return Some(backtrack(&paths, prefix));
            }
        }
        frontier = next;
    }
    None
}

fn backtrack(paths: &[Step], prefix: usize) -> Vec<Change> {
    let mut index = paths.len() - 1;
    let mut result: Vec<Change> = Vec::new();
    while index != 0 {
        let step = paths[index];
        index = step.parent;
        let x = prefix + paths[index].old;
        let y = prefix + paths[index].new;
        let old_end = x + usize::from(!step.inserted);
        let new_end = y + usize::from(step.inserted);
        // Consecutive edits with no equal line between form one change.
        match result.last_mut() {
            Some(last) if last.old.start == old_end && last.new.start == new_end => {
                last.old.start = x;
                last.new.start = y;
            }
            _ => result.push(Change {
                old: x..old_end,
                new: y..new_end,
            }),
        }
    }
    result.reverse();
    result
}

pub(crate) struct LineDiff<'a> {
    old: Vec<&'a str>,
    new: Vec<&'a str>,
    old_newline: bool,
    new_newline: bool,
    changes: Vec<Change>,
    conservative: bool,
}

impl<'a> LineDiff<'a> {
    pub(crate) fn new(before: &'a str, after: &'a str) -> Self {
        let old: Vec<_> = before.lines().collect();
        let new: Vec<_> = after.lines().collect();
        let (changes, conservative) = changes(&old, &new);
        Self {
            old,
            new,
            changes,
            conservative,
            old_newline: before.ends_with('\n'),
            new_newline: after.ends_with('\n'),
        }
    }

    pub(crate) fn used_span_fallback(&self) -> bool {
        self.conservative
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
                let (diff, fallback) = changes(old, new);
                assert!(!fallback);
                // Independent insert/delete distance via dynamic programming.
                let mut costs: Vec<usize> = (0..=new.len()).collect();
                for a in old {
                    let mut diagonal = costs[0];
                    costs[0] += 1;
                    for (i, b) in new.iter().enumerate() {
                        let cost = if a == b {
                            diagonal
                        } else {
                            1 + costs[i].min(costs[i + 1])
                        };
                        diagonal = std::mem::replace(&mut costs[i + 1], cost);
                    }
                }
                assert_eq!(
                    diff.iter()
                        .map(|c| c.old.len() + c.new.len())
                        .sum::<usize>(),
                    costs[new.len()]
                );
                for change in diff.into_iter().rev() {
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
    fn comparison_work_and_edit_distance_are_bounded() {
        assert!(shortest_changes(&["a", "b"], &["c", "d"], 0, 0).is_none());
        let before = "old\n".repeat(MAX_DISTANCE / 2 + 1);
        let after = "new\n".repeat(MAX_DISTANCE / 2 + 1);
        let diff = LineDiff::new(&before, &after);
        assert!(diff.used_span_fallback());
        assert_eq!(diff.touched_lines(), MAX_DISTANCE + 2);
    }

    #[test]
    fn long_repeated_gap_is_free_at_the_patch_limit() {
        let gap = "x\n".repeat(65_530);
        for rows in [30, 31] {
            let old = "old\n".repeat(rows);
            let before = format!("{old}{gap}{old}");
            let after = before.replace("old", "new");
            let diff = LineDiff::new(&before, &after);
            assert!(!diff.used_span_fallback());
            assert_eq!(diff.touched_lines(), 4 * rows);
        }
    }
}
