//! Request-local check for live, quoted context after wire overrides and
//! masking. Only a fixed heading and expected digests enter the checker.
//! Neither the prompt nor a provider-supplied identity is retained.
use super::CompletionDiagnostics;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::sync::{Arc, Mutex};

pub(super) struct PromptLines {
    heading: &'static str,
    expected: Vec<[u8; 32]>,
    visible: Mutex<Vec<bool>>,
}

impl std::fmt::Debug for PromptLines {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PromptLines(..)")
    }
}

impl CompletionDiagnostics {
    pub fn with_prompt_lines(mut self, heading: &'static str, lines: &str) -> Self {
        self.prompt_lines = Some(Arc::new(PromptLines {
            heading,
            expected: lines
                .lines()
                .map(|line| Sha256::digest(line).into())
                .collect(),
            visible: Mutex::default(),
        }));
        self
    }

    pub fn visible_prompt_lines(&self) -> Vec<bool> {
        self.prompt_lines
            .as_ref()
            .and_then(|check| check.visible.lock().ok().map(|v| v.clone()))
            .unwrap_or_default()
    }

    pub(crate) fn observe_prompt_lines(&self, rows: &Value) {
        let Some(check) = &self.prompt_lines else {
            return;
        };
        // A fresh lowering (e.g. endpoint fallback) replaces the previous
        // result. Unknown shapes and ambiguous repeated headings fail closed.
        let mut matches = None;
        let mut inspect = |text: &str| {
            for (offset, heading) in text.match_indices(check.heading) {
                let tail = &text[offset + heading.len()..];
                matches = Some(if matches.is_some() {
                    Vec::new()
                } else {
                    tail.lines()
                        .zip(&check.expected)
                        .map(|(line, expected)| {
                            line.strip_prefix("> ")
                                .is_some_and(|line| Sha256::digest(line).as_slice() == expected)
                        })
                        .collect()
                });
            }
        };
        for row in rows
            .as_array()
            .into_iter()
            .flatten()
            .filter(|row| row["role"] == "user")
        {
            let content = row.get("content").unwrap_or(&row["parts"]);
            if let Some(text) = content.as_str() {
                inspect(text);
            } else if let Some(parts) = content.as_array() {
                for text in parts.iter().filter_map(|part| part["text"].as_str()) {
                    inspect(text);
                }
            }
        }
        if let Ok(mut visible) = check.visible.lock() {
            *visible = matches.unwrap_or_default();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn final_wire_only_counts_matching_lines_in_the_current_user_context() {
        let d = CompletionDiagnostics::default().with_prompt_lines("Live\n", "original\nsecond\n");
        let text = "Live\n> original\n> second\n";
        d.observe_prompt_lines(&json!([{"role":"user","content":text}]));
        assert_eq!(d.visible_prompt_lines(), [true, true]);
        d.observe_prompt_lines(
            &json!([{"role":"user","content":[{"text":"Live\n> masked\n> second\n"}]}]),
        );
        assert_eq!(d.visible_prompt_lines(), [false, true]);
        d.observe_prompt_lines(&json!([{"role":"user","parts":[{"text":text}]}]));
        assert_eq!(d.visible_prompt_lines(), [true, true]);
        d.observe_prompt_lines(&json!([{"role":"assistant","content":text}]));
        assert!(d.visible_prompt_lines().is_empty());
        d.observe_prompt_lines(
            &json!([{"role":"user","content":text},{"role":"user","content":text}]),
        );
        assert!(d.visible_prompt_lines().is_empty());
    }
}
