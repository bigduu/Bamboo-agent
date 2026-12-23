pub mod presets;

use bamboo_domain::poison::PoisonRecover;
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{OnceLock, RwLock};

/// Match type for keyword masking
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
#[derive(Default)]
pub enum MatchType {
    /// Exact string match (substring search)
    #[default]
    Exact,
    /// Regex pattern match
    Regex,
}

/// A single keyword masking entry
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct KeywordEntry {
    /// The pattern to match (string for exact, regex pattern for regex)
    pub pattern: String,
    /// Type of matching: exact or regex
    #[serde(default)]
    pub match_type: MatchType,
    /// Whether this entry is enabled
    #[serde(default = "default_true")]
    pub enabled: bool,
}

fn default_true() -> bool {
    true
}

impl KeywordEntry {
    /// Create a new exact match keyword entry
    pub fn exact(pattern: impl Into<String>) -> Self {
        Self {
            pattern: pattern.into(),
            match_type: MatchType::Exact,
            enabled: true,
        }
    }

    /// Create a new regex match keyword entry
    pub fn regex(pattern: impl Into<String>) -> Self {
        Self {
            pattern: pattern.into(),
            match_type: MatchType::Regex,
            enabled: true,
        }
    }

    /// Validate the regex pattern if this is a regex entry
    pub fn validate(&self) -> Result<(), String> {
        if self.match_type == MatchType::Regex {
            // Parse errors include the full private rule. The caller supplies
            // its index, which is enough to locate the invalid entry.
            regex::Regex::new(&self.pattern).map_err(|_| "Invalid regex pattern".to_owned())?;
        }
        Ok(())
    }
}

/// Configuration for global keyword masking
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
pub struct KeywordMaskingConfig {
    /// List of keyword masking entries
    #[serde(default)]
    pub entries: Vec<KeywordEntry>,
    /// Absent on legacy configurations. Upgrading preserves the manual list
    /// and enables no additional detectors until the owner selects them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub presets_v2: Option<presets::Presets>,
}

/// Process-wide cache of compiled keyword-masking regexes, keyed by pattern.
///
/// `Some(re)` = a pattern compiled exactly once and reused on every call;
/// `None` = a pattern that failed to compile (cached so the failing compile is
/// never retried and the entry is skipped, matching the previous per-call
/// `Regex::new(...).ok()` behavior). This sits on the outbound request hot path
/// — [`KeywordMaskingConfig::apply_masking`] is invoked once per text value of
/// every serialized request body — so patterns are compiled once, not per call.
static REGEX_CACHE: OnceLock<RwLock<HashMap<String, Option<Regex>>>> = OnceLock::new();

fn regex_cache() -> &'static RwLock<HashMap<String, Option<Regex>>> {
    REGEX_CACHE.get_or_init(|| RwLock::new(HashMap::new()))
}

/// Result of an owner-requested dry run. Contains sample text, so never log it.
pub struct KeywordMaskingPreview {
    /// Sample after applying the enabled entries in order.
    pub text: String,
    /// Total substitutions, including matches against earlier replacements.
    pub replacements: usize,
}

/// Dry-run errors contain neither the sample nor the rule.
#[derive(Debug, PartialEq, Eq)]
pub enum MaskingPreviewError {
    /// An enabled regular expression could not be compiled.
    InvalidRule,
    /// The sample or an intermediate replacement exceeds the dry-run budget.
    TooLarge,
}

const MASK: &str = "[MASKED]";

impl KeywordMaskingPreview {
    fn replace(
        &mut self,
        entry: &KeywordEntry,
        regex: Option<&Regex>,
        limit: usize,
    ) -> Result<(), MaskingPreviewError> {
        let original = self.text.as_str();
        let (updated, count) = match entry.match_type {
            MatchType::Exact => replace_matches(
                original,
                original
                    .match_indices(&entry.pattern)
                    .map(|(start, matched)| start..start + matched.len()),
                limit,
            )?,
            MatchType::Regex => {
                let regex = regex.ok_or(MaskingPreviewError::InvalidRule)?;
                replace_matches(
                    original,
                    regex.find_iter(original).map(|m| m.range()),
                    limit,
                )?
            }
        };
        if let Some(updated) = updated {
            self.text = updated;
            self.replacements += count;
        }
        Ok(())
    }
}

/// Bound expansion during iteration, including empty matches and rules that
/// match the replacement itself. Never truncate a preview into a false result.
fn replace_matches(
    text: &str,
    matches: impl Iterator<Item = std::ops::Range<usize>>,
    limit: usize,
) -> Result<(Option<String>, usize), MaskingPreviewError> {
    let mut result = String::new();
    let mut end = 0;
    let mut count = 0;
    for range in matches {
        let unchanged = &text[end..range.start];
        if result.len() + unchanged.len() + MASK.len() > limit {
            return Err(MaskingPreviewError::TooLarge);
        }
        result.push_str(unchanged);
        result.push_str(MASK);
        end = range.end;
        count += 1;
    }
    if count == 0 {
        return Ok((None, 0));
    }
    if result.len() + text.len() - end > limit {
        return Err(MaskingPreviewError::TooLarge);
    }
    result.push_str(&text[end..]);
    Ok((Some(result), count))
}

impl KeywordMaskingConfig {
    pub fn active(&self) -> bool {
        self.entries.iter().any(|entry| entry.enabled)
            || self
                .presets_v2
                .as_ref()
                .is_some_and(|p| p.strict || !p.actions.is_empty())
    }

    /// Evaluate one sample without persisting draft patterns in the wire cache.
    /// The same substitution code runs for each eligible provider text value.
    pub fn preview_masking(
        &self,
        text: &str,
    ) -> Result<KeywordMaskingPreview, MaskingPreviewError> {
        if text.len() > 4096 {
            return Err(MaskingPreviewError::TooLarge);
        }
        self.bounded_masking(text, 16 * 1024)
    }

    /// Evaluate draft rules on intermediate text without populating the wire
    /// regex cache. The caller has already bounded the original sample.
    pub fn bounded_masking(
        &self,
        text: &str,
        limit: usize,
    ) -> Result<KeywordMaskingPreview, MaskingPreviewError> {
        if text.len() > limit {
            return Err(MaskingPreviewError::TooLarge);
        }
        let mut result = KeywordMaskingPreview {
            text: text.to_owned(),
            replacements: 0,
        };
        for entry in self.entries.iter().filter(|entry| entry.enabled) {
            let regex = match entry.match_type {
                MatchType::Exact => None,
                MatchType::Regex => {
                    Some(Regex::new(&entry.pattern).map_err(|_| MaskingPreviewError::InvalidRule)?)
                }
            };
            result.replace(entry, regex.as_ref(), limit)?;
        }
        Ok(result)
    }

    /// Create a new empty config
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a new keyword entry
    pub fn add_entry(&mut self, entry: KeywordEntry) {
        self.entries.push(entry);
    }

    /// Validate all regex entries
    pub fn validate(&self) -> Result<(), Vec<(usize, String)>> {
        let mut errors = Vec::new();
        for (idx, entry) in self.entries.iter().enumerate() {
            if let Err(e) = entry.validate() {
                errors.push((idx, e));
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }

    /// Apply masking to text.
    ///
    /// Regex patterns are compiled once (process-wide, see [`REGEX_CACHE`]) and
    /// reused across calls instead of being recompiled on every invocation. Invalid
    /// regex patterns are handled exactly as before: silently skipped (cached as
    /// `None` so the failing compile is never retried), so such an entry applies no
    /// masking rather than panicking.
    pub fn apply_masking(&self, text: &str) -> String {
        self.legacy_wire_masking(text).text
    }

    pub fn legacy_wire_masking(&self, text: &str) -> KeywordMaskingPreview {
        self.cached_masking(text, usize::MAX, false)
            .expect("unbounded legacy masking skips invalid rules")
    }

    /// Bound an active policy without recompiling its regular expressions on
    /// every wire value. Draft patterns must use preview_masking instead.
    pub fn bounded_wire_masking(
        &self,
        text: &str,
        limit: usize,
    ) -> Result<KeywordMaskingPreview, MaskingPreviewError> {
        self.cached_masking(text, limit, true)
    }

    fn cache_rules(&self) {
        let cache = regex_cache();

        // Ensure every enabled regex pattern is compiled exactly once and cached.
        // Collect misses under a shared read lock; only take the exclusive write
        // lock when there is something new to compile, so the steady-state hot path
        // never blocks other threads.
        {
            let missing: Vec<&str> = {
                let read = cache.read().recover_poison();
                self.entries
                    .iter()
                    .filter(|entry| {
                        entry.enabled
                            && entry.match_type == MatchType::Regex
                            && !read.contains_key(&entry.pattern)
                    })
                    .map(|entry| entry.pattern.as_str())
                    .collect()
            };
            if !missing.is_empty() {
                let mut write = cache.write().recover_poison();
                for pattern in missing {
                    write
                        .entry(pattern.to_string())
                        .or_insert_with(|| Regex::new(pattern).ok());
                }
            }
        }
    }

    /// Original input spans for optional reversible masking. Ordered replacement
    /// remains authoritative: callers must compare the rendered result and keep
    /// the one-way result for ambiguous or chained substitutions.
    pub fn original_mask_ranges(&self, text: &str) -> Option<Vec<std::ops::Range<usize>>> {
        self.cache_rules();
        let read = regex_cache().read().recover_poison();
        let mut ranges = Vec::new();
        for entry in self.entries.iter().filter(|e| e.enabled) {
            let mut add = |range: std::ops::Range<usize>| {
                if range.is_empty() || ranges.len() >= 4096 {
                    return None;
                }
                ranges.push(range);
                Some(())
            };
            match entry.match_type {
                MatchType::Exact => {
                    for (at, matched) in text.match_indices(&entry.pattern) {
                        add(at..at + matched.len())?;
                    }
                }
                MatchType::Regex => {
                    for m in read.get(&entry.pattern)?.as_ref()?.find_iter(text) {
                        add(m.range())?;
                    }
                }
            }
        }
        ranges.sort_unstable_by_key(|r| (r.start, r.end));
        ranges.dedup();
        (!ranges.windows(2).any(|pair| pair[0].end > pair[1].start)).then_some(ranges)
    }

    fn cached_masking(
        &self,
        text: &str,
        limit: usize,
        reject_invalid: bool,
    ) -> Result<KeywordMaskingPreview, MaskingPreviewError> {
        let mut result = KeywordMaskingPreview {
            text: text.to_owned(),
            replacements: 0,
        };
        if self.entries.is_empty() {
            return Ok(result);
        }

        self.cache_rules();
        let cache = regex_cache();
        // Apply masking, reusing the cached compiled regexes. Regex entries that
        // failed to compile are stored as `None` and fall through (no masking),
        // matching the previous per-call `if let Ok(regex) = ...` behavior.
        let read = cache.read().recover_poison();
        for entry in &self.entries {
            if !entry.enabled {
                continue;
            }

            let regex = match entry.match_type {
                MatchType::Exact => None,
                MatchType::Regex => {
                    let Some(regex) = read.get(&entry.pattern).and_then(Option::as_ref) else {
                        if reject_invalid {
                            return Err(MaskingPreviewError::InvalidRule);
                        }
                        continue;
                    };
                    Some(regex)
                }
            };
            result.replace(entry, regex, limit)?;
        }

        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preview_agrees_with_wire_for_ordered_unicode_and_zero_width_matches() {
        for (pattern, text) in [
            (r"\p{Han}+", "demo 青熊示例!"),
            (r"\b", "a é 中文"),
            ("", "青x"),
            ("[a-z]*", "aébc"),
        ] {
            let config = KeywordMaskingConfig {
                presets_v2: None,
                entries: vec![
                    KeywordEntry::regex(pattern),
                    KeywordEntry::exact("[MASKED]!"),
                ],
            };
            let preview = config.preview_masking(text).unwrap();
            let expected = Regex::new(pattern)
                .unwrap()
                .replace_all(text, MASK)
                .replace("[MASKED]!", MASK);
            assert_eq!(preview.text, expected);
            assert_eq!(config.apply_masking(text), expected);
        }
        let config = KeywordMaskingConfig {
            presets_v2: None,
            entries: vec![KeywordEntry::exact(""), KeywordEntry::exact("MASKED")],
        };
        let preview = config.preview_masking("青x").unwrap();
        assert_eq!(preview.replacements, 6);
        assert_eq!(
            preview.text,
            "青x".replace("", MASK).replace("MASKED", MASK)
        );
    }

    #[test]
    fn preview_never_caches_drafts_or_returns_partial_results() {
        let pattern = "preview-only-synthetic-[0-9]+";
        let mut config = KeywordMaskingConfig {
            presets_v2: None,
            entries: vec![KeywordEntry::regex(pattern)],
        };
        assert_eq!(
            config
                .preview_masking("preview-only-synthetic-123")
                .unwrap()
                .text,
            MASK
        );
        assert!(!regex_cache().read().recover_poison().contains_key(pattern));
        config.add_entry(KeywordEntry::regex("[private-invalid-marker"));
        assert_eq!(
            config.validate().unwrap_err(),
            vec![(1, "Invalid regex pattern".to_owned())]
        );
        assert!(matches!(
            config.preview_masking("x"),
            Err(MaskingPreviewError::InvalidRule)
        ));
        config.entries[1].enabled = false;
        assert!(config.preview_masking("x").is_ok());
        assert!(matches!(
            config.preview_masking(&"x".repeat(4097)),
            Err(MaskingPreviewError::TooLarge)
        ));
        config.entries = vec![KeywordEntry::regex(""); 20];
        assert!(matches!(
            config.preview_masking("x"),
            Err(MaskingPreviewError::TooLarge)
        ));
    }

    #[test]
    fn test_exact_masking() {
        let config = KeywordMaskingConfig {
            presets_v2: None,
            entries: vec![KeywordEntry::exact("secret-token")],
        };

        let result = config.apply_masking("This has secret-token in it");
        assert_eq!(result, "This has [MASKED] in it");
    }

    #[test]
    fn test_regex_masking() {
        let config = KeywordMaskingConfig {
            presets_v2: None,
            entries: vec![KeywordEntry::regex(r"sk-[A-Za-z0-9]+")],
        };

        let result = config.apply_masking("API key: sk-abc123xyz");
        assert_eq!(result, "API key: [MASKED]");
    }

    #[test]
    fn test_disabled_entry_not_applied() {
        let config = KeywordMaskingConfig {
            presets_v2: None,
            entries: vec![KeywordEntry {
                pattern: "secret".to_string(),
                match_type: MatchType::Exact,
                enabled: false,
            }],
        };

        let result = config.apply_masking("This has secret in it");
        assert_eq!(result, "This has secret in it");
    }

    #[test]
    fn test_multiple_entries() {
        let config = KeywordMaskingConfig {
            presets_v2: None,
            entries: vec![KeywordEntry::exact("foo"), KeywordEntry::exact("bar")],
        };

        let result = config.apply_masking("foo and bar");
        assert_eq!(result, "[MASKED] and [MASKED]");
    }

    #[test]
    fn test_validate_regex() {
        let entry = KeywordEntry::regex(r"[a-z+");
        assert!(entry.validate().is_err());

        let entry = KeywordEntry::regex(r"[a-z]+");
        assert!(entry.validate().is_ok());
    }

    #[test]
    fn test_validate_config() {
        let config = KeywordMaskingConfig {
            presets_v2: None,
            entries: vec![
                KeywordEntry::regex(r"[a-z+"),  // invalid
                KeywordEntry::regex(r"[a-z]+"), // valid
            ],
        };

        let result = config.validate();
        assert!(result.is_err());
        let errors = result.unwrap_err();
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].0, 0); // First entry has error
    }

    /// An invalid user-supplied regex must be silently skipped (no panic, no
    /// masking applied by it) — exactly as the pre-caching per-call behavior did —
    /// while surrounding valid entries (exact and regex) still mask normally.
    #[test]
    fn test_invalid_regex_pattern_skipped_but_valid_entries_still_mask() {
        let config = KeywordMaskingConfig {
            presets_v2: None,
            entries: vec![
                KeywordEntry::exact("literal-secret"),
                KeywordEntry::regex(r"[a-z+"), // invalid regex
                KeywordEntry::regex(r"sk-[A-Za-z0-9]+"),
            ],
        };

        let result =
            config.apply_masking("literal-secret and sk-abc123 plus [a-z+ garbage and more text");
        // Invalid regex applies no masking; valid exact + regex entries do.
        assert_eq!(
            result,
            "[MASKED] and [MASKED] plus [a-z+ garbage and more text"
        );
    }

    /// Masking output must be identical across repeated calls — this guards the
    /// compiled-regex cache: a second call reuses the cached regex and must not
    /// diverge from the first.
    #[test]
    fn test_apply_masking_is_stable_across_repeated_calls() {
        let config = KeywordMaskingConfig {
            presets_v2: None,
            entries: vec![
                KeywordEntry::regex(r"\d{3}-\d{4}"),
                KeywordEntry::exact("secret"),
            ],
        };
        let input = "call secret at 555-1234 or 999-0000";

        let first = config.apply_masking(input);
        let second = config.apply_masking(input);
        let third = config.apply_masking(&format!("again {input}"));

        assert_eq!(
            first, second,
            "repeated calls must produce identical output"
        );
        assert_eq!(
            first, "call [MASKED] at [MASKED] or [MASKED]",
            "sanity-check expected masking"
        );
        assert_eq!(third, "again call [MASKED] at [MASKED] or [MASKED]");
    }
}
