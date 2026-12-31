//! Opt-in deterministic text detectors. Findings contain positions, never samples.
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::ops::Range;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Category {
    // This is a policy choice. The config store reserves credential keys for secrets.
    #[serde(rename = "credential_mode")]
    Credential,
    ChinaResidentId,
    Email,
    Phone,
    Address,
    Person,
    Path,
    Username,
}

impl Category {
    pub fn label(self) -> &'static str {
        match self {
            Self::Credential => "CREDENTIAL",
            Self::ChinaResidentId => "CN_ID",
            Self::Email => "EMAIL",
            Self::Phone => "PHONE",
            Self::Address => "ADDRESS",
            Self::Person => "PERSON",
            Self::Username => "USER",
            Self::Path => "PATH",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    Mask,
    Warn,
    Block,
}

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Presets {
    pub actions: BTreeMap<Category, Action>,
    #[serde(default)]
    pub accounts: Vec<String>,
    #[serde(default)]
    pub folder_names: Vec<String>,
    #[serde(default)]
    pub strict: bool,
    /// Separate opt-ins. Existing outbound policies never imply reveal permission.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub restore_replies: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub restore_file_paths: bool,
}

impl std::fmt::Debug for Presets {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Presets")
            .field("actions", &self.actions)
            .field("strict", &self.strict)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub struct Detection {
    pub category: Category,
    pub range: Range<usize>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum DetectionError {
    InvalidContext,
    Limit,
}

/// Only counts and positions are returned. Overlap resolution happens after
/// evaluating every category, so a mask cannot hide a higher priority block.
#[derive(Default, Debug)]
pub struct Findings {
    pub counts: BTreeMap<Category, usize>,
    pub masks: Vec<Detection>,
    pub blocked: bool,
}

impl Presets {
    pub fn validate(&self) -> Result<(), DetectionError> {
        for terms in [&self.accounts, &self.folder_names] {
            if terms.len() > 32
                || terms.iter().any(|s| {
                    s.trim() != s
                        || s.is_empty()
                        || s.len() > 128
                        || s == "."
                        || s == ".."
                        || s.contains(['/', '\\'])
                        || s.chars().any(char::is_control)
                })
            {
                return Err(DetectionError::InvalidContext);
            }
        }
        if self.actions.contains_key(&Category::Username) && self.accounts.is_empty() {
            return Err(DetectionError::InvalidContext);
        }
        Ok(())
    }

    pub fn detect(&self, text: &str) -> Result<Findings, DetectionError> {
        self.detect_field(None, text)
    }

    /// Decoded tool documents carry a label separately from the string. Never
    /// concatenate a key with its value or apply manual substitutions to a key.
    pub fn detect_field(
        &self,
        field: Option<&str>,
        text: &str,
    ) -> Result<Findings, DetectionError> {
        self.validate()?;
        let mut findings = Findings::default();
        let mut remaining = 4096usize;
        for (&category, &action) in &self.actions {
            let mut emit = |range| {
                remaining = remaining.checked_sub(1).ok_or(DetectionError::Limit)?;
                *findings.counts.entry(category).or_default() += 1;
                match action {
                    Action::Block => findings.blocked = true,
                    Action::Warn => {}
                    Action::Mask => findings.masks.push(Detection { category, range }),
                }
                Ok(())
            };
            if category == Category::Credential
                && !text.is_empty()
                && field.is_some_and(credential_key)
            {
                emit(0..text.len())?;
            } else {
                self.matches(category, text, emit)?;
            }
        }
        findings
            .masks
            .sort_unstable_by_key(|hit| (hit.range.start, hit.category));
        findings.masks.dedup_by(|next, previous| {
            if next.range.start >= previous.range.end {
                return false;
            }
            previous.range.end = previous.range.end.max(next.range.end);
            previous.category = previous.category.min(next.category);
            true
        });
        Ok(findings)
    }

    fn matches(
        &self,
        category: Category,
        text: &str,
        mut emit: impl FnMut(Range<usize>) -> Result<(), DetectionError>,
    ) -> Result<(), DetectionError> {
        use Category::*;
        macro_rules! detector {
            ($pattern:literal) => {{
                static PATTERN: std::sync::LazyLock<regex::Regex> =
                    std::sync::LazyLock::new(|| {
                        regex::Regex::new($pattern).expect("built-in preset")
                    });
                &*PATTERN
            }};
        }
        match category {
            Credential => {
                // Keep the label and quotes in place. Bare values stop at common
                // delimiters; quoted credentials may include spaces and escapes.
                let assigned = detector!(r#"(?i)(?-u:\b)(?:api[_-]?key|access[_-]?token|refresh[_-]?token|token|password|passwd|secret)["']?[ \t]*[:=][ \t]*(?:"((?:\\.|[^"\\\r\n])+)"|'((?:\\.|[^'\\\r\n])+)'|([^\s,;'"&}\]]+))"#);
                for caps in assigned.captures_iter(text) {
                    if let Some(m) = caps.iter().skip(1).flatten().next() {
                        emit(m.range())?;
                    }
                }
                for caps in detector!(r"(?i)(?-u:\b)bearer[ \t]+([A-Za-z0-9._~+/=-]+)").captures_iter(text) {
                    emit(caps.get(1).unwrap().range())?;
                }
                for m in detector!(r"(?-u:\b)(?:sk-(?:proj-)?[a-zA-Z0-9_-]{16,}|gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[a-zA-Z0-9_]{20,}|AKIA[A-Z0-9]{16})").find_iter(text) {
                    emit(m.range())?;
                }
                for m in detector!(r"(?s)-----BEGIN (?:[A-Z0-9]+ )*PRIVATE KEY-----.*?(?:-----END (?:[A-Z0-9]+ )*PRIVATE KEY-----|\z)").find_iter(text) {
                    emit(m.range())?;
                }
            }
            ChinaResidentId => {
                for m in detector!(r"(?-u:\b)[0-9]{17}[0-9Xx](?-u:\b)").find_iter(text) {
                    if mainland_id(m.as_str()) {
                        emit(m.range())?;
                    }
                }
            }
            Email => {
                for m in detector!(r"(?i-u:[a-z0-9.!#$%&'*+/=?^_{}|~-]+@[a-z0-9-]+(?:\.[a-z0-9-]+)*\.[a-z]{2,63}\b)").find_iter(text) {
                    emit(m.range())?;
                }
            }
            Phone => {
                for m in detector!(r"(?:\+86[ -]?|(?-u:\b))1[3-9][0-9][ -]?[0-9]{4}[ -]?[0-9]{4}(?-u:\b)|(?:\+1[ .-]?)?(?:\([2-9][0-9]{2}\)[ .-]?|(?-u:\b)[2-9][0-9]{2}[ .-])[0-9]{3}[ .-][0-9]{4}(?-u:\b)").find_iter(text) {
                    emit(m.range())?;
                }
            }
            Person => {
                for caps in detector!(r"(?:姓名[ \t]*[：:][ \t]*([\p{Han}]{2,4})|(?i:\b(?:full )?name)[ \t]*:[ \t]*([A-Z][a-z]+(?:[ -][A-Z][a-z]+){1,3})\b)").captures_iter(text) {
                    if let Some(m) = caps.get(1).or_else(|| caps.get(2)) {
                        if !text[m.end()..].starts_with(char::is_alphabetic) {
                            emit(m.range())?;
                        }
                    }
                }
            }
            Address => {
                for caps in detector!(r"(?:地址[ \t]*[：:][ \t]*([\p{Han}0-9]{2,60}(?:路|街|巷|道)[0-9]{1,6}号(?:[0-9]+[栋楼室])*)|(?i:\baddress[ \t]*:[ \t]*([0-9]{1,6} (?:[a-z]+ ){1,6}(?:street|road|lane|avenue|drive|st|rd|ave))\b))").captures_iter(text) {
                    if let Some(m) = caps.get(1).or_else(|| caps.get(2)) {
                        emit(m.range())?;
                    }
                }
            }
            Path => {
                for caps in detector!(r#"(?:(?:/Users/|/home/)|(?i:[a-z]:[\\/]users[\\/]))([^/\\\s,;:?"'<>|，。]+(?: [^/\\\s,;:?"'<>|，。]+)*)"#).captures_iter(text) {
                    let m = caps.get(1).unwrap();
                    // Spaces in a home folder are unambiguous before a separator.
                    let end = if text[m.end()..].starts_with(['/', '\\']) {
                        m.end()
                    } else {
                        m.start() + m.as_str().find(' ').unwrap_or(m.len())
                    };
                    emit(m.start()..end)?;
                }
                if self.folder_names.is_empty() {
                    return Ok(());
                }
                // Check each boundary independently. A folder name can itself
                // contain " @", overlapping an earlier match in the prose.
                for (at, marker) in text.match_indices(['/', '\\', '@']) {
                    let mention = marker == "@";
                    if mention && at != 0 && !text[..at].ends_with(char::is_whitespace) {
                        continue;
                    }
                    let start = at + marker.len();
                    for folder in &self.folder_names {
                        if let Some(rest) = text[start..].strip_prefix(folder) {
                            // Lotus emits @folder/file. A bare @name is not a path.
                            if rest.starts_with(['/', '\\']) || (!mention && rest.is_empty()) {
                                emit(start..start + folder.len())?;
                            }
                        }
                    }
                }
            }
            Username => {
                let word = |c: char| c.is_alphanumeric() || matches!(c, '_' | '-');
                for account in &self.accounts {
                    for (at, _) in text.match_indices(account) {
                        let end = at + account.len();
                        if !text[..at].ends_with(word) && !text[end..].starts_with(word) {
                            emit(at..end)?;
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

fn credential_key(field: &str) -> bool {
    static KEY: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"(?i)\A(?:api[_-]?key|access[_-]?token|refresh[_-]?token|token|password|passwd|secret)\z")
            .expect("built-in credential labels")
    });
    KEY.is_match(field)
}

/// GB 11643-1999 sections 5.1–5.4. Check the mainland province prefix,
/// calendar date and check digit. This does not verify issuance or residency.
fn mainland_id(s: &str) -> bool {
    if !matches!(
        &s[0..2],
        "11" | "12"
            | "13"
            | "14"
            | "15"
            | "21"
            | "22"
            | "23"
            | "31"
            | "32"
            | "33"
            | "34"
            | "35"
            | "36"
            | "37"
            | "41"
            | "42"
            | "43"
            | "44"
            | "45"
            | "46"
            | "50"
            | "51"
            | "52"
            | "53"
            | "54"
            | "61"
            | "62"
            | "63"
            | "64"
            | "65"
    ) {
        return false;
    }
    if chrono::NaiveDate::parse_from_str(&s[6..14], "%Y%m%d").is_err() {
        return false;
    }
    let weights = [7, 9, 10, 5, 8, 4, 2, 1, 6, 3, 7, 9, 10, 5, 8, 4, 2];
    let sum: usize = s
        .bytes()
        .zip(weights)
        .map(|(digit, w)| usize::from(digit - b'0') * w)
        .sum();
    s.as_bytes()[17].to_ascii_uppercase() == b"10X98765432"[sum % 11]
}

#[cfg(test)]
mod tests;
