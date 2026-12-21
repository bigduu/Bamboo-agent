//! Discover output expectations from the user request before any tool runs.
//! Targets are byte-exact filters on admitted paths, never inputs to open().
use super::{
    consumer::{Examples, Report},
    profile::Profile,
};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

const MAX_SPEC: usize = 16 * 1024;
const MAX_REQUEST: usize = 1024 * 1024;

pub(super) enum Reference {
    Cases(Examples),
    Constraint(super::criteria::Criteria),
    Text {
        target: PathBuf,
        fingerprint: [u8; 32],
    },
}

impl Reference {
    pub(super) fn discover(request: &str) -> Option<Self> {
        // Preserve the original single-line protocol. Ignore unrelated text
        // and never interpret a fenced example of the protocol as a directive.
        let mut controls = None;
        let mut lines = request.lines();
        while let Some(line) = lines.next() {
            if let Some(code) = fence(line) {
                lines.find(|s| closes(s, code))?;
                continue;
            }
            let found = if let Some(spec) = line.strip_prefix("BAMBOO_CHECKS ") {
                Self::Cases(Examples::parse(spec)?)
            } else if request.len() <= MAX_REQUEST {
                let (heading, patch) = if let Some(rest) = line.strip_prefix("Tests for `") {
                    (rest, true)
                } else if let Some(rest) = line.strip_prefix("Expected output for `") {
                    (rest, false)
                } else {
                    continue;
                };
                let target = heading.strip_suffix("`:")?;
                if !Path::new(target).is_absolute()
                    || target.len() > 4096
                    || target.contains('`')
                    || target.chars().any(char::is_control)
                {
                    return None;
                }
                let format = lines.next()?;
                let mut contents = String::new();
                loop {
                    let row = lines.next()?;
                    if row == "```" {
                        break;
                    }
                    if contents.len() + row.len() + 1 > MAX_SPEC || fence(row).is_some() {
                        return None;
                    }
                    contents.push_str(row);
                    contents.push('\n');
                }
                if patch && format == "```json-patch" {
                    Self::Cases(tests(target, &contents)?)
                } else if !patch && format == "```json" {
                    // Pass the original bytes through the same parser as a
                    // machine declaration, preserving duplicate key checks.
                    if !Profile::can_materialize(contents.as_bytes()) {
                        return None;
                    }
                    let expected: Value = serde_json::from_str(&contents).ok()?;
                    let spec = json!({"target":target,"plan":"json_equal",
                        "cases":[{"input":"","expected":expected}]});
                    Self::Cases(Examples::parse(&spec.to_string())?)
                } else if !patch
                    && matches!(format, "```" | "```text" | "```txt" | "```plaintext")
                    && !contents.trim().is_empty()
                {
                    Self::Text {
                        target: target.into(),
                        fingerprint: text_digest(contents.as_bytes())?,
                    }
                } else {
                    return None;
                }
            } else {
                continue;
            };
            // A second declaration is ambiguous. Never choose by position.
            if controls.replace(found).is_some() {
                return None;
            }
        }
        controls
    }

    pub(super) fn for_path(&self, path: &Path) -> Option<&Self> {
        match self {
            Self::Constraint(c) => c.for_path(path).then_some(self),
            Self::Cases(c) => c.for_path(path).map(|_| self),
            Self::Text { target, .. } => (target.as_os_str() == path.as_os_str()).then_some(self),
        }
    }

    pub(super) fn check(&self, plan: super::acceptance::Plan, data: &[u8]) -> Option<Report> {
        match self {
            Self::Text { fingerprint, .. } => Some(Report::exact_text(
                text_digest(data).map(|digest| digest == *fingerprint),
            )),
            Self::Constraint(c) => Some(Report::constraint(c.evaluate(data))),
            Self::Cases(e) => super::consumer::evaluate(plan, Some(e), None, data).0,
        }
    }
}

fn fence(line: &str) -> Option<&str> {
    let s = line.trim_start();
    let byte = *s.as_bytes().first()?;
    if !matches!(byte, b'`' | b'~') {
        return None;
    }
    let n = s.bytes().take_while(|b| *b == byte).count();
    (n >= 3).then_some(&s[..n])
}

fn closes(line: &str, code: &str) -> bool {
    let trimmed = line.trim();
    fence(trimmed).is_some_and(|marker| marker.starts_with(code) && marker.len() == trimmed.len())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Test {
    op: String,
    path: String,
    value: Value,
}

fn tests(target: &str, patch: &str) -> Option<Examples> {
    if !Profile::can_materialize(patch.as_bytes()) {
        return None;
    }
    let operations: Vec<Test> = serde_json::from_str(patch).ok()?;
    if !(1..=16).contains(&operations.len()) || operations.iter().any(|op| op.op != "test") {
        return None;
    }
    let cases: Vec<_> = operations
        .into_iter()
        .map(|op| json!({"input":op.path,"expected":op.value}))
        .collect();
    Examples::parse(&json!({"target":target,"plan":"json_pointer","cases":cases}).to_string())
}

// Ignore the final terminator once. Keep blank records, spacing and all
// non-terminator bytes. No expected or observed content reaches reports.
fn text_digest(bytes: &[u8]) -> Option<[u8; 32]> {
    let text = std::str::from_utf8(bytes).ok()?;
    if text.contains('\0') {
        return None;
    }
    let mut hash = Sha256::new();
    for line in text.lines() {
        hash.update(line.as_bytes());
        hash.update(b"\n");
    }
    Some(hash.finalize().into())
}

#[cfg(test)]
#[path = "reference_tests.rs"]
mod tests;
