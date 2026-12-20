//! Facts about the bytes already admitted by recovery. No filesystem access,
//! command execution, or retained document contents.
use serde::{de::IgnoredAny, Deserialize, Serialize};
use std::collections::BTreeSet;

const MAX_DEPTH: usize = 24;
const MAX_VALUES: usize = 64 * 1024;
const MAX_KEY_BYTES: usize = 1024 * 1024;

#[derive(Serialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(in crate::tools::exec_command) enum JsonStatus {
    Valid,
    Invalid,
    Ambiguous,
    Unknown,
}

#[derive(Serialize, Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::tools::exec_command) struct Profile {
    pub(in crate::tools::exec_command) bytes: usize,
    pub(in crate::tools::exec_command) nonblank: bool,
    pub(in crate::tools::exec_command) lines: Option<usize>,
    pub(in crate::tools::exec_command) json_items: Option<usize>,
    pub(in crate::tools::exec_command) json: Option<JsonStatus>,
}

// A visitor may examine only the current decoded scalar. All side effects
// must be discarded unless the full document, including trailing bytes and
// duplicate-key checks, is accepted.
pub(super) enum Scalar<'a> {
    String(&'a str),
    Literal(&'a str),
}
type Visitor<'v> = dyn FnMut(&str, Option<Scalar<'_>>) + 'v;
pub(super) const POINTER_LIMIT: usize = 256;

impl Profile {
    pub(super) fn visit_scalars(
        data: &[u8],
        mut visitor: impl FnMut(&str, Option<Scalar<'_>>),
    ) -> Result<(), &'static str> {
        Document::read(data, true, Some(&mut visitor))
            .map(|_| ())
            .map_err(|status| match status {
                JsonStatus::Ambiguous => "duplicate_key",
                JsonStatus::Invalid => "invalid_json",
                _ => "unsupported_or_limit",
            })
    }

    pub(super) fn can_materialize(data: &[u8]) -> bool {
        Document::read(data, true, None).is_ok()
    }

    pub(in crate::tools::exec_command) fn read(data: &[u8], json_expected: bool) -> Self {
        let first = data.iter().copied().find(|b| !b.is_ascii_whitespace());
        let lines = std::str::from_utf8(data)
            .ok()
            .filter(|_| !data.contains(&0))
            .map(|s| s.lines().count());
        let mut profile = Self {
            bytes: data.len(),
            nonblank: first.is_some(),
            lines,
            json: None,
            json_items: None,
        };
        if json_expected || matches!(first, Some(b'[' | b'{')) {
            profile.json = Some(match Document::read(data, false, None) {
                Ok(items) => {
                    profile.json_items = items;
                    JsonStatus::Valid
                }
                Err(status) => status,
            });
        }
        profile
    }

    pub(in crate::tools::exec_command) fn json_problem(&self) -> bool {
        matches!(self.json, Some(JsonStatus::Invalid | JsonStatus::Ambiguous))
    }
}

// Keep only the decoded keys of open objects. Use serde_json's scalar lexer
// without converting numbers to machine values or materializing a Value tree.
// This also avoids treating serde's private number representation as a map.
struct Document<'a, 'v> {
    visitor: Option<&'v mut Visitor<'v>>,
    pointer: String,
    rest: &'a [u8],
    values_left: usize,
    key_bytes_left: usize,
    duplicate: bool,
    materialize: bool,
}

impl<'a, 'v> Document<'a, 'v> {
    fn read(
        data: &'a [u8],
        materialize: bool,
        visitor: Option<&'v mut Visitor<'v>>,
    ) -> Result<Option<usize>, JsonStatus> {
        if data.len() > super::FILE_LIMIT {
            return Err(JsonStatus::Unknown);
        }
        let mut doc = Self {
            rest: data,
            visitor,
            pointer: String::new(),
            values_left: MAX_VALUES,
            key_bytes_left: MAX_KEY_BYTES,
            duplicate: false,
            materialize,
        };
        let count = doc.value(0, doc.visitor.is_some())?;
        if doc.peek().is_some() {
            return Err(JsonStatus::Invalid);
        }
        if doc.duplicate {
            return Err(JsonStatus::Ambiguous);
        }
        Ok(count)
    }

    fn peek(&mut self) -> Option<u8> {
        while matches!(self.rest.first(), Some(b' ' | b'\t' | b'\r' | b'\n')) {
            self.rest = &self.rest[1..];
        }
        self.rest.first().copied()
    }

    fn take(&mut self, delimiter: u8) -> bool {
        if self.peek() != Some(delimiter) {
            return false;
        }
        self.rest = &self.rest[1..];
        true
    }

    fn scalar<T: Deserialize<'a>>(&mut self) -> Result<T, JsonStatus> {
        let mut stream = serde_json::Deserializer::from_slice(self.rest).into_iter::<T>();
        let value = stream
            .next()
            .and_then(Result::ok)
            .ok_or(JsonStatus::Invalid)?;
        self.rest = &self.rest[stream.byte_offset()..];
        Ok(value)
    }

    fn value(&mut self, depth: usize, collect: bool) -> Result<Option<usize>, JsonStatus> {
        self.values_left = self.values_left.checked_sub(1).ok_or(JsonStatus::Unknown)?;
        let end = match self.peek() {
            Some(b'{') => b'}',
            Some(b'[') => b']',
            Some(b'"') => {
                let decoded = self.scalar::<String>()?;
                if let Some(visit) = self.visitor.as_mut().filter(|_| collect) {
                    visit(&self.pointer, Some(Scalar::String(&decoded)));
                }
                return Ok(None);
            }
            Some(b'n' | b'f' | b't' | b'-' | b'0'..=b'9') => {
                let start = self.rest;
                self.scalar::<IgnoredAny>()?;
                if let Some(visit) = self.visitor.as_mut().filter(|_| collect) {
                    // Compare integer tokens without any floating-point conversion.
                    let raw = std::str::from_utf8(&start[..start.len() - self.rest.len()])
                        .map_err(|_| JsonStatus::Invalid)?;
                    if matches!(raw, "null" | "true" | "false")
                        || raw.parse::<i64>().is_ok()
                        || raw.parse::<u64>().is_ok()
                    {
                        visit(
                            &self.pointer,
                            Some(Scalar::Literal(if raw == "-0" { "0" } else { raw })),
                        );
                    } else {
                        // A number outside our exact comparison domain is present.
                        visit(&self.pointer, None);
                    }
                }
                return Ok(None);
            }
            _ => return Err(JsonStatus::Invalid),
        };
        if depth >= MAX_DEPTH {
            return Err(JsonStatus::Unknown);
        }
        self.rest = &self.rest[1..];
        if self.take(end) {
            return Ok(Some(0));
        }
        let mut keys = BTreeSet::new();
        let mut count = 0;
        loop {
            let parent = self.pointer.len();
            let mut descend = collect;
            if end == b'}' {
                if self.peek() != Some(b'"') {
                    return Err(JsonStatus::Invalid);
                }
                let key = self.scalar::<String>()?;
                // Value can reinterpret these decoded keys as a number or
                // embedded raw document when optional serde features unify.
                if self.materialize && key.starts_with("$serde_json::private::") {
                    return Err(JsonStatus::Unknown);
                }
                self.key_bytes_left = self
                    .key_bytes_left
                    .checked_sub(key.len())
                    .ok_or(JsonStatus::Unknown)?;
                if collect {
                    // An oversized selector cannot match a bounded query. Keep
                    // checking the subtree without constructing longer paths.
                    if parent + 1 + key.len() > POINTER_LIMIT {
                        descend = false;
                    } else {
                        self.pointer.push('/');
                        for ch in key.chars() {
                            match ch {
                                '~' => self.pointer.push_str("~0"),
                                '/' => self.pointer.push_str("~1"),
                                c => self.pointer.push(c),
                            }
                        }
                    }
                }
                self.duplicate |= !keys.insert(key);
                if !self.take(b':') {
                    return Err(JsonStatus::Invalid);
                }
            } else if collect {
                use std::fmt::Write;
                let _ = write!(self.pointer, "/{count}");
            }
            self.value(depth + 1, descend && self.pointer.len() <= POINTER_LIMIT)?;
            self.pointer.truncate(parent);
            count += 1;
            if self.take(end) {
                return Ok(Some(count));
            }
            if !self.take(b',') {
                return Err(JsonStatus::Invalid);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raw_size_nonblank_and_logical_lines_are_independent() {
        let text = Profile::read("π\r\n\nlast\n".as_bytes(), false);
        assert_eq!(text.bytes, 10);
        assert!(text.nonblank);
        assert_eq!(text.lines, Some(3));
        assert_eq!(text.json, None);
        assert_eq!(Profile::read(b"", false).lines, Some(0));
        assert!(!Profile::read(b" \t\n\r", false).nonblank);
        for data in [b"a\x00", b"b\xff"] {
            let profile = Profile::read(data, false);
            assert!(profile.nonblank);
            assert_eq!(profile.lines, None);
            assert_eq!(profile.json, None);
        }
    }

    #[test]
    fn only_complete_unambiguous_containers_get_counts() {
        for (text, count) in [
            ("[]", 0),
            (" { }\n", 0),
            (r#"{"a":1, "b":[true, false, null, {}, []]}"#, 2),
            (r#"[{"k":1},{"k":2},-0.25e+5,1e9999]"#, 4),
            (r#"{"$serde_json::private::Number":"1"}"#, 1),
        ] {
            let p = Profile::read(text.as_bytes(), false);
            assert_eq!(p.json, Some(JsonStatus::Valid));
            assert_eq!(p.json_items, Some(count));
            assert!(!p.json_problem());
        }
        for scalar in ["null", "false", "1e9999", r#""[]""#] {
            assert_eq!(Profile::read(scalar.as_bytes(), false).json, None);
            let p = Profile::read(scalar.as_bytes(), true);
            assert_eq!(p.json, Some(JsonStatus::Valid));
            assert_eq!(p.json_items, None);
        }
    }

    #[test]
    fn duplicate_keys_use_decoded_names_and_are_never_disclosed() {
        let p = Profile::read(br#"[{"secret":"private","\u0073ecret":null}]"#, false);
        assert_eq!(p.json, Some(JsonStatus::Ambiguous));
        assert!(p.json_problem());
        assert_eq!(p.json_items, None);
        let summary = serde_json::to_value(p).unwrap();
        assert_eq!(summary["json"], "ambiguous");
        assert_eq!(summary.as_object().unwrap().len(), 5);
        assert!(!summary.to_string().contains("secret"));
        assert!(!summary.to_string().contains("private"));
    }

    #[test]
    fn reject_trailing_data_bad_tokens_and_incomplete_documents() {
        for text in [
            "",
            " ",
            "{]",
            "[1,]",
            "[1 2]",
            "[1e]",
            "01",
            "[truefalse]",
            r#"{"x":1,}"#,
            r#"{"a":1,"a":2}x"#,
            r#"{"a"1}"#,
            "{",
            "[] []",
            r#"["\ud800"]"#,
            "[\u{c}1]",
        ] {
            let p = Profile::read(text.as_bytes(), true);
            assert_eq!(p.json, Some(JsonStatus::Invalid), "{text:?}");
            assert!(p.json_problem());
            assert_eq!(p.json_items, None);
        }
        assert!(Profile::read(b"[\xff]", false).json_problem());
    }

    #[test]
    fn each_budget_exhaustion_is_unknown() {
        let deep = |n| format!("{}0{}", "[".repeat(n), "]".repeat(n));
        assert_eq!(
            Profile::read(deep(MAX_DEPTH).as_bytes(), false).json,
            Some(JsonStatus::Valid)
        );
        for data in [
            deep(MAX_DEPTH + 1),
            format!("[{}0]", "0,".repeat(MAX_VALUES)),
            format!(r#"{{"{}":0}}"#, "x".repeat(MAX_KEY_BYTES + 1)),
            format!("[{}]", " ".repeat(super::super::FILE_LIMIT)),
        ] {
            let p = Profile::read(data.as_bytes(), false);
            assert_eq!(p.json, Some(JsonStatus::Unknown));
            assert_eq!(p.json_items, None);
            assert!(!p.json_problem());
        }
    }
}
