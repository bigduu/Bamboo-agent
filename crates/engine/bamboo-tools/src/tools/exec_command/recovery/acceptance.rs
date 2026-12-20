//! Automatic, version-local structural acceptance. The policy is selected by
//! the host before seeing the bytes. A passing check says nothing about the
//! user's intended behavior. Neither tool arguments nor stdout supply a rule.
use super::profile::{JsonStatus, Profile};
use serde::Serialize;
use std::{
    io::{self, Read, Seek},
    path::Path,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Plan {
    Nonblank,
    UniqueJson,
    UniqueJsonLines,
    RectangularCsv,
    RectangularTsv,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Observation {
    Nonblank,
    Blank,
    Valid,
    DuplicateKey,
    Malformed,
    Ragged,
    Unsupported,
    Limit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Verdict {
    Pass,
    Fail,
    Inconclusive,
}

#[derive(Clone, Copy, Serialize)]
pub(super) struct Assessment {
    pub(super) plan: Plan,
    observed: Observation,
    pub(super) verdict: Verdict,
}

impl Plan {
    pub(super) fn for_path(path: &Path) -> Self {
        let Some(ext) = path.extension() else {
            return Self::Nonblank;
        };
        if ext.eq_ignore_ascii_case("json") {
            Self::UniqueJson
        } else if ext.eq_ignore_ascii_case("jsonl") || ext.eq_ignore_ascii_case("ndjson") {
            Self::UniqueJsonLines
        } else if ext.eq_ignore_ascii_case("csv") {
            Self::RectangularCsv
        } else if ext.eq_ignore_ascii_case("tsv") {
            Self::RectangularTsv
        } else {
            Self::Nonblank
        }
    }

    pub(super) fn execute(self, data: &[u8]) -> (Profile, Assessment) {
        let profile = Profile::read(data, self == Self::UniqueJson);
        let observed = if !profile.nonblank {
            Observation::Blank
        } else {
            match self {
                Self::Nonblank => Observation::Nonblank,
                Self::UniqueJson => json(profile.json),
                Self::UniqueJsonLines => json_lines(data),
                Self::RectangularCsv => table(data, b','),
                Self::RectangularTsv => table(data, b'\t'),
            }
        };
        let verdict = match observed {
            Observation::Limit | Observation::Unsupported => Verdict::Inconclusive,
            Observation::Valid | Observation::Nonblank => Verdict::Pass,
            _ => Verdict::Fail,
        };
        (
            profile,
            Assessment {
                plan: self,
                observed,
                verdict,
            },
        )
    }
}

fn json(status: Option<JsonStatus>) -> Observation {
    match status {
        Some(JsonStatus::Valid) => Observation::Valid,
        Some(JsonStatus::Invalid) => Observation::Malformed,
        Some(JsonStatus::Ambiguous) => Observation::DuplicateKey,
        _ => Observation::Limit,
    }
}

fn json_lines(data: &[u8]) -> Observation {
    // One optional record terminator, no ignored interior blank records.
    let records = data.strip_suffix(b"\n").unwrap_or(data);
    for (i, line) in records.split(|b| *b == b'\n').enumerate() {
        if i >= 65536 {
            return Observation::Limit;
        }
        let result = json(Profile::read(line, true).json);
        if result != Observation::Valid {
            return result;
        }
    }
    Observation::Valid
}

// Strict UTF-8 dialect with doubled quotes, LF or CRLF. No allocation.
// Other dialects are unknown, not proof of a broken artifact.
fn table(data: &[u8], delimiter: u8) -> Observation {
    if data.contains(&0) || std::str::from_utf8(data).is_err() {
        return Observation::Unsupported;
    }
    let data = data.strip_prefix(b"\xef\xbb\xbf").unwrap_or(data);
    if data.iter().all(u8::is_ascii_whitespace) {
        return Observation::Blank;
    }
    let mut bytes = data.iter().copied().peekable();
    let mut width = None;
    let mut fields = 1;
    while bytes.peek().is_some() {
        if bytes.next_if_eq(&b'"').is_some() {
            loop {
                match bytes.next() {
                    Some(b'"') if bytes.next_if_eq(&b'"').is_none() => break,
                    None => return Observation::Unsupported,
                    _ => {}
                }
            }
        } else {
            while let Some(&b) = bytes.peek() {
                if b == delimiter || matches!(b, b'\r' | b'\n') {
                    break;
                }
                if b == b'"' {
                    return Observation::Unsupported;
                }
                bytes.next();
            }
        }
        match bytes.next() {
            Some(b) if b == delimiter => {
                fields += 1;
                if bytes.peek().is_some() {
                    continue;
                }
            }
            Some(b'\r') if bytes.next_if_eq(&b'\n').is_some() => {}
            Some(b'\n') | None => {}
            _ => return Observation::Unsupported,
        }
        if *width.get_or_insert(fields) != fields {
            return Observation::Ragged;
        }
        fields = 1;
    }
    Observation::Valid
}

// Compare the private checkpoint to the authorized source through the same
// create_new handle. No path re-open, retained copy, or model-supplied digest.
pub(super) fn verify_copy(mut saved: impl Read + Seek, source: &[u8]) -> io::Result<()> {
    saved.rewind()?;
    let mismatch = || io::Error::new(io::ErrorKind::InvalidData, "checkpoint readback mismatch");
    let mut buffer = [0u8; 8192];
    for expected in source.chunks(buffer.len()) {
        let actual = &mut buffer[..expected.len()];
        saved.read_exact(actual)?;
        if actual != expected {
            return Err(mismatch());
        }
    }
    if saved.read(&mut buffer[..1])? != 0 {
        return Err(mismatch());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checkpoint_readback_checks_content_length_and_rewinds() {
        use std::io::Cursor;
        let src = vec![8; 9000];
        let mut handle = Cursor::new(src.clone());
        handle.set_position(9000);
        verify_copy(&mut handle, &src).unwrap();
        handle.get_mut()[8200] = 9;
        assert!(verify_copy(handle, &src).is_err());
        assert!(verify_copy(Cursor::new(b"one"), b"one!").is_err());
        assert!(verify_copy(Cursor::new(b"one!"), b"one").is_err());
    }

    #[test]
    fn fixed_rules_are_independent_of_data_and_never_upgrade_unknowns() {
        for (ext, data, expected) in [
            ("out", "{", Verdict::Pass),
            ("out", " \n\t", Verdict::Fail),
            ("JSON", "{", Verdict::Fail),
            ("json", "null", Verdict::Pass),
            ("jsonl", "1\r\nfalse\n{}", Verdict::Pass),
            ("ndjson", "1\n\n{}", Verdict::Fail),
            ("jsonl", r#"{"x":1,"\u0078":2}"#, Verdict::Fail),
            ("csv", "a,b\r\n\"a,\"\"b\nc\",d\r\n", Verdict::Pass),
            ("tsv", "a\tb\nx\t", Verdict::Pass),
            ("csv", "a,b\nc", Verdict::Fail),
            ("csv", "\u{feff} \r\n", Verdict::Fail),
            ("csv", "a\nb,", Verdict::Fail),
            ("csv", "\"a", Verdict::Inconclusive),
            ("csv", "\"a\"x", Verdict::Inconclusive),
        ] {
            let plan = Plan::for_path(Path::new(&format!("sample.{ext}")));
            assert_eq!(
                plan.execute(data.as_bytes()).1.verdict,
                expected,
                "{data:?}"
            );
        }
        let (_, unknown) = Plan::UniqueJson.execute("[".repeat(30).as_bytes());
        assert_eq!(unknown.verdict, Verdict::Inconclusive);
    }
}
