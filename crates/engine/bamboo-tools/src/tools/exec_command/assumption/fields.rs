//! Restricted, complete scalar reports. Never serialize keys or values. The
//! caller must first verify success, complete capture and the initial delivery.
use super::Check;
use std::collections::BTreeMap;

const MAX_BYTES: usize = 4096;
const MAX_FIELDS: usize = u32::BITS as usize;
const MAX_KEY: usize = 64;
const MAX_ENVELOPE: usize = 32 * 1024;
const MARKER: &str = "BAMBOO_OBSERVATION";
const ACCEPTANCE: &str = "BAMBOO_ACCEPTANCE";

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(in crate::tools::exec_command) enum Problem {
    Incomplete,
    Unsuccessful,
    TooLarge,
    InvalidFormat,
    Ambiguous,
    MixedOutput,
    MissingField,
    TypeMismatch,
    InvalidContrast,
    UntrustedSource,
    CandidateUnavailable,
    UnsupportedMetric,
}

#[derive(Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(untagged)]
pub(in crate::tools::exec_command) enum Scalar {
    Integer(i64),
    Boolean(bool),
}

impl Scalar {
    fn parse(value: &str) -> Option<Self> {
        match value {
            "true" => Some(Self::Boolean(true)),
            "false" => Some(Self::Boolean(false)),
            _ => {
                let n = value.parse::<i64>().ok()?;
                // Enforce canonical decimal notation, including zero.
                (n.to_string() == value).then_some(Self::Integer(n))
            }
        }
    }

    fn same_type(self, other: Self) -> bool {
        std::mem::discriminant(&self) == std::mem::discriminant(&other)
    }

    // A lexical veto only. The sign may be a unary operator, so even a
    // matching magnitude is suspect. This does not establish independence.
    fn shared(self, cmd: &str) -> bool {
        let boundary = |ch: char| !(ch.is_ascii_alphanumeric() || ch == '_');
        if cmd.split(boundary).any(|word| match self {
            Self::Boolean(b) => word.eq_ignore_ascii_case(if b { "true" } else { "false" }),
            Self::Integer(n) => numeric_literal(word, n.unsigned_abs()),
        }) {
            return true;
        }
        let Self::Integer(n) = self else {
            return false;
        };
        // Shell arithmetic may also spell a number as base#digits.
        cmd.split(|ch| ch != '#' && boundary(ch))
            .filter_map(|word| word.split_once('#'))
            .any(|(base, digits)| {
                base.parse::<u32>().is_ok_and(|radix| {
                    (2..=36).contains(&radix)
                        && u64::from_str_radix(digits, radix) == Ok(n.unsigned_abs())
                })
            })
    }
}

fn numeric_literal(word: &str, target: u64) -> bool {
    if !word.starts_with(|ch: char| ch.is_ascii_digit()) {
        return false;
    }
    let word = word.replace('_', "").to_ascii_lowercase();
    let matches = |digits: &str, radix| u64::from_str_radix(digits, radix) == Ok(target);
    for (prefix, radix) in [("0x", 16), ("0o", 8), ("0b", 2)] {
        if let Some(digits) = word.strip_prefix(prefix) {
            return matches(digits, radix);
        }
    }
    matches(&word, 10) || (word.starts_with('0') && matches(&word, 8))
}

#[derive(Clone)]
pub(in crate::tools::exec_command) struct Fields {
    values: BTreeMap<String, Scalar>,
    tagged: bool,
}

fn identifier(key: &str) -> bool {
    key.starts_with(|ch: char| ch.is_ascii_alphabetic() || ch == '_')
        && key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

/// A compound forecast such as "ready=true count=4" can otherwise look
/// like exact text because "true count=4" is not a boolean. Require two
/// leading assignments, leaving ordinary prose, URLs and paths alone.
pub(super) fn multiple_assignments(text: &str) -> bool {
    let separator = |ch: char| ch.is_whitespace() || matches!(ch, ',' | ';' | '&' | '|');
    let Some((key, value)) = text.split_once(['=', ':']) else {
        return false;
    };
    let Some((first, rest)) = value.trim_start().split_once(separator) else {
        return false;
    };
    identifier(key.trim_end())
        && (Scalar::parse(first).is_some()
            || (text[key.len()..].starts_with('=') && identifier(first)))
        && rest
            .trim_start_matches(separator)
            .split_once(['=', ':'])
            .is_some_and(|(next, value)| identifier(next.trim_end()) && !value.starts_with("//"))
}

/// Reserve the structured protocol before observing output. A malformed
/// numeric prediction must not fall through to an exact-text verdict.
pub(in crate::tools::exec_command) fn is_structured_prediction(
    expected: &str,
    alternative: &str,
) -> bool {
    [expected, alternative].iter().any(|s| {
        let s = s.trim_start();
        s.starts_with('{')
            || s.split_once(['=', ':']).is_some_and(|(key, value)| {
                let v = value.trim_start();
                identifier(key.trim_end())
                    && (v.starts_with(|c: char| c.is_ascii_digit() || matches!(c, '-' | '+' | '.'))
                        || v.eq_ignore_ascii_case("true")
                        || v.eq_ignore_ascii_case("false"))
            })
    })
}

pub(in crate::tools::exec_command) fn extract(output: &str) -> Option<Fields> {
    measure(output).ok()
}

pub(super) fn reserved(text: &str) -> bool {
    text.contains(MARKER) || text.contains(ACCEPTANCE)
}

// Never pick a line by searching for a predicted value. An explicit record
// must be unique and cannot override a second assignment to the same field.
pub(super) fn measure(output: &str) -> Result<Fields, Problem> {
    if output.len() <= MAX_ENVELOPE && reserved(output) {
        return tagged(output, MARKER, ACCEPTANCE);
    }
    decode(output, false).map_err(|reason| {
        if reason == Problem::InvalidFormat && output.lines().nth(1).is_some() {
            Problem::MixedOutput
        } else {
            reason
        }
    })
}

pub(in crate::tools::exec_command) fn acceptance(output: &str) -> Result<Fields, Problem> {
    tagged(output, ACCEPTANCE, MARKER)
}

fn tagged(output: &str, label: &str, other: &str) -> Result<Fields, Problem> {
    if output.len() > MAX_ENVELOPE {
        return Err(Problem::TooLarge);
    }
    if output.matches(label).nth(1).is_some() || output.contains(other) {
        return Err(Problem::Ambiguous);
    }
    let record = output
        .lines()
        .find_map(|line| line.strip_prefix(label)?.strip_prefix(' '))
        .ok_or(Problem::InvalidFormat)?;
    if record.trim() != record || (!record.starts_with('{') && !record.contains('=')) {
        return Err(Problem::InvalidFormat);
    }
    let fields = decode(record, true)?;
    let mut diagnostics = String::with_capacity(output.len());
    for line in output.lines() {
        if line.contains('\u{fffd}') || line.chars().any(|c| c.is_control() && c != '\t') {
            return Err(Problem::InvalidFormat);
        }
        if !line.starts_with(label) {
            diagnostics.push_str(line);
            diagnostics.push('\n');
        }
    }
    // Whitespace between a JSON member name and its colon may span lines.
    if fields.conflicts(&diagnostics) {
        return Err(Problem::Ambiguous);
    }
    Ok(fields)
}

// The same strict scalar grammar applies to bare reports, forecasts and
// the single record in a log. A forecast never selects the log protocol.
fn decode(output: &str, tagged: bool) -> Result<Fields, Problem> {
    use Problem::{Ambiguous, InvalidFormat, TooLarge};
    if output.len() > MAX_BYTES {
        return Err(TooLarge);
    }
    if !output.is_ascii() {
        return Err(InvalidFormat);
    }
    let text = output.replace("\r\n", "\n");
    if text.bytes().any(|b| b.is_ascii_control() && b != b'\n') {
        return Err(InvalidFormat);
    }
    let mut fields = BTreeMap::new();
    let mut add = |key: &str, value: &str| {
        if fields.len() == MAX_FIELDS || key.len() > MAX_KEY {
            return Err(TooLarge);
        }
        if !identifier(key) {
            return Err(InvalidFormat);
        }
        fields
            .insert(key.to_owned(), Scalar::parse(value).ok_or(InvalidFormat)?)
            .is_none()
            .then_some(())
            .ok_or(Ambiguous)
    };
    if let Some(body) = text.trim().strip_prefix('{') {
        // Only an unescaped quoted identifier and a scalar are legal in
        // each member. No nested or string values can contain delimiters.
        for member in body.strip_suffix('}').ok_or(InvalidFormat)?.split(',') {
            let (key, value) = member.split_once(':').ok_or(InvalidFormat)?;
            add(
                key.trim()
                    .strip_prefix('"')
                    .and_then(|s| s.strip_suffix('"'))
                    .ok_or(InvalidFormat)?,
                value.trim(),
            )?;
        }
    } else {
        let separator = if text.contains('=') { '=' } else { ':' };
        for line in text.strip_suffix('\n').unwrap_or(&text).split('\n') {
            let (key, value) = line.split_once(separator).ok_or(InvalidFormat)?;
            add(key.trim_end(), value.trim_start())?;
        }
    }
    Ok(Fields {
        values: fields,
        tagged,
    })
}

impl Fields {
    pub(in crate::tools::exec_command) fn len(&self) -> usize {
        self.values.len()
    }

    // Expose only the single value for a previously admitted original-input
    // comparison. Do not propagate the observation name to the output.
    pub(in crate::tools::exec_command) fn single_value(&self) -> Option<Scalar> {
        if self.len() != 1 {
            return None;
        }
        self.values.values().next().copied()
    }

    pub(in crate::tools::exec_command) fn tagged(&self) -> bool {
        self.tagged
    }

    fn conflicts(&self, line: &str) -> bool {
        line.match_indices([':', '=']).any(|(i, _)| {
            let left = line[..i].trim_end();
            // Escaped names may alias a measured identifier. Ambiguous
            // diagnostic assignments must not endorse the selected value.
            if left
                .strip_suffix('"')
                .and_then(|s| s.rsplit_once('"'))
                .is_some_and(|(_, key)| key.contains('\\'))
            {
                return true;
            }
            let prefix = left.trim_end_matches(['"', '\'']);
            let key = prefix
                .rsplit(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                .next()
                .unwrap_or("");
            self.values.contains_key(key)
        })
    }

    pub(in crate::tools::exec_command) fn same_values(&self, other: &Self) -> Option<bool> {
        self.values
            .keys()
            .eq(other.values.keys())
            .then(|| self.values == other.values)
    }

    // The low bit is the first field in sorted key order. A change of
    // population cannot be confused with passing a smaller set of checks.
    pub(in crate::tools::exec_command) fn matches(
        &self,
        actual: &Self,
        cmd: &str,
    ) -> Result<u32, &'static str> {
        if !self.values.keys().eq(actual.values.keys()) {
            return Err("coverage_changed");
        }
        let pairs = self.values.values().zip(actual.values.values());
        if pairs
            .clone()
            .any(|(expected, value)| !expected.same_type(*value))
        {
            return Err("type_mismatch");
        }
        let mut passed = 0;
        for (i, (expected, value)) in pairs.enumerate() {
            if value.shared(cmd) {
                return Err("shared_literal");
            }
            if expected == value {
                passed |= 1 << i;
            }
        }
        Ok(passed)
    }

    fn prediction(text: &str) -> Option<(String, Scalar)> {
        let fields = decode(text, false).ok()?;
        if fields.len() != 1 {
            return None;
        }
        fields.values.into_iter().next()
    }

    fn contrast(expected: &str, alternative: &str) -> Option<(String, Scalar, Scalar)> {
        let (key, yes) = Self::prediction(expected)?;
        let (other_key, no) = Self::prediction(alternative)?;
        (key == other_key && yes.same_type(no) && yes != no).then_some((key, yes, no))
    }

    pub(super) fn host_metric(expected: &str, alternative: &str) -> Option<&'static str> {
        let (key, yes, no) = Self::contrast(expected, alternative)?;
        let counts = matches!((yes,no),(Scalar::Integer(a),Scalar::Integer(b)) if a>=0 && b>=0);
        match key.as_str() {
            "host_bytes" if counts => Some("host_bytes"),
            "host_lines" if counts => Some("host_lines"),
            "host_json_items" if counts => Some("host_json_items"),
            "host_nonblank" if matches!(yes, Scalar::Boolean(_)) => Some("host_nonblank"),
            _ => None,
        }
    }

    pub(super) fn reserves_metric(line: &str) -> bool {
        Self::prediction(line).is_some_and(|(key, _)| {
            matches!(
                key.as_str(),
                "host_bytes" | "host_lines" | "host_json_items" | "host_nonblank"
            )
        })
    }

    pub(super) fn check_profile(
        expected: &str,
        alternative: &str,
        profile: super::super::recovery::Profile,
    ) -> Result<Check, Problem> {
        let (_, yes, no) = Self::contrast(expected, alternative).ok_or(Problem::InvalidContrast)?;
        let observed = match Self::host_metric(expected, alternative) {
            Some("host_bytes") => Scalar::Integer(profile.bytes as i64),
            Some("host_lines") => {
                Scalar::Integer(profile.lines.ok_or(Problem::UnsupportedMetric)? as i64)
            }
            Some("host_json_items") => {
                Scalar::Integer(profile.json_items.ok_or(Problem::UnsupportedMetric)? as i64)
            }
            Some("host_nonblank") => Scalar::Boolean(profile.nonblank),
            _ => return Err(Problem::InvalidContrast),
        };
        Ok(if observed == yes {
            Check::Expected
        } else if observed == no {
            Check::Alternative
        } else {
            Check::Neither
        })
    }

    pub(super) fn valid_contrast(expected: &str, alternative: &str) -> bool {
        Self::contrast(expected, alternative).is_some()
    }

    pub(in crate::tools::exec_command) fn evaluate(
        &self,
        expected: &str,
        alternative: &str,
        cmd: &str,
    ) -> Result<Check, Problem> {
        let (key, yes, no) =
            Self::contrast(expected, alternative).ok_or(Problem::InvalidContrast)?;
        let observed = *self.values.get(&key).ok_or(Problem::MissingField)?;
        if !yes.same_type(observed) {
            return Err(Problem::TypeMismatch);
        }
        Ok(if observed != yes && observed != no {
            Check::Neither
        } else if observed.shared(cmd) {
            Check::SharedLiteral
        } else if observed == yes {
            Check::Expected
        } else {
            Check::Alternative
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn predictions_choose_protocol_before_observation() {
        for field in [
            "n=1",
            "n: false",
            r#"{"ready":true}"#,
            "n=-0",
            "n=1.0",
            "n=+2",
        ] {
            assert!(is_structured_prediction(field, "other"));
            assert!(is_structured_prediction("other", field));
        }
        for text in [
            "north",
            "https://service?q=1",
            "state: open",
            "/tmp/n=3",
            "12",
        ] {
            assert!(!is_structured_prediction(text, "absent"));
            assert_eq!(
                extract("n=3").unwrap().evaluate(text, "absent", "read"),
                Err(Problem::InvalidContrast)
            );
        }
    }

    #[test]
    fn a_named_precommitted_field_can_discriminate_even_with_other_fields() {
        let report = extract("ready: true\r\nitems: -15\r\n").unwrap();
        let json = extract("{\n\"items\":-15,\n\"ready\":true\n}").unwrap();
        assert_eq!(report.len(), 2);
        assert_eq!(report.same_values(&json), Some(true));
        assert_eq!(
            report.same_values(&extract("ready=true\nitems=0").unwrap()),
            Some(false)
        );
        assert_eq!(report.same_values(&extract("ready=true").unwrap()), None);
        assert_eq!(
            json.evaluate("items=-15", "items=15", "read"),
            Ok(Check::Expected)
        );
        assert_eq!(
            json.evaluate("items=2", r#"{"items":-15}"#, "read"),
            Ok(Check::Alternative)
        );
        assert_eq!(
            report.evaluate("items=1", "items=5", "read"),
            Ok(Check::Neither)
        );
        assert_eq!(
            report.evaluate("ready:true", "ready:false", "read"),
            Ok(Check::Expected)
        );
    }

    #[test]
    fn absent_ambiguous_or_mixed_forecasts_cannot_discriminate() {
        let data = extract("x=1\ny=2").unwrap();
        for (yes, no) in [
            ("x=1", "y=2"),
            ("x=1", "x: 1"),
            ("x=1", "x=true"),
            ("x=true", "x=false"),
            ("z=1", "z=3"),
            ("x=1\ny=2", "x=2"),
            ("x=1", "x=0.0"),
            ("x=1", "false"),
            ("x=1", "x=-0"),
        ] {
            assert!(data.evaluate(yes, no, "read").is_err());
        }
    }

    #[test]
    fn reject_whole_report_on_any_malformed_or_unsupported_input() {
        for text in [
            "",
            "{}",
            "a=1\n\na=2",
            "a=1\na=1",
            "a=1\na=2",
            "a=1\nb:2",
            "ok\na=1",
            "a=1\nend",
            "a = 1 b=2",
            "a=1\r",
            "a=1\n\n",
            "a\t=2",
            "a=2\u{0}",
            "a=1\u{1b}[m",
            "a=2\u{fffd}",
            "a=0.0",
            "a=1e2",
            "a=-0",
            "a=0x1",
            "a=+1",
            "a=01",
            "a=9223372036854775808",
            "a=NaN",
            "a=True",
            "a=null",
            r#"{"a":1,"a":2}"#,
            r#"{"a":1,"\u0061":1}"#,
            r#"{"a":1,"b":{"x":0}}"#,
            r#"{"a":1,"b":"true"}"#,
            r#"{"a":1}{}"#,
            r#"{"a":1,"b":2"#,
            r#"{"a":1,}"#,
            r#"{"a":-0}"#,
            r#"{"a":1.5}"#,
            r#"{"a":true} warning"#,
        ] {
            assert!(extract(text).is_none(), "{text:?}");
        }
    }

    #[test]
    fn limits_reject_oversized_reports_instead_of_matching_a_prefix() {
        let mut data = (0..MAX_FIELDS)
            .map(|i| format!("a{i}={i}\n"))
            .collect::<String>();
        assert_eq!(extract(&data).unwrap().len(), MAX_FIELDS);
        data.push_str("z=0");
        assert!(extract(&data).is_none());
        assert!(extract(&format!("{}=1", "a".repeat(MAX_KEY + 1))).is_none());
        assert!(extract(&format!("a={}1", " ".repeat(MAX_BYTES))).is_none());
    }

    #[test]
    fn veto_command_literals_by_value_without_substring_matching() {
        let fields = extract("m=42\nready=false").unwrap();
        for cmd in [
            "echo m=42",
            "n=-42",
            "n=0X2A",
            "n=0o52",
            "n=052",
            "n=0b10_1010",
            "n=4_2",
            "n=16#2a",
        ] {
            assert_eq!(
                fields.evaluate("m=1", "m=42", cmd),
                Ok(Check::SharedLiteral),
                "{cmd}"
            );
        }
        assert_eq!(
            fields.evaluate("m=42", "m=1", "inspect 142 420 0x2a0"),
            Ok(Check::Expected)
        );
        assert_eq!(
            fields.evaluate("ready=true", "ready=false", "print(False)"),
            Ok(Check::SharedLiteral)
        );
        assert_eq!(
            fields.evaluate("ready=true", "ready=false", "cat falsehood"),
            Ok(Check::Alternative)
        );
    }
}
