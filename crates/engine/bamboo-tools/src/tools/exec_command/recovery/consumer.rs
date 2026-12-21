//! Exercise saved data as a consumer, without executing a submitted program.
//! The request can supply independent examples. Otherwise run the same
//! lookups against successive versions and report compatibility only.
use super::{
    acceptance::Plan,
    profile::{Profile, Scalar, POINTER_LIMIT},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

const CASES: usize = 16;
const MAX_DATA: usize = super::FILE_LIMIT;
const MAX_LINES: usize = 65536;
const MAX_FIELD: usize = POINTER_LIMIT;

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Operation {
    JsonPointer,
    JsonEqual,
    RegexSearch,
    LineLookup,
    #[serde(skip_deserializing)]
    ExactText,
    #[serde(skip_deserializing)]
    UserConstraint,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    input: String,
    expected: Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Examples {
    target: PathBuf,
    plan: Operation,
    cases: Vec<Case>,
}

impl Examples {
    pub(super) fn parse(line: &str) -> Option<Self> {
        if line.len() > 16 * 1024 || !Profile::can_materialize(line.as_bytes()) {
            return None;
        }
        let examples: Self = serde_json::from_str(line).ok()?;
        if !examples.target.is_absolute() || !(1..=CASES).contains(&examples.cases.len()) {
            return None;
        }
        for (i, case) in examples.cases.iter().enumerate() {
            if case.input.len() > MAX_FIELD
                || examples.cases[..i].iter().any(|c| c.input == case.input)
            {
                return None;
            }
            let valid = match examples.plan {
                Operation::JsonPointer => valid_pointer(&case.input) && scalar(&case.expected),
                Operation::JsonEqual => case.input.is_empty() && exact_value(&case.expected),
                Operation::RegexSearch => case.expected.is_boolean(),
                Operation::LineLookup => {
                    case.input
                        .parse::<usize>()
                        .is_ok_and(|n| n.to_string() == case.input)
                        && case.expected.is_string()
                        && scalar(&case.expected)
                }
                Operation::ExactText | Operation::UserConstraint => false,
            };
            if !valid {
                return None;
            }
        }
        Some(examples)
    }
    pub(super) fn for_path(&self, path: &Path) -> Option<&Self> {
        (path.as_os_str() == self.target.as_os_str()).then_some(self)
    }
}

// Bounded, typed equality for the full saved JSON value. Member order is
// immaterial. Arrays, extra keys, missing values and types all matter.
// Neither floating point nor duplicate object keys can certify equality.
fn exact_value(value: &Value) -> bool {
    match value {
        Value::Number(n) => n.is_u64() || n.is_i64(),
        Value::Array(a) => a.iter().all(exact_value),
        Value::Object(o) => o.values().all(exact_value),
        _ => true,
    }
}

fn compare_document(expected: &Value, data: &[u8]) -> Result<usize, &'static str> {
    // Keep materialization separate from the much larger streaming limit.
    if data.len() > 64 * 1024 || !Profile::can_materialize(data) {
        return Err("ambiguous_or_unsupported");
    }
    let document: Value = serde_json::from_slice(data).map_err(|_| "invalid_json")?;
    if !exact_value(&document) {
        return Err("unsupported_number");
    }
    Ok(usize::from(&document == expected))
}

fn scalar(v: &Value) -> bool {
    v.is_boolean()
        || v.is_null()
        || v.is_i64()
        || v.is_u64()
        || v.as_str().is_some_and(|s| s.len() <= MAX_FIELD)
}

pub(super) fn valid_pointer(s: &str) -> bool {
    (s.is_empty() || s.starts_with('/'))
        && s.split('~')
            .skip(1)
            .all(|part| part.starts_with('0') || part.starts_with('1'))
}

#[derive(Clone, Copy, Serialize)]
pub(super) struct Report {
    source: &'static str,
    plan: Operation,
    cases: usize,
    matched: Option<usize>,
    pub(super) verdict: &'static str,
    baseline: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    population: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    strategy: Option<&'static str>,
}

impl Report {
    // Only a consumer bound to an original request can settle a user
    // condition. A comparison to a prior version is descriptive only.
    pub(super) fn verifies_document(self) -> bool {
        self.verdict == "pass" && matches!(self.plan, Operation::JsonEqual | Operation::ExactText)
    }

    pub(super) fn user_result(self) -> Option<(usize, Option<usize>)> {
        matches!(self.source, "user_examples" | "user_constraint")
            .then_some((self.cases, self.matched))
    }

    pub(super) fn prompt(self) -> Self {
        Self {
            population: None,
            ..self
        }
    }

    pub(super) fn constraint(matched: Option<bool>) -> Self {
        Self {
            source: "user_constraint",
            ..Self::result(
                Operation::UserConstraint,
                1,
                None,
                matched.map(usize::from).ok_or("unsupported_output"),
            )
        }
    }

    pub(super) fn exact_text(matched: Option<bool>) -> Self {
        Self::result(
            Operation::ExactText,
            1,
            None,
            matched.map(usize::from).ok_or("unsupported_text"),
        )
    }

    fn result(
        plan: Operation,
        cases: usize,
        prior: Option<(usize, &Controls)>,
        result: Result<usize, &'static str>,
    ) -> Self {
        let verdict = match (result, prior) {
            (Err(_), _) => "inconclusive",
            (Ok(n), None) if n == cases => "pass",
            (Ok(_), None) => "fail",
            (Ok(n), Some(_)) if n == cases => "unchanged",
            (Ok(_), Some(_)) => "changed",
        };
        Self {
            source: if prior.is_some() {
                "prior_version"
            } else {
                "user_examples"
            },
            plan,
            cases,
            matched: result.ok(),
            verdict,
            baseline: prior.map(|(id, _)| id),
            reason: result.err(),
            population: prior.map(|(_, old)| old.population),
            strategy: prior.map(|_| "spread"),
        }
    }
}

struct Check {
    input: String,
    expected: [u8; 32],
}

fn fingerprint(value: Scalar<'_>) -> [u8; 32] {
    let (kind, text) = match value {
        Scalar::String(s) => (0, s),
        Scalar::Literal(s) => (1, s),
    };
    Sha256::new()
        .chain_update([kind])
        .chain_update(text.as_bytes())
        .finalize()
        .into()
}

impl From<&Case> for Check {
    fn from(case: &Case) -> Self {
        let expected = match case.expected.as_str() {
            Some(value) => fingerprint(Scalar::String(value)),
            None => fingerprint(Scalar::Literal(&case.expected.to_string())),
        };
        Self {
            input: case.input.clone(),
            expected,
        }
    }
}

// The previous version's private controls never change while examining
// its successor. Keep just the first, last and 14 lowest-priority interior
// selectors, in file order for ranking. SplitMix64 distributes those probes
// deterministically across the file without knowing its length in advance.
pub(super) struct Controls {
    plan: Operation,
    population: usize,
    cases: Vec<Check>,
    ranks: Vec<u64>,
}

fn rank(ordinal: usize) -> u64 {
    let mut z = (ordinal as u64).wrapping_add(0x9e3779b97f4a7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
    z ^ (z >> 31)
}

impl Controls {
    fn new(plan: Operation) -> Self {
        Self {
            plan,
            population: 0,
            cases: Vec::with_capacity(CASES),
            ranks: Vec::with_capacity(CASES - 2),
        }
    }
    fn observe(&mut self, input: &str, expected: [u8; 32]) {
        // Slot 0 is fixed and slot 1 is always the newest observation.
        if self.population < CASES {
            self.cases.push(Check {
                input: input.to_owned(),
                expected,
            });
            if self.population >= 2 {
                self.ranks.push(rank(self.population - 1));
                self.cases.swap(1, self.population);
            }
        } else {
            let score = rank(self.population - 1);
            if let Some((i, &worst)) = self.ranks.iter().enumerate().max_by_key(|(_, v)| **v) {
                if score < worst {
                    self.ranks[i] = score;
                    self.cases.swap(1, i + 2);
                }
            }
            input.clone_into(&mut self.cases[1].input);
            self.cases[1].expected = expected;
        }
        self.population += 1;
    }
}

fn regex(cases: &[Case], data: &[u8]) -> Result<usize, &'static str> {
    if data.len() > 4096 {
        return Err("pattern_limit");
    }
    let text = std::str::from_utf8(data).map_err(|_| "unsupported_text")?;
    let pattern = regex::RegexBuilder::new(
        text.strip_suffix("\r\n")
            .or_else(|| text.strip_suffix('\n'))
            .unwrap_or(text),
    )
    .nest_limit(32)
    .size_limit(256 * 1024)
    .dfa_size_limit(256 * 1024)
    .build()
    .map_err(|_| "unsupported_pattern")?;
    Ok(cases
        .iter()
        .filter(|c| Some(pattern.is_match(&c.input)) == c.expected.as_bool())
        .count())
}

fn visit(
    plan: Operation,
    data: &[u8],
    mut observe: impl FnMut(&str, Option<Scalar<'_>>),
) -> Result<(), &'static str> {
    if data.len() > MAX_DATA {
        return Err("byte_limit");
    }
    match plan {
        Operation::JsonPointer => Profile::visit_scalars(data, observe),
        Operation::LineLookup => {
            let text = std::str::from_utf8(data).map_err(|_| "unsupported_text")?;
            if text.contains('\0') {
                return Err("unsupported_text");
            }
            let mut index = String::new();
            for (i, line) in text.lines().enumerate() {
                use std::fmt::Write;
                if i >= MAX_LINES {
                    return Err("line_limit");
                }
                index.clear();
                let _ = write!(index, "{i}");
                observe(&index, Some(Scalar::String(line)));
            }
            Ok(())
        }
        _ => Err("unsupported_plan"),
    }
}

// A single traversal tests the immutable controls and assembles a small
// sample for the next revision. Never retain partial matches or controls
// after a scan failure, including malformed data beyond the last case.
pub(super) fn evaluate(
    kind: Plan,
    examples: Option<&Examples>,
    prior: Option<(usize, &Controls)>,
    data: &[u8],
) -> (Option<Report>, Option<Controls>, Option<&'static str>) {
    let manual;
    let (plan, cases, prior) = if let Some(spec) = examples {
        if matches!(spec.plan, Operation::RegexSearch | Operation::JsonEqual) {
            let result = if spec.plan == Operation::JsonEqual {
                // The parser requires one case with the root selector.
                compare_document(&spec.cases[0].expected, data)
            } else {
                regex(&spec.cases, data)
            };
            return (
                Some(Report::result(spec.plan, spec.cases.len(), None, result)),
                None,
                None,
            );
        }
        manual = spec.cases.iter().map(Check::from).collect::<Vec<_>>();
        (spec.plan, manual.as_slice(), None)
    } else if let Some((_, old)) = prior {
        (old.plan, old.cases.as_slice(), prior)
    } else {
        let plan = match kind {
            Plan::UniqueJson => Operation::JsonPointer,
            Plan::Nonblank
            | Plan::RectangularCsv
            | Plan::RectangularTsv
            | Plan::UniqueJsonLines => Operation::LineLookup,
        };
        (plan, &[][..], None)
    };
    let mut next = examples.is_none().then(|| Controls::new(plan));
    let mut matched = 0;
    let mut unsupported_number = false;
    let result = visit(plan, data, |input, value| {
        let case = cases.iter().find(|c| c.input == input);
        let Some(value) = value else {
            unsupported_number |= case.is_some();
            return;
        };
        let automatic = next.is_some()
            && !(plan == Operation::LineLookup && matches!(value, Scalar::String("")));
        if case.is_none() && !automatic {
            return;
        }
        let observed = fingerprint(value);
        if case.is_some_and(|c| c.expected == observed) {
            matched += 1;
        }
        if automatic {
            if let Some(sample) = next.as_mut() {
                sample.observe(input, observed);
            }
        }
    });
    let report = (!cases.is_empty()).then(|| {
        Report::result(
            plan,
            cases.len(),
            prior,
            result.and(if unsupported_number {
                Err("unsupported_number")
            } else {
                Ok(matched)
            }),
        )
    });
    let controls = next.filter(|c| result.is_ok() && !c.cases.is_empty());
    let reason = report.is_none().then(|| match result {
        Err(reason) => reason,
        Ok(()) if controls.is_some() => "no_baseline",
        Ok(()) => "no_eligible_cases",
    });
    (report, controls, reason)
}

#[cfg(test)]
#[path = "consumer_tests.rs"]
mod tests;
