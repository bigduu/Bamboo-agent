//! Exercise saved data as a consumer, without executing a submitted program.
//! The request can supply independent examples. Otherwise run the same
//! lookups against successive versions and report compatibility only.
use super::{acceptance::Plan, profile::Profile};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::{Path, PathBuf};

const CASES: usize = 16;
const MAX_DATA: usize = 256 * 1024;
const MAX_FIELD: usize = 256;

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Operation {
    JsonPointer,
    RegexSearch,
    LineLookup,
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
    pub(super) fn from_request(request: &str) -> Option<Self> {
        let mut lines = request
            .lines()
            .filter_map(|s| s.strip_prefix("BAMBOO_CHECKS "));
        let line = lines.next()?;
        if lines.next().is_some() || line.len() > 16 * 1024 || !unique(line.as_bytes()) {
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
                Operation::RegexSearch => case.expected.is_boolean(),
                Operation::LineLookup => {
                    case.input
                        .parse::<usize>()
                        .is_ok_and(|n| n.to_string() == case.input)
                        && case.expected.is_string()
                        && scalar(&case.expected)
                }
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

fn unique(data: &[u8]) -> bool {
    Profile::can_materialize(data)
}

fn scalar(v: &Value) -> bool {
    v.is_boolean()
        || v.is_null()
        || v.is_i64()
        || v.is_u64()
        || v.as_str().is_some_and(|s| s.len() <= MAX_FIELD)
}

fn valid_pointer(s: &str) -> bool {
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
}

// Bounded private control population. It is never serialized or shared
// between paths. An observation cannot set the expectations for its own check.
pub(super) struct Controls {
    plan: Operation,
    cases: Vec<Case>,
}

impl Controls {
    pub(super) fn snapshot(plan: Plan, data: &[u8]) -> Option<Self> {
        if data.len() > MAX_DATA {
            return None;
        }
        let mut cases = Vec::new();
        let plan = match plan {
            Plan::UniqueJson if unique(data) => {
                let doc: Value = serde_json::from_slice(data).ok()?;
                sample(&doc, "", &mut cases);
                Operation::JsonPointer
            }
            Plan::RectangularCsv | Plan::RectangularTsv | Plan::UniqueJsonLines => {
                // Physical lines only. No inference about headers or quoting.
                let text = std::str::from_utf8(data).ok()?;
                for (i, line) in text
                    .lines()
                    .enumerate()
                    .filter(|(_, s)| !s.is_empty() && s.len() <= MAX_FIELD)
                    .take(CASES)
                {
                    cases.push(Case {
                        input: i.to_string(),
                        expected: Value::String(line.to_owned()),
                    });
                }
                Operation::LineLookup
            }
            _ => return None,
        };
        (!cases.is_empty()).then_some(Self { plan, cases })
    }
}

fn sample(doc: &Value, path: &str, cases: &mut Vec<Case>) {
    if path.len() > MAX_FIELD || cases.len() >= CASES {
        return;
    }
    match doc {
        Value::Object(map) => {
            for (key, v) in map {
                if cases.len() >= CASES {
                    break;
                }
                if key.len() <= MAX_FIELD {
                    sample(
                        v,
                        &format!("{path}/{}", key.replace('~', "~0").replace('/', "~1")),
                        cases,
                    );
                }
            }
        }
        Value::Array(items) => {
            for (index, v) in items.iter().enumerate() {
                if cases.len() >= CASES {
                    break;
                }
                sample(v, &format!("{path}/{index}"), cases);
            }
        }
        _ if scalar(doc) => cases.push(Case {
            input: path.to_owned(),
            expected: doc.clone(),
        }),
        _ => {}
    }
}

pub(super) fn run(
    examples: Option<&Examples>,
    prior: Option<(usize, &Controls)>,
    data: &[u8],
) -> Option<Report> {
    let (plan, cases, baseline) = if let Some(spec) = examples {
        (spec.plan, &spec.cases, None)
    } else {
        let (id, controls) = prior?;
        (controls.plan, &controls.cases, Some(id))
    };
    let matched = execute(plan, cases, data);
    let verdict = match (matched, baseline) {
        (None, _) => "inconclusive",
        (Some(n), None) if n == cases.len() => "pass",
        (Some(_), None) => "fail",
        (Some(n), Some(_)) if n == cases.len() => "unchanged",
        (Some(_), Some(_)) => "changed",
    };
    Some(Report {
        source: if baseline.is_some() {
            "prior_version"
        } else {
            "user_examples"
        },
        plan,
        cases: cases.len(),
        matched,
        verdict,
        baseline,
    })
}

fn execute(plan: Operation, cases: &[Case], data: &[u8]) -> Option<usize> {
    if data.len() > MAX_DATA {
        return None;
    }
    let text = std::str::from_utf8(data).ok()?;
    match plan {
        Operation::JsonPointer => {
            if !unique(data) {
                return None;
            }
            let doc: Value = serde_json::from_slice(data).ok()?;
            Some(
                cases
                    .iter()
                    .filter(|c| doc.pointer(&c.input) == Some(&c.expected))
                    .count(),
            )
        }
        Operation::LineLookup => {
            let lines: Vec<_> = text.lines().collect();
            Some(
                cases
                    .iter()
                    .filter(|c| {
                        c.input
                            .parse::<usize>()
                            .ok()
                            .and_then(|i| lines.get(i).copied())
                            == c.expected.as_str()
                    })
                    .count(),
            )
        }
        Operation::RegexSearch => {
            if data.len() > 4096 {
                return None;
            }
            let pattern = regex::RegexBuilder::new(
                text.strip_suffix("\r\n")
                    .or_else(|| text.strip_suffix('\n'))
                    .unwrap_or(text),
            )
            .nest_limit(32)
            .size_limit(256 * 1024)
            .dfa_size_limit(256 * 1024)
            .build()
            .ok()?;
            Some(
                cases
                    .iter()
                    .filter(|c| Some(pattern.is_match(&c.input)) == c.expected.as_bool())
                    .count(),
            )
        }
    }
}

#[cfg(test)]
#[path = "consumer_tests.rs"]
mod tests;
