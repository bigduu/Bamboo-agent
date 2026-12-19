//! Fixed, bounded relational operation on data, with no executable predicates.
use serde::Serialize;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

const MAX_HEADS: usize = 256;
const MAX_CHECKS: usize = 2048;
const MAX_FAILURES: usize = 128;
const MAX_ERRORS: usize = 16;

#[derive(Default, Serialize)]
pub(super) struct Report<'a> {
    rows: Vec<FailingPr<'a>>,
    omitted: Omissions,
    errors: Vec<ErrorRow>,
    errors_omitted: usize,
    incomplete: bool,
}

#[derive(Default, Serialize)]
struct Omissions {
    duplicate_heads: usize,
    duplicate_checks: usize,
    stale: usize,
    passed: usize,
    pending: usize,
    excess_failures: usize,
}

#[derive(Serialize)]
struct FailingPr<'a> {
    pr: u64,
    head: &'a str,
    head_row: usize,
    failed: Vec<Failure>,
}

#[derive(Serialize)]
struct Failure {
    check: u64,
    check_row: usize,
}

#[derive(Serialize)]
struct ErrorRow {
    kind: &'static str,
    table: &'static str,
    row: usize,
    pr: Option<u64>,
}

impl Report<'_> {
    fn error(&mut self, kind: &'static str, table: &'static str, row: usize, pr: Option<u64>) {
        self.incomplete = true;
        if self.errors.len() == MAX_ERRORS {
            self.errors_omitted += 1;
        } else {
            self.errors.push(ErrorRow {
                kind,
                table,
                row,
                pr,
            });
        }
    }
}

fn id(value: &Value) -> Option<u64> {
    value
        .as_u64()
        .filter(|n| (1..=(1u64 << 53) - 1).contains(n))
}

fn head(value: &Value) -> Option<&str> {
    value.as_str()?.strip_prefix("commit:").filter(|s| {
        s.len() == 40
            && s.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    })
}

pub(super) fn reduce(input: &Value) -> Result<Report<'_>, &'static str> {
    let (Some(heads), Some(checks)) = (input["heads"].as_array(), input["checks"].as_array())
    else {
        return Err("expected heads and checks arrays");
    };
    if heads.len() > MAX_HEADS || checks.len() > MAX_CHECKS {
        return Err("MCP snapshot row limit exceeded");
    }
    let mut report = Report::default();
    let mut current = BTreeMap::new();
    let mut ambiguous = BTreeSet::new();
    for (row, item) in heads.iter().enumerate() {
        let pr = id(&item["pr"]);
        let (Some(number), Some(sha)) = (pr, head(&item["head"])) else {
            if let Some(number) = pr {
                ambiguous.insert(number);
            }
            report.error("invalid_head", "heads", row, pr);
            continue;
        };
        let (first, index) = *current.entry(number).or_insert((sha, row));
        if first != sha {
            ambiguous.insert(number);
            report.error("conflicting_head", "heads", row, pr);
        } else if row != index {
            report.omitted.duplicate_heads += 1;
        }
    }

    // Do not choose the first or last answer when two rows contradict one another.
    let mut unique = BTreeMap::new();
    let mut conflicts = BTreeSet::new();
    let mut observed = BTreeSet::new();
    for (row, item) in checks.iter().enumerate() {
        let number = id(&item["pr"]);
        let (Some(pr), Some(sha), Some(check)) = (number, head(&item["head"]), id(&item["check"]))
        else {
            report.error("invalid_check", "checks", row, number);
            continue;
        };
        let Some(&(expected, _)) = current.get(&pr).filter(|_| !ambiguous.contains(&pr)) else {
            report.error("unknown_head", "checks", row, number);
            continue;
        };
        if sha != expected {
            report.omitted.stale += 1;
            continue;
        }
        observed.insert(pr);
        let key = (pr, check);
        let Some(state @ ("passed" | "pending" | "failed" | "error")) = item["state"].as_str()
        else {
            conflicts.insert(key);
            report.error("invalid_state", "checks", row, number);
            continue;
        };
        let (first, index) = *unique.entry(key).or_insert((state, row));
        if first != state {
            conflicts.insert(key);
            report.error("conflicting_check", "checks", row, number);
        } else if row != index {
            report.omitted.duplicate_checks += 1;
        }
    }
    for (&pr, &(_, index)) in &current {
        if !ambiguous.contains(&pr) && !observed.contains(&pr) {
            report.error("missing_checks", "heads", index, Some(pr));
        }
    }
    let mut grouped = BTreeMap::new();
    let mut kept = 0;
    for ((pr, check), (state, check_row)) in unique {
        if conflicts.contains(&(pr, check)) {
            continue;
        }
        match state {
            "passed" => report.omitted.passed += 1,
            "pending" => {
                report.omitted.pending += 1;
                report.incomplete = true;
            }
            "error" => report.error("check_error", "checks", check_row, Some(pr)),
            "failed" if kept == MAX_FAILURES => {
                report.omitted.excess_failures += 1;
                report.incomplete = true;
            }
            "failed" => {
                kept += 1;
                let (head, head_row) = current[&pr];
                grouped
                    .entry(pr)
                    .or_insert_with(|| FailingPr {
                        pr,
                        head,
                        head_row,
                        failed: Vec::new(),
                    })
                    .failed
                    .push(Failure { check, check_row });
            }
            _ => unreachable!("validated check state"),
        }
    }
    report.rows = grouped.into_values().collect();
    Ok(report)
}
