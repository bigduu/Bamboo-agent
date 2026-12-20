//! Compare two annotated single-session journals without inferring reads from frame equality.
use super::{validate_rates, Rates, Row};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::io::{self, BufRead, ErrorKind};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    Synthetic,
    Recorded,
}

#[derive(Deserialize)]
struct Benchmark {
    source: Source,
    case_id: String,
    input_budget: u64,
    passed: bool,
    latency_ms: u64,
}

#[derive(Deserialize)]
struct Trial {
    benchmark: Benchmark,
    #[serde(flatten)]
    row: Row,
}

#[derive(Debug, Default, Serialize)]
pub struct Totals {
    pub input_tokens: u128,
    pub read_tokens: u128,
    pub input_units: f64,
    pub passed: usize,
    pub latency_ms: u128,
}

#[derive(Debug, Serialize)]
pub struct PairedReport {
    pub declared_source: Source,
    pub rates: Rates,
    pub pairs: usize,
    pub input_budget: u128,
    pub baseline: Totals,
    pub candidate: Totals,
    pub quality_wins: usize,
    pub quality_losses: usize,
    pub faster: usize,
    pub slower: usize,
}

fn invalid(line: usize, reason: &str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, format!("pair {line}: {reason}"))
}

impl Trial {
    fn parse(bytes: io::Result<Vec<u8>>, line: usize) -> io::Result<Self> {
        serde_json::from_slice(&bytes?).map_err(|_| invalid(line, "invalid annotated row"))
    }

    fn route(&self) -> Option<(&str, &str, &str, &str)> {
        let call = self.row.call()?;
        let provider = call.provider.as_deref()?;
        let model = call.model.as_deref()?;
        let fields = [
            self.row.provider.as_str(),
            self.row.model.as_str(),
            provider,
            model,
        ];
        if fields.iter().any(|field| field.trim().is_empty()) {
            return None;
        }
        Some((&self.row.provider, &self.row.model, provider, model))
    }

    fn continues(&self, previous: &Self) -> bool {
        self.route() == previous.route()
            && self.row.session_id == previous.row.session_id
            && self.row.model_context_epoch == previous.row.model_context_epoch
            && self.row.frame().map(|f| f.session_birth_us)
                == previous.row.frame().map(|f| f.session_birth_us)
    }

    fn accumulate(
        &self,
        line: usize,
        calls: &mut HashSet<String>,
        rates: Rates,
        totals: &mut Totals,
    ) -> io::Result<()> {
        let row = &self.row;
        let Some(call) = row.call().filter(|c| {
            !c.call_id.trim().is_empty()
                && !c.session_id.trim().is_empty()
                && c.session_id == row.session_id
                && row.frame().is_some()
        }) else {
            return Err(invalid(line, "expected one successful framed call"));
        };
        if !calls.insert(call.call_id.clone()) {
            return Err(invalid(line, "duplicate call"));
        }
        let (Some(input), Some(read), Some((units, _))) = (
            row.usage().and_then(|usage| usage.input_tokens),
            row.reads(),
            row.price(rates),
        ) else {
            return Err(invalid(line, "missing or inconsistent usage"));
        };
        if self.benchmark.input_budget == 0 || input > self.benchmark.input_budget {
            return Err(invalid(line, "invalid or exceeded input budget"));
        }
        totals.input_units += units;
        if !totals.input_units.is_finite() {
            return Err(invalid(line, "input price overflow"));
        }
        totals.input_tokens += u128::from(input);
        totals.read_tokens += u128::from(read);
        totals.passed += usize::from(self.benchmark.passed);
        totals.latency_ms += u128::from(self.benchmark.latency_ms);
        Ok(())
    }
}

/// Compare one ordered workload at a time. Each JSONL usage row must also carry
/// `benchmark` with `source` (synthetic or recorded), a unique `case_id` identifying
/// the input and grading rule, `input_budget` in tokens, `passed` and `latency_ms`.
/// The experiment supplies these labels. Use different call IDs across both runs.
/// Require provider and model evidence in both the row and its model_call.
/// Each run stays within one provider, model, session and epoch. Rates apply to
/// reported counts only. No hypothetical reads enter either total.
pub fn replay_paired(
    baseline: impl BufRead,
    candidate: impl BufRead,
    rates: Rates,
) -> io::Result<PairedReport> {
    validate_rates(rates)?;
    let mut left = baseline.split(b'\n');
    let mut right = candidate.split(b'\n');
    let mut cases = HashSet::new();
    let mut calls = HashSet::new();
    let mut previous = None;
    let mut report = None;
    for line in 1.. {
        let (a, b) = match (left.next(), right.next()) {
            (None, None) => break,
            (Some(a), Some(b)) => (Trial::parse(a, line)?, Trial::parse(b, line)?),
            _ => return Err(invalid(line, "unequal run lengths")),
        };
        let (x, y) = (&a.benchmark, &b.benchmark);
        let result = report.get_or_insert_with(|| PairedReport {
            declared_source: x.source,
            rates,
            pairs: 0,
            input_budget: 0,
            baseline: Totals::default(),
            candidate: Totals::default(),
            quality_wins: 0,
            quality_losses: 0,
            faster: 0,
            slower: 0,
        });
        if x.source != result.declared_source
            || y.source != x.source
            || x.case_id.trim().is_empty()
            || x.case_id != y.case_id
            || !cases.insert(x.case_id.clone())
            || x.input_budget != y.input_budget
        {
            return Err(invalid(line, "unmatched source, workload or budget"));
        }
        if a.route().is_none()
            || a.route() != b.route()
            || previous
                .as_ref()
                .is_some_and(|(p, q)| !a.continues(p) || !b.continues(q))
        {
            return Err(invalid(line, "provider, model or session context changed"));
        }
        a.accumulate(line, &mut calls, rates, &mut result.baseline)?;
        b.accumulate(line, &mut calls, rates, &mut result.candidate)?;
        result.pairs += 1;
        result.input_budget += u128::from(x.input_budget);
        result.quality_wins += usize::from(y.passed && !x.passed);
        result.quality_losses += usize::from(x.passed && !y.passed);
        result.faster += usize::from(y.latency_ms < x.latency_ms);
        result.slower += usize::from(y.latency_ms > x.latency_ms);
        previous = Some((a, b));
    }
    report.ok_or_else(|| invalid(1, "empty runs"))
}
