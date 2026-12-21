//! Freeze the comparison channel before launch. A Host selection never
//! consumes a command report, even if its candidate becomes unavailable.
//! This measures agreement with a declared reference, never its provenance.
use super::{
    assumption::fields::{self, Fields},
    recovery::{Frame, Selection},
    scope::Condition,
    ExecCommandScope, ExecSessionResult, ToolError,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{Arc, Mutex, Weak},
};

const LIMIT: usize = 32;
const CAPTURE: usize = 32 * 1024;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Source {
    Original,
    Specification,
    IndependentControl,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Declaration {
    suite: String,
    source: Source,
    expected: String,
    candidate_id: Option<usize>,
}

struct Contract {
    suite: String,
    source: Source,
    reference: Reference,
    // Matching a declared input observation is useful but cannot certify
    // behavior or provenance. Keep it distinct from predeclared cases.
    input_observation: Option<u64>,
}

enum Reference {
    Command { identity: [u8; 32], fields: Fields },
    Candidate(Arc<Selection>),
}

impl Reference {
    fn compatible(&self, other: &Self) -> Result<(), &'static str> {
        match (self, other) {
            (
                Self::Command {
                    identity: a,
                    fields: left,
                },
                Self::Command {
                    identity: b,
                    fields: right,
                },
            ) if a == b => match left.same_values(right) {
                None => Err("coverage_changed"),
                Some(false) => Err("reference_changed"),
                Some(true) => Ok(()),
            },
            (Self::Candidate(a), Self::Candidate(b)) => a.compatible(b),
            _ => Err("probe_changed"),
        }
    }
}

pub(super) struct Probe {
    scope: Weak<ExecCommandScope>,
    capture: Mutex<Option<Capture>>,
}
impl std::fmt::Debug for Probe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BehaviorProbe")
    }
}

struct Capture {
    contract: Contract,
    command: String,
    text: Option<String>,
}

impl Declaration {
    pub(super) fn prepare(
        self,
        scope: &Arc<ExecCommandScope>,
        cwd: &Path,
        command: &str,
    ) -> Result<Probe, ToolError> {
        let invalid = || {
            ToolError::InvalidArguments("acceptance requires a stable suite identifier and expected as flat JSON text or key=value lines for 1..32 independent integer/boolean cases. Use one BAMBOO_ACCEPTANCE line for actual measurements.".into())
        };
        if self.suite.is_empty()
            || self.suite.len() > 64
            || !self
                .suite
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        {
            return Err(invalid());
        }
        // Resolve expected and observed channels independently. A frozen
        // command observation is immutable, but its relevance and origin
        // are still caller-declared. It never confers independent proof.
        let mut input_observation = None;
        let mut pointer = None;
        let observed = if let Some(raw) = self.expected.strip_prefix("@observation:") {
            let ordinal = if let Some((ordinal, selector)) = raw.split_once('#') {
                pointer = Some(selector);
                ordinal
            } else {
                raw
            };
            if pointer.is_some() != self.candidate_id.is_some() {
                return Err(invalid());
            }
            let id = ordinal
                .parse::<u64>()
                .ok()
                .filter(|id| id.to_string() == ordinal && self.source == Source::Original)
                .ok_or_else(invalid)?;
            input_observation = Some(id);
            Some(scope.input_reference(id, command).ok_or_else(|| {
                ToolError::InvalidArguments(
                    "No reusable declared input for this separate comparison on an existing output. Command did not start.".into()
                )
            })?)
        } else {
            None
        };
        let reference = if let Some(id) = self.candidate_id {
            let selection = ExecCommandScope::recovery()
                .and_then(|owner| match observed {
                    Some(fields) => Selection::from_observation(&owner, id, pointer?, fields.single_value()?),
                    None => Selection::prepare(&owner, id, &self.expected),
                })
                .ok_or_else(|| ToolError::InvalidArguments(
                    "Host acceptance requires a current candidate_id and a JSON Pointer object with 1..32 integer/boolean cases or @observation:<id>#/pointer for original. Command did not start.".into()
                ))?;
            Reference::Candidate(selection)
        } else {
            let fields = observed
                .or_else(|| fields::extract(&self.expected).filter(|f| !f.tagged()))
                .ok_or_else(invalid)?;
            let identity = Sha256::new()
                .chain_update(cwd.as_os_str().as_encoded_bytes())
                .chain_update([0])
                .chain_update(command)
                .finalize()
                .into();
            Reference::Command { identity, fields }
        };
        Ok(Probe {
            scope: Arc::downgrade(scope),
            capture: Mutex::new(Some(Capture {
                contract: Contract {
                    suite: self.suite,
                    source: self.source,
                    reference,
                    input_observation,
                },
                command: command.to_owned(),
                text: self.candidate_id.is_none().then(String::new),
            })),
        })
    }
}

pub(super) struct Measurement {
    contract: Contract,
    result: Result<u32, &'static str>,
}

impl Probe {
    pub(super) fn selection(&self) -> Option<Arc<Selection>> {
        let guard = self.capture.lock().unwrap_or_else(|e| e.into_inner());
        match &guard.as_ref()?.contract.reference {
            Reference::Candidate(plan) => Some(plan.clone()),
            Reference::Command { .. } => None,
        }
    }

    pub(super) fn discard(&self) {
        self.capture
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
    }

    // Empty polls, multiple output chunks and a final read together constitute
    // one delivery. A log page cannot supply a missing or truncated chunk.
    pub(super) fn receive(
        &self,
        scope: &Arc<ExecCommandScope>,
        receipt: &ExecSessionResult,
    ) -> Option<Measurement> {
        let mut guard = self.capture.lock().unwrap_or_else(|e| e.into_inner());
        if !Weak::ptr_eq(&self.scope, &Arc::downgrade(scope)) {
            guard.take();
            return None;
        }
        let capture = guard.as_mut()?;
        if let Some(text) = capture.text.as_mut() {
            if receipt.output_omitted_bytes != 0 || text.len() + receipt.output.len() > CAPTURE {
                capture.text = None;
            } else {
                text.push_str(&receipt.output);
            }
        }
        if receipt.session_id.is_some() {
            return None;
        }
        let capture = guard.take()?;
        drop(guard);
        let result = if receipt.status != "completed"
            || receipt.exit_code != Some(0)
            || receipt.error.is_some()
        {
            Err("unsuccessful")
        } else {
            match &capture.contract.reference {
                Reference::Candidate(plan) => plan.result(),
                Reference::Command { fields, .. } => capture
                    .text
                    .as_deref()
                    .ok_or("incomplete")
                    .and_then(|text| fields::acceptance(text).map_err(|_| "invalid_report"))
                    .and_then(|actual| fields.matches(&actual, &capture.command)),
            }
        };
        Some(Measurement {
            contract: capture.contract,
            result,
        })
    }
}

struct Baseline {
    contract: Contract,
    first: u64,
    ever_passed: u32,
    contradicted: bool,
    last: u64,
    frame: Frame,
    notified: bool,
}

struct Record {
    suite: String,
    row: Value,
    frame: Option<Frame>,
    superseded_by: Option<u64>,
}

#[derive(Default)]
pub(super) struct Ledger {
    baselines: BTreeMap<String, Baseline>,
    // Keep inconclusive attempts separate from decisive measurements.
    // Neither a failed launch nor a changed selector can retire a failure.
    unresolved: BTreeMap<String, usize>,
    records: Vec<Record>,
    overflow: usize,
}

impl Ledger {
    pub(super) fn has_protected_cases(&self) -> bool {
        self.records.iter().any(|r| r.row["protected"] == true)
    }

    pub(super) fn has_checks(&self) -> bool {
        !self.records.is_empty()
    }

    pub(super) fn record(
        &mut self,
        id: u64,
        measurement: Measurement,
        binding: Option<Frame>,
        current: Option<&Frame>,
    ) -> Value {
        if self.records.len() >= LIMIT {
            self.overflow = self.overflow.saturating_add(1);
            return json!({"command_id":id,"outcome":"inconclusive","reason":"capacity"});
        }
        let Measurement { contract, result } = measurement;
        let suite = contract.suite.clone();
        let mut row = json!({"command_id":id,"source":contract.source,"provenance":"declared"});
        let selected = match &contract.reference {
            Reference::Candidate(plan) => Some(plan.clone()),
            Reference::Command { .. } => None,
        };
        let count = match &contract.reference {
            Reference::Command { fields, .. } => {
                row["measurement"] = json!("command_report");
                fields.len()
            }
            Reference::Candidate(plan) => {
                row["measurement"] = json!("host_candidate");
                row["candidate_id"] = json!(plan.id());
                plan.len()
            }
        };
        row["cases"] = json!(count);
        let input = contract.input_observation;
        if let Some(input_id) = input {
            row["input_observation"] = json!(input_id);
            row["expected_origin"] = json!("frozen_observation");
        } else {
            row["expected_origin"] = json!("declared_literal");
        }
        let snapshot = binding.and_then(|v| v.bind(current?));
        let compared = result.and_then(|mask| {
            let frame = snapshot.as_ref().ok_or("unstable_snapshot")?;
            let mut lost = 0;
            let contradicted = mask.count_ones() as usize != count;
            let baseline_command;
            if let Some(old) = self.baselines.get(&contract.suite) {
                row["previous"] = json!(old.last);
                if old.contract.source != contract.source {
                    return Err("probe_changed");
                }
                if old.contract.input_observation != input {
                    return Err("reference_changed");
                }
                old.contract.reference.compatible(&contract.reference)?;
            }
            // Do not retire any previous failure unless the new sample
            // can also be attached to its still-current candidate.
            if !contradicted {
                if let Some(selection) = &selected {
                    row["protected"] = json!(selection.protect(frame)?);
                }
            }
            if let Some(old) = self.baselines.get_mut(&contract.suite) {
                // Never shrink the protected passing set after a regression.
                lost = old.ever_passed & !mask;
                old.ever_passed |= mask;
                old.contradicted = contradicted;
                baseline_command = old.first;
                old.frame = frame.clone();
                old.notified = false;
                old.last = id;
            } else {
                baseline_command = id;
                self.baselines.insert(
                    contract.suite.clone(),
                    Baseline {
                        contract,
                        first: id,
                        ever_passed: mask,
                        contradicted,
                        last: id,
                        frame: frame.clone(),
                        notified: false,
                    },
                );
            }
            // Opaque case identity = first decisive command plus bit
            // index in sorted key order. Do not serialize keys or values.
            row["baseline_command_id"] = json!(baseline_command);
            row["matched_mask"] = json!(mask);
            row["regressed_mask"] = json!(lost);
            if input.is_some() {
                return Ok(if mask == 1 { "agreed" } else { "disagreed" });
            }
            row["passed"] = json!(mask.count_ones());
            row["regressed"] = json!(lost.count_ones());
            Ok(if lost > 0 {
                "regressed"
            } else if mask.count_ones() as usize == count {
                "passed"
            } else {
                "failed"
            })
        });
        match compared {
            Ok(outcome) => {
                self.unresolved.remove(&suite);
                // A fresh result for a compatible contract replaces its
                // earlier evidence on the live card. Keep the entire audit
                // trail even for repeated measurements of one snapshot.
                for prior in &mut self.records {
                    if prior.suite == suite && prior.superseded_by.is_none() {
                        prior.superseded_by = Some(id);
                    }
                }
                row["outcome"] = json!(outcome);
                if input.is_some() {
                    row["guidance"] = json!("Single-field comparison with a historical observation. Source and relevance are declared. Agreement alone cannot verify behavior. Investigate material differences without replaying side effects.");
                } else if outcome != "passed" {
                    row["guidance"]=json!("This measured behavior failed a declared case. Preserve working results and check the discrepancy before claiming success.");
                }
            }
            Err(reason) => {
                // An unbound attempt can neither open nor settle a condition.
                // Keep the diagnostic in records without replacing bound evidence.
                if snapshot.is_some() {
                    if let Some(prior) = self.unresolved.insert(suite.clone(), self.records.len()) {
                        self.records[prior].superseded_by = Some(id);
                    }
                }
                row["outcome"] = json!("inconclusive");
                row["reason"] = json!(reason);
                row["guidance"] = json!(if row.get("candidate_id").is_some() {
                    "Use the current version of the same JSON output with unchanged pointers and expectations. Only Host observations count. Disclose unsupported cases."
                } else if reason == "shared_literal" {
                    "The command contains a measured literal. For existing JSON output, use a separate Host check with candidate_id and independent JSON Pointer expectations. Otherwise disclose the gap."
                } else {
                    "Keep the same independent cases, command and reference. Measure the stable output in one complete BAMBOO_ACCEPTANCE record. Do not repeat side effects."
                });
            }
        }
        self.records.push(Record {
            suite,
            row: row.clone(),
            frame: snapshot,
            superseded_by: None,
        });
        row
    }

    #[cfg(test)]
    pub(super) fn all_current(&self, current: &Frame) -> bool {
        !self.baselines.is_empty()
            && self.unresolved.is_empty()
            && self.overflow == 0
            && self
                .baselines
                .values()
                .all(|b| !b.contradicted && current.status(&b.frame) == "same_snapshot")
    }

    pub(super) fn recheck(&mut self, current: &Frame) -> Option<Value> {
        let mut expired = Vec::new();
        for baseline in self.baselines.values_mut() {
            if !baseline.notified && current.status(&baseline.frame) != "same_snapshot" {
                expired.push(baseline.last);
                baseline.notified = true;
            }
        }
        if expired.is_empty() {
            return None;
        }
        expired.sort_unstable();
        Some(
            json!({"outcome":"recheck","commands":expired,"guidance":"Output changed or became unavailable. Earlier behavior checks no longer establish the current result. Recheck material behavior safely or disclose the gap."}),
        )
    }

    // Reduce one obligation per suite. Only a compatible, decisive
    // remeasurement supersedes that suite's prior contradiction. Unknown
    // and stale facts are distinct from evidence that a case was repaired.
    pub(super) fn obligations(&self, current: Option<&Frame>) -> Vec<Condition> {
        let mut conditions = Vec::new();
        for (suite, b) in &self.baselines {
            let active = Frame::binding(current, Some(&b.frame)) == "same_snapshot";
            conditions.push(match (b.contradicted, active) {
                (true, true) => Condition::Contradicted,
                (true, false) => Condition::Expired,
                // Previously bound gaps survive unrelated inventory changes.
                (false, _) if self.unresolved.contains_key(suite) => Condition::Inconclusive,
                (false, false) => Condition::Stale,
                (false, true) => Condition::Declared,
            });
        }
        for suite in self.unresolved.keys() {
            if !self.baselines.contains_key(suite) {
                conditions.push(Condition::Inconclusive);
            }
        }
        if self.overflow > 0 {
            conditions.push(Condition::Inconclusive);
        }
        conditions
    }

    // Prior versions and input comparisons never certify a case. Preserve
    // unresolved failures even when a later suite sampled a different field.
    fn declared_cases(&self, current: Option<&Frame>) -> &'static str {
        let mut sampled = false;
        for baseline in self.baselines.values() {
            if baseline.contract.input_observation.is_some() {
                continue;
            }
            if baseline.contradicted {
                return "needs_review";
            }
            sampled |= Frame::binding(current, Some(&baseline.frame)) == "same_snapshot";
        }
        if self.overflow > 0 || !self.unresolved.is_empty() {
            "needs_review"
        } else if sampled {
            "sampled"
        } else {
            "unverified"
        }
    }

    pub(super) fn project(&self, current: Option<&Frame>, view: &mut Value) {
        if current.is_some_and(Frame::has_output) {
            view["declared_cases"] = json!(self.declared_cases(current));
        }
        if self.records.is_empty() {
            return;
        }
        let mut checks: Vec<_> = self
            .records
            .iter()
            .rev()
            .filter(|record| record.superseded_by.is_none())
            .collect();
        checks.sort_by_key(|record| {
            let priority = match record.row["outcome"].as_str() {
                Some("regressed" | "failed" | "disagreed") => 0,
                Some("inconclusive") => 1,
                _ => 2,
            };
            (
                Frame::binding(current, record.frame.as_ref()) != "same_snapshot",
                priority,
            )
        });
        view["behavior_total"] = json!(self.records.len().saturating_add(self.overflow));
        view["behavior"] = Value::Array(
            checks
                .into_iter()
                .take(3)
                .map(|record| {
                    let row = &record.row;
                    let mut item = json!({"binding":Frame::binding(current,record.frame.as_ref())});
                    for k in [
                        "command_id",
                        "outcome",
                        "reason",
                        "source",
                        "input_observation",
                        "provenance",
                        "measurement",
                        "candidate_id",
                        "cases",
                        "passed",
                        "regressed",
                    ] {
                        if let Some(value) = row.get(k) {
                            item[k] = value.clone();
                        }
                    }
                    item
                })
                .collect(),
        );
    }

    pub(super) fn summary(&self, current: Option<&Frame>) -> Value {
        let checks: Vec<_> = self
            .records
            .iter()
            .map(|record| {
                let mut entry = record.row.clone();
                entry["binding"] = json!(Frame::binding(current, record.frame.as_ref()));
                entry["snapshot"] = json!(record.frame);
                if let Some(id) = record.superseded_by {
                    entry["superseded_by"] = json!(id);
                }
                entry
            })
            .collect();
        json!({"checks":checks,"overflow":self.overflow,"declared_cases":self.declared_cases(current)})
    }
}

#[cfg(test)]
#[path = "behavior_tests.rs"]
mod tests;
