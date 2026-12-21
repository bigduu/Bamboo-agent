//! Freeze the comparison channel before launch. A Host selection never
//! consumes a command report, even if its candidate becomes unavailable.
//! This measures agreement with a declared reference, never its provenance.
use super::{
    assumption::fields::{self, Fields},
    recovery::{Frame, Selection},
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
        let (reference, input_observation) = if let Some(id) = self.candidate_id {
            let selection = ExecCommandScope::recovery()
                .and_then(|owner| Selection::prepare(&owner, id, &self.expected))
                .ok_or_else(|| ToolError::InvalidArguments(
                    "Host acceptance requires a current candidate_id and expected as a JSON Pointer object with 1..32 independent integer/boolean cases. Command did not start.".into()
                ))?;
            (Reference::Candidate(selection), None)
        } else {
            // This reserved form is outside both existing grammars (flat
            // JSON or a list of named scalar assignments). Never interpolate.
            let (reference, input_observation) = if let Some(raw) =
                self.expected.strip_prefix("@observation:")
            {
                let id = raw
                    .parse::<u64>()
                    .ok()
                    .filter(|id| id.to_string() == raw && self.source == Source::Original)
                    .ok_or_else(invalid)?;
                let fields = scope.input_reference(id, command).ok_or_else(|| {
                    ToolError::InvalidArguments(
                        "No reusable declared input for this separate comparison on an existing output. Command did not start.".into()
                    )
                })?;
                (fields, Some(id))
            } else {
                (
                    fields::extract(&self.expected)
                        .filter(|f| !f.tagged())
                        .ok_or_else(invalid)?,
                    None,
                )
            };
            let identity = Sha256::new()
                .chain_update(cwd.as_os_str().as_encoded_bytes())
                .chain_update([0])
                .chain_update(command)
                .finalize()
                .into();
            (
                Reference::Command {
                    identity,
                    fields: reference,
                },
                input_observation,
            )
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
    ever_passed: u32,
    last: u64,
    frame: Frame,
    notified: bool,
}

#[derive(Default)]
pub(super) struct Ledger {
    baselines: BTreeMap<String, Baseline>,
    records: Vec<(Value, Option<Frame>)>,
    overflow: usize,
}

impl Ledger {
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
        let mut row = json!({"command_id":id,"source":contract.source,"provenance":"declared"});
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
        }
        let snapshot = binding.and_then(|v| v.bind(current?));
        let compared = result.and_then(|mask| {
            let frame = snapshot.as_ref().ok_or("unstable_snapshot")?;
            let mut lost = 0;
            if let Some(old) = self.baselines.get_mut(&contract.suite) {
                row["previous"] = json!(old.last);
                if old.contract.source != contract.source {
                    return Err("probe_changed");
                }
                if old.contract.input_observation != input {
                    return Err("reference_changed");
                }
                old.contract.reference.compatible(&contract.reference)?;
                // Never shrink the protected passing set after a regression.
                lost = (old.ever_passed & !mask).count_ones();
                old.ever_passed |= mask;
                old.frame = frame.clone();
                old.notified = false;
                old.last = id;
            } else {
                self.baselines.insert(
                    contract.suite.clone(),
                    Baseline {
                        contract,
                        ever_passed: mask,
                        last: id,
                        frame: frame.clone(),
                        notified: false,
                    },
                );
            }
            if input.is_some() {
                return Ok(if mask == 1 { "agreed" } else { "disagreed" });
            }
            row["passed"] = json!(mask.count_ones());
            row["regressed"] = json!(lost);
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
                row["outcome"] = json!(outcome);
                if input.is_some() {
                    row["guidance"] = json!("Single-field comparison with a historical observation. Source and relevance are declared. Agreement alone cannot verify behavior. Investigate material differences without replaying side effects.");
                } else if outcome != "passed" {
                    row["guidance"]=json!("This measured behavior failed a declared case. Preserve working results and check the discrepancy before claiming success.");
                }
            }
            Err(reason) => {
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
        self.records.push((row.clone(), snapshot));
        row
    }

    pub(super) fn all_current(&self, current: &Frame) -> bool {
        !self.baselines.is_empty()
            && self
                .baselines
                .values()
                .all(|b| current.status(&b.frame) == "same_snapshot")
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

    // This describes model-declared cases only. Prior versions, input
    // comparisons, and successful file parsing cannot certify a case.
    fn declared_cases(&self, current: Option<&Frame>) -> &'static str {
        let mut coverage = "unverified";
        for (row, frame) in &self.records {
            if row.get("input_observation").is_none()
                && Frame::binding(current, frame.as_ref()) == "same_snapshot"
            {
                if row["outcome"] != "passed" || self.overflow > 0 {
                    return "needs_review";
                }
                coverage = "sampled";
            }
        }
        coverage
    }

    pub(super) fn project(&self, current: Option<&Frame>, view: &mut Value) {
        if current.is_some_and(Frame::has_output) {
            view["declared_cases"] = json!(self.declared_cases(current));
        }
        if self.records.is_empty() {
            return;
        }
        let mut checks: Vec<_> = self.records.iter().rev().collect();
        checks.sort_by_key(|(row, frame)| {
            (
                Frame::binding(current, frame.as_ref()) != "same_snapshot",
                row["outcome"] == "passed",
            )
        });
        view["behavior_total"] = json!(checks.len().saturating_add(self.overflow));
        view["behavior"] = Value::Array(
            checks
                .into_iter()
                .take(3)
                .map(|(row, frame)| {
                    let mut item = json!({"binding":Frame::binding(current,frame.as_ref())});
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
            .map(|(row, frame)| {
                let mut entry = row.clone();
                entry["binding"] = json!(Frame::binding(current, frame.as_ref()));
                entry["snapshot"] = json!(frame);
                entry
            })
            .collect();
        json!({"checks":checks,"overflow":self.overflow,"declared_cases":self.declared_cases(current)})
    }
}

#[cfg(test)]
#[path = "behavior_tests.rs"]
mod tests;
