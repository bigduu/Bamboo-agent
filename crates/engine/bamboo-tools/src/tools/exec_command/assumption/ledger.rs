//! Invocation-local, write-once observations. The command ordinal links to
//! the exact claim, forecasts and output in the authorized tool trajectory.
//! No arbitrary command, claim or output text is copied into run settings.
use super::super::recovery::Frame;
use super::{Check, Prediction, Source};
use serde::Serialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::sync::{Arc, OnceLock};

#[path = "counterevidence.rs"]
mod counterevidence;

const LIMIT: usize = 32;

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Status {
    Pending,
    Matched,
    Contradicted,
    Inconclusive,
}

#[derive(Clone, Copy, Debug, Serialize)]
pub(in crate::tools::exec_command) struct Evidence {
    command_id: u64,
    premise: &'static str,
    basis: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    candidate_id: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    metric: Option<&'static str>,
    declared_source: Option<Source>,
    status: Status,
    exit_code: Option<i32>,
    line_match: Option<Check>,
    #[serde(skip_serializing_if = "Option::is_none")]
    guidance: Option<&'static str>,
}

#[derive(Clone, Debug)]
pub(in crate::tools::exec_command) struct Probe {
    plan: Evidence,
    result: Arc<OnceLock<Evidence>>,
}

impl Probe {
    pub(in crate::tools::exec_command) fn new(
        command_id: u64,
        cmd: &str,
        forecast: Option<&Prediction>,
    ) -> Option<Self> {
        let (premise, basis) = match forecast {
            Some(f) => (
                if f.candidate_id.is_some() {
                    "candidate_property"
                } else if f.claim.is_some() {
                    "declared_claim"
                } else {
                    "output_prediction"
                },
                if f.candidate_id.is_some() {
                    "host_candidate"
                } else if f.structured() {
                    "structured_field"
                } else {
                    "initial_line"
                },
            ),
            None => (super::predicate::infer(cmd)?, "predicate_exit"),
        };
        Some(Self {
            plan: Evidence {
                command_id,
                premise,
                basis,
                candidate_id: forecast.and_then(|f| f.candidate_id),
                metric: forecast.and_then(Prediction::host_metric),
                declared_source: forecast.and_then(|f| f.source),
                status: Status::Pending,
                exit_code: None,
                line_match: None,
                guidance: None,
            },
            result: Arc::default(),
        })
    }

    // Capture may finish before or after the initial delivery. A later poll
    // cannot supply a replacement forecast or promote partial line output.
    pub(in crate::tools::exec_command) fn terminal(&self, status: &str, exit: Option<i32>) {
        if self.plan.basis == "predicate_exit" {
            let verdict = match (status, exit) {
                ("completed", Some(0)) => Status::Matched,
                ("completed", Some(1)) => Status::Contradicted,
                _ => Status::Inconclusive,
            };
            self.record(verdict, exit, None);
        }
    }

    pub(in crate::tools::exec_command) fn initial(
        &self,
        result: &crate::tools::exec_command::ExecSessionResult,
    ) -> Evidence {
        if let Some(check) = result.assumption_check {
            let status = match check {
                Check::Expected => Status::Matched,
                Check::Alternative => Status::Contradicted,
                // A different line may reflect formatting, extra diagnostics
                // or an unanticipated value. It proves neither prediction.
                Check::Neither | Check::SharedLiteral | Check::Inconclusive { .. } => {
                    Status::Inconclusive
                }
            };
            self.record(status, result.exit_code, Some(check));
        } else if result.session_id.is_some() {
            return self.plan;
        } else {
            self.terminal(
                if result.error.is_some() {
                    "error"
                } else {
                    result.status
                },
                result.exit_code,
            );
        }
        self.snapshot()
    }

    fn record(&self, status: Status, exit_code: Option<i32>, line_match: Option<Check>) {
        let _ = self.result.set(Evidence {
            status,
            exit_code,
            line_match,
            guidance: match line_match {
                Some(Check::Neither) => Some("Neither exact line matched. The premise remains open. Check the observation format. If material and safe, isolate a single discriminating value before relying on it."),
                Some(Check::Inconclusive { reason }) => Some(reason.guidance()),
                Some(Check::SharedLiteral) => Some("This observation cannot settle the premise. Use independent evidence if needed, without replaying side effects, or disclose the gap."),
                _ => None,
            },
            ..self.plan
        });
    }

    fn snapshot(&self) -> Evidence {
        self.result.get().copied().unwrap_or(self.plan)
    }
}

#[derive(Serialize, Clone, Copy, Debug)]
pub(in crate::tools::exec_command) struct Observation {
    command_id: u64,
    fields: usize,
    tagged: bool,
    // A captured historical value is never proof of the source's identity
    // or of its present contents. Retain only a digest to reject self-replay.
    #[serde(skip_serializing_if = "Option::is_none")]
    reference: Option<&'static str>,
    #[serde(skip)]
    command_digest: Option<[u8; 32]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    same_keys_as: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    same_values: Option<bool>,
}

// A decision is outstanding from actual selection until a shell receipt
// reaches this invocation. A blocked or cancelled launch cannot settle it.
#[derive(Default, Serialize)]
struct DecisionState {
    status: DecisionStatus,
    blocked: usize,
    command_id: Option<u64>,
}

#[derive(Default, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum DecisionStatus {
    #[default]
    NotRequested,
    Pending,
    Forecast,
    Deferred,
}

#[derive(Default)]
pub(in crate::tools::exec_command) struct Ledger {
    counterevidence: counterevidence::Counterevidence,
    observations: Vec<(Observation, super::fields::Fields)>,
    observation_overflow: usize,
    bindings: Vec<(u64, Option<Frame>)>,
    checks: Vec<Probe>,
    overflow: usize,
    decision: DecisionState,
    deferred: Option<(u64, super::Reason)>,
    repeated_deferrals: usize,
}

impl Ledger {
    pub(in crate::tools::exec_command) fn register(&mut self, probe: &Probe) {
        if self.checks.len() == LIMIT {
            self.overflow = self.overflow.saturating_add(1);
        } else {
            self.checks.push(probe.clone());
        }
    }

    pub(in crate::tools::exec_command) fn defer(&mut self, id: u64, reason: super::Reason) {
        if self.deferred.is_some() {
            self.repeated_deferrals = self.repeated_deferrals.saturating_add(1);
        }
        // Keep the deliberate response linked to its actual command, even
        // when a client offered an unsolicited deferral earlier.
        if self.deferred.is_none() || self.decision.command_id == Some(id) {
            self.deferred = Some((id, reason));
        }
    }

    pub(in crate::tools::exec_command) fn request(&mut self) -> bool {
        // A deferral that arrived before the Host asked is history only.
        // It cannot spend the decision owed on a subsequent request.
        if self.decision.status != DecisionStatus::NotRequested {
            return false;
        }
        self.decision.status = DecisionStatus::Pending;
        true
    }

    pub(in crate::tools::exec_command) fn pending(&self) -> bool {
        self.decision.status == DecisionStatus::Pending
    }

    pub(in crate::tools::exec_command) fn admit(
        &mut self,
        choice: Option<&super::Decision>,
    ) -> Result<(), super::ToolError> {
        if !self.pending() {
            return Ok(());
        }
        match choice {
            Some(super::Decision::Defer(_)) => return Ok(()),
            Some(super::Decision::Predict(p))
                if p.has_independent_claim() && p.validate_contract().is_ok() =>
            {
                return Ok(())
            }
            _ => {}
        }
        self.decision.blocked = self.decision.blocked.saturating_add(1);
        Err(super::ToolError::InvalidArguments(
            r#"Verification decision required. This command did not start. Supply assumption with claim, independent source, expected and alternative. Predict one field with distinct values of the same type. Put BAMBOO_OBSERVATION only in the measured output. Use a separate acceptance check for multiple cases when available. Otherwise supply assumption={"defer":"settled"}, {"defer":"not_applicable"} or {"defer":"no_safe_probe"} as appropriate. Omit defer after this decision. You can finish without a command. Never repeat successful calls."#.into(),
        ))
    }

    pub(in crate::tools::exec_command) fn delivered(&mut self, id: u64, choice: &super::Decision) {
        if self.pending() {
            self.decision.status = match choice {
                super::Decision::Predict(_) => DecisionStatus::Forecast,
                super::Decision::Defer(_) => DecisionStatus::Deferred,
            };
            self.decision.command_id = Some(id);
        }
    }

    // Field equality is descriptive only. A prior command with overlapping
    // labels is not an independent source, let alone a prospective forecast.
    pub(in crate::tools::exec_command) fn observe(
        &mut self,
        command_id: u64,
        fields: super::fields::Fields,
    ) -> Observation {
        let prior = self
            .observations
            .iter()
            .rev()
            .find_map(|(r, v)| fields.same_values(v).map(|same| (r.command_id, same)));
        let observed = Observation {
            command_id,
            fields: fields.len(),
            tagged: fields.tagged(),
            reference: None,
            command_digest: None,
            same_keys_as: prior.map(|(id, _)| id),
            same_values: prior.map(|(_, same)| same),
        };
        if self.observations.len() < LIMIT {
            self.observations.push((observed, fields));
        } else {
            self.observation_overflow = self.observation_overflow.saturating_add(1);
        }
        observed
    }

    // Freeze only the single field that actually settled a prospective,
    // original-source contrast before any candidate existed. Never infer
    // provenance from key names, identical values or a successful exit.
    pub(in crate::tools::exec_command) fn retain_input(
        &mut self,
        id: u64,
        cmd: &str,
    ) -> Option<Observation> {
        let check = self.checks.last()?.snapshot();
        let (row, _) = self.observations.last_mut()?;
        if check.command_id != id
            || row.command_id != id
            || row.fields != 1
            || check.premise != "declared_claim"
            || check.basis != "structured_field"
            || !matches!(check.declared_source, Some(Source::Original))
            || !matches!(check.line_match, Some(Check::Expected | Check::Alternative))
        {
            return None;
        }
        row.reference = Some("declared_input");
        row.command_digest = Some(Sha256::digest(cmd.trim()).into());
        Some(*row)
    }

    pub(in crate::tools::exec_command) fn input_reference(
        &self,
        id: u64,
        cmd: &str,
    ) -> Option<super::fields::Fields> {
        let (row, fields) = self.observations.iter().find(|(o, _)| o.command_id == id)?;
        (row.command_digest? != <[u8; 32]>::from(Sha256::digest(cmd.trim())))
            .then(|| fields.clone())
    }

    pub(in crate::tools::exec_command) fn bind(&mut self, id: u64, context: Option<Frame>) {
        // At most two bounded lists can contribute, one entry per command.
        if self
            .observations
            .last()
            .is_some_and(|(o, _)| o.command_id == id)
            || self.checks.last().is_some_and(|p| p.plan.command_id == id)
        {
            self.bindings.push((id, context));
        }
    }

    // Prioritize the current inventory, then adverse observations within
    // each group. Retain the expired counterevidence count even if the
    // bounded view omits all of those rows.
    // Source is declared by the caller. No claim, forecast or field text
    // enters this projection.
    pub(in crate::tools::exec_command) fn project(
        &self,
        current: Option<&Frame>,
        view: &mut Value,
    ) {
        if let Some((id, reason)) = self.deferred {
            view["deferred"] = json!({"command_id":id,"reason":reason});
        }
        if let Some((input, _)) = self
            .observations
            .iter()
            .rev()
            .find(|(o, _)| o.reference.is_some())
        {
            view["declared_input"] =
                json!({"command_id":input.command_id,"scope":"historical_observation"});
        }
        let contrasts = self.contrasts(current);
        if contrasts["unresolved"] != 0 {
            view["unresolved_contrasts"] = contrasts["unresolved"].clone();
            if let Some(item) = contrasts["items"]
                .as_array()
                .and_then(|items| items.iter().rev().find(|i| i["status"] != "revalidated"))
            {
                view["contrast"] = item.clone();
            }
        }
        if self.checks.is_empty() {
            return;
        }
        let mut checks: Vec<_> = self
            .checks
            .iter()
            .rev()
            .map(Probe::snapshot)
            .map(|c| {
                let context = self
                    .bindings
                    .iter()
                    .find(|r| r.0 == c.command_id)
                    .and_then(|r| r.1.as_ref());
                (c, Frame::binding(current, context))
            })
            .collect();
        let expired = checks
            .iter()
            .filter(|(c, binding)| *binding == "expired" && c.status == Status::Contradicted)
            .count();
        if expired > 0 {
            view["expired_contradictions"] = json!(expired);
        }
        checks.sort_by_key(|(c, binding)| {
            let priority = match c.status {
                Status::Contradicted => 0,
                Status::Pending | Status::Inconclusive => 1,
                Status::Matched => 2,
            };
            (*binding != "same_snapshot", priority)
        });
        view["checks_total"] = json!(checks.len().saturating_add(self.overflow));
        view["checks"] = Value::Array(
            checks
                .into_iter()
                .take(3)
                .map(|(c, binding)| {
                    let mut row = json!({
                        "command_id": c.command_id,
                        "premise": c.premise,
                        "status": c.status,
                        "binding": binding,
                    });
                    if let Some(source) = c.declared_source {
                        row["declared_source"] = json!(source);
                    }
                    if let Some(id) = c.candidate_id {
                        row["candidate_id"] = json!(id);
                    }
                    if let Some(observation) = c.line_match {
                        row["observed"] = json!(observation);
                    } else if let Some(exit) = c.exit_code {
                        row["exit_code"] = json!(exit);
                    }
                    row
                })
                .collect(),
        );
    }

    pub(in crate::tools::exec_command) fn summary(
        &self,
        snapshot: Option<(Frame, Value)>,
    ) -> Value {
        let observations: Vec<_> = self.observations.iter().map(|(o, _)| o).collect();
        let bindings: Vec<_> = self
            .bindings
            .iter()
            .map(|(command_id, context)| {
                let status = Frame::binding(snapshot.as_ref().map(|s| &s.0), context.as_ref());
                json!({"command_id":command_id,"snapshot":context,"status":status})
            })
            .collect();
        let checks: Vec<_> = self.checks.iter().map(Probe::snapshot).collect();
        let deferred = self
            .deferred
            .map(|(id, reason)| json!({"command_id":id,"reason":reason}));
        json!({"decision_requested":self.decision.status != DecisionStatus::NotRequested,"decision":self.decision,"deferred":deferred,"repeated_deferrals":self.repeated_deferrals,"checks":checks,"overflow":self.overflow,
            "observations":observations,"observation_overflow":self.observation_overflow,
            "counterevidence":self.contrasts(snapshot.as_ref().map(|s| &s.0)),
            "bindings":bindings,"candidates":snapshot.map(|(_,candidates)|candidates)})
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn projection_preserves_contrasts_and_distinguishes_stale_observations() {
        let mut log = Ledger::default();
        let current = crate::tools::exec_command::recovery::sample_frame();
        let prediction: Prediction = serde_json::from_value(json!({
            "claim":"sensitive","source":"independent_control","expected":"secret=456","alternative":"secret=678"
        })).unwrap();
        let probe = Probe::new(1, "read", Some(&prediction)).unwrap();
        probe.record(Status::Contradicted, Some(0), Some(Check::Alternative));
        log.register(&probe);
        log.bind(1, Some(current.clone()));
        log.record_contrast(1, &prediction, Check::Alternative);
        for id in 2..=10 {
            let probe = Probe::new(id, "test -f confidential", None).unwrap();
            probe.terminal("completed", Some(0));
            log.register(&probe);
        }
        let mut view = json!({});
        log.project(Some(&current), &mut view);
        assert_eq!(view["checks_total"], 10);
        assert_eq!(view["checks"][0]["status"], "contradicted");
        assert_eq!(view["checks"][0]["binding"], "same_snapshot");
        assert_eq!(view["checks"][0]["observed"]["status"], "alternative");
        assert_eq!(view["checks"][0]["declared_source"], "independent_control");
        assert_eq!(view["unresolved_contrasts"], 1);
        assert_eq!(view["checks"][1]["binding"], "unbound");
        for secret in ["sensitive", "secret", "456", "678", "confidential"] {
            assert!(!view.to_string().contains(secret));
        }
        let mut absent = json!({});
        log.project(None, &mut absent);
        assert_eq!(absent["checks"][0]["binding"], "unavailable");
    }

    #[test]
    fn only_a_single_settled_original_contrast_can_be_referenced() {
        for (source, line, fields, eligible) in [
            ("original", Check::Expected, "n=37", true),
            ("original", Check::Alternative, "n=98", true),
            ("original", Check::SharedLiteral, "n=37", false),
            ("original", Check::Neither, "n=18", false),
            ("original", Check::Expected, "n=37\nk=12", false),
            ("independent_control", Check::Expected, "n=37", false),
            ("unknown", Check::Expected, "n=37", false),
            ("candidate", Check::Expected, "n=37", false),
        ] {
            let mut log = Ledger::default();
            let prediction: Prediction = serde_json::from_value(json!({
                "claim":"private","source":source,"expected":"n=37","alternative":"n=98"
            }))
            .unwrap();
            let p = Probe::new(1, "read", Some(&prediction)).unwrap();
            p.record(Status::Matched, Some(0), Some(line));
            log.register(&p);
            log.observe(1, super::super::fields::extract(fields).unwrap());
            assert_eq!(log.retain_input(1, "read").is_some(), eligible);
            assert_eq!(log.input_reference(1, "other").is_some(), eligible);
            assert!(log.input_reference(1, "  read ").is_none());
            assert!(log.input_reference(2, "other").is_none());
            assert!(!log.summary(None).to_string().contains("command_digest"));
        }
    }

    #[test]
    fn early_deferral_does_not_preempt_the_requested_decision() {
        let mut log = Ledger::default();
        log.defer(1, super::super::Reason::NotApplicable);
        assert!(log.request());
        assert!(log.admit(None).is_err());
        assert!(log.pending());
        let response = super::super::Decision::Defer(super::super::Deferral {
            defer: super::super::Reason::NoSafeProbe,
        });
        log.delivered(3, &response);
        log.defer(3, super::super::Reason::NoSafeProbe);
        log.defer(4, super::super::Reason::Settled);
        let summary = log.summary(None);
        assert_eq!(summary["decision"]["command_id"], 3);
        assert_eq!(
            summary["deferred"],
            json!({"command_id":3,"reason":"no_safe_probe"})
        );
        assert_eq!(summary["repeated_deferrals"], 2);
        assert!(!log.request());
    }

    #[test]
    fn terminal_outcomes_are_bound_to_the_original_plan_and_cannot_be_overwritten() {
        let mut log = Ledger::default();
        let first = Probe::new(5, "test -f secret", None).unwrap();
        let second = Probe::new(8, "test -s another", None).unwrap();
        assert!(log.summary(None)["checks"].as_array().unwrap().is_empty());
        log.register(&first);
        log.register(&second);
        second.terminal("completed", Some(1));
        second.terminal("completed", Some(0));
        assert_eq!(log.summary(None)["checks"][0]["status"], "pending");
        first.terminal("error", Some(0));
        let report = log.summary(None);
        assert_eq!(report["checks"][0]["status"], "inconclusive");
        assert_eq!(report["checks"][1]["status"], "contradicted");
        assert!(!report.to_string().contains("secret"));
        assert!(log.request());
        assert!(!log.request());
        for id in 10..10 + LIMIT {
            log.register(&Probe::new(id as u64, "test -f file", None).unwrap());
        }
        assert_eq!(log.summary(None)["overflow"], 2);
        assert_eq!(log.summary(None)["checks"].as_array().unwrap().len(), LIMIT);
    }
}
