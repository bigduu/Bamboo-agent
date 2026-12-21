//! A forecast travels with an authorized command, but never enters its shell.
//! An exact match distinguishes these predictions. It cannot certify the
//! provenance of the command or the relevance of the chosen observation.
use super::{ExecSessionResult, ToolError};
pub(super) use fields::Problem;
use serde::{Deserialize, Serialize};

pub(super) mod fields;
pub(super) mod ledger;
mod predicate;

#[cfg(test)]
#[path = "assumption/measurement_tests.rs"]
mod measurement_tests;

#[derive(Clone, Copy, Deserialize, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Source {
    Original,
    Specification,
    IndependentControl,
    Candidate,
    Unknown,
}

#[derive(Deserialize, Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Reason {
    Settled,
    NotApplicable,
    NoSafeProbe,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Deferral {
    pub(super) defer: Reason,
}

#[derive(Deserialize)]
#[serde(untagged)]
pub(super) enum Decision {
    Predict(Prediction),
    Defer(Deferral),
}

const REQUEST: &str = "Before relying on an untested material rule, supply assumption with claim, source and two distinct predictions for one independent measurement (expected=\"count=12\", alternative=\"count=18\"). Print the actual integer or boolean before testing predictions. With logs, emit exactly one line starting 'BAMBOO_OBSERVATION ' followed by count=<measured integer> or a flat JSON object. Use original, specification or independent_control when appropriate. Bare field reports and plain exact lines still work. Avoid echoing values or reusing the implementation. Defer once if immaterial, settled or unsafe.";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Prediction {
    pub(super) candidate_id: Option<usize>,
    claim: Option<String>,
    source: Option<Source>,
    expected: String,
    alternative: String,
}

#[derive(Clone, Copy, Serialize, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case", tag = "status")]
pub(super) enum Check {
    Expected,
    Alternative,
    Neither,
    SharedLiteral,
    Inconclusive { reason: Problem },
}

impl Problem {
    pub(super) fn guidance(self) -> &'static str {
        match self {
            Self::CandidateUnavailable => "The candidate snapshot changed or is unavailable. This check cannot establish the premise.",
            Self::UnsupportedMetric => "The candidate does not support this metric. Do not infer a zero value.",
            Self::Incomplete => "The initial output was partial. A later poll cannot replace this measurement. Do not repeat side effects.",
            Self::Unsuccessful => "The command did not complete successfully. Resolve the failure before relying on this measurement.",
            Self::TooLarge => "The report exceeds the measurement budget. Isolate a small measured field if safe.",
            Self::InvalidFormat => "Use one complete integer or boolean field report, or one exact plain line.",
            Self::Ambiguous => "Conflicting records or duplicate fields. Isolate one independent measurement.",
            Self::MixedOutput => "Mixed output cannot settle the premise. For a safe observation with logs emit one 'BAMBOO_OBSERVATION ' line containing the measured field.",
            Self::MissingField => "The predicted field was absent. Measure the named field before testing it.",
            Self::TypeMismatch => "The observed and predicted types differ. Keep integer and boolean measurements distinct.",
            Self::InvalidContrast => "Predict two distinct values of the same field and type.",
            Self::UntrustedSource => "A tagged observation needs an independent source. Do not use the candidate itself as its reference.",
        }
    }
}

fn succeeded(result: &ExecSessionResult) -> bool {
    result.status == "completed" && result.exit_code == Some(0) && result.error.is_none()
}

impl Prediction {
    pub(super) fn has_independent_claim(&self) -> bool {
        self.claim.is_some()
            && matches!(
                self.source,
                Some(Source::Original | Source::Specification | Source::IndependentControl)
            )
    }

    pub(super) fn host_metric(&self) -> Option<&'static str> {
        self.candidate_id?;
        fields::Fields::host_metric(&self.expected, &self.alternative)
    }

    pub(super) fn structured(&self) -> bool {
        fields::is_structured_prediction(&self.expected, &self.alternative)
    }

    /// Additional preflight for a headless root after ordinary argument
    /// validation. A missing source is legal for legacy bare measurements.
    /// Neither the command nor its output can change the chosen contrast.
    pub(super) fn validate_contract(&self) -> Result<(), ToolError> {
        if let Some(id) = self.candidate_id {
            if id == 0 || self.host_metric().is_none() || !self.has_independent_claim() {
                return Err(ToolError::InvalidArguments("A Host check needs a current candidate_id, claim, independent source and contrasting host_bytes, host_lines, host_json_items (counts) or host_nonblank (boolean).".into()));
            }
        } else if [&self.expected, &self.alternative]
            .iter()
            .any(|s| fields::Fields::reserves_metric(s))
        {
            return Err(ToolError::InvalidArguments(
                "A Host metric requires candidate_id. Shell text cannot supply this reading."
                    .into(),
            ));
        }
        for line in [&self.expected, &self.alternative] {
            if fields::reserved(line) || line.contains('\u{fffd}') {
                return Err(ToolError::InvalidArguments(
                    "Command did not start. Predict clean values without output markers. Use BAMBOO_OBSERVATION only for the actual measurement.".into(),
                ));
            }
            if fields::multiple_assignments(line) {
                return Err(ToolError::InvalidArguments(
                    "Command did not start. Predict one independent field. For multiple cases use a separate acceptance check when available.".into(),
                ));
            }
        }
        if self.structured() {
            if !fields::Fields::valid_contrast(&self.expected, &self.alternative) {
                return Err(ToolError::InvalidArguments(
                    "Command did not start. Predict two different integers or two different booleans for the same single field. Use a separate acceptance check for multiple cases.".into(),
                ));
            }
            if matches!(self.source, Some(Source::Candidate | Source::Unknown)) {
                return Err(ToolError::InvalidArguments(
                    "Command did not start. Measure an independent original, specification or independent_control. If no safe check exists, defer with no_safe_probe.".into(),
                ));
            }
        }
        Ok(())
    }

    pub(super) fn validate(&self, background: bool) -> Result<(), ToolError> {
        if self.claim.as_ref().is_some_and(|s| {
            s.trim().is_empty() || s.len() > 256 || s.chars().any(char::is_control)
        }) {
            return Err(ToolError::InvalidArguments(
                "claim requires a nonblank line of at most 256 bytes".into(),
            ));
        }
        if background
            || self.expected == self.alternative
            || [&self.expected, &self.alternative].iter().any(|s| {
                s.is_empty()
                    || s.len() > 128
                    || s.trim() != s.as_str()
                    || s.chars().any(char::is_control)
            })
        {
            return Err(ToolError::InvalidArguments("assumption requires a noninteractive foreground command and two distinct lines of 1..128 bytes without padding or controls".into()));
        }
        Ok(())
    }

    pub(super) fn observe_candidate(
        &self,
        result: &ExecSessionResult,
        profile: Option<super::recovery::Profile>,
    ) -> Check {
        if result.session_id.is_some() || result.status == "running" {
            return Check::Inconclusive {
                reason: Problem::Incomplete,
            };
        }
        if !succeeded(result) {
            return Check::Inconclusive {
                reason: Problem::Unsuccessful,
            };
        }
        profile
            .ok_or(Problem::CandidateUnavailable)
            .and_then(|p| fields::Fields::check_profile(&self.expected, &self.alternative, p))
            .unwrap_or_else(|reason| Check::Inconclusive { reason })
    }

    pub(super) fn observe(&self, cmd: &str, result: &ExecSessionResult) -> Check {
        self.evaluate(cmd, result)
            .unwrap_or_else(|reason| Check::Inconclusive { reason })
    }

    fn evaluate(&self, cmd: &str, result: &ExecSessionResult) -> Result<Check, Problem> {
        if self.candidate_id.is_some() {
            // Never let stdout stand in for a missing Host observation.
            return Err(Problem::CandidateUnavailable);
        }
        complete(result)?;
        if self.structured() {
            let fields = fields::measure(&result.output)?;
            // A marker selects a record, never the authority of its source.
            // Even a suitable declaration does not prove independence.
            if fields.tagged()
                && !matches!(
                    self.source,
                    Some(Source::Original | Source::Specification | Source::IndependentControl)
                )
            {
                return Err(Problem::UntrustedSource);
            }
            return fields.evaluate(&self.expected, &self.alternative, cmd);
        }
        let raw = result.output.as_str();
        let line = raw
            .strip_suffix("\r\n")
            .or_else(|| raw.strip_suffix('\n'))
            .unwrap_or(raw);
        if line.contains('\n') {
            return Err(Problem::MixedOutput);
        }
        if line.is_empty()
            || line.trim() != line
            || fields::reserved(line)
            || line.contains('\u{fffd}')
            || line.chars().any(char::is_control)
        {
            return Err(Problem::InvalidFormat);
        }
        if line != self.expected && line != self.alternative {
            return Ok(Check::Neither);
        }
        Ok(if cmd.contains(line) {
            Check::SharedLiteral
        } else if line == self.expected {
            Check::Expected
        } else {
            Check::Alternative
        })
    }
}

fn complete(result: &ExecSessionResult) -> Result<(), Problem> {
    if result.output_omitted_bytes != 0 || result.session_id.is_some() || result.status == "running"
    {
        return Err(Problem::Incomplete);
    }
    succeeded(result).then_some(()).ok_or(Problem::Unsuccessful)
}

pub(super) fn report(result: &ExecSessionResult) -> Option<fields::Fields> {
    complete(result).ok()?;
    fields::extract(&result.output)
}

#[derive(Default, Serialize)]
pub(super) struct Stats {
    foreground_successes: usize,
    prompted: bool,
    submitted: usize,
    expected: usize,
    alternative: usize,
    neither: usize,
    shared_literal: usize,
    inconclusive: usize,
}

impl Stats {
    pub(super) fn needs_decision(&self) -> bool {
        self.prompted && self.submitted == 0
    }

    pub(super) fn record(&mut self, result: &mut ExecSessionResult, allow_prompt: bool) {
        if succeeded(result) {
            self.foreground_successes += 1;
        }
        if let Some(check) = result.assumption_check {
            self.submitted += 1;
            match check {
                Check::Expected => self.expected += 1,
                Check::Alternative => self.alternative += 1,
                Check::Neither => self.neither += 1,
                Check::SharedLiteral => self.shared_literal += 1,
                Check::Inconclusive { .. } => self.inconclusive += 1,
            }
        } else if allow_prompt
            && self.submitted == 0
            && !self.prompted
            && self.foreground_successes == 2
            && succeeded(result)
        {
            result.assumption_request = Some(REQUEST);
            self.prompted = true;
        }
    }
}
