//! A forecast travels with an authorized command, but never enters its shell.
//! An exact match distinguishes these predictions. It cannot certify the
//! provenance of the command or the relevance of the chosen observation.
use super::{ExecSessionResult, ToolError};
use serde::{Deserialize, Serialize};

pub(super) mod ledger;
mod predicate;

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

const REQUEST: &str = "Before relying on an untested high-impact rule, identify a plausible alternative. Use your next authorized read of independent data as a test: add assumption={\"expected\":\"...\",\"alternative\":\"...\"} to exec_command with two distinct predicted output lines. Print only the observed value. Do not echo predictions or reuse the implementation. Skip if already supported or no material uncertainty.";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Prediction {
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
    Inconclusive,
}

fn succeeded(result: &ExecSessionResult) -> bool {
    result.status == "completed" && result.exit_code == Some(0) && result.error.is_none()
}

impl Prediction {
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

    pub(super) fn observe(&self, cmd: &str, result: &ExecSessionResult) -> Check {
        let raw = result.output.as_str();
        let line = raw
            .strip_suffix("\r\n")
            .or_else(|| raw.strip_suffix('\n'))
            .unwrap_or(raw);
        if !succeeded(result)
            || result.output_omitted_bytes != 0
            || line.is_empty()
            || line.trim() != line
            || line.contains('\u{fffd}')
            || line.chars().any(char::is_control)
        {
            return Check::Inconclusive;
        }
        if line != self.expected && line != self.alternative {
            return Check::Neither;
        }
        if cmd.contains(line) {
            Check::SharedLiteral
        } else if line == self.expected {
            Check::Expected
        } else {
            Check::Alternative
        }
    }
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
                Check::Inconclusive => self.inconclusive += 1,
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
