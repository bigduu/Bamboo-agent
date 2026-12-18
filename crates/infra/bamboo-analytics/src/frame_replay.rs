//! Offline replay of one append-ordered usage journal. Changes in a logical
//! frame and provider-reported read drops are independent observations.

use std::collections::HashSet;
use std::io::{self, BufRead};

use bamboo_domain::prompt_frame::{FrameSection, PromptFrame, PROMPT_FRAME_VERSION};
use bamboo_domain::{ModelCallStatus, ModelCallUsage, ModelContextResetReason, ModelTokenUsage};
use serde::{Deserialize, Serialize};

/// Relative to a normal input token. None explicitly selects read discounts
/// only, even on providers that publish an overlapping cache-write counter.
#[derive(Debug, Clone, Copy, Serialize)]
pub struct Rates {
    pub read: f64,
    pub creation: Option<f64>,
}

#[derive(Deserialize)]
struct Row {
    session_id: String,
    provider: String,
    model: String,
    model_context_epoch: Option<u64>,
    model_context_reset_reason: Option<ModelContextResetReason>,
    model_call: Option<ModelCallUsage>,
    prompt_frame: Option<PromptFrame>,
}

#[derive(Debug, Serialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Transition {
    FirstObservation,
    ScopeChanged,
    EpochChanged,
    PrefixChanged,
    PolicyChanged,
    UnexplainedReadDrop,
    Unchanged,
    MissingEvidence,
}

#[derive(Debug, Serialize)]
pub struct Comparison {
    pub line: usize,
    pub transition: Transition,
    pub reset: Option<ModelContextResetReason>,
    pub first_changed_section: Option<FrameSection>,
    pub policy_changed: Option<bool>,
    pub effort_changed: Option<bool>,
    pub read_drop: Option<u64>,
    pub input: Option<u64>,
    pub read: Option<u64>,
    pub creation: Option<u64>,
    pub write: Option<u64>,
    pub input_units: Option<f64>,
    pub scenario_recovered_reads: u64,
}

#[derive(Debug, Serialize)]
pub struct Report {
    pub rates: Rates,
    pub malformed_lines: usize,
    pub duplicate_calls: usize,
    pub framed_calls: usize,
    pub priced_calls: usize,
    pub comparable_read_pairs: usize,
    pub observed_input_units: Option<f64>,
    pub scenario_input_units: Option<f64>,
    pub calls: Vec<Comparison>,
}

impl Row {
    fn call(&self) -> Option<&ModelCallUsage> {
        self.model_call
            .as_ref()
            .filter(|call| call.schema_version == 1 && !call.call_id.is_empty())
    }

    fn frame(&self) -> Option<&PromptFrame> {
        self.prompt_frame.as_ref().filter(|frame| {
            frame.schema_version == PROMPT_FRAME_VERSION
                && !frame.sections.is_empty()
                && !self.session_id.is_empty()
                && !self.model.is_empty()
                && !self.provider.is_empty()
                && self.model_context_epoch.is_some()
                && self
                    .call()
                    .is_some_and(|call| call.status == ModelCallStatus::Success)
        })
    }

    fn usage(&self) -> Option<&ModelTokenUsage> {
        self.call()?.usage.as_ref()
    }

    fn reads(&self) -> Option<u64> {
        let usage = self.usage()?;
        let read = usage.cache_read_input_tokens?;
        (read <= usage.input_tokens?).then_some(read)
    }

    fn price(&self, rates: Rates) -> Option<(f64, u64)> {
        let usage = self.usage()?;
        let read = self.reads()?;
        let fresh = usage.input_tokens?.checked_sub(read)?;
        if usage
            .cache_creation_input_tokens
            .is_some_and(|count| count > fresh)
        {
            return None;
        }
        if let Some(rate) = rates.creation {
            let created = usage.cache_creation_input_tokens?;
            let uncached = fresh - created;
            Some((
                uncached as f64 + created as f64 * rate + read as f64 * rates.read,
                created,
            ))
        } else {
            Some((fresh as f64 + read as f64 * rates.read, fresh))
        }
    }
}

fn compare(prior: Option<&Row>, row: &Row, line: usize, rates: Rates) -> Comparison {
    let usage = row.usage();
    let price = row.price(rates);
    let mut result = Comparison {
        line,
        transition: Transition::MissingEvidence,
        reset: None,
        first_changed_section: None,
        policy_changed: None,
        effort_changed: None,
        read_drop: None,
        input: usage.and_then(|u| u.input_tokens),
        read: row.reads(),
        creation: usage.and_then(|u| u.cache_creation_input_tokens),
        write: usage.and_then(|u| u.cache_write_input_tokens),
        input_units: price.map(|(units, _)| units),
        scenario_recovered_reads: 0,
    };
    let Some(frame) = row.frame() else {
        return result;
    };
    let Some(old) = prior else {
        result.transition = Transition::FirstObservation;
        return result;
    };
    let Some(before) = old.frame() else {
        return result;
    };
    if old.session_id != row.session_id
        || before.session_birth_us != frame.session_birth_us
        || old.provider != row.provider
        || old.model != row.model
        || old.call().and_then(|c| c.provider.as_ref())
            != row.call().and_then(|c| c.provider.as_ref())
    {
        result.transition = Transition::ScopeChanged;
        return result;
    }

    let matched = before
        .sections
        .iter()
        .zip(&frame.sections)
        .take_while(|(a, b)| a == b)
        .count();
    result.first_changed_section = frame
        .sections
        .get(matched)
        .or_else(|| before.sections.get(matched))
        .map(|p| p.section);
    let policy_changed = before.policy != frame.policy;
    result.policy_changed = Some(policy_changed);
    result.effort_changed = Some(before.policy.reasoning_effort != frame.policy.reasoning_effort);
    result.read_drop = old
        .reads()
        .zip(row.reads())
        .map(|(a, b)| a.saturating_sub(b));
    // last_reset_reason persists on later rows. Only an epoch transition is a reset.
    let reset = row.model_context_epoch != old.model_context_epoch;
    result.transition = if reset {
        result.reset = row.model_context_reset_reason;
        Transition::EpochChanged
    } else if result.first_changed_section.is_some() {
        Transition::PrefixChanged
    } else if policy_changed {
        Transition::PolicyChanged
    } else if result.read_drop.is_some_and(|drop| drop > 0) {
        Transition::UnexplainedReadDrop
    } else {
        Transition::Unchanged
    };

    // Sensitivity experiment only. Hold each prompt size fixed. For an isolated
    // prefix edit, what if reads had stayed at the previous level? Never move
    // more tokens than the currently priced creation (or fresh input) bucket.
    if result.first_changed_section.is_some()
        && !policy_changed
        && !reset
        && !frame.policy.continuation
    {
        if let (Some(drop), Some((_, available))) = (result.read_drop, price) {
            result.scenario_recovered_reads = drop.min(available);
        }
    }
    result
}

/// Read one local journal in file order. Unknown evidence breaks adjacency.
/// No prompt, identifier, fingerprint or free-form provider field is returned.
pub fn replay(reader: impl BufRead, rates: Rates) -> io::Result<Report> {
    if !(0.0..=1.0).contains(&rates.read)
        || rates
            .creation
            .is_some_and(|rate| !rate.is_finite() || rate < 1.0)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid cache rate multipliers",
        ));
    }
    let mut report = Report {
        rates,
        malformed_lines: 0,
        duplicate_calls: 0,
        framed_calls: 0,
        priced_calls: 0,
        comparable_read_pairs: 0,
        observed_input_units: None,
        scenario_input_units: None,
        calls: Vec::new(),
    };
    let mut previous = None;
    let mut seen = HashSet::new();
    for (index, line) in reader.split(b'\n').enumerate() {
        let Ok(row) = serde_json::from_slice::<Row>(&line?) else {
            report.malformed_lines += 1;
            previous = None;
            continue;
        };
        if let Some(call) = row.call() {
            if !seen.insert(call.call_id.clone()) {
                report.duplicate_calls += 1;
                continue;
            }
        }
        let result = compare(previous.as_ref(), &row, index + 1, rates);
        report.framed_calls += usize::from(row.frame().is_some());
        report.comparable_read_pairs += usize::from(result.read_drop.is_some());
        if let Some(units) = result.input_units {
            let delta = result.scenario_recovered_reads as f64
                * (rates.creation.unwrap_or(1.0) - rates.read);
            *report.observed_input_units.get_or_insert(0.0) += units;
            *report.scenario_input_units.get_or_insert(0.0) += units - delta;
            report.priced_calls += 1;
        }
        report.calls.push(result);
        previous = Some(row);
    }
    Ok(report)
}

#[cfg(test)]
mod tests;
