//! Exact provider observations grouped by provider and model.

use std::{collections::BTreeMap, io};

use bamboo_domain::{ProviderModelCallUsage, ProviderUsageEvidence};
use serde::Serialize;

const MAX_GROUPS: usize = 64;

/// Sum of the observations that were actually reported for one counter.
/// Zero observations means the value is unknown, even when the sum is zero.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct MeasuredTokens {
    pub tokens: u64,
    pub measured_calls: u64,
}

/// Provider evidence across terminal calls, including errors and cancellations.
/// Each counter has independent coverage. Cache and reasoning can overlap input
/// and output. The total only includes explicit provider totals.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct ModelUsageTotals {
    pub calls: u64,
    pub confirmed_calls: u64,
    pub input_tokens: MeasuredTokens,
    pub output_tokens: MeasuredTokens,
    pub reasoning_tokens: MeasuredTokens,
    pub cache_read_input_tokens: MeasuredTokens,
    pub cache_creation_input_tokens: MeasuredTokens,
    pub cache_write_input_tokens: MeasuredTokens,
    pub total_tokens: MeasuredTokens,
}

/// A provider/model pair. Missing identifiers remain distinct from named ones.
#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct ModelUsageGroup {
    pub provider_id: Option<String>,
    pub model_id: Option<String>,
    pub usage: ModelUsageTotals,
}

/// Model calls in one query. The first 64 provider/model pairs in lexical
/// order are listed separately. All further pairs contribute to `other`.
#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct ModelUsageSummary {
    pub total: ModelUsageTotals,
    pub by_model: Vec<ModelUsageGroup>,
    pub other: ModelUsageTotals,
}

fn add(target: &mut u64, value: u64) -> io::Result<()> {
    *target = target.checked_add(value).ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidData, "model usage counter overflow")
    })?;
    Ok(())
}

impl From<Option<u64>> for MeasuredTokens {
    fn from(value: Option<u64>) -> Self {
        Self {
            tokens: value.unwrap_or_default(),
            measured_calls: u64::from(value.is_some()),
        }
    }
}

impl ModelUsageTotals {
    fn single(usage: ProviderUsageEvidence) -> Self {
        match usage {
            ProviderUsageEvidence::Unavailable => Self {
                calls: 1,
                ..Self::default()
            },
            ProviderUsageEvidence::Confirmed {
                counts,
                total_tokens,
            } => Self {
                calls: 1,
                confirmed_calls: 1,
                input_tokens: counts.input_tokens.into(),
                output_tokens: counts.output_tokens.into(),
                reasoning_tokens: counts.reasoning_tokens.into(),
                cache_read_input_tokens: counts.cache_read_input_tokens.into(),
                cache_creation_input_tokens: counts.cache_creation_input_tokens.into(),
                cache_write_input_tokens: counts.cache_write_input_tokens.into(),
                total_tokens: total_tokens.into(),
            },
        }
    }

    fn merge(&mut self, usage: &Self) -> io::Result<()> {
        add(&mut self.calls, usage.calls)?;
        add(&mut self.confirmed_calls, usage.confirmed_calls)?;
        for (sum, part) in [
            (&mut self.input_tokens, usage.input_tokens),
            (&mut self.output_tokens, usage.output_tokens),
            (&mut self.reasoning_tokens, usage.reasoning_tokens),
            (
                &mut self.cache_read_input_tokens,
                usage.cache_read_input_tokens,
            ),
            (
                &mut self.cache_creation_input_tokens,
                usage.cache_creation_input_tokens,
            ),
            (
                &mut self.cache_write_input_tokens,
                usage.cache_write_input_tokens,
            ),
            (&mut self.total_tokens, usage.total_tokens),
        ] {
            add(&mut sum.tokens, part.tokens)?;
            add(&mut sum.measured_calls, part.measured_calls)?;
        }
        Ok(())
    }
}

#[derive(Default)]
pub(crate) struct Breakdown {
    groups: BTreeMap<(Option<String>, Option<String>), ModelUsageTotals>,
    other: ModelUsageTotals,
}

impl Breakdown {
    pub(crate) fn record(&mut self, call: ProviderModelCallUsage) -> io::Result<()> {
        let key = (call.provider_id, call.model_id);
        self.groups
            .entry(key)
            .or_default()
            .merge(&ModelUsageTotals::single(call.usage))?;
        // Directory order varies across reads. Retain the same bounded prefix
        // even if an evicted pair appears again later.
        if self.groups.len() > MAX_GROUPS {
            if let Some((_, usage)) = self.groups.pop_last() {
                self.other.merge(&usage)?;
            }
        }
        Ok(())
    }

    pub(crate) fn finish(self) -> io::Result<ModelUsageSummary> {
        let mut total = self.other.clone();
        let mut by_model = Vec::with_capacity(self.groups.len());
        for ((provider_id, model_id), usage) in self.groups {
            total.merge(&usage)?;
            by_model.push(ModelUsageGroup {
                provider_id,
                model_id,
                usage,
            });
        }
        Ok(ModelUsageSummary {
            total,
            by_model,
            other: self.other,
        })
    }
}
