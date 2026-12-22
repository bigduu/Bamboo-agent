//! Offline trigger replay in base-input-token equivalents. For trigger T, reset
//! prompt P0, growth g and R rounds, an epoch lasts max(1,(T-P0)/g) rounds.
//! Expected compactions are max(0,R/rounds_per_epoch-1). The mean prompt is
//! (P0+T)/2. Each round costs read_price*(mean-g)+g, each compaction costs
//! T+(write_price-read_price)*P0. Output is valued at 1.0 in this prompt-only
//! model. T is the nominal window fraction. Usage rows do not record the
//! complete runtime threshold policy. Mean prompt assumes a full epoch even
//! for a short final epoch, so the curve estimates steady-state costs.
//! Compaction counts are estimated separately for each independent session.
//! Optional timing models only the assumed compaction delay.
//!
//! A recommendation needs at least 10 rounds, 3 observed compactions and
//! positive measured growth. The band contains contiguous tested ratios within
//! 1% of the minimum. Truncation or overflow withholds a recommendation.

pub mod jsonl;

use serde::Serialize;
use std::collections::BTreeMap;

pub const CACHE_READ_MULTIPLIER: f64 = 0.1;
pub const CACHE_WRITE_1H_MULTIPLIER: f64 = 2.0;

#[derive(Debug, Clone)]
pub struct ThresholdSweepOptions {
    pub candidate_ratios: Vec<f64>,
    pub current_trigger_ratio: f64,
    pub assumed_compaction_seconds: Option<f64>,
}

/// Both exact-history strategies bypass the summary engine. Keep the
/// historical retrieval_window counter on the wire for report compatibility.
pub fn excludes_summary_sweep(strategy: &str) -> bool {
    matches!(strategy, "retrieval_window" | "state_first")
}

impl Default for ThresholdSweepOptions {
    fn default() -> Self {
        Self {
            candidate_ratios: (40..=95).step_by(5).map(|p| p as f64 / 100.0).collect(),
            current_trigger_ratio: 0.8,
            assumed_compaction_seconds: None,
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("sweep requires positive ratios up to 1, at least one candidate and a finite nonnegative latency")]
pub struct SweepOptionsError;

#[derive(Debug, Clone)]
pub struct ThresholdSweepRow {
    pub session_id: String,
    pub ts: String,
    pub provider: String,
    pub model: String,
    pub epoch: Option<u64>,
    pub reset_reason: Option<String>,
    pub window: Option<u64>,
    pub prompt: Option<u64>,
    pub retrieval_window: bool,
    pub summary: u64,
    pub truncation_or_overflow: bool,
}

#[derive(Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ExcludedRows {
    pub calls_without_epoch: usize,
    pub rows_without_window: usize,
    pub rows_without_prompt: usize,
    pub incomplete_identity: usize,
    pub retrieval_window_calls: usize,
}

#[derive(Debug, Serialize)]
pub struct ThresholdSweepReport {
    /// Forecast assumptions accompany serialized reports as well as the CLI.
    pub assumptions: SweepAssumptions,
    pub excluded: ExcludedRows,
    pub groups: Vec<SweepGroup>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SweepAssumptions {
    pub cache_read_multiplier: f64,
    pub cache_write_multiplier: f64,
    pub output_multiplier: f64,
    pub time_axis: &'static str,
    pub threshold_basis: &'static str,
    pub mean_prompt_basis: &'static str,
    pub assumed_compaction_seconds: Option<f64>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SweepGroup {
    pub provider: String,
    pub model: String,
    pub window_tokens: u64,
    pub sessions: usize,
    pub rounds: usize,
    pub epochs: usize,
    pub current_trigger_ratio: f64,
    pub post_compaction_prompt_tokens: Option<f64>,
    pub growth_tokens_per_round: f64,
    /// Median of all observed epoch peaks, including the open final epoch.
    pub observed_trigger_tokens: Option<f64>,
    pub summary_tokens_p50: Option<f64>,
    pub candidates: Vec<SweepCandidate>,
    pub recommendation: Recommendation,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SweepCandidate {
    pub trigger_ratio: f64,
    pub trigger_tokens: u64,
    pub expected_rounds_per_epoch: f64,
    pub expected_compactions: f64,
    pub total_prompt_equiv_tokens: f64,
    pub delta_vs_current_percent: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_compaction_seconds: Option<f64>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RatioBand {
    pub from_ratio: f64,
    pub to_ratio: f64,
}

#[derive(Debug, Serialize)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum Recommendation {
    InsufficientSample {
        reason: &'static str,
    },
    Band {
        best_ratio: f64,
        best_tokens: u64,
        band: RatioBand,
        saving_vs_current_percent: f64,
    },
}

fn median(values: &mut [u64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    values.sort_unstable();
    let mid = values.len() / 2;
    Some((values[mid] as f64 + values[(values.len() - 1) / 2] as f64) / 2.0)
}

impl SweepGroup {
    fn trigger_tokens(&self, ratio: f64) -> u64 {
        // Whole percentages use the same integer division as TokenBudget.
        let percent = (ratio * 100.0).round();
        if (ratio - percent / 100.0).abs() <= f64::EPSILON {
            return (u128::from(self.window_tokens) * percent as u128 / 100) as u64;
        }
        (ratio * self.window_tokens as f64).floor() as u64
    }

    fn candidate(
        &self,
        ratio: f64,
        p0: f64,
        latency: Option<f64>,
        sessions: &BTreeMap<String, usize>,
    ) -> SweepCandidate {
        let trigger = self.trigger_tokens(ratio) as f64;
        let growth = self.growth_tokens_per_round;
        let duration = ((trigger - p0) / growth).max(1.0);
        let count: f64 = sessions
            .values()
            .map(|&rounds| (rounds as f64 / duration - 1.0).max(0.0))
            .sum();
        let round_cost = CACHE_READ_MULTIPLIER * ((p0 + trigger) / 2.0 - growth) + growth;
        let reset_cost = trigger + (CACHE_WRITE_1H_MULTIPLIER - CACHE_READ_MULTIPLIER) * p0;
        SweepCandidate {
            trigger_ratio: ratio,
            trigger_tokens: trigger as u64,
            expected_rounds_per_epoch: duration,
            expected_compactions: count,
            total_prompt_equiv_tokens: self.rounds as f64 * round_cost + count * reset_cost,
            delta_vs_current_percent: 0.0,
            expected_compaction_seconds: latency.map(|s| count * s),
        }
    }
    fn recommend(
        &mut self,
        opts: &ThresholdSweepOptions,
        ratios: &[f64],
        veto: bool,
        measured_rounds: usize,
        sessions: &BTreeMap<String, usize>,
    ) {
        let Some(p0) = self.post_compaction_prompt_tokens else {
            return;
        };
        if veto {
            self.recommendation = Recommendation::InsufficientSample {
                reason: "observed truncation or budget overflow",
            };
            return;
        }
        if measured_rounds < 10 || self.epochs < 3 || self.growth_tokens_per_round <= 0.0 {
            return;
        }
        let current = self
            .candidate(opts.current_trigger_ratio, p0, None, sessions)
            .total_prompt_equiv_tokens;
        let reachable = |ratio: f64| self.trigger_tokens(ratio) as f64 > p0;
        if !reachable(opts.current_trigger_ratio) {
            self.recommendation = Recommendation::InsufficientSample {
                reason: "current trigger is below the measured reset prompt",
            };
            return;
        }
        self.candidates = ratios
            .iter()
            .filter(|&&ratio| reachable(ratio))
            .map(|&ratio| {
                let mut row = self.candidate(ratio, p0, opts.assumed_compaction_seconds, sessions);
                row.delta_vs_current_percent =
                    100.0 * (row.total_prompt_equiv_tokens - current) / current;
                row
            })
            .collect();
        if self.candidates.is_empty() {
            self.recommendation = Recommendation::InsufficientSample {
                reason: "no candidate exceeds the measured reset prompt",
            };
            return;
        }
        let (idx, best) = self
            .candidates
            .iter()
            .enumerate()
            .min_by(|(_, a), (_, b)| {
                a.total_prompt_equiv_tokens
                    .total_cmp(&b.total_prompt_equiv_tokens)
            })
            .expect("validated nonempty candidates");
        let ceiling = best.total_prompt_equiv_tokens * 1.01;
        let mut lo = idx;
        let mut hi = idx;
        while lo > 0 && self.candidates[lo - 1].total_prompt_equiv_tokens <= ceiling {
            lo -= 1;
        }
        while hi + 1 < self.candidates.len()
            && self.candidates[hi + 1].total_prompt_equiv_tokens <= ceiling
        {
            hi += 1;
        }
        self.recommendation = Recommendation::Band {
            best_ratio: best.trigger_ratio,
            best_tokens: best.trigger_tokens,
            band: RatioBand {
                from_ratio: self.candidates[lo].trigger_ratio,
                to_ratio: self.candidates[hi].trigger_ratio,
            },
            saving_vs_current_percent: -best.delta_vs_current_percent,
        };
    }
}

/// Groups each session epoch by its median logged capacity, so distinct context
/// windows stay separate and a single outlier within an epoch cannot move it.
/// Only an observed epoch transition attributed to compression measures P0.
pub fn threshold_sweep(
    rows: impl IntoIterator<Item = ThresholdSweepRow>,
    opts: &ThresholdSweepOptions,
) -> Result<ThresholdSweepReport, SweepOptionsError> {
    let valid = |r: f64| r > 0.0 && r <= 1.0;
    if !valid(opts.current_trigger_ratio)
        || opts.candidate_ratios.is_empty()
        || !opts.candidate_ratios.iter().all(|&r| valid(r))
        || opts
            .assumed_compaction_seconds
            .is_some_and(|s| !s.is_finite() || s < 0.0)
    {
        return Err(SweepOptionsError);
    }
    let mut ratios = opts.candidate_ratios.clone();
    ratios.sort_by(f64::total_cmp);
    ratios.dedup();
    let mut excluded = ExcludedRows::default();
    let mut epochs = BTreeMap::new();
    for row in rows {
        let Some(epoch) = row.epoch else {
            excluded.calls_without_epoch += 1;
            continue;
        };
        if row.session_id.is_empty() || row.provider.is_empty() || row.model.is_empty() {
            excluded.incomplete_identity += 1;
            continue;
        }
        epochs
            .entry((
                row.provider.clone(),
                row.model.clone(),
                row.session_id.clone(),
                epoch,
            ))
            .or_insert_with(Vec::new)
            .push(row);
    }
    #[derive(Default)]
    struct Measurements {
        sessions: BTreeMap<String, usize>,
        measured_rounds: usize,
        starts: Vec<u64>,
        peaks: Vec<u64>,
        summaries: Vec<u64>,
        growth: f64,
        intervals: usize,
        veto: bool,
    }
    let mut groups = BTreeMap::<_, Measurements>::new();
    let mut previous = None;
    for ((provider, model, session, epoch), mut calls) in epochs {
        calls.sort_by(|a, b| a.ts.cmp(&b.ts));
        let reset = &calls[0];
        let reset_prompt = (!reset.ts.is_empty()
            && reset.reset_reason.as_deref() == Some("compression")
            && reset.window.unwrap_or(0) > 0
            && !reset.retrieval_window)
            .then_some(reset.prompt)
            .flatten()
            .filter(|&tokens| tokens > 0);
        let ordered = !calls.iter().any(|row| {
            row.ts.is_empty() && !row.retrieval_window && row.window.unwrap_or_default() > 0
        });
        let mut veto = false;
        for call in calls
            .iter()
            .filter(|r| !r.ts.is_empty() && !r.retrieval_window && r.truncation_or_overflow)
        {
            veto = true;
            if let Some(window) = call.window.filter(|&w| w > 0) {
                groups
                    .entry((provider.clone(), model.clone(), window))
                    .or_default()
                    .veto = true;
            }
        }
        calls.retain(|row| {
            if row.ts.is_empty() {
                excluded.incomplete_identity += 1;
            } else if row.window.unwrap_or(0) == 0 {
                excluded.rows_without_window += 1;
            } else if row.retrieval_window {
                excluded.retrieval_window_calls += 1;
            } else {
                return true;
            }
            false
        });
        if calls.is_empty() {
            continue;
        }
        let mut windows: Vec<_> = calls.iter().filter_map(|r| r.window).collect();
        let window = median(&mut windows).unwrap().round() as u64;
        let identity = (provider.clone(), model.clone(), session.clone());
        let transition = previous.as_ref().is_some_and(|(prior, n): &(_, u64)| {
            prior == &identity && n.checked_add(1) == Some(epoch)
        });
        previous = Some((identity, epoch));
        let m = groups.entry((provider, model, window)).or_default();
        m.veto |= veto;
        *m.sessions.entry(session).or_default() += calls.len();
        if transition {
            m.starts.extend(reset_prompt);
        }
        m.summaries
            .extend(calls.iter().map(|r| r.summary).filter(|&s| s > 0));

        // Preserve each measurement's round index across gaps in telemetry.
        let samples: Vec<_> = calls
            .iter()
            .enumerate()
            .filter_map(|(index, row)| {
                let prompt = row.prompt.filter(|&tokens| tokens > 0);
                if prompt.is_none() {
                    excluded.rows_without_prompt += 1;
                }
                prompt.map(|tokens| (index, tokens))
            })
            .collect();
        if let (Some(&(first_index, first)), Some(&(last_index, _))) =
            (samples.first(), samples.last())
        {
            let peak = samples.iter().map(|&(_, tokens)| tokens).max().unwrap();
            m.peaks.push(peak);
            if ordered {
                m.measured_rounds += samples.len();
                m.growth += (peak - first) as f64;
                m.intervals += (last_index - first_index).max(1);
            }
        }
    }
    let mut reports = Vec::with_capacity(groups.len());
    for ((provider, model, window_tokens), mut measured) in groups {
        if measured.sessions.is_empty() {
            continue;
        }
        let mut group = SweepGroup {
            provider,
            model,
            window_tokens,
            sessions: measured.sessions.len(),
            rounds: measured.sessions.values().sum(),
            epochs: measured.starts.len(),
            current_trigger_ratio: opts.current_trigger_ratio,
            post_compaction_prompt_tokens: median(&mut measured.starts),
            growth_tokens_per_round: measured.growth / measured.intervals.max(1) as f64,
            observed_trigger_tokens: median(&mut measured.peaks),
            summary_tokens_p50: median(&mut measured.summaries),
            candidates: Vec::new(),
            recommendation: Recommendation::InsufficientSample {
                reason:
                    "requires ten rounds, three measured compactions and positive prompt growth",
            },
        };
        group.recommend(
            opts,
            &ratios,
            measured.veto,
            measured.measured_rounds,
            &measured.sessions,
        );
        reports.push(group);
    }
    Ok(ThresholdSweepReport {
        assumptions: SweepAssumptions {
            cache_read_multiplier: CACHE_READ_MULTIPLIER,
            cache_write_multiplier: CACHE_WRITE_1H_MULTIPLIER,
            output_multiplier: 1.0,
            time_axis: if opts.assumed_compaction_seconds.is_some() {
                "assumed"
            } else {
                "unavailable"
            },
            threshold_basis: "nominal_window_fraction_before_runtime_reserves",
            mean_prompt_basis: "steady_state_full_epoch",
            assumed_compaction_seconds: opts.assumed_compaction_seconds,
        },
        excluded,
        groups: reports,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn calls() -> Vec<ThresholdSweepRow> {
        (0..4)
            .flat_map(|epoch| {
                (0..10).map(move |round| ThresholdSweepRow {
                    session_id: "session".into(),
                    ts: format!("{epoch:02}:{round:02}"),
                    provider: "provider".into(),
                    model: "model".into(),
                    epoch: Some(epoch),
                    reset_reason: Some("compression".into()),
                    window: Some(100_000),
                    prompt: Some(18_000 + round * 1_000),
                    retrieval_window: false,
                    summary: 0,
                    truncation_or_overflow: false,
                })
            })
            .collect()
    }

    #[test]
    fn fractional_token_thresholds_do_not_exceed_the_runtime_boundary() {
        let mut rows = calls();
        for row in &mut rows {
            row.window = Some(131_072);
            row.prompt = row.prompt.map(|p| p + 72_089 - 18_000);
        }
        let report = threshold_sweep(rows, &Default::default()).unwrap();
        let group = &report.groups[0];
        assert_eq!(group.trigger_tokens(0.55), 72_089);
        assert!(group.candidates.iter().all(|c| c.trigger_tokens > 72_089));
        assert_eq!(group.candidates[0].trigger_ratio, 0.60);
    }

    #[test]
    fn uses_explicit_latency_and_prices_the_current_ratio_outside_the_grid() {
        let opts = ThresholdSweepOptions {
            candidate_ratios: vec![0.75, 0.55, 0.55],
            current_trigger_ratio: 0.8,
            assumed_compaction_seconds: Some(2.0),
        };
        let report = threshold_sweep(calls(), &opts).unwrap();
        let group = &report.groups[0];
        assert_eq!(group.candidates.len(), 2);
        let best = &group.candidates[0];
        assert_eq!(best.trigger_tokens, 55_000);
        assert_eq!(
            best.expected_compaction_seconds,
            Some(best.expected_compactions * 2.0)
        );
        assert!(best.delta_vs_current_percent < 0.0);
        assert!(matches!(
            group.recommendation,
            Recommendation::Band {
                best_ratio: 0.55,
                ..
            }
        ));
    }

    #[test]
    fn undated_truncation_cannot_veto_windows_in_other_sessions() {
        let mut rows = calls();
        let mut other = rows[0].clone();
        other.session_id = "other".into();
        other.window = Some(200_000);
        rows.push(other.clone());
        other.ts.clear();
        other.window = Some(100_000);
        other.truncation_or_overflow = true;
        rows.push(other);

        let report = threshold_sweep(rows, &Default::default()).unwrap();
        assert_eq!(report.excluded.incomplete_identity, 1);
        assert_eq!(report.groups[0].window_tokens, 100_000);
        assert!(!report.groups[0].candidates.is_empty());
    }

    #[test]
    fn veto_applies_to_the_logged_window_and_the_epoch_median() {
        let mut rows = calls();
        let mut flagged = rows[0].clone();
        flagged.epoch = Some(4);
        flagged.truncation_or_overflow = true;
        rows.push(flagged.clone());
        for round in 1..=2 {
            let mut sparse = flagged.clone();
            sparse.truncation_or_overflow = false;
            sparse.ts = format!("04:{round:02}");
            sparse.window = Some(200_000);
            sparse.prompt = None;
            rows.push(sparse);
        }
        let report = threshold_sweep(rows, &Default::default()).unwrap();
        assert_eq!(report.groups.len(), 2);
        assert!(report
            .groups
            .iter()
            .all(|group| group.candidates.is_empty()));
    }

    #[test]
    fn only_ordered_summary_samples_qualify_for_the_growth_fit() {
        let mut rows = calls();
        rows.retain(|row| row.epoch == Some(0) || row.ts.ends_with("00") || row.ts.ends_with("01"));
        rows[0].ts.clear();
        let report = threshold_sweep(rows.clone(), &Default::default()).unwrap();
        assert!(report.groups[0].candidates.is_empty());
        // An undated retrieval archive cannot invalidate the ordered summary calls.
        rows[0].retrieval_window = true;
        let report = threshold_sweep(rows, &Default::default()).unwrap();
        assert_eq!(report.groups[0].growth_tokens_per_round, 1000.0);
        assert!(!report.groups[0].candidates.is_empty());
    }

    #[test]
    fn rollback_and_overflow_withhold_numeric_recommendations() {
        let mut rows = calls();
        for row in rows.iter_mut().filter(|r| r.epoch == Some(2)) {
            row.reset_reason = Some("rollback".into());
        }
        let report = threshold_sweep(rows, &Default::default()).unwrap();
        assert_eq!(report.groups[0].epochs, 2);
        assert!(report.groups[0].candidates.is_empty());
        let mut rows = calls();
        rows[17].truncation_or_overflow = true;
        let report = threshold_sweep(rows, &Default::default()).unwrap();
        assert!(matches!(
            report.groups[0].recommendation,
            Recommendation::InsufficientSample { .. }
        ));
        assert!(report.groups[0].candidates.is_empty());
    }
}
