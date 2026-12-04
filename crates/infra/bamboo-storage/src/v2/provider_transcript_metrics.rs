use bamboo_domain::{ProviderTranscriptRetentionOutcome, ProviderTranscriptState};
use serde::Serialize;
use std::collections::{HashSet, VecDeque};

use super::PERSISTENCE_METRIC_WINDOW;

pub(super) const SAMPLE_EVERY: u64 = 16;

/// Statistics over the recent sample window. An empty window reports zeroes.
#[derive(Debug, Clone, Default, Serialize)]
pub struct ProviderTranscriptMetricDistribution {
    pub last: usize,
    pub max: usize,
    pub p50: usize,
    pub p95: usize,
}

/// Numeric footprint of the provider transcript retained by ordinary full saves.
#[derive(Debug, Clone, Serialize)]
pub struct ProviderTranscriptPersistenceMetricsSnapshot {
    /// Successful ordinary full saves that serialized a nonempty transcript state.
    pub eligible_full_saves: u64,
    pub sampled_full_saves: u64,
    pub sample_every: u64,
    pub sample_window: usize,
    pub recent_samples: usize,
    /// Distinct epochs older than the current epoch that still hold groups.
    pub historical_epochs: ProviderTranscriptMetricDistribution,
    pub retained_groups: ProviderTranscriptMetricDistribution,
    pub retained_items: ProviderTranscriptMetricDistribution,
    /// Compact JSON byte length of the transcript state, including its metadata.
    pub compact_json_bytes: ProviderTranscriptMetricDistribution,
    pub retention: ProviderTranscriptRetentionMetrics,
}

/// Counters for physically committed retention outcomes since process startup.
#[derive(Debug, Clone, Default, Serialize)]
pub struct ProviderTranscriptRetentionMetrics {
    pub pruned_saves: u64,
    pub pruned_epochs: u64,
    pub pruned_groups: u64,
    pub pruned_compact_json_bytes: u64,
    /// A single prune can be driven by multiple limits.
    pub epoch_limit_prune_saves: u64,
    pub group_limit_prune_saves: u64,
    pub byte_limit_prune_saves: u64,
    /// Saves that retained a whole active epoch despite exceeding a total limit.
    pub active_group_limit_saves: u64,
    pub active_byte_limit_saves: u64,
}

impl Default for ProviderTranscriptPersistenceMetricsSnapshot {
    fn default() -> Self {
        ProviderTranscriptMetrics::default().snapshot(0)
    }
}

#[derive(Debug)]
pub(super) struct ProviderTranscriptFootprint {
    historical_epochs: usize,
    retained_groups: usize,
    retained_items: usize,
    compact_json_bytes: usize,
}

impl ProviderTranscriptFootprint {
    pub(super) fn measure(transcript: &ProviderTranscriptState) -> Option<Self> {
        let compact_json_bytes = transcript.compact_json_bytes().ok()?;

        let mut historical_epochs = HashSet::new();
        let mut retained_items = 0;
        for group in transcript.groups() {
            if group.epoch() < transcript.epoch() {
                historical_epochs.insert(group.epoch());
            }
            retained_items += group.items().len();
        }
        Some(Self {
            historical_epochs: historical_epochs.len(),
            retained_groups: transcript.groups().len(),
            retained_items,
            compact_json_bytes,
        })
    }
}

#[derive(Debug, Default)]
pub(super) struct ProviderTranscriptMetrics {
    sampled_full_saves: u64,
    recent: VecDeque<ProviderTranscriptFootprint>,
    retention: ProviderTranscriptRetentionMetrics,
}

impl ProviderTranscriptMetrics {
    pub(super) fn record(&mut self, footprint: ProviderTranscriptFootprint) {
        self.sampled_full_saves = self.sampled_full_saves.saturating_add(1);
        if self.recent.len() == PERSISTENCE_METRIC_WINDOW {
            self.recent.pop_front();
        }
        self.recent.push_back(footprint);
    }

    pub(super) fn record_retention(&mut self, outcome: ProviderTranscriptRetentionOutcome) {
        let stats = &mut self.retention;
        if outcome.pruned_epochs > 0 {
            stats.pruned_saves = stats.pruned_saves.saturating_add(1);
            stats.pruned_epochs = stats
                .pruned_epochs
                .saturating_add(outcome.pruned_epochs as u64);
            stats.pruned_groups = stats
                .pruned_groups
                .saturating_add(outcome.pruned_groups as u64);
            stats.pruned_compact_json_bytes = stats
                .pruned_compact_json_bytes
                .saturating_add(outcome.pruned_compact_json_bytes as u64);
            stats.epoch_limit_prune_saves = stats
                .epoch_limit_prune_saves
                .saturating_add(u64::from(outcome.pressure.historical_epochs));
            stats.group_limit_prune_saves = stats
                .group_limit_prune_saves
                .saturating_add(u64::from(outcome.pressure.retained_groups));
            stats.byte_limit_prune_saves = stats
                .byte_limit_prune_saves
                .saturating_add(u64::from(outcome.pressure.compact_json_bytes));
        }
        stats.active_group_limit_saves = stats
            .active_group_limit_saves
            .saturating_add(u64::from(outcome.active_overflow.retained_groups));
        stats.active_byte_limit_saves = stats
            .active_byte_limit_saves
            .saturating_add(u64::from(outcome.active_overflow.compact_json_bytes));
    }

    pub(super) fn snapshot(
        &self,
        eligible_full_saves: u64,
    ) -> ProviderTranscriptPersistenceMetricsSnapshot {
        let distribution = |select: fn(&ProviderTranscriptFootprint) -> usize| {
            let Some(last) = self.recent.back() else {
                return ProviderTranscriptMetricDistribution::default();
            };
            let mut values: Vec<_> = self.recent.iter().map(select).collect();
            values.sort_unstable();
            let percentile = |percent: usize| values[((values.len() - 1) * percent).div_ceil(100)];
            ProviderTranscriptMetricDistribution {
                last: select(last),
                max: values[values.len() - 1],
                p50: percentile(50),
                p95: percentile(95),
            }
        };
        ProviderTranscriptPersistenceMetricsSnapshot {
            eligible_full_saves,
            sampled_full_saves: self.sampled_full_saves,
            sample_every: SAMPLE_EVERY,
            sample_window: PERSISTENCE_METRIC_WINDOW,
            recent_samples: self.recent.len(),
            historical_epochs: distribution(|sample| sample.historical_epochs),
            retained_groups: distribution(|sample| sample.retained_groups),
            retained_items: distribution(|sample| sample.retained_items),
            compact_json_bytes: distribution(|sample| sample.compact_json_bytes),
            retention: self.retention.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SessionStoreV2;
    use bamboo_domain::{
        provider_transcript_boundary_sha256, ProviderFamily, ProviderProtocol, Session, Storage,
    };
    use std::io;

    #[tokio::test]
    async fn only_eligible_full_saves_advance_transcript_sampling() -> io::Result<()> {
        let home = tempfile::tempdir()?;
        let storage = SessionStoreV2::new(home.path().to_owned()).await?;
        let mut session = Session::new("provider-footprint-sampling", "model");
        storage.save_session(&session).await?;
        let initial = storage.persistence_metrics().provider_transcript;
        assert_eq!(initial.eligible_full_saves, 0);
        assert_eq!(initial.recent_samples, 0);

        let boundary =
            provider_transcript_boundary_sha256(Some("fixture"), Some("openai")).unwrap();
        session
            .activate_provider_transcript_route(
                ProviderFamily::OpenAi,
                ProviderProtocol::OpenAiResponsesV1,
                &boundary,
            )
            .unwrap();
        storage.save_session(&session).await?;
        storage.save_runtime_state(&session).await?;
        let first = storage.persistence_metrics().provider_transcript;
        assert_eq!(first.eligible_full_saves, 1);
        assert_eq!(first.sampled_full_saves, 1);
        assert_eq!(first.retained_groups.last, 0);
        assert!(first.compact_json_bytes.last > 0);

        for _ in 1..SAMPLE_EVERY {
            storage.save_session(&session).await?;
        }
        let before_next_sample = storage.persistence_metrics().provider_transcript;
        assert_eq!(before_next_sample.eligible_full_saves, SAMPLE_EVERY);
        assert_eq!(before_next_sample.sampled_full_saves, 1);
        storage.save_session(&session).await?;
        let second = storage.persistence_metrics().provider_transcript;
        assert_eq!(second.eligible_full_saves, SAMPLE_EVERY + 1);
        assert_eq!(second.sampled_full_saves, 2);

        drop(storage);
        let reopened = SessionStoreV2::new(home.path().to_owned()).await?;
        let saved = reopened.load_session(&session.id).await?.unwrap();
        assert_eq!(saved.provider_transcript, session.provider_transcript);
        let metrics = reopened.persistence_metrics().provider_transcript;
        assert_eq!(metrics.eligible_full_saves, 0);
        assert_eq!(metrics.sampled_full_saves, 0);
        Ok(())
    }

    #[test]
    fn distributions_evict_old_samples_without_resetting_counts() {
        let mut metrics = ProviderTranscriptMetrics::default();
        for bytes in [10_000].into_iter().chain(1..=PERSISTENCE_METRIC_WINDOW) {
            metrics.record(ProviderTranscriptFootprint {
                historical_epochs: 0,
                retained_groups: 1,
                retained_items: 2,
                compact_json_bytes: bytes,
            });
        }

        let snapshot = metrics.snapshot(PERSISTENCE_METRIC_WINDOW as u64 * SAMPLE_EVERY + 1);
        assert_eq!(
            snapshot.sampled_full_saves,
            snapshot.sample_window as u64 + 1
        );
        assert_eq!(snapshot.recent_samples, snapshot.sample_window);
        let bytes = snapshot.compact_json_bytes;
        assert_eq!(
            (bytes.last, bytes.max, bytes.p50, bytes.p95),
            (1024, 1024, 513, 973)
        );
    }
}
