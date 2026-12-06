use std::collections::BTreeMap;
use std::io;

use serde::{Deserialize, Serialize};

use super::{ProviderTranscriptError, ProviderTranscriptState};

/// Limits on the audit history retained alongside the whole active replay epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderTranscriptRetention {
    pub historical_epochs: usize,
    pub retained_groups: usize,
    pub compact_json_bytes: usize,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ProviderTranscriptRetentionPressure {
    pub historical_epochs: bool,
    pub retained_groups: bool,
    pub compact_json_bytes: bool,
}

impl ProviderTranscriptRetentionPressure {
    fn any(self) -> bool {
        self.historical_epochs || self.retained_groups || self.compact_json_bytes
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ProviderTranscriptRetentionOutcome {
    pub pruned_epochs: usize,
    pub pruned_groups: usize,
    pub pruned_compact_json_bytes: usize,
    pub pressure: ProviderTranscriptRetentionPressure,
    pub active_overflow: ProviderTranscriptRetentionPressure,
}

impl ProviderTranscriptRetention {
    fn pressure(
        self,
        historical_epochs: usize,
        groups: usize,
        bytes: usize,
    ) -> ProviderTranscriptRetentionPressure {
        ProviderTranscriptRetentionPressure {
            historical_epochs: historical_epochs > self.historical_epochs,
            retained_groups: groups > self.retained_groups,
            compact_json_bytes: bytes > self.compact_json_bytes,
        }
    }
}

impl ProviderTranscriptState {
    pub fn minimum_retained_epoch(&self) -> u64 {
        self.minimum_retained_epoch
    }

    /// Carry forward the Main watermark before an older snapshot is written.
    /// If the watermark has overtaken its active epoch, reload the snapshot.
    pub fn adopt_retention_floor(&mut self, durable: &Self) -> Result<(), ProviderTranscriptError> {
        if durable.minimum_retained_epoch > self.epoch {
            return Err(ProviderTranscriptError::InvalidRetentionBoundary);
        }
        self.advance_retention_floor(durable.minimum_retained_epoch);
        Ok(())
    }

    pub(super) fn advance_retention_floor(&mut self, floor: u64) {
        debug_assert!(floor <= self.epoch);
        if floor <= self.minimum_retained_epoch {
            return;
        }
        self.minimum_retained_epoch = floor;
        self.groups.retain(|group| group.epoch >= floor);
        self.state_revision = self.state_revision.saturating_add(1);
    }

    pub fn compact_json_bytes(&self) -> serde_json::Result<usize> {
        compact_json_bytes(self)
    }

    /// Evict complete historical epochs, oldest first. If preserving the active
    /// epoch alone exceeds either total limit, report the excess and keep it.
    pub fn retain_history(
        &mut self,
        retention: ProviderTranscriptRetention,
    ) -> serde_json::Result<ProviderTranscriptRetentionOutcome> {
        let group_bytes = self
            .groups
            .iter()
            .map(compact_json_bytes)
            .collect::<serde_json::Result<Vec<_>>>()?;
        // Serialize the state header without copying any payloads.
        let groups = std::mem::take(&mut self.groups);
        let header_bytes = self.compact_json_bytes();
        self.groups = groups;
        let total_bytes =
            header_bytes? + groups_member_bytes(group_bytes.len(), group_bytes.iter().sum());
        self.retain_history_with_compact_sizes(
            retention,
            total_bytes,
            &group_bytes,
            self.minimum_retained_epoch != 0,
        )
    }

    /// Use sizes from a complete serialized lane when the writer preserves
    /// fields outside the typed representation. Group sizes are in state order.
    /// Such a writer must keep a nonempty active epoch and serialize the revision
    /// and watermark as JSON unsigned integers.
    pub fn retain_history_with_compact_sizes(
        &mut self,
        retention: ProviderTranscriptRetention,
        total_bytes: usize,
        group_bytes: &[usize],
        watermark_present: bool,
    ) -> serde_json::Result<ProviderTranscriptRetentionOutcome> {
        if group_bytes.len() != self.groups.len() {
            return Err(serde_json::Error::io(io::Error::other(
                "provider transcript group sizes do not match the stored state",
            )));
        }
        let mut remaining_bytes = total_bytes;
        let mut historical = BTreeMap::<u64, (usize, usize)>::new();
        let mut payload_bytes = 0;
        for (group, &bytes) in self.groups.iter().zip(group_bytes) {
            payload_bytes += bytes;
            if group.epoch < self.epoch {
                let (count, epoch_bytes) = historical.entry(group.epoch).or_default();
                *count += 1;
                *epoch_bytes += bytes;
            }
        }

        let original_groups = self.groups.len();
        let mut remaining_epochs = historical.len();
        let mut remaining_groups = original_groups;
        let header_bytes = total_bytes
            .checked_sub(groups_member_bytes(original_groups, payload_bytes))
            .ok_or_else(|| {
                serde_json::Error::io(io::Error::other(
                    "provider transcript compact size is smaller than its groups",
                ))
            })?;
        let extra_revision_bytes = decimal_bytes(self.state_revision.saturating_add(1))
            - decimal_bytes(self.state_revision);
        let mut floor = self.minimum_retained_epoch;
        let mut pressure = retention.pressure(remaining_epochs, remaining_groups, remaining_bytes);
        let mut outcome = ProviderTranscriptRetentionOutcome {
            pressure,
            ..Default::default()
        };
        for (epoch, (count, bytes)) in historical {
            if !pressure.any() {
                break;
            }
            outcome.pruned_epochs += 1;
            remaining_epochs -= 1;
            remaining_groups -= count;
            payload_bytes -= bytes;
            // The watermark and the new revision contribute to the exact size
            // of the compact state that the writer will publish.
            floor = epoch + 1;
            let watermark_bytes = if watermark_present {
                decimal_bytes(floor) - decimal_bytes(self.minimum_retained_epoch)
            } else {
                r#","minimum_retained_epoch":"#.len() + decimal_bytes(floor)
            };
            remaining_bytes = header_bytes
                + extra_revision_bytes
                + watermark_bytes
                + groups_member_bytes(remaining_groups, payload_bytes);
            pressure = retention.pressure(remaining_epochs, remaining_groups, remaining_bytes);
        }
        outcome.pruned_groups = original_groups - remaining_groups;
        outcome.pruned_compact_json_bytes = total_bytes.saturating_sub(remaining_bytes);
        outcome.active_overflow = pressure;
        self.advance_retention_floor(floor);
        Ok(outcome)
    }
}

pub(super) fn is_zero(value: &u64) -> bool {
    *value == 0
}

fn decimal_bytes(value: u64) -> usize {
    value.checked_ilog10().unwrap_or(0) as usize + 1
}

fn groups_member_bytes(groups: usize, group_bytes: usize) -> usize {
    if groups == 0 {
        return 0;
    }
    // The state omits the groups field entirely for an empty vector.
    r#","groups":[]"#.len() + group_bytes + (groups - 1)
}

fn compact_json_bytes(value: &impl Serialize) -> serde_json::Result<usize> {
    let mut counter = ByteCount::default();
    serde_json::to_writer(&mut counter, value)?;
    Ok(counter.0)
}

#[derive(Default)]
struct ByteCount(usize);

impl io::Write for ByteCount {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 += bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
