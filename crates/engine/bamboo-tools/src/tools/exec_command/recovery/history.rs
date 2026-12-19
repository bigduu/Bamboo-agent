//! A checkpoint epoch identifies the *observed set*, not a path, a task
//! score or an assertion that a particular command wrote every file in it.
//! Never pair a later observation with an earlier version by filename alone.
use super::population::{self, Delta};
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::{BTreeSet, VecDeque};

#[cfg(test)]
#[path = "history_tests.rs"]
mod tests;

const RECENT_MAPS: usize = 4;
const RECEIPT_CHANGES: usize = 4;

#[derive(Clone, Debug, Serialize)]
pub(in crate::tools::exec_command) struct Frame {
    epoch: u64,
    current: Vec<usize>,
    complete: bool,
}

impl Frame {
    pub(in crate::tools::exec_command) fn bind(&self, end: &Self) -> Option<Self> {
        (self.complete && end.complete && !self.current.is_empty() && self.epoch == end.epoch)
            .then(|| self.clone())
    }

    pub(in crate::tools::exec_command) fn status(&self, previous: &Self) -> &'static str {
        if !self.complete {
            "unavailable"
        } else if self.epoch != previous.epoch {
            "expired"
        } else {
            "same_snapshot"
        }
    }
}

#[derive(Clone, Copy, Serialize)]
struct Version {
    id: usize,
    epoch: u64,
    observed_after: Option<u64>,
    replaces: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    entries: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    compared_to: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    baseline_command: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    delta: Option<Delta>,
}

impl Version {
    fn loss(&self) -> bool {
        self.delta.is_some_and(|d| d.removed > 0 || d.changed > 0)
    }
}

#[derive(Default)]
pub(super) struct History {
    versions: Vec<Version>,
    active: BTreeSet<usize>,
    seen: Option<BTreeSet<usize>>,
    incomplete: bool,
    epoch: u64,
    observer: Option<u64>,
    // Only admitted bytes. No additional filesystem access, no data copied
    // to run settings. At most four 256 KiB maps, owned by the private journal.
    recent: VecDeque<Baseline>,
    scan_start: usize,
    reported: Option<Frame>,
}

// A same-path proposal that removed or changed entries must not silently
// redefine the comparison population for the next revision.
struct Baseline {
    latest: usize,
    reference: usize,
    data: population::Snapshot,
}

impl History {
    pub(super) fn frame(&self) -> Frame {
        Frame {
            epoch: self.epoch,
            current: self.active.iter().copied().collect(),
            complete: !self.incomplete,
        }
    }

    pub(super) fn summary(&self) -> Value {
        json!({"snapshot":self.frame(),"versions":self.versions})
    }

    pub(super) fn begin_scan(&mut self, command_id: Option<u64>) {
        self.scan_start = self.versions.len();
        self.observer = command_id;
        self.seen = Some(BTreeSet::new());
    }

    pub(super) fn end_scan(&mut self, incomplete: bool) {
        self.observer = None;
        let seen = self.seen.take().unwrap_or_default();
        if incomplete {
            self.invalidate();
        } else {
            if self.incomplete || seen != self.active {
                self.epoch += 1;
            }
            self.incomplete = false;
            self.active = seen;
        }
    }

    pub(super) fn invalidate(&mut self) {
        if !self.incomplete {
            self.incomplete = true;
            self.epoch += 1;
        }
    }

    pub(super) fn touch(&mut self, id: usize) {
        if self.active.insert(id) {
            self.epoch += 1;
        }
        if let Some(seen) = &mut self.seen {
            seen.insert(id);
        }
    }

    pub(super) fn admit(&mut self, id: usize, previous: Option<usize>, data: &[u8]) {
        if let Some(old) = previous {
            self.active.remove(&old);
            if let Some(seen) = &mut self.seen {
                seen.remove(&old);
            }
        }
        self.touch(id);
        let snapshot = population::Snapshot::read(data);
        let entries = snapshot.as_ref().map(population::Snapshot::len);
        // A failed parse is a gap, not authority to discard the last map.
        let comparison = if let Some(data) = snapshot {
            self.compare(id, previous, data)
        } else {
            if let Some(old) = self
                .recent
                .iter_mut()
                .find(|old| Some(old.latest) == previous)
            {
                old.latest = id;
            }
            None
        };
        self.versions.push(Version {
            id,
            epoch: self.epoch,
            observed_after: self.observer,
            replaces: previous,
            entries,
            compared_to: comparison.map(|(id, _)| id),
            baseline_command: comparison
                .map(|(id, _)| id)
                .or(previous)
                .and_then(|prior| self.versions.get(prior - 1))
                .and_then(|v| v.observed_after),
            delta: comparison.map(|(_, d)| d),
        });
    }

    fn compare(
        &mut self,
        id: usize,
        previous: Option<usize>,
        data: population::Snapshot,
    ) -> Option<(usize, Delta)> {
        let mut baseline = Baseline {
            latest: id,
            reference: id,
            data,
        };
        let result = if let Some(prior) = previous {
            let comparison = self
                .recent
                .iter()
                .position(|item| item.latest == prior)
                .and_then(|pos| self.recent.remove(pos));
            comparison.and_then(|mut old| {
                let delta = old.data.compare(&baseline.data)?;
                let reference = old.reference;
                if delta.removed != 0 || delta.changed != 0 {
                    old.latest = id;
                    baseline = old;
                }
                Some((reference, delta))
            })
        } else {
            // Cross-path similarity is only a warning. Do not bind the files
            // together or order two outputs first observed in the same scan.
            self.recent.iter().rev().find_map(|old| {
                if old.reference > self.scan_start {
                    return None;
                }
                let delta = old.data.compare(&baseline.data)?;
                (delta.retained >= 2 && delta.removed > 0 && delta.changed == 0 && delta.added == 0)
                    .then_some((old.reference, delta))
            })
        };
        if self.recent.len() == RECENT_MAPS {
            self.recent.pop_front();
        }
        self.recent.push_back(baseline);
        result
    }

    // Advance only at a root receipt. Writes made through other host tools
    // and checkpoints from child commands must not consume this notification.
    pub(super) fn take_notice(&mut self) -> Option<Value> {
        let prior = self
            .reported
            .replace(self.frame())
            .unwrap_or_else(|| Frame {
                epoch: 0,
                current: Vec::new(),
                complete: true,
            });
        self.notice(prior)
    }

    fn notice(&self, prior: Frame) -> Option<Value> {
        if self.epoch == prior.epoch {
            return None;
        }
        let mut changes: Vec<_> = self
            .versions
            .iter()
            .filter(|v| v.epoch > prior.epoch)
            .collect();
        let loss = changes.iter().any(|v| v.loss());
        let replacement = changes.iter().any(|v| v.replaces.is_some());
        if !loss
            && !replacement
            && prior.current.iter().all(|i| self.active.contains(i))
            && !self.incomplete
        {
            return None;
        }
        changes.sort_by_key(|v| (!v.loss(), v.replaces.is_none()));
        let omitted = changes.len().saturating_sub(RECEIPT_CHANGES);
        changes.truncate(RECEIPT_CHANGES);
        let guidance = if loss {
            "Recorded keys disappeared or changed. Use baseline_command to locate the earlier observation. Compare on the same independent inputs. Different files may be unrelated. Preserve earlier behavior unless evidence justifies the change."
        } else if self.incomplete {
            "Output inventory incomplete. Earlier evidence cannot establish this revision."
        } else {
            "Outputs changed. Prior checks describe an older snapshot. Recheck the affected behavior against a fixed independent source before relying on it."
        };
        Some(
            json!({"snapshot":self.frame(), "changes":changes, "omitted":omitted, "guidance":guidance}),
        )
    }
}
