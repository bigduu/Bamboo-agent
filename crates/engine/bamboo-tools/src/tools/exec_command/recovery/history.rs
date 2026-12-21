//! A checkpoint epoch identifies the *observed set*, not a path, a task
//! score or an assertion that a particular command wrote every file in it.
//! Never pair a later observation with an earlier version by filename alone.
use super::acceptance::{Assessment, Plan, Verdict};
use super::population::{self, Delta};
use super::profile::{JsonStatus, Profile};
use super::{consumer, Gap};
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::{BTreeSet, VecDeque};

#[path = "blocks.rs"]
mod blocks;
#[path = "premises.rs"]
mod premises;
#[path = "semantic.rs"]
mod semantic;
use super::selection::{Recheck, Watches};
#[path = "sequence.rs"]
mod sequence;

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
    #[serde(skip_serializing_if = "Option::is_none")]
    incomplete_reason: Option<Gap>,
    // Same lock and checkpoint as the inventory. Never look up the target
    // again by name or carry a stale verdict into an incomplete snapshot.
    #[serde(skip)]
    pub(in crate::tools::exec_command) recheck_failed: usize,
    #[serde(skip)]
    pub(in crate::tools::exec_command) review_pending: usize,
    #[serde(skip)]
    pub(in crate::tools::exec_command) user_check: Option<UserCheck>,
}

#[derive(Clone, Copy, Debug)]
pub(in crate::tools::exec_command) struct UserCheck {
    pub(in crate::tools::exec_command) candidate_id: usize,
    pub(in crate::tools::exec_command) cases: usize,
    pub(in crate::tools::exec_command) matched: Option<usize>,
    pub(in crate::tools::exec_command) current: bool,
}

impl Frame {
    pub(in crate::tools::exec_command) fn complete(&self) -> bool {
        self.complete
    }

    pub(in crate::tools::exec_command) fn epoch(&self) -> u64 {
        self.epoch
    }

    pub(in crate::tools::exec_command) fn before_outputs(&self) -> bool {
        self.complete && self.epoch == 0 && self.current.is_empty()
    }

    pub(in crate::tools::exec_command) fn has_output(&self) -> bool {
        self.complete && !self.current.is_empty()
    }

    pub(in crate::tools::exec_command) fn bind(&self, end: &Self) -> Option<Self> {
        (self.has_output() && end.complete && self.epoch == end.epoch).then(|| self.clone())
    }

    pub(in crate::tools::exec_command) fn binding(
        current: Option<&Self>,
        previous: Option<&Self>,
    ) -> &'static str {
        match (current, previous) {
            (Some(now), Some(before)) => now.status(before),
            (None, Some(_)) => "unavailable",
            (_, None) => "unbound",
        }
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

#[derive(Serialize)]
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
    // Unlike the stable map baseline, sequence and blocks compare with replaces.
    #[serde(skip_serializing_if = "Option::is_none")]
    items: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sequence: Option<sequence::Delta>,
    #[serde(skip_serializing_if = "Option::is_none")]
    blocks: Option<blocks::Delta>,
    #[serde(skip_serializing_if = "Option::is_none")]
    matches_version: Option<usize>,
    // Small edits are already represented by delta or sequence. Keep the
    // detailed category for live guidance, without duplicating the receipt.
    #[serde(skip_serializing_if = "minor_or_absent")]
    change: Option<semantic::Change>,
    #[serde(skip_serializing_if = "Option::is_none")]
    material: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    recheck: Option<Recheck>,
    #[serde(skip)]
    pending: Option<semantic::Change>,
    #[serde(skip)]
    lineage: usize,
    #[serde(skip)]
    profile: Profile,
    #[serde(skip)]
    acceptance: Assessment,
    #[serde(skip)]
    premises: Vec<premises::Cue>,
    #[serde(skip)]
    consumer: Option<consumer::Report>,
    #[serde(skip)]
    consumer_skip: Option<&'static str>,
    #[serde(skip)]
    controls: Option<consumer::Controls>,
    #[serde(skip)]
    content: Option<blocks::Index>,
}

fn minor_or_absent(change: &Option<semantic::Change>) -> bool {
    matches!(
        change,
        None | Some(semantic::Change::MapEdit | semantic::Change::SequenceEdit)
    )
}

impl Version {
    fn project_change(&self, row: &mut Value, guide: bool) {
        if let Some(change) = self.pending.or(self.change) {
            row["change"] = json!(change.kind());
            if self.pending.is_some() {
                row["review_pending"] = json!(true);
            }
            if guide {
                row["verify"] = json!(change.guidance());
            }
        }
        if let Some(check) = self.recheck {
            row["recheck"] = json!(check);
            if guide && check.failed() {
                row["verify"] = json!("Previously matching fields changed or could not be measured. Resolve the mismatch against the original requirement before completion.");
            }
        }
    }

    fn json_expected(&self) -> bool {
        self.acceptance.plan == Plan::UniqueJson
    }

    fn loss(&self) -> bool {
        self.delta.as_ref().is_some_and(|d| d.removed != 0)
            || self.sequence.as_ref().is_some_and(|d| d.removed != 0)
            || self.blocks.as_ref().is_some_and(blocks::Delta::shrank)
    }

    fn changed_values(&self) -> bool {
        self.delta.as_ref().is_some_and(|d| d.changed != 0)
            || self.sequence.as_ref().is_some_and(|d| !d.unchanged())
    }

    // Only consecutive, same-path notices can be compacted. A gap in map
    // parsing or a return to earlier content starts a new comparison.
    fn repeats(&self, prior: &Self) -> bool {
        if prior.replaces.is_none()
            || prior.loss()
            || self.loss()
            || self.matches_version.is_some()
            || prior.matches_version.is_some()
        {
            return false;
        }
        // Identical counts can hide an edit to a different element or a
        // broken replacement. Only compact successive formatting changes.
        if self.items.is_some() || prior.items.is_some() {
            return self
                .sequence
                .as_ref()
                .is_some_and(sequence::Delta::unchanged)
                && prior
                    .sequence
                    .as_ref()
                    .is_some_and(sequence::Delta::unchanged);
        }
        match (&self.delta, &prior.delta) {
            (Some(a), Some(b)) => {
                a == b && a.added == 0 && (a.changed == 0 || self.compared_to == prior.compared_to)
            }
            (None, None) => {
                self.entries.is_none()
                    && prior.entries.is_none()
                    && match (&self.blocks, &prior.blocks) {
                        (None, None) => true,
                        (Some(a), Some(b)) => a.same_shape(b),
                        _ => false,
                    }
            }
            _ => false,
        }
    }
}

#[derive(Default)]
pub(super) struct History {
    versions: Vec<Version>,
    active: BTreeSet<usize>,
    seen: Option<BTreeSet<usize>>,
    gap: Option<Gap>,
    epoch: u64,
    observer: Option<u64>,
    // Only admitted bytes. No additional filesystem access, no data copied
    // to run settings. At most four maps, each subject to the journal file
    // limit and the separate entry and inline value limits.
    recent: VecDeque<Baseline>,
    sequences: sequence::Cache,
    semantic: semantic::Cache,
    pub(super) watches: Watches,
    scan_start: usize,
    reported: Option<Frame>,
    measured_through: usize,
    prompted: BTreeSet<premises::Kind>,
}

// A same-path proposal that removed or changed entries must not silently
// redefine the comparison population for the next revision.
struct Baseline {
    latest: usize,
    reference: usize,
    data: population::Snapshot,
}

// Keep the last completed observation available independently of the live
// journal. Only append redacted, immutable records, never file bytes, paths,
// private comparison state, or a claim about current workspace contents.
#[derive(Default)]
pub(super) struct Retained {
    epoch: u64,
    versions: Vec<Value>,
    measurements: Vec<Value>,
}

impl Retained {
    pub(super) fn update(&mut self, history: &History) {
        self.epoch = history.epoch;
        for version in &history.versions[self.versions.len()..] {
            self.versions.push(json!(version));
            self.measurements.push(history.measurement(version, false));
        }
    }

    pub(super) fn snapshot(&self) -> (Frame, Value) {
        let frame = Frame {
            epoch: self.epoch,
            current: Vec::new(),
            complete: false,
            incomplete_reason: Some(Gap::BusyOrInterrupted),
            user_check: None,
            recheck_failed: 0,
            review_pending: 0,
        };
        let summary = json!({"snapshot":frame, "versions":self.versions,
                             "host_measurements":self.measurements});
        (frame, summary)
    }
}

impl History {
    pub(super) fn frame(&self) -> Frame {
        Frame {
            epoch: self.epoch,
            current: self.active.iter().copied().collect(),
            complete: self.gap.is_none(),
            incomplete_reason: self.gap,
            // A removed target cannot silently drop its frozen selectors.
            recheck_failed: self
                .watches
                .lineages()
                .filter(|&lineage| {
                    self.gap.is_some()
                        || !self.active.iter().any(|&id| {
                            let v = &self.versions[id - 1];
                            v.lineage == lineage && !v.recheck.is_some_and(Recheck::failed)
                        })
                })
                .count(),
            review_pending: self
                .active
                .iter()
                .filter(|&&id| self.versions[id - 1].pending.is_some())
                .count(),
            user_check: self.versions.iter().rev().find_map(|v| {
                let (cases, matched) = v.consumer?.user_result()?;
                Some(UserCheck {
                    candidate_id: v.id,
                    cases,
                    matched,
                    current: self.active.contains(&v.id),
                })
            }),
        }
    }

    // Project a few active candidates straight from the same frame as the
    // evidence bindings. Never serialize the full version history for dispatch.
    pub(super) fn verification_view(&self) -> (Frame, Value) {
        let frame = self.frame();
        let mut view = json!({"complete":frame.complete,"epoch":frame.epoch});
        if !frame.complete {
            view["gap"] = json!(frame.incomplete_reason);
        } else if !frame.current.is_empty() {
            let mut active: Vec<_> = self
                .versions
                .iter()
                .rev()
                .filter(|v| self.active.contains(&v.id))
                .collect();
            active.sort_by_key(|v| {
                (
                    !v.recheck.is_some_and(Recheck::failed),
                    v.pending.is_none(),
                    v.premises.is_empty(),
                    v.acceptance.verdict == Verdict::Pass && !v.loss(),
                )
            });
            view["candidates"] = json!(active.len());
            view["current"] = Value::Array(
                active
                    .into_iter()
                    .take(3)
                    .map(|v| {
                        let mut row = json!({"candidate_id":v.id,"structure":v.acceptance});
                        v.project_change(&mut row, false);
                        if let Some(command) = v.observed_after {
                            row["observed_after"] = json!(command);
                        }
                        if !v.premises.is_empty() {
                            row["unverified"] = json!(v.premises);
                        }
                        if let Some(report) = v.consumer {
                            row["consumer"] = json!(report.verdict);
                        }
                        if v.loss() {
                            row["loss"] = json!(true);
                        }
                        row
                    })
                    .collect(),
            );
        }
        (frame, view)
    }

    pub(super) fn summary(&self) -> Value {
        let measurements: Vec<_> = self
            .versions
            .iter()
            .map(|v| self.measurement(v, self.gap.is_none()))
            .collect();
        json!({"snapshot":self.frame(),"versions":self.versions,"host_measurements":measurements})
    }

    pub(super) fn begin_scan(&mut self, command_id: Option<u64>) {
        self.scan_start = self.versions.len();
        self.observer = command_id;
        self.seen = Some(BTreeSet::new());
    }

    pub(super) fn end_scan(&mut self, gap: Option<Gap>) {
        self.observer = None;
        let seen = self.seen.take().unwrap_or_default();
        if let Some(reason) = gap {
            self.invalidate(reason);
        } else {
            if self.gap.is_some() || seen != self.active {
                self.epoch += 1;
            }
            self.gap = None;
            self.active = seen;
        }
    }

    pub(super) fn invalidate(&mut self, reason: Gap) {
        if self.gap.replace(reason).is_none() {
            self.epoch += 1;
        }
    }

    pub(super) fn current(&self, id: usize) -> bool {
        self.active.contains(&id)
    }

    pub(super) fn touch(&mut self, id: usize) {
        if self.active.insert(id) {
            self.epoch += 1;
        }
        if let Some(seen) = &mut self.seen {
            seen.insert(id);
        }
    }

    pub(super) fn current_lineage(&self, id: usize) -> Option<usize> {
        self.profile(id)?;
        Some(self.versions.get(id.checked_sub(1)?)?.lineage)
    }

    pub(super) fn profile(&self, id: usize) -> Option<Profile> {
        if self.gap.is_some() || !self.current(id) {
            return None;
        }
        Some(self.versions.get(id.checked_sub(1)?)?.profile)
    }

    // Keep structural verdicts separate from observed consumer results.
    fn measurement(&self, v: &Version, complete: bool) -> Value {
        let binding = if !complete {
            "unavailable"
        } else if self.current(v.id) {
            "current"
        } else {
            "expired"
        };
        let finding = if !v.profile.nonblank {
            "blank"
        } else if v.json_expected() && v.profile.json_problem() {
            "check_json"
        } else if v.json_expected() && v.profile.json != Some(JsonStatus::Valid) {
            "unverified_json"
        } else if v.json_expected() {
            "valid_json"
        } else {
            "nonblank"
        };
        let count_change = v.replaces.and_then(|id| {
            let prev = self.versions.get(id.checked_sub(1)?)?;
            Some(v.profile.json_items? as i64 - prev.profile.json_items? as i64)
        });
        // Keep historical observations for audit, but never present a retired
        // or incomplete version as accepted in the active inventory.
        let mut acceptance = json!(v.acceptance);
        acceptance["checkpoint"] = json!("exact_copy");
        acceptance["current_verdict"] =
            json!((binding == "current").then_some(v.acceptance.verdict));
        let mut result = json!({"candidate_id":v.id,"binding":binding,"finding":finding,"metrics":v.profile,
               "acceptance":acceptance,
               "observed_after":v.observed_after,"json_items_change":count_change});
        if !v.premises.is_empty() {
            // A lexical cue is never a verdict, including after an unrelated
            // successful forecast or a passing structural check.
            let status = if binding == "current" {
                "needs_verification"
            } else {
                binding
            };
            result["premises"] = Value::Array(
                v.premises
                    .iter()
                    .map(|cue| json!({"kind":cue.kind, "line":cue.line, "status":status}))
                    .collect(),
            );
        }
        if let Some(report) = v.consumer {
            result["consumer"] = json!(report);
            result["consumer"]["current_verdict"] =
                json!((binding == "current").then_some(report.verdict));
        } else if let Some(reason) = v.consumer_skip {
            result["consumer_skip"] = json!(reason);
        }
        result
    }

    pub(super) fn take_measurements(&mut self) -> Option<Value> {
        if self.gap.is_some() || self.measured_through == self.versions.len() {
            return None;
        }
        let start = std::mem::replace(&mut self.measured_through, self.versions.len());
        let mut fresh: Vec<_> = self.versions[start..]
            .iter()
            .filter(|v| self.current(v.id))
            .collect();
        if fresh.is_empty() {
            return None;
        }
        fresh.sort_by_key(|v| {
            (
                !v.recheck.is_some_and(Recheck::failed),
                v.pending.is_none(),
                match v.consumer.map(|c| c.verdict) {
                    Some("fail") => 0,
                    Some("inconclusive") => 1,
                    _ => 2,
                },
                match v.acceptance.verdict {
                    Verdict::Fail => 0,
                    Verdict::Inconclusive => 1,
                    Verdict::Pass => 2,
                },
                v.premises.is_empty(),
                std::cmp::Reverse(v.id),
            )
        });
        let mut advise = false;
        let facts: Vec<_> = fresh
            .iter()
            .take(RECEIPT_CHANGES)
            // Keep numeric answers out of the prompt. Malformed JSON
            // deserves attention even before a check has been requested.
            .map(|v| {
                let mut hint = json!({"candidate_id":v.id, "acceptance":v.acceptance});
                v.project_change(&mut hint, true);
                if !v.premises.is_empty() {
                    hint["premises"] = json!(v.premises);
                    for cue in &v.premises {
                        advise |= self.prompted.insert(cue.kind);
                    }
                }
                if let Some(report) = v.consumer {
                    hint["consumer"] = json!(report.prompt());
                }
                if v.json_expected() && v.profile.json_problem() {
                    hint["warning"] = json!("check_json");
                }
                hint
            })
            .collect();
        let mut packet = json!({"epoch":self.epoch,"candidates":facts,"omitted":fresh.len()-facts.len(),
            "scope":"Structure and sampled fields cannot certify other behavior. Recheck material changes against the request. Examples alone do not define a rule."});
        if advise {
            packet["premise_guidance"] = json!(premises::GUIDANCE);
        }
        Some(packet)
    }

    #[cfg(test)]
    pub(super) fn admit(&mut self, id: usize, previous: Option<usize>, data: &[u8]) {
        self.admit_profile(id, previous, data, Plan::Nonblank);
    }

    #[cfg(test)]
    pub(super) fn admit_profile(
        &mut self,
        id: usize,
        previous: Option<usize>,
        data: &[u8],
        plan: Plan,
    ) {
        self.admit_checked(id, previous, data, plan, None);
    }

    pub(super) fn admit_checked(
        &mut self,
        id: usize,
        previous: Option<usize>,
        data: &[u8],
        plan: Plan,
        examples: Option<&super::reference::Reference>,
    ) {
        if let Some(old) = previous {
            self.active.remove(&old);
            if let Some(seen) = &mut self.seen {
                seen.remove(&old);
            }
        }
        self.touch(id);
        let (profile, acceptance) = plan.execute(data);
        let snapshot = population::Snapshot::read(data);
        let entries = snapshot.as_ref().map(population::Snapshot::len);
        let (items, sequence) = self.sequences.admit(id, previous, data);
        let premises =
            if plan == Plan::Nonblank && profile.lines.is_some() && profile.json.is_none() {
                premises::discover(data)
            } else {
                Vec::new()
            };
        let change = self.semantic.admit(
            id,
            previous,
            data,
            snapshot.as_ref(),
            items,
            sequence.as_ref(),
            &premises,
        );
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

        let content = blocks::Index::read(data);
        let prior = previous.and_then(|p| self.versions.get(p - 1));
        let (consumer, controls, consumer_skip) = match examples {
            Some(reference) => (reference.check(plan, data), None, None),
            None => consumer::evaluate(
                plan,
                None,
                prior.and_then(|v| Some((v.id, v.controls.as_ref()?))),
                data,
            ),
        };
        let lineage = prior.map_or(id, |v| v.lineage);
        let recheck = self.watches.measure(lineage, data);
        // Re-evaluate each new version. A formatting edit or an unrelated
        // write is not evidence about the change that required review.
        let pending = if consumer.is_some_and(|c| c.verifies_document()) {
            None
        } else {
            change
                .filter(|c| c.material())
                .or_else(|| prior.and_then(|v| v.pending))
        };
        // Reappearance never revives a binding. Even a byte-identical
        // restoration gets its own ID, checkpoint epoch and evidence.
        let matches_version = self
            .versions
            .iter()
            .rev()
            .find(|v| v.lineage == lineage && content.is_some() && v.content == content)
            .map(|v| v.id);
        let compared_to = comparison.as_ref().map(|(id, _)| *id);
        self.versions.push(Version {
            id,
            epoch: self.epoch,
            observed_after: self.observer,
            replaces: previous,
            entries,
            items,
            sequence,
            compared_to,
            baseline_command: compared_to
                .or(previous)
                .and_then(|prior| self.versions.get(prior - 1))
                .and_then(|v| v.observed_after),
            delta: comparison.map(|(_, d)| d),
            blocks: prior.and_then(|v| v.content.as_ref()?.compare(content.as_ref()?)),
            matches_version,
            lineage,
            profile,
            acceptance,
            premises,
            change,
            material: change.filter(|c| c.material()).map(|_| true),
            recheck,
            pending,
            consumer,
            consumer_skip,
            controls,
            content,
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
                incomplete_reason: None,
                user_check: None,
                recheck_failed: 0,
                review_pending: 0,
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
        // A path can disappear during an otherwise routine replacement.
        // Check surviving lineages, not IDs, which change on every rewrite.
        let missing = self.gap.is_none()
            && prior.current.iter().any(|id| {
                let lineage = self.versions[*id - 1].lineage;
                !self
                    .active
                    .iter()
                    .any(|i| self.versions[*i - 1].lineage == lineage)
            });
        let fresh = changes.iter().any(|v| {
            v.replaces.is_some_and(|id| {
                !prior.current.contains(&id) || !v.repeats(&self.versions[id - 1])
            })
        });
        if self.gap.is_none() && !loss && !missing && !fresh {
            return None;
        }
        let restored = changes.iter().any(|v| v.matches_version.is_some());
        let changed = changes.iter().any(|v| v.changed_values());
        changes.sort_by_key(|v| {
            (
                !v.loss(),
                v.matches_version.is_none(),
                !v.changed_values(),
                v.replaces.is_none(),
            )
        });
        let omitted = changes.len().saturating_sub(RECEIPT_CHANGES);
        changes.truncate(RECEIPT_CHANGES);
        let guidance = if self.gap.is_some() {
            "Incomplete inventory. Check for losses before relying on this revision."
        } else if missing {
            "A previous output disappeared. Verify the remaining delivery."
        } else if loss {
            "Missing keys, fewer items or substantial shrinkage. Compare on fixed independent inputs. Different files may be unrelated."
        } else if restored {
            "Earlier content reappeared. Previous checks remain expired."
        } else if changes
            .iter()
            .any(|v| v.sequence.as_ref().is_some_and(|d| !d.unchanged()))
        {
            "List items or order changed. Check behavior on the same independent inputs."
        } else if changed {
            "Values changed. Check against the same independent source."
        } else {
            "Outputs changed. Recheck affected behavior."
        };
        Some(
            json!({"snapshot":self.frame(), "changes":changes, "omitted":omitted, "guidance":guidance}),
        )
    }
}
