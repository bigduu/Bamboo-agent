//! A corrected forecast can settle a contradicted contrast only on the
//! observed candidate set. It does not certify provenance or task success.
use super::{Check, Frame, Ledger, Prediction};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

#[derive(Default)]
pub(super) struct Counterevidence {
    items: Vec<Gap>,
    overflow: usize,
    batch: u64,
    advisory: Option<u64>,
}

struct Gap {
    command_id: u64,
    batch: u64,
    key: [u8; 32],
    reversed: bool,
    recheck: Option<Recheck>,
    was_open: bool,
}

struct Recheck {
    command_id: u64,
    batch: u64,
    reversed: bool,
    conflict: bool,
}

// Keep the exact declared source, claim and unordered prediction pair.
// A safer command can replace an earlier probe. Never store the free text
// or expose a reusable digest in settings.
fn contrast(p: &Prediction) -> Option<([u8; 32], bool)> {
    if p.candidate_id.is_some() || !p.has_independent_claim() {
        return None;
    }
    let mut pair = [p.expected.as_str(), p.alternative.as_str()];
    let reversed = pair[0] > pair[1];
    if reversed {
        pair.swap(0, 1);
    }
    let mut hash = Sha256::new();
    hash.update([p.source? as u8]);
    for part in [p.claim.as_deref()?, pair[0], pair[1]] {
        hash.update((part.len() as u64).to_le_bytes());
        hash.update(part.as_bytes());
    }
    Some((hash.finalize().into(), reversed))
}

impl Gap {
    fn status(&self, bindings: &[(u64, Option<Frame>)], current: Option<&Frame>) -> &'static str {
        let Some(r) = &self.recheck else {
            return "open";
        };
        if r.conflict {
            return "conflict";
        }
        let previous = bindings
            .iter()
            .find(|(id, _)| *id == r.command_id)
            .and_then(|(_, frame)| frame.as_ref());
        match (previous, current) {
            (None, _) => "unbound",
            (Some(_), None) => "unavailable",
            (Some(before), Some(now)) => match now.status(before) {
                "same_snapshot" => "revalidated",
                status => status,
            },
        }
    }
}

impl Ledger {
    pub(in crate::tools::exec_command) fn record_contrast(
        &mut self,
        id: u64,
        p: &Prediction,
        check: Check,
    ) {
        let Some((key, reversed)) = contrast(p) else {
            return;
        };
        let log = &mut self.counterevidence;
        // Never claim resolution without a retained, auditable receipt.
        if !self
            .checks
            .last()
            .is_some_and(|probe| probe.plan.command_id == id)
        {
            if check == Check::Alternative {
                log.overflow = log.overflow.saturating_add(1);
            }
            return;
        }
        if check == Check::Alternative {
            log.items.push(Gap {
                command_id: id,
                batch: log.batch,
                key,
                reversed,
                recheck: None,
                was_open: false,
            });
        } else if check == Check::Expected {
            for gap in &mut log.items {
                // Siblings cannot have taken this contradiction into account.
                if gap.batch >= log.batch || gap.command_id >= id || gap.key != key {
                    continue;
                }
                let correction = reversed != gap.reversed;
                if let Some(previous) = &mut gap.recheck {
                    if previous.batch == log.batch {
                        previous.conflict |= previous.reversed != correction;
                        if previous.command_id > id {
                            continue;
                        }
                        previous.command_id = id;
                        continue;
                    }
                }
                gap.recheck = Some(Recheck {
                    command_id: id,
                    batch: log.batch,
                    reversed: correction,
                    conflict: false,
                });
            }
        }
    }

    pub(in crate::tools::exec_command) fn finish_contrast_batch(
        &mut self,
        current: Option<&Frame>,
    ) {
        let log = &mut self.counterevidence;
        log.batch = log.batch.saturating_add(1);
        log.advisory = None;
        for gap in &mut log.items {
            let open = gap.status(&self.bindings, current) != "revalidated";
            if open && !gap.was_open {
                log.advisory = Some(gap.command_id);
            }
            gap.was_open = open;
        }
    }

    pub(in crate::tools::exec_command) fn contrast_guidance(&self) -> Option<String> {
        let id = self.counterevidence.advisory?;
        Some(format!("Host counterevidence\nCommand {id} left a contradicted premise unresolved or its recheck expired. Revisit dependent work. If safe, check the stable output using the same claim, source and prediction pair. Swap expected and alternative if corrected. Never replay side effects. Otherwise disclose the gap and preserve useful results."))
    }

    pub(super) fn contrasts(&self, current: Option<&Frame>) -> Value {
        let log = &self.counterevidence;
        let mut unresolved = log.overflow;
        let items: Vec<_> = log.items.iter().map(|gap| {
            let status = gap.status(&self.bindings, current);
            if status != "revalidated" {
                unresolved = unresolved.saturating_add(1);
            }
            let recheck = gap.recheck.as_ref();
            json!({"command_id":gap.command_id,"status":status,
                "recheck_command_id":recheck.map(|r|r.command_id),
                "correction":recheck.filter(|r|!r.conflict).map(|r|if r.reversed {"reversed"} else {"repeated"})})
        }).collect();
        let assessment = if unresolved > 0 {
            "needs_verification"
        } else if items.is_empty() {
            "none"
        } else {
            "revalidated"
        };
        json!({"items":items,"overflow":log.overflow,"unresolved":unresolved,"assessment":assessment})
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Probe, Source, LIMIT};
    use super::*;
    use crate::tools::exec_command::recovery::sample_frame;

    fn forecast() -> Prediction {
        serde_json::from_value(json!({"source":"independent_control","claim":"sensitive","expected":"x=913","alternative":"x=916"})).unwrap()
    }

    fn record(log: &mut Ledger, id: u64, prediction: &Prediction, check: Check) {
        log.register(&Probe::new(id, "observe", Some(prediction)).unwrap());
        log.bind(id, Some(sample_frame()));
        log.record_contrast(id, prediction, check);
    }

    #[test]
    fn counterevidence_also_tracks_declared_exact_lines() {
        let mut log = Ledger::default();
        let p = Prediction {
            expected: "minutes".into(),
            alternative: "seconds".into(),
            ..forecast()
        };
        record(&mut log, 1, &p, Check::Alternative);
        log.finish_contrast_batch(None);
        assert_eq!(log.contrasts(None)["assessment"], "needs_verification");
        record(&mut log, 2, &p, Check::Expected);
        assert_eq!(
            log.contrasts(Some(&sample_frame()))["assessment"],
            "revalidated"
        );
    }

    #[test]
    fn counterevidence_rejects_siblings_unrelated_receipts_and_conflicting_rechecks() {
        let mut log = Ledger::default();
        let frame = sample_frame();
        let original = forecast();
        record(&mut log, 1, &original, Check::Alternative);
        record(&mut log, 2, &original, Check::Expected);
        log.finish_contrast_batch(Some(&frame));
        record(
            &mut log,
            3,
            &Prediction {
                source: Some(Source::Specification),
                ..forecast()
            },
            Check::Expected,
        );
        record(
            &mut log,
            4,
            &Prediction {
                claim: Some("other".into()),
                ..forecast()
            },
            Check::Expected,
        );
        record(
            &mut log,
            5,
            &Prediction {
                alternative: "x=917".into(),
                ..forecast()
            },
            Check::Expected,
        );
        record(&mut log, 6, &original, Check::Neither);
        record(&mut log, 7, &original, Check::SharedLiteral);
        log.finish_contrast_batch(Some(&frame));
        assert_eq!(log.contrasts(Some(&frame))["items"][0]["status"], "open");
        let mut swapped = forecast();
        std::mem::swap(&mut swapped.expected, &mut swapped.alternative);
        record(&mut log, 9, &swapped, Check::Expected);
        record(&mut log, 8, &original, Check::Expected);
        log.finish_contrast_batch(Some(&frame));
        let report = log.contrasts(Some(&frame));
        assert_eq!(report["items"][0]["status"], "conflict");
        assert!(report["items"][0]["correction"].is_null());
        assert_eq!(report["unresolved"], 1);
        record(&mut log, 10, &original, Check::Expected);
        assert_eq!(log.contrasts(Some(&frame))["assessment"], "revalidated");
    }

    #[test]
    fn counterevidence_is_bounded_without_optimistically_dropping_refutations() {
        let mut log = Ledger::default();
        let p = forecast();
        record(
            &mut log,
            1,
            &Prediction {
                claim: None,
                ..forecast()
            },
            Check::Alternative,
        );
        record(
            &mut log,
            2,
            &Prediction {
                candidate_id: Some(1),
                ..forecast()
            },
            Check::Alternative,
        );
        assert_eq!(log.contrasts(None)["assessment"], "none");
        for id in 3..=LIMIT as u64 + 1 {
            record(&mut log, id, &p, Check::Alternative);
        }
        log.finish_contrast_batch(None);
        record(&mut log, LIMIT as u64 + 2, &p, Check::Expected);
        let gaps = log.contrasts(Some(&sample_frame()));
        assert_eq!(gaps["items"].as_array().unwrap().len(), LIMIT - 2);
        assert_eq!(gaps["overflow"], 1);
        assert_eq!(gaps["unresolved"], LIMIT - 1);
        assert!(!gaps.to_string().contains("sensitive"));
    }
}
