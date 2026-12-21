//! Adjacent comparisons describe which effects need a new check. They never
//! certify expected values, infer provenance, or authorize replay of commands.
use super::{population, premises, sequence, RECENT_MAPS};
use std::collections::{BTreeMap, HashMap, VecDeque};

#[cfg(test)]
#[path = "semantic_tests.rs"]
mod tests;

type Digest = [u8; 32];
type Map = HashMap<Digest, Digest>;

enum Summary {
    Map(Map),
    Sequence,
    Source(BTreeMap<premises::Kind, Digest>),
}

#[derive(Default)]
pub(super) struct Cache(VecDeque<(usize, Summary)>);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Change {
    KeyMigration,
    KeyLoss,
    ValueShift,
    SequenceLoss,
    SequenceOrder,
    SequenceRewrite,
    Shape,
    MapEdit,
    SequenceEdit,
    Transform(premises::Kind),
}

impl serde::Serialize for Change {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.kind())
    }
}

impl Change {
    pub(super) fn kind(self) -> &'static str {
        match self {
            Self::KeyMigration => "key_migration",
            Self::KeyLoss => "key_loss",
            Self::ValueShift => "value_shift",
            Self::SequenceLoss => "sequence_loss",
            Self::SequenceOrder => "sequence_order",
            Self::SequenceRewrite => "sequence_rewrite",
            Self::Shape => "shape",
            Self::MapEdit => "map_edit",
            Self::SequenceEdit => "sequence_edit",
            Self::Transform(premises::Kind::Offset) => "offset",
            Self::Transform(premises::Kind::Scale) => "scale",
            Self::Transform(premises::Kind::Boundary) => "boundary",
        }
    }

    // Small edits and lexical cues deserve a targeted check but cannot
    // independently justify a hard stop.
    pub(super) fn material(self) -> bool {
        !matches!(
            self,
            Self::Transform(_) | Self::MapEdit | Self::SequenceEdit
        )
    }

    pub(super) fn guidance(self) -> &'static str {
        match self {
            Self::KeyMigration => "Check key origin and units against independent IDs. Measure overlap and missing keys.",
            Self::KeyLoss => "Measure coverage against the original population. Check a removed key.",
            Self::ValueShift | Self::MapEdit => "Check affected keys, types and values against independent examples.",
            Self::SequenceOrder => "Check ordering and duplicate positions against an independent sequence.",
            Self::SequenceLoss => "Check omitted items and multiplicities against the original population.",
            Self::SequenceRewrite | Self::SequenceEdit => "Check changed items and neighbors against expected behavior.",
            Self::Shape => "Check the required collection type and run a representative consumer check.",
            Self::Transform(premises::Kind::Offset) => "Check the origin and sign using a known anchor and its neighbor.",
            Self::Transform(premises::Kind::Scale) => "Check units and direction at two independent nonzero inputs.",
            Self::Transform(premises::Kind::Boundary) => "Check both sides of the boundary and the exact endpoint.",
        }
    }
}

impl Cache {
    // Inputs are borrowed from existing admission work to avoid reparsing.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn admit(
        &mut self,
        id: usize,
        previous: Option<usize>,
        data: &[u8],
        snapshot: Option<&population::Snapshot>,
        items: Option<usize>,
        sequence: Option<&sequence::Delta>,
        premises: &[premises::Cue],
    ) -> Option<Change> {
        // Avoid comparing across an eviction, malformed revision, or a
        // different lineage. The sequence cache already enforces adjacency.
        let prior = previous
            .and_then(|p| self.0.iter().position(|(i, _)| *i == p))
            .and_then(|index| self.0.remove(index));
        let summary = if let Some(map) = snapshot {
            Summary::Map(map.fingerprints().collect())
        } else if items.is_some() {
            Summary::Sequence
        } else if premises::source_text(data).is_some() {
            Summary::Source(premises.iter().map(|c| (c.kind, c.signature)).collect())
        } else {
            return None;
        };
        let change = match (prior, &summary) {
            (_, Summary::Sequence) if sequence.is_some() => sequence_change(items?, sequence?),
            (Some((_, Summary::Map(old))), Summary::Map(new)) => map_change(&old, new),
            (Some((_, Summary::Sequence)), Summary::Map(_))
            | (Some((_, Summary::Map(_))), Summary::Sequence) => Some(Change::Shape),
            (Some((_, Summary::Source(old))), Summary::Source(new)) => {
                use premises::Kind::*;
                [Offset, Scale, Boundary]
                    .into_iter()
                    .find(|k| old.get(k) != new.get(k))
                    .map(Change::Transform)
            }
            _ => None,
        };
        if self.0.len() == RECENT_MAPS {
            self.0.pop_front();
        }
        self.0.push_back((id, summary));
        change
    }
}

// Prioritize losses over substitutions. Additions alone leave the earlier
// contents intact. A quarter lost or half replaced, over at least two
// entries, is a review threshold, never a correctness threshold.
fn map_change(old: &Map, new: &Map) -> Option<Change> {
    let mut removed = 0;
    let mut changed = 0;
    for (key, value) in old {
        match new.get(key) {
            None => removed += 1,
            Some(after) if after != value => changed += 1,
            _ => {}
        }
    }
    let added = new.len() - (old.len() - removed);
    if removed >= 2 && removed * 4 >= old.len() {
        if removed * 2 >= old.len() && added * 2 >= new.len() && added >= 2 {
            Some(Change::KeyMigration)
        } else {
            Some(Change::KeyLoss)
        }
    } else if changed >= 2 && changed * 2 >= old.len() {
        Some(Change::ValueShift)
    } else {
        (removed + changed > 0).then_some(Change::MapEdit)
    }
}

fn sequence_change(items: usize, delta: &sequence::Delta) -> Option<Change> {
    let (moved, changed, added) = delta.edits();
    let prior = items + delta.removed - added;
    if delta.removed >= 2 && delta.removed * 4 >= prior {
        Some(Change::SequenceLoss)
    } else if moved > 0 && moved * 4 >= prior {
        // One LCS move already suffices to reverse two entries.
        Some(Change::SequenceOrder)
    } else if changed >= 2 && changed * 2 >= prior {
        Some(Change::SequenceRewrite)
    } else {
        (delta.removed + moved + changed > 0).then_some(Change::SequenceEdit)
    }
}
