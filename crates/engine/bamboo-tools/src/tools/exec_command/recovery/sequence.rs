//! Compare ordered JSON items only between adjacent versions of a single
//! output. The cache keeps decoded-item fingerprints, never the items.
use serde::de::{self, DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, VecDeque},
    fmt,
};

#[cfg(test)]
#[path = "sequence_tests.rs"]
mod tests;

const MAX_ITEMS: usize = 16 * 1024;
const MAX_VALUES: usize = 64 * 1024;
const MAX_DEPTH: usize = 24;
const RECENT: usize = 4;
type Item = [u8; 32];

#[derive(Default)]
pub(super) struct Cache(VecDeque<(usize, Box<[Item]>)>);

impl Cache {
    pub(super) fn admit(
        &mut self,
        id: usize,
        previous: Option<usize>,
        data: &[u8],
    ) -> (Option<usize>, Option<Delta>) {
        // An eviction, malformed document or type change breaks the chain.
        let prior = previous
            .and_then(|p| self.0.iter().position(|(i, _)| *i == p))
            .and_then(|index| self.0.remove(index));
        let Some(items) = read(data) else {
            return (None, None);
        };
        let delta = prior.map(|(_, before)| compare(&before, &items));
        let count = items.len();
        if self.0.len() == RECENT {
            self.0.pop_front();
        }
        self.0.push_back((id, items));
        (Some(count), delta)
    }
}

#[derive(serde::Serialize, Debug, PartialEq, Eq)]
pub(super) struct Delta {
    retained: usize,
    moved: usize,
    changed: usize,
    pub(super) removed: usize,
    added: usize,
    prefix: usize,
    suffix: usize,
}

impl Delta {
    pub(super) fn edits(&self) -> (usize, usize, usize) {
        (self.moved, self.changed, self.added)
    }

    pub(super) fn unchanged(&self) -> bool {
        self.moved == 0 && self.changed == 0 && self.removed == 0 && self.added == 0
    }
}

fn compare(before: &[Item], after: &[Item]) -> Delta {
    // Trim equal ends first. A small edit in a large sequence only needs
    // alignment in the remaining span, including when byte offsets shifted.
    let prefix = before.iter().zip(after).take_while(|(a, b)| a == b).count();
    let suffix = before[prefix..]
        .iter()
        .rev()
        .zip(after[prefix..].iter().rev())
        .take_while(|(a, b)| a == b)
        .count();
    let a = &before[prefix..before.len() - suffix];
    let b = &after[prefix..after.len() - suffix];
    let (common, ordered) = matches(a, b);
    // No stable IDs: pair any remaining unmatched slots as substitutions.
    // Counts describe the two sequences, not the writer's edit operations.
    let paired = a.len().min(b.len());
    Delta {
        retained: prefix + ordered + suffix,
        moved: common - ordered,
        changed: paired - common,
        removed: a.len() - paired,
        added: b.len() - paired,
        prefix,
        suffix,
    }
}

#[derive(Default)]
struct Positions {
    remaining: usize,
    // Sparse equality masks. At most one pair per input position in total.
    words: Vec<(usize, u64)>,
}

/// Multiset intersection and longest common subsequence. Matching, for
/// example, the first occurrence of each value greedily overcounts moves
/// when a duplicate is inserted. Use the bit-parallel LCS recurrence with
/// one row of 256 words at most, even when every item has the same value.
fn matches(before: &[Item], after: &[Item]) -> (usize, usize) {
    if before.is_empty() || after.is_empty() {
        return (0, 0);
    }
    let mut positions = BTreeMap::<_, Positions>::new();
    for (i, item) in before.iter().enumerate() {
        let entry = positions.entry(item).or_default();
        entry.remaining += 1;
        let bit = 1u64 << (i % 64);
        match entry.words.last_mut() {
            Some((word, mask)) if *word == i / 64 => *mask |= bit,
            _ => entry.words.push((i / 64, bit)),
        }
    }
    let mut common = 0;
    let mut row = vec![0u64; before.len().div_ceil(64)];
    for item in after {
        let Some(entry) = positions.get_mut(item) else {
            continue;
        };
        if entry.remaining > 0 {
            entry.remaining -= 1;
            common += 1;
        }
        // Each set bit marks a column where LCS length increases. Update
        // row = x & !(x - ((row << 1) | 1)), x = row | equal_columns.
        let mut words = entry.words.as_slice();
        let (mut carry, mut borrow) = (1, false);
        for (i, word) in row.iter_mut().enumerate() {
            let mut x = *word;
            if let Some(&(index, mask)) = words.first() {
                if i == index {
                    x |= mask;
                    words = &words[1..];
                }
            }
            let shifted = (*word << 1) | carry;
            carry = *word >> 63;
            let (difference, underflow) = x.borrowing_sub(shifted, borrow);
            borrow = underflow;
            *word = x & !difference;
        }
    }
    (common, row.iter().map(|w| w.count_ones() as usize).sum())
}

fn read(data: &[u8]) -> Option<Box<[Item]>> {
    if data.len() > super::super::FILE_LIMIT {
        return None;
    }
    let mut json = serde_json::Deserializer::from_slice(data);
    let items = json.deserialize_seq(Document).ok()?;
    json.end().ok()?;
    Some(items)
}

struct Document;

impl<'de> Visitor<'de> for Document {
    type Value = Box<[Item]>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a bounded JSON array")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut items = Vec::new();
        let mut remaining = MAX_VALUES;
        while let Some(item) = seq.next_element_seed(Element {
            depth: 1,
            remaining: &mut remaining,
        })? {
            if items.len() == MAX_ITEMS {
                return Err(de::Error::custom("too many items"));
            }
            items.push(item);
        }
        Ok(items.into_boxed_slice())
    }
}

// Consume one nested value at a time. Distinct type tags, fixed-width child
// digests and length-prefixed object keys keep boundaries unambiguous. Reject
// floats (including integer overflow) instead of comparing rounded numbers.
struct Element<'a> {
    depth: usize,
    remaining: &'a mut usize,
}

impl<'de> DeserializeSeed<'de> for Element<'_> {
    type Value = Item;

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Item, D::Error> {
        if self.depth > MAX_DEPTH || *self.remaining == 0 {
            return Err(de::Error::custom("item comparison limit"));
        }
        *self.remaining -= 1;
        d.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Element<'_> {
    type Value = Item;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a JSON value with exact integers")
    }

    fn visit_unit<E>(self) -> Result<Item, E> {
        Ok(Sha256::digest(b"n").into())
    }

    fn visit_bool<E>(self, value: bool) -> Result<Item, E> {
        Ok(Sha256::digest([b'b', value.into()]).into())
    }

    fn visit_i64<E>(self, value: i64) -> Result<Item, E> {
        Ok(integer(value.into()))
    }

    fn visit_u64<E>(self, value: u64) -> Result<Item, E> {
        Ok(integer(value.into()))
    }

    fn visit_str<E>(self, value: &str) -> Result<Item, E> {
        Ok(Sha256::new()
            .chain_update(b"s")
            .chain_update(value.as_bytes())
            .finalize()
            .into())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Item, A::Error> {
        let mut hash = Sha256::new().chain_update(b"[");
        while let Some(item) = seq.next_element_seed(Element {
            depth: self.depth + 1,
            remaining: self.remaining,
        })? {
            hash.update(item);
        }
        Ok(hash.finalize().into())
    }

    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Item, M::Error> {
        let mut members = BTreeMap::new();
        while let Some(key) = map.next_key::<String>()? {
            let value = map.next_value_seed(Element {
                depth: self.depth + 1,
                remaining: self.remaining,
            })?;
            if members.insert(key, value).is_some() {
                return Err(de::Error::custom("duplicate key"));
            }
        }
        let mut hash = Sha256::new().chain_update(b"{");
        for (key, value) in members {
            hash.update((key.len() as u64).to_be_bytes());
            hash.update(key.as_bytes());
            hash.update(value);
        }
        Ok(hash.finalize().into())
    }
}

fn integer(n: i128) -> Item {
    Sha256::new()
        .chain_update(b"i")
        .chain_update(n.to_be_bytes())
        .finalize()
        .into()
}
