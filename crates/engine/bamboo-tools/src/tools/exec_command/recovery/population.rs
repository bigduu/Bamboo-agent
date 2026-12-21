//! Compare complete, bounded ID-to-value snapshots. Counts describe a change,
//! not which snapshot is correct. Raw keys and values never enter a receipt.
use super::FILE_LIMIT;
use serde::de::{self, Deserialize, Deserializer, MapAccess, Visitor};
use sha2::{Digest, Sha256};
use std::{
    collections::{btree_map::Entry, BTreeMap},
    fmt,
};

const MAX_ITEMS: usize = 16 * 1024;
const MAX_KEY_BYTES: usize = 256;
const INLINE_TEXT: usize = 4096;

// A count alone would mute changes to different keys. Positions refer to
// the *same sorted baseline* and take at most MAX_ITEMS / 8 bytes per delta.
#[derive(Default, Debug, PartialEq, Eq)]
struct ChangedKeys(Box<[u64]>);

impl ChangedKeys {
    fn mark(&mut self, index: usize, count: usize) {
        if self.0.is_empty() {
            self.0 = vec![0; count.div_ceil(64)].into_boxed_slice();
        }
        self.0[index / 64] |= 1 << (index % 64);
    }
}

#[derive(Default, Debug, PartialEq, Eq, serde::Serialize)]
pub(super) struct Delta {
    pub(super) retained: usize,
    pub(super) removed: usize,
    pub(super) added: usize,
    pub(super) changed: usize,
    #[serde(skip)]
    touched: ChangedKeys,
}

#[cfg(test)]
fn compare(before: &[u8], after: &[u8]) -> Option<Delta> {
    Snapshot::read(before)?.compare(&Snapshot::read(after)?)
}

pub(super) struct Snapshot(BTreeMap<String, Scalar>);

impl Snapshot {
    pub(super) fn read(bytes: &[u8]) -> Option<Self> {
        parse(bytes).map(Self)
    }

    pub(super) fn len(&self) -> usize {
        self.0.len()
    }

    // Keep the long-lived baseline independent of the adjacent revision.
    // An adjacent comparison needs identity and typed equality only.
    pub(super) fn fingerprints(&self) -> impl Iterator<Item = ([u8; 32], [u8; 32])> + '_ {
        self.0.iter().map(|(key, value)| {
            let digest = match value {
                Scalar::Null => Sha256::digest(b"n"),
                Scalar::Bool(b) => Sha256::digest([b'b', u8::from(*b)]),
                Scalar::Integer(i) => Sha256::new()
                    .chain_update(b"i")
                    .chain_update(i.to_be_bytes())
                    .finalize(),
                Scalar::Text(s) => Sha256::new()
                    .chain_update(b"s")
                    .chain_update(s.as_bytes())
                    .finalize(),
                Scalar::LongText(_, hash) => Sha256::new()
                    .chain_update(b"l")
                    .chain_update(hash)
                    .finalize(),
            };
            (Sha256::digest(key.as_bytes()).into(), digest.into())
        })
    }

    pub(super) fn compare(&self, after: &Self) -> Option<Delta> {
        if self.0.is_empty() {
            return None;
        }
        let mut delta = Delta {
            added: after.len(),
            ..Default::default()
        };
        for (position, (key, value)) in self.0.iter().enumerate() {
            match after.0.get(key) {
                Some(next) if value == next => delta.retained += 1,
                Some(_) => {
                    delta.touched.mark(position, self.len());
                    delta.changed += 1;
                }
                None => delta.removed += 1,
            }
        }
        delta.added -= delta.retained + delta.changed;
        Some(delta)
    }
}

fn parse(bytes: &[u8]) -> Option<BTreeMap<String, Scalar>> {
    if bytes.len() > FILE_LIMIT {
        return None;
    }
    let mut parser = serde_json::Deserializer::from_slice(bytes);
    let values = parser.deserialize_map(Population).ok()?;
    parser.end().ok()?;
    Some(values)
}

struct Population;

impl<'de> Visitor<'de> for Population {
    type Value = BTreeMap<String, Scalar>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a flat object with unique keys")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut values = BTreeMap::new();
        while let Some(key) = map.next_key::<String>()? {
            if values.len() >= MAX_ITEMS || key.len() > MAX_KEY_BYTES {
                return Err(de::Error::custom("snapshot exceeds comparison limits"));
            }
            // Check decoded keys before insertion, including escaped aliases.
            let Entry::Vacant(slot) = values.entry(key) else {
                return Err(de::Error::custom("duplicate key"));
            };
            slot.insert(map.next_value()?);
        }
        Ok(values)
    }
}

#[derive(PartialEq, Eq)]
enum Scalar {
    Null,
    Bool(bool),
    Integer(i128),
    Text(String),
    // Fingerprint the decoded bytes, so escaping and member order don't
    // induce changes. This is private comparison state, never a receipt.
    LongText(usize, [u8; 32]),
}

impl<'de> Deserialize<'de> for Scalar {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // Reject containers before descending into them. No floating point
        // fallback for integer overflow, decimals, or exponential notation.
        struct Exact;
        impl Visitor<'_> for Exact {
            type Value = Scalar;

            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("null, a boolean, an integer or a string")
            }

            fn visit_unit<E>(self) -> Result<Scalar, E> {
                Ok(Scalar::Null)
            }

            fn visit_bool<E>(self, value: bool) -> Result<Scalar, E> {
                Ok(Scalar::Bool(value))
            }

            fn visit_u64<E>(self, value: u64) -> Result<Scalar, E> {
                Ok(Scalar::Integer(value.into()))
            }

            fn visit_i64<E>(self, value: i64) -> Result<Scalar, E> {
                Ok(Scalar::Integer(value.into()))
            }

            fn visit_str<E>(self, value: &str) -> Result<Scalar, E> {
                if value.len() > INLINE_TEXT {
                    return Ok(Scalar::LongText(
                        value.len(),
                        Sha256::digest(value.as_bytes()).into(),
                    ));
                }
                Ok(Scalar::Text(value.to_owned()))
            }
        }
        deserializer.deserialize_any(Exact)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compares_by_decoded_id_without_type_coercion_or_value_disclosure() {
        let before = br#"{"private":"never-copy","a":null,"b":true,"c":-9223372036854775808,"d":18446744073709551615,"e":1}"#;
        let after = br#"{"d":18446744073709551614,"c":-9223372036854775808,"b":1,"e":"1","f":null,"\u0061":null}"#;
        let delta = compare(before, after).unwrap();
        assert_eq!(
            serde_json::to_value(delta).unwrap(),
            serde_json::json!({"retained":2,"changed":3,"removed":1,"added":1})
        );
    }

    #[test]
    fn compares_removal_of_all_entries_but_requires_a_baseline() {
        let old = br#"{"x":"v","y":false}"#;
        assert_eq!(compare(old, b" {} \n").unwrap().removed, 2);
        assert_eq!(compare(b"{}", old), None);
        assert_eq!(
            compare(old, br#"{"y":false,"x":"\u0076"}"#)
                .unwrap()
                .retained,
            2
        );
    }

    #[test]
    fn declines_ambiguous_partial_or_unsupported_data_on_either_side() {
        let valid = br#"{"x":1}"#;
        for bad in [
            br#"{"x":0,"x":1}"#.as_slice(),
            br#"{"x":1,"\u0078":1}"#,
            br#"{"x":1.0}"#,
            br#"{"x":1e1}"#,
            br#"{"x":18446744073709551616}"#,
            br#"{"x":-9223372036854775809}"#,
            br#"{"x":[]}"#,
            br#"{"x":{"n":1}}"#,
            br#"[{"x":1}]"#,
            br#"{"x":1"#,
            br#"{"x":1} {}"#,
            b"{\"x\":\"\xff\"}",
        ] {
            assert_eq!(compare(valid, bad), None);
            assert_eq!(compare(bad, valid), None);
        }
    }

    #[test]
    fn long_values_use_decoded_content_and_reject_late_invalid_fields() {
        let text = "q".repeat(300 * 1024);
        let old = format!(r#"{{"id":"{text}x","ready":true}}"#);
        let escaped = format!(r#"{{"ready":true,"id":"{text}\u0078"}}"#);
        let changed = format!(r#"{{"id":"{text}y"}}"#);
        let duplicate = format!(r#"{{"id":"{text}x","i\u0064":false}}"#);
        let old = old.as_bytes();
        assert_eq!(compare(old, escaped.as_bytes()).unwrap().retained, 2);
        let delta = compare(old, changed.as_bytes()).unwrap();
        assert_eq!((delta.changed, delta.removed), (1, 1));
        assert_eq!(compare(old, duplicate.as_bytes()), None);
        assert_eq!(compare(old, &old[..old.len() - 1]), None);
    }

    #[test]
    fn bounds_whole_documents_and_rejects_partial_comparisons() {
        let valid = br#"{"x":1}"#;
        let rows = (0..MAX_ITEMS)
            .map(|i| format!(r#""{i}":0"#))
            .collect::<Vec<_>>()
            .join(",");
        let full = format!("{{{rows}}}");
        assert_eq!(compare(full.as_bytes(), valid).unwrap().removed, MAX_ITEMS);
        for oversized in [
            format!(r#"{{{rows},"extra":1}}"#),
            format!(r#"{{"{}":1}}"#, "k".repeat(MAX_KEY_BYTES + 1)),
            format!(r#"{{"x":"{}"}}"#, "v".repeat(FILE_LIMIT)),
        ] {
            assert_eq!(compare(valid, oversized.as_bytes()), None);
            assert_eq!(compare(oversized.as_bytes(), valid), None);
        }
    }
}
