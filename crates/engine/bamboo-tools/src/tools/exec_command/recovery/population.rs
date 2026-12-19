//! Compare complete, bounded ID-to-value snapshots. Counts describe a change,
//! not which snapshot is correct. Raw keys and values never enter a receipt.
use serde::de::{self, Deserialize, Deserializer, MapAccess, Visitor};
use std::{
    collections::{btree_map::Entry, BTreeMap},
    fmt,
};

const MAX_BYTES: usize = 256 * 1024;
const MAX_ITEMS: usize = 4096;
const MAX_KEY_BYTES: usize = 256;
const MAX_TEXT_BYTES: usize = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub(super) struct Delta {
    pub(super) retained: usize,
    pub(super) removed: usize,
    pub(super) added: usize,
    pub(super) changed: usize,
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

    pub(super) fn compare(&self, after: &Self) -> Option<Delta> {
        if self.0.is_empty() {
            return None;
        }
        let mut delta = Delta {
            retained: 0,
            removed: 0,
            added: after.len(),
            changed: 0,
        };
        for (key, value) in &self.0 {
            match after.0.get(key) {
                Some(next) if value == next => delta.retained += 1,
                Some(_) => delta.changed += 1,
                None => delta.removed += 1,
            }
        }
        delta.added -= delta.retained + delta.changed;
        Some(delta)
    }
}

fn parse(bytes: &[u8]) -> Option<BTreeMap<String, Scalar>> {
    if bytes.len() > MAX_BYTES {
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
}

impl<'de> Deserialize<'de> for Scalar {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // Reject containers before descending into them. No floating point
        // fallback for integer overflow, decimals, or exponential notation.
        struct Exact;
        impl Visitor<'_> for Exact {
            type Value = Scalar;

            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("null, a boolean, an integer or a short string")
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

            fn visit_str<E: de::Error>(self, value: &str) -> Result<Scalar, E> {
                if value.len() > MAX_TEXT_BYTES {
                    return Err(E::custom("text exceeds comparison limit"));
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
            format!(r#"{{"x":"{}"}}"#, "v".repeat(MAX_TEXT_BYTES + 1)),
            format!(r#"{{"x":1}}{}"#, " ".repeat(MAX_BYTES)),
        ] {
            assert_eq!(compare(valid, oversized.as_bytes()), None);
            assert_eq!(compare(oversized.as_bytes(), valid), None);
        }
    }
}
