//! Frozen, model-declared JSON Pointer cases measured from candidate bytes.
//! A selector is data, never a path grant, command or reported observation.
use super::super::assumption::fields::Scalar as Expected;
use super::{
    consumer::valid_pointer,
    profile::{Profile, Scalar, POINTER_LIMIT},
    OutputRecovery,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, OnceLock, Weak},
};

type Cases = BTreeMap<String, Expected>;

fn parse(text: &str) -> Option<Cases> {
    // Validate the entire object before decoding into a map, including
    // duplicate escaped keys which a map alone would silently overwrite.
    if text.len() > 4096 || !Profile::can_materialize(text.as_bytes()) {
        return None;
    }
    let cases: Cases = serde_json::from_str(text).ok()?;
    if !(1..=u32::BITS as usize).contains(&cases.len())
        || cases
            .keys()
            .any(|p| p.len() > POINTER_LIMIT || !valid_pointer(p))
    {
        return None;
    }
    Some(cases)
}

fn scalar_matches(expected: &Expected, value: Option<Scalar<'_>>) -> Option<bool> {
    match (expected, value) {
        (Expected::Integer(n), Some(Scalar::Literal(raw))) => {
            raw.parse::<i64>().ok().map(|v| v == *n)
        }
        (Expected::Boolean(b), Some(Scalar::Literal(raw))) => {
            raw.parse::<bool>().ok().map(|v| v == *b)
        }
        _ => None,
    }
}

// A frozen selection is data only. Reapply successful cases to the next
// admitted bytes of this lineage without reopening a path or launching code.
// The behavior ledger admits at most 32 declarations of up to 32 fields.
#[derive(Default)]
pub(super) struct Watches(BTreeMap<usize, Cases>);

#[derive(Clone, Copy, Debug, serde::Serialize)]
pub(super) struct Recheck {
    pub(super) cases: usize,
    pub(super) matched: Option<usize>,
}

impl Recheck {
    pub(super) fn failed(self) -> bool {
        self.matched != Some(self.cases)
    }
}

impl Watches {
    pub(super) fn register(&mut self, selection: &Selection) -> Result<bool, &'static str> {
        let cases = self.0.entry(selection.lineage).or_default();
        if selection
            .cases
            .iter()
            .any(|(k, v)| cases.get(k).is_some_and(|old| old != v))
        {
            return Err("reference_changed");
        }
        for (key, value) in &selection.cases {
            cases.entry(key.clone()).or_insert(*value);
        }
        Ok(true)
    }

    pub(super) fn lineages(&self) -> impl Iterator<Item = usize> + '_ {
        self.0.keys().copied()
    }

    pub(super) fn measure(&self, lineage: usize, data: &[u8]) -> Option<Recheck> {
        let cases = self.0.get(&lineage)?;
        let mut found = 0;
        let mut matched = 0;
        let valid = Profile::visit_scalars(data, |pointer, value| {
            if let Some(expected) = cases.get(pointer) {
                if let Some(ok) = scalar_matches(expected, value) {
                    found += 1;
                    matched += usize::from(ok);
                }
            }
        });
        Some(Recheck {
            cases: cases.len(),
            matched: (valid.is_ok() && found == cases.len()).then_some(matched),
        })
    }
}

fn compare(cases: &Cases, data: &[u8]) -> Result<u32, &'static str> {
    // Keep one result bit per requested selector, not a second document.
    // The visitor validates even unselected subtrees before the mask is usable.
    let mut found = BTreeMap::new();
    Profile::visit_scalars(data, |pointer, value| {
        let Some((key, expected)) = cases.get_key_value(pointer) else {
            return;
        };
        let matches = scalar_matches(expected, value);
        found.insert(key, matches);
    })?;
    if found.len() != cases.len() {
        return Err("missing_scalar");
    }
    let mut mask = 0;
    for (i, matched) in found.into_values().enumerate() {
        if matched.ok_or("type_mismatch")? {
            mask |= 1u32 << i;
        }
    }
    Ok(mask)
}

pub(in crate::tools::exec_command) struct Selection {
    owner: Weak<OutputRecovery>,
    id: usize,
    lineage: usize,
    cases: Cases,
    measured: OnceLock<Result<u32, &'static str>>,
}

impl Selection {
    pub(in crate::tools::exec_command) fn prepare(
        owner: &Arc<OutputRecovery>,
        id: usize,
        text: &str,
    ) -> Option<Arc<Self>> {
        Self::from_cases(owner, id, parse(text)?)
    }

    // Only the selector comes from this declaration. The observed value
    // never becomes text in a second command or a generated report.
    pub(in crate::tools::exec_command) fn from_observation(
        owner: &Arc<OutputRecovery>,
        id: usize,
        pointer: &str,
        value: Expected,
    ) -> Option<Arc<Self>> {
        if pointer.is_empty() || pointer.len() > POINTER_LIMIT || !valid_pointer(pointer) {
            return None;
        }
        Self::from_cases(owner, id, BTreeMap::from([(pointer.to_owned(), value)]))
    }

    fn from_cases(owner: &Arc<OutputRecovery>, id: usize, cases: Cases) -> Option<Arc<Self>> {
        let lineage = owner
            .journal
            .try_lock()
            .ok()?
            .as_ref()?
            .history
            .current_lineage(id)?;
        Some(Arc::new(Self {
            owner: Arc::downgrade(owner),
            id,
            lineage,
            cases,
            measured: OnceLock::new(),
        }))
    }

    pub(in crate::tools::exec_command) fn protect(
        &self,
        frame: &super::Frame,
    ) -> Result<bool, &'static str> {
        let owner = self.owner.upgrade().ok_or("unstable_snapshot")?;
        let mut guard = owner.journal.try_lock().map_err(|_| "unstable_snapshot")?;
        let journal = guard.as_mut().ok_or("unstable_snapshot")?;
        if journal.history.current_lineage(self.id) != Some(self.lineage)
            || frame.bind(&journal.history.frame()).is_none()
        {
            return Err("unstable_snapshot");
        }
        // Do not freeze model expectations from an artifact already rejected
        // by its independent user check. The user condition stays unresolved.
        if frame
            .user_check
            .is_some_and(|c| c.candidate_id == self.id && c.matched != Some(c.cases))
        {
            return Ok(false);
        }
        journal.history.watches.register(self)
    }

    pub(super) fn belongs_to(&self, owner: &Arc<OutputRecovery>) -> bool {
        self.owner.ptr_eq(&Arc::downgrade(owner))
    }

    pub(super) fn measure(&self, id: usize, data: &[u8]) {
        if id == self.id {
            let _ = self.measured.get_or_init(|| compare(&self.cases, data));
        }
    }

    pub(in crate::tools::exec_command) fn result(&self) -> Result<u32, &'static str> {
        self.measured
            .get()
            .copied()
            .unwrap_or(Err("candidate_unavailable"))
    }

    pub(in crate::tools::exec_command) fn id(&self) -> usize {
        self.id
    }

    pub(in crate::tools::exec_command) fn len(&self) -> usize {
        self.cases.len()
    }

    pub(in crate::tools::exec_command) fn compatible(
        &self,
        other: &Self,
    ) -> Result<(), &'static str> {
        // A new version of the same output is comparable, a different
        // output with numerically identical answers is not.
        if self.lineage != other.lineage || !self.owner.ptr_eq(&other.owner) {
            Err("probe_changed")
        } else if !self.cases.keys().eq(other.cases.keys()) {
            Err("coverage_changed")
        } else if self.cases != other.cases {
            Err("reference_changed")
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selectors_are_not_evidence_and_aliases_cannot_overwrite_values() {
        let cases = parse(r#"{"/13":13,"/a~1b/~0/0":true}"#).unwrap();
        assert_eq!(compare(&cases, br#"{"13":13,"a/b":{"~":[true]}}"#), Ok(3));
        assert_eq!(compare(&cases, br#"{"13":14,"a/b":{"~":[true]}}"#), Ok(2));
        assert_eq!(compare(&cases, br#"{"13":13}"#), Err("missing_scalar"));
        assert_eq!(
            compare(&cases, br#"{"13":13,"a/b":{"~":[1]}}"#),
            Err("type_mismatch")
        );
        assert_eq!(
            compare(&cases, br#"{"13":true,"a/b":{"~":[true]}}"#),
            Err("type_mismatch")
        );
        assert_eq!(
            compare(&cases, br#"{"13":13.0,"a/b":{"~":[true]}}"#),
            Err("type_mismatch")
        );
        assert_eq!(
            compare(
                &cases,
                br#"{"13":13,"a/b":{"~":[true]},"other":{"x":13,"\u0078":1}}"#
            ),
            Err("duplicate_key")
        );
        for text in [
            r#"{}"#,
            r#"[]"#,
            r#"{"key":1}"#,
            r#"{"/~":1}"#,
            r#"{"/~x":1}"#,
            r#"{"/x":1,"/\u0078":2}"#,
            r#"{"/x":"true"}"#,
            r#"{"/x":false,"/y":1.0}"#,
            r#"{"/x":9223372036854775808}"#,
        ] {
            assert!(parse(text).is_none(), "{text}");
        }
    }

    #[test]
    fn large_document_without_materializing_subtrees_and_bounded_case_mask() {
        let mut expected = serde_json::Map::new();
        for i in 0..32 {
            expected.insert(format!("/rows/{i}"), serde_json::json!(i));
        }
        let text =
            |m: &serde_json::Map<String, serde_json::Value>| serde_json::to_string(m).unwrap();
        let cases = parse(&text(&expected)).unwrap();
        expected.insert("/rows/32".into(), serde_json::json!(32));
        assert!(parse(&text(&expected)).is_none());
        let rows = (0..32).collect::<Vec<_>>();
        let data = serde_json::to_vec(&serde_json::json!({"rows":rows,"unused":"n".repeat(80000)}))
            .unwrap();
        assert_eq!(compare(&cases, &data), Ok(u32::MAX));
        assert!(compare(&cases, &vec![b' '; super::super::FILE_LIMIT + 1]).is_err());
    }
}
