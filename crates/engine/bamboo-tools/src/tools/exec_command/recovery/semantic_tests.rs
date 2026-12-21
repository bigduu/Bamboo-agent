use super::*;

#[derive(Default)]
struct Compare {
    semantic: Cache,
    sequences: sequence::Cache,
}

impl Compare {
    fn next(&mut self, id: usize, previous: Option<usize>, text: &str) -> Option<Change> {
        let bytes = text.as_bytes();
        let snapshot = population::Snapshot::read(bytes);
        let (items, delta) = self.sequences.admit(id, previous, bytes);
        self.semantic.admit(
            id,
            previous,
            bytes,
            snapshot.as_ref(),
            items,
            delta.as_ref(),
            &premises::discover(bytes),
        )
    }
}

fn transition(before: &str, after: &str) -> Option<Change> {
    let mut c = Compare::default();
    assert_eq!(c.next(1, None, before), None);
    c.next(2, Some(1), after)
}

#[test]
fn compares_decoded_keys_and_types_without_publishing_them() {
    let base = r#"{"a":1,"b":true,"private":"secret","d":null}"#;
    let reorder = r#"{"private":"s\u0065cret","d":null,"\u0062":true,"a":1}"#;
    let replaced = r#"{"k":1,"l":true,"m":"secret","n":null}"#;
    assert_eq!(transition(base, reorder), None);
    assert_eq!(transition("{}", base), None);
    let change = transition(base, replaced).unwrap();
    assert_eq!(change, Change::KeyMigration);
    assert!(change.material());
    assert_eq!(
        serde_json::to_string(&change).unwrap(),
        r#""key_migration""#
    );
    assert!(!change.guidance().contains("private"));
    assert_eq!(transition(base, "{}"), Some(Change::KeyLoss));
    assert_eq!(
        transition(base, r#"{"a":"1","b":1,"private":"secret","d":null}"#),
        Some(Change::ValueShift)
    );
    let minor = transition(base, r#"{"a":1,"b":false,"private":"secret","d":null}"#).unwrap();
    assert_eq!(minor, Change::MapEdit);
    assert!(!minor.material());
}

#[test]
fn compares_only_adjacent_observed_revisions_on_one_lineage() {
    let mut c = Compare::default();
    let a = r#"{"a":1,"b":2}"#;
    let b = r#"{"c":1,"d":2}"#;
    assert_eq!(c.next(1, None, a), None);
    assert_eq!(c.next(2, None, b), None);
    assert_eq!(c.next(3, Some(1), b), Some(Change::KeyMigration));
    assert_eq!(c.next(4, Some(3), b), None);
    assert_eq!(c.next(5, Some(2), "{"), None);
    assert_eq!(c.next(6, Some(5), a), None);
    for id in 7..20 {
        assert_eq!(c.next(id, None, b), None);
        assert!(c.semantic.0.len() <= RECENT_MAPS);
    }
    assert_eq!(c.next(20, Some(6), b), None);
    assert_eq!(transition(a, r#"{"r":1,"r":2}"#), None);
    assert_eq!(transition("[]", a), Some(Change::Shape));
    assert_eq!(transition(a, "[]"), Some(Change::Shape));
}

#[test]
fn reuses_duplicate_sensitive_ordering_and_excludes_pure_growth() {
    assert_eq!(
        transition(r#"[{"a":true,"b":2},0]"#, r#"[ { "b":2, "a":true }, 0 ]"#),
        None
    );
    assert_eq!(transition("[1,2]", "[1,3,2]"), None);
    assert_eq!(
        transition("[1,2,1]", "[1,1,2]"),
        Some(Change::SequenceOrder)
    );
    assert_eq!(
        transition("[1,2,3]", "[4,5,3]"),
        Some(Change::SequenceRewrite)
    );
    assert_eq!(transition("[1,2,3]", "[1]"), Some(Change::SequenceLoss));
    assert_eq!(transition("[1,2,3]", "[1,2]"), Some(Change::SequenceEdit));
}

#[test]
fn transforms_track_changed_literals_even_after_an_earlier_cue() {
    use premises::Kind::*;
    let base = "const step = -12; return units * step";
    assert_eq!(
        transition(base, " // note\n const step=-12; return units*step;"),
        None
    );
    assert_eq!(
        transition(base, "const step = 12; return units * step"),
        Some(Change::Transform(Scale))
    );
    assert_eq!(
        transition(base, "return units"),
        Some(Change::Transform(Scale))
    );
    assert_eq!(
        transition("if x < 4", "if x <= 4"),
        Some(Change::Transform(Boundary))
    );
    let prefix = "a=x*2; if (x < 100) return x+1; ";
    let change = transition(
        &format!("{prefix}return x"),
        &format!("{prefix}return x + 11"),
    )
    .unwrap();
    assert_eq!(change, Change::Transform(Offset));
    assert!(!change.material());
    assert_eq!(transition("return value", "return value // x+1"), None);
    assert_eq!(
        serde_json::to_value(premises::discover(base.as_bytes())).unwrap(),
        serde_json::json!([{"kind":"scale","line":1}])
    );
}
