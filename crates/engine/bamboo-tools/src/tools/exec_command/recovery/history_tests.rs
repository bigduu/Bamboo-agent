use super::*;

fn scan(
    h: &mut History,
    command: u64,
    new: &[(Option<usize>, &[u8])],
    unchanged: &[usize],
) -> Option<Value> {
    let before = h.frame();
    h.begin_scan(Some(command));
    for (previous, data) in new {
        h.admit(h.versions.len() + 1, *previous, data);
    }
    for id in unchanged {
        h.touch(*id);
    }
    h.end_scan(false);
    h.notice(before)
}

#[test]
fn only_an_unchanged_complete_set_can_carry_evidence() {
    let mut h = History::default();
    let empty = h.frame();
    assert!(empty.bind(&empty).is_none());
    assert!(scan(&mut h, 1, &[(None, b"alpha")], &[]).is_none());
    let before = h.frame();
    assert!(scan(&mut h, 2, &[], &[1]).is_none());
    let binding = before.bind(&h.frame()).unwrap();
    assert_eq!(h.frame().status(&binding), "same_snapshot");
    assert!(h.take_notice().is_none());
    h.begin_scan(Some(3));
    h.end_scan(true);
    assert!(h.take_notice().is_some());
    h.begin_scan(Some(3));
    h.end_scan(true);
    assert!(h.take_notice().is_none());
    assert_eq!(h.frame().status(&binding), "unavailable");
    assert!(before.bind(&h.frame()).is_none());
    scan(&mut h, 4, &[], &[1]);
    assert_eq!(h.frame().status(&binding), "expired");
    let again = h.frame();
    assert!(scan(&mut h, 5, &[], &[]).is_some());
    assert_eq!(h.frame().current.len(), 0);
    scan(&mut h, 6, &[(Some(1), b"beta")], &[]);
    scan(&mut h, 7, &[(Some(2), b"alpha")], &[]);
    assert_eq!(h.frame().status(&again), "expired");
    assert_eq!(h.frame().current, vec![3]);
    assert!(again.bind(&h.frame()).is_none());
}

#[test]
fn repeated_losses_do_not_shrink_the_reference_and_a_restoration_is_a_new_version() {
    let mut h = History::default();
    let initial = br#"{"apple":9,"pear":4,"plum":3}"#;
    scan(&mut h, 7, &[(None, initial)], &[]);
    let binding = h.frame();
    for n in 1..=6 {
        let data = format!(r#"{{"apple":9,"pear":{}}}"#, n + 10);
        let update = scan(&mut h, 7 + n as u64, &[(Some(n), data.as_bytes())], &[]).unwrap();
        let rev = &update["changes"][0];
        assert_eq!(rev["compared_to"], 1);
        assert_eq!(rev["baseline_command"], 7);
        assert_eq!(rev["replaces"], n);
        assert_eq!(
            rev["delta"],
            json!({"added":0,"removed":1,"retained":1,"changed":1})
        );
    }
    let restored = scan(&mut h, 14, &[(Some(7), initial)], &[]).unwrap();
    assert_eq!(restored["changes"][0]["delta"]["retained"], 3);
    assert_eq!(h.frame().status(&binding), "expired");
    assert!(!h.summary().to_string().contains("apple"));
}

#[test]
fn different_paths_only_signal_strict_subsets_from_earlier_scans() {
    let mut h = History::default();
    let initial = br#"{"a":1,"b":2,"c":3}"#;
    let subset = br#"{"a":1,"c":3}"#;
    assert!(scan(&mut h, 2, &[(None, initial), (None, subset)], &[]).is_none());
    let update = scan(&mut h, 3, &[(None, subset)], &[1, 2]).unwrap();
    let v = &update["changes"][0];
    assert_eq!(v["delta"]["removed"], 1);
    assert!(v["replaces"].is_null());
    assert_eq!(v["compared_to"], 1);
    assert!(scan(&mut h, 4, &[(None, br#"{"a":1,"c":4}"#)], &[1, 2, 3]).is_none());
    assert!(scan(&mut h, 5, &[(None, br#"{"a":1}"#)], &[1, 2, 3, 4]).is_none());
    assert!(h.recent.len() <= RECENT_MAPS);
}

#[test]
fn changes_are_bounded_and_incomplete_sweeps_disable_evidence() {
    let mut h = History::default();
    let n = RECEIPT_CHANGES + 2;
    scan(&mut h, 1, &vec![(None, &b"seed"[..]); n], &[]);
    let prior = h.frame();
    h.begin_scan(Some(2));
    for id in 1..=n {
        h.admit(n + id, Some(id), b"new");
    }
    h.end_scan(true);
    let receipt = h.notice(prior.clone()).unwrap();
    assert_eq!(receipt["omitted"], 2);
    assert_eq!(
        receipt["changes"].as_array().unwrap().len(),
        RECEIPT_CHANGES
    );
    assert_eq!(receipt["snapshot"]["complete"], false);
    assert_eq!(h.frame().status(&prior), "unavailable");
}

#[test]
fn intermediate_non_maps_and_other_writers_cannot_consume_the_baseline() {
    let mut h = History::default();
    scan(&mut h, 11, &[(None, br#"{"x":1,"y":2}"#)], &[]);
    assert!(h.take_notice().is_none());
    h.admit(2, Some(1), b"broken");
    h.admit(3, Some(2), br#"{"x":1}"#);
    scan(&mut h, 12, &[], &[3]);
    let notice = h.take_notice().unwrap();
    let loss = &notice["changes"][0];
    assert_eq!(loss["compared_to"], 1);
    assert_eq!(loss["baseline_command"], 11);
    assert_eq!(loss["replaces"], 2);
    assert_eq!(loss["delta"]["removed"], 1);
    assert!(h.take_notice().is_none());
}
