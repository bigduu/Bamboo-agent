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
    h.end_scan(None);
    h.notice(before)
}

#[test]
fn only_an_unchanged_complete_set_can_carry_evidence() {
    let mut h = History::default();
    let empty = h.frame();
    assert!(empty.before_outputs());
    assert!(empty.bind(&empty).is_none());
    assert!(scan(&mut h, 1, &[(None, b"alpha")], &[]).is_none());
    let before = h.frame();
    assert!(scan(&mut h, 2, &[], &[1]).is_none());
    let binding = before.bind(&h.frame()).unwrap();
    assert_eq!(h.frame().status(&binding), "same_snapshot");
    assert!(h.take_notice().is_none());
    h.begin_scan(Some(3));
    h.end_scan(Some(Gap::Scan));
    assert!(h.take_notice().is_some());
    h.begin_scan(Some(3));
    h.end_scan(Some(Gap::Scan));
    assert!(h.take_notice().is_none());
    assert_eq!(h.frame().status(&binding), "unavailable");
    assert!(before.bind(&h.frame()).is_none());
    scan(&mut h, 4, &[], &[1]);
    assert_eq!(h.frame().status(&binding), "expired");
    let again = h.frame();
    assert!(scan(&mut h, 5, &[], &[]).is_some());
    assert_eq!(h.frame().current.len(), 0);
    assert!(!h.frame().before_outputs());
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
    h.end_scan(Some(Gap::Scan));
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

#[test]
fn large_decoded_values_keep_a_stable_reference_and_mute_repeat_edits() {
    let mut h = History::default();
    let body = "private".repeat(64 * 1024);
    let version = |suffix: &str| format!(r#"{{"payload":"{body}{suffix}","other":10}}"#);
    let original = version("a");
    scan(&mut h, 1, &[(None, original.as_bytes())], &[]);
    assert!(h.take_notice().is_none());
    let bound = h.frame();
    for (id, suffix) in [(1, "b"), (2, "c")] {
        scan(
            &mut h,
            id as u64 + 1,
            &[(Some(id), version(suffix).as_bytes())],
            &[],
        );
        let notice = h.take_notice();
        assert_eq!(notice.is_some(), id == 1);
        let summary = h.summary();
        let item = &summary["versions"][id];
        assert_eq!(item["compared_to"], 1);
        assert_eq!(item["delta"]["changed"], 1);
        assert_eq!(item["delta"]["retained"], 1);
        assert_eq!(item["blocks"]["changed"], 1);
        if let Some(notice) = notice {
            assert_eq!(&notice["changes"][0], item);
        }
        assert_eq!(h.frame().status(&bound), "expired");
    }
    let restored = scan(&mut h, 4, &[(Some(3), original.as_bytes())], &[]).unwrap();
    assert_eq!(restored["changes"][0]["matches_version"], 1);
    assert_eq!(restored["changes"][0]["delta"]["retained"], 2);
    assert_eq!(h.frame().status(&bound), "expired");
    let summary = h.summary().to_string();
    for private in ["payload", "private", "content", "lineage", "sha256"] {
        assert!(!summary.contains(private));
    }
}

#[test]
fn opaque_files_use_aligned_blocks_and_warn_again_on_shrink_or_restoration() {
    let mut h = History::default();
    let width = blocks::BLOCK_BYTES;
    let original = vec![0xff; 3 * width + 1];
    let mut edited = original.clone();
    scan(&mut h, 1, &[(None, &original)], &[]);
    let bound = h.frame();
    edited[width] = 0;
    let update = scan(&mut h, 2, &[(Some(1), &edited)], &[]).unwrap();
    assert_eq!(
        update["changes"][0]["blocks"],
        json!({
            "before_bytes": original.len(), "after_bytes": edited.len(),
            "retained": 3, "changed": 1, "added": 0, "removed": 0
        })
    );
    assert!(update["changes"][0].get("delta").is_none());
    edited[width] = 1;
    assert!(scan(&mut h, 3, &[(Some(2), &edited)], &[]).is_none());
    assert_eq!(h.summary()["versions"][2]["blocks"]["changed"], 1);
    let shrink = scan(&mut h, 4, &[(Some(3), &edited[..width])], &[]).unwrap();
    assert_eq!(shrink["changes"][0]["blocks"]["removed"], 3);
    assert!(shrink["guidance"].as_str().unwrap().contains("shrink"));
    let restored = scan(&mut h, 5, &[(Some(4), &original)], &[]).unwrap();
    assert_eq!(restored["changes"][0]["blocks"]["added"], 3);
    assert_eq!(restored["changes"][0]["matches_version"], 1);
    assert_eq!(h.frame().status(&bound), "expired");
}

#[test]
fn first_loss_and_disappearance_override_muted_rewrites() {
    let mut h = History::default();
    scan(
        &mut h,
        1,
        &[(None, b"one"), (None, br#"{"x":1,"y":2}"#)],
        &[],
    );
    assert!(scan(&mut h, 2, &[(Some(1), b"two")], &[2]).is_some());
    assert!(scan(&mut h, 3, &[(Some(3), b"three")], &[2]).is_none());
    let gone = scan(&mut h, 4, &[(Some(4), b"four")], &[]).unwrap();
    assert!(gone["guidance"].as_str().unwrap().contains("disappeared"));
    scan(&mut h, 5, &[(Some(2), b"not a map")], &[5]);
    scan(&mut h, 6, &[(Some(6), b"still not a map")], &[5]);
    let loss = scan(&mut h, 7, &[(Some(7), br#"{"x":1}"#)], &[5]).unwrap();
    assert_eq!(loss["changes"][0]["compared_to"], 2);
    assert_eq!(loss["changes"][0]["delta"]["removed"], 1);
    assert_eq!(loss["changes"][0]["replaces"], 7);
}

#[test]
fn matching_bytes_on_different_paths_do_not_create_a_rollback() {
    let mut h = History::default();
    scan(&mut h, 1, &[(None, b"one"), (None, b"two")], &[]);
    let update = scan(&mut h, 2, &[(Some(1), b"two")], &[2]).unwrap();
    assert!(update["changes"][0].get("matches_version").is_none());
}

#[test]
fn successive_edits_of_different_fields_are_not_merged_by_cardinality() {
    let mut h = History::default();
    let base = br#"{"a":0,"b":0}"#;
    scan(&mut h, 1, &[(None, base)], &[]);
    for (prior, data, notify) in [
        (1, br#"{"a":1,"b":0}"#, true),
        (2, br#"{"a":0,"b":1}"#, true),
        (3, br#"{"a":0,"b":2}"#, false),
    ] {
        assert_eq!(
            scan(&mut h, prior as u64 + 1, &[(Some(prior), data)], &[]).is_some(),
            notify
        );
    }
    assert_eq!(
        h.summary()["versions"][3]["delta"],
        json!({
            "changed":1, "retained":1, "removed":0, "added":0
        })
    );
}

#[test]
fn a_wider_rewrite_of_opaque_content_rearms_the_notice() {
    let mut h = History::default();
    let mut text = vec![b'a'; 4 * blocks::BLOCK_BYTES];
    scan(&mut h, 1, &[(None, &text)], &[]);
    text[0] = b'z';
    assert!(scan(&mut h, 2, &[(Some(1), &text)], &[]).is_some());
    text.fill(b'b');
    let changed = scan(&mut h, 3, &[(Some(2), &text)], &[]).unwrap();
    assert_eq!(changed["changes"][0]["blocks"]["changed"], 4);
    assert!(blocks::Index::read(&vec![0; super::super::FILE_LIMIT + 1]).is_none());
}

#[test]
fn a_large_list_uses_item_boundaries_after_variable_length_edits() {
    let mut h = History::default();
    let body = "private-item".repeat(48 * 1024);
    let tail = format!(r#"{{"private-key":"{body}"}}"#);
    let version = |item: &str| format!(r#"[[true,7],"{item}",{tail},null]"#);
    scan(&mut h, 11, &[(None, version("short").as_bytes())], &[]);
    assert!(h.take_notice().is_none());
    let bound = h.frame();
    for (id, item) in [(1, "longer"), (2, "different")] {
        scan(
            &mut h,
            11 + id as u64,
            &[(Some(id), version(item).as_bytes())],
            &[],
        );
        let update = h.take_notice().unwrap();
        let change = &update["changes"][0];
        assert_eq!(change["items"], 4);
        assert_eq!(change["replaces"], id);
        assert_eq!(change["baseline_command"], 10 + id);
        assert!(change["blocks"]["before_bytes"].as_u64().unwrap() > 512 * 1024);
        assert_eq!(
            change["sequence"],
            json!({"prefix":1,"suffix":2,"retained":3,"moved":0,"changed":1,"added":0,"removed":0})
        );
        assert_eq!(change, &h.summary()["versions"][id]);
        assert!(change.get("delta").is_none());
        assert!(h.take_notice().is_none());
        assert_eq!(h.frame().status(&bound), "expired");
    }
    let summary = h.summary().to_string();
    assert!(summary.len() < 2048);
    assert!(!summary.contains("private"));
    assert!(!summary.contains("different"));
}

#[test]
fn only_repeated_formatting_can_compact_ordered_item_notifications() {
    let mut h = History::default();
    let initial = b"[0,1,2]";
    scan(&mut h, 1, &[(None, initial)], &[]);
    let binding = h.frame();
    let formatted = scan(&mut h, 2, &[(Some(1), b"[0, 1,2]")], &[]).unwrap();
    assert_eq!(formatted["changes"][0]["sequence"]["retained"], 3);
    assert_eq!(h.frame().status(&binding), "expired");
    assert!(scan(&mut h, 3, &[(Some(2), b"[0, 1, 2]")], &[]).is_none());
    for (i, data) in [(3, b"[1,0,2]"), (4, b"[1,2,0]")] {
        let moved = scan(&mut h, i as u64 + 1, &[(Some(i), data)], &[]).unwrap();
        assert_eq!(moved["changes"][0]["sequence"]["moved"], 1);
        assert_eq!(moved["changes"][0]["sequence"]["changed"], 0);
    }
    let fewer = scan(&mut h, 6, &[(Some(5), b"[1,2]")], &[]).unwrap();
    assert_eq!(fewer["changes"][0]["sequence"]["removed"], 1);
    let restored = scan(&mut h, 7, &[(Some(6), initial)], &[]).unwrap();
    assert_eq!(restored["changes"][0]["matches_version"], 1);
    assert_eq!(restored["changes"][0]["sequence"]["added"], 1);
    assert_eq!(h.frame().status(&binding), "expired");
}

#[test]
fn a_list_parse_gap_does_not_carry_or_invent_an_alignment() {
    let mut h = History::default();
    let old = b"[1,2]";
    scan(&mut h, 1, &[(None, old)], &[]);
    let gap = scan(&mut h, 2, &[(Some(1), b"[1,")], &[]).unwrap();
    assert!(gap["changes"][0].get("items").is_none());
    let back = scan(&mut h, 3, &[(Some(2), b"[1]")], &[]).unwrap();
    assert_eq!(back["changes"][0]["items"], 1);
    assert!(back["changes"][0].get("sequence").is_none());
    let next = scan(&mut h, 4, &[(Some(3), b"[]")], &[]).unwrap();
    assert_eq!(next["changes"][0]["sequence"]["removed"], 1);
    assert!(scan(&mut h, 5, &[(None, old)], &[4]).is_none());
    assert!(h.summary()["versions"][4].get("sequence").is_none());
}

#[test]
fn host_measurements_require_complete_frames_and_do_not_reuse_retired_ids() {
    let mut h = History::default();
    h.begin_scan(Some(1));
    h.admit_profile(1, None, br#"{"x":1,"x":2}"#, Plan::UniqueJson);
    h.end_scan(Some(Gap::Scan));
    assert!(h.profile(1).is_none());
    assert!(h.take_measurements().is_none());
    scan(&mut h, 2, &[], &[1]);
    let facts = h.take_measurements().unwrap();
    assert_eq!(facts["candidates"][0]["warning"], "check_json");
    assert!(h.take_measurements().is_none());
    scan(&mut h, 3, &[], &[]);
    assert!(h.profile(1).is_none());
    scan(&mut h, 4, &[(Some(1), br#"{"x":1,"x":2}"#)], &[]);
    assert!(h.profile(1).is_none());
    assert!(h.profile(2).is_some());
    assert!(h.profile(0).is_none());
}

#[test]
fn automatic_acceptance_rechecks_versions_and_withholds_incomplete_verdicts() {
    let mut h = History::default();
    h.begin_scan(Some(1));
    h.admit_profile(1, None, b"{}", Plan::UniqueJson);
    h.end_scan(None);
    let first = h.take_measurements().unwrap();
    assert_eq!(first["candidates"][0]["acceptance"]["verdict"], "pass");
    h.begin_scan(Some(2));
    h.admit_profile(2, Some(1), b"{", Plan::UniqueJson);
    for i in 3..9 {
        h.admit_profile(i, None, b"plain", Plan::Nonblank);
    }
    h.end_scan(Some(Gap::Scan));
    assert!(h.take_measurements().is_none());
    let unavailable = h.summary();
    assert!(unavailable["host_measurements"]
        .as_array()
        .unwrap()
        .iter()
        .all(|x| x["acceptance"]["current_verdict"].is_null()));
    scan(&mut h, 3, &[], &[2, 3, 4, 5, 6, 7, 8]);
    let next = h.take_measurements().unwrap();
    assert_eq!(next["candidates"][0]["candidate_id"], 2);
    assert_eq!(next["candidates"][0]["acceptance"]["verdict"], "fail");
    assert_eq!(next["omitted"], 3);
    let summary = h.summary();
    let facts = &summary["host_measurements"];
    assert_eq!(facts[0]["binding"], "expired");
    assert!(facts[0]["acceptance"]["current_verdict"].is_null());
    assert_eq!(facts[1]["acceptance"]["current_verdict"], "fail");
    assert_eq!(facts[7]["acceptance"]["current_verdict"], "pass");
}

#[test]
fn prior_population_stays_out_of_live_measurements() {
    let mut h = History::default();
    h.begin_scan(Some(1));
    h.admit_profile(1, None, b"[1,2,3]", Plan::UniqueJson);
    h.end_scan(None);
    h.take_measurements();
    h.begin_scan(Some(2));
    h.admit_profile(2, Some(1), b"[1,3,4]", Plan::UniqueJson);
    h.end_scan(None);
    let hint = h.take_measurements().unwrap();
    assert_eq!(hint["candidates"][0]["consumer"]["verdict"], "changed");
    assert!(hint["candidates"][0]["consumer"]
        .get("population")
        .is_none());
    assert_eq!(
        h.summary()["host_measurements"][1]["consumer"]["population"],
        3
    );
}

#[test]
fn premises_cover_named_and_inline_transformations_without_disclosing_values() {
    let mut h = History::default();
    let code = b"const FACTOR = 37;\nconst BIAS = 0xABCD;\nconst LIMIT = 500;\nif (input * FACTOR + BIAS >= LIMIT) return value;";
    let inline = b"def convert(value):\n    return value * 37 + 14\n";
    scan(&mut h, 1, &[(None, code)], &[]);
    let receipt = h.take_measurements().unwrap();
    let candidate = &receipt["candidates"][0];
    assert_eq!(
        candidate["premises"],
        json!([
            {"kind":"scale","line":4},
            {"kind":"offset","line":4},
            {"kind":"boundary","line":4}
        ])
    );
    assert_eq!(receipt["premise_guidance"], premises::GUIDANCE);
    assert_eq!(candidate["acceptance"]["verdict"], "pass");
    let report = h.summary();
    let cues = &report["host_measurements"][0]["premises"];
    for cue in cues.as_array().unwrap() {
        assert_eq!(cue["status"], "needs_verification");
    }
    for text in ["0xABCD", "FACTOR", "LIMIT", "BIAS", "input", "500"] {
        assert!(!report.to_string().contains(text));
        assert!(!receipt.to_string().contains(text));
    }
    scan(&mut h, 2, &[(Some(1), inline)], &[]);
    let later = h.take_measurements().unwrap();
    assert!(later.get("premise_guidance").is_none());
    assert_eq!(
        later["candidates"][0]["premises"],
        json!([{"kind":"scale","line":2}, {"kind":"offset","line":2}])
    );
    let report = &h.summary()["host_measurements"];
    assert_eq!(report[0]["premises"][0]["status"], "expired");
    assert_eq!(report[1]["premises"][0]["status"], "needs_verification");
    scan(&mut h, 3, &[(Some(2), b"return value")], &[]);
    assert!(h.take_measurements().unwrap()["candidates"][0]
        .get("premises")
        .is_none());
    assert_eq!(
        h.summary()["host_measurements"][1]["premises"][0]["status"],
        "expired"
    );
}

#[test]
fn premises_wait_for_a_complete_inventory_and_prioritize_the_relevant_candidate() {
    let mut h = History::default();
    h.begin_scan(Some(1));
    h.admit(1, None, b"return metres / 1000");
    for i in 2..=6 {
        h.admit(i, None, b"plain");
    }
    h.end_scan(Some(Gap::Scan));
    assert!(h.take_measurements().is_none());
    let mut retained = Retained::default();
    retained.update(&h);
    assert_eq!(
        retained.snapshot().1["host_measurements"][0]["premises"][0]["status"],
        "unavailable"
    );
    scan(&mut h, 2, &[], &[1, 2, 3, 4, 5, 6]);
    let hint = h.take_measurements().unwrap();
    assert_eq!(hint["candidates"][0]["candidate_id"], 1);
    assert_eq!(hint["omitted"], 2);
    assert_eq!(hint["premise_guidance"], premises::GUIDANCE);
    assert!(h.take_measurements().is_none());
    scan(
        &mut h,
        3,
        &[(Some(1), b"if (index >= 0) return index;")],
        &[],
    );
    assert_eq!(
        h.take_measurements().unwrap()["premise_guidance"],
        premises::GUIDANCE
    );
    scan(
        &mut h,
        4,
        &[(Some(7), b"if (index < 0) return index;")],
        &[],
    );
    assert!(h
        .take_measurements()
        .unwrap()
        .get("premise_guidance")
        .is_none());
}

#[test]
fn premises_exclude_data_plans_and_json_even_when_cells_look_like_code() {
    let mut h = History::default();
    h.admit_profile(1, None, b"return x * 123", Plan::RectangularCsv);
    h.admit_profile(2, None, b"return x * 123", Plan::UniqueJson);
    h.admit(3, None, br#"{"text":"return x * 123"}"#);
    for item in h.summary()["host_measurements"].as_array().unwrap() {
        assert!(item.get("premises").is_none());
    }
}

#[test]
fn key_migration_requests_a_fresh_population_check_across_format_edits() {
    let mut h = History::default();
    scan(
        &mut h,
        1,
        &[(None, br#"{"east":1,"west":2,"flag":true}"#)],
        &[],
    );
    assert_eq!(h.frame().review_pending, 0);
    scan(
        &mut h,
        2,
        &[(Some(1), br#"{"north":1,"south":2,"flag":true}"#)],
        &[],
    );
    let facts = h.take_measurements().unwrap();
    assert_eq!(facts["candidates"][0]["change"], "key_migration");
    assert!(facts["candidates"][0]["verify"].is_string());
    assert!(!facts.to_string().contains("south"));
    assert_eq!(h.frame().review_pending, 1);
    scan(
        &mut h,
        3,
        &[(Some(2), br#"{"flag":true, "north":1,"south":2}"#)],
        &[],
    );
    assert_eq!(h.frame().review_pending, 1);
    assert_eq!(
        h.verification_view().1["current"][0]["review_pending"],
        true
    );
}
