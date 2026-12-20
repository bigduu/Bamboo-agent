use super::*;

#[test]
fn item_identity_uses_decoded_content_and_canonical_objects() {
    let old = read(br#"[{},[],null,false,12,"12",{"a":[true, "a"],"b":3}]"#).unwrap();
    let new =
        read(br#"[{}, [], null, false, 12, "12", {"b": 3, "\u0061":[true,"\u0061"]}]"#).unwrap();
    assert!(compare(&old, &new).unchanged());
    let unique: std::collections::BTreeSet<_> = old.iter().collect();
    assert_eq!(unique.len(), old.len());
    let nested = read(br#"[[true,"ab","c"],["a","bc"],{"ab":"c"}]"#).unwrap();
    let other = read(br#"[["ab","c",true],["ab","c"],{"a":"bc"}]"#).unwrap();
    assert_eq!(compare(&nested, &other).changed, 3);
}

#[test]
fn insertions_do_not_charge_shifted_items_and_reordering_preserves_multiplicity() {
    let original = read(b"[1,2,1,3]").unwrap();
    for (next, retained, moved, changed, removed, added) in [
        ("[1,0,2,1,3]", 4, 0, 0, 0, 1),
        ("[2,1,3]", 3, 0, 0, 1, 0),
        ("[2,1,1,3]", 3, 1, 0, 0, 0),
        ("[1,1,1,3]", 3, 0, 1, 0, 0),
        ("[2,3,1,4,5]", 2, 1, 1, 0, 1),
        ("[]", 0, 0, 0, 4, 0),
    ] {
        let next = read(next.as_bytes()).unwrap();
        let d = compare(&original, &next);
        assert_eq!(
            (d.retained, d.moved, d.changed, d.removed, d.added),
            (retained, moved, changed, removed, added)
        );
        let reverse = compare(&next, &original);
        assert_eq!(
            reverse,
            Delta {
                removed: added,
                added: removed,
                ..d
            }
        );
    }
}

#[test]
fn sparse_lcs_matches_quadratic_reference_across_word_boundaries() {
    fn lcs(a: &[Item], b: &[Item]) -> usize {
        let mut row = vec![0; b.len() + 1];
        for x in a {
            let mut diagonal = 0;
            for (j, y) in b.iter().enumerate() {
                let old = row[j + 1];
                row[j + 1] = if x == y {
                    diagonal + 1
                } else {
                    row[j].max(old)
                };
                diagonal = old;
            }
        }
        row[b.len()]
    }
    // Include dense duplicates, sparse matches, high words with no
    // matching bits, and shifts/borrows crossing several words.
    for n in [1usize, 63, 64, 65, 127, 128, 129, 257] {
        for modulus in [1, 2, 5, 113, 251] {
            let a: Vec<Item> = (0..n).map(|i| [(i % modulus) as u8; 32]).collect();
            let b: Vec<Item> = (0..n + 7)
                .map(|i| [((i * 7 + 31) % modulus) as u8; 32])
                .collect();
            let expected = lcs(&a, &b);
            assert_eq!(matches(&a, &b).1, expected);
            assert_eq!(matches(&b, &a).1, expected);
            assert_eq!(compare(&a, &b).retained, expected);
        }
    }
}

#[test]
fn malformed_ambiguous_or_unsupported_documents_do_not_yield_partial_matches() {
    for bad in [
        br#"[1,{"a":1,"\u0061":2}]"#.as_slice(),
        b"[[0],1.5]",
        b"[1e3]",
        b"[-9223372036854775809]",
        b"[18446744073709551616]",
        b"[1] [2]",
        b"{\"invalid\":[]}",
        b"[1,\"unterminated",
        b"[\"\xff\"]",
    ] {
        assert!(read(bad).is_none());
    }
}

#[test]
fn bounds_apply_to_the_complete_list_and_all_nested_elements() {
    let list = |n| format!("[{}0]", "0,".repeat(n - 1));
    assert_eq!(read(list(MAX_ITEMS).as_bytes()).unwrap().len(), MAX_ITEMS);
    assert!(read(list(MAX_ITEMS + 1).as_bytes()).is_none());
    assert!(read(format!("[{}]", list(MAX_VALUES)).as_bytes()).is_none());
    let deep = format!("{}1{}", "[".repeat(MAX_DEPTH), "]".repeat(MAX_DEPTH));
    assert!(read(deep.as_bytes()).is_some());
    assert!(read(format!("[{deep}]").as_bytes()).is_none());
    let huge = format!("[\"{}\"]", "v".repeat(super::super::super::FILE_LIMIT));
    assert!(read(huge.as_bytes()).is_none());
}

#[test]
fn bounded_cache_only_pairs_the_direct_predecessor() {
    let mut cache = Cache::default();
    for id in 1..=RECENT + 1 {
        assert_eq!(cache.admit(id, None, b"[123]"), (Some(1), None));
    }
    assert_eq!(cache.admit(6, Some(1), b"[42]"), (Some(1), None));
    assert_eq!(cache.admit(7, Some(6), b"[42"), (None, None));
    assert_eq!(cache.admit(8, Some(7), b"[42]"), (Some(1), None));
    assert_eq!(cache.admit(9, Some(8), b"[]").1.unwrap().removed, 1);
    assert_eq!(cache.admit(10, Some(9), b"[null]").1.unwrap().added, 1);
}
