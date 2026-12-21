use super::*;

fn run(
    examples: Option<&Examples>,
    prior: Option<(usize, &Controls)>,
    data: &[u8],
) -> Option<Report> {
    evaluate(Plan::Nonblank, examples, prior, data).0
}

fn spec(plan: &str, cases: &str) -> Examples {
    let line = format!(
        r#"{{"target":"{}","plan":"{plan}","cases":{cases}}}"#,
        if cfg!(windows) {
            r"C:\\work\\file"
        } else {
            "/work/file"
        }
    );
    Examples::parse(&line).unwrap()
}

#[test]
fn executes_positive_and_negative_inputs_without_trusting_the_output() {
    let examples = spec(
        "regex_search",
        r#"[{"input":"ID7","expected":true},{"input":"ID","expected":false}]"#,
    );
    let check = |pattern: &[u8]| run(Some(&examples), None, pattern).unwrap();
    assert_eq!(check(b"^ID[0-9]$\n").verdict, "pass");
    assert_eq!(check(b"^ID").verdict, "fail");
    assert_eq!(check(b"[").verdict, "inconclusive");
    assert_eq!(check(&vec![b'x'; 4097]).verdict, "inconclusive");
    assert!(examples.for_path(Path::new("file")).is_none());
    assert!(examples.for_path(&examples.target).is_some());
    assert!(!serde_json::to_string(&check(b"ID")).unwrap().contains("ID"));
}

#[test]
fn examples_require_unambiguous_cases_and_distinguish_missing_from_null() {
    let e = spec("json_pointer", r#"[{"input":"/a~1b","expected":null}]"#);
    let check = |text: &[u8]| run(Some(&e), None, text).unwrap().verdict;
    assert_eq!(check(br#"{"a/b":null}"#), "pass");
    assert_eq!(check(br#"{}"#), "fail");
    assert_eq!(check(br#"{"a/b":true,"a/b":null}"#), "inconclusive");
    let example = spec("line_lookup", r#"[{"input":"1","expected":"hello"}]"#);
    assert_eq!(
        run(Some(&example), None, b"one\r\nhello\n")
            .unwrap()
            .verdict,
        "pass"
    );
    let valid = if cfg!(windows) {
        r#"{"target":"C:\\x","plan":"json_pointer","cases":[{"input":"/a","expected":1}]}"#
    } else {
        r#"{"target":"/x","plan":"json_pointer","cases":[{"input":"/a","expected":1}]}"#
    };
    assert!(Examples::parse(valid).is_some());
    for bad in [
        format!("{valid}\n{valid}"),
        valid.replace("/a", "/~2"),
        valid.replace("\"input\":", "\"input\":\"/b\",\"input\":"),
        valid.replace("expected", "unknown"),
        valid.replace(":1}", ":1.5}"),
    ] {
        assert!(Examples::parse(&bad).is_none());
    }
}

#[test]
fn automatic_lookups_are_typed_private_and_expire_on_replacement() {
    use super::super::history::History;
    let mut h = History::default();
    h.admit_profile(
        1,
        None,
        br#"{"a/b":[true,{"~secret":2}]}"#,
        Plan::UniqueJson,
    );
    h.admit_profile(
        2,
        Some(1),
        br#"{ "a/b":[true,{"~secret":2}] }"#,
        Plan::UniqueJson,
    );
    h.admit_profile(
        3,
        Some(2),
        br#"{"a/b":[1,{"~secret":2}]}"#,
        Plan::UniqueJson,
    );
    let summary = h.summary();
    assert!(!summary.to_string().contains("secret"));
    let m = &summary["host_measurements"];
    assert!(m[0]["consumer"].is_null());
    assert_eq!(m[1]["consumer"]["verdict"], "unchanged");
    assert!(m[1]["consumer"]["current_verdict"].is_null());
    let report = &m[2]["consumer"];
    assert_eq!(report["current_verdict"], "changed");
    assert_eq!(report["matched"], 1);
    assert_eq!(report["baseline"], 2);
    let hint = h.take_measurements().unwrap();
    assert_eq!(hint["candidates"][0]["consumer"]["verdict"], "changed");
}

#[test]
fn compatibility_sample_has_a_fixed_budget_and_does_not_authorize_a_pass() {
    let text = "line\n".repeat(192);
    let data = text.as_bytes();
    let controls = evaluate(Plan::RectangularCsv, None, None, data).1.unwrap();
    let report = run(None, Some((7, &controls)), data).unwrap();
    assert_eq!(report.cases, 16);
    assert_eq!(report.verdict, "unchanged");
    assert!(run(None, None, data).is_none());
    assert_eq!(
        run(None, Some((7, &controls)), &vec![1; MAX_DATA + 1])
            .unwrap()
            .verdict,
        "inconclusive"
    );
}

#[test]
fn decoded_private_keys_never_invent_pointer_targets() {
    let spec = spec("json_pointer", r#"[{"input":"/root","expected":2}]"#);
    for data in [
        br#"{"root":{"\u0024serde_json::private::RawValue":"2"}}"#,
        br#"{"root":{"$serde_json::private::Number":"2"}}"#.as_slice(),
    ] {
        assert_eq!(
            run(Some(&spec), None, data).unwrap().verdict,
            "inconclusive"
        );
        assert!(evaluate(Plan::UniqueJson, None, None, data).1.is_none());
        assert!(!Profile::read(data, true).json_problem());
    }
}

#[test]
fn full_checkpoint_supports_tail_lookups_and_large_private_controls() {
    let pad = "x".repeat(MAX_DATA - r#"{"payload":"","last":true}"#.len());
    let mut data = format!(r#"{{"payload":"{pad}","last":true}}"#).into_bytes();
    assert_eq!(data.len(), MAX_DATA);
    let cases = spec("json_pointer", r#"[{"input":"/last","expected":true}]"#);
    assert_eq!(run(Some(&cases), None, &data).unwrap().verdict, "pass");
    let (first, controls, skip) = evaluate(Plan::UniqueJson, None, None, &data);
    assert!(first.is_none());
    assert_eq!(skip, Some("no_baseline"));
    let controls = controls.unwrap();
    assert_eq!(controls.population, 2);
    data[MAX_DATA / 2] = b'z';
    let report = run(None, Some((1, &controls)), &data).unwrap();
    assert_eq!(report.verdict, "changed");
    assert_eq!(report.matched, Some(1));
    let exported = serde_json::to_string(&report).unwrap();
    assert!(!exported.contains("payload"));
    assert!(!exported.contains("last"));
    assert!(exported.len() < 256);
    data.push(b' ');
    let too_large = run(Some(&cases), None, &data).unwrap();
    assert_eq!(too_large.reason, Some("byte_limit"));
    assert!(too_large.matched.is_none());
}

#[test]
fn streamed_comparison_uses_only_the_previous_spread() {
    let mut items = (0..1000).map(|i| i.to_string()).collect::<Vec<_>>();
    let controls = evaluate(Plan::Nonblank, None, None, items.join("\r\n").as_bytes())
        .1
        .unwrap();
    let mut selected = controls
        .cases
        .iter()
        .map(|c| c.input.parse::<usize>().unwrap())
        .collect::<Vec<_>>();
    selected.sort_unstable();
    let mut interior = (1..999).collect::<Vec<_>>();
    interior.sort_by_key(|&i| rank(i));
    let mut expected = vec![0, 999];
    expected.extend(&interior[..CASES - 2]);
    expected.sort_unstable();
    assert_eq!(selected, expected);
    // The same fixed controls now hit two edits and intentionally miss
    // a third edit outside the sample. The new row cannot affect selection.
    items[interior[0]] = "changed".into();
    items[interior[CASES]] = "not sampled".into();
    items[999] = "changed".into();
    items.push("added".into());
    let (r, next, _) = evaluate(
        Plan::Nonblank,
        None,
        Some((3, &controls)),
        items.join("\n").as_bytes(),
    );
    let r = r.unwrap();
    assert_eq!(r.matched, Some(CASES - 2));
    assert_eq!(r.population, Some(1000));
    assert_eq!(next.unwrap().population, 1001);
    assert_eq!(r.strategy, Some("spread"));
}

#[test]
fn stream_keeps_json_types_and_pointer_boundaries() {
    let probes = spec(
        "json_pointer",
        r#"[{"input":"/a~1b/~0/0","expected":18446744073709551615},{"input":"/a~1b/~0/1","expected":-9223372036854775808},{"input":"/a~1b/~0/2","expected":"true"},{"input":"/a~1b/~0/3","expected":"π"}]"#,
    );
    let good = br#"{"a/b":{"~":[18446744073709551615,-9223372036854775808,"true","\u03c0"]}}"#;
    let mismatch = br#"{"a/b":{"~":[18446744073709551614,-9223372036854775808,true,"\u03c0"]}}"#;
    assert_eq!(run(Some(&probes), None, good).unwrap().verdict, "pass");
    assert_eq!(run(Some(&probes), None, mismatch).unwrap().matched, Some(2));
    let nested = format!(
        r#"{{"{}":{{"hidden":0}},"ok":9}}"#,
        "/".repeat(POINTER_LIMIT)
    );
    let fields = evaluate(Plan::UniqueJson, None, None, nested.as_bytes())
        .1
        .unwrap();
    assert_eq!(fields.population, 1);
    assert_eq!(fields.cases[0].input, "/ok");
}

#[test]
fn suffix_errors_discard_earlier_matches_and_partial_baselines() {
    let controls = evaluate(Plan::UniqueJson, None, None, br#"{"x":1}"#)
        .1
        .unwrap();
    for (raw, reason) in [
        (r#"{"x":1,"\u0078":1}"#, "duplicate_key"),
        (r#"{"x":1} false"#, "invalid_json"),
        (
            r#"{"x":1,"y":{"$serde_json::private::Number":"2"}}"#,
            "unsupported_or_limit",
        ),
    ] {
        let (r, c, skip) = evaluate(Plan::UniqueJson, None, Some((1, &controls)), raw.as_bytes());
        let r = r.unwrap();
        assert_eq!(r.verdict, "inconclusive");
        assert_eq!(r.reason, Some(reason));
        assert!(r.matched.is_none() && c.is_none() && skip.is_none());
    }
    let bytes = "x\n".repeat(MAX_LINES + 1);
    for (raw, reason) in [
        (b"abc\0".as_slice(), "unsupported_text"),
        (b"\xff", "unsupported_text"),
        (bytes.as_bytes(), "line_limit"),
        (b"\n\n", "no_eligible_cases"),
    ] {
        let (r, c, skip) = evaluate(Plan::Nonblank, None, None, raw);
        assert!(r.is_none() && c.is_none());
        assert_eq!(skip, Some(reason));
    }
}

#[test]
fn long_lines_are_private_and_empty_lines_keep_their_indexes() {
    let text = format!("{}\r\n\r\ntail\n", "a".repeat(512 * 1024));
    let probes = spec(
        "line_lookup",
        r#"[{"input":"1","expected":""},{"input":"2","expected":"tail"}]"#,
    );
    assert_eq!(
        run(Some(&probes), None, text.as_bytes()).unwrap().matched,
        Some(2)
    );
    let controls = evaluate(Plan::RectangularTsv, None, None, text.as_bytes())
        .1
        .unwrap();
    assert_eq!(controls.population, 2);
    assert_eq!(controls.cases[1].input, "2");
    let mut changed = text.into_bytes();
    changed[300_000] = b'q';
    assert_eq!(
        run(None, Some((1, &controls)), &changed).unwrap().matched,
        Some(1)
    );
}
