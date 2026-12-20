use super::*;

fn spec(plan: &str, cases: &str) -> Examples {
    let line = format!(
        r#"BAMBOO_CHECKS {{"target":"{}","plan":"{plan}","cases":{cases}}}"#,
        if cfg!(windows) {
            r"C:\\work\\file"
        } else {
            "/work/file"
        }
    );
    Examples::from_request(&line).unwrap()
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
        r#"BAMBOO_CHECKS {"target":"C:\\x","plan":"json_pointer","cases":[{"input":"/a","expected":1}]}"#
    } else {
        r#"BAMBOO_CHECKS {"target":"/x","plan":"json_pointer","cases":[{"input":"/a","expected":1}]}"#
    };
    assert!(Examples::from_request(valid).is_some());
    for bad in [
        format!("{valid}\n{valid}"),
        valid.replace("/a", "/~2"),
        valid.replace("\"input\":", "\"input\":\"/b\",\"input\":"),
        valid.replace("expected", "unknown"),
        valid.replace(":1}", ":1.5}"),
    ] {
        assert!(Examples::from_request(&bad).is_none());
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
    let controls = Controls::snapshot(Plan::RectangularCsv, data).unwrap();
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
        assert!(Controls::snapshot(Plan::UniqueJson, data).is_none());
        assert!(!Profile::read(data, true).json_problem());
    }
}
