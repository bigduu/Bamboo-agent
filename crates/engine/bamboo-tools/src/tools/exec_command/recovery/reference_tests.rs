use super::super::acceptance::Plan;
use super::*;

fn target() -> &'static str {
    if cfg!(windows) {
        r"C:\work\answer"
    } else {
        "/work/answer"
    }
}
fn spec(block: &str) -> String {
    format!(
        "Write the document.\nTests for `{}`:\n```json-patch\n{block}\n```\n",
        target()
    )
}

#[test]
fn a_test_only_patch_is_frozen_and_exercised_as_typed_queries() {
    let request = spec(
        r#"[{"op":"test","path":"/a~1b/0","value":true},{"op":"test","path":"/~0","value":null}]"#,
    );
    let r = Reference::discover(&request).unwrap();
    assert!(r.for_path(Path::new(target())).is_some());
    assert!(r.for_path(Path::new("answer")).is_none());
    let check = |bytes: &[u8]| r.check(Plan::UniqueJson, bytes).unwrap().verdict;
    assert_eq!(check(br#"{"a/b":[true],"~":null}"#), "pass");
    assert_eq!(check(br#"{"a/b":[1],"~":null}"#), "fail");
    assert_eq!(check(br#"{"a/b":[true]}"#), "fail");
    assert_eq!(
        check(br#"{"a/b":[true],"~":null,"~":null}"#),
        "inconclusive"
    );
}

#[test]
fn rejects_mutation_malformed_targets_ambiguity_and_embedded_examples() {
    let line = r#"[{"op":"test","path":"/a","value":7}]"#;
    let valid = spec(line);
    for bad in [
        spec(&line.replace("test", "add")),
        spec(&line.replace("test", "replace")),
        spec(&line.replace("/a", "/~3")),
        spec(&line.replace("7", r#"7,"value":7"#)),
        spec(&line.replace("7", r#"{"$serde_json::private::RawValue":"7"}"#)),
        valid.replace(target(), "relative"),
        valid.repeat(2),
        format!("~~~~\n{valid}\n~~~~"),
        valid.replace("```json-patch", "plain"),
        format!("BAMBOO_CHECKS {{}}\n{valid}"),
    ] {
        assert!(Reference::discover(&bad).is_none());
    }
}

#[test]
fn exact_output_compares_all_lines_even_when_a_prefix_matches() {
    let s = format!(
        "Expected output for `{}`:\n```text\none\n\ntwo\n```",
        target()
    );
    let r = Reference::discover(&s).unwrap();
    let check = |data: &[u8]| r.check(Plan::Nonblank, data).unwrap();
    assert_eq!(check(b"one\r\n\r\ntwo").verdict, "pass");
    assert_eq!(check(b"one\n\ntwo\n").verdict, "pass");
    assert_eq!(check(b"one\n\ntwo\n\n").verdict, "fail");
    assert_eq!(check(b"one\n\ntwo\nextra").verdict, "fail");
    assert_eq!(check(b"one\n\ntwo\0").verdict, "inconclusive");
    assert!(!serde_json::to_string(&check(b"private"))
        .unwrap()
        .contains("private"));
}

#[test]
fn legacy_declaration_must_still_be_unique() {
    let spec =
        json!({"target":target(),"plan":"line_lookup","cases":[{"input":"0","expected":"title"}]});
    let line = format!("BAMBOO_CHECKS {spec}\n");
    assert!(Reference::discover(&line).is_some());
    assert!(Reference::discover(&line.repeat(2)).is_none());
    assert!(Reference::discover(&format!("```txt\n{line}```")).is_none());
}

#[test]
fn unsupported_numeric_comparison_is_scoped_to_the_selected_pointer() {
    let r = Reference::discover(&spec(r#"[{"op":"test","path":"/a","value":1}]"#)).unwrap();
    let check = |bytes: &[u8]| r.check(Plan::UniqueJson, bytes).unwrap().verdict;
    assert_eq!(check(br#"{"a":1.0}"#), "inconclusive");
    assert_eq!(check(br#"{"a":1e0}"#), "inconclusive");
    assert_eq!(check(br#"{"a":18446744073709551616}"#), "inconclusive");
    assert_eq!(check(br#"{"a":1,"extra":0.5}"#), "pass");
    assert_eq!(check(br#"{"extra":1.0}"#), "fail");
}

#[test]
fn whole_json_compares_types_and_sequences_ignoring_only_object_order_and_spacing() {
    let request = format!(
        "Expected output for `{}`:\n```json\n{{\"private_key\":[null,7],\"ok\":true}}\n```",
        target()
    );
    let reference = Reference::discover(&request).unwrap();
    assert!(reference.for_path(Path::new("different")).is_none());
    let check = |data: &[u8]| reference.check(Plan::Nonblank, data).unwrap();
    let pass = check(br#"{"ok":true, "private_key": [null, 7]}"#);
    assert_eq!(pass.verdict, "pass");
    assert!(!serde_json::to_string(&pass)
        .unwrap()
        .contains("private_key"));
    for expected_mismatch in [
        r#"{"private_key":[7,null],"ok":true}"#,
        r#"{"private_key":[null,"7"],"ok":true}"#,
        r#"{"private_key":[null,7],"ok":true,"extra":1}"#,
        r#"{"private_key":[null,7]}"#,
    ] {
        assert_eq!(check(expected_mismatch.as_bytes()).verdict, "fail");
    }
    for ambiguous in [
        r#"{"private_key":[null,7.0],"ok":true}"#,
        r#"{"private_key":[null,7],"ok":false,"ok":true}"#,
    ] {
        assert_eq!(check(ambiguous.as_bytes()).verdict, "inconclusive");
        let invalid = request.replace(r#"{"private_key":[null,7],"ok":true}"#, ambiguous);
        assert!(Reference::discover(&invalid).is_none());
    }
    let padded = format!(
        r#"{}{{"private_key":[null,7],"ok":true}}"#,
        " ".repeat(64 * 1024)
    );
    assert_eq!(check(padded.as_bytes()).verdict, "inconclusive");
}
