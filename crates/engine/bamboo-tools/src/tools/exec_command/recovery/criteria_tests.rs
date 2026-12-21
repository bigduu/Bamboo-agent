use super::*;

fn target() -> &'static str {
    if cfg!(windows) {
        r"C:\work\Private.txt"
    } else {
        "/work/Private.txt"
    }
}

#[test]
fn strict_directives_bind_once_and_never_serialize_target_or_threshold() {
    let path = target();
    for request in [
        format!("Write exactly 3 lines to {path}."),
        format!("Please save exactly 3 lines to `{path}`."),
        format!("{path} must contain exactly 3 lines."),
        format!("请向 {path} 写入恰好 3 行。"),
        format!("{path} 必须包含正好3行。"),
    ] {
        let p = Criteria::discover(&request);
        assert!(p.has_check(), "{request}");
        assert!(!p.is_empty());
        assert_eq!(p.check(Path::new("Private.txt"), b"a\nb\nc"), None);
        assert_eq!(
            p.check(Path::new(path), b"a\r\n\r\nc\r\n"),
            Some(Some(true))
        );
        assert_eq!(p.evaluate(b"a\nb\n"), Some(false));
        assert_eq!(p.evaluate(b"a\nb\n\0"), None);
        assert_eq!(p.evaluate(b"a\nb\n\xff"), None);
        let card = p.project();
        assert_eq!(card["executable"], true);
        assert!(!card.to_string().contains("Private"));
        assert!(!card.to_string().contains('3'));
    }
}

#[test]
fn json_counts_require_the_declared_top_level_type_and_unique_keys() {
    let path = target();
    for prompt in [
        format!("Write a JSON array with at least 2 items to {path}."),
        format!("请向 {path} 写入至少 2 个元素的 JSON 数组。"),
    ] {
        let p = Criteria::discover(&prompt);
        assert!(p.has_check(), "{prompt}");
        assert_eq!(p.evaluate(br#" [null, [1,2,3]]"#), Some(true));
        assert_eq!(p.evaluate(b"[[1,2,3]]"), Some(false));
        assert_eq!(p.evaluate(br#"{"a":1,"b":2}"#), Some(false));
        assert_eq!(p.evaluate(b"[1,2] []"), Some(false));
        assert_eq!(p.evaluate(br#"[{"a":1,"\u0061":2},3]"#), None);
    }
    let p = Criteria::discover(&format!(
        "{path} must contain a JSON object with at most 1 key."
    ));
    assert_eq!(p.evaluate(br#"{"a":1,"b":2}"#), Some(false));
    assert_eq!(p.evaluate(br#"{"field":{"a":1,"b":2}}"#), Some(true));
    assert_eq!(p.evaluate(br#"{}"#), Some(true));
    assert_eq!(p.evaluate(b"[]"), Some(false));
    assert_eq!(p.evaluate(&vec![b'a'; super::super::FILE_LIMIT + 1]), None);
}

#[test]
fn examples_negation_and_ambiguous_scopes_never_become_user_checks() {
    let line = format!("Write exactly 5 lines to {}.", target());
    for request in [
        format!("Example: {line}"),
        format!("示例：{line}"),
        format!("请在{}中写入恰好3行", target()),
        format!("向{}不要写入恰好3行", target()),
        format!("{}不必须包含正好3行", target()),
        format!("> {line}"),
        format!("~~~\n{line}\n~~~"),
        format!("Do not {line}"),
        format!("If it exists, {line}"),
        format!("{line} Unless already present."),
        format!("{line}\n{line}"),
        format!("{line} Or write exactly 6 lines instead."),
        format!("Write a JSON object with at least 2 items to {}.", target()),
        format!("Write at least 95% of lines to {}.", target()),
        format!("Write a JSON array with at most 2 keys to {}.", target()),
        format!("Write exactly 2 or 3 lines to {}.", target()),
        "Write exactly 3 lines to ./draft.txt".into(),
        "Write exactly 3 lines to /work/../draft.txt".into(),
        "Write exactly 3 lines to /work//draft.txt".into(),
        "Write exactly 3 lines to /work/*".into(),
        "Write exactly 3 lines to /work/a and /work/b".into(),
    ] {
        assert!(!Criteria::discover(&request).has_check(), "{request}");
    }
}

#[test]
fn cues_are_bounded_and_never_grant_authority_to_examples() {
    let p = Criteria::discover("Preserve all original keys, exact ordering, unique valid JSON. At least 61% coverage. Faster runtime in bytes. Example: private");
    let card = p.project();
    assert_eq!(card["example"], true);
    assert!(card["executable"].is_null());
    assert_eq!(card["requirements"].as_array().unwrap().len(), CUES.len());
    assert_eq!(
        card["assumptions"].as_array().unwrap().len(),
        PREMISES.len()
    );
    assert!(card.to_string().len() <= 260);
    assert!(!card.to_string().contains("private"));
    assert!(!card.to_string().contains("61"));
    let zh = Criteria::discover(
        "原始输入必须保留，覆盖率至少百分之八十，每条记录必须一致。示例：私有值",
    );
    assert!(zh.project()["requirements"]
        .as_array()
        .unwrap()
        .contains(&json!("preserve")));
    assert!(zh.project()["assumptions"]
        .as_array()
        .unwrap()
        .contains(&json!("population")));
    assert!(
        Criteria::discover("Example: write exactly 77 lines").project()["requirements"].is_null()
    );
    assert!(Criteria::discover("~~~\nat least 900 bytes\n~~~").is_empty());
    assert!(Criteria::discover("hello").is_empty());
    assert!(Criteria::discover(&"must ".repeat(MAX_REQUEST)).is_empty());
}
