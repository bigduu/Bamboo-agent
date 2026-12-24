use super::*;

const REQUEST: &str = "Return JSON only.";
const CORRECTION: &str = "No code block, return raw JSON only.";
const RAW: &str = r#"{"ok":true}"#;
const FENCED: &str = "```json\n{\"ok\":true}\n```";

#[test]
fn bilingual_repairs_share_one_fixed_procedure_and_borrow_the_comparison() {
    let first = candidate(REQUEST, FENCED, CORRECTION, RAW).unwrap();
    assert_eq!(first.title, "Return raw JSON without code fences");
    assert_eq!(first.triggers, ["json only", "只返回 json", "只返回json"]);
    assert_eq!(first.original, FENCED);
    assert_eq!(first.fix.expected, RAW);
    assert_eq!(first.fix.observed, RAW);

    let original = "```JSON\r\n  [\"private\", 1.0]\r\n```";
    for request in [
        "只返回 JSON。",
        "只返回 JSON，不要代码块。",
        "只返回 JSON。\n输入：[{\"id\":1}]",
        "Return JSON only.\nInput: {\"id\":1}",
        CORRECTION,
    ] {
        let next = candidate(
            request,
            original,
            "只返回 JSON，不要代码块。",
            " [\"private\", 1.0]\n",
        )
        .unwrap();
        assert_eq!(next.title, first.title);
        assert_eq!(next.instruction, first.instruction);
        assert_eq!(next.triggers, first.triggers);
        assert_eq!(next.fix.expected, r#"["private", 1.0]"#);
        assert_eq!(next.fix.observed, next.fix.expected);
    }
}

#[test]
fn demands_whole_directives_and_an_explicit_change() {
    for request in [
        "Do not return JSON only.",
        "Explain ‘Return JSON only.’",
        "Return JSON only. Also add a summary.",
        "Return JSON only.\nInput: {}\nUse Markdown.",
        "Return JSON only.\nInput: {invalid}",
        "只返回 JSON。\n请用代码块。",
        "不要代码块。",
    ] {
        assert!(candidate(request, FENCED, CORRECTION, RAW).is_none());
        assert_eq!(replay(request, FENCED), None);
    }
    for correction in [
        REQUEST,
        "只返回 JSON。",
        "Try again",
        "No code block?",
        "No code block. Also change the value.",
        "Return raw JSON only.\nInput: {}",
        "他说不要代码块。",
    ] {
        assert!(candidate(REQUEST, FENCED, correction, RAW).is_none());
    }
}

#[test]
fn rejects_any_payload_change_even_when_parsed_values_match() {
    for repaired in [
        r#"{"ok":false}"#,
        r#"{"ok": true}"#,
        r#"{"\u006fk":true}"#,
        FENCED,
        "\u{a0}{\"ok\":true}",
    ] {
        assert!(candidate(REQUEST, FENCED, CORRECTION, repaired).is_none());
    }
    for payload in ["1", "null", "true", "\"\"", "", "[1,]", "{}{}", "{bad}"] {
        let original = format!("```json\n{payload}\n```");
        assert!(candidate(REQUEST, &original, CORRECTION, payload).is_none());
    }
}

#[test]
fn shadow_removes_only_one_complete_json_fence() {
    assert_eq!(replay(REQUEST, RAW), Some((true, true)));
    assert_eq!(replay(REQUEST, FENCED), Some((false, true)));
    assert_eq!(
        replay("只返回 JSON。", "```json\n[]\n```"),
        Some((false, true))
    );
    for reply in [
        "Here:\n```json\n{}\n```",
        "```json\n{}\n```\nDone.",
        "```json\n{}\n```\n```json\n{}\n```",
        "```yaml\n{}\n```",
        "```json\n{}```",
        "```json\n{bad}\n```",
        "{bad}",
        "\u{a0}{}",
    ] {
        assert_eq!(replay(REQUEST, reply), Some((false, false)));
        assert!(candidate(REQUEST, reply, CORRECTION, "{}").is_none());
    }
    for reply in [" \n", "1", "null", "```json\ntrue\n```"] {
        assert_eq!(replay(REQUEST, reply), None);
    }
}
