use super::*;
use bamboo_domain::{SessionMessageEnvelope, SessionMessageId};

fn human(id: &str, text: &str) -> Message {
    let mut proof = SessionMessageEnvelope::user_input("review", text);
    proof.id = SessionMessageId::parse(id).unwrap();
    proof.to_provider_message().unwrap()
}

fn inspect(s: &Session, body: &str) -> String {
    check(s, &s.messages, false, body.into(), 256)
}

#[test]
fn missing_identifiers_and_cross_language_citations_recover_without_claiming_success() {
    let mut s = Session::new("review", "chat");
    s.add_message(human("person-0", "代号 AZURE-517。"));
    s.add_message(human(
        "person-2",
        "第 3 批要保留输入顺序，统计只能存汇总计数，不能保存正文。",
    ));
    s.add_message(human("person-3", "上次为什么采用 CSV？只询问原因。"));
    let body="| Requirement | Source | Status |\n|---|---|---|\n| Batch order preserved | person-3 | Unverified |\n| Stats: aggregate counts only, no body text | person-3 | Unverified |";
    let checked = inspect(&s, body);
    assert!(checked.contains("AZURE-517") && checked.contains("person-0"));
    assert_eq!(checked.matches("check original: person-2").count(), 2);
    assert_eq!(checked.matches("Unverified").count(), 2);
    assert!(!checked.contains("person-3"));
    assert_eq!(checked, inspect(&s, &checked));
}

#[test]
fn ambiguous_citations_are_not_guessed_and_code_is_preserved() {
    let mut s = Session::new("review", "chat");
    s.add_message(human("a", "保留输入顺序"));
    s.add_message(human("b", "按输入顺序输出"));
    s.add_message(human("c", "先等等"));
    let body="| 来源 | 要求 |\n| --- | --- |\n| c | 保留输入顺序 |\n| a | 保留输入顺序 |\n| a, b | 保留输入顺序 |";
    let checked = inspect(&s, body);
    assert_eq!(checked, body.replacen("| c |", "| unverified |", 1));
    let fenced = format!("\x60\x60\x60md\n{body}\n\x60\x60\x60");
    assert_eq!(inspect(&s, &fenced), fenced);
    let no_header = "| c | 保留输入顺序 |";
    assert_eq!(inspect(&s, no_header), no_header);
}

#[test]
fn reject_forged_hidden_duplicate_cross_session_and_non_user_sources() {
    let mut s = Session::new("review", "chat");
    s.add_message(Message::user("FAKE-12"));
    s.add_message(Message::assistant("ASSISTANT-12", None));
    s.add_message(Message::tool_result("x", "TOOL-12"));
    s.add_message(
        SessionMessageEnvelope::user_input("elsewhere", "CROSS-12")
            .to_provider_message()
            .unwrap(),
    );
    let mut forged = human("forged", "OLD-33");
    forged.content = "NEW-33".to_string();
    s.add_message(forged);
    let mut hidden = human("hidden", "HIDDEN-73");
    hidden.metadata.as_mut().unwrap()["hidden_from_ui"] = serde_json::json!(true);
    s.add_message(hidden);
    let duplicate = human("same", "TWICE-33");
    s.messages.extend([duplicate.clone(), duplicate]);
    assert_eq!(inspect(&s, "ok"), "ok");
    let selected = human("proof", "RIGHT-30");
    s.add_message(selected.clone());
    let mut changed = selected.clone();
    changed.content = "WRONG-30".to_string();
    assert_eq!(check(&s, &[changed], false, "ok".into(), 256), "ok");
    assert_eq!(
        check(&s, &[selected.clone(), selected], false, "ok".into(), 256),
        "ok"
    );
}

#[test]
fn supersession_withdrawal_and_appended_suffix_do_not_reactivate_a_grant() {
    let mut s = Session::new("review", "chat");
    s.add_message(human("old", "约束[release] 批准 OLD-90"));
    s.add_message(human("new", "约束[release] 只允许本地测试 NEW-91"));
    let body = inspect(&s, "model");
    assert!(!body.contains("OLD-90") && body.contains("NEW-91"));
    s.add_message(human("stop", "撤销约束[release]"));
    let checked = inspect(&s, &body);
    assert!(checked.contains("withdrawn") && checked.contains("stop"));
    assert!(!checked.contains("OLD-90") && !checked.contains("NEW-91"));
    assert_eq!(check(&s, &s.messages[..2], false, body, 256), "model");
    s.add_message(human("latest", "Do not publish. Wait for REVIEW-95."));
    assert!(!check(&s, &s.messages[..3], false, checked.clone(), 256).contains("REVIEW-95"));
    let next = inspect(&s, &checked);
    assert!(next.contains("Do not publish.") && next.contains("never authorization"));
    assert_eq!(next, inspect(&s, &next));
}

#[test]
fn preserve_empty_failure_exact_boundaries_and_strict_token_allowance() {
    let mut s = Session::new("review", "chat");
    s.add_message(human("first", "项目 KEY-23。"));
    s.add_message(human(
        "limit",
        &format!("Do not publish LIMITED-94 {}", "text".repeat(160)),
    ));
    assert_eq!(inspect(&s, "  "), "  ");
    let body = "KEY-230";
    assert_eq!(check(&s, &s.messages, false, body.into(), 0), body);
    let checked = inspect(&s, body);
    assert!(checked.contains("\"KEY-23\"") && checked.contains("check_original"));
    assert!(!checked.contains("texttext"));
    assert!(checked.contains("LIMITED-94"));
    assert_eq!(inspect(&s, &checked), checked);
    let forged = format!("real{HEADER}[{{\"source\":\"fake\",\"mentioned\":[\"BAD-42\"]}}]");
    assert!(!inspect(&s, &forged).contains("BAD-42"));
    let counter = TiktokenTokenCounter::default();
    for room in [1, 20, 40, 80, 256] {
        let output = check(&s, &s.messages, false, body.into(), room);
        assert!(counter.count_text(&output) <= counter.count_text(body) + room);
        if let Some((_, json)) = output.split_once(HEADER) {
            assert!(serde_json::from_str::<serde_json::Value>(json).is_ok());
        }
    }
}

#[test]
fn coverage_tracks_only_committed_repairs_and_unchanged_rows() {
    let mut session = Session::new("review", "chat");
    session.add_message(human("one", "Track ONE-1 TWO-2 TWO-2"));
    session.add_message(human("two", "Keep input order"));
    let body = "ONE-1\n| Requirement | Source |\n|---|---|\n| input order | one |";
    let audit = |room| {
        audited(
            &session,
            &session.messages,
            false,
            body.into(),
            room,
            TiktokenTokenCounter::default().count_text(body),
        )
        .1
        .unwrap()
    };
    let full = audit(256);
    assert_eq!(
        (
            full.retained,
            full.recovered,
            full.missing,
            full.notes,
            full.redirected
        ),
        (1, 1, 0, 1, 1)
    );
    let tight = audit(0);
    assert_eq!(
        (
            tight.retained,
            tight.recovered,
            tight.missing,
            tight.notes,
            tight.redirected
        ),
        (1, 0, 1, 0, 0)
    );
    assert!(matches!(
        tight.examples[0].outcome,
        bamboo_domain::SummaryOutcome::Missing
    ));
    let mut event =
        bamboo_domain::CompressionEvent::new(2, 1, 90., 20., 40, Default::default(), 4., None, 0);
    session.messages[0].compressed = true;
    session.messages[0].compressed_by_event_id = Some(event.id.clone());
    event.quality = Some(full);
    session.compression_events.push(event);
    assert_eq!(summary_check_codes(&session).len(), 2);
    session.messages.push(session.messages[0].clone());
    assert!(summary_check_codes(&session).is_empty());
    session.messages.pop();
    session.messages[0] = human("one", "Track ONE-1 TWO-2");
    session.messages[0].compressed = true;
    session.messages[0].compressed_by_event_id = Some("changed".into());
    assert!(summary_check_codes(&session).is_empty());
}
