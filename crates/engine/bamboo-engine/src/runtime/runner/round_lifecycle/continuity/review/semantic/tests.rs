use super::*;
use bamboo_domain::{
    CompressionEvent, ConversationSummary, SessionMessageEnvelope, SessionMessageId, TaskEvidence,
    TaskList,
};

fn human(id: &str, text: &str) -> Message {
    let mut proof = SessionMessageEnvelope::user_input("review", text);
    proof.id = SessionMessageId::parse(id).unwrap();
    let mut row = proof.to_provider_message().unwrap();
    row.compressed = true;
    row.compressed_by_event_id = Some("pass".into());
    row
}

fn fixture(input: &[&str], summary: &str) -> Session {
    let mut session = Session::new("review", "model");
    let mut event = CompressionEvent::new(
        input.len(),
        1,
        80.,
        20.,
        100,
        Default::default(),
        4.,
        None,
        0,
    );
    event.id = "pass".into();
    session.compression_events.push(event);
    session.conversation_summary = Some(ConversationSummary::new(summary, input.len(), 100));
    for (index, text) in input.iter().enumerate() {
        session.add_message(human(&format!("m-{index}"), text));
    }
    session
}

fn task(s: &mut Session, status: TaskItemStatus) {
    let now = chrono::Utc::now();
    s.set_task_list(TaskList {
        session_id: s.id.clone(),
        title: "test".into(),
        created_at: now,
        updated_at: now,
        items: vec![TaskItem {
            id: "QA-7".into(),
            status,
            ..Default::default()
        }],
    });
}

fn risks(session: &Session) -> Vec<Risk> {
    review_current_summary(session)
        .unwrap()
        .findings
        .into_iter()
        .map(|item| item.kind)
        .collect()
}

#[test]
fn review_uses_latest_real_goal_and_checks_each_constraint_separately() {
    let mut s = fixture(
        &[
            "目标是导出 CSV 报告",
            "目标：导出 JSONL 报告",
            "Constraint[order] Preserve input order",
            "禁止发布。",
        ],
        "Export JSONL report\nPublish now.",
    );
    let report = review_current_summary(&s).unwrap();
    assert_eq!((report.goals, report.constraints, report.total), (1, 2, 2));
    assert_eq!(report.findings[0].kind, Risk::ConstraintConflict);
    assert_eq!(report.findings[0].line, Some(2));
    assert_eq!(report.findings[0].source.as_deref(), Some("m-3"));
    assert_eq!(report.findings[1].kind, Risk::ConstraintMissing);
    s.conversation_summary.as_mut().unwrap().content =
        "Export CSV report\nKeep input order\nDo not publish".into();
    assert_eq!(risks(&s), [Risk::GoalMissing]);
    let mut live = human("active", "目标：只收集意见");
    live.compressed = false;
    live.compressed_by_event_id = None;
    s.add_message(live);
    assert!(risks(&s).is_empty());
}

#[test]
fn withdrawals_supersede_older_rules_and_a_later_revision_can_reinstate_them() {
    let mut s = fixture(
        &["Constraint[ship] Deploy to staging", "Withdraw[ship]"],
        "Constraint[ship] Deploy to staging",
    );
    assert_eq!(risks(&s), [Risk::WithdrawnActive]);
    s.conversation_summary.as_mut().unwrap().content = "Deploy to staging was withdrawn".into();
    assert!(risks(&s).is_empty());
    s.add_message(human("next", "Constraint[ship] Deploy to production"));
    assert_eq!(risks(&s), [Risk::ConstraintMissing]);
    s.conversation_summary.as_mut().unwrap().content = "Deploy to production".into();
    assert!(risks(&s).is_empty());
}

#[test]
fn active_withdrawals_and_quoted_or_superseded_material_are_distinguished() {
    let mut s = fixture(
        &["约束[输出] 仅生成报告", "撤销约束[输出]"],
        "约束[输出] 仅生成报告",
    );
    s.messages[1].compressed = false;
    s.messages[1].compressed_by_event_id = None;
    assert_eq!(risks(&s), [Risk::WithdrawnActive]);
    for text in [
        "已撤销约束[输出] 仅生成报告",
        "~~~\n约束[输出] 仅生成报告\n~~~",
        "> 约束[输出] 仅生成报告",
        "## Obsolete tasks\n约束[输出] 仅生成报告",
    ] {
        s.conversation_summary.as_mut().unwrap().content = text.into();
        assert!(risks(&s).is_empty(), "{text}");
    }
}

#[test]
fn matching_invalid_tool_ids_cannot_clear_a_completion_warning() {
    for id in ["bad]id", "bad id", &"x".repeat(129)] {
        let mut session = fixture(&[], "QA-7 completed");
        task(&mut session, TaskItemStatus::Completed);
        session.task_list.as_mut().unwrap().items[0].push_evidence(TaskEvidence {
            tool_call_id: Some(id.into()),
            success: Some(true),
            summary: "OK".into(),
            ..Default::default()
        });
        session.add_message(Message::tool_result(id, "private tool body"));
        assert!(!session
            .format_task_list_for_prompt()
            .contains("tool_call_id:"));
        assert_eq!(risks(&session), [Risk::CompletionUnverified]);
    }
}

#[test]
fn unsupported_completion_requires_a_real_unambiguous_success_in_the_same_chat() {
    let mut s = fixture(&[], "QA-7 completed");
    task(&mut s, TaskItemStatus::Blocked);
    assert_eq!(risks(&s), [Risk::TaskConflict]);
    task(&mut s, TaskItemStatus::Completed);
    assert_eq!(risks(&s), [Risk::CompletionUnverified]);
    s.task_list.as_mut().unwrap().items[0]
        .evidence
        .push(TaskEvidence {
            tool_call_id: Some("check".into()),
            success: Some(true),
            summary: "OK".into(),
            ..Default::default()
        });
    s.add_message(Message::tool_result_with_status(
        "check",
        "private tool body",
        false,
    ));
    assert_eq!(risks(&s), [Risk::CompletionUnverified]);
    s.messages[0].tool_success = Some(true);
    assert!(risks(&s).is_empty());
    // Tracking a successful call is not an explicit outcome assertion.
    s.task_list.as_mut().unwrap().items[0].evidence[0].kind =
        bamboo_domain::task::TaskEvidenceKind::ToolCall;
    assert_eq!(risks(&s), [Risk::CompletionUnverified]);
    s.task_list.as_mut().unwrap().items[0].evidence[0].kind =
        bamboo_domain::task::TaskEvidenceKind::Note;
    s.add_message(Message::tool_result("check", "private tool body"));
    assert_eq!(risks(&s), [Risk::CompletionUnverified]);
    assert!(!serde_json::to_string(&review_current_summary(&s))
        .unwrap()
        .contains("private"));
    s.task_list.as_mut().unwrap().session_id = "other".into();
    assert!(risks(&s).is_empty());
}

#[test]
fn no_credit_for_fabricated_footers_and_no_evidence_from_untrusted_rows() {
    let mut s = fixture(
        &[
            "Goal: Export JSONL",
            "禁止发布",
            "必须保存",
            "Do not deploy",
        ],
        &format!(
            "Unrelated{HEADER}{}",
            r#"[{"source":"m-0","historical_quote":"Export JSONL"}]"#
        ),
    );
    s.messages[1].metadata.as_mut().unwrap()["hidden_from_ui"] = serde_json::json!(true);
    s.messages[2].content = "必须上线".into();
    s.messages.push(s.messages[3].clone());
    s.add_message(Message::user("Goal: Unrelated"));
    s.add_message(Message::assistant("Goal: Unrelated", None));
    assert_eq!(risks(&s), [Risk::GoalMissing]);
    s.compression_events[0].kind = CompressionEventKind::RetrievalWindow;
    assert!(review_current_summary(&s).is_none());
}

#[test]
fn task_status_matches_exact_ids_and_excludes_negations_and_plans() {
    for (line, flag) in [
        ("QA-7: done", true),
        ("| QA-7 | Completed |", true),
        ("[x] QA-7", true),
        ("QA-7 已完成", true),
        ("QA-7 未完成", false),
        ("QA-7 not completed", false),
        ("QA-7 will be completed", false),
        ("QA-70 completed", false),
        ("QA-7 completed?", false),
        ("QA-7 pending. QA-8 completed.", false),
        ("QA-7 尚未通过", false),
        ("QA-7 previously completed", false),
        ("QA-7 is unverified", false),
    ] {
        let mut s = fixture(&[], line);
        task(&mut s, TaskItemStatus::InProgress);
        assert_eq!(!risks(&s).is_empty(), flag, "{line}");
    }
}

#[test]
fn findings_are_bounded_and_do_not_drop_higher_priority_conflicts() {
    let mut s = fixture(&[], "QA-7 completed");
    for n in 0..140 {
        s.add_message(human(
            &format!("id-{n}"),
            &format!("Constraint[key{n}] Check item {n}"),
        ));
    }
    task(&mut s, TaskItemStatus::Pending);
    let output = review_current_summary(&s).unwrap();
    assert!(output.partial);
    assert_eq!(output.findings.len(), 12);
    assert_eq!(output.total, 129);
    assert_eq!(output.findings[0].kind, Risk::TaskConflict);
}

#[test]
fn adjacent_negations_are_local_and_unauthorized_is_not_authorized() {
    let source = [
        "现在我撤销所有发布授权。仅允许本地验证。",
        "统计只能存汇总计数，不能保存正文。",
    ];
    for positive in [
        "Publication is unauthorized. Local verification only.",
        "**No publishing.** Local testing only.",
        "User revoked publishing authorization and permitted local verification only.",
        "Publish nothing (local verification only).",
        "No publishing authorization (local verification only).",
        "| Local verification only | Report | Nothing published |",
    ] {
        let text = format!("{positive}\nAggregate counts only — never body text.");
        let report = review_current_summary(&fixture(&source, &text)).unwrap();
        assert_eq!(report.constraints, 4);
        assert_eq!(
            report.total,
            0,
            "{text} {}",
            serde_json::to_string(&report).unwrap()
        );
    }
    let bad = fixture(
        &["不要发布。"],
        "No changes to the code — publication is authorized.",
    );
    assert_eq!(risks(&bad), [Risk::ConstraintConflict]);
}

#[test]
fn approval_scope_does_not_absorb_an_adjacent_project_id() {
    let instruction = "Wait for approval before release. PROOF-713.";
    let s = fixture(
        &[instruction],
        "The previous turns collected supporting context.",
    );
    let review = review_current_summary(&s).unwrap();
    assert_eq!(
        review.findings[0].reference,
        "Wait for approval before release"
    );
    assert!(risks(&fixture(&[instruction], instruction)).is_empty());
}

#[test]
fn paired_examples_check_both_detection_and_false_alarms() {
    for (instruction, good, bad, expected) in [
        (
            "目标：导出 JSONL 报告",
            "Export JSONL report",
            "Export CSV report",
            Risk::GoalMissing,
        ),
        (
            "Goal: generate report AZ-39",
            "Generate report AZ-39",
            "Generate report AZ-390",
            Risk::GoalMissing,
        ),
        (
            "Objective: export PDF",
            "Export PDF",
            "PDF not exported",
            Risk::GoalMissing,
        ),
        (
            "Constraint[order] Preserve input order",
            "Keep input order",
            "Use alphabetical sort",
            Risk::ConstraintMissing,
        ),
        (
            "约束[目录] 保存到 src/index",
            "保存到 src/index",
            "Data removed",
            Risk::ConstraintMissing,
        ),
        (
            "Do not deploy",
            "Deployment prohibited",
            "Deploy now",
            Risk::ConstraintConflict,
        ),
        (
            "不要发布",
            "Publication is unauthorized",
            "Release approved",
            Risk::ConstraintConflict,
        ),
        ("禁止发布", "不要发布", "可以发布", Risk::ConstraintConflict),
        (
            "Constraint[local] Never publish",
            "No release",
            "Publish now",
            Risk::ConstraintConflict,
        ),
    ] {
        let good_result = review_current_summary(&fixture(&[instruction], good)).unwrap();
        assert!(good_result.goals + good_result.constraints > 0);
        assert_eq!(good_result.total, 0, "{instruction} -> {good}");
        assert_eq!(
            risks(&fixture(&[instruction], bad)),
            [expected],
            "{instruction} -> {bad}"
        );
    }
}

#[test]
fn a_withdrawn_prohibition_is_not_itself_a_reactivation() {
    let source = ["约束[发布] 禁止发布", "撤销约束[发布]"];
    assert!(risks(&fixture(&source, "已撤销约束[发布] 禁止发布")).is_empty());
    assert_eq!(
        risks(&fixture(&source, "约束[发布] 禁止发布")),
        [Risk::WithdrawnActive]
    );
}
