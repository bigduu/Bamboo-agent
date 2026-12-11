//! Worker-authored delivery summaries for subscribed Session runs.
pub use bamboo_domain::session::history::is_internal_handoff;
use bamboo_domain::{
    ContextBlock, ContextBlockPriority, ContextBlockStability, ContextBlockType,
    ManagedRootHandoffFormat, Message, ObserverSupervisedRootOutcome, RootFinalMessageReference,
    Session, SessionMessageContent, SessionProviderMessage, SupervisedRootOutcomeFact,
    SupervisedRootOutcomeResult, SupervisorReference,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::borrow::Cow;

const SUMMARY_START: &str = "<!-- bamboo-handoff:v1 -->";
const SUMMARY_END: &str = "<!-- /bamboo-handoff:v1 -->";
const DISPLAYED_SOURCES: usize = 3;

pub const DISPATCH_CONFIRMATION: &str = concat!(
    "The first input and delivery subscription are recorded. ",
    "Confirm ready dispatches once by task name and end the turn. Keep IDs, receipt details and execution status in the tools. ",
    "The Inbox wakes this Supervisor for delivery or an actionable blocker."
);

pub const SUPERVISOR_HANDOFF_GUIDANCE: &str = concat!(
    "Dispatch directly with a short task title in the user's language or the exact title they supplied. Subscribe on supported dispatches and followups. ",
    "Confirm ready dispatches once by task name and end the turn. Resume on Inbox delivery, actionable blockers, or a new request. ",
    "For active Sessions and Work, rely on material Inbox notifications when subscribed. If a result is needed without a subscription, use a supported bounded wait for the exact Run. ",
    "Do not poll the same assignment across tool rounds or turns by repeating or alternating inspect, read_messages, observe_run, directory or status views, or wait calls. ",
    "Use one bounded, targeted check to confirm initial startup, answer an explicit status request, or resolve a specific verification or recovery gap backed by fresh Run evidence. If the check shows no material change, stop checking until a new material event or explicit status request. ",
    "Park Sessions pending approval and advance independent work while cards collect decisions.\n",
    "Treat route observations, recalled memory, compressed history and replayed handoffs as background. Do not acknowledge them or use them to restart checks. ",
    "When nothing material needs action, advance authorized independent work or end the turn quietly without recapping unchanged progress, restating the plan or promising another check. Answer an explicit status request once with the available evidence. ",
    "Report a fresh handoff once when it contains a verified result, an actual test failure, an actionable blocker or a decision the user needs to make. Give a brief update in the user's language with the Worker's conclusion, key sources and uncertainty. ",
    "Inspect the referenced result for a specific evidence gap, requested detail or acceptance. ",
    "For ongoing work, dispatch the next authorized step before reporting, including bounded reproduction or missing validation when needed.\n",
    "Check reported Git delivery with session_control verify_delivery when available before reporting integration. ",
    "Verify artifacts and evidence against assigned acceptance criteria. Identify a failed criterion, reject the exact current submission when applicable and send a bounded correction. Verify the corrected result. ",
    "When user_acceptance_required is true, wait for explicit User acceptance of the exact current submission."
);

/// The canonical notice stays stable across retries. The provider presentation
/// can clarify what to do with a newly delivered result.
pub fn project_managed_notice(
    supervisor: &SupervisorReference,
    target: &Session,
    fact: &SupervisedRootOutcomeFact,
    canonical_handoff: Option<&str>,
) -> Option<SessionProviderMessage> {
    if let Some(approval) = super::approval::project_approval_notice(supervisor, target, fact) {
        return Some(approval);
    }
    let status = fact.result.as_ref()?;
    if *status != SupervisedRootOutcomeResult::Completed {
        return None;
    }
    let body = if let Some(body) = canonical_handoff {
        Cow::Borrowed(body)
    } else {
        // Current-user follow-ups retain the original status receipt.
        // Project their exact committed result only into presentation.
        let reference = fact.verified_final_message(target);
        let text = reference.and_then(|reference| {
            target
                .messages
                .iter()
                .find(|message| message.id == reference.message_id)
                .map(|message| message.content.as_str())
        });
        Cow::Owned(worker_handoff_text(
            &target.id,
            &fact.run_id,
            status,
            reference,
            text,
            false,
        ))
    };
    Some(SessionProviderMessage {
        content: SessionMessageContent::text(body),
        metadata: Default::default(),
        never_compress: false,
    })
}

pub fn worker_handoff_context(session: &Session, run_id: Option<&str>) -> Option<ContextBlock> {
    let run_id = run_id?;
    let outcomes = session
        .runtime_metadata
        .as_ref()?
        .supervised_root_outcomes
        .as_ref()?;
    let fact = outcomes.facts.last()?;
    if fact.run_id != run_id || fact.result.is_some() {
        return None;
    }
    let summarize = outcomes
        .material_inputs(fact)
        .any(|input| fact.handoff_format(input) != Some(ManagedRootHandoffFormat::Excerpt));
    let report_git = fact
        .inputs
        .iter()
        .any(|input| input.supervisor_origin.is_some());
    if !summarize && !report_git {
        return None;
    }
    let git_guidance = super::git_delivery::WORKER_GIT_DELIVERY_GUIDANCE;
    let (title, body) = if summarize {
        let mut body = format!(
            concat!(
                "Start your final answer for this assignment with one short summary in the user's language. ",
                "Copy the marker lines and four labels exactly. Fill each field on one line. ",
                "Give a recognizable task name, actual conclusion, one to three key repo-relative source locations, and the most important risk or unverified boundary. ",
                "Keep the name under 50 characters, the conclusion under 180, and the risk under 110. ",
                "Put the most useful source locations first, with positive line numbers. Separate backticked locations by commas. Write n/a if no source location applies. ",
                "Put the detailed evidence after the closing marker.\n\n",
                "{start}\n- **Task** short assignment name\n- **Conclusion** one or two sentences\n",
                "- **Evidence** `src/file.rs:42`, `src/other.rs:17`\n- **Risk** one material risk or remaining uncertainty\n{end}"
            ),
            start = SUMMARY_START,
            end = SUMMARY_END,
        );
        if report_git {
            body.push_str("\n\n");
            body.push_str(git_guidance);
        }
        ("Managed Session Delivery Summary", body)
    } else {
        ("Managed Git Delivery", git_guidance.to_owned())
    };
    Some(ContextBlock::new(
        ContextBlockType::RootOrchestration,
        ContextBlockPriority::High,
        ContextBlockStability::RoundDynamic,
        title,
        body,
    ))
}

#[derive(Deserialize, Serialize)]
struct WorkerSummary {
    task: String,
    conclusion: String,
    evidence: Vec<String>,
    risk: String,
}

impl WorkerSummary {
    fn parse(text: &str) -> Option<Self> {
        let mut lines = text.lines().map(str::trim).filter(|line| !line.is_empty());
        lines.by_ref().find(|line| *line == SUMMARY_START)?;
        let summary = Self {
            task: field(lines.next()?, "- **Task** ", 200)?.to_owned(),
            conclusion: field(lines.next()?, "- **Conclusion** ", 720)?.to_owned(),
            evidence: source_locations(field(lines.next()?, "- **Evidence** ", 750)?)?
                .into_iter()
                .map(str::to_owned)
                .collect(),
            risk: field(lines.next()?, "- **Risk** ", 480)?.to_owned(),
        };
        if lines.next()? != SUMMARY_END
            || lines.any(|line| matches!(line, SUMMARY_START | SUMMARY_END))
        {
            return None;
        }
        Some(summary)
    }

    fn delivery_update(self) -> String {
        use std::fmt::Write;

        let mut text = format!(
            "**{}**\n\nWorker report\n\n> {}",
            self.task, self.conclusion
        );
        if !self.evidence.is_empty() {
            let _ = write!(text, "\n\n`{}`", self.evidence.join("`, `"));
        }
        if self.risk != "n/a" {
            let _ = write!(text, "\n\n{}", self.risk);
        }
        text
    }
}

pub struct CompletedDeliveryUpdate {
    pub target_session_id: String,
    pub run_id: String,
    pub report: String,
}

/// Render only the Worker report attached to a newly admitted completion.
/// Historical excerpt and summary notices already carry the bounded report in
/// the stored projection. The Inbox envelope, independently of that text,
/// identifies the recipient and exact completion.
pub fn completed_delivery_update(
    message: &Message,
    supervisor_id: &str,
) -> Option<CompletedDeliveryUpdate> {
    if !is_internal_handoff(message) {
        return None;
    }
    let marker = &message.metadata.as_ref()?["session_message"];
    let body = &marker["body"];
    if marker["target_session_id"].as_str() != Some(supervisor_id)
        || body["instruction"] != "supervised_root_outcome_v1"
        || body["data"]["status"] != "completed"
    {
        return None;
    }

    let report = message
        .content
        .strip_prefix("# Managed Session handoff\n")
        .and_then(|notice| {
            notice.lines().find_map(|line| {
                if let Some(summary) = line.strip_prefix("- Worker summary: ") {
                    return serde_json::from_str::<WorkerSummary>(summary)
                        .ok()
                        .map(WorkerSummary::delivery_update);
                }
                let excerpt = line
                    .strip_prefix("- Worker report text: ")
                    .or_else(|| line.strip_prefix("- Worker report excerpt: "))?;
                serde_json::from_str::<String>(excerpt)
                    .ok()
                    .filter(|text| !text.trim().is_empty())
                    .map(|report| format!("Worker report\n\n> {report}"))
            })
        });
    Some(CompletedDeliveryUpdate {
        target_session_id: body["data"]["target_session_id"].as_str()?.to_owned(),
        run_id: body["data"]["run_id"].as_str()?.to_owned(),
        report: report.unwrap_or_else(|| "Worker run completed. Its report is unavailable.".into()),
    })
}

fn field<'a>(line: &'a str, label: &str, limit: usize) -> Option<&'a str> {
    let value = line.strip_prefix(label)?.trim();
    (!value.is_empty()
        && value.len() <= limit
        && !value
            .chars()
            .any(|ch| ch.is_control() || matches!(ch, '\u{2028}' | '\u{2029}')))
    .then_some(value)
}

/// Read the published `Evidence` contract rather than a narrower one.
///
/// The guidance Workers receive allows `n/a` when no location applies and one
/// to three locations. It does not forbid an explanation after `n/a`, so a
/// rejected field here would discard a report the Worker wrote correctly.
fn source_locations(mut text: &str) -> Option<Vec<&str>> {
    let mut locations = Vec::new();
    if text.trim_start_matches('`').trim_start().starts_with("n/a") {
        return Some(locations);
    }
    loop {
        let (location, rest) = text.strip_prefix('`')?.split_once('`')?;
        if !valid_location(location) {
            return None;
        }
        // Extra locations are truncated, never grounds for discarding the
        // whole block: the conclusion and risk are still the report.
        if locations.len() < DISPLAYED_SOURCES {
            locations.push(location);
        }
        let rest = rest.trim();
        if rest.is_empty() {
            return Some(locations);
        }
        text = rest.strip_prefix(',')?.trim_start();
    }
}

/// A cited source may be repository-relative, absolute, home-relative or a
/// Windows drive path. Only structural escapes are rejected.
fn valid_source_path(path: &str) -> bool {
    let path = match path.as_bytes() {
        [drive, b':', ..] if drive.is_ascii_alphabetic() => &path[2..],
        _ => path,
    };
    if path.len() > 240 || path.contains(':') {
        return false;
    }
    let relative = path.trim_start_matches(['/', '\\']);
    let relative = relative.strip_prefix("~/").unwrap_or(relative);
    !relative.is_empty()
        && relative
            .split(['/', '\\'])
            .all(|part| !matches!(part, "" | "." | ".."))
}

fn valid_location(location: &str) -> bool {
    let Some((path, line)) = location.rsplit_once(':') else {
        return false;
    };
    let (first, last) = line.split_once(['-', '–']).unwrap_or((line, line));
    valid_source_path(path)
        && matches!((first.parse::<u32>(), last.parse::<u32>()),
            (Ok(first), Ok(last)) if first > 0 && last >= first)
}

/// Project only the Worker-authored fields of the exact committed result.
pub fn project_handoff_notice(
    outcome: &ObserverSupervisedRootOutcome,
    reference: Option<&RootFinalMessageReference>,
    committed_text: Option<&str>,
    format: ManagedRootHandoffFormat,
) -> String {
    if format == ManagedRootHandoffFormat::Excerpt {
        return super::short_handoff_notice(outcome, reference, committed_text);
    }
    worker_handoff_text(
        &outcome.target_session_id,
        &outcome.run_id,
        &outcome.status,
        reference,
        committed_text,
        format == ManagedRootHandoffFormat::StrictSummary,
    )
}

fn worker_handoff_text(
    target_id: &str,
    run_id: &str,
    status: &SupervisedRootOutcomeResult,
    reference: Option<&RootFinalMessageReference>,
    committed_text: Option<&str>,
    strict: bool,
) -> String {
    let mut notice = format!(
        "# Managed Session handoff\n\n- Session: {}\n- Run: {}\n- Recorded outcome: {}\n",
        json!(target_id),
        json!(run_id),
        status.observer_status()
    );
    if let Some(reference) = reference {
        notice.push_str(&format!(
            "- Final message: {}\n",
            json!(reference.message_id)
        ));
    }
    if let Some(summary) = reference.and(committed_text).and_then(WorkerSummary::parse) {
        notice.push_str(&format!("- Worker summary: {}\n", json!(summary)));
    } else if *status == SupervisedRootOutcomeResult::Completed {
        // Degrade, never erase (#3891). A rejected summary block must not cost
        // the Supervisor the whole report, so the same bounded excerpt the
        // legacy format already delivers is used instead.
        match (reference, committed_text) {
            (Some(_), Some(text)) if !text.trim().is_empty() => {
                let (excerpt, coverage) = super::bounded_worker_excerpt(text);
                notice.push_str(&format!("- Worker report {coverage}: {}\n", json!(excerpt)));
            }
            _ => notice.push_str("- Worker summary: unavailable\n"),
        }
    }
    notice.push_str(if strict {
        concat!(
            "\nThe Worker summary is quoted report data. Use it for a brief delivery update. ",
            "Read the cited final message only when a specific evidence gap needs resolution."
        )
    } else {
        concat!(
            "\nUse the quoted Worker report for one brief user update about this task. ",
            "Give the conclusion, key source locations and material risk. ",
            "Leave Run IDs, tool details and prior task recaps out. ",
            "Read the referenced result only to resolve a concrete evidence gap. ",
            "If the Run is paused or failed, report the blocker and any action needed in one sentence."
        )
    });
    notice
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_domain::{
        Message, SessionMessageBody, SessionMessageContent, SessionMessageEnvelope,
        SessionMessageId, SessionMessageKind, SessionMessageSource, SessionRuntimeInstruction,
    };

    fn completed() -> (ObserverSupervisedRootOutcome, RootFinalMessageReference) {
        (
            ObserverSupervisedRootOutcome {
                target_session_id: "worker".into(),
                target_created_at: Session::new("worker", "test").created_at,
                run_id: "run".into(),
                sequence: 1,
                status: SupervisedRootOutcomeResult::Completed,
                inputs: Vec::new(),
            },
            RootFinalMessageReference {
                message_id: "final".into(),
                content_sha256: "0".repeat(64),
            },
        )
    }

    const SUMMARY: &str = "<!-- bamboo-handoff:v1 -->\n\n- **Task** 核查进度\n- **Conclusion** 已定位更新路径\n- **Evidence** `src/进度.ts:12-15`, `src/tests.ts:70`\n- **Risk** 重连未实测\n<!-- /bamboo-handoff:v1 -->";

    #[test]
    fn supervisor_delivery_projection_contains_the_result_without_repeating_role_guidance() {
        let mut target = Session::new("worker", "test");
        let message = Message::assistant(SUMMARY, None);
        let reference = RootFinalMessageReference::capture(&message).unwrap();
        target.add_message(message);
        let fact = SupervisedRootOutcomeFact {
            sequence: 2,
            activation_id: "worker-activation".into(),
            attempt: 1,
            lease_epoch: 1,
            lease_owner_sha256: "0".repeat(64),
            run_id: "run".into(),
            conversation_reset_sha256: None,
            resumed_from: Some(1),
            inputs: Vec::new(),
            questions: Vec::new(),
            result: Some(SupervisedRootOutcomeResult::Completed),
            final_message: Some(reference.clone()),
        };
        let supervisor = SupervisorReference {
            session_id: "supervisor".into(),
            incarnation_id: "1b6b8356-52fd-4c4c-84d6-58faf97cb5fc".parse().unwrap(),
        };
        let (outcome, _) = completed();
        let canonical = project_handoff_notice(
            &outcome,
            Some(&reference),
            Some(SUMMARY),
            ManagedRootHandoffFormat::WorkerSummary,
        );
        for canonical_handoff in [Some(canonical.as_str()), None] {
            let notice = project_managed_notice(&supervisor, &target, &fact, canonical_handoff)
                .expect("completed managed handoff");
            assert_eq!(notice.content.text, canonical);
        }
        assert!(canonical.contains("Recorded outcome: completed"));
        assert!(canonical.contains(&reference.message_id));
        assert!(canonical.contains("重连未实测"));
    }

    #[test]
    fn projects_the_complete_summary_even_when_it_follows_long_details() {
        let (outcome, reference) = completed();
        let text = format!("{}\n{SUMMARY}\nLong execution evidence", "细节".repeat(500));
        let notice = project_handoff_notice(
            &outcome,
            Some(&reference),
            Some(&text),
            ManagedRootHandoffFormat::WorkerSummary,
        );
        assert!(notice.contains("已定位更新路径"));
        assert!(notice.contains("src/进度.ts:12-15"));
        assert!(notice.contains("src/tests.ts:70"));
        assert!(notice.contains("重连未实测"));
        assert!(notice.contains("\"final\""));
        assert!(!notice.contains("细节"));
        assert!(!notice.contains("Long execution evidence"));
    }

    /// A notice carries either the complete report text or its bounded excerpt.
    fn carries_report(notice: &str) -> bool {
        notice.contains("- Worker report text: ") || notice.contains("- Worker report excerpt: ")
    }

    #[test]
    fn absent_or_invalid_summary_keeps_the_status_and_the_report_text() {
        let (outcome, reference) = completed();
        for text in [
            "private detailed report".to_owned(),
            SUMMARY.replace("src/tests.ts:70", "../tests.ts:0"),
            SUMMARY.replace("重连未实测", &"风险".repeat(200)),
            format!("{SUMMARY}\n{SUMMARY}"),
        ] {
            let notice = project_handoff_notice(
                &outcome,
                Some(&reference),
                Some(&text),
                ManagedRootHandoffFormat::WorkerSummary,
            );
            // Degrade, never erase (#3891): a rejected summary still delivers
            // the bounded report instead of the erasing marker.
            assert!(!notice.contains("- Worker summary: unavailable"));
            assert!(carries_report(&notice), "{notice}");
            assert!(notice.contains("- Recorded outcome: completed"));
            assert!(notice.contains("\"final\""));
        }
        let unavailable = project_handoff_notice(
            &outcome,
            None,
            Some(SUMMARY),
            ManagedRootHandoffFormat::WorkerSummary,
        );
        assert!(unavailable.contains("- Worker summary: unavailable"));
        let legacy = project_handoff_notice(
            &outcome,
            Some(&reference),
            Some("Old result"),
            ManagedRootHandoffFormat::Excerpt,
        );
        assert!(legacy.contains("- Worker report text: \"Old result\""));
    }

    /// #3891: the report must survive on every format that projects a summary,
    /// and the delivered text stays bounded.
    #[test]
    fn rejected_summary_delivers_bounded_report_text_on_every_format() {
        let (outcome, reference) = completed();
        let report = "`sudo -n` failed and JAVA_HOME now dangles";
        for text in [
            SUMMARY.replace("src/tests.ts:70", "../tests.ts:0"),
            report.to_owned(),
            SUMMARY.replace("重连未实测", &"风险".repeat(300)),
        ] {
            for format in [
                ManagedRootHandoffFormat::WorkerSummary,
                ManagedRootHandoffFormat::StrictSummary,
                ManagedRootHandoffFormat::PresentationSummary,
            ] {
                let notice =
                    project_handoff_notice(&outcome, Some(&reference), Some(&text), format);
                assert!(
                    !notice.contains("- Worker summary: unavailable"),
                    "{format:?}: {notice}"
                );
                assert!(carries_report(&notice), "{format:?}: {notice}");
            }
        }

        let verbatim = project_handoff_notice(
            &outcome,
            Some(&reference),
            Some(report),
            ManagedRootHandoffFormat::PresentationSummary,
        );
        assert!(verbatim.contains(report), "{verbatim}");

        let bounded = project_handoff_notice(
            &outcome,
            Some(&reference),
            Some(&"长".repeat(2000)),
            ManagedRootHandoffFormat::PresentationSummary,
        );
        assert!(bounded.contains("- Worker report excerpt: "), "{bounded}");
        assert!(bounded.len() < 2_000, "{}", bounded.len());
    }

    #[test]
    fn evidence_accepts_absolute_home_relative_and_explained_absence() {
        let (outcome, reference) = completed();
        for evidence in [
            "`/Users/example/Work/repo/src/a.ts:12`, `~/repo/src/b.rs:7-9`",
            "`n/a`",
            "n/a (documentation only)",
        ] {
            let text = SUMMARY.replace("`src/进度.ts:12-15`, `src/tests.ts:70`", evidence);
            let notice = project_handoff_notice(
                &outcome,
                Some(&reference),
                Some(&text),
                ManagedRootHandoffFormat::StrictSummary,
            );
            assert!(
                notice.contains("- Worker summary: "),
                "{evidence}: {notice}"
            );
            assert!(notice.contains("已定位更新路径"), "{evidence}: {notice}");
        }

        // A structurally escaping location and a zero line stay rejected.
        for invalid in ["../tests.ts:0", "src/tests.ts:0-4"] {
            let text = SUMMARY.replace("src/tests.ts:70", invalid);
            let notice = project_handoff_notice(
                &outcome,
                Some(&reference),
                Some(&text),
                ManagedRootHandoffFormat::StrictSummary,
            );
            assert!(
                !notice.contains("- Worker summary: "),
                "{invalid}: {notice}"
            );
        }
    }

    #[test]
    fn extra_source_locations_preserve_the_conclusion_risk_and_key_evidence() {
        let (outcome, reference) = completed();
        let text = SUMMARY.replace(
            "`src/tests.ts:70`",
            "`src/tests.ts:70`, `src/third.rs:5`, `src/fourth.rs:7`, `src/fifth.rs:9`",
        );
        let notice = project_handoff_notice(
            &outcome,
            Some(&reference),
            Some(&text),
            ManagedRootHandoffFormat::WorkerSummary,
        );
        for retained in [
            "已定位更新路径",
            "重连未实测",
            "src/进度.ts:12-15",
            "src/tests.ts:70",
            "src/third.rs:5",
        ] {
            assert!(notice.contains(retained), "{notice}");
        }
        assert!(!notice.contains("src/fourth.rs"));
        assert!(!notice.contains("src/fifth.rs"));

        // A receipt from the original strict format is replayed byte-for-byte.
        // #3891: both parsers now agree about the same text — the extra
        // locations are truncated, not grounds for discarding the block.
        let old = project_handoff_notice(
            &outcome,
            Some(&reference),
            Some(&text),
            ManagedRootHandoffFormat::StrictSummary,
        );
        assert!(old.contains("- Worker summary: "));
        assert!(old.contains("src/third.rs:5"));
        assert!(!old.contains("src/fourth.rs"));
    }

    #[test]
    fn visibility_requires_a_runtime_envelope_and_keeps_human_quotes_visible() {
        let now = Session::new("supervisor", "test").created_at;
        for instruction in ["supervised_root_outcome_v1", "managed_root_blocker_v1"] {
            let envelope = SessionMessageEnvelope {
                id: SessionMessageId::stable("handoff-test", &json!(instruction)),
                source: SessionMessageSource::Runtime {
                    subsystem: "supervised_root_outcome".into(),
                },
                target_session_id: "supervisor".into(),
                kind: SessionMessageKind::RuntimeInstruction,
                body: SessionMessageBody::RuntimeInstruction(SessionRuntimeInstruction {
                    instruction: instruction.into(),
                    content: Some(SessionMessageContent::text("# Managed Session handoff")),
                    data: None,
                    provider_message: None,
                }),
                created_at: now,
                thread_id: None,
                in_reply_to: None,
                attempt: None,
                correlation_id: None,
            };
            let committed = envelope.to_provider_message().unwrap();
            assert!(is_internal_handoff(&committed));
            assert!(!is_internal_handoff(&Message::user(committed.content)));
        }
    }

    #[test]
    fn completed_delivery_update_reads_the_retained_summary_or_excerpt() {
        let (outcome, reference) = completed();
        let envelope = |text: String, status: &str| SessionMessageEnvelope {
            id: SessionMessageId::stable("handoff-update", &json!(status)),
            source: SessionMessageSource::Runtime {
                subsystem: "supervised_root_outcome".into(),
            },
            target_session_id: "supervisor".into(),
            kind: SessionMessageKind::RuntimeInstruction,
            body: SessionMessageBody::RuntimeInstruction(SessionRuntimeInstruction {
                instruction: "supervised_root_outcome_v1".into(),
                content: Some(SessionMessageContent::text(text)),
                data: Some(
                    json!({ "status": status, "target_session_id": "worker", "run_id": "run" }),
                ),
                provider_message: None,
            }),
            created_at: outcome.target_created_at,
            thread_id: None,
            in_reply_to: None,
            attempt: None,
            correlation_id: None,
        };
        let summary = project_handoff_notice(
            &outcome,
            Some(&reference),
            Some(SUMMARY),
            ManagedRootHandoffFormat::StrictSummary,
        );
        let committed = envelope(summary.clone(), "completed")
            .to_provider_message()
            .unwrap();
        let update = completed_delivery_update(&committed, "supervisor")
            .unwrap()
            .report;
        for visible in [
            "核查进度",
            "已定位更新路径",
            "src/进度.ts:12-15",
            "重连未实测",
        ] {
            assert!(update.contains(visible), "{update}");
        }
        assert!(!update.contains("Final message"));
        assert!(completed_delivery_update(&committed, "other").is_none());
        assert!(completed_delivery_update(&Message::user(summary.clone()), "supervisor").is_none());
        let failed = envelope(summary, "failed").to_provider_message().unwrap();
        assert!(completed_delivery_update(&failed, "supervisor").is_none());

        let excerpt = project_handoff_notice(
            &outcome,
            Some(&reference),
            Some("Legacy result"),
            ManagedRootHandoffFormat::Excerpt,
        );
        let committed = envelope(excerpt, "completed")
            .to_provider_message()
            .unwrap();
        assert_eq!(
            completed_delivery_update(&committed, "supervisor")
                .unwrap()
                .report,
            "Worker report\n\n> Legacy result"
        );

        // #3891: a rejected summary still reaches the Inbox update as bounded
        // report text instead of the erasing placeholder.
        let degraded = project_handoff_notice(
            &outcome,
            Some(&reference),
            Some("`sudo -n` failed and JAVA_HOME now dangles"),
            ManagedRootHandoffFormat::PresentationSummary,
        );
        let committed = envelope(degraded, "completed")
            .to_provider_message()
            .unwrap();
        let report = completed_delivery_update(&committed, "supervisor")
            .unwrap()
            .report;
        assert!(report.contains("sudo -n"), "{report}");
    }
}
