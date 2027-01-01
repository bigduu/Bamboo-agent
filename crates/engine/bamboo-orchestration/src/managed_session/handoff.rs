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

pub const VERIFICATION_ORIGIN: &str = "host_goal_verification";
const VERIFIED_GOAL: &str = "verified_goal_result_v1";

/// Presentation only. The canonical Inbox identity stays unchanged on retry.
/// The final reference authenticates the complete report, never an excerpt.
fn verified_result(
    target: &Session,
    fact: &SupervisedRootOutcomeFact,
) -> Option<serde_json::Value> {
    let reference = fact.verified_final_message(target)?;
    let message = target
        .messages
        .iter()
        .find(|m| m.id == reference.message_id)?;
    if message.metadata_value("tool_origin")?.as_str()? != VERIFICATION_ORIGIN
        || message.content.len() > 4096
    {
        return None;
    }
    serde_json::from_str(&message.content).ok()
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct VerifiedGoal {
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    held_results: std::collections::BTreeMap<String, String>,
    host_verified_tasks: usize,
    target_results: std::collections::BTreeMap<String, String>,
}

impl VerifiedGoal {
    fn summary(body: &serde_json::Value) -> Option<String> {
        let final_ref = &body["data"]["final_message"];
        let payload = body["provider_message"]["metadata"].get(VERIFIED_GOAL)?;
        let goal: Self = serde_json::from_value(payload.clone()).ok()?;
        let count = goal.target_results.len();
        if (count == 0 && goal.held_results.is_empty())
            || count > goal.host_verified_tasks
            || goal
                .host_verified_tasks
                .checked_add(goal.held_results.len())?
                > bamboo_domain::GoalTaskSource::MAX_TASKS
            || goal
                .held_results
                .keys()
                .any(|id| goal.target_results.contains_key(id))
        {
            return None;
        }
        let canonical = serde_json::to_string(&goal).ok()?;
        if canonical.len() > 4096 {
            return None;
        }
        let mut retained = Message::assistant(canonical, None);
        retained.id = final_ref["message_id"].as_str()?.into();
        if json!(RootFinalMessageReference::capture(&retained)?) != *final_ref {
            return None;
        }
        // Structured scalar results only. Preserve the quoted delivery path
        // for prose, markdown and multi-line or instruction-like values.
        let scalar = |s: &str| {
            !s.is_empty()
                && s.len() <= 128
                && s.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-.".contains(&b))
        };
        // A held target is an observed value, never a successful acceptance.
        goal.target_results
            .into_iter()
            .map(|entry| ("PASS", entry))
            .chain(goal.held_results.into_iter().map(|entry| ("HOLD", entry)))
            .map(|(decision, (id, value))| {
                (scalar(&id) && scalar(&value)).then(|| format!("{decision} {id}={value}"))
            })
            .collect::<Option<Vec<_>>>()
            .map(|lines| lines.join("\n"))
    }
}

const SUMMARY_START: &str = "<!-- bamboo-handoff:v1 -->";
const SUMMARY_END: &str = "<!-- /bamboo-handoff:v1 -->";
const DISPLAYED_SOURCES: usize = 3;
const UNAVAILABLE: &str = "- Worker summary: unavailable";

pub const DISPATCH_CONFIRMATION: &str = concat!(
    "The first input and delivery subscription are recorded. ",
    "Confirm ready dispatches once by task name and end the turn. Keep IDs, receipt details and execution status in the tools. ",
    "The Inbox wakes this Supervisor for delivery or an actionable blocker."
);

pub const SUPERVISOR_HANDOFF_GUIDANCE: &str = concat!(
    "Dispatch directly with a short task title in the user's language or the exact title they supplied. Subscribe on supported dispatches and followups. ",
    "For a requested end result, set follow_progress=true on work_update or work_dispatch that readies or starts a Ticket. Omit it when asked only to start, draft, or return immediately. ",
    "After dispatching all authorized independent work, confirm ready dispatches once by task name and end the turn. Resume on Inbox delivery, material Ticket changes, actionable blockers, or a new request. ",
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
    // Historical summary receipts participate in the Inbox delivery digest.
    // Recover a rejected summary only in the presentation, using the same
    // verified message lookup as current-user follow-ups.
    let body = if let Some(body) =
        canonical_handoff.filter(|body| !body.lines().any(|line| line == UNAVAILABLE))
    {
        Cow::Borrowed(body)
    } else {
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
            ManagedRootHandoffFormat::PresentationSummary,
        ))
    };
    let mut metadata = serde_json::Map::new();
    if let Some(result) = verified_result(target, fact) {
        metadata.insert(VERIFIED_GOAL.into(), result);
    }
    Some(SessionProviderMessage {
        content: SessionMessageContent::text(body),
        metadata,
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
        if super::goal::active(session) {
            if session.task_list.is_none() {
                body.push_str(concat!(
                    "\n\nFor a self-contained read-only computation, if Task.dispatch is available, use it now. Send just ONE Task call with ",
                    r#"{"dispatch":{"mode":"ready","rework":[{"id":"step_id","message":"specific correction"}]},"tasks":[...]}."#,
                    " Give every Worker one pending step with id, self-contained content (input, rule, exact reply format), and dependsOn IDs. ",
                    "The Host launches a distinct SubAgent per step, waits, sends each specified correction to its original Worker after the first receipt, then attaches the latest direct prerequisite results automatically. ",
                    "Omit rework when unnecessary. Do not put corrections in initial instructions or create extra steps for them. Do not launch separately. ",
                    "Only use this when provisional results may flow downstream before your review. For writes or prior approval use manual delegation."
                ));
            }
            body.push_str("\n\nReview actual receipts before accepting any steps. For Host dispatch, inspect all results, correct mistakes on the original Workers, then mark verified steps together in one Task update and report. If execution stops early, resume manually from existing receipts. Never repeat an admitted launch. For manual dispatch send ready assignments together. The Host waits for this batch automatically.");
        }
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
    fn parse(text: &str, format: ManagedRootHandoffFormat) -> Result<Self, &'static str> {
        let mut lines = text.lines().filter_map(bamboo_domain::trim_nonempty);
        lines
            .by_ref()
            .find(|line| *line == SUMMARY_START)
            .ok_or("start")?;
        let mut read = |label, limit| lines.next().and_then(|line| field(line, label, limit));
        let summary = Self {
            task: read("- **Task** ", 200).ok_or("task")?.to_owned(),
            conclusion: read("- **Conclusion** ", 720)
                .ok_or("conclusion")?
                .to_owned(),
            evidence: read("- **Evidence** ", 750)
                .and_then(|line| source_locations(line, format))
                .ok_or("evidence")?
                .into_iter()
                .map(str::to_owned)
                .collect(),
            risk: read("- **Risk** ", 480).ok_or("risk")?.to_owned(),
        };
        if lines.next() != Some(SUMMARY_END)
            || lines.any(|line| matches!(line, SUMMARY_START | SUMMARY_END))
        {
            return Err("end");
        }
        Ok(summary)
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
    pub source_id: String,
    pub target_session_id: String,
    pub run_id: String,
    pub report: String,
    pub verified_goal: bool,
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

    let verified = VerifiedGoal::summary(body);
    let verified_goal = verified.is_some();
    let report = verified.or_else(|| {
        message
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
            })
    });
    let target_session_id = body["data"]["target_session_id"].as_str()?;
    let run_id = body["data"]["run_id"].as_str()?;
    let report = report.unwrap_or_else(|| {
        let mut text = format!(
            "Worker run completed. Its report is unavailable.\n\nSession {} · Run {}",
            json!(target_session_id),
            json!(run_id)
        );
        if let Some(id) = body["data"]["final_message"]["message_id"].as_str() {
            text.push_str(&format!(" · Final message {}", json!(id)));
        }
        text
    });
    Some(CompletedDeliveryUpdate {
        source_id: message.id.clone(),
        verified_goal,
        target_session_id: target_session_id.to_owned(),
        run_id: run_id.to_owned(),
        report,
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

// Preserve both historical parsers exactly for canonical Inbox retries.
// The presentation can handle additional evidence forms and trim long lists.
fn source_locations(mut text: &str, format: ManagedRootHandoffFormat) -> Option<Vec<&str>> {
    let presentation = format == ManagedRootHandoffFormat::PresentationSummary;
    let mut locations = Vec::new();
    if text == "n/a" || (presentation && explained_absence(text)) {
        return Some(locations);
    }
    loop {
        let (location, rest) = text.strip_prefix('`')?.split_once('`')?;
        if !valid_location(location, presentation)
            || (format == ManagedRootHandoffFormat::StrictSummary
                && locations.len() == DISPLAYED_SOURCES)
        {
            return None;
        }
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

fn explained_absence(text: &str) -> bool {
    text.strip_prefix("`n/a`")
        .or_else(|| text.strip_prefix("n/a"))
        .is_some_and(|suffix| {
            suffix.is_empty()
                || suffix.starts_with(char::is_whitespace)
                || suffix.starts_with(['(', '（', ':', '：', '—', '-'])
        })
}

fn valid_location(location: &str, presentation: bool) -> bool {
    let Some((path, line)) = location.rsplit_once(':') else {
        return false;
    };
    if path.len() > 240 {
        return false;
    }
    let path = if presentation {
        match path.as_bytes() {
            [drive, b':', b'/' | b'\\', ..] if drive.is_ascii_alphabetic() => &path[3..],
            _ => path.strip_prefix(['/', '\\']).unwrap_or(path),
        }
    } else {
        path
    };
    let (first, last) = line.split_once(['-', '–']).unwrap_or((line, line));
    !path.contains(':')
        && path
            .split(['/', '\\'])
            .all(|part| !matches!(part, "" | "." | ".."))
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
        format,
    )
}

fn worker_handoff_text(
    target_id: &str,
    run_id: &str,
    status: &SupervisedRootOutcomeResult,
    reference: Option<&RootFinalMessageReference>,
    committed_text: Option<&str>,
    format: ManagedRootHandoffFormat,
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
    let report = reference.and(committed_text);
    let parsed = report.map(|text| WorkerSummary::parse(text, format));
    if let Some(Ok(summary)) = parsed {
        notice.push_str(&format!("- Worker summary: {}\n", json!(summary)));
    } else if *status == SupervisedRootOutcomeResult::Completed {
        if let Some(Err(field)) = parsed {
            tracing::debug!(field, ?format, "Worker handoff summary rejected");
        }
        if let Some(text) = report.filter(|text| {
            format == ManagedRootHandoffFormat::PresentationSummary && !text.trim().is_empty()
        }) {
            let (excerpt, coverage) = super::bounded_worker_excerpt(text);
            notice.push_str(&format!("- Worker report {coverage}: {}\n", json!(excerpt)));
        } else {
            notice.push_str(UNAVAILABLE);
            notice.push('\n');
        }
    }
    notice.push_str(if format == ManagedRootHandoffFormat::StrictSummary {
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
        SessionMessageId, SessionRuntimeInstruction,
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

    fn completed_target(text: &str) -> (Session, SupervisedRootOutcomeFact, SupervisorReference) {
        let mut target = Session::new("worker", "test");
        let mut message = Message::assistant(text, None);
        message.id = "final".into();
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
            child_wait: None,
            final_message: Some(reference),
        };
        let supervisor = SupervisorReference {
            session_id: "supervisor".into(),
            incarnation_id: "1b6b8356-52fd-4c4c-84d6-58faf97cb5fc".parse().unwrap(),
        };
        (target, fact, supervisor)
    }

    #[test]
    fn only_the_host_final_bound_to_this_receipt_can_render_a_goal() {
        let text =
            json!({"host_verified_tasks":10,"target_results":{"A":"-7","B":"0"}}).to_string();
        let (mut target, fact, supervisor) = completed_target(&text);
        let project = |target: &Session| {
            let presented = project_managed_notice(&supervisor, target, &fact, None).unwrap();
            json!({"provider_message":presented,"data":{"final_message":fact.final_message}})
        };
        // Quoted identical JSON from a model has no Host provenance.
        assert!(VerifiedGoal::summary(&project(&target)).is_none());
        target.messages[0].metadata = Some(json!({"tool_origin":VERIFICATION_ORIGIN}));
        let mut body = project(&target);
        assert_eq!(
            VerifiedGoal::summary(&body).as_deref(),
            Some("PASS A=-7\nPASS B=0")
        );
        body["provider_message"]["metadata"][VERIFIED_GOAL]["target_results"]["A"] = json!("9");
        assert!(VerifiedGoal::summary(&body).is_none());
        target.messages[0].content.push('!');
        assert!(VerifiedGoal::summary(&project(&target)).is_none());
    }

    #[test]
    fn bound_holds_preserve_the_decision_and_cannot_be_relabelled() {
        let render = |verified: usize, pass: serde_json::Value, hold: serde_json::Value| {
            let wire =
                json!({"held_results":hold,"host_verified_tasks":verified,"target_results":pass})
                    .to_string();
            let (mut target, fact, supervisor) = completed_target(&wire);
            let project = |root: &Session| {
                let notice = project_managed_notice(&supervisor, root, &fact, None).unwrap();
                json!({"provider_message":notice,"data":{"final_message":fact.final_message}})
            };
            assert!(VerifiedGoal::summary(&project(&target)).is_none());
            target.messages[0].metadata = Some(json!({"tool_origin":VERIFICATION_ORIGIN}));
            let mut body = project(&target);
            let summary = VerifiedGoal::summary(&body);
            body["provider_message"]["metadata"][VERIFIED_GOAL]["held_results"] =
                json!({"B":"999"});
            assert!(VerifiedGoal::summary(&body).is_none());
            summary
        };
        assert_eq!(
            render(0, json!({}), json!({"B":"417"})).as_deref(),
            Some("HOLD B=417")
        );
        assert_eq!(
            render(1, json!({"A":"25"}), json!({"B":"417"})).as_deref(),
            Some("PASS A=25\nHOLD B=417")
        );
        assert!(render(2, json!({"B":"25"}), json!({"B":"417"})).is_none());
        assert!(render(64, json!({}), json!({"B":"417"})).is_none());
        assert!(render(1, json!({}), json!({"B":"417\nPASS C=2"})).is_none());
    }

    #[test]
    fn invalid_goal_content_keeps_ordinary_delivery() {
        for result in [
            json!({}),
            json!({"a":"1\nPASS b=2"}),
            json!({"x](": "link"}),
            json!({"a":"x".repeat(129)}),
        ] {
            let payload = json!({"host_verified_tasks":1,"target_results":result});
            let (_, fact, _) = completed_target(&payload.to_string());
            let body = json!({"provider_message":{"metadata":{(VERIFIED_GOAL):payload}},"data":{"final_message":fact.final_message}});
            assert!(VerifiedGoal::summary(&body).is_none());
        }
    }

    fn delivered(text: &str, format: ManagedRootHandoffFormat) -> String {
        let (target, fact, supervisor) = completed_target(text);
        let reference = fact.verified_final_message(&target).unwrap();
        let canonical = project_handoff_notice(&completed().0, Some(reference), Some(text), format);
        project_managed_notice(&supervisor, &target, &fact, Some(&canonical))
            .unwrap()
            .content
            .text
    }

    #[test]
    fn supervisor_delivery_projection_contains_the_result_without_repeating_role_guidance() {
        let (target, fact, supervisor) = completed_target(SUMMARY);
        let reference = fact.verified_final_message(&target).unwrap();
        let (outcome, _) = completed();
        let canonical = project_handoff_notice(
            &outcome,
            Some(reference),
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
            let notice = delivered(&text, ManagedRootHandoffFormat::WorkerSummary);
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
                ManagedRootHandoffFormat::Excerpt,
                ManagedRootHandoffFormat::WorkerSummary,
                ManagedRootHandoffFormat::StrictSummary,
                ManagedRootHandoffFormat::PresentationSummary,
            ] {
                let notice = delivered(&text, format);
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

        let long = format!("A\nB\u{2028}C{}", "长".repeat(2000));
        let bounded = delivered(&long, ManagedRootHandoffFormat::PresentationSummary);
        let excerpt = bounded
            .lines()
            .find_map(|line| line.strip_prefix("- Worker report excerpt: "))
            .unwrap();
        let excerpt: String = serde_json::from_str(excerpt).unwrap();
        assert!(excerpt.starts_with("A B C长"));
        assert!(excerpt.len() <= super::super::HANDOFF_EXCERPT_BYTES);
    }

    #[test]
    fn evidence_accepts_absolute_home_relative_and_explained_absence() {
        for evidence in [
            "`C:\\Users\\example\\repo\\lib.rs:22`",
            "n/a（无适用位置）",
            "`/Users/example/Work/repo/src/a.ts:12`, `~/repo/src/b.rs:7-9`",
            "`n/a`",
            "n/a (documentation only)",
        ] {
            let text = SUMMARY.replace("`src/进度.ts:12-15`, `src/tests.ts:70`", evidence);
            let notice = delivered(&text, ManagedRootHandoffFormat::StrictSummary);
            assert!(
                notice.contains("- Worker summary: "),
                "{evidence}: {notice}"
            );
            assert!(notice.contains("已定位更新路径"), "{evidence}: {notice}");
        }

        // A structurally escaping location and a zero line stay rejected.
        for invalid in ["../tests.ts:1", "src/tests.ts:0-4", "/tmp/../tests.ts:3"] {
            let text = SUMMARY.replace("src/tests.ts:70", invalid);
            let notice = delivered(&text, ManagedRootHandoffFormat::StrictSummary);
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

        let canonical = project_handoff_notice(
            &outcome,
            Some(&reference),
            Some(&text),
            ManagedRootHandoffFormat::StrictSummary,
        );
        assert!(canonical.contains("- Worker summary: unavailable"));
        let presented = delivered(&text, ManagedRootHandoffFormat::StrictSummary);
        assert_eq!(presented, notice);
    }

    #[test]
    fn a_retry_keeps_the_original_receipt_and_only_presents_verified_text() {
        let (outcome, reference) = completed();
        for format in [
            ManagedRootHandoffFormat::StrictSummary,
            ManagedRootHandoffFormat::WorkerSummary,
        ] {
            let original = project_handoff_notice(&outcome, Some(&reference), None, format);
            assert!(original.contains("- Worker summary: unavailable"));
            for text in [
                "unstructured report".to_owned(),
                SUMMARY.replace("src/tests.ts:70", "/tmp/tests.ts:70"),
                SUMMARY.replace("`src/进度.ts:12-15`, `src/tests.ts:70`", "`n/a`"),
            ] {
                let (mut target, fact, supervisor) = completed_target(&text);
                let exact = fact.verified_final_message(&target).unwrap();
                let canonical = project_handoff_notice(&outcome, Some(exact), Some(&text), format);
                assert_eq!(canonical, original);
                let present = |target: &Session| {
                    project_managed_notice(&supervisor, target, &fact, Some(&canonical))
                        .unwrap()
                        .content
                        .text
                };
                assert_eq!(
                    present(&target),
                    delivered(&text, ManagedRootHandoffFormat::PresentationSummary)
                );
                target.messages[0].content = "edited report".into();
                assert!(fact.verified_final_message(&target).is_none());
                let stale = present(&target);
                assert!(stale.contains("- Worker summary: unavailable"));
                assert!(!stale.contains("edited report"));
            }
        }
    }

    #[test]
    fn visibility_requires_a_runtime_envelope_and_keeps_human_quotes_visible() {
        let now = Session::new("supervisor", "test").created_at;
        for instruction in ["supervised_root_outcome_v1", "managed_root_blocker_v1"] {
            let envelope = SessionMessageEnvelope::runtime_instruction(
                SessionMessageId::stable("handoff-test", &json!(instruction)),
                "supervised_root_outcome".into(),
                "supervisor".into(),
                SessionRuntimeInstruction::with_content(
                    instruction.into(),
                    SessionMessageContent::text("# Managed Session handoff"),
                    None,
                ),
                now,
                None,
            );
            let committed = envelope.to_provider_message().unwrap();
            assert!(is_internal_handoff(&committed));
            assert!(!is_internal_handoff(&Message::user(committed.content)));
        }
    }

    #[test]
    fn completed_delivery_update_reads_the_retained_summary_or_excerpt() {
        let (outcome, reference) = completed();
        let envelope = |text: String, status: &str| {
            SessionMessageEnvelope::runtime_instruction(
                SessionMessageId::stable("handoff-update", &json!(status)),
                "supervised_root_outcome".into(),
                "supervisor".into(),
                SessionRuntimeInstruction::with_content(
                    "supervised_root_outcome_v1".into(),
                    SessionMessageContent::text(text),
                    Some(
                        json!({ "status": status, "target_session_id": "worker", "run_id": "run" }),
                    ),
                ),
                outcome.target_created_at,
                None,
            )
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

        let mut missing = envelope(
            "# Managed Session handoff\n- Worker summary: unavailable".into(),
            "completed",
        );
        let SessionMessageBody::RuntimeInstruction(instruction) = &mut missing.body else {
            unreachable!()
        };
        instruction.data.as_mut().unwrap()["final_message"] = json!({ "message_id": "final-123" });
        let missing = missing.to_provider_message().unwrap();
        let update = completed_delivery_update(&missing, "supervisor").unwrap();
        for id in [
            "Session \"worker\"",
            "Run \"run\"",
            "Final message \"final-123\"",
        ] {
            assert!(update.report.contains(id), "{}", update.report);
        }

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

        // The old receipt and the retry have the same delivery identity,
        // even though only the new presentation carries the report.
        let text = "The migration finished with one warning.";
        let (target, fact, supervisor) = completed_target(text);
        for format in [
            ManagedRootHandoffFormat::StrictSummary,
            ManagedRootHandoffFormat::WorkerSummary,
        ] {
            let canonical = project_handoff_notice(
                &outcome,
                fact.verified_final_message(&target),
                Some(text),
                format,
            );
            let mut retry = envelope(canonical.clone(), "completed");
            let original = retry.idempotency_semantics();
            let SessionMessageBody::RuntimeInstruction(instruction) = &mut retry.body else {
                unreachable!()
            };
            instruction.provider_message =
                project_managed_notice(&supervisor, &target, &fact, Some(&canonical));
            assert_eq!(original, retry.idempotency_semantics());
            let committed = retry.to_provider_message().unwrap();
            let update = completed_delivery_update(&committed, "supervisor").unwrap();
            assert_eq!(update.report, format!("Worker report\n\n> {text}"));
        }
    }
}
