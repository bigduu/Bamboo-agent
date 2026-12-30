//! Optional one-request independent review. Bind compact chats to actual Host
//! receipts and complete admitted outcomes, never to names in a child's reply.
//! This is a restriction on dispatch, not authority to start or contact a child.

use super::{
    result_projection::unique_json,
    terminal_wait::{review_receipt, ReviewReceipt},
};
use crate::runtime::execution::ChildCompletionSource;
use crate::session_app::child_completion_coordinator::{admitted_outcome, team_continuity};
use bamboo_domain::session::runtime_state::{ChildWaitPolicy, WaitingForChildrenState};
use bamboo_domain::{Role, Session, SessionCallerReference, SessionMessageBody};
use serde::Deserialize;
use sha2::{Digest, Sha256};

mod continuation;
pub(crate) use continuation::host_update;
pub(super) mod intent;

const PREFIX: &str = "Bamboo-Team-Review: ";
const HISTORY: usize = 128;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Plan {
    owner: String,
    review: String,
    followup: String,
}

impl Plan {
    fn parse(text: &str) -> Option<Self> {
        let (line, body) = text.split_once('\n')?;
        if line.len() > 256 || body.trim().is_empty() {
            return None;
        }
        let plan: Self = serde_json::from_str(line.strip_prefix(PREFIX)?).ok()?;
        let labels = [&plan.owner, &plan.review, &plan.followup];
        (labels.iter().all(|label| {
            (1..=32).contains(&label.len())
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
        }) && plan.owner != plan.review
            && plan.owner != plan.followup
            && plan.review != plan.followup)
            .then_some(plan)
    }

    fn index(&self, message: &str) -> Option<usize> {
        let (tag, task) = message.strip_prefix('[')?.split_once(']')?;
        if !task.starts_with(char::is_whitespace) || task.trim().is_empty() {
            return None;
        }
        [&self.owner, &self.review, &self.followup]
            .iter()
            .position(|s| !s.is_empty() && s.as_str() == tag)
    }
}

#[derive(Default)]
struct Step {
    actor: Option<String>,
    source: Option<String>,
}

pub(crate) struct Review {
    plan: Plan,
    compact_reports: bool,
    failed_followup: bool,
    steps: [Step; 3],
    inconsistent: bool,
}

/// Read the failure only from an admitted Host outcome. Plain envelopes
/// carry the terminal error. Typed results carry a sealed reason instead.
fn report_rejected(outcome: &bamboo_domain::SessionChildOutcome, meta: &serde_json::Value) -> bool {
    outcome.status == "error"
        && meta["child_status"] == "error"
        && meta["child_session_id"] == outcome.child_session_id
        && (outcome
            .error
            .as_deref()
            .is_some_and(|e| e.ends_with(super::delivery::INVALID_REPORT))
            || (meta["child_typed_result_included"] == true
                && meta["child_report_rejected"] == true
                && meta["child_completion_source_sha256"]
                    .as_str()
                    .is_some_and(super::result_projection::lowercase_sha256)))
}

/// An explicit compact Read pair may have no independent review plan.
/// A sealed, terminal validation failure still cannot be replaced with a
/// guess or an unrequested third worker. Ignore ordinary transport errors,
/// unrelated completions, unadmitted messages and earlier user requests.
fn rejected_read_member(session: &Session, start: usize) -> bool {
    let messages = &session.messages[start + 1..];
    if messages.len() > HISTORY {
        return false;
    }
    for (i, m) in messages.iter().enumerate().rev() {
        let Some(meta) = m.metadata.as_ref() else {
            continue;
        };
        if meta["runtime_kind"] != "child_completion_resume"
            || meta["child_status"] != "error"
            || !super::delivery::requires_full_read(session)
        {
            continue;
        }
        let Some(event) = admitted_outcome(session, m) else {
            continue;
        };
        let SessionMessageBody::ChildOutcome(outcome) = event.body else {
            continue;
        };
        if report_rejected(&outcome, meta)
            && (0..i).rev().any(|k| {
                matches!(review_receipt(messages,k),
                Some(ReviewReceipt::Dispatch(_, actor, false)) if actor == outcome.child_session_id)
            })
        {
            return true;
        }
    }
    false
}

impl Review {
    pub(crate) fn current(session: &Session) -> Option<Result<Self, &'static str>> {
        let start = intent::request(session)?;
        let input = &session.messages[start].content;
        let plan = if input.starts_with(PREFIX) {
            let Some(plan) = Plan::parse(input) else {
                return Some(Err("team_review: declare distinct owner, review and followup labels on the first line, followed by the task."));
            };
            plan
        } else {
            let Some(plan) = intent::infer(input) else {
                return rejected_read_member(session, start).then_some(Err(
                    "team_delivery: required member failed report validation",
                ));
            };
            plan
        };
        let messages = &session.messages[start + 1..];
        let require_validation = super::delivery::requires_full_read(session);
        let mut state = Self {
            plan,
            compact_reports: require_validation,
            failed_followup: false,
            steps: Default::default(),
            inconsistent: false,
        };
        if messages.len() > HISTORY {
            return Some(Err(
                "team_review: request history exceeds the review window",
            ));
        }
        let mut failed_followup = None;
        for (i, msg) in messages.iter().enumerate() {
            if msg.role == Role::Tool {
                match review_receipt(messages, i) {
                    Some(ReviewReceipt::Dispatch(message, actor, follow)) => {
                        state.dispatch(&message, actor, follow)
                    }
                    Some(ReviewReceipt::Wait(replies)) if !require_validation => {
                        // Inline wait results attest to the initial launches only.
                        for (actor, key) in replies {
                            if !state.reviewed() {
                                state.complete(&actor, &key);
                            }
                        }
                    }
                    // A wait result does not prove that the report was
                    // validated. The admitted completion carries this fact.
                    Some(ReviewReceipt::Wait(_)) | None => {}
                }
                continue;
            }
            if msg.role != Role::User {
                continue;
            }
            let Some(meta) = msg.metadata.as_ref() else {
                continue;
            };
            if meta["runtime_kind"] != "child_completion_resume" {
                continue;
            }
            let Some(event) = admitted_outcome(session, msg) else {
                continue;
            };
            if let SessionMessageBody::ChildOutcome(outcome) = event.body {
                // A terminal format failure has already used the member's
                // correction budget. Polling cannot turn it into a receipt.
                if report_rejected(&outcome, meta)
                    && state.steps.iter().any(|step| {
                        step.source.is_none()
                            && step.actor.as_ref() == Some(&outcome.child_session_id)
                    })
                {
                    return Some(Err("team_review: required member failed report validation"));
                }
                if require_validation
                    && outcome.status == "error"
                    && meta["child_status"] == "error"
                    && meta["child_session_id"] == outcome.child_session_id
                    && state.steps[2].actor.as_ref() == Some(&outcome.child_session_id)
                    && state.steps[2].source.is_none()
                    && super::delivery::followup_failure(meta).is_some()
                    && failed_followup.replace(i).is_some()
                {
                    return Some(Err("team_review: follow-up failed after retry"));
                }
                if require_validation
                    && outcome.status == "completed"
                    && meta["child_session_id"] == outcome.child_session_id
                    && meta["child_report_validated"] != true
                    && state.steps.iter().any(|step| {
                        step.source.is_none()
                            && step.actor.as_ref() == Some(&outcome.child_session_id)
                    })
                {
                    return Some(Err(
                        "team_review: required report has no complete validated Read",
                    ));
                }
                if outcome.status == "completed"
                    && meta["child_final_response_included"] == true
                    && meta["child_output_truncated"] != true
                    && outcome.error.is_none()
                    && meta["child_session_id"] == outcome.child_session_id
                    && meta["child_status"] == "completed"
                {
                    if let Some(source) =
                        completion_key(meta, &outcome.child_session_id, &session.id)
                    {
                        state.complete(&outcome.child_session_id, &source);
                    }
                }
            }
        }
        if state.inconsistent {
            return Some(Err("team_review: conflicting dispatch receipts"));
        }
        if let Some((index, actor)) = failed_followup.zip(state.steps[2].actor.as_deref()) {
            if !state.finished() {
                match super::terminal_wait::queued_retry(&messages[index..], actor) {
                    Some(false) => {
                        return Some(Err("team_review: retry did not queue the required member"))
                    }
                    Some(true) => {}
                    None => state.failed_followup = true,
                }
            }
        }
        if require_validation
            && state.finished()
            && super::delivery::Delivery::current(session).is_none()
        {
            return Some(Err(
                "team_review: incomplete or conflicting delivery receipts",
            ));
        }
        Some(Ok(state))
    }

    fn dispatch(&mut self, message: &str, actor: String, follow: bool) {
        let Some(i) = self.plan.index(message) else {
            return;
        };
        if self.steps[i].actor.is_some()
            || follow != (i == 2)
            || (i < 2 && self.steps[1 - i].actor.as_ref() == Some(&actor))
            || (i == 2 && (!self.reviewed() || self.steps[0].actor.as_ref() != Some(&actor)))
        {
            self.inconsistent = true;
            return;
        }
        self.steps[i].actor = Some(actor);
    }

    fn complete(&mut self, actor: &str, source: &str) {
        if self
            .steps
            .iter()
            .any(|s| s.source.as_deref() == Some(source))
        {
            return;
        }
        if let Some(step) = self
            .steps
            .iter_mut()
            .find(|s| s.actor.as_deref() == Some(actor) && s.source.is_none())
        {
            step.source = Some(source.to_owned());
        }
    }

    fn reviewed(&self) -> bool {
        !self.inconsistent && self.steps[..2].iter().all(|step| step.source.is_some())
    }

    pub(crate) fn finished(&self) -> bool {
        self.reviewed() && (self.plan.followup.is_empty() || self.steps[2].source.is_some())
    }

    /// A running chat is only eligible for its own stage. An admitted
    /// follow-up must reference the same actor after both validated replies.
    pub(super) fn active_assignment(&self, actor: &str, task: &str, follow: bool) -> bool {
        self.plan.index(task).is_some_and(|i| {
            self.compact_reports
                && !self.inconsistent
                && !self.failed_followup
                && follow == (i == 2)
                && self.steps[i].actor.as_deref() == Some(actor)
                && self.steps[i].source.is_none()
                && (!follow || (self.reviewed() && self.steps[0].actor.as_deref() == Some(actor)))
        })
    }

    /// A partial wake can race the second dispatch. Only join the other
    /// bound chat on a newly admitted, validated result. A tool's inline
    /// wait text is never a substitute for the other child's own receipt.
    pub(crate) fn pending_peer<'a>(
        &'a self,
        parent: &Session,
        wait: Option<&WaitingForChildrenState>,
    ) -> Option<&'a str> {
        let [owner, reviewer, follow] = &self.steps;
        if !self.compact_reports
            || self.inconsistent
            || self.failed_followup
            || follow.actor.is_some()
            || !super::delivery::dispatch_only(parent)
        {
            return None;
        }
        let (done, pending) = match (&owner.source, &reviewer.source) {
            (Some(_), None) => (owner, reviewer),
            (None, Some(_)) => (reviewer, owner),
            _ => return None,
        };
        let actor = done.actor.as_deref()?;
        let peer = pending.actor.as_deref()?;
        if actor == peer
            || wait.is_some_and(|w| {
                w.wait_for != ChildWaitPolicy::All
                    || w.registered_by_tool_call_id.is_some()
                    || !w.provisional_deliveries.is_empty()
                    || !(1..=2).contains(&w.child_session_ids.len())
                    || !w.child_session_ids.iter().any(|id| id == peer)
                    || w.child_session_ids
                        .iter()
                        .any(|id| id != peer && id != actor)
            })
        {
            return None;
        }
        let last = parent.messages.last()?;
        let meta = last.metadata.as_ref()?;
        (!last.compressed
            && meta["runtime_kind"] == "child_completion_resume"
            && meta["child_report_validated"] == true
            && meta["child_session_id"] == actor
            && admitted_outcome(parent, last).is_some()
            && completion_key(meta, actor, &parent.id) == done.source)
            .then_some(peer)
    }

    fn expects_update(&self) -> bool {
        self.compact_reports && !self.plan.followup.is_empty() && self.steps[2].actor.is_some()
    }

    pub(crate) fn supplies_report_hint(&self) -> bool {
        self.compact_reports
    }

    /// A required update has exactly one legal chat target after both
    /// validated outcomes. Do not narrow control/retry or incomplete turns.
    pub(super) fn pending_update<'a>(
        &'a self,
        session: &Session,
    ) -> Option<(&'a str, serde_json::Value)> {
        if !self.compact_reports
            || !self.reviewed()
            || self.failed_followup
            || self.plan.followup.is_empty()
            || self.steps[2].actor.is_some()
        {
            return None;
        }
        let owner = self.steps[0].actor.as_deref()?;
        let files = super::delivery::dispatch_files(session, true)?;
        let message =
            super::delivery::suggested_message(session, files[0], Some(&self.plan.followup))?;
        Some((owner, message))
    }

    pub(crate) fn dispatch_hint(&self, session: &Session) -> String {
        let [owner, review, follow] = &self.steps;
        if !self.compact_reports || self.failed_followup {
            return self.hint();
        }
        if let Some((actor, message)) = self.pending_update(session) {
            return format!("Team review status — both verified. Call SubAgent once now with target={actor}, message={message}. Owner has prior values. Copy both arguments exactly. Host supplies the report rules and waits.");
        }
        if self.reviewed() && !self.plan.followup.is_empty() && follow.actor.is_none() {
            if let (Some(actor), Some(names)) = (
                owner.actor.as_deref(),
                super::delivery::dispatch_files(session, true),
            ) {
                return format!(
                    "Team review status — both verified. Call SubAgent now with target={actor} and message='[{}] {} ' plus the short update clause copied from the user. The owner has prior values. No other fields or explanation.",
                    self.plan.followup, names[0]);
            }
        } else if owner.actor.is_none() && review.actor.is_none() {
            if let Some(names) = super::delivery::dispatch_files(session, false) {
                if let Some(hint) = pair_messages(session, &names, Some(&self.plan)) {
                    return hint;
                }
                return format!(
                    "Team review status — call SubAgent twice now in parallel. Primary message starts '[{}] {} ', reviewer '[{}] {} '. {READ_TASK}",
                    self.plan.owner, names[0], self.plan.review, names[1]);
            }
        } else if owner.actor.is_none() || review.actor.is_none() {
            if let Some(names) = super::delivery::dispatch_files(session, false) {
                let (tag, name) = if owner.actor.is_none() {
                    (&self.plan.owner, names[0])
                } else {
                    (&self.plan.review, names[1])
                };
                if let Some(message) = super::delivery::suggested_message(session, name, Some(tag))
                {
                    return format!("Team review status — dispatch the missing SubAgent now with message={message}. No target. {COPY_MESSAGES}");
                }
                return format!(
                    "Team review status — dispatch just the missing SubAgent now. Start message with '[{tag}] {name} '. Omit target. {READ_TASK}");
            }
        }
        self.hint()
    }

    pub(crate) fn hint(&self) -> String {
        let [owner, review, follow] = &self.steps;
        let plan = &self.plan;
        if self.compact_reports {
            if let Some(actor) = follow.actor.as_ref().filter(|_| self.failed_followup) {
                return format!("Team review status — [{}] stopped without a result. No running task to wait for. Do not send new chats. For a transient read-only failure, if permitted, call SubAgent once with intent=control, target={actor}, message=retry. Never retry access denials, cancellations, invalid reports or exhausted budgets.", plan.followup);
            }
            // Members receive the exact report prefix and grammar from their
            // own activated Read. Avoid repeating the entire protocol in each
            // chat and avoid a wait before a missing dispatch.
            const TASK: &str = "Use just the tag, one literal filename and a brief operation in the user's language. Host handles the Read path, report format and wait. No plan, data, later steps or examples.";
            match (&owner.actor, &review.actor) {
                (None, None) => return format!("Team review status — first round only. Call SubAgent twice in parallel now. Start each message with its tag and a space: [{}] primary, [{}] independent reviewer. Only message, except requested profiles. {TASK}", plan.owner, plan.review),
                (None, _) | (_, None) => {
                    let missing = if owner.actor.is_none() { &plan.owner } else { &plan.review };
                    return format!("Team review status — send only the missing SubAgent chat now. Begin message with [{missing}] and a space. Use only message unless a profile was requested. Omit target. {TASK}");
                }
                _ if self.reviewed() && !plan.followup.is_empty() && follow.actor.is_none() => {
                    return format!("Team review status — both done. Call SubAgent now with only target={} and message starting '[{}] '. Owner retains prior values. Name only the new file. Omit role. {TASK}", owner.actor.as_deref().unwrap_or_default(), plan.followup);
                }
                _ => {}
            }
        }
        if self.steps[..2].iter().all(|s| s.actor.is_none()) {
            return format!("Team review status — send two SubAgent chats together. Start each message with its tag and a space: [{}] primary, [{}] independent reviewer. No target. Specify each reply format.", plan.owner, plan.review);
        }
        if self.reviewed() && !plan.followup.is_empty() && follow.actor.is_none() {
            return format!("Team review status — both done. Send [{}] by SubAgent chat to target={} only. Specify the reply format.", plan.followup, owner.actor.as_deref().unwrap_or_default());
        }
        if self.finished() {
            return "Team review status — all required replies received. No further dispatch needed."
                .into();
        }
        let mut text = "Team review status —".to_owned();
        for (label, step) in [
            (&plan.owner, owner),
            (&plan.review, review),
            (&plan.followup, follow),
        ] {
            if label.is_empty() || step.source.is_some() {
                continue;
            }
            if let Some(actor) = &step.actor {
                text.push_str(&format!(" [{label}] dispatched. Wait for target={actor}."));
            } else if label != &plan.followup {
                text.push_str(&format!(
                    " Dispatch [{label}] independently now. Give its exact reply template and omit unrequested fields."
                ));
            }
        }
        text
    }
}

/// Persisted state of an independent review that has actually launched
/// an update. Never treat a second terminal event from the same child as
/// proof that the parent has acknowledged its new result.
#[derive(Debug, PartialEq, Eq)]
pub enum ReviewDelivery {
    Pending,
    Ready,
    Confirmed,
}

pub fn review_delivery(session: &Session) -> Option<ReviewDelivery> {
    let review = Review::current(session)?.ok()?;
    if !review.expects_update() {
        return None;
    }
    if review.finished() {
        let last = session.messages.last()?;
        let delivery = super::delivery::Delivery::current(session)?;
        if delivery.confirmed_by(last) {
            return Some(ReviewDelivery::Confirmed);
        }
        if last.role == Role::User
            && last.metadata.as_ref().is_some_and(|m| {
                m["runtime_kind"] == "child_completion_resume"
                    && m["child_report_validated"] == true
                    && m["child_session_id"].as_str() == review.steps[2].actor.as_deref()
            })
        {
            return Some(ReviewDelivery::Ready);
        }
    }
    Some(ReviewDelivery::Pending)
}

// The coordinator carries the full seal on plain completions and its digest
// on typed outcomes. Use a single identity so replays cannot fill two steps.
pub(crate) fn completion_key(
    meta: &serde_json::Value,
    actor: &str,
    parent: &str,
) -> Option<String> {
    if meta["child_typed_result_included"] == true {
        let digest = meta["child_completion_source_sha256"].as_str()?;
        return (digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit()))
            .then(|| digest.to_ascii_lowercase());
    }
    let source: ChildCompletionSource =
        serde_json::from_value(meta.get("child_completion_source")?.clone()).ok()?;
    if source.child_session_id != actor
        || source.parent_session_id != parent
        || source.status != "completed"
        || source.error_sha256.is_some()
        || source.activation_run_id.is_empty()
        || source.result_message_id.is_none()
    {
        return None;
    }
    source_digest(&source)
}

/// The Host accepted this chat. This does not establish delivery or grant
/// access to the target. Never pass assignment text back into guidance.
pub(crate) fn accepted_chat(
    messages: &[bamboo_domain::Message],
    index: usize,
) -> Option<(String, String)> {
    match super::terminal_wait::handoff_receipt(messages, index)? {
        ReviewReceipt::Dispatch(message, actor, _) if !message.trim().is_empty() => {
            Some((actor, message))
        }
        _ => None,
    }
}

pub(super) fn source_digest(source: &ChildCompletionSource) -> Option<String> {
    Some(hex::encode(Sha256::digest(
        serde_json::to_vec(source).ok()?,
    )))
}

/// Never start a new assignment here. Only suspend after a successful
/// batch of compact chats for a bound review or a requested parallel wait.
pub(crate) fn wait_targets(
    session: &Session,
    batch: &[bamboo_domain::ToolCall],
) -> Option<Vec<String>> {
    if !(1..=2).contains(&batch.len()) || batch.iter().any(|c| c.function.name != "SubAgent") {
        return None;
    }
    let start = intent::request(session)?;
    let input = &session.messages[start].content;
    let messages = &session.messages[start + 1..];
    if messages.len() > HISTORY || messages.len() < batch.len() + 1 {
        return None;
    }
    let mut launched = Vec::new();
    for i in messages.len() - batch.len()..messages.len() {
        let id = messages[i].tool_call_id.as_deref()?;
        if !batch.iter().any(|call| call.id == id) {
            return None;
        }
        let ReviewReceipt::Dispatch(_, actor, follow) = review_receipt(messages, i)? else {
            return None;
        };
        if !follow && !launched.contains(&actor) {
            launched.push(actor);
        }
    }
    if let Some(state) = Review::current(session) {
        let state = state.ok()?;
        let [owner, reviewer, follow] = &state.steps;
        if state.finished() {
            return None;
        }
        if state.reviewed() {
            return Some(vec![follow.actor.clone()?]);
        }
        owner.actor.as_ref()?;
        reviewer.actor.as_ref()?;
        return Some(
            state.steps[..2]
                .iter()
                .filter(|s| s.source.is_none())
                .filter_map(|s| s.actor.clone())
                .collect(),
        );
    }
    (launched.len() == 2 && intent::parallel_input(input)).then_some(launched)
}

pub(crate) fn parallel_read(session: &Session) -> bool {
    let Some(i) = intent::request(session) else {
        return false;
    };
    parallel_read_input(&session.messages[i].content)
}

fn parallel_read_input(input: &str) -> bool {
    intent::parallel_input(input)
        && [
            "只用 Read",
            "仅用 Read",
            "只允许使用 Read",
            "only use Read",
            "use only Read",
        ]
        .iter()
        .any(|s| input.contains(s))
        && !["deadline", "until", "交付", "审批", "条件等待", "截止"]
            .iter()
            .any(|s| input.contains(s))
}

/// No session or prompt data is captured. Only immutable local tables
/// that a compact dispatch will need can overlap the one-shot host boot.
pub fn prepare_read_team() {
    bamboo_compression::TiktokenTokenCounter::preload();
}

/// A fresh one-shot host can schedule first installs in the background
/// when the first turn explicitly restricts the team to built-in file reads.
/// This changes no tool policy. A plugin-dependent turn keeps normal readiness.
pub fn builtin_read_team(input: &str) -> bool {
    if !parallel_read_input(input) {
        return false;
    }
    let text = input.to_ascii_lowercase();
    text.contains("subagent")
        && ["工作区文件", "本地文件", "workspace file", "local file"]
            .iter()
            .any(|word| text.contains(word))
        && ![
            "插件",
            "记忆",
            "简牍",
            "浏览器",
            "网页",
            "历史",
            "桌面",
            "之前的",
            "上次",
            "plugin",
            "jiandu",
            "nova",
            "mcp",
            "memory",
            "recall",
            "browser",
            "desktop",
            "skill",
            "http://",
            "https://",
            "扩展",
            "技能",
            "搜索",
            "previous session",
        ]
        .iter()
        .any(|word| text.contains(word))
}

/// An implicit All wait can keep a successful first outcome queued only
/// for the exact pair launched in this request. A third actor, a follow-up,
/// a provisional delivery or a model-controlled wait has its own semantics.
pub(crate) fn join_read_pair(
    session: &Session,
    wait: &bamboo_domain::WaitingForChildrenState,
) -> bool {
    if wait.wait_for != bamboo_domain::ChildWaitPolicy::All
        || wait.registered_by_tool_call_id.is_some()
        || !wait.provisional_deliveries.is_empty()
        || wait.child_session_ids.len() != 2
        || wait.child_session_ids[0] == wait.child_session_ids[1]
        || !parallel_read(session)
    {
        return false;
    }
    let Some(start) = intent::request(session) else {
        return false;
    };
    let messages = &session.messages[start + 1..];
    if messages.len() > HISTORY {
        return false;
    }
    let mut seen = [false; 2];
    for (idx, m) in messages
        .iter()
        .enumerate()
        .filter(|(_, m)| m.role == Role::Tool)
    {
        if let Some(receipt) = review_receipt(messages, idx) {
            let ReviewReceipt::Dispatch(_, actor, false) = receipt else {
                return false;
            };
            let Some(position) = wait.child_session_ids.iter().position(|id| *id == actor) else {
                return false;
            };
            if seen[position] || m.created_at > wait.registered_at {
                return false;
            }
            seen[position] = true;
        }
    }
    seen == [true, true]
}

const COPY_MESSAGES: &str = "Each message is complete. Copy it exactly, without additions. Only message unless a profile is required. Host provides the exact output rules and waits.";

/// Only expose exact, non-overlapping chat values for an explicit first
/// dispatch. Never derive a label from a member's answer or an old task.
pub(super) fn opening_messages(
    session: &Session,
    files: &[&str],
) -> Option<[serde_json::Value; 2]> {
    let review = Review::current(session).transpose().ok()?;
    let plan = match &review {
        Some(state) if state.compact_reports && state.steps.iter().all(|s| s.actor.is_none()) => {
            Some(&state.plan)
        }
        Some(_) => return None,
        None => None,
    };
    assignments(session, files, plan)
}

fn assignments(
    session: &Session,
    names: &[&str],
    plan: Option<&Plan>,
) -> Option<[serde_json::Value; 2]> {
    let [first, second] = names else {
        return None;
    };
    let first = super::delivery::suggested_message(session, first, plan.map(|p| p.owner.as_str()))?;
    let second =
        super::delivery::suggested_message(session, second, plan.map(|p| p.review.as_str()))?;
    Some([first, second])
}

fn pair_messages(session: &Session, names: &[&str], plan: Option<&Plan>) -> Option<String> {
    let [first, second] = assignments(session, names, plan)?;
    let stage = if plan.is_some() {
        "Team review status — primary then independent reviewer."
    } else {
        "Parallel Read."
    };
    Some(format!("{stage} Call SubAgent twice now in one parallel batch. 1. message={first} 2. message={second} {COPY_MESSAGES}"))
}

const READ_TASK: &str = "Append only the user's short extraction clause for that file. Copy it verbatim when possible. Only message unless a profile was requested. Host handles format and wait. No plan or calculations.";

pub(crate) fn dispatch_hint(session: &Session) -> Option<String> {
    let hint = report_hint(session)?;
    let request = intent::request(session)?;
    if !session.messages[request + 1..]
        .iter()
        .any(|m| m.role == Role::Tool)
    {
        if let Some(names) = super::delivery::dispatch_files(session, false) {
            if let Some(hint) = pair_messages(session, &names, None) {
                return Some(hint);
            }
            return Some(format!("Parallel Read. Call SubAgent twice now in one batch. Start messages with '{} ' and '{} ' respectively. {READ_TASK}", names[0],names[1]));
        }
    }
    Some(hint.to_owned())
}

pub(crate) fn report_hint(session: &Session) -> Option<&'static str> {
    if !parallel_read(session) {
        return None;
    }
    let messages = &session.messages[intent::request(session)? + 1..];
    if messages.len() > HISTORY {
        return None;
    }
    if messages.iter().any(|m| m.role == Role::Tool) {
        if !framed_pair(session, messages) {
            return None;
        }
        // Cross-source arithmetic needs one more check during synthesis.
        // Keep that instruction out of unrelated work and review dispatches.
        let input = &session.messages[intent::request(session)?].content;
        return Some(pair_check(input));
    }
    if super::delivery::dispatch_only(session) {
        return Some("Parallel Read. Call SubAgent twice in parallel now. Only message, except requested profiles. Each message needs just the exact path, filter and fields. Host supplies the reply format and waits. Leave synthesis until both replies arrive.");
    }
    Some("Parallel Read: send both short explorer chats in one call batch. Give each its exact path, reply template and separators. Omit values for identifiers alone. No example data. The host waits after both launches. Verify the combined result from the replies without polling completed members.")
}

fn pair_check(input: &str) -> &'static str {
    macro_rules! integrity {
        () => {
            "Check both Read notifications separately before combining. Each must have its own END_RESULT before the next message. Missing notification or footer, even after a plausible number? Discard just that fragment. Use SubAgent intent=inspect, target=that actor, message=result once. Do not wait or restart."
        };
    }
    let text = input.to_ascii_lowercase();
    let join = [
        "匹配",
        "按键关联",
        "按标识关联",
        "join by",
        "join on",
        "match by",
        "match each",
    ]
    .iter()
    .any(|word| text.contains(word));
    if join && !input.starts_with(PREFIX) && intent::infer(input).is_none() {
        concat!(integrity!(), " With complete data, match records by key and cross-check each contribution and the total before replying.")
    } else {
        integrity!()
    }
}

// A check outside the result frames can survive loss of the last frame.
// This is presentation guidance only. Never infer completion from a footer.
fn framed_pair(session: &Session, messages: &[bamboo_domain::Message]) -> bool {
    use crate::session_app::child_result_frame::{RESULT_END, RESULT_GUARD};
    let mut launches = Vec::new();
    let mut results = Vec::new();
    for (i, message) in messages.iter().enumerate() {
        if message.role == Role::Tool {
            let Some(ReviewReceipt::Dispatch(_, actor, false)) = review_receipt(messages, i) else {
                return false;
            };
            if launches.len() == 2 || launches.contains(&actor) {
                return false;
            }
            launches.push(actor);
        } else if let Some(event) = admitted_outcome(session, message) {
            let SessionMessageBody::ChildOutcome(outcome) = event.body else {
                return false;
            };
            if outcome.status != "completed"
                || outcome.error.is_some()
                || results.contains(&outcome.child_session_id)
                || !message
                    .content
                    .split_once("\n\n")
                    .is_some_and(|(header, body)| {
                        header.ends_with(RESULT_GUARD)
                            && body.lines().any(|line| line == RESULT_END.trim())
                    })
            {
                return false;
            }
            results.push(outcome.child_session_id);
        }
    }
    launches.len() == 2 && results.len() == 2 && launches.iter().all(|id| results.contains(id))
}

/// Reject an ambiguous operation before the executor can create a new worker.
/// Never repair the target by silently rewriting the model's arguments.
pub(crate) fn rejection(session: &Session, name: Option<&str>, raw: &str) -> Option<String> {
    if name != Some("SubAgent") {
        return None;
    }
    let state = match Review::current(session)? {
        Ok(state) => state,
        Err(reason) => return Some(reason.to_owned()),
    };
    let invalid = || "team_review: use compact chat with the declared [label] and task.".to_owned();
    let Ok(args) = unique_json(raw) else {
        return Some(invalid());
    };
    if args.get("action").is_some() || args.get("prompt").is_some() {
        return Some(invalid());
    }
    if args["intent"] == "wait"
        && args.get("until").is_none()
        && state.steps[..2].iter().any(|step| step.actor.is_none())
    {
        return Some(format!(
            "team_review: missing independent assignment. {}",
            state.hint()
        ));
    }
    if args.get("intent").is_some_and(|v| v != "chat")
        || args["reply_to"].as_str().is_some_and(|id| !id.is_empty())
    {
        return None;
    }
    let Some(i) = args["message"].as_str().and_then(|s| state.plan.index(s)) else {
        return Some(invalid());
    };
    let target = args["target"].as_str().filter(|id| !id.is_empty());
    let ok = if i == 2 {
        state.reviewed() && target.is_some() && target == state.steps[0].actor.as_deref()
    } else {
        target.is_none()
    };
    (!ok || state.steps[i].actor.is_some())
        .then(|| format!("team_review: no dispatch. {}", state.hint()))
}

#[cfg(test)]
mod tests;
