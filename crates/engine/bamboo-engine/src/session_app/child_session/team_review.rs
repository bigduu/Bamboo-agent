//! Optional one-request independent review. Bind compact chats to actual Host
//! receipts and complete admitted outcomes, never to names in a child's reply.
//! This is a restriction on dispatch, not authority to start or contact a child.

use super::{
    result_projection::unique_json,
    terminal_wait::{review_receipt, ReviewReceipt},
};
use crate::runtime::execution::ChildCompletionSource;
use crate::session_app::child_completion_coordinator::{admitted_outcome, team_continuity};
use bamboo_domain::{Role, Session, SessionCallerReference, SessionMessageBody};
use serde::Deserialize;
use sha2::{Digest, Sha256};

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
            .position(|s| s.as_str() == tag)
    }
}

#[derive(Default)]
struct Step {
    actor: Option<String>,
    source: Option<String>,
}

pub(crate) struct Review {
    plan: Plan,
    steps: [Step; 3],
    inconsistent: bool,
}

impl Review {
    pub(crate) fn current(session: &Session) -> Option<Result<Self, &'static str>> {
        let start = session
            .messages
            .iter()
            .rposition(bamboo_domain::is_new_user_request)?;
        let input = &session.messages[start];
        if !input.content.starts_with(PREFIX)
            || !SessionCallerReference::from(session).is_ordinary_root()
            || session.is_project_manager_session()
            || !team_continuity::confirmed_input(session, input)
        {
            return None;
        }
        let Some(plan) = Plan::parse(&input.content) else {
            return Some(Err("team_review: declare distinct owner, review and followup labels on the first line, followed by the task."));
        };
        let messages = &session.messages[start + 1..];
        let mut state = Self {
            plan,
            steps: Default::default(),
            inconsistent: false,
        };
        if messages.len() > HISTORY {
            return Some(Err(
                "team_review: request history exceeds the review window",
            ));
        }
        for (i, msg) in messages.iter().enumerate() {
            if msg.role == Role::Tool {
                match review_receipt(messages, i) {
                    Some(ReviewReceipt::Dispatch(message, actor, follow)) => {
                        state.dispatch(&message, actor, follow)
                    }
                    Some(ReviewReceipt::Wait(replies)) => {
                        // Inline wait results attest to the initial launches only.
                        for (actor, key) in replies {
                            if !state.reviewed() {
                                state.complete(&actor, &key);
                            }
                        }
                    }
                    None => {}
                }
                continue;
            }
            if msg.role != Role::User {
                continue;
            }
            let Some(meta) = msg.metadata.as_ref() else {
                continue;
            };
            if meta["runtime_kind"] != "child_completion_resume"
                || meta["child_final_response_included"] != true
                || meta["child_output_truncated"] == true
            {
                continue;
            }
            let Some(event) = admitted_outcome(session, msg) else {
                continue;
            };
            if let SessionMessageBody::ChildOutcome(outcome) = event.body {
                if outcome.status == "completed"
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
        self.reviewed() && self.steps[2].source.is_some()
    }

    pub(crate) fn hint(&self) -> String {
        let [owner, review, follow] = &self.steps;
        let plan = &self.plan;
        if self.reviewed() && follow.actor.is_none() {
            return format!("Team review status — both replies received. Send [{}] via SubAgent chat with target={} only. Do not create a new member.", plan.followup, owner.actor.as_deref().unwrap_or_default());
        }
        if self.finished() {
            return "Team review status — all three replies received. No further dispatch needed."
                .into();
        }
        let mut text = "Team review status —".to_owned();
        for (label, step) in [
            (&plan.owner, owner),
            (&plan.review, review),
            (&plan.followup, follow),
        ] {
            if step.source.is_some() {
                continue;
            }
            if let Some(actor) = &step.actor {
                text.push_str(&format!(" [{label}] dispatched. Wait for target={actor}."));
            } else if label != &plan.followup {
                text.push_str(&format!(
                    " Dispatch [{label}] to a new independent member before waiting."
                ));
            }
        }
        text
    }
}

// The coordinator carries the full seal on plain completions and its digest
// on typed outcomes. Use a single identity so replays cannot fill two steps.
fn completion_key(meta: &serde_json::Value, actor: &str, parent: &str) -> Option<String> {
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

pub(super) fn source_digest(source: &ChildCompletionSource) -> Option<String> {
    Some(hex::encode(Sha256::digest(
        serde_json::to_vec(source).ok()?,
    )))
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
