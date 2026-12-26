//! Provisional replies use the existing acceptance buffer. Check only public
//! compact team turns, leaving the normal output-limit recovery path first.
use crate::runtime::config::AgentLoopConfig;
use crate::session_app::child_session::delivery::{Delivery, Report, INVALID_REPORT};
use bamboo_domain::{Role, Session};
use serde_json::{json, Value};

pub(super) enum TeamCheck {
    Member(Report),
    Parent(Delivery),
}

impl TeamCheck {
    pub(super) async fn prepare(
        session: &mut Session,
        config: &AgentLoopConfig,
        root: bool,
    ) -> Option<Self> {
        if root {
            let check = Delivery::current(session)?;
            if check.queried(session)
                && config.run_budget.max_total_tokens.is_none()
                && reissue(&check, session, config, "").await.is_some()
            {
                return Delivery::current(session).map(Self::Parent);
            }
            return Some(Self::Parent(check));
        }
        // Avoid a parent snapshot on unrelated tool turns, managed workers,
        // failed Reads and calls without a directly assigned file.
        let receipt = session.messages.last()?;
        if receipt.role != Role::Tool
            || receipt.tool_success != Some(true)
            || receipt.metadata.as_ref()?["tool_name"] != "Read"
            || session.metadata.get("assignment_prompt")?.len() > 64 * 1024
            || !matches!(
                session.subagent_type().as_deref(),
                Some("worker" | "explorer")
            )
            || config.loop_control.is_some()
            || config.effective_counted_loop().is_some()
            || config.guardian_active()
            || config.goal_loop_active()
            || config.host_gold_run.is_some()
        {
            return None;
        }
        let id = session.parent_session_id.as_deref()?;
        let parent = config.storage.as_ref()?.load_session(id).await.ok()??;
        Report::prepare(&parent, session).map(Self::Member)
    }

    pub(super) fn hint(&self, retried: bool) -> String {
        match self {
            Self::Member(report) if retried => {
                format!("Invalid format. Start with the exact prefix below. Use the successful Read and omit task tags, prose and markup. {}", report.hint())
            }
            Self::Member(report) => report.hint(),
            Self::Parent(check) => check.hint(),
        }
    }

    pub(super) fn validate(
        &self,
        draft: &str,
        truncated: bool,
        retried: bool,
    ) -> Option<(String, Value)> {
        if truncated {
            return None;
        }
        match self {
            Self::Member(report) => {
                let (text, proof) = report.validate(draft, retried)?;
                Some((text, json!({"team_report":proof})))
            }
            Self::Parent(check) => {
                let (text, proof) = check.validate(draft)?;
                Some((text, json!({"team_delivery":proof})))
            }
        }
    }

    pub(super) fn error(&self) -> &'static str {
        match self {
            Self::Member(_) => INVALID_REPORT,
            Self::Parent(_) => "team_delivery: missing or invalid result receipts",
        }
    }

    pub(super) async fn retry(
        &self,
        session: &mut Session,
        config: &AgentLoopConfig,
        draft: &str,
        retried: &mut bool,
        parent_can_extend: bool,
    ) -> Option<()> {
        if *retried || config.run_budget.max_total_tokens.is_some() {
            return None;
        }
        if let Self::Parent(check) = self {
            if !parent_can_extend {
                return None;
            }
            reissue(check, session, config, draft).await?;
        }
        *retried = true;
        Some(())
    }
}

async fn reissue(
    check: &Delivery,
    session: &mut Session,
    config: &AgentLoopConfig,
    draft: &str,
) -> Option<()> {
    let saved = config
        .storage
        .as_ref()?
        .load_session(&session.id)
        .await
        .ok()??;
    if saved.id != session.id || saved.created_at != session.created_at {
        return None;
    }
    let messages = check.replay(&saved, draft)?;
    for m in messages {
        session.add_message(m);
    }
    Some(())
}
