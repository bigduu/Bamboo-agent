//! One opportunity per headless prompt to check the deliverable before committing
//! a putative answer. A shell receipt is a measure of activity, never of success.
use std::{collections::HashSet, sync::Arc, time::Duration};

use bamboo_agent_core::{Message, Role, Session};
use bamboo_tools::tools::exec_command::ExecCommandScope;

use crate::runtime::{config::AgentLoopConfig, runner::round_lifecycle::AcceptanceStage};

// Activity can justify an inline reminder, never another generation on its own.
const SUBSTANTIVE_COMMANDS: usize = 4;

#[derive(serde::Deserialize)]
struct Receipt {
    command_id: u64,
    status: String,
    exit_code: i32,
    error: Option<String>,
}

fn terminal_receipt(content: &str) -> Option<Receipt> {
    let receipt: Receipt = serde_json::from_str(content).ok()?;
    (receipt.status == "completed" && receipt.error.is_none()).then_some(receipt)
}

pub(super) struct AcceptanceReview {
    scope: Option<Arc<ExecCommandScope>>,
    completed: HashSet<u64>,
    last_batch_failed: bool,
    pending: bool,
}

impl AcceptanceReview {
    pub(super) fn new(session: &Session) -> Self {
        Self {
            scope: ExecCommandScope::current().filter(|scope| scope.can_review(&session.id)),
            completed: HashSet::new(),
            last_batch_failed: false,
            pending: false,
        }
    }

    pub(super) fn observe_tool_batch(&mut self, messages: &[Message]) {
        if self.scope.is_none() {
            return;
        }
        // Use the host-issued envelope, never command output, historical
        // messages or repeated write_stdin polls.
        let batch = messages
            .iter()
            .filter(|m| m.role == Role::Assistant)
            .flat_map(|m| m.tool_calls.iter().flatten());
        let total = batch.clone().count();
        let calls = batch
            .filter(|call| call.function.name == "exec_command")
            .map(|call| call.id.as_str())
            .collect::<HashSet<_>>();
        // Replace, rather than accumulate, the reason to reconsider a final
        // claim. A poll, mixed result or later work cannot replay a stale failure.
        let mut failures = HashSet::new();
        for message in messages
            .iter()
            .filter(|m| m.role == Role::Tool && m.tool_success == Some(true))
        {
            let Some(id) = message
                .tool_call_id
                .as_deref()
                .filter(|id| calls.contains(id))
            else {
                continue;
            };
            if let Some(receipt) = terminal_receipt(&message.content) {
                if receipt.exit_code == 0 {
                    self.completed.insert(receipt.command_id);
                } else {
                    failures.insert(id);
                }
            }
        }
        self.last_batch_failed = !calls.is_empty() && calls == failures && total == calls.len();
    }

    // Only a failed batch may require a further reporting round.
    pub(super) fn rounds_to_reserve(&self) -> u32 {
        u32::from(!self.pending && self.last_batch_failed)
    }

    pub(super) fn stage(
        &mut self,
        session: &str,
        config: &AgentLoopConfig,
        eligible: bool,
    ) -> AcceptanceStage {
        if !eligible {
            self.pending = false;
            return AcceptanceStage::Off;
        }
        if std::mem::take(&mut self.pending) {
            return AcceptanceStage::Review;
        }
        if self.completed.len() < SUBSTANTIVE_COMMANDS
            || config.run_budget.max_total_tokens.is_some()
            || !time_for_review(config)
        {
            return AcceptanceStage::Off;
        }
        let Some(scope) = &self.scope else {
            return AcceptanceStage::Off;
        };
        if self.last_batch_failed {
            AcceptanceStage::Buffer
        } else if scope.claim_acceptance_guidance(session, self.completed.len()) {
            AcceptanceStage::Guide
        } else {
            AcceptanceStage::Off
        }
    }

    pub(super) fn request(&mut self, session: &Session, config: &AgentLoopConfig) -> bool {
        if !self.last_batch_failed || !time_for_review(config) {
            return false;
        }
        self.pending = self.scope.take().is_some_and(|scope| {
            scope.request_acceptance_review(&session.id, self.completed.len())
        });
        self.pending
    }
}

fn time_for_review(config: &AgentLoopConfig) -> bool {
    config.run_deadline.is_none_or(|deadline| {
        deadline.remaining() > deadline.delivery_reserve().max(Duration::from_secs(5))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terminal_receipts_require_status_code_and_no_host_error() {
        assert_eq!(
            terminal_receipt(r#"{"command_id":5,"status":"completed","exit_code":0}"#)
                .map(|r| r.command_id),
            Some(5)
        );
        for receipt in [
            r#"{"command_id":5,"status":"running","exit_code":0}"#,
            r#"{"command_id":5,"status":"completed","exit_code":0,"error":"cleanup failed"}"#,
            r#"{"status":"completed","exit_code":0}"#,
            r#"{"command_id":5,"status":"completed"}"#,
        ] {
            assert!(terminal_receipt(receipt).is_none());
        }
    }

    #[tokio::test]
    async fn only_current_bound_root_can_claim_after_distinct_successes_with_time_left() {
        use crate::runtime::config::RunDeadline;
        use bamboo_agent_core::tools::{FunctionCall, ToolCall};
        let session = Session::new("root", "model");
        let scope = Arc::new(ExecCommandScope::headless(&session.id));
        let mut review = scope.scope(async { AcceptanceReview::new(&session) }).await;
        let batch = |name: &str, id, success| {
            [
                Message::assistant(
                    "",
                    Some(vec![ToolCall {
                        id: "step".into(),
                        tool_type: "function".into(),
                        function: FunctionCall {
                            name: name.into(),
                            arguments: "{}".into(),
                        },
                    }]),
                ),
                Message::tool_result_with_status(
                    "step",
                    serde_json::json!({
                        "command_id":id,"status":"completed","exit_code":0
                    })
                    .to_string(),
                    success,
                ),
            ]
        };
        let mut config = AgentLoopConfig::default();
        for id in [1, 2, 3, 3] {
            review.observe_tool_batch(&batch("exec_command", id, true));
        }
        review.observe_tool_batch(&batch("write_stdin", 4, true));
        review.observe_tool_batch(&batch("exec_command", 5, false));
        assert!(review.stage(&session.id, &config, true) == AcceptanceStage::Off);
        review.observe_tool_batch(&batch("exec_command", 6, true));
        assert!(review.stage(&session.id, &config, false) == AcceptanceStage::Off);
        assert!(review.stage(&session.id, &config, true) == AcceptanceStage::Guide);
        assert_eq!(scope.acceptance_guidance_after_commands(), Some(4));
        assert!(review.stage(&session.id, &config, true) == AcceptanceStage::Off);
        assert!(!review.request(&session, &config));
        let mut failed = batch("exec_command", 7, true);
        failed[1].content = r#"{"command_id":7,"status":"completed","exit_code":1}"#.into();
        review.observe_tool_batch(&failed);
        assert!(review.stage(&session.id, &config, true) == AcceptanceStage::Buffer);
        review.observe_tool_batch(&batch("write_stdin", 8, true));
        assert!(review.stage(&session.id, &config, true) == AcceptanceStage::Off);
        review.observe_tool_batch(&failed);
        review.observe_tool_batch(&batch("exec_command", 3, true));
        assert!(review.stage(&session.id, &config, true) == AcceptanceStage::Off);
        let mut success = batch("exec_command", 1, true);
        success[0].tool_calls.as_mut().unwrap()[0].id = "another".into();
        success[1].tool_call_id = Some("another".into());
        review.observe_tool_batch(&[failed.clone(), success].concat());
        assert!(review.stage(&session.id, &config, true) == AcceptanceStage::Off);
        review.observe_tool_batch(&failed);
        config.run_deadline = Some(RunDeadline::new(Duration::from_secs(2)));
        assert!(!review.request(&session, &config));
        assert!(review.stage(&session.id, &config, true) == AcceptanceStage::Off);
        config.run_deadline = None;
        assert!(!scope.request_acceptance_review("child", 4));
        assert!(review.request(&session, &config));
        assert_eq!(scope.acceptance_review_after_commands(), Some(4));
        assert!(review.stage(&session.id, &config, true) == AcceptanceStage::Review);
        assert!(review.stage(&session.id, &config, true) == AcceptanceStage::Off);
        assert!(!scope.request_acceptance_review(&session.id, 5));
    }
}
