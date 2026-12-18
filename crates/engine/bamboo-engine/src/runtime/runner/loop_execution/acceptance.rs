//! One opportunity per headless prompt to check the deliverable before committing
//! a putative answer. A shell receipt is a measure of activity, never of success.
use std::{collections::HashSet, sync::Arc, time::Duration};

use bamboo_agent_core::{Message, Role, Session};
use bamboo_tools::tools::exec_command::ExecCommandScope;

use crate::runtime::{config::AgentLoopConfig, runner::round_lifecycle::AcceptanceStage};

// Avoid a second generation for ordinary short lookups.
const SUBSTANTIVE_COMMANDS: usize = 4;

#[derive(serde::Deserialize)]
struct Receipt {
    command_id: u64,
    status: String,
    exit_code: i32,
    error: Option<String>,
}

fn completed_command(content: &str) -> Option<u64> {
    let receipt: Receipt = serde_json::from_str(content).ok()?;
    (receipt.status == "completed" && receipt.exit_code == 0 && receipt.error.is_none())
        .then_some(receipt.command_id)
}

pub(super) struct AcceptanceReview {
    scope: Option<Arc<ExecCommandScope>>,
    completed: HashSet<u64>,
    pending: bool,
}

impl AcceptanceReview {
    pub(super) fn new(session: &Session) -> Self {
        Self {
            scope: ExecCommandScope::current().filter(|scope| scope.can_review(&session.id)),
            completed: HashSet::new(),
            pending: false,
        }
    }

    pub(super) fn observe_tool_batch(&mut self, messages: &[Message]) {
        if self.scope.is_none() {
            return;
        }
        // Use the host-issued envelope, never command output, historical
        // messages or repeated write_stdin polls.
        let calls = messages
            .iter()
            .filter(|m| m.role == Role::Assistant)
            .flat_map(|m| m.tool_calls.iter().flatten())
            .filter(|call| call.function.name == "exec_command")
            .map(|call| call.id.as_str())
            .collect::<HashSet<_>>();
        self.completed.extend(
            messages
                .iter()
                .filter(|m| {
                    m.role == Role::Tool
                        && m.tool_success == Some(true)
                        && m.tool_call_id
                            .as_deref()
                            .is_some_and(|id| calls.contains(id))
                })
                .filter_map(|m| completed_command(&m.content)),
        );
    }

    // The review itself consumes one of the two rounds reserved at nomination.
    pub(super) fn rounds_to_reserve(&self) -> u32 {
        if self.pending {
            1
        } else {
            2
        }
    }

    pub(super) fn stage(&mut self, config: &AgentLoopConfig, eligible: bool) -> AcceptanceStage {
        if !eligible {
            self.pending = false;
            return AcceptanceStage::Off;
        }
        if std::mem::take(&mut self.pending) {
            return AcceptanceStage::Review;
        }
        if self.scope.is_some()
            && self.completed.len() >= SUBSTANTIVE_COMMANDS
            && config.run_budget.max_total_tokens.is_none()
            && time_for_review(config)
        {
            AcceptanceStage::Buffer
        } else {
            AcceptanceStage::Off
        }
    }

    pub(super) fn request(&mut self, session: &Session, config: &AgentLoopConfig) -> bool {
        if !time_for_review(config) {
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
    fn only_successful_terminal_receipts_count() {
        assert_eq!(
            completed_command(r#"{"command_id":5,"status":"completed","exit_code":0}"#),
            Some(5)
        );
        for receipt in [
            r#"{"command_id":5,"status":"running","exit_code":0}"#,
            r#"{"command_id":5,"status":"completed","exit_code":1}"#,
            r#"{"command_id":5,"status":"completed","exit_code":0,"error":"cleanup failed"}"#,
            r#"{"status":"completed","exit_code":0}"#,
            r#"{"command_id":5,"status":"completed"}"#,
        ] {
            assert_eq!(completed_command(receipt), None);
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
        assert!(review.stage(&config, true) == AcceptanceStage::Off);
        review.observe_tool_batch(&batch("exec_command", 6, true));
        assert!(review.stage(&config, false) == AcceptanceStage::Off);
        assert!(review.stage(&config, true) == AcceptanceStage::Buffer);
        config.run_deadline = Some(RunDeadline::new(Duration::from_secs(2)));
        assert!(!review.request(&session, &config));
        assert!(review.stage(&config, true) == AcceptanceStage::Off);
        config.run_deadline = None;
        assert!(!scope.request_acceptance_review("child", 4));
        assert!(review.request(&session, &config));
        assert_eq!(scope.acceptance_review_after_commands(), Some(4));
        assert!(review.stage(&config, true) == AcceptanceStage::Review);
        assert!(review.stage(&config, true) == AcceptanceStage::Off);
        assert!(!scope.request_acceptance_review(&session.id, 5));
    }
}
