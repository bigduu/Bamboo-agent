//! One opportunity per headless prompt to check the deliverable before committing
//! a putative answer. A shell receipt is a measure of activity, never of success.
mod premises;

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};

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

/// A reporting guard is independent of the one-shot review allowance. Arm
/// before opening a stream, then sample again at publication: a background
/// command may invalidate the last successful observation in the meantime.
#[derive(Default)]
pub(super) struct DeliveryGuard(Option<Arc<ExecCommandScope>>);

impl DeliveryGuard {
    pub(super) fn for_round(session: &str, ordinary_public_root: bool) -> Self {
        Self(
            ExecCommandScope::current()
                .filter(|scope| ordinary_public_root && scope.guards_delivery(session)),
        )
    }

    pub(super) fn buffers_reply(&self) -> bool {
        self.0.is_some()
    }

    pub(super) fn notice(
        &self,
        session: &str,
    ) -> Result<Option<String>, bamboo_agent_core::AgentError> {
        let Some(scope) = &self.0 else {
            return Ok(None);
        };
        let notice = scope.delivery_notice(session);
        // Shutdown deactivates recording. Its absence must never be
        // interpreted as clearance for a previously guarded draft.
        if !scope.owns_live_root(session) {
            return Err(bamboo_agent_core::AgentError::Cancelled);
        }
        Ok(notice)
    }
}

pub(super) struct AcceptanceReview {
    scope: Option<Arc<ExecCommandScope>>,
    completed: HashSet<u64>,
    premises: premises::Premises,
    last_batch_failed: bool,
    pending: bool,
}

impl AcceptanceReview {
    pub(super) fn new(session: &Session) -> Self {
        Self {
            scope: ExecCommandScope::current().filter(|scope| scope.can_review(&session.id)),
            completed: HashSet::new(),
            premises: premises::Premises::default(),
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
            .map(|call| (call.id.as_str(), call.function.arguments.as_str()))
            .collect::<HashMap<_, _>>();
        // Replace, rather than accumulate, the reason to reconsider a final
        // claim. A poll, mixed result or later work cannot replay a stale failure.
        let mut failures = HashSet::new();
        let mut fresh = Vec::new();
        for message in messages
            .iter()
            .filter(|m| m.role == Role::Tool && m.tool_success == Some(true))
        {
            let Some((id, args)) = message
                .tool_call_id
                .as_deref()
                .and_then(|id| calls.get_key_value(id))
            else {
                continue;
            };
            if let Some(receipt) = terminal_receipt(&message.content) {
                if receipt.exit_code == 0 {
                    if self.completed.insert(receipt.command_id) {
                        fresh.push(*args);
                    }
                } else {
                    failures.insert(*id);
                }
            }
        }
        self.premises.observe(&fresh);
        self.last_batch_failed =
            !calls.is_empty() && calls.len() == failures.len() && total == calls.len();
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
        let shared_premise = std::mem::take(&mut self.premises.pending);
        if !eligible {
            self.pending = false;
            return AcceptanceStage::Off;
        }
        if std::mem::take(&mut self.pending) {
            return AcceptanceStage::Review;
        }
        if config.run_budget.max_total_tokens.is_some() || !time_for_review(config) {
            return AcceptanceStage::Off;
        }
        let Some(scope) = &self.scope else {
            return AcceptanceStage::Off;
        };
        let shared = shared_premise && scope.note_shared_premise(session);
        if !shared && !self.last_batch_failed {
            if scope.suppress_optional_review(session) {
                return AcceptanceStage::Off;
            }
            if scope.request_verification(session) {
                return AcceptanceStage::Verify;
            }
        }
        // Reuse a budgeted round. A pending verification keeps its own
        // decision even when this round cannot show the Verify advisory.
        if !scope.verification_pending(session) {
            scope.arm_adjustment(session);
        }
        if shared {
            AcceptanceStage::SharedPremise
        } else if self.completed.len() < SUBSTANTIVE_COMMANDS {
            AcceptanceStage::Off
        } else if self.last_batch_failed {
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
    fn delivery_guard_cannot_publish_after_the_owner_stops() {
        let scope = Arc::new(ExecCommandScope::headless("owner"));
        let guard = DeliveryGuard(Some(scope.clone()));
        scope.cancel();
        assert!(matches!(
            guard.notice("owner"),
            Err(bamboo_agent_core::AgentError::Cancelled)
        ));
    }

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

    fn command_batch(
        name: &str,
        id: u64,
        success: bool,
        arguments: serde_json::Value,
        exit_code: i32,
    ) -> [Message; 2] {
        use bamboo_agent_core::tools::{FunctionCall, ToolCall};
        [
            Message::assistant(
                "",
                Some(vec![ToolCall {
                    id: "run".into(),
                    tool_type: "function".into(),
                    function: FunctionCall {
                        name: name.into(),
                        arguments: arguments.to_string(),
                    },
                }]),
            ),
            Message::tool_result_with_status(
                "run",
                serde_json::json!({"command_id":id,"status":"completed","exit_code":exit_code})
                    .to_string(),
                success,
            ),
        ]
    }

    #[tokio::test]
    async fn shared_premise_needs_distinct_successful_foreground_receipts() {
        let session = Session::new("root", "model");
        let scope = Arc::new(ExecCommandScope::headless(&session.id));
        let mut review = scope.scope(async { AcceptanceReview::new(&session) }).await;
        let config = AgentLoopConfig::default();
        let batch = |cmd: &str, id, exit_code, service: bool| {
            command_batch(
                "exec_command",
                id,
                true,
                serde_json::json!({"cmd":cmd, "service":service}),
                exit_code,
            )
        };
        let emit = "cat > scale <<'END'\ny = x * 75\nEND";
        let check = "python -c 'assert y == x * 0o113'";
        review.observe_tool_batch(&batch(emit, 1, 1, false));
        review.observe_tool_batch(&batch(emit, 2, 0, true));
        review.observe_tool_batch(&batch(check, 3, 0, false));
        assert!(review.stage(&session.id, &config, true) == AcceptanceStage::Off);
        review.observe_tool_batch(&batch(emit, 4, 0, false));
        review.observe_tool_batch(&batch(check, 4, 0, false));
        assert!(review.stage(&session.id, &config, true) == AcceptanceStage::Off);
        review.observe_tool_batch(&batch(check, 5, 0, false));
        assert!(review.stage(&session.id, &config, true) == AcceptanceStage::SharedPremise);
        assert_eq!(scope.shared_premise_warnings(), 1);
    }

    #[tokio::test]
    async fn only_current_bound_root_can_claim_after_distinct_successes_with_time_left() {
        use crate::runtime::config::RunDeadline;
        let session = Session::new("root", "model");
        let scope = Arc::new(ExecCommandScope::headless(&session.id));
        assert!(!scope.note_shared_premise("child"));
        assert_eq!(scope.shared_premise_warnings(), 0);
        let mut review = scope.scope(async { AcceptanceReview::new(&session) }).await;
        let batch =
            |name: &str, id, success| command_batch(name, id, success, serde_json::json!({}), 0);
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
        assert!(!scope.note_shared_premise(&session.id));
        assert_eq!(scope.shared_premise_warnings(), 0);
    }
}
