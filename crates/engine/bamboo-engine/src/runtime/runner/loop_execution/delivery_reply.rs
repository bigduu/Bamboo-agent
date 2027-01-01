use bamboo_agent_core::{Message, Role, Session};
use bamboo_domain::{session::history::is_hidden_from_ui, MessagePhase};
use bamboo_orchestration::managed_session::{completed_delivery_update, CompletedDeliveryUpdate};
use serde_json::Value;

#[derive(Default)]
pub(super) struct DeliveryReplies {
    pub(super) private_reply: bool,
    pub(super) direct: bool,
    reports: Vec<DeliveryReport>,
}

struct DeliveryReport {
    update: CompletedDeliveryUpdate,
    git_verification: Option<&'static str>,
}

impl DeliveryReplies {
    pub(super) fn pending(&self) -> bool {
        !self.reports.is_empty()
    }

    /// Only a fresh, entirely verified Inbox batch can replace inference.
    /// Rebuild the board to bind each input, Manager birth and run, and to
    /// exclude deliveries already acknowledged by the visible writer.
    pub(super) fn host_summary(
        &self,
        session: &Session,
        admitted: &[Message],
    ) -> Option<super::super::round_lifecycle::RoundLlmExecutionOutput> {
        use super::super::round_lifecycle::{RoundLlmExecutionOutput, RoundToolDispatch};
        use bamboo_orchestration::managed_session::board::WorkerBoard;
        if !self.private_reply
            || admitted.is_empty()
            || self.reports.len() != admitted.len()
            || self.reports.iter().any(|r| !r.update.verified_goal)
        {
            return None;
        }
        let pending =
            WorkerBoard::read(session, session.messages.len()).pending_goal_reports(session);
        if pending.len() != admitted.len() {
            return None;
        }
        for (row, report) in admitted.iter().zip(&self.reports) {
            let update = &report.update;
            if row.id != update.source_id
                || !pending.iter().any(|p| {
                    p.verified_goal
                        && p.source_id == row.id
                        && p.target_session_id == update.target_session_id
                        && p.run_id == update.run_id
                        && p.report == update.report
                })
            {
                return None;
            }
        }
        let content = self
            .reports
            .iter()
            .map(|r| r.update.report.as_str())
            .collect::<Vec<_>>()
            .join("\n\n");
        if content.len() > 4096 {
            return None;
        }
        Some(RoundLlmExecutionOutput::host(
            crate::runtime::stream::handler::StreamHandlingOutput {
                content,
                ..Default::default()
            },
            RoundToolDispatch {
                host_tool_origin: Some("host_goal_delivery"),
                ..Default::default()
            },
        ))
    }

    pub(super) fn observe_admission(
        &mut self,
        session: &Session,
        opening_without_human: bool,
        admitted: &[Message],
    ) {
        if admitted.is_empty() || session.supervisor_incarnation_id().is_none() {
            return;
        }
        let updates = admitted
            .iter()
            .map(|message| completed_delivery_update(message, &session.id));
        if self.pending() {
            self.extend(updates.flatten());
            if self.private_reply && admitted.iter().any(admitted_human_input) {
                self.private_reply = false;
            }
        } else if opening_without_human && !self.pending() {
            if let Some(opening) = updates.collect::<Option<Vec<_>>>() {
                self.private_reply = true;
                self.extend(opening);
            }
        }
    }

    /// Reconcile at the normal final writer, including runs opened by a
    /// different message. Leave the user's answer and privacy mode alone.
    pub(super) fn recover_goals(&mut self, session: &Session) {
        use bamboo_orchestration::managed_session::board::WorkerBoard;
        if session.supervisor_incarnation_id().is_some()
            && session.messages.iter().any(|row| {
                row.role == Role::Assistant
                    && row.tool_calls.iter().flatten().any(|c| {
                        c.function.name == "session_control"
                            && c.function.arguments.contains("\"goal\"")
                    })
            })
        {
            self.extend(
                WorkerBoard::read(session, session.messages.len()).pending_goal_reports(session),
            );
        }
    }

    fn extend(&mut self, updates: impl IntoIterator<Item = CompletedDeliveryUpdate>) {
        for update in updates {
            if !self.reports.iter().any(|report| {
                report.update.target_session_id == update.target_session_id
                    && report.update.run_id == update.run_id
            }) {
                self.reports.push(DeliveryReport {
                    update,
                    git_verification: None,
                });
            }
        }
    }

    pub(super) fn observe_tool_batch(&mut self, messages: &[Message]) {
        if !self.pending() {
            return;
        }
        let calls = messages
            .iter()
            .filter(|message| message.role == Role::Assistant)
            .flat_map(|message| message.tool_calls.iter().flatten())
            .filter(|call| call.function.name == "session_control");
        for call in calls {
            let Ok(arguments) = serde_json::from_str::<Value>(&call.function.arguments) else {
                continue;
            };
            if arguments["action"] != "verify_delivery" {
                continue;
            }
            let Some(report) = self.reports.iter_mut().find(|report| {
                arguments["target_ref"]["session_id"].as_str()
                    == Some(report.update.target_session_id.as_str())
                    && arguments["expected_run_id"].as_str() == Some(report.update.run_id.as_str())
            }) else {
                continue;
            };
            let Some(receipt) = messages
                .iter()
                .find(|message| {
                    message.role == Role::Tool
                        && message.tool_success == Some(true)
                        && message.tool_call_id.as_deref() == Some(call.id.as_str())
                })
                .and_then(|result| serde_json::from_str::<Value>(&result.content).ok())
            else {
                continue;
            };
            if receipt["target_session_id"].as_str()
                != Some(report.update.target_session_id.as_str())
                || receipt["run_id"].as_str() != Some(report.update.run_id.as_str())
            {
                continue;
            }
            use bamboo_orchestration::managed_session::board::{
                GIT_UNAVAILABLE, PATHS_MISSING, PATHS_VERIFIED,
            };
            report.git_verification = match receipt["status"].as_str() {
                Some("paths_verified") => Some(PATHS_VERIFIED),
                Some("paths_missing") => Some(PATHS_MISSING),
                Some("unavailable") => Some(GIT_UNAVAILABLE),
                _ => report.git_verification,
            };
        }
    }

    pub(super) fn into_message(self) -> Option<Message> {
        if !self.pending() {
            return None;
        }
        // The display copy is durable. An authenticated source list allows
        // request projection to suppress exactly these duplicated reports.
        use bamboo_orchestration::managed_session::board::{DELIVERY_CHECKS, DELIVERY_SOURCES};
        let sources: Vec<_> = self
            .reports
            .iter()
            .map(|r| r.update.source_id.clone())
            .collect();
        let mut metadata = serde_json::json!({(DELIVERY_SOURCES):sources});
        if self.direct && self.private_reply && self.reports.iter().all(|r| r.update.verified_goal)
        {
            metadata["tool_origin"] = serde_json::json!("host_goal_delivery");
        }
        if self.reports.iter().any(|r| r.git_verification.is_some()) {
            let checks: Vec<_> = self.reports.iter().map(|r| r.git_verification).collect();
            metadata[DELIVERY_CHECKS] = serde_json::json!(checks);
        }
        let text = self
            .reports
            .into_iter()
            .map(|report| match report.git_verification {
                Some(verification) => format!("{}\n\n{verification}", report.update.report),
                None => report.update.report,
            })
            .collect::<Vec<_>>()
            .join("\n\n");
        let mut reply = Message::assistant(text, None);
        reply.metadata = Some(metadata);
        Some(reply)
    }
}

fn admitted_human_input(message: &Message) -> bool {
    message
        .metadata_value("session_message")
        .and_then(|marker| {
            serde_json::from_value::<bamboo_domain::SessionMessageEnvelope>(marker.clone()).ok()
        })
        .is_some_and(|envelope| envelope.is_human_interactive_input())
}

/// A Host may admit a mixed inbox prefix before the engine opens its first
/// round. Check the open transcript turn directly even when that prefix cannot
/// be represented by the separate Skill input projection.
pub(super) fn opening_has_human_input(session: &Session) -> bool {
    session
        .messages
        .iter()
        .rev()
        .take_while(|message| {
            !(message.role == Role::Assistant
                && message.tool_calls.as_ref().is_none_or(Vec::is_empty)
                && message.phase != Some(MessagePhase::Commentary)
                && !is_hidden_from_ui(message))
        })
        .any(human_input)
}

pub(in crate::runtime::runner) fn human_input(message: &Message) -> bool {
    message.role == Role::User
        && if message.metadata_value("session_message").is_some() {
            admitted_human_input(message)
        } else {
            !is_hidden_from_ui(message) && message.metadata_value("runtime_kind").is_none()
        }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_agent_core::tools::ToolCall;
    use bamboo_domain::{
        SessionAuthorityIdentity, SessionMessageContent, SessionMessageEnvelope, SessionMessageId,
        SessionRuntimeInstruction, DEFAULT_SUPERVISOR_SESSION_ID,
    };
    use serde_json::json;

    fn supervisor() -> Session {
        let mut session = Session::new(DEFAULT_SUPERVISOR_SESSION_ID, "fixture");
        session.authority_identity = SessionAuthorityIdentity::Supervisor {
            incarnation_id: uuid::Uuid::new_v4(),
        };
        session
    }

    fn completion(parent: &Session, run: &str, result: &str) -> Message {
        SessionMessageEnvelope::runtime_instruction(
            SessionMessageId::stable("managed-completion", &json!(run)),
            "supervised_root_outcome".into(),
            parent.id.clone(),
            SessionRuntimeInstruction::with_content(
                "supervised_root_outcome_v1".into(),
                SessionMessageContent::text(format!(
                    "# Managed Session handoff\n- Worker report text: {}",
                    json!(result),
                )),
                Some(json!({"status":"completed", "target_session_id":"worker", "run_id":run})),
            ),
            parent.created_at,
            None,
        )
        .to_provider_message()
        .unwrap()
    }

    #[test]
    fn a_later_completion_survives_a_human_taking_over_the_reply() {
        let parent = supervisor();
        let first = completion(&parent, "first-run", "First result");
        let second = completion(&parent, "second-run", "Second result");
        let human = SessionMessageEnvelope::user_input(&parent.id, "Answer this new question.")
            .to_provider_message()
            .unwrap();
        let mut mixed = DeliveryReplies::default();
        mixed.observe_admission(&parent, true, &[first.clone(), human.clone()]);
        assert!(!mixed.pending());

        let mut delivery = DeliveryReplies::default();
        delivery.observe_admission(&parent, true, std::slice::from_ref(&first));
        assert!(delivery.private_reply);
        delivery.observe_admission(&parent, false, &[first, second, human]);
        assert!(!delivery.private_reply);
        let third = completion(&parent, "third-run", "Third result");
        delivery.observe_admission(&parent, false, &[third]);
        let report = delivery.into_message().unwrap().content;
        assert_eq!(report.matches("First result").count(), 1);
        assert_eq!(report.matches("Second result").count(), 1);
        assert_eq!(report.matches("Third result").count(), 1);
        assert!(!report.contains("new question"));
    }

    #[test]
    fn a_pre_admitted_human_turn_keeps_its_reply_when_a_later_completion_is_admitted() {
        let mut parent = supervisor();
        parent.add_message(Message::assistant("Previous reply", None));
        let human = SessionMessageEnvelope::user_input(&parent.id, "Answer the current question.")
            .to_provider_message()
            .unwrap();
        parent.add_message(human);
        let first = completion(&parent, "first-run", "First delivery");
        parent.add_message(first);
        let later = completion(&parent, "second-run", "Second delivery");

        let mut delivery = DeliveryReplies::default();
        delivery.observe_admission(
            &parent,
            !opening_has_human_input(&parent),
            std::slice::from_ref(&later),
        );
        assert!(!delivery.pending());
        parent.add_message(Message::assistant("Answer to the current question.", None));
        delivery.observe_admission(&parent, !opening_has_human_input(&parent), &[later]);
        assert!(delivery.private_reply);
    }

    #[test]
    fn a_runtime_continuation_does_not_count_as_opening_human_input() {
        let mut parent = supervisor();
        parent.add_message(Message::assistant("Previous reply", None));
        let mut continuation = Message::user("A Stop hook requests another round.");
        continuation.metadata = Some(json!({"runtime_kind": "stop_hook_continuation"}));
        assert!(!is_hidden_from_ui(&continuation));
        parent.add_message(continuation);
        let report = Message::assistant("First Worker report", None);
        parent.add_message(Message {
            phase: Some(MessagePhase::Commentary),
            ..report
        });
        let mut delivery = DeliveryReplies::default();
        delivery.observe_admission(
            &parent,
            !opening_has_human_input(&parent),
            &[completion(&parent, "second-run", "Second delivery")],
        );
        assert!(delivery.private_reply);
        parent.add_message(Message::user("An older direct chat message."));
        assert!(opening_has_human_input(&parent));
    }

    #[test]
    fn git_verification_requires_a_matching_tool_call_and_receipt_for_the_current_run() {
        let parent = supervisor();
        let mut delivery = DeliveryReplies::default();
        delivery.observe_admission(
            &parent,
            true,
            &[completion(&parent, "run", "Worker result")],
        );
        let call = Message::assistant(
            "",
            Some(vec![ToolCall::function(
                "verify",
                "session_control",
                json!({
                    "action":"verify_delivery",
                    "target_ref":{"session_id":"worker"},
                    "expected_run_id":"run"
                })
                .to_string(),
            )]),
        );
        let result = |run, status| {
            Message::tool_result_with_status(
                "verify",
                json!({"target_session_id":"worker","run_id":run,"status":status}).to_string(),
                true,
            )
        };
        delivery.observe_tool_batch(&[call.clone(), result("run", "paths_missing")]);
        delivery.observe_tool_batch(&[call, result("stale-run", "paths_verified")]);
        let report = delivery.into_message().unwrap().content;
        assert!(report.contains("Some reported paths are absent"));
        assert!(!report.contains("were verified"));
    }
}
