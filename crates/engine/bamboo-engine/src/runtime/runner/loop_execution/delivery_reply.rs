use bamboo_agent_core::{Message, Role, Session};
use bamboo_domain::{session::history::is_hidden_from_ui, MessagePhase};
use bamboo_orchestration::managed_session::{completed_delivery_update, CompletedDeliveryUpdate};
use serde_json::Value;

#[derive(Default)]
pub(super) struct DeliveryReplies {
    pub(super) private_reply: bool,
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
            report.git_verification = match receipt["status"].as_str() {
                Some("paths_verified") => {
                    Some("The reported paths were verified in the claimed Git revision.")
                }
                Some("paths_missing") => {
                    Some("Some reported paths are absent from the claimed Git revision.")
                }
                Some("unavailable") => Some("Git verification was unavailable for this delivery."),
                _ => report.git_verification,
            };
        }
    }

    pub(super) fn into_message(self) -> Option<Message> {
        if !self.pending() {
            return None;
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
        Some(Message::assistant(text, None))
    }
}

fn admitted_human_input(message: &Message) -> bool {
    message
        .metadata
        .as_ref()
        .and_then(|metadata| metadata.get("session_message"))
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
        .any(|message| {
            message.role == Role::User
                && if message
                    .metadata
                    .as_ref()
                    .is_some_and(|metadata| metadata.get("session_message").is_some())
                {
                    admitted_human_input(message)
                } else {
                    !is_hidden_from_ui(message)
                        && message
                            .metadata
                            .as_ref()
                            .is_none_or(|metadata| metadata.get("runtime_kind").is_none())
                }
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_agent_core::tools::{FunctionCall, ToolCall};
    use bamboo_domain::{
        SessionAuthorityIdentity, SessionMessageBody, SessionMessageContent,
        SessionMessageEnvelope, SessionMessageId, SessionMessageKind, SessionMessageSource,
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
        SessionMessageEnvelope {
            id: SessionMessageId::stable("managed-completion", &json!(run)),
            source: SessionMessageSource::Runtime {
                subsystem: "supervised_root_outcome".into(),
            },
            target_session_id: parent.id.clone(),
            kind: SessionMessageKind::RuntimeInstruction,
            body: SessionMessageBody::RuntimeInstruction(SessionRuntimeInstruction {
                instruction: "supervised_root_outcome_v1".into(),
                content: Some(SessionMessageContent::text(format!(
                    "# Managed Session handoff\n- Worker report text: {}",
                    json!(result),
                ))),
                data: Some(
                    json!({"status":"completed", "target_session_id":"worker", "run_id":run}),
                ),
                provider_message: None,
            }),
            created_at: parent.created_at,
            thread_id: None,
            in_reply_to: None,
            attempt: None,
            correlation_id: None,
        }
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
            Some(vec![ToolCall {
                id: "verify".into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "session_control".into(),
                    arguments: json!({
                        "action":"verify_delivery",
                        "target_ref":{"session_id":"worker"},
                        "expected_run_id":"run"
                    })
                    .to_string(),
                },
            }]),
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
