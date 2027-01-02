use bamboo_agent_core::{Message, Role, Session};
use bamboo_domain::{session::history::is_hidden_from_ui, MessagePhase};
use bamboo_orchestration::managed_session::board::{PublishedDelivery, WorkerBoard};
use bamboo_orchestration::managed_session::{completed_delivery_update, CompletedDeliveryUpdate};
use serde_json::Value;

#[derive(Default)]
pub(super) struct DeliveryReplies {
    pub(super) private_reply: bool,
    reports: Vec<DeliveryReport>,
}

struct DeliveryReport {
    update: CompletedDeliveryUpdate,
    published: Option<PublishedDelivery>,
    git_verification: Option<&'static str>,
}

impl DeliveryReplies {
    pub(super) fn pending(&self) -> bool {
        !self.reports.is_empty()
    }

    pub(super) fn duplicate_opening(&self) -> bool {
        self.private_reply && self.pending() && self.reports.iter().all(|r| r.published.is_some())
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
            self.extend_admitted(session, updates.flatten());
            if self.private_reply && admitted.iter().any(admitted_human_input) {
                self.private_reply = false;
            }
        } else if opening_without_human && !self.pending() {
            if let Some(opening) = updates.collect::<Option<Vec<_>>>() {
                self.private_reply = true;
                self.extend_admitted(session, opening);
            }
        }
    }

    /// Reconcile at the normal final writer, including runs opened by a
    /// different message. Leave the user's answer and privacy mode alone.
    pub(super) fn recover_goals(&mut self, session: &Session) {
        if session.supervisor_incarnation_id().is_some()
            && session.messages.iter().any(|row| {
                row.role == Role::Assistant
                    && row.tool_calls.iter().flatten().any(|c| {
                        c.function.name == "session_control"
                            && c.function.arguments.contains("\"goal\"")
                    })
            })
        {
            let board = WorkerBoard::read(session, session.messages.len());
            self.extend(board.pending_goal_reports(session), &board);
        }
    }

    fn extend_admitted(
        &mut self,
        session: &Session,
        updates: impl IntoIterator<Item = CompletedDeliveryUpdate>,
    ) {
        let mut updates = updates.into_iter().peekable();
        if updates.peek().is_none() {
            return;
        }
        let board = WorkerBoard::read(session, session.messages.len());
        self.extend(updates, &board);
    }

    fn extend(
        &mut self,
        updates: impl IntoIterator<Item = CompletedDeliveryUpdate>,
        board: &WorkerBoard,
    ) {
        for update in updates {
            let published = board.published_delivery(&update.source_id);
            if let Some(previous) = self.reports.iter_mut().find(|r| {
                r.update.same_evidence(&update)
                    || (r.update.same_completion(&update) && r.update.available != update.available)
            }) {
                if !previous.update.available && update.available {
                    previous.update = update;
                    previous.published = published;
                }
                continue;
            }
            self.reports.push(DeliveryReport {
                update,
                published,
                git_verification: None,
            });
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

    pub(super) fn into_message(mut self) -> Option<Message> {
        // Keep the receipt selectable until tool verification has settled.
        self.reports.retain(|r| match &r.published {
            None => true,
            Some(copy) => {
                r.git_verification.is_some() && r.git_verification != copy.verification.as_deref()
            }
        });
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

    fn admitted(parent: &mut Session, n: u64, run: &str, result: &str) -> Message {
        admitted_with(parent, n, run, result, |_| {})
    }

    fn admitted_with(
        parent: &mut Session,
        n: u64,
        run: &str,
        result: &str,
        change: impl FnOnce(&mut Value),
    ) -> Message {
        let supervisor = bamboo_domain::SupervisorReference {
            session_id: parent.id.clone(),
            incarnation_id: parent.supervisor_incarnation_id().unwrap(),
        };
        let mut data = json!({
            "target_session_id":"worker","target_created_at":parent.created_at,
            "run_id":run,"sequence":1,"status":"completed",
            "inputs":[{"receipt_id":format!("input-{n}"),"generation":n,"operation_id":format!("op-{n}")}]
        });
        change(&mut data);
        let reference = data.as_object_mut().unwrap().remove("final_message");
        // Keep this independent of the production constructor to pin the wire ID.
        let id = SessionMessageId::stable(
            "supervised-root-outcome:v1",
            &json!({"supervisor":supervisor,"supervisor_created_at":parent.created_at,"outcome":data}),
        );
        if let Some(reference) = reference {
            data["final_message"] = reference;
        }
        parent.session_inbox_admission_mut().record(id.clone(), n);
        let notice = SessionMessageEnvelope::runtime_instruction(
            id,
            "supervised_root_outcome".into(),
            parent.id.clone(),
            SessionRuntimeInstruction::with_content(
                "supervised_root_outcome_v1".into(),
                SessionMessageContent::text(format!(
                    "# Managed Session handoff\n- Worker report text: {}",
                    json!(result)
                )),
                Some(data),
            ),
            parent.created_at,
            Some(format!("op-{n}")),
        )
        .to_provider_message()
        .unwrap();
        parent.add_message(notice.clone());
        notice
    }

    fn opening(session: &Session, messages: &[Message]) -> DeliveryReplies {
        let mut delivery = DeliveryReplies::default();
        delivery.observe_admission(session, true, messages);
        delivery
    }

    #[test]
    fn only_a_committed_display_copy_covers_another_receipt_across_restarts() {
        let mut parent = supervisor();
        let first = admitted(&mut parent, 1, "run", "sample result");
        let second = admitted(&mut parent, 2, "run", "sample result");
        let one = std::slice::from_ref(&first);
        let two = std::slice::from_ref(&second);
        let mut staggered = opening(&parent, one);
        staggered.observe_admission(&parent, false, two);
        for delivery in [
            staggered,
            opening(&parent, &[first.clone(), second.clone()]),
        ] {
            assert_eq!(
                delivery
                    .into_message()
                    .unwrap()
                    .content
                    .matches("sample result")
                    .count(),
                1
            );
        }
        let first_reply = opening(&parent, one).into_message().unwrap();
        assert!(opening(&parent, two).into_message().is_some());
        // Only the first receipt was present when this display copy was saved.
        parent.messages.pop();
        parent.add_message(first_reply);
        let mut restored: Session = serde_json::from_value(json!(parent)).unwrap();
        restored.add_message(second.clone());
        assert!(opening(&restored, two).into_message().is_none());
        let next = admitted(&mut restored, 3, "next", "sample result");
        assert!(opening(&restored, &[next]).into_message().is_some());
        let changed = admitted(&mut restored, 4, "run", "changed evidence");
        assert!(opening(&restored, &[changed]).into_message().is_some());
        restored.messages[1].content.push('!');
        assert!(opening(&restored, two).into_message().is_some());
    }

    #[test]
    fn a_retained_display_copy_outlives_the_bounded_admission_cursor() {
        use bamboo_domain::session::inbox::SESSION_INBOX_ADMITTED_CAPACITY;
        let mut parent = supervisor();
        let first = admitted(&mut parent, 1, "run", "result");
        let reply = opening(&parent, std::slice::from_ref(&first))
            .into_message()
            .unwrap();
        parent.add_message(reply);
        let last = SESSION_INBOX_ADMITTED_CAPACITY as u64 + 1;
        for n in 2..=last {
            parent
                .session_inbox_admission_mut()
                .record(SessionMessageId::new(), n);
        }
        let mut restored: Session = serde_json::from_value(json!(parent)).unwrap();
        assert!(!restored
            .session_inbox_admission()
            .unwrap()
            .contains_str(&first.id));
        let second = admitted(&mut restored, last + 1, "run", "result");
        let two = std::slice::from_ref(&second);
        assert!(opening(&restored, two).duplicate_opening());
        restored.messages[0].content.push('!');
        assert!(!opening(&restored, two).duplicate_opening());
    }

    #[test]
    fn duplicate_proof_is_local_to_the_supervisor_and_exact_worker_lifetime() {
        let mut parent = supervisor();
        let first = admitted(&mut parent, 1, "run", "result");
        let report = opening(&parent, &[first]).into_message().unwrap();
        parent.add_message(report);
        let second = admitted(&mut parent, 2, "run", "result");
        let two = std::slice::from_ref(&second);
        assert!(opening(&parent, two).duplicate_opening());
        let mut replacement = parent.clone();
        replacement.authority_identity = SessionAuthorityIdentity::Supervisor {
            incarnation_id: uuid::Uuid::new_v4(),
        };
        assert!(!opening(&replacement, two).duplicate_opening());
        let mut mismatched = parent.clone();
        mismatched.created_at += chrono::Duration::seconds(1);
        assert!(!opening(&mismatched, two).duplicate_opening());
        let mut hidden = parent.clone();
        hidden.messages[1].metadata.as_mut().unwrap()["hidden_from_ui"] = json!(true);
        assert!(!opening(&hidden, two).duplicate_opening());

        let birth = parent.created_at + chrono::Duration::seconds(1);
        let other_worker = admitted_with(&mut parent, 3, "run", "result", |data| {
            data["target_created_at"] = json!(birth)
        });
        let other_fact = admitted_with(&mut parent, 4, "run", "result", |data| {
            data["sequence"] = json!(2)
        });
        let other_message = admitted_with(&mut parent, 5, "run", "result", |data| {
            data["final_message"] = json!({"message_id":"other","content_sha256":"a".repeat(64)})
        });
        let mixed = opening(
            &parent,
            &[second.clone(), other_worker, other_fact, other_message],
        );
        assert_eq!(
            mixed
                .into_message()
                .unwrap()
                .content
                .matches("result")
                .count(),
            3
        );

        let human = SessionMessageEnvelope::user_input(&parent.id, "Repeat the result")
            .to_provider_message()
            .unwrap();
        assert!(!opening(&parent, &[second.clone(), human]).private_reply);
        for (subsystem, instruction) in [
            ("supervised_root_outcome", "managed_root_blocker_v1"),
            (
                "supervisor_approval_handoff",
                "supervisor_approval_handoff_v1",
            ),
        ] {
            let other = SessionMessageEnvelope::runtime_instruction(
                SessionMessageId::new(),
                subsystem.into(),
                parent.id.clone(),
                SessionRuntimeInstruction::with_content(
                    instruction.into(),
                    SessionMessageContent::text("Act on this"),
                    None,
                ),
                parent.created_at,
                None,
            )
            .to_provider_message()
            .unwrap();
            assert!(!opening(&parent, &[second.clone(), other]).private_reply);
        }
    }

    #[test]
    fn an_available_report_can_replace_an_unavailable_report() {
        let mut parent = supervisor();
        let missing = admitted(&mut parent, 1, "run", "");
        let available = admitted(&mut parent, 2, "run", "sample result");
        let mut delivery = opening(&parent, std::slice::from_ref(&missing));
        delivery.observe_admission(&parent, false, std::slice::from_ref(&available));
        assert!(delivery
            .into_message()
            .unwrap()
            .content
            .contains("sample result"));
        let reply = opening(&parent, &[missing]).into_message().unwrap();
        parent.add_message(reply);
        assert!(opening(&parent, &[available])
            .into_message()
            .unwrap()
            .content
            .contains("sample result"));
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
        let mut parent = supervisor();
        let first = admitted(&mut parent, 1, "run", "Worker result");
        let reply = opening(&parent, &[first]).into_message().unwrap();
        parent.add_message(reply);
        let second = admitted(&mut parent, 2, "run", "Worker result");
        let mut delivery = opening(&parent, &[second]);
        assert!(delivery.duplicate_opening());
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
