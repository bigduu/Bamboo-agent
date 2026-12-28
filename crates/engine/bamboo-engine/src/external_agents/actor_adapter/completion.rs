//! Publishing a remote transcript, retaining its broker receipt, and finishing
//! a plain activation each require a different proof.
use super::*;

type Reply = crate::runtime::runner::Result<Option<String>>;

fn drive_error_code(error: &AgentError) -> &str {
    match error {
        AgentError::LLM(message) if message.starts_with("actor event") => "actor_event",
        AgentError::LLM(message) if message.starts_with("remote_actor") => "remote_actor",
        AgentError::LLM(message) if message.starts_with("remote_environment") => {
            if message.len() <= 128
                && message
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
            {
                message.as_str()
            } else {
                "environment"
            }
        }
        AgentError::LLM(message) if message.contains("permission posture") => "permission_posture",
        AgentError::LLM(message) if message.contains("broker") => "broker",
        AgentError::LLM(_) => "other_llm",
        AgentError::WorkerUnresponsive(_) => "unresponsive",
        AgentError::Cancelled => "cancelled",
        _ => "other",
    }
}

pub(super) async fn remote_reply(
    lease: &ActivePlacementLease,
    session: &mut Session,
    strict_history_required: bool,
    result: Reply,
) -> Reply {
    let mut result = if lease.lost() {
        Err(remote_broker_unavailable())
    } else {
        result
    };
    if !strict_history_required {
        if let Ok(Some(reply)) = &result {
            if !reply.is_empty() {
                if let Err(error) = append_fenced_remote_reply(
                    lease.actor_store.as_ref(),
                    &lease.fence,
                    session,
                    reply,
                )
                .await
                {
                    result = Err(error);
                }
            }
        }
    }
    if let Err(error) = &result {
        let code = drive_error_code(error);
        tracing::warn!(stage = "actor_drive", code, "remote actor run failed");
    }

    result
}

impl ActorChildRunner {
    // Keep only a fully processed broker terminal's exact mailbox
    // receipts alive until the SDK has saved this Child's canonical
    // transcript and final status. No run fence means no Host proof.

    pub(super) async fn retain_terminal_link(
        &self,
        session: &Session,
        run_id: Option<&str>,
        client: Box<dyn bamboo_subagent::ChildLink>,
        strict_history: Option<StrictTerminalHistory>,
        strict_history_required: bool,
    ) -> Result<(), AgentError> {
        if !client.has_pending_durable_terminal() {
            return Ok(());
        }
        // A Worker-local transcript is not Host checkpoint proof.
        let Some(run_id) = run_id else {
            return Ok(());
        };
        let key = (session.id.clone(), session.created_at, run_id.to_owned());
        let host_nested_wait_handoff = session
            .metadata
            .get("runtime.actor_nested_wait_handoff")
            .is_some_and(|value| value == "true");
        let mut pending = self.pending_durable_links.lock().await;
        if pending.contains_key(&key) {
            return Err(AgentError::LLM(
                "child broker terminal receipt already awaits Host checkpoint".into(),
            ));
        }
        pending.insert(
            key,
            PendingDurableChildLink {
                link: client,
                host_nested_wait_handoff,
                strict_history,
                strict_history_required,
                strict_history_committed: false,
            },
        );

        Ok(())
    }
}

impl PlainActorActivation {
    pub(super) async fn finish_reply(
        &self,
        session: &mut Session,
        result: Reply,
        readonly_messages: Option<Vec<bamboo_agent_core::Message>>,
        event_tx: &mpsc::Sender<AgentEvent>,
        observer: Option<&dyn ActorEventObserver>,
    ) -> Result<(), AgentError> {
        let text = match result {
            Ok(Some(text)) if !text.is_empty() => text,
            other => {
                let outcome = if matches!(&other, Err(AgentError::Cancelled)) {
                    ActorActivationFinish::Cancelled
                } else {
                    ActorActivationFinish::Failed
                };
                self.finish(outcome).await?;
                return match other {
                    Err(error) => Err(error),
                    _ => Err(plain_actor_unsupported()),
                };
            }
        };
        let committed = if let Some(messages) = readonly_messages {
            self.append_readonly(session, messages, event_tx).await
        } else {
            self.append_reply(session, text, event_tx)
                .await
                .map_err(|error| error.to_string())
        };
        match committed {
            Ok(()) => {
                self.finish_with_observer(ActorActivationFinish::Succeeded, observer)
                    .await
            }
            Err(error) => {
                // OutcomeUnconfirmed is an error, never ordinary-save fallback.
                let _ = self.finish(ActorActivationFinish::Failed).await;
                Err(AgentError::LLM(format!(
                    "actor reply commit failed: {error}"
                )))
            }
        }
    }

    async fn append_readonly(
        &self,
        session: &mut Session,
        messages: Vec<bamboo_agent_core::Message>,
        event_tx: &mpsc::Sender<AgentEvent>,
    ) -> Result<(), String> {
        let committed = self
            .store
            .append_actor_transcript(bamboo_storage::ActorTranscriptAppend {
                fence: self.fence.clone(),
                expected_created_at: self.created_at,
                expected_conversation_generation: self.conversation_generation.clone(),
                expected_messages: session.messages.clone(),
                expected_provider_transcript: self.provider_transcript.clone(),
                messages: messages.clone(),
                native_groups: Vec::new(),
            })
            .await
            .map_err(|e| e.to_string())?;
        *session = committed;
        for message in messages {
            let _ = event_tx
                .send(AgentEvent::message_appended(&session.id, &message))
                .await;
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remote_diagnostics_only_keep_bounded_environment_codes() {
        let prefix = "remote_environment_";
        let valid = format!("{prefix}{}", "a".repeat(128 - prefix.len()));
        let at_limit = AgentError::LLM(valid.clone());
        assert_eq!(drive_error_code(&at_limit), valid.as_str());
        for suffix in ["body with spaces", "/private", "BAD", "状态", "line\n2"] {
            assert_eq!(
                drive_error_code(&AgentError::LLM(format!("{prefix}{suffix}"))),
                "environment"
            );
        }
        assert_eq!(
            drive_error_code(&AgentError::LLM(format!("{valid}x"))),
            "environment"
        );
        assert_eq!(drive_error_code(&AgentError::Cancelled), "cancelled");
    }
}
