//! One-shot ACP permission requests for a single running prompt.

use super::super::{prompt_messages, saved_approval, Approval};
use super::{
    workspace, Endpoint, RunControl, SessionId, SessionNotification, SessionUpdate, ToolCallStatus,
    ToolCallUpdate, ToolCallUpdateFields,
};
use agent_client_protocol::v1::schema::{
    PermissionOption, PermissionOptionKind, RequestPermissionOutcome, RequestPermissionRequest,
    RequestPermissionResponse,
};
use agent_client_protocol::v1::ConnectionTo;
use agent_client_protocol::Client;
use bamboo_agent_core::{AgentEvent, PendingQuestion};
use std::time::Duration;
use tokio::sync::oneshot;
use uuid::Uuid;

// A single FIFO ensures the editor sees the pending tool before the question.
pub(in crate::headless) enum Frame {
    Event(AgentEvent),
    Review(Review),
}

pub(in crate::headless) struct Review {
    session: String,
    prompt: String,
    generation: String,
    display: PendingQuestion,
    answer: oneshot::Sender<String>,
}

/// The headless driver owns the deadline and the typed decision. Only relay
/// choices from its redacted Host view, never an arbitrary clarification.
pub(in crate::headless) async fn ask(
    control: &RunControl,
    session: &str,
    prompt: &str,
    display: &PendingQuestion,
    approval: &Approval,
) -> Option<String> {
    let (answer, receive) = oneshot::channel();
    control
        .events
        .as_ref()?
        .send(Frame::Review(Review {
            session: session.into(),
            prompt: prompt.into(),
            generation: approval.generation().into(),
            display: display.clone(),
            answer,
        }))
        .ok()?;
    receive.await.ok()
}

impl Review {
    async fn current(&self, endpoint: &Endpoint, workspace: &workspace::Workspace) -> bool {
        let Some(session) = endpoint
            .state
            .storage
            .load_session(&self.session)
            .await
            .ok()
            .flatten()
        else {
            return false;
        };
        let Some(message) = saved_approval(&session) else {
            return false;
        };
        session.id == self.session
            && message.tool_call_id.as_deref() == Some(self.display.tool_call_id.as_str())
            && bamboo_domain::permission_request_generation(message).as_deref()
                == Some(self.generation.as_str())
            && prompt_messages(&session, &self.prompt)
                .is_some_and(|messages| messages.iter().any(|item| std::ptr::eq(item, message)))
            && workspace::matches_saved(
                &session,
                endpoint.args.project_id.as_ref(),
                &workspace.execution,
            )
            && workspace.validate(endpoint).is_ok()
    }

    pub(super) async fn present(
        self,
        endpoint: &Endpoint,
        workspace: &workspace::Workspace,
        connection: &ConnectionTo<Client>,
        session: &SessionId,
        turn: Uuid,
        control: &RunControl,
    ) {
        if !self.current(endpoint, workspace).await
            || self.answer.is_closed()
            || control.cancellation.is_cancelled()
        {
            return;
        }
        let call = format!("{turn}:{}", self.display.tool_call_id);
        let mut choices = Vec::new();
        for name in &self.display.options {
            let (label, kind) = match name.as_str() {
                "Approve" => ("Allow once", PermissionOptionKind::AllowOnce),
                "Deny" => ("Reject once", PermissionOptionKind::RejectOnce),
                _ => return,
            };
            // Different opaque options even for a reused provider tool-call ID.
            choices.push((
                PermissionOption::new(Uuid::new_v4().to_string(), label, kind),
                name.as_str(),
            ));
        }
        let request = RequestPermissionRequest::new(
            session.clone(),
            ToolCallUpdate::new(
                call.clone(),
                ToolCallUpdateFields::new()
                    .title(self.display.question.clone())
                    .status(ToolCallStatus::Pending),
            ),
            choices.iter().map(|(option, _)| option.clone()).collect(),
        );
        let answer = wait_for_choice(
            &choices,
            connection.send_request(request).block_task(),
            || {
                let update = ToolCallUpdate::new(
                    call,
                    ToolCallUpdateFields::new()
                        .status(ToolCallStatus::Pending)
                        .content(vec![
                            "Still waiting for approval. This request expires after 30 minutes."
                                .into(),
                        ]),
                );
                connection.send_notification(SessionNotification::new(
                    session.clone(),
                    SessionUpdate::ToolCallUpdate(update),
                ))
            },
            &control.cancellation,
        )
        .await;
        if let Some(choice) = answer {
            if self.current(endpoint, workspace).await && !control.cancellation.is_cancelled() {
                let _ = self.answer.send(choice);
            }
        }
    }
}

/// The client can select only an option issued for this occurrence. A missing
/// reply can expire to a single denial if the Host offered that choice.
async fn wait_for_choice(
    choices: &[(PermissionOption, &str)],
    response: impl std::future::Future<
        Output = Result<RequestPermissionResponse, agent_client_protocol::Error>,
    >,
    remind: impl FnOnce() -> Result<(), agent_client_protocol::Error>,
    cancel: &tokio_util::sync::CancellationToken,
) -> Option<String> {
    let start = tokio::time::Instant::now();
    let mut reminder = Some(remind);
    tokio::pin!(response);
    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return None,
            _ = tokio::time::sleep_until(start + Duration::from_secs(30 * 60)) => {
                return choices.iter().find(|(_, name)| *name == "Deny").map(|(_, name)| (*name).to_owned());
            }
            result = &mut response => match result.ok()?.outcome {
                RequestPermissionOutcome::Selected(selected) => {
                    return choices.iter().find(|(option, _)| option.option_id == selected.option_id)
                        .map(|(_, name)| (*name).to_owned());
                }
                RequestPermissionOutcome::Cancelled => {
                    cancel.cancel();
                    return None;
                }
                _ => return None,
            },
            _ = tokio::time::sleep_until(start + Duration::from_secs(15 * 60)), if reminder.is_some() => {
                let notify = reminder.take()?;
                if notify().is_err() {
                    cancel.cancel();
                    return None;
                }
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn unanswered_review_reminds_once_and_can_only_expire_to_an_offered_denial() {
    use tokio::time::Instant;
    let choices = [
        (
            PermissionOption::new("a", "Allow once", PermissionOptionKind::AllowOnce),
            "Approve",
        ),
        (
            PermissionOption::new("d", "Reject once", PermissionOptionKind::RejectOnce),
            "Deny",
        ),
    ];
    for (count, expected) in [(2, Some("Deny")), (1, None)] {
        let start = Instant::now();
        let mut reminded = None;
        let result = wait_for_choice(
            &choices[..count],
            std::future::pending(),
            || {
                reminded = Some(start.elapsed());
                Ok(())
            },
            &Default::default(),
        )
        .await;
        assert_eq!(reminded, Some(Duration::from_secs(15 * 60)));
        assert_eq!(start.elapsed(), Duration::from_secs(30 * 60));
        assert_eq!(result.as_deref(), expected);
    }
}
