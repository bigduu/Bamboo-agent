//! Host ownership of server-accepted MCP tasks. The paired running receipt
//! belongs to the original provider call. A later result goes through the
//! ordinary Session inbox in the originating conversation.

use super::*;
use bamboo_agent_core::tools::{ToolResult, ToolResultFuture};
use bamboo_domain::{
    AdmissionGate, ImageUrlRef, Message, MessagePart, Role, SessionConversationFence,
    SessionMcpTaskCompletion,
};
use std::collections::HashMap;
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::CancellationToken;

const MAX_HOST_TASKS: usize = 64;
const DELIVERY_RETRY_INITIAL: Duration = Duration::from_millis(100);
const DELIVERY_RETRY_MAX: Duration = Duration::from_secs(30);

pub(super) struct McpTaskRegistry {
    pub(super) shutdown: Option<CancellationToken>,
    permits: Arc<Semaphore>,
    active: parking_lot::Mutex<HashMap<SessionMessageId, ActiveMcpTask>>,
}

impl Default for McpTaskRegistry {
    fn default() -> Self {
        Self {
            shutdown: None,
            permits: Arc::new(Semaphore::new(MAX_HOST_TASKS)),
            active: parking_lot::Mutex::new(HashMap::new()),
        }
    }
}

#[derive(Clone)]
pub(crate) struct McpTaskOwner {
    pub session_id: String,
    pub conversation: SessionConversationFence,
    pub run_id: String,
}

impl McpTaskOwner {
    fn matches(&self, session: &Session) -> bool {
        self.session_id == session.id && self.conversation.matches(session)
    }
}

struct ActiveMcpTask {
    owner: McpTaskOwner,
    cancel: CancellationToken,
}

struct McpTaskRegistration {
    messenger: Arc<SessionMessenger>,
    handle: SessionMessageId,
    _permit: OwnedSemaphorePermit,
}

impl Drop for McpTaskRegistration {
    fn drop(&mut self) {
        self.messenger.mcp_tasks.active.lock().remove(&self.handle);
    }
}

impl SessionMessenger {
    pub(crate) fn reserve_mcp_task(&self) -> Option<OwnedSemaphorePermit> {
        if self.mcp_tasks.shutdown.as_ref()?.is_cancelled()
            || !self.inbox.supports_mcp_task_completion()
        {
            return None;
        }
        self.mcp_tasks.permits.clone().try_acquire_owned().ok()
    }

    pub(crate) fn spawn_mcp_task_completion(
        self: &Arc<Self>,
        owner: McpTaskOwner,
        handle: SessionMessageId,
        call_id: String,
        execution: ToolResultFuture,
        origin_cancel: &CancellationToken,
        permit: OwnedSemaphorePermit,
    ) {
        let Some(shutdown) = self.mcp_tasks.shutdown.clone() else {
            return;
        };
        let cancel = origin_cancel.child_token();
        self.mcp_tasks.active.lock().insert(
            handle.clone(),
            ActiveMcpTask {
                owner: owner.clone(),
                cancel: cancel.clone(),
            },
        );
        let registration = McpTaskRegistration {
            messenger: self.clone(),
            handle,
            _permit: permit,
        };
        tokio::spawn(async move {
            let result = tokio::select! {
                biased;
                _ = shutdown.cancelled() => return,
                _ = cancel.cancelled() => None,
                result = execution => Some(result),
            };
            let messenger = &registration.messenger;
            // Stop and terminal publication arbitrate on the same registry.
            // A cancellation accepted here cannot turn into a wake request.
            messenger
                .mcp_tasks
                .active
                .lock()
                .remove(&registration.handle);
            let (result, intent) = match result.filter(|_| !cancel.is_cancelled()) {
                Some(result) => (result, SessionMessageDeliveryIntent::TriggerTurn),
                None => (
                    ToolResult::text(
                        false,
                        "Cancellation requested. The remote outcome is unconfirmed.",
                    ),
                    SessionMessageDeliveryIntent::QueueOnly,
                ),
            };
            let mut envelope =
                mcp_task_envelope(&owner, registration.handle.clone(), call_id, result);
            let mut retry_delay = DELIVERY_RETRY_INITIAL;
            let mut previewed = false;
            loop {
                let started = Instant::now();
                let gate = AdmissionGate::default();
                let delivery = tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => {
                        gate.cancel_if_pending();
                        return;
                    }
                    delivery = messenger.inbox.deliver_mcp_task_completion(&envelope, intent, &gate) => delivery,
                };
                match delivery {
                    Ok(receipt) => {
                        let admission = messenger.record_admission(envelope, receipt, started);
                        if intent == SessionMessageDeliveryIntent::TriggerTurn
                            && !shutdown.is_cancelled()
                        {
                            // The receipt owns wake authority once stored. The
                            // activation router reconciles a failed wake.
                            let _ = messenger
                                .activate_prepared_runtime(
                                    &admission,
                                    owner.conversation.session_created_at(),
                                )
                                .await;
                        }
                        return;
                    }
                    Err(SessionInboxError::InvalidClaim(_)) => return,
                    Err(SessionInboxError::PayloadTooLarge { limit, .. }) if !previewed => {
                        // This failure is checked before writing the receipt.
                        // Retain the terminal observation and a bounded preview.
                        previewed = true;
                        if let SessionMessageBody::RuntimeInstruction(instruction) =
                            &mut envelope.body
                        {
                            if let Some(content) = instruction.content.as_mut() {
                                content.parts.clear();
                                let maximum = limit.saturating_sub(1_024) / 6;
                                content
                                    .text
                                    .truncate(content.text.floor_char_boundary(maximum));
                                content
                                    .text
                                    .push_str("\n[MCP output exceeded the Host delivery limit]");
                            }
                        }
                    }
                    Err(
                        error @ (SessionInboxError::BacklogFull { .. }
                        | SessionInboxError::Storage(_)),
                    ) => {
                        tracing::debug!(
                            session_id = %owner.session_id,
                            run_id = %owner.run_id,
                            %error,
                            "MCP task completion will retry Inbox admission"
                        );
                        // The slot bounds retained output while the Inbox is full.
                        // Each retry rechecks the original conversation.
                        tokio::select! {
                            _ = shutdown.cancelled() => return,
                            _ = tokio::time::sleep(retry_delay) => {}
                        }
                        retry_delay = (retry_delay * 2).min(DELIVERY_RETRY_MAX);
                    }
                    Err(error) => {
                        tracing::warn!(
                            session_id = %owner.session_id,
                            run_id = %owner.run_id,
                            %error,
                            "MCP task completion could not be admitted"
                        );
                        return;
                    }
                }
            }
        });
    }

    pub(crate) async fn observed_mcp_running_receipt(
        &self,
        owner: &McpTaskOwner,
        receipt: &Message,
    ) -> Option<Session> {
        let canonical = self.sessions.load_session(&owner.session_id).await.ok()??;
        let present = owner.matches(&canonical)
            && canonical.messages.iter().any(|message| {
                message.id == receipt.id
                    && message.role == Role::Tool
                    && message.tool_call_id == receipt.tool_call_id
                    && message.content == receipt.content
            });
        present.then_some(canonical)
    }

    /// Signal any still-owned tasks for the requested native run. A successful
    /// signal acknowledges the request, not a terminal status at the MCP peer.
    pub async fn request_mcp_task_cancellation(
        &self,
        session_id: &str,
        run_id: Option<&str>,
    ) -> bool {
        if self.mcp_tasks.active.lock().is_empty() {
            return false;
        }
        let Ok(Some(current)) = self.sessions.load_session(session_id).await else {
            return false;
        };
        let tasks = self.mcp_tasks.active.lock();
        let mut found = false;
        for task in tasks.values().filter(|task| {
            task.owner.matches(&current) && run_id.is_none_or(|id| task.owner.run_id == id)
        }) {
            task.cancel.cancel();
            found = true;
        }
        found
    }
}

fn mcp_task_envelope(
    owner: &McpTaskOwner,
    handle: SessionMessageId,
    call_id: String,
    result: ToolResult,
) -> SessionMessageEnvelope {
    let mut content = SessionMessageContent::text(format!(
        "MCP task result for handle {} and call {} ({}):\n{}",
        handle,
        call_id,
        if result.success { "success" } else { "error" },
        result.result
    ));
    content.parts.extend(
        result
            .images
            .into_iter()
            .map(|image| MessagePart::ImageUrl {
                image_url: ImageUrlRef {
                    url: format!("data:{};base64,{}", image.mime_type, image.data),
                    detail: None,
                },
            }),
    );
    SessionMcpTaskCompletion {
        conversation: owner.conversation.clone(),
        run_id: owner.run_id.clone(),
        tool_call_id: call_id,
    }
    .into_envelope(handle, owner.session_id.clone(), content)
}
