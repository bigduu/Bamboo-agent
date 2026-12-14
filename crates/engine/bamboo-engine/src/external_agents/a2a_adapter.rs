use std::time::Duration;

use crate::runtime::execution::{ExternalChildRunner, SpawnJob};
use async_trait::async_trait;
use bamboo_a2a::types::{
    A2ARole, CancelTaskRequest, GetTaskRequest, Message, Part, PartContentWire,
    SendMessageConfiguration, SendMessageRequest, TaskState,
};
use bamboo_a2a::{
    validate_agent_card_for_jsonrpc_mvp, A2AAuth, A2AClient, A2AClientConfig, A2AJsonRpcClient,
};
use bamboo_agent_core::{AgentError, AgentEvent, Role};
use futures::StreamExt;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::config::ExternalAgentProfile;
use super::mapping::{A2AEventMapper, A2AMappedEvents};

/// A2A external child runner that delegates child session execution to a remote
/// A2A-compliant agent via JSON-RPC + SSE.
pub struct A2AExternalChildRunner {
    client: A2AJsonRpcClient,
    profile: ExternalAgentProfile,
}

impl A2AExternalChildRunner {
    pub fn new(client: A2AJsonRpcClient, profile: ExternalAgentProfile) -> Self {
        Self { client, profile }
    }

    /// Build an [`A2AClientConfig`] from an [`ExternalAgentProfile`] and auth token.
    pub fn build_client_config(
        profile: &ExternalAgentProfile,
        auth_token: Option<String>,
    ) -> bamboo_a2a::A2AClientResult<A2AClientConfig> {
        let auth = match auth_token {
            Some(token) => A2AAuth::Bearer(token),
            None => A2AAuth::None,
        };

        let agent_card_url = profile.agent_card_url.clone().ok_or_else(|| {
            bamboo_a2a::A2AClientError::InvalidAgentCard(format!(
                "Profile {} has no agent_card_url",
                profile.agent_id
            ))
        })?;

        Ok(A2AClientConfig {
            profile_id: profile.agent_id.clone(),
            agent_card_url,
            rpc_url_override: profile.rpc_url_override.clone(),
            auth,
            tenant: profile.tenant.clone(),
            request_timeout: Duration::from_secs(120),
            protocol_version: "1.0".to_string(),
            extensions: Vec::new(),
        })
    }

    /// Build a `SendMessageRequest` from the current child session state.
    fn build_send_message_request(
        &self,
        session: &bamboo_agent_core::Session,
    ) -> SendMessageRequest {
        let mut message = build_a2a_message(session);

        // Carry over context_id if we have one from a previous task in this session.
        message.context_id = session.metadata.get("a2a.context_id").cloned();

        // Build reference_task_ids from previous attempts.
        message.reference_task_ids = session
            .metadata
            .get("a2a.reference_task_ids")
            .and_then(|v| serde_json::from_str::<Vec<String>>(v).ok())
            .unwrap_or_default();

        let configuration = Some(SendMessageConfiguration {
            accepted_output_modes: Some(vec!["text/plain".to_string()]),
            history_length: Some(0),
            blocking: Some(false),
            extra: Default::default(),
        });

        let mut metadata = serde_json::json!({
            "bamboo_session_id": session.id,
            "bamboo_attempt": session.metadata.get("a2a.attempt").unwrap_or(&"1".to_string()),
        });

        if let Some(skill) = &self.profile.skill {
            metadata["skill"] = serde_json::json!(skill);
        }

        SendMessageRequest {
            tenant: self.profile.tenant.clone(),
            message,
            configuration,
            metadata: Some(metadata),
        }
    }
}

#[async_trait]
impl ExternalChildRunner for A2AExternalChildRunner {
    async fn should_handle(&self, session: &bamboo_agent_core::Session) -> bool {
        let kind = session.metadata.get("runtime.kind");
        let protocol = session.metadata.get("external.protocol");
        let agent_id = session.metadata.get("external.agent_id");

        kind == Some(&"external".to_string())
            && protocol == Some(&"a2a_jsonrpc".to_string())
            && agent_id == Some(&self.profile.agent_id)
    }

    async fn execute_external_child(
        &self,
        session: &mut bamboo_agent_core::Session,
        _job: &SpawnJob,
        event_tx: mpsc::Sender<AgentEvent>,
        cancel_token: CancellationToken,
    ) -> crate::runtime::runner::Result<()> {
        // Increment attempt counter.
        let attempt: u64 = session
            .metadata
            .get("a2a.attempt")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0)
            + 1;
        session
            .metadata
            .insert("a2a.attempt".to_string(), attempt.to_string());

        // Validate agent card before sending. If non-streaming fallback is allowed,
        // do not require streaming capability; use the card to select the execution path.
        let card_validation = match self.client.fetch_agent_card().await {
            Ok(card) => match validate_agent_card_for_jsonrpc_mvp(
                &card,
                !self.profile.allow_non_streaming_fallback,
                self.profile.skill.as_deref(),
            ) {
                Ok(validation) => validation,
                Err(e) => {
                    return Err(AgentError::LLM(format!(
                        "A2A agent card validation failed for profile {}: {}",
                        self.profile.agent_id, e
                    )));
                }
            },
            Err(e) => {
                return Err(AgentError::LLM(format!(
                    "A2A agent card fetch failed for profile {}: {}",
                    self.profile.agent_id, e
                )));
            }
        };

        let request = self.build_send_message_request(session);

        let stream = tokio::select! {
            biased;
            _ = cancel_token.cancelled() => return Err(AgentError::Cancelled),
            result = start_delivery(&self.client, request, card_validation.streaming_supported,
                                    self.profile.allow_non_streaming_fallback) => result?,
        };

        handle_streaming(
            &self.client,
            stream,
            event_tx,
            cancel_token,
            session,
            self.profile.tenant.clone(),
        )
        .await
    }
}

/// Normalize both transports before interpreting any task state.
async fn start_delivery(
    client: &A2AJsonRpcClient,
    request: SendMessageRequest,
    streaming: bool,
    fallback: bool,
) -> crate::runtime::runner::Result<bamboo_a2a::A2AStream> {
    if streaming {
        match client.send_streaming_message(request.clone()).await {
            Ok(stream) => return Ok(stream),
            Err(error) if !fallback => {
                return Err(AgentError::LLM(format!(
                    "A2A streaming failed and fallback disabled: {error}"
                )))
            }
            Err(error) => tracing::warn!(
                "A2A streaming failed, using configured non-streaming fallback: {error}"
            ),
        }
    } else if !fallback {
        return Err(AgentError::LLM(
            "A2A streaming unavailable and fallback disabled".into(),
        ));
    }

    let response = client
        .send_message(request)
        .await
        .map_err(|error| AgentError::LLM(format!("A2A send_message failed: {error}")))?;
    let frame = bamboo_a2a::StreamResponse {
        task: response.task,
        message: response.message,
        status_update: None,
        artifact_update: None,
    };
    frame
        .payload_kind()
        .map_err(|error| AgentError::LLM(error.to_string()))?;
    Ok(Box::pin(futures::stream::once(async move { Ok(frame) })))
}

async fn cancel_remote(client: &A2AJsonRpcClient, task_id: &str, tenant: Option<String>) {
    let request = CancelTaskRequest {
        tenant,
        id: task_id.into(),
        metadata: Some(serde_json::json!({"cancelledBy": "bamboo"})),
    };
    let _ = tokio::time::timeout(Duration::from_secs(3), client.cancel_task(request)).await;
}

/// Consume an SSE stream, map to AgentEvents, handle cancellation and recovery.
async fn handle_streaming(
    client: &A2AJsonRpcClient,
    mut stream: bamboo_a2a::A2AStream,
    event_tx: mpsc::Sender<AgentEvent>,
    cancel_token: CancellationToken,
    session: &mut bamboo_agent_core::Session,
    tenant: Option<String>,
) -> crate::runtime::runner::Result<()> {
    let mut mapper = A2AEventMapper::new();

    let mut failure = None;
    while !mapper.delivery_finished() {
        let item = tokio::select! {
            biased;
            _ = cancel_token.cancelled() => {
                if let Some(task_id) = mapper.latest_task_id() {
                    cancel_remote(client, task_id, tenant.clone()).await;
                }
                return Err(AgentError::Cancelled);
            }
            item = stream.next() => item,
        };
        match item {
            Some(Ok(frame)) => {
                let mapped = mapper.map_stream_response(frame);
                apply_mapped_events(&event_tx, session, mapped).await?;
            }
            Some(Err(error)) => {
                failure = Some(format!("A2A stream error: {error}"));
                break;
            }
            None => break,
        }
    }

    // Both EOF and a transport error get one recovery attempt for a known task.
    if !mapper.delivery_finished() {
        if let Some(task_id) = mapper.latest_task_id() {
            let recovered = tokio::select! {
                biased;
                _ = cancel_token.cancelled() => {
                    cancel_remote(client, task_id, tenant.clone()).await;
                    return Err(AgentError::Cancelled);
                }
                result = recover_task_state(client, task_id, tenant.clone()) => result,
            };
            match recovered {
                Ok(frame) if frame.task.as_ref().is_some_and(|task| task.id == task_id) => {
                    let mapped = mapper.map_stream_response(frame);
                    apply_mapped_events(&event_tx, session, mapped).await?;
                }
                Ok(_) => failure = Some("A2A GetTask returned a different task".into()),
                Err(error) => tracing::warn!("A2A GetTask recovery failed: {error}"),
            }
        }
    }
    append_reference_task_id(session, &mapper);
    add_final_assistant_message(session, &mapper);
    // The SDK persists the return value separately from the event stream.
    match mapper.last_state() {
        Some(TaskState::Canceled) => return Err(AgentError::Cancelled),
        Some(TaskState::Failed | TaskState::Rejected) => {
            return Err(AgentError::LLM("A2A task failed or was rejected".into()));
        }
        Some(TaskState::InputRequired | TaskState::AuthRequired) => {
            failure = Some("A2A task requires input or authentication. Resuming remote questions is unsupported.".into());
        }
        _ if mapper.is_terminal() => return Ok(()),
        _ => {}
    }
    let message = failure.unwrap_or_else(|| "A2A stream closed without terminal state".into());
    let _ = event_tx
        .send(AgentEvent::Error {
            message: message.clone(),
        })
        .await;
    Err(AgentError::LLM(message))
}

/// Call `GetTask` to recover the final state of a task after stream disruption.
async fn recover_task_state(
    client: &A2AJsonRpcClient,
    task_id: &str,
    tenant: Option<String>,
) -> bamboo_a2a::A2AClientResult<bamboo_a2a::types::StreamResponse> {
    let task = client
        .get_task(GetTaskRequest {
            tenant,
            id: task_id.to_string(),
            history_length: Some(0),
        })
        .await?;

    Ok(bamboo_a2a::types::StreamResponse {
        task: Some(task),
        message: None,
        status_update: None,
        artifact_update: None,
    })
}

/// Send mapped events through the event channel and apply metadata updates.
async fn apply_mapped_events(
    event_tx: &mpsc::Sender<AgentEvent>,
    session: &mut bamboo_agent_core::Session,
    mapped: A2AMappedEvents,
) -> crate::runtime::runner::Result<()> {
    for (k, v) in mapped.metadata_updates {
        session.metadata.insert(k, v);
    }

    for event in mapped.events {
        // A question without a durable wait would look actionable but cannot be resumed.
        if matches!(event, AgentEvent::NeedClarification { .. }) {
            continue;
        }
        event_tx
            .send(event)
            .await
            .map_err(|_| AgentError::Tool("event channel closed".to_string()))?;
    }
    Ok(())
}

/// Append latest task_id to reference_task_ids for future retries.
fn append_reference_task_id(session: &mut bamboo_agent_core::Session, mapper: &A2AEventMapper) {
    if let Some(task_id) = mapper.latest_task_id() {
        let mut refs: Vec<String> = session
            .metadata
            .get("a2a.reference_task_ids")
            .and_then(|v| serde_json::from_str(v).ok())
            .unwrap_or_default();
        if !refs.contains(&task_id.to_string()) {
            refs.push(task_id.to_string());
            session.metadata.insert(
                "a2a.reference_task_ids".to_string(),
                serde_json::to_string(&refs).unwrap_or_default(),
            );
        }
    }
}

/// Append an assistant message with the final accumulated text.
fn add_final_assistant_message(session: &mut bamboo_agent_core::Session, mapper: &A2AEventMapper) {
    let text = mapper.final_text();
    if text.is_empty() {
        return;
    }
    session.messages.push(bamboo_agent_core::Message {
        id: uuid::Uuid::new_v4().to_string(),
        role: Role::Assistant,
        content: text.to_string(),
        reasoning: None,
        reasoning_signature: None,
        content_parts: None,
        image_ocr: None,
        phase: None,
        tool_calls: None,
        tool_call_id: None,
        tool_success: None,
        compressed: false,
        compressed_by_event_id: None,
        never_compress: false,
        compression_level: 0,
        created_at: chrono::Utc::now(),
        metadata: None,
    });
}

/// Convert Bamboo session messages into a single A2A `Message`.
///
/// For MVP we send the latest user message as the primary message.  If the
/// session has no user message we synthesise one from the session title.
fn build_a2a_message(session: &bamboo_agent_core::Session) -> Message {
    let content = session
        .messages
        .iter()
        .rev()
        .find(|m| matches!(m.role, Role::User))
        .map(|m| m.content.clone())
        .unwrap_or_else(|| {
            session
                .metadata
                .get("title")
                .cloned()
                .unwrap_or_else(|| "Execute task".to_string())
        });

    Message {
        message_id: uuid::Uuid::new_v4().to_string(),
        context_id: session.metadata.get("a2a.context_id").cloned(),
        task_id: None,
        role: A2ARole::User,
        parts: vec![Part {
            content: PartContentWire::Text { text: content },
            metadata: None,
            filename: None,
            media_type: Some("text/plain".to_string()),
        }],
        metadata: None,
        extensions: Vec::new(),
        reference_task_ids: Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bamboo_a2a::{A2AClientError, A2AStream, StreamResponse};
    use bamboo_agent_core::Session;
    use serde_json::{json, Value};
    use wiremock::{matchers::body_partial_json, Mock, MockServer, ResponseTemplate};

    fn client(server: &MockServer) -> A2AJsonRpcClient {
        A2AJsonRpcClient::new(A2AClientConfig {
            profile_id: "test".into(),
            agent_card_url: server.uri(),
            rpc_url_override: Some(server.uri()),
            auth: A2AAuth::None,
            tenant: None,
            request_timeout: Duration::from_secs(5),
            protocol_version: "1.0".into(),
            extensions: vec![],
        })
        .unwrap()
    }

    fn message() -> Value {
        json!({"messageId":"m","role":"ROLE_AGENT","contextId":"ctx","parts":[{"text":"answer"}]})
    }

    fn completed() -> Value {
        json!({"id":"task","contextId":"ctx","status":{"state":"TASK_STATE_COMPLETED","message":message()}})
    }

    fn frames(value: Value, disrupt: bool) -> A2AStream {
        let mut frames = vec![Ok(serde_json::from_value::<StreamResponse>(value).unwrap())];
        if disrupt {
            frames.push(Err(A2AClientError::Sse("interrupted".into())));
        }
        Box::pin(futures::stream::iter(frames))
    }

    async fn deliver(
        client: &A2AJsonRpcClient,
        stream: A2AStream,
        ok: bool,
    ) -> (Session, Vec<AgentEvent>) {
        let mut session = Session::new("child", "model");
        let (tx, mut rx) = mpsc::channel(16);
        let result = handle_streaming(
            client,
            stream,
            tx,
            CancellationToken::new(),
            &mut session,
            None,
        )
        .await;
        assert_eq!(result.is_ok(), ok, "{result:?}");
        let mut events = Vec::new();
        while let Some(event) = rx.recv().await {
            events.push(event);
        }
        (session, events)
    }

    fn assert_once(session: &Session, events: &[AgentEvent]) {
        assert!(
            matches!(events, [AgentEvent::Token{content},AgentEvent::Complete{..}] if content == "answer")
        );
        assert_eq!(session.messages.len(), 1);
        assert_eq!(session.messages[0].content, "answer");
        assert_eq!(session.metadata["a2a.context_id"], "ctx");
    }

    #[tokio::test]
    async fn single_agent_message_and_non_streaming_task_finish_once() {
        let server = MockServer::start().await;
        let client = client(&server);
        let (session, events) =
            deliver(&client, frames(json!({"message": message()}), false), true).await;
        assert_once(&session, &events);
        Mock::given(body_partial_json(json!({"method":"SendMessage"})))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"jsonrpc":"2.0","id":"1","result":{"task":completed()}})),
            )
            .expect(1)
            .mount(&server)
            .await;
        let request = SendMessageRequest {
            tenant: None,
            message: build_a2a_message(&session),
            configuration: None,
            metadata: None,
        };
        let stream = start_delivery(&client, request, false, true).await.unwrap();
        let (session, events) = deliver(&client, stream, true).await;
        assert_once(&session, &events);
        assert_eq!(session.metadata["a2a.reference_task_ids"], r#"["task"]"#);
    }

    #[tokio::test]
    async fn error_and_eof_recover_only_the_requested_terminal_task() {
        for (disrupt, outcome, ok) in [
            (true, completed(), true),
            (false, completed(), true),
            (
                true,
                json!({"id":"other","status":{"state":"TASK_STATE_COMPLETED"}}),
                false,
            ),
            (
                true,
                json!({"id":"task","status":{"state":"TASK_STATE_WORKING"}}),
                false,
            ),
            (true, Value::Null, false),
            (
                true,
                json!({"id":"task","status":{"state":"TASK_STATE_FAILED"}}),
                false,
            ),
        ] {
            let server = MockServer::start().await;
            Mock::given(body_partial_json(
                json!({"method":"GetTask","params":{"id":"task"}}),
            ))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"jsonrpc":"2.0","id":"1","result":outcome})),
            )
            .expect(1)
            .mount(&server)
            .await;
            let stream = frames(
                if ok {
                    json!({"task":{"id":"task","status":{"state":"TASK_STATE_WORKING","message":message()}}})
                } else {
                    json!({"task":{"id":"task","status":{"state":"TASK_STATE_SUBMITTED"}}})
                },
                disrupt,
            );
            let (session, events) = deliver(&client(&server), stream, ok).await;
            if ok {
                assert_once(&session, &events);
            } else {
                assert!(matches!(events.as_slice(), [AgentEvent::Error { .. }]));
            }
        }
    }

    #[tokio::test]
    async fn failed_and_unsupported_interrupted_tasks_never_report_success() {
        let server = MockServer::start().await;
        for state in [
            "TASK_STATE_INPUT_REQUIRED",
            "TASK_STATE_AUTH_REQUIRED",
            "TASK_STATE_FAILED",
            "TASK_STATE_REJECTED",
            "TASK_STATE_CANCELED",
        ] {
            let stream = frames(
                json!({"task":{"id":"task","status":{"state":state}}}),
                false,
            );
            let (_, events) = deliver(&client(&server), stream, false).await;
            assert!(matches!(events.as_slice(), [AgentEvent::Error { .. }]));
        }
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn cancellation_during_recovery_reaches_the_remote_task() {
        let server = MockServer::start().await;
        Mock::given(body_partial_json(json!({"method":"GetTask"})))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(10)))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(body_partial_json(
            json!({"method":"CancelTask","params":{"id":"task"}}),
        ))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"jsonrpc":"2.0","id":"1","result":completed()})),
        )
        .expect(1)
        .mount(&server)
        .await;
        let mut session = Session::new("child", "model");
        let cancel = CancellationToken::new();
        let client = client(&server);
        let stream = frames(
            json!({"task":{"id":"task","status":{"state":"TASK_STATE_WORKING"}}}),
            false,
        );
        let (tx, _rx) = mpsc::channel(8);
        let run = handle_streaming(&client, stream, tx, cancel.clone(), &mut session, None);
        let signal = async {
            while server.received_requests().await.unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            cancel.cancel();
        };
        let (result, _) =
            tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(run, signal) })
                .await
                .unwrap();
        assert!(matches!(result, Err(AgentError::Cancelled)));
    }
}
