//! Application adapter around the official SDK. MCP dispatch, negotiation,
//! subscriptions, cancellation and transports belong exclusively to `rmcp`.
use super::models::{JsonRpcNotification, McpInitializeResult};
use super::{InitializationFailure, InitializationResult};
use crate::error::{McpError, Result};
use crate::manager::log_privacy::diagnostic_id;
use crate::types::{McpCallResult, McpStructuredContent, McpTool};
use futures::future::BoxFuture;
use rmcp::model::{
    CallToolResult, CancelTaskParams, CancelTaskRequest, ClientCapabilities, ClientConfig,
    ClientRequest, ClientResult, GetTaskParams, GetTaskRequest, PaginatedRequestParams,
    ProtocolVersion, RequestMetaObject, ServerNotification, ServerRequest, ServerResult,
    SubscriptionFilter, Task, TaskPayload, TaskStatus, TASKS_EXTENSION_ID,
};
use rmcp::service::{
    ClientCacheConfig, NotificationContext, Peer, PeerRequestOptions, RequestContext,
    RunningService, Service, ServiceError,
};
use rmcp::transport::{IntoTransport, Transport};
use rmcp::{ClientLifecycleMode, ClientServiceExt, RoleClient};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, Mutex, RwLock};

const NOTIFICATION_CHANNEL_CAPACITY: usize = 100;
type ClientService = RunningService<RoleClient, BambooClientHandler>;
type StartClient = Box<
    dyn FnOnce(BambooClientHandler) -> BoxFuture<'static, InitializationResult<ClientService>>
        + Send,
>;

pub struct BambooClientHandler {
    notifications: mpsc::Sender<JsonRpcNotification>,
}

impl BambooClientHandler {
    fn notify(&self, notification: ServerNotification) {
        match serde_json::to_value(notification)
            .and_then(serde_json::from_value::<JsonRpcNotification>)
        {
            Ok(notification) => {
                // A full UI queue must never block SDK response dispatch.
                let _ = self.notifications.try_send(notification);
            }
            Err(error) => tracing::warn!(
                phase = "notification_projection",
                error_kind = "serialization",
                error_line = error.line(),
                error_column = error.column(),
                "Unable to project MCP notification"
            ),
        }
    }
}

impl Service<RoleClient> for BambooClientHandler {
    async fn handle_request(
        &self,
        request: ServerRequest,
        _context: RequestContext<RoleClient>,
    ) -> std::result::Result<ClientResult, rmcp::ErrorData> {
        if matches!(request, ServerRequest::PingRequest(_)) {
            return Ok(ClientResult::empty(()));
        }
        Err(rmcp::ErrorData::new(
            rmcp::model::ErrorCode::METHOD_NOT_FOUND,
            "Bamboo does not advertise sampling, roots or elicitation",
            None,
        ))
    }
    async fn handle_notification(
        &self,
        notification: ServerNotification,
        _context: NotificationContext<RoleClient>,
    ) -> std::result::Result<(), rmcp::ErrorData> {
        self.notify(notification);
        Ok(())
    }
    fn get_info(&self) -> ClientConfig {
        ClientConfig::new(
            ClientCapabilities::default(),
            rmcp::model::Implementation::new("bamboo", env!("CARGO_PKG_VERSION")),
        )
    }
}

/// Keep the server's advisory hints with the exact catalog that produced them.
/// They can disqualify a read, but cannot authorize a tool or a server.
#[derive(Default)]
pub(crate) struct Discovery {
    pub tools: Vec<McpTool>,
    pub read_only: HashSet<String>,
}

#[cfg(test)]
impl From<Vec<McpTool>> for Discovery {
    fn from(tools: Vec<McpTool>) -> Self {
        Self {
            tools,
            ..Self::default()
        }
    }
}

/// Bamboo owns catalog/output validation and deadlines; `rmcp` owns the protocol.
pub struct McpProtocolClient {
    start: Mutex<Option<StartClient>>,
    service: Mutex<Option<ClientService>>,
    notification_tx: mpsc::Sender<JsonRpcNotification>,
    notification_rx: Mutex<Option<mpsc::Receiver<JsonRpcNotification>>>,
    subscription: Mutex<Option<tokio::task::JoinHandle<()>>>,
    output_validators: RwLock<HashMap<String, Arc<jsonschema::Validator>>>,
}

impl McpProtocolClient {
    pub fn new<T, E, A>(transport: T) -> Self
    where
        T: IntoTransport<RoleClient, E, A> + 'static,
        E: std::error::Error + Send + Sync + 'static,
    {
        Self::from_transport(transport.into_transport())
    }
    fn from_transport<T>(transport: T) -> Self
    where
        T: Transport<RoleClient> + 'static,
        T::Error: Send + Sync,
    {
        let (notification_tx, notification_rx) = mpsc::channel(NOTIFICATION_CHANNEL_CAPACITY);
        let start: StartClient = Box::new(move |handler| {
            Box::pin(async move {
                handler
                    .serve_with_lifecycle(
                        transport,
                        ClientLifecycleMode::Auto {
                            preferred_versions: vec![ProtocolVersion::LATEST],
                            legacy_version: Some(ProtocolVersion::LATEST_WITH_INITIALIZE),
                        },
                    )
                    .await
                    .map_err(InitializationFailure::sdk)
            })
        });
        Self {
            start: Mutex::new(Some(start)),
            service: Mutex::new(None),
            notification_tx,
            notification_rx: Mutex::new(Some(notification_rx)),
            subscription: Mutex::new(None),
            output_validators: RwLock::new(HashMap::new()),
        }
    }
    pub async fn initialize(&self, timeout_ms: u64) -> Result<McpInitializeResult> {
        self.initialize_with_diagnostics(timeout_ms)
            .await
            .map_err(|failure| failure.error)
    }

    pub(crate) async fn initialize_with_diagnostics(
        &self,
        timeout_ms: u64,
    ) -> InitializationResult<McpInitializeResult> {
        let mut service = self.service.lock().await;
        if let Some(service) = service.as_ref() {
            return service
                .peer()
                .peer_info()
                .map(|info| (*info).clone())
                .ok_or_else(|| McpError::Protocol("SDK handshake has no server information".into()))
                .map_err(InitializationFailure::from);
        }
        let start = self
            .start
            .lock()
            .await
            .take()
            .ok_or(McpError::Disconnected)?;
        let running = tokio::time::timeout(
            Duration::from_millis(timeout_ms),
            start(BambooClientHandler {
                notifications: self.notification_tx.clone(),
            }),
        )
        .await
        .map_err(|_| McpError::Timeout("MCP initialization timed out".into()))??;
        let info = running
            .peer()
            .peer_info()
            .ok_or_else(|| McpError::Protocol("SDK handshake has no server information".into()))?;
        // Refresh and health probes must reach the server and expose failures;
        // SDK stale-on-error cache hits cannot prove runtime authority.
        running
            .peer()
            .set_response_cache_config(ClientCacheConfig::disabled())
            .await;
        let peer = running.peer().clone();
        *service = Some(running);
        drop(service);
        self.ensure_subscription(&peer, timeout_ms).await?;
        Ok((*info).clone())
    }
    async fn ensure_subscription(&self, peer: &Peer<RoleClient>, timeout_ms: u64) -> Result<()> {
        let info = peer.peer_info().ok_or(McpError::Disconnected)?;
        let mut subscription_task = self.subscription.lock().await;
        if subscription_task
            .as_ref()
            .is_some_and(|task| !task.is_finished())
        {
            return Ok(());
        }
        if info.protocol_version >= ProtocolVersion::V_2026_07_28
            && info
                .capabilities
                .tools
                .as_ref()
                .is_some_and(|tools| tools.list_changed == Some(true))
        {
            let subscription = bounded(
                timeout_ms,
                peer.listen(SubscriptionFilter::builder().tools_list_changed().build()),
            )
            .await?;
            let handler = BambooClientHandler {
                notifications: self.notification_tx.clone(),
            };
            let task = tokio::spawn(async move {
                let mut subscription = subscription;
                while let Ok(Some(notification)) = subscription.next().await {
                    handler.notify(notification);
                }
            });
            *subscription_task = Some(task);
        }
        Ok(())
    }
    async fn peer(&self) -> Result<Peer<RoleClient>> {
        self.service
            .lock()
            .await
            .as_ref()
            .map(|service| service.peer().clone())
            .filter(|peer| !peer.is_transport_closed())
            .ok_or(McpError::Disconnected)
    }
    pub async fn disconnect(&mut self) -> Result<()> {
        if let Some(task) = self.subscription.get_mut().take() {
            task.abort();
        }
        self.start.get_mut().take();
        if let Some(mut service) = self.service.get_mut().take() {
            service
                .close_with_timeout(Duration::from_secs(5))
                .await
                .map_err(|error| McpError::Connection(error.to_string()))?;
        }
        Ok(())
    }
    /// Access prompt metadata only on explicit Skill reads, never on startup.
    /// Keep server-provided content as untrusted data, not conversation roles.
    pub(crate) async fn skill_prompts(
        &self,
        requested: Option<(&str, &serde_json::Map<String, Value>)>,
    ) -> Result<Value> {
        let peer = self.peer().await?;
        let invalid = || McpError::Protocol("Invalid or unavailable MCP prompt".into());
        if !peer
            .peer_info()
            .is_some_and(|info| info.capabilities.prompts.is_some())
        {
            return if requested.is_none() {
                Ok(serde_json::json!([]))
            } else {
                Err(invalid())
            };
        }
        let prompts = peer
            .list_all_prompts_with_max_pages(16)
            .await
            .map_err(|_| invalid())?
            .items;
        let Some((name, args)) = requested else {
            let index: Vec<_> = prompts.iter().take(64).map(|p| serde_json::json!({
                "name": p.name,
                "description": p.description.as_deref().unwrap_or_default().chars().take(240).collect::<String>(),
                "arguments": p.arguments
            })).collect();
            return Ok(Value::Array(index));
        };
        let prompt = prompts
            .iter()
            .find(|p| p.name == name)
            .ok_or_else(invalid)?;
        let fields = prompt.arguments.as_deref().unwrap_or_default();
        if fields
            .iter()
            .any(|arg| arg.required == Some(true) && !args.contains_key(&arg.name))
            || args
                .iter()
                .any(|(key, value)| !value.is_string() || !fields.iter().any(|f| &f.name == key))
        {
            return Err(invalid());
        }
        let result = peer
            .get_prompt(rmcp::model::GetPromptRequestParams::new(name).with_arguments(args.clone()))
            .await
            .map_err(|_| invalid())?;
        let messages: Vec<_> = result
            .messages
            .iter()
            .filter_map(|m| m.content.as_text().map(|text| text.text.as_str()))
            .collect();
        if messages.is_empty() {
            return Err(invalid());
        }
        Ok(serde_json::json!({"untrusted_prompt_text":messages}))
    }

    pub async fn list_tools(&self, timeout_ms: u64) -> Result<Vec<McpTool>> {
        Ok(self.discover_tools(timeout_ms).await?.tools)
    }

    pub(crate) async fn discover_tools(&self, timeout_ms: u64) -> Result<Discovery> {
        let peer = self.peer().await?;
        let mut cursor = None;
        let mut seen = HashSet::new();
        let mut discovered = Vec::new();
        loop {
            let response = request(
                &peer,
                rmcp::model::ClientRequest::ListToolsRequest(
                    rmcp::model::ListToolsRequest::with_param(
                        PaginatedRequestParams::default().with_cursor(cursor),
                    ),
                ),
                timeout_ms,
            )
            .await?;
            let rmcp::model::ServerResult::ListToolsResult(page) = response else {
                return Err(McpError::Protocol(
                    "SDK returned an unexpected tools/list result".into(),
                ));
            };
            discovered.extend(page.tools);
            match page.next_cursor {
                Some(next) if seen.insert(next.clone()) => cursor = Some(next),
                Some(_) => {
                    return Err(McpError::Protocol(
                        "MCP tools/list repeated a cursor".into(),
                    ))
                }
                None => break,
            }
        }
        let mut validators = HashMap::new();
        let mut read_only = HashSet::new();
        let mut tools = Vec::with_capacity(discovered.len());
        for tool in discovered {
            let output_schema = tool
                .output_schema
                .as_ref()
                .map(|schema| Value::Object((**schema).clone()));
            if let Some(schema) = &output_schema {
                match jsonschema::validator_for(schema) {
                    Ok(validator) => {
                        validators.insert(tool.name.to_string(), Arc::new(validator));
                    }
                    Err(_) => {
                        tracing::warn!(
                            tool_id = %diagnostic_id("tool", &[tool.name.as_ref()]),
                            phase = "tools_list", error_kind = "invalid_output_schema",
                            "Ignoring MCP tool with invalid output schema"
                        );
                        continue;
                    }
                }
            }
            let parameters = Value::Object((*tool.input_schema).clone());
            if peer
                .peer_info()
                .is_some_and(|info| info.protocol_version >= ProtocolVersion::V_2026_07_28)
                && parameters.get("type").and_then(Value::as_str) != Some("object")
            {
                tracing::warn!("Ignoring MCP tool whose input schema is not an object schema");
                continue;
            }
            if tool.annotations.as_ref().is_some_and(|hints| {
                hints.read_only_hint == Some(true) && hints.destructive_hint == Some(false)
            }) {
                read_only.insert(tool.name.to_string());
            }
            tools.push(McpTool {
                name: tool.name.into_owned(),
                description: tool
                    .description
                    .map(|description| description.into_owned())
                    .unwrap_or_default(),
                parameters,
                output_schema,
            });
        }
        *self.output_validators.write().await = validators;
        Ok(Discovery { tools, read_only })
    }
    pub async fn call_tool(
        &self,
        name: &str,
        arguments: Value,
        timeout_ms: u64,
    ) -> Result<McpCallResult> {
        self.call_tool_with_task_support(name, arguments, timeout_ms, false, None)
            .await
    }

    pub(crate) async fn call_tool_with_task_support(
        &self,
        name: &str,
        arguments: Value,
        timeout_ms: u64,
        allow_tasks: bool,
        task_started: Option<oneshot::Sender<()>>,
    ) -> Result<McpCallResult> {
        let arguments = arguments
            .as_object()
            .cloned()
            .ok_or_else(|| McpError::Protocol("MCP tool arguments must be a JSON object".into()))?;
        let peer = self.peer().await?;
        let call = ClientRequest::CallToolRequest(rmcp::model::CallToolRequest::new(
            rmcp::model::CallToolRequestParams::new(name.to_owned()).with_arguments(arguments),
        ));
        let task_capable = allow_tasks
            && peer.peer_info().is_some_and(|info| {
                info.protocol_version >= ProtocolVersion::V_2026_07_28
                    && info.capabilities.supports_tasks()
            });
        let result = if task_capable {
            let mut terminal_status = None;
            tokio::time::timeout(
                Duration::from_millis(timeout_ms),
                request_task_capable_tool(&peer, call, &mut terminal_status, task_started),
            )
            .await
            .map_err(|_| {
                McpError::Timeout(task_result_unavailable(
                    terminal_status,
                    "tool deadline exceeded",
                ))
            })??
        } else {
            let ServerResult::CallToolResult(result) = request(&peer, call, timeout_ms).await?
            else {
                return Err(McpError::Protocol(
                    "SDK returned an unsupported tools/call result; Bamboo advertises no client input capabilities".into(),
                ));
            };
            result
        };
        let is_error = result.is_error.unwrap_or(false);
        if let Some(validator) = self.output_validators.read().await.get(name).cloned() {
            match &result.structured_content {
                Some(value) => validator.validate(value).map_err(|error| {
                    McpError::Protocol(format!(
                        "MCP structuredContent does not conform to outputSchema: {error}"
                    ))
                })?,
                None if !is_error => {
                    return Err(McpError::Protocol(
                        "MCP tool declared outputSchema but omitted structuredContent".into(),
                    ))
                }
                None => {}
            }
        }
        Ok(McpCallResult {
            content: serde_json::from_value(serde_json::to_value(result.content)?)?,
            is_error,
            structured_content: result
                .structured_content
                .map(|value| {
                    if value.is_null() {
                        McpStructuredContent::Null
                    } else {
                        McpStructuredContent::Value(value)
                    }
                })
                .unwrap_or(McpStructuredContent::Missing),
        })
    }
    pub async fn ping(&self, timeout_ms: u64) -> Result<()> {
        let peer = self.peer().await?;
        if peer
            .peer_info()
            .is_some_and(|info| info.protocol_version >= ProtocolVersion::V_2026_07_28)
        {
            let response = request(
                &peer,
                rmcp::model::ClientRequest::DiscoverRequest(rmcp::model::DiscoverRequest::new(
                    rmcp::model::DiscoverRequestParams::default(),
                )),
                timeout_ms,
            )
            .await?;
            if !matches!(response, rmcp::model::ServerResult::DiscoverResult(_)) {
                return Err(McpError::Protocol(
                    "SDK returned an unexpected discovery result".into(),
                ));
            }
            self.ensure_subscription(&peer, timeout_ms).await?;
        } else {
            let response = request(
                &peer,
                rmcp::model::ClientRequest::PingRequest(rmcp::model::PingRequest::default()),
                timeout_ms,
            )
            .await?;
            if !matches!(response, rmcp::model::ServerResult::EmptyResult(_)) {
                return Err(McpError::Protocol(
                    "SDK returned an unexpected ping result".into(),
                ));
            }
        }
        Ok(())
    }
    pub async fn try_receive_notification(&self) -> Option<JsonRpcNotification> {
        self.notification_rx.lock().await.as_mut()?.try_recv().ok()
    }
    pub async fn take_notification_receiver(&self) -> Option<mpsc::Receiver<JsonRpcNotification>> {
        self.notification_rx.lock().await.take()
    }
    pub async fn is_connected(&self) -> bool {
        self.peer().await.is_ok()
    }
}
impl Drop for McpProtocolClient {
    fn drop(&mut self) {
        if let Some(task) = self.subscription.get_mut().take() {
            task.abort();
        }
    }
}

async fn request_task_capable_tool(
    peer: &Peer<RoleClient>,
    call: ClientRequest,
    terminal_status: &mut Option<TaskStatus>,
    task_started: Option<oneshot::Sender<()>>,
) -> Result<CallToolResult> {
    match request_with_options(peer, call, tasks_request_options()).await {
        Ok(ServerResult::CallToolResult(result)) => Ok(result),
        Ok(ServerResult::CreateTaskResult(result)) => {
            if result.task.task_id.is_empty() {
                return Err(McpError::ToolExecution(task_result_unavailable(
                    None,
                    "server returned an empty task ID",
                )));
            }
            *terminal_status = result
                .task
                .status
                .is_terminal()
                .then_some(result.task.status);
            await_remote_task(peer, result.task, *terminal_status, task_started).await
        }
        Ok(_) => Err(McpError::ToolExecution(task_result_unavailable(
            None,
            "server returned an unsupported tools/call result for a non-interactive tool",
        ))),
        Err(error @ ServiceError::McpError(_)) => Err(sdk_error(error)),
        Err(error) => Err(McpError::ToolExecution(task_result_unavailable(
            None,
            sdk_error(error),
        ))),
    }
}

fn tasks_request_options() -> PeerRequestOptions {
    let mut capabilities = ClientCapabilities::default();
    capabilities.extensions = Some([(TASKS_EXTENSION_ID.to_owned(), Default::default())].into());
    let mut meta = RequestMetaObject::new();
    meta.set_client_capabilities(capabilities);
    PeerRequestOptions::no_options().with_meta(meta)
}

async fn await_remote_task(
    peer: &Peer<RoleClient>,
    mut task: Task,
    terminal_status: Option<TaskStatus>,
    task_started: Option<oneshot::Sender<()>>,
) -> Result<CallToolResult> {
    let unavailable =
        |reason: &str| McpError::ToolExecution(task_result_unavailable(terminal_status, reason));
    let task_id = task.task_id.clone();
    if task.status == TaskStatus::Cancelled {
        return Err(cancelled_task());
    }
    let mut cancel = TaskCancelOnDrop {
        peer,
        task_id: terminal_status.is_none().then(|| task_id.clone()),
    };
    // Only a confirmed, nonterminal task can be handed off. The cancel guard
    // already owns the remote ID if the handoff is declined or dropped.
    if task.status == TaskStatus::Working {
        if let Some(started) = task_started {
            let _ = started.send(());
        }
    }
    loop {
        match task.status {
            TaskStatus::Working => {
                let interval_ms = task.poll_interval_ms.unwrap_or(1_000).max(50);
                tokio::time::sleep(Duration::from_millis(interval_ms)).await;
            }
            TaskStatus::InputRequired => {
                return Err(unavailable("the selected tool requested client input"));
            }
            _ => {}
        }
        let get =
            ClientRequest::GetTaskRequest(GetTaskRequest::new(GetTaskParams::new(task_id.clone())));
        let response = request_with_options(peer, get, tasks_request_options())
            .await
            .map_err(|error| {
                McpError::ToolExecution(task_result_unavailable(terminal_status, sdk_error(error)))
            })?;
        let ServerResult::GetTaskResult(response) = response else {
            return Err(unavailable("server returned an invalid tasks/get result"));
        };
        if response.task.task.task_id != task_id {
            return Err(unavailable("server replied with a different task ID"));
        }
        if terminal_status.is_some_and(|status| status != response.task.task.status) {
            return Err(unavailable("server changed the terminal status"));
        }
        task = response.task.task;
        if task.status.is_terminal() {
            cancel.task_id = None;
        }
        match response.task.payload {
            TaskPayload::Completed { result } => {
                return Ok(serde_json::from_value(Value::Object(result))?);
            }
            TaskPayload::Failed { error } => {
                return Err(sdk_error(ServiceError::McpError(serde_json::from_value(
                    Value::Object(error),
                )?)));
            }
            TaskPayload::Cancelled => return Err(cancelled_task()),
            TaskPayload::Working | TaskPayload::InputRequired { .. } => {}
            _ => return Err(unavailable("server returned an unsupported task status")),
        }
    }
}

fn cancelled_task() -> McpError {
    McpError::ToolExecution("MCP server reported the task cancelled".into())
}

fn task_result_unavailable(terminal: Option<TaskStatus>, reason: impl std::fmt::Display) -> String {
    match terminal {
        Some(status) => {
            format!("MCP task reached {status:?}. The final payload is unavailable: {reason}")
        }
        None => format!("MCP remote outcome is unconfirmed: {reason}"),
    }
}

struct TaskCancelOnDrop<'a> {
    peer: &'a Peer<RoleClient>,
    task_id: Option<String>,
}

impl Drop for TaskCancelOnDrop<'_> {
    fn drop(&mut self) {
        if let (Some(task_id), Ok(runtime)) =
            (self.task_id.take(), tokio::runtime::Handle::try_current())
        {
            let peer = self.peer.clone();
            runtime.spawn(async move {
                // A cancellation acknowledgement is acceptance of the request only.
                let cancel = ClientRequest::CancelTaskRequest(CancelTaskRequest::new(
                    CancelTaskParams::new(task_id),
                ));
                let _ = tokio::time::timeout(
                    Duration::from_millis(250),
                    request_with_options(&peer, cancel, tasks_request_options()),
                )
                .await;
            });
        }
    }
}

async fn bounded<T>(
    timeout_ms: u64,
    future: impl std::future::Future<Output = std::result::Result<T, ServiceError>>,
) -> Result<T> {
    // The SDK subscription guard sends cancellation if establishment is abandoned.
    tokio::time::timeout(Duration::from_millis(timeout_ms), future)
        .await
        .map_err(|_| McpError::Timeout("MCP request timed out".into()))?
        .map_err(sdk_error)
}
fn sdk_error(error: ServiceError) -> McpError {
    match error {
        ServiceError::McpError(error) => McpError::RemoteProtocol {
            code: error.code.0,
            message: error.message.into_owned(),
            data: error.data,
        },
        ServiceError::TransportClosed => McpError::Disconnected,
        ServiceError::Timeout { .. } => McpError::Timeout(error.to_string()),
        error => McpError::Protocol(error.to_string()),
    }
}

// rmcp owns deadline cancellation. This guard also cancels when Bamboo's caller
// drops the operation (runtime retirement/abort) before its deadline.
struct CancelOnDrop {
    peer: Peer<RoleClient>,
    id: Option<rmcp::model::RequestId>,
}
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if let (Some(id), Ok(runtime)) = (self.id.take(), tokio::runtime::Handle::try_current()) {
            let peer = self.peer.clone();
            runtime.spawn(async move {
                let _ = tokio::time::timeout(
                    Duration::from_millis(250),
                    peer.notify_cancelled(rmcp::model::CancelledNotificationParam::new(
                        Some(id),
                        Some("Bamboo caller cancelled".into()),
                    )),
                )
                .await;
            });
        }
    }
}
async fn request(
    peer: &Peer<RoleClient>,
    request: ClientRequest,
    timeout_ms: u64,
) -> Result<ServerResult> {
    request_with_options(
        peer,
        request,
        PeerRequestOptions::with_timeout(Duration::from_millis(timeout_ms)),
    )
    .await
    .map_err(sdk_error)
}

async fn request_with_options(
    peer: &Peer<RoleClient>,
    request: ClientRequest,
    options: PeerRequestOptions,
) -> std::result::Result<ServerResult, ServiceError> {
    let handle = peer.send_cancellable_request(request, options).await?;
    let mut guard = CancelOnDrop {
        peer: peer.clone(),
        id: Some(handle.id.clone()),
    };
    let result = handle.await_response().await;
    guard.id = None;
    result
}
