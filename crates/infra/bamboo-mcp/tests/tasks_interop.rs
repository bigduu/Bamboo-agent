use bamboo_agent_core::{FunctionCall, ToolCall, ToolExecutor};
use bamboo_mcp::{McpConfig, McpServerManager, McpToolExecutor};
use rmcp::model::*;
use rmcp::service::RequestContext;
use rmcp::transport::streamable_http_server::{
    session::local::LocalSessionManager, StreamableHttpServerConfig, StreamableHttpService,
};
use rmcp::{ErrorData, RoleServer, ServerHandler};
use serde_json::json;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::Duration;
use tokio::sync::mpsc;

#[derive(Debug, PartialEq, Eq)]
enum Request {
    Call { name: String, tasks: bool },
    Poll(String),
    Cancel(String),
}

#[derive(Clone)]
struct Fixture {
    advertise_tasks: bool,
    ready: Arc<AtomicBool>,
    requests: mpsc::UnboundedSender<Request>,
}

impl Fixture {
    fn task(id: String) -> Task {
        let time = "2026-12-01T00:00:00Z";
        Task::new(id, TaskStatus::Working, time, time).with_poll_interval_ms(50)
    }
}

impl ServerHandler for Fixture {
    fn get_info(&self) -> ServerConfig {
        let mut capabilities = ServerCapabilities::builder().enable_tools().build();
        if self.advertise_tasks {
            capabilities.extensions =
                Some([(TASKS_EXTENSION_ID.to_owned(), Default::default())].into());
        }
        ServerConfig::new(capabilities)
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        let tools = ["lookup", "lookup-extra"]
            .map(|name| {
                serde_json::from_value(json!({
                    "name":name, "inputSchema":{"type":"object"},
                    "outputSchema":{"type":"object","required":["text"],"properties":{"text":{"type":"string"}}}
                }))
                .unwrap()
            });
        Ok(ListToolsResult::with_all_items(tools.to_vec()))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        let tasks = context
            .client_capabilities()
            .is_some_and(|capabilities| capabilities.supports_tasks());
        self.requests
            .send(Request::Call {
                name: request.name.into(),
                tasks,
            })
            .unwrap();
        let mode = request.arguments.as_ref().unwrap()["mode"]
            .as_str()
            .unwrap();
        if mode == "fast" {
            return Ok(CallToolResult::structured(json!({"text":"inline"})).into());
        }
        if !tasks {
            return Err(ErrorData::new(ErrorCode(-32021), "Tasks required", None));
        }
        let mut task = Self::task(format!("task-{mode}"));
        task.status = match mode {
            "already-cancelled" => TaskStatus::Cancelled,
            "completed-no-payload" => TaskStatus::Completed,
            "failed-no-payload" => TaskStatus::Failed,
            _ => TaskStatus::Working,
        };
        Ok(CallToolResponse::Task(CreateTaskResult::new(task)))
    }

    async fn get_task(
        &self,
        request: GetTaskParams,
        context: RequestContext<RoleServer>,
    ) -> Result<GetTaskResult, ErrorData> {
        let id = request.task_id;
        self.requests.send(Request::Poll(id.clone())).unwrap();
        let payload = match id.as_str() {
            "task-already-cancelled" | "task-completed-no-payload" => {
                return Err(ErrorData::invalid_params("terminal task unavailable", None));
            }
            "task-failed-no-payload" => {
                context.ct.cancelled().await;
                return Err(ErrorData::internal_error("fixture poll cancelled", None));
            }
            "task-cancelled" => TaskPayload::Cancelled,
            "task-invalid" => TaskPayload::Completed {
                result: json!({"structuredContent":{"text":false}})
                    .as_object()
                    .unwrap()
                    .clone(),
            },
            _ if self.ready.load(Ordering::SeqCst) => TaskPayload::Completed {
                result: json!({"structuredContent":{"text":"finished"}})
                    .as_object()
                    .unwrap()
                    .clone(),
            },
            _ => TaskPayload::Working,
        };
        Ok(GetTaskResult::new(DetailedTask::new(
            Self::task(id),
            payload,
        )))
    }

    async fn cancel_task(
        &self,
        request: CancelTaskParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<(), ErrorData> {
        self.requests
            .send(Request::Cancel(request.task_id))
            .unwrap();
        Ok(())
    }
}

async fn drop_selected_reply(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    use axum::body::{to_bytes, Body, Bytes};

    if request.method() != axum::http::Method::POST {
        return next.run(request).await;
    }
    let (parts, body) = request.into_parts();
    let bytes = to_bytes(body, 16 * 1024).await.unwrap();
    let drop_reply = serde_json::from_slice::<serde_json::Value>(&bytes).is_ok_and(|message| {
        message["method"] == "tools/call" && message["params"]["arguments"]["mode"] == "reply-lost"
    });
    let mut response = next
        .run(axum::extract::Request::from_parts(parts, Body::from(bytes)))
        .await;
    if drop_reply {
        // The SDK server accepted the call. Break the HTTP response before the
        // task seed reaches Bamboo.
        *response.body_mut() = Body::from_stream(futures::stream::once(async {
            Err::<Bytes, _>(std::io::Error::from(std::io::ErrorKind::ConnectionReset))
        }));
    }
    response
}

struct TestServer {
    manager: Arc<McpServerManager>,
    web: tokio::task::JoinHandle<()>,
    requests: mpsc::UnboundedReceiver<Request>,
    ready: Arc<AtomicBool>,
}

impl TestServer {
    async fn start(advertise_tasks: bool, timeout_ms: u64) -> Self {
        let (tx, requests) = mpsc::unbounded_channel();
        let ready = Arc::new(AtomicBool::new(false));
        let fixture = Fixture {
            advertise_tasks,
            ready: ready.clone(),
            requests: tx,
        };
        let service = StreamableHttpService::new(
            move || Ok(fixture.clone()),
            LocalSessionManager::default().into(),
            StreamableHttpServerConfig::default().with_json_response(true),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/mcp", listener.local_addr().unwrap());
        let web = tokio::spawn(async move {
            let router = axum::Router::new()
                .nest_service("/mcp", service)
                .layer(axum::middleware::from_fn(drop_selected_reply));
            axum::serve(listener, router).await.unwrap();
        });
        let config: McpConfig = serde_json::from_value(json!({
            "fixture":{"url":url,"request_timeout_ms":timeout_ms,"task_tools":["lookup"]}
        }))
        .unwrap();
        let manager = Arc::new(McpServerManager::new());
        manager
            .reconcile_from_config_transactional(&config)
            .await
            .unwrap();
        Self {
            manager,
            web,
            requests,
            ready,
        }
    }

    fn call(
        &self,
        name: &str,
        mode: &str,
    ) -> tokio::task::JoinHandle<Result<bamboo_agent_core::ToolResult, bamboo_agent_core::ToolError>>
    {
        let alias = self
            .manager
            .snapshot()
            .aliases()
            .into_iter()
            .find(|alias| alias.original_name == name)
            .unwrap()
            .alias;
        let call = ToolCall {
            id: format!("call-{mode}"),
            tool_type: "function".into(),
            function: FunctionCall {
                name: alias,
                arguments: json!({"mode":mode}).to_string(),
            },
        };
        let executor = McpToolExecutor::from_manager(self.manager.clone());
        tokio::spawn(async move { executor.execute(&call).await })
    }

    async fn expect(&mut self, request: Request) {
        let observed = tokio::time::timeout(Duration::from_secs(5), self.requests.recv())
            .await
            .expect("fixture did not receive the request");
        assert_eq!(observed, Some(request));
    }

    async fn expect_call(&mut self, name: &str, tasks: bool) {
        self.expect(Request::Call {
            name: name.into(),
            tasks,
        })
        .await;
    }

    async fn stop(self) {
        self.manager.shutdown_all().await;
        self.web.abort();
    }
}

#[tokio::test]
async fn native_tasks_negotiation_is_per_tool_and_immediate_results_still_work() {
    let mut server = TestServer::start(true, 2_000).await;
    let result = server.call("lookup", "fast").await.unwrap().unwrap();
    server.expect_call("lookup", true).await;
    assert!(result.success && result.result.contains("inline"));

    let result = server.call("lookup-extra", "fast").await.unwrap().unwrap();
    server.expect_call("lookup-extra", false).await;
    assert!(result.success && result.result.contains("inline"));
    assert!(server.requests.try_recv().is_err());
    server.stop().await;

    let mut server = TestServer::start(false, 2_000).await;
    let result = server.call("lookup", "fast").await.unwrap().unwrap();
    server.expect_call("lookup", false).await;
    assert!(result.success && result.result.contains("inline"));
    server.stop().await;
}

#[tokio::test]
async fn native_tasks_poll_the_original_id_and_validate_the_terminal_result() {
    let mut server = TestServer::start(true, 2_000).await;
    let mut running = server.call("lookup", "pending");
    server.expect_call("lookup", true).await;
    tokio::select! {
        biased;
        result = &mut running => panic!("tool returned before polling: {result:?}"),
        () = server.expect(Request::Poll("task-pending".into())) => {}
    }
    assert!(!running.is_finished());
    server.ready.store(true, Ordering::SeqCst);
    let result = running.await.unwrap().unwrap();
    assert!(result.success && result.result.contains("finished"));
    while let Ok(request) = server.requests.try_recv() {
        assert_eq!(request, Request::Poll("task-pending".into()));
    }

    let error = server.call("lookup", "invalid").await.unwrap().unwrap_err();
    server.expect_call("lookup", true).await;
    server.expect(Request::Poll("task-invalid".into())).await;
    assert!(error
        .to_string()
        .contains("does not conform to outputSchema"));
    assert!(server.requests.try_recv().is_err());
    server.stop().await;
}

#[tokio::test]
async fn native_tasks_distinguish_a_deadline_from_a_server_confirmed_cancellation() {
    let mut server = TestServer::start(true, 500).await;
    let error = server
        .call("lookup", "cancelled")
        .await
        .unwrap()
        .unwrap_err();
    server.expect_call("lookup", true).await;
    server.expect(Request::Poll("task-cancelled".into())).await;
    assert!(error
        .to_string()
        .contains("server reported the task cancelled"));

    let waiting = server.call("lookup", "pending");
    server.expect_call("lookup", true).await;
    server.expect(Request::Poll("task-pending".into())).await;
    let error = waiting.await.unwrap().unwrap_err();
    assert!(error.to_string().contains("remote outcome is unconfirmed"));
    loop {
        let request = tokio::time::timeout(Duration::from_secs(5), server.requests.recv())
            .await
            .unwrap()
            .unwrap();
        match request {
            Request::Poll(id) if id == "task-pending" => {}
            Request::Cancel(id) if id == "task-pending" => break,
            request => panic!("unexpected request {request:?}"),
        }
    }
    assert!(server.requests.try_recv().is_err());
    server.stop().await;
}

#[tokio::test]
async fn native_tasks_cancelled_in_the_first_reply_need_no_followup_request() {
    let mut server = TestServer::start(true, 2_000).await;
    let error = server
        .call("lookup", "already-cancelled")
        .await
        .unwrap()
        .unwrap_err();
    server.expect_call("lookup", true).await;
    assert!(error
        .to_string()
        .contains("server reported the task cancelled"));
    assert!(server.requests.try_recv().is_err());
    server.stop().await;
}

#[tokio::test]
async fn losing_the_initial_tasks_reply_reports_an_unconfirmed_outcome() {
    let mut server = TestServer::start(true, 2_000).await;
    let error = server
        .call("lookup", "reply-lost")
        .await
        .unwrap()
        .unwrap_err();
    server.expect_call("lookup", true).await;
    let message = error.to_string();
    assert!(
        message.contains("Tool execution error")
            && message.contains("remote outcome is unconfirmed"),
        "{message}"
    );
    assert!(server.requests.try_recv().is_err());
    server.stop().await;
}

#[tokio::test]
async fn native_tasks_preserve_terminal_status_when_payload_is_unavailable() {
    let mut server = TestServer::start(true, 750).await;
    for (mode, status) in [
        ("completed-no-payload", "Completed"),
        ("failed-no-payload", "Failed"),
    ] {
        let error = server.call("lookup", mode).await.unwrap().unwrap_err();
        server.expect_call("lookup", true).await;
        server.expect(Request::Poll(format!("task-{mode}"))).await;
        let message = error.to_string();
        assert!(message.contains(&format!("reached {status}")), "{message}");
        assert!(
            message.contains("The final payload is unavailable"),
            "{message}"
        );
    }
    assert!(server.requests.try_recv().is_err());
    server.stop().await;
}

#[tokio::test]
async fn dropping_the_caller_cancels_the_same_native_task() {
    let mut server = TestServer::start(true, 2_000).await;
    let running = server.call("lookup", "pending");
    server.expect_call("lookup", true).await;
    server.expect(Request::Poll("task-pending".into())).await;
    running.abort();
    assert!(running.await.unwrap_err().is_cancelled());
    server.expect(Request::Cancel("task-pending".into())).await;
    assert!(server.requests.try_recv().is_err());
    server.stop().await;
}
