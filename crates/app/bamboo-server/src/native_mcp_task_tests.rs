use super::*;

use bamboo_agent_core::tools::ToolCall;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;
use tokio::sync::{mpsc, Notify};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

const TASK_CALL: &str = "host-task-call";
const TASK_IDS: [&str; 2] = ["remote-task-one", "remote-task-two"];
const TERMINAL_TEXTS: [&str; 2] = ["host-terminal-one", "host-terminal-two"];

#[derive(Default)]
struct McpTrace {
    dispatched: AtomicUsize,
    first_poll: Notify,
    ready: [AtomicBool; 2],
    cancelled: Notify,
}

struct TaskPeer {
    trace: Arc<McpTrace>,
    immediate: bool,
}

impl Respond for TaskPeer {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let envelope: Value = request.body_json().unwrap();
        let Some(id) = envelope.get("id") else {
            return ResponseTemplate::new(202);
        };
        let result = match envelope["method"].as_str().unwrap() {
            "server/discover" => json!({
                "resultType":"complete",
                "supportedVersions":["2026-07-28"],
                "capabilities":{"tools":{},"extensions":{"io.modelcontextprotocol/tasks":{}}},
                "ttlMs":0,"cacheScope":"private"
            }),
            "tools/list" => json!({
                "tools":[{"name":"lookup","description":"Controlled Host MCP lookup",
                    "inputSchema":{"type":"object"}}]
            }),
            "tools/call" => {
                assert_eq!(envelope["params"]["name"], "lookup");
                assert_eq!(
                    envelope["params"]["_meta"]["io.modelcontextprotocol/clientCapabilities"]
                        ["extensions"]["io.modelcontextprotocol/tasks"],
                    json!({})
                );
                let index = self.trace.dispatched.fetch_add(1, Ordering::SeqCst);
                if self.immediate {
                    json!({"resultType":"complete","content":[{"type":"text","text":TERMINAL_TEXTS[index]}]})
                } else {
                    task_reply("task", TASK_IDS[index])
                }
            }
            "tasks/get" => {
                let task_id = envelope["params"]["taskId"].as_str().unwrap();
                let index = TASK_IDS.iter().position(|id| *id == task_id).unwrap();
                self.trace.first_poll.notify_one();
                let mut reply = task_reply("complete", task_id);
                if self.trace.ready[index].load(Ordering::SeqCst) {
                    reply["status"] = json!("completed");
                    reply["result"] =
                        json!({"content":[{"type":"text","text":TERMINAL_TEXTS[index]}]});
                }
                reply
            }
            "tasks/cancel" => {
                assert!(TASK_IDS.contains(&envelope["params"]["taskId"].as_str().unwrap()));
                self.trace.cancelled.notify_one();
                json!({"resultType":"complete"})
            }
            "ping" => json!({}),
            method => panic!("unexpected MCP fixture request {method}"),
        };
        ResponseTemplate::new(200).set_body_json(json!({"jsonrpc":"2.0","id":id,"result":result}))
    }
}

fn task_reply(result_type: &str, task_id: &str) -> Value {
    json!({
        "resultType": result_type, "taskId":task_id, "status":"working",
        "createdAt":"2026-12-07T00:00:00Z", "lastUpdatedAt":"2026-12-07T00:00:00Z",
        "ttlMs":null, "pollIntervalMs":50
    })
}

struct ToolProvider {
    observations: mpsc::UnboundedSender<Vec<Message>>,
    invocations: AtomicUsize,
    tool_calls: usize,
}

#[async_trait]
impl LLMProvider for ToolProvider {
    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        _: Option<u32>,
        _: &str,
    ) -> Result<LLMStream, LLMError> {
        self.observations.send(messages.to_vec()).unwrap();
        let invocation = self.invocations.fetch_add(1, Ordering::SeqCst);
        let next = if invocation >= self.tool_calls {
            LLMChunk::Token("Lookup result received".into())
        } else {
            let schema = tools
                .iter()
                .find(|schema| schema.function.description == "Controlled Host MCP lookup")
                .expect("real Host must offer the configured MCP tool");
            LLMChunk::ToolCalls(vec![ToolCall {
                id: TASK_CALL.into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: schema.function.name.clone(),
                    arguments: json!({"lookup_key": invocation}).to_string(),
                },
            }])
        };
        Ok(Box::pin(futures::stream::iter([
            Ok(next),
            Ok(LLMChunk::Done),
        ])))
    }
}

struct HostFixture {
    session_id: &'static str,
    state: web::Data<AppState>,
    trace: Arc<McpTrace>,
    provider: mpsc::UnboundedReceiver<Vec<Message>>,
    _home: tempfile::TempDir,
    _peer: MockServer,
}

impl HostFixture {
    async fn new(session_id: &'static str, immediate: bool, tool_calls: usize) -> Self {
        let home = tempfile::tempdir().unwrap();
        let trace = Arc::new(McpTrace::default());
        let peer = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/mcp"))
            .respond_with(TaskPeer {
                trace: trace.clone(),
                immediate,
            })
            .mount(&peer)
            .await;
        let (observations, provider) = mpsc::unbounded_channel();
        let state = state(
            home.path(),
            Arc::new(ToolProvider {
                observations,
                invocations: AtomicUsize::new(0),
                tool_calls,
            }),
        )
        .await;
        let config = serde_json::from_value(json!({
            "host-fixture":{"url":format!("{}/mcp", peer.uri()),
                "request_timeout_ms":15_000,"task_tools":["lookup"]}
        }))
        .unwrap();
        state
            .mcp_manager
            .reconcile_from_config_transactional(&config)
            .await
            .unwrap();
        seed(&state, session_id).await;
        Self {
            session_id,
            state,
            trace,
            provider,
            _home: home,
            _peer: peer,
        }
    }

    async fn activate(&self, key: &str) -> String {
        let input = chat(&self.state, self.session_id, "Run the configured lookup").await;
        let (status, response, _) = request_headers(
            &self.state,
            "/openai/v1/chat/completions",
            activation_body(),
            &activation_headers(&input, key, self.session_id),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{response}");
        response["run_id"].as_str().unwrap().into()
    }

    async fn next_model_call(&mut self, phase: &'static str) -> Vec<Message> {
        tokio::time::timeout(Duration::from_secs(20), self.provider.recv())
            .await
            .unwrap_or_else(|_| panic!("Host did not reach the provider during {phase}"))
            .unwrap()
    }

    async fn wait_for_idle(&self) {
        tokio::time::timeout(Duration::from_secs(20), async {
            while self
                .state
                .session_activation_router
                .has_activation_owner_or_reservation(self.session_id)
                .await
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the original activation owner must release the Root");
    }

    async fn expect_running_ack(&mut self) -> String {
        assert!(paired_results(&self.next_model_call("original input").await).is_empty());
        let messages = self.next_model_call("running receipt").await;
        let paired = paired_results(&messages);
        assert_eq!(paired.len(), 1);
        let handle = running_handle(paired[0]);
        assert!(matches!(
            done(&self.state, self.session_id).await,
            AgentStatus::Completed
        ));
        self.wait_for_idle().await;
        handle
    }
}

fn paired_results(messages: &[Message]) -> Vec<&Message> {
    messages
        .iter()
        .filter(|message| {
            message.role == Role::Tool && message.tool_call_id.as_deref() == Some(TASK_CALL)
        })
        .collect()
}

fn running_handle(message: &Message) -> String {
    let ack: Value = serde_json::from_str(&message.content).unwrap();
    assert_eq!(ack["status"], "running");
    let handle = ack["handle"].as_str().unwrap();
    assert_ne!(handle, TASK_CALL);
    handle.to_owned()
}

#[actix_web::test]
async fn mcp_tool_lists_preserve_details_and_filter_by_server() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let state = state(home.path(), OutputProvider::new(false)).await;
    let peer = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(TaskPeer {
            trace: Arc::default(),
            immediate: true,
        })
        .mount(&peer)
        .await;
    let config = serde_json::from_value(json!({
        "alpha": {"url": peer.uri()},
        "beta": {"url": peer.uri()},
    }))
    .unwrap();
    state
        .mcp_manager
        .reconcile_from_config_transactional(&config)
        .await
        .unwrap();
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::configure_routes),
    )
    .await;
    let all: Value = test::call_and_read_body_json(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/mcp/tools")
            .to_request(),
    )
    .await;
    let tools = all["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 2);
    for id in ["alpha", "beta"] {
        let expected = json!({
            "alias": state.mcp_manager.tool_index().generate_alias(id, "lookup"),
            "server_id": id, "original_name": "lookup",
            "description": "Controlled Host MCP lookup", "parameters": {"type": "object"},
        });
        assert!(tools.contains(&expected), "{all}");
        let scoped: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get()
                .uri(&format!("/api/v1/mcp/servers/{id}/tools"))
                .to_request(),
        )
        .await;
        assert_eq!(scoped, json!({"tools": [expected]}));
    }
    state.mcp_manager.shutdown_all().await;
}

#[actix_web::test]
async fn native_root_mcp_task_acknowledges_then_wakes_the_idle_host() {
    let _proof = HTTP_PROOF.lock().await;
    let mut fixture = HostFixture::new("native-mcp-task-wake", false, 1).await;
    let origin = fixture.activate("native-task-proof").await;
    let handle = fixture.expect_running_ack().await;
    tokio::time::timeout(Duration::from_secs(10), fixture.trace.first_poll.notified())
        .await
        .expect("Host still owns polling after the original run finished");

    fixture.trace.ready[0].store(true, Ordering::SeqCst);
    let messages = fixture.next_model_call("idle completion").await;
    assert_eq!(paired_results(&messages).len(), 1);
    let terminal: Vec<_> = messages
        .iter()
        .filter(|m| m.content.contains(TERMINAL_TEXTS[0]))
        .collect();
    assert_eq!(terminal.len(), 1);
    assert_eq!(terminal[0].role, Role::User);
    assert_eq!(terminal[0].id, handle);
    let correlation = &terminal[0].metadata.as_ref().unwrap()["session_message"]["body"]["data"];
    assert_eq!(correlation["tool_call_id"], TASK_CALL);
    assert_eq!(correlation["run_id"], origin);
    assert!(matches!(
        done(&fixture.state, fixture.session_id).await,
        AgentStatus::Completed
    ));
    assert_ne!(
        fixture.state.agent_runners.read().await[fixture.session_id].run_id,
        origin
    );
    fixture.wait_for_idle().await;
    assert_eq!(fixture.trace.dispatched.load(Ordering::SeqCst), 1);
    assert!(fixture.provider.try_recv().is_err());
}

#[actix_web::test]
async fn native_root_mcp_task_returns_an_immediate_result_inline() {
    let _proof = HTTP_PROOF.lock().await;
    let mut fixture = HostFixture::new("native-mcp-task-inline", true, 1).await;
    fixture.activate("native-task-immediate").await;
    assert!(paired_results(&fixture.next_model_call("original input").await).is_empty());
    let messages = fixture.next_model_call("immediate result").await;
    let paired = paired_results(&messages);
    assert_eq!(paired.len(), 1);
    assert!(paired[0].content.contains(TERMINAL_TEXTS[0]));
    assert!(matches!(
        done(&fixture.state, fixture.session_id).await,
        AgentStatus::Completed
    ));
    assert_eq!(fixture.trace.dispatched.load(Ordering::SeqCst), 1);
    assert!(fixture.provider.try_recv().is_err());
}

#[actix_web::test]
async fn native_root_mcp_task_stop_cancels_the_detached_owner_without_replaying() {
    let _proof = HTTP_PROOF.lock().await;
    let mut fixture = HostFixture::new("native-mcp-task-cancel", false, 1).await;
    let origin = fixture.activate("native-task-cancel").await;
    let handle = fixture.expect_running_ack().await;
    let endpoint = format!("/api/v1/sessions/{}/stop", fixture.session_id);
    let (status, _, _) = request_headers(
        &fixture.state,
        &endpoint,
        json!({}),
        &[("Bamboo-Run-Id", "not-this-run".into())],
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, result, _) = request_headers(
        &fixture.state,
        &endpoint,
        json!({}),
        &[("Bamboo-Run-Id", origin)],
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{result}");
    expect_remote_cancellation(&mut fixture, &handle).await;
}

#[actix_web::test]
async fn native_root_mcp_task_websocket_stop_cancels_the_detached_owner() {
    use actix_web::HttpServer;
    use futures::SinkExt;
    use tokio_tungstenite::{connect_async, tungstenite::Message as WsMessage};

    let _proof = HTTP_PROOF.lock().await;
    let mut fixture = HostFixture::new("native-mcp-task-ws-stop", false, 1).await;
    fixture.activate("native-task-ws-stop").await;
    let handle = fixture.expect_running_ack().await;

    let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let address = listener.local_addr().unwrap();
    let state = fixture.state.clone();
    let server = HttpServer::new(move || {
        App::new()
            .app_data(state.clone())
            .configure(crate::configure_routes)
    })
    .workers(1)
    .disable_signals()
    .listen(listener)
    .unwrap()
    .run();
    let server_handle = server.handle();
    let server_task = tokio::spawn(server);
    let (mut client, _) = tokio::time::timeout(
        Duration::from_secs(10),
        connect_async(format!("ws://{address}/v2/stream")),
    )
    .await
    .expect("live websocket opened")
    .unwrap();
    client
        .send(WsMessage::Text(
            json!({"type":"stop","session_id":fixture.session_id})
                .to_string()
                .into(),
        ))
        .await
        .unwrap();
    expect_remote_cancellation(&mut fixture, &handle).await;
    drop(client);
    server_handle.stop(false).await;
    server_task.await.unwrap().unwrap();
}

async fn expect_remote_cancellation(fixture: &mut HostFixture, handle: &str) {
    tokio::time::timeout(Duration::from_secs(10), fixture.trace.cancelled.notified())
        .await
        .expect("Host Stop reaches the same remote task");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let backlog = fixture
                .state
                .session_inbox
                .inspect(fixture.session_id)
                .await
                .unwrap();
            if backlog.pending == 1 {
                assert!(!backlog.activation_pending());
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the cancellation result is durably queued for the next turn");
    assert!(
        tokio::time::timeout(Duration::from_millis(200), fixture.provider.recv())
            .await
            .is_err()
    );

    fixture
        .state
        .session_messenger
        .send(SessionMessageEnvelope::user_input(
            fixture.session_id,
            "Continue",
        ))
        .await
        .unwrap();
    let messages = fixture
        .next_model_call("next turn after cancellation")
        .await;
    assert_eq!(paired_results(&messages).len(), 1);
    assert_eq!(
        messages
            .iter()
            .filter(|message| {
                message.id == handle
                    && message.role == Role::User
                    && message
                        .content
                        .contains("The remote outcome is unconfirmed")
            })
            .count(),
        1
    );
    assert_eq!(fixture.trace.dispatched.load(Ordering::SeqCst), 1);
}

#[actix_web::test]
async fn native_root_mcp_task_reused_provider_call_ids_keep_distinct_handles() {
    let _proof = HTTP_PROOF.lock().await;
    let mut fixture = HostFixture::new("native-mcp-task-reused-call-id", false, 2).await;
    let origin = fixture.activate("native-task-reused-id").await;
    assert!(paired_results(&fixture.next_model_call("original input").await).is_empty());
    let first_ack = fixture.next_model_call("first running receipt").await;
    let first = running_handle(paired_results(&first_ack).last().unwrap());
    let second_ack = fixture.next_model_call("second running receipt").await;
    let second = running_handle(paired_results(&second_ack).last().unwrap());
    assert_ne!(first, second);
    assert!(matches!(
        done(&fixture.state, fixture.session_id).await,
        AgentStatus::Completed
    ));
    fixture.wait_for_idle().await;
    assert_eq!(fixture.trace.dispatched.load(Ordering::SeqCst), 2);

    for (index, handle) in [(1, second.as_str()), (0, first.as_str())] {
        fixture.trace.ready[index].store(true, Ordering::SeqCst);
        let messages = fixture
            .next_model_call("out-of-order remote completion")
            .await;
        let matched: Vec<_> = messages
            .iter()
            .filter(|message| message.id == handle)
            .collect();
        assert_eq!(matched.len(), 1);
        assert!(matched[0].content.contains(TERMINAL_TEXTS[index]));
        let correlation = &matched[0].metadata.as_ref().unwrap()["session_message"]["body"]["data"];
        assert_eq!(correlation["tool_call_id"], TASK_CALL);
        assert_eq!(correlation["run_id"], origin);
        assert!(matches!(
            done(&fixture.state, fixture.session_id).await,
            AgentStatus::Completed
        ));
        fixture.wait_for_idle().await;
    }
    assert_eq!(fixture.trace.dispatched.load(Ordering::SeqCst), 2);
}
