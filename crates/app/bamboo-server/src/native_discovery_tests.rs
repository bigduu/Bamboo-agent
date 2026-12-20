//! Exercise Native Main admission, discovery and execution using real HTTP handlers.
//! The positive script echoes the user's query verbatim and selects a newly
//! advertised tool. Expected rankings and answers live in the grader.
use super::*;
use bamboo_agent_core::{Tool, ToolClass, ToolResult};
use bamboo_domain::{CapabilityLoadingMode, DISCOVERY_CONTROL_FALLBACK_TOOL_NAME as DISCOVER};
use bamboo_server_tools::ToolSurfaceFactory;
use bamboo_tools::tools::{SessionMemoryTool, WebFetchTool};

const PAGE: &str = "https://fixture.invalid/note";

// Keep the production definition and the Host's dispatch and permission gates.
// Only the page response is fixed. Never resolve a host or touch the network.
struct OfflinePage;

#[async_trait]
impl Tool for OfflinePage {
    fn name(&self) -> &str {
        WebFetchTool.name()
    }
    fn description(&self) -> &str {
        WebFetchTool.description()
    }
    fn parameters_schema(&self) -> Value {
        WebFetchTool.parameters_schema()
    }
    fn classify(&self, args: &Value) -> ToolClass {
        WebFetchTool.classify(args)
    }
    async fn invoke(&self, args: Value, _: ToolCtx) -> Result<ToolOutcome, ToolError> {
        assert_eq!(args["url"], PAGE);
        Ok(ToolOutcome::Completed(ToolResult::text(
            true,
            "Page label: cobalt",
        )))
    }
}

#[derive(Default)]
enum Operation {
    #[default]
    UseLoaded,
    SearchOnly,
    UnassignedSection,
}

#[derive(Default)]
struct Script {
    requests: Mutex<Vec<Request>>,
    operation: Operation,
    revoke: std::sync::OnceLock<Arc<tokio::sync::RwLock<bamboo_llm::Config>>>,
}

struct Request {
    tools: Vec<ToolSchema>,
    memory_guide: String,
    unavailable: bool,
}

impl Request {
    fn has(&self, name: &str) -> bool {
        self.tools.iter().any(|schema| schema.function.name == name)
    }

    fn memory_hidden(&self) -> bool {
        !self.has("memory") && self.memory_guide.is_empty()
    }

    fn advertises_pause(&self) -> bool {
        self.tools.iter().any(|tool| {
            tool.function.name == DISCOVER && tool.function.description.contains("Sleep")
        })
    }

    fn check_memory_guide(&self, deferred: bool, durable: bool) {
        assert!(self.memory_guide.contains("action=session_read"));
        assert_eq!(self.memory_guide.contains("action=query"), durable);
        assert_eq!(self.memory_guide.contains("action=get"), durable);
        assert_eq!(
            self.memory_guide.contains("discover_capabilities"),
            deferred
        );
    }
}

fn command(id: &str, name: &str, args: Value) -> LLMChunk {
    LLMChunk::ToolCalls(vec![ToolCall {
        id: id.into(),
        tool_type: "function".into(),
        function: FunctionCall {
            name: name.into(),
            arguments: args.to_string(),
        },
    }])
}

#[async_trait]
impl LLMProvider for Script {
    async fn capability_loading_mode(&self, _: &str, _: Option<&str>) -> CapabilityLoadingMode {
        CapabilityLoadingMode::StickyFallback
    }

    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        _: Option<u32>,
        _: &str,
    ) -> Result<LLMStream, LLMError> {
        let round = self.requests.lock().unwrap().len();
        // Revoke both tools while the provider is answering. Search for Sleep
        // because sticky deduplication could hide an already loaded memory
        // definition even if the Host forgot to recheck the live policy.
        if let (Some(config), 1) = (self.revoke.get(), round) {
            config
                .write()
                .await
                .tools
                .disabled
                .extend(["memory".into(), "Sleep".into()]);
        }
        let mut requests = self.requests.lock().unwrap();
        let reply = match round {
            0 => {
                let input = messages
                    .iter()
                    .rev()
                    .find(|m| {
                        m.role == Role::User
                            && !bamboo_domain::session::history::is_hidden_from_ui(m)
                            && !m.content.contains("BAMBOO_CONTEXT_BLOCK_START")
                    })
                    .unwrap();
                command(
                    "search",
                    DISCOVER,
                    json!({"query":input.content,"kinds":["tool"],"limit":1}),
                )
            }
            1 if matches!(self.operation, Operation::SearchOnly) => {
                LLMChunk::Token("Search complete".into())
            }
            1 if matches!(self.operation, Operation::UnassignedSection) => command(
                "action",
                "memory",
                json!({"action":"query","scope":"section","query":"iris"}),
            ),
            1 if self.revoke.get().is_some() => command(
                "refresh",
                DISCOVER,
                json!({"query":"tool:Sleep","kinds":["tool"],"limit":1}),
            ),
            2 if self.revoke.get().is_some() => command(
                "stale",
                "memory",
                json!({"action":"session_read","topic":"decision"}),
            ),
            3 if self.revoke.get().is_some() => LLMChunk::Token("No access".into()),
            1 => {
                let loaded = tools
                    .iter()
                    .find(|next| !requests[0].has(&next.function.name));
                match loaded.map(|schema| schema.function.name.as_str()) {
                    Some("memory") => command(
                        "action",
                        "memory",
                        json!({"action":"session_read","topic":"decision"}),
                    ),
                    Some("Sleep") => command("action", "Sleep", json!({"seconds":0.01})),
                    Some("WebFetch") => command(
                        "action",
                        "WebFetch",
                        json!({"url":PAGE,"prompt":"Read the label"}),
                    ),
                    _ => LLMChunk::Token("No matching operation".into()),
                }
            }
            2 => {
                let output = messages
                    .iter()
                    .find(|m| m.tool_call_id.as_deref() == Some("action"))
                    .unwrap();
                let answer = serde_json::from_str::<Value>(&output.content)
                    .ok()
                    .and_then(|v| v["content"].as_str().map(str::to_owned))
                    .unwrap_or_else(|| output.content.clone());
                LLMChunk::Token(answer)
            }
            _ => panic!("unexpected provider request"),
        };
        requests.push(Request {
            tools: tools.to_vec(),
            memory_guide: messages
                .iter()
                .find(|m| m.content.contains("On-demand memory"))
                .map(|m| m.content.clone())
                .unwrap_or_default(),
            unavailable: messages.iter().any(|m| {
                m.content
                    .contains("previously discovered tools are unavailable")
            }),
        });
        Ok(Box::pin(futures::stream::iter([
            Ok(reply),
            Ok(LLMChunk::Done),
        ])))
    }
}

fn overlay(state: &mut AppState, tool: Arc<dyn Tool>) {
    state.tool_factory = ToolSurfaceFactory::new(
        state.tools_for(ToolSurface::Base),
        state.tools_for(ToolSurface::WithTask),
        Arc::new(OverlayToolExecutor::new(
            state.tools_for(ToolSurface::Root),
            tool,
        )),
    );
}

async fn run(state: &web::Data<AppState>, id: &str, query: &str) -> Session {
    seed(state, id).await;
    let (status, receipt) = http(
        state,
        "/api/v1/chat",
        json!({
            "session_id":id,"message":query,"workspace_path":state.app_data_dir
        }),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{receipt}");
    assert!(matches!(done(state, id).await, AgentStatus::Completed));
    state.storage.load_session(id).await.unwrap().unwrap()
}

// Discovery is scored from the persisted control result. Schema loading is
// scored independently from the next request actually received by the provider.
fn discovered(session: &Session, id: &str) -> Vec<Value> {
    let result = session
        .messages
        .iter()
        .find(|m| m.tool_call_id.as_deref() == Some(id))
        .unwrap();
    assert_eq!(result.tool_success, Some(true), "{}", result.content);
    let body = result
        .content
        .strip_prefix("<loaded_tools>")
        .unwrap()
        .strip_suffix("</loaded_tools>")
        .unwrap();
    serde_json::from_str::<Value>(body).unwrap()["tools"]
        .as_array()
        .unwrap()
        .clone()
}

#[actix_web::test]
async fn http_bilingual_discovery_load_invocation_and_result() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let provider = Arc::new(Script::default());
    let mut host = app_state(home.path(), provider.clone()).await;
    overlay(&mut host, Arc::new(OfflinePage));
    let state = web::Data::new(host);
    // Use the Root inventory as a reference independent of the discovery
    // result and provider projection. Truncating both must still fail.
    let registered = state.tools_for(ToolSurface::Root).list_tools();
    let mut counts = [0usize; 4];
    let cases = [
        ("打开网页", "WebFetch", "Page label: cobalt"),
        ("fetch url", "WebFetch", "Page label: cobalt"),
        ("读取会话笔记", "memory", "Keep label iris"),
        ("session notes", "memory", "Keep label iris"),
        ("等待几秒", "Sleep", "Slept for 0.01 seconds"),
        ("pause seconds", "Sleep", "Slept for 0.01 seconds"),
        ("请实际暂停 0.01 秒", "Sleep", "Slept for 0.01 seconds"),
        ("wait for 0.01 seconds", "Sleep", "Slept for 0.01 seconds"),
        ("请帮我读本次 session 笔记", "memory", "Keep label iris"),
        ("tool:Sleep", "Sleep", "Slept for 0.01 seconds"),
    ];
    for (index, (query, name, answer)) in cases.iter().copied().enumerate() {
        let id = format!("native-discovery-{index}");
        if name == "memory" {
            state
                .memory_store
                .write_session_topic(&id, "decision", answer)
                .await
                .unwrap();
        }
        let session = run(&state, &id, query).await;
        let requests = std::mem::take(&mut *provider.requests.lock().unwrap());
        let initial = &requests[0];
        assert!(initial.has(DISCOVER) && !initial.has(name));
        assert!(initial.advertises_pause());
        if name == "Sleep" {
            assert!(!requests[1].advertises_pause());
        }
        initial.check_memory_guide(true, true);
        let definitions = discovered(&session, "search");
        assert!(definitions.len() <= 1);
        let found = definitions
            .first()
            .is_some_and(|d| d["function"]["name"] == name);
        let expected = registered
            .iter()
            .find(|tool| tool.function.name == name)
            .unwrap();
        let expected = json!(expected);
        let loaded = definitions.first() == Some(&expected)
            && requests[1]
                .tools
                .iter()
                .any(|tool| tool.function.name == name && json!(tool) == expected);
        let mut calls = session
            .messages
            .iter()
            .filter_map(|m| m.tool_calls.as_ref())
            .flatten();
        let search = calls.next().unwrap();
        assert_eq!(search.function.name, DISCOVER);
        assert_eq!(
            serde_json::from_str::<Value>(&search.function.arguments).unwrap()["query"],
            query
        );
        let first = calls.next().is_some_and(|c| {
            let args: Value = serde_json::from_str(&c.function.arguments).unwrap();
            c.function.name == name
                && c.id == "action"
                && match name {
                    "WebFetch" => args["url"] == PAGE && args["prompt"] == "Read the label",
                    "Sleep" => args["seconds"] == 0.01,
                    "memory" => args["action"] == "session_read" && args["topic"] == "decision",
                    _ => false,
                }
        });
        assert!(calls.next().is_none());
        let invoked = first
            && session.messages.iter().any(|m| {
                m.tool_call_id.as_deref() == Some("action") && m.tool_success == Some(true)
            });
        let completed = session
            .messages
            .iter()
            .rev()
            .find(|m| m.role == Role::Assistant)
            .is_some_and(|m| m.content == answer);
        let scores = [found, loaded, invoked, completed];
        for (count, hit) in counts.iter_mut().zip(scores) {
            *count += usize::from(hit);
        }
        eprintln!("native discovery {query} {name} {scores:?}");
    }
    eprintln!(
        "native discovery n={} found={} loaded={} invoked={} completed={}",
        cases.len(),
        counts[0],
        counts[1],
        counts[2],
        counts[3]
    );
    assert_eq!(counts, [cases.len(); 4]);
}

#[actix_web::test]
async fn session_only_schema_does_not_invite_durable_recall() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let provider = Arc::new(Script::default());
    let mut host = app_state(home.path(), provider.clone()).await;
    let id = "discovery-session-only";
    host.memory_store
        .write_session_topic(id, "decision", "Local note")
        .await
        .unwrap();
    let notes = SessionMemoryTool::with_memory_store(host.memory_store.clone());
    let original = json!(notes.to_schema());
    overlay(&mut host, Arc::new(notes));
    let session = run(&web::Data::new(host), id, "读取会话笔记").await;
    assert_eq!(discovered(&session, "search"), [original]);
    let requests = provider.requests.lock().unwrap();
    requests[0].check_memory_guide(true, false);
    requests[1].check_memory_guide(false, false);
    assert_eq!(session.messages.last().unwrap().content, "Local note");
}

#[actix_web::test]
async fn a_loaded_memory_schema_does_not_grant_section_access() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let provider = Arc::new(Script {
        operation: Operation::UnassignedSection,
        ..Default::default()
    });
    let state = state(home.path(), provider.clone()).await;
    let session = run(&state, "discovery-unassigned", "tool:memory").await;
    assert_eq!(
        discovered(&session, "search")[0]["function"]["name"],
        "memory"
    );
    let requests = provider.requests.lock().unwrap();
    assert!(requests[1].has("memory"));
    let action = session
        .messages
        .iter()
        .find(|m| m.tool_call_id.as_deref() == Some("action"))
        .unwrap();
    assert_eq!(action.tool_success, Some(false));
    assert!(
        action.content.contains("server-assigned Section"),
        "{}",
        action.content
    );
}

#[actix_web::test]
async fn disabled_and_host_only_tools_stay_hidden_even_by_id() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let provider = Arc::new(Script {
        operation: Operation::SearchOnly,
        ..Default::default()
    });
    let state = state(home.path(), provider.clone()).await;
    state
        .config
        .write()
        .await
        .tools
        .disabled
        .push("memory".into());
    for (index, query) in ["tool:memory", "读取会话笔记", "tool:Workspace"]
        .iter()
        .enumerate()
    {
        let session = run(&state, &format!("discovery-denied-{index}"), query).await;
        let requests = std::mem::take(&mut *provider.requests.lock().unwrap());
        assert!(requests
            .iter()
            .all(|r| r.memory_hidden() && !r.has("Workspace")));
        for tool in discovered(&session, "search") {
            assert!(!matches!(
                tool["function"]["name"].as_str(),
                Some("Workspace" | "memory")
            ));
        }
    }
}

#[actix_web::test]
async fn revocation_removes_the_guide_and_blocks_a_stale_call() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let provider = Arc::new(Script::default());
    let state = state(home.path(), provider.clone()).await;
    provider.revoke.set(state.config.clone()).unwrap();
    let session = run(&state, "discovery-revoked", "读取会话笔记").await;
    let requests = provider.requests.lock().unwrap();
    assert_eq!(requests.len(), 4);
    assert_eq!(
        discovered(&session, "search")[0]["function"]["name"],
        "memory"
    );
    assert!(requests[1].has("memory"));
    requests[1].check_memory_guide(false, true);
    assert!(requests.iter().all(|r| !r.has("Sleep")));
    assert!(requests[..2].iter().all(Request::advertises_pause));
    assert!(!requests[2..].iter().any(Request::advertises_pause));
    assert!(requests[2].unavailable);
    assert!(requests[2..].iter().all(Request::memory_hidden));
    assert!(discovered(&session, "refresh")
        .iter()
        .all(|d| d["function"]["name"] != "Sleep"));
    let stale = session
        .messages
        .iter()
        .find(|m| m.tool_call_id.as_deref() == Some("stale"))
        .unwrap();
    assert_eq!(stale.tool_success, Some(false));
    assert!(stale.content.contains("not callable"), "{}", stale.content);
}
