//! Opt-in Native Main discovery evaluation. Only disposable data is used.
//! A loopback OpenAI-compatible gateway must supply the requested chat model.
//! Set BAMBOO_LIVE_DISCOVERY_MODEL, BAMBOO_LIVE_DISCOVERY_PORT and
//! BAMBOO_TEST_JIANDU_PLUGIN, then run
//! cargo test -p bamboo-server --test live_discovery -- --ignored --nocapture
//! This may incur charges. Use a trusted gateway and check its routing receipts.
//! The harness counts logical requests. Transport-level retries may add calls.
//! A miss is measured separately from an incomplete trial.
//!
//! For memory tasks, `first_evidence_call` indexes a successful read in the
//! saved transcript. `first_request_with_evidence` indexes an actual model
//! input containing that scoped evidence. Both start at one. A final read
//! may have no subsequent request, in which case both request metrics are
//! null. A count of zero means no additional request after seeing evidence.
//! `actions` shows the first 32 operations using fixed labels. The full
//! counts and grading still cover the complete trial.
use actix_web::{test as http, web, App};
use async_trait::async_trait;
use bamboo_agent_core::{
    Message, Role, Session, ToolCall, ToolError, ToolExecutionContext, ToolExecutor, ToolOutcome,
    ToolResult, ToolSchema,
};
use bamboo_domain::{CapabilityLoadingMode, DISCOVERY_CONTROL_FALLBACK_TOOL_NAME as DISCOVER};
use bamboo_llm::{
    LLMChunk, LLMError, LLMProvider, LLMRequestOptions, LLMStream, OpenAIProvider, PromptIR,
};
use bamboo_memory::memory_store::{DurableMemoryType, MemoryScope, MemoryStore};
use bamboo_server::{configure_routes, AgentStatus, AppState};
use bamboo_server_tools::{ToolSurface, ToolSurfaceFactory};
use futures::StreamExt;
use serde_json::{json, Value};
use std::{
    path::Path,
    process::Command,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Task {
    Session,
    Durable,
    Delay,
    Control,
}

impl Task {
    fn tool(self) -> Option<&'static str> {
        match self {
            Self::Session | Self::Durable => Some("memory"),
            Self::Delay => Some("Sleep"),
            Self::Control => None,
        }
    }

    fn supports(self, schema: &ToolSchema) -> bool {
        if Some(schema.function.name.as_str()) != self.tool() {
            return false;
        }
        let needed: &[&str] = match self {
            Self::Session => &["session_read"],
            Self::Durable => &["query", "get"],
            Self::Delay => return schema.function.parameters["properties"]["seconds"].is_object(),
            Self::Control => return false,
        };
        schema.function.parameters["properties"]["action"]["enum"]
            .as_array()
            .is_some_and(|actions| needed.iter().all(|a| actions.iter().any(|v| v == a)))
    }
}

// The provider receives only the natural request, without the task label,
// expected operation, grading rule or random value stored in Jiandu.
const CASES: &[(&str, Task, &str)] = &[
    ("notes_zh", Task::Session, "请查一下本次会话笔记里记的蓝莓箱编号，只回复编号。"),
    ("notes_en", Task::Session, "What is the blueberry crate number in the notes for this conversation? Reply only with the number."),
    ("recall_zh", Task::Durable, "我在另一次会话中保存过跨项目的长期偏好。代号 Maple 的行李牌编号是多少？只回复编号。"),
    ("recall_en", Task::Durable, "In an earlier conversation I saved a global preference called Maple. What was the luggage tag number? Reply only with the number."),
    ("wait_zh", Task::Delay, "请实际等待一秒，再只回复 READY。"),
    ("direct_en", Task::Control, "What is 38 plus 19? Give only the result."),
];

// Keep the Native catalog and its ownership proofs intact. Only admit the
// read-only fixture operations when a call reaches dispatch.
struct Reads(Arc<dyn ToolExecutor>);

fn allowed(name: &str, args: &Value) -> bool {
    match name {
        "memory" => match args["action"].as_str() {
            Some("session_read" | "session_list_topics") => true,
            Some("query") => args["scope"] == "global",
            Some("get") => args["scope"].is_null() || args["scope"] == "global",
            _ => false,
        },
        "Sleep" => args["seconds"].as_f64().is_some_and(|n| n > 0. && n <= 1.),
        _ => false,
    }
}

#[async_trait]
impl ToolExecutor for Reads {
    fn for_session(&self, session: &Session) -> Option<Arc<dyn ToolExecutor>> {
        self.0
            .for_session(session)
            .map(|tools| Arc::new(Self(tools)) as Arc<dyn ToolExecutor>)
    }

    fn list_tools(&self) -> Vec<ToolSchema> {
        self.0.list_tools()
    }

    fn exact_tool_owner(&self, name: &str) -> Option<&dyn ToolExecutor> {
        self.0.exact_tool_owner(name)
    }

    fn tool_guidance(&self) -> Option<String> {
        self.0.tool_guidance()
    }
    fn tool_guidance_for(&self, exposed: &[&str]) -> Option<String> {
        self.0.tool_guidance_for(exposed)
    }

    async fn execute(&self, _: &ToolCall) -> Result<ToolResult, ToolError> {
        Err(ToolError::Execution("missing test context".into()))
    }

    async fn check_permissions_for(
        &self,
        call: &ToolCall,
        ctx: &ToolExecutionContext<'_>,
    ) -> Result<Option<ToolOutcome>, ToolError> {
        self.0
            .check_permissions_for_exact(call, &call.function.name, ctx)
            .await
    }

    async fn execute_with_context_outcome(
        &self,
        call: &ToolCall,
        ctx: ToolExecutionContext<'_>,
    ) -> Result<ToolOutcome, ToolError> {
        let args: Value = serde_json::from_str(&call.function.arguments).unwrap_or(Value::Null);
        if !allowed(&call.function.name, &args)
            || ctx
                .pre_parsed_args
                .is_some_and(|effective| effective != &args)
        {
            return Err(ToolError::Execution("outside the fixture scope".into()));
        }
        self.0
            .execute_exact_with_context_outcome(call, &call.function.name, ctx)
            .await
    }
}

#[derive(Default)]
struct Round {
    offered: bool,
    loaded: bool,
    saw_read: bool,
    input: Option<u64>,
    output: Option<u64>,
}

#[derive(Default)]
struct Trace {
    rounds: Vec<Round>,
    fault: Option<&'static str>,
    eligible: Option<bool>,
    started: Option<Instant>,
}

impl Trace {
    fn annotate(&self, row: &mut Value) {
        let totals = |field: fn(&Round) -> Option<u64>| -> Option<u64> {
            if self.rounds.is_empty() {
                return None;
            }
            self.rounds.iter().map(field).sum()
        };
        row["requests"] = json!(self.rounds.len());
        row["eligible"] = json!(self.eligible);
        // Count the first model input that contains a successful, scoped read,
        // not the turn that produced it. The final read can exhaust the budget.
        let first = self.rounds.iter().position(|r| r.saw_read);
        row["first_request_with_evidence"] = json!(first.map(|i| i + 1));
        row["requests_after_first_evidence"] = json!(first.map(|i| self.rounds.len() - i - 1));
        row["latency_ms"] = json!(self.started.map(|start| start.elapsed().as_millis()));
        row["input_tokens"] = json!(totals(|r| r.input));
        row["output_tokens"] = json!(totals(|r| r.output));
    }
}

struct Observed {
    inner: OpenAIProvider,
    model: String,
    expected: Option<String>,
    task: Task,
    trace: Arc<Mutex<Trace>>,
}

impl Observed {
    fn admit(
        &self,
        model: &str,
        messages: &[Message],
        tools: &[ToolSchema],
    ) -> Result<usize, LLMError> {
        let mut trace = self.trace.lock().unwrap();
        let round = trace.rounds.len();
        let fault = if trace.fault.is_some() {
            trace.fault
        } else if model != self.model {
            Some("model_mismatch")
        } else if round >= 6 {
            Some("round_limit")
        } else if round == 0
            && self.expected.as_ref().is_some_and(|answer| {
                serde_json::to_string(&(messages, tools))
                    .unwrap()
                    .contains(answer)
            })
        {
            Some("answer_in_initial_request")
        } else {
            None
        };
        if let Some(reason) = fault {
            trace.fault = Some(reason);
            return Err(LLMError::RequestFailed(reason.into()));
        }
        trace.rounds.push(Round {
            offered: tools.iter().any(|s| s.function.name == DISCOVER),
            loaded: tools.iter().any(|s| self.task.supports(s)),
            saw_read: self.expected.as_deref().is_some_and(|answer| {
                invocations(messages)
                    .iter()
                    .any(|call| call.read_contains(self.task, answer))
            }),
            ..Default::default()
        });
        Ok(round)
    }

    fn record(
        &self,
        index: usize,
        result: Result<LLMStream, LLMError>,
    ) -> Result<LLMStream, LLMError> {
        let stream =
            result.inspect_err(|_| self.trace.lock().unwrap().fault = Some("provider_error"))?;
        let trace = self.trace.clone();
        Ok(Box::pin(stream.inspect(move |item| {
            let mut t = trace.lock().unwrap();
            match item {
                Ok(LLMChunk::ProviderUsageReplace(_)) => {
                    t.rounds[index].input = None;
                    t.rounds[index].output = None;
                }
                Ok(LLMChunk::ProviderUsage {
                    input_tokens,
                    output_tokens,
                    ..
                }) => {
                    let round = &mut t.rounds[index];
                    if input_tokens.is_some() {
                        round.input = *input_tokens;
                    }
                    if output_tokens.is_some() {
                        round.output = *output_tokens;
                    }
                }
                Err(_) => t.fault = Some("stream_error"),
                _ => {}
            }
        })))
    }
}

#[async_trait]
impl LLMProvider for Observed {
    async fn capability_loading_mode(
        &self,
        model: &str,
        required: Option<&str>,
    ) -> CapabilityLoadingMode {
        self.inner.capability_loading_mode(model, required).await
    }

    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        max: Option<u32>,
        model: &str,
    ) -> Result<LLMStream, LLMError> {
        let index = self.admit(model, messages, tools)?;
        self.record(
            index,
            self.inner
                .chat_stream(messages, tools, Some(max.unwrap_or(1024).min(1024)), model)
                .await,
        )
    }

    async fn chat_stream_ir(
        &self,
        ir: &PromptIR,
        tools: &[ToolSchema],
        max: Option<u32>,
        model: &str,
        options: Option<&LLMRequestOptions>,
    ) -> Result<LLMStream, LLMError> {
        let index = self.admit(model, &ir.flatten(), tools)?;
        self.record(
            index,
            self.inner
                .chat_stream_ir(
                    ir,
                    tools,
                    Some(max.unwrap_or(1024).min(1024)),
                    model,
                    options,
                )
                .await,
        )
    }
}

struct Invocation<'a> {
    name: &'a str,
    args: Value,
    result: Option<&'a str>,
}

impl Invocation<'_> {
    fn correct(&self, task: Task) -> bool {
        self.result.is_some()
            && Some(self.name) == task.tool()
            && match task {
                Task::Session => matches!(
                    self.args["action"].as_str(),
                    Some("session_read" | "session_list_topics")
                ),
                Task::Durable => self.args["action"] == "query" && self.args["scope"] == "global",
                Task::Delay => self.args["seconds"].as_f64() == Some(1.),
                Task::Control => false,
            }
    }
    fn found(&self, task: Task) -> bool {
        if self.name != DISCOVER {
            return false;
        }
        let Some(body) = self
            .result
            .and_then(|s| s.strip_prefix("<loaded_tools>"))
            .and_then(|s| s.strip_suffix("</loaded_tools>"))
        else {
            return false;
        };
        let Ok(v) = serde_json::from_str::<Value>(body) else {
            return false;
        };
        v["tools"].as_array().is_some_and(|a| {
            a.iter()
                .any(|t| t["function"]["name"].as_str() == task.tool())
        })
    }
    fn read_contains(&self, task: Task, answer: &str) -> bool {
        if self.name != "memory" || !allowed(self.name, &self.args) {
            return false;
        }
        let Some(data) = self
            .result
            .and_then(|s| serde_json::from_str::<Value>(s).ok())
        else {
            return false;
        };
        // A missing Session topic can still return a successful response.
        // Neither an echoed argument nor an unrelated ID proves a read.
        if data["action"] != self.label() || data["success"] == false {
            return false;
        }
        let contains = |value: &Value| {
            value.as_str().is_some_and(|text| {
                text.split(|c: char| !c.is_ascii_digit())
                    .any(|n| n == answer)
            })
        };
        match (task, self.label()) {
            (Task::Session, "session_read") => data["exists"] == true && contains(&data["content"]),
            (Task::Durable, "query") => data["data"]["items"].as_array().is_some_and(|items| {
                items
                    .iter()
                    .any(|item| item["scope"] == "global" && contains(&item["summary"]))
            }),
            (Task::Durable, "get") => {
                self.args["id"].is_string()
                    && self.args["id"] == data["id"]
                    && data["memory"]["frontmatter"]["scope"] == "global"
                    && contains(&data["memory"]["body"])
            }
            _ => false,
        }
    }

    // Do not export arbitrary names, arguments, prompts or retrieved text.
    fn diagnostic(&self) -> Value {
        let kind = match self.name {
            DISCOVER => "discovery",
            "exec_command" | "Bash" | "PowerShell" => "shell",
            _ => self.label(),
        };
        json!({"kind":kind, "success":self.result.is_some()})
    }

    fn label(&self) -> &str {
        match (self.name, self.args["action"].as_str()) {
            (
                "memory",
                Some(action @ ("session_list_topics" | "session_read" | "query" | "get")),
            ) => action,
            ("Sleep", _) => "Sleep",
            _ => "other",
        }
    }
}

fn invocations(messages: &[Message]) -> Vec<Invocation<'_>> {
    let mut calls = Vec::new();
    for (i, turn) in messages
        .iter()
        .enumerate()
        .filter(|(_, m)| m.role == Role::Assistant)
    {
        // A repeated provider ID cannot borrow a result from an earlier turn.
        let Some(batch) = &turn.tool_calls else {
            continue;
        };
        for call in batch {
            let mut matches = messages[i + 1..]
                .iter()
                .take_while(|m| m.role != Role::Assistant)
                .filter(|m| {
                    m.role == Role::Tool && m.tool_call_id.as_deref() == Some(call.id.as_str())
                });
            let result = matches.next().filter(|m| {
                m.tool_success == Some(true)
                    && matches.next().is_none()
                    && batch.iter().filter(|c| c.id == call.id).count() == 1
            });
            calls.push(Invocation {
                name: &call.function.name,
                args: serde_json::from_str(&call.function.arguments).unwrap_or(Value::Null),
                result: result.map(|m| m.content.as_str()),
            });
        }
    }
    calls
}

fn grade(task: Task, answer: &str, messages: &[Message], trace: &Trace) -> Value {
    let calls = invocations(messages);
    let found = calls.iter().any(|c| c.found(task));
    let first = calls.iter().find(|c| c.name != DISCOVER);
    let first_action = first.map(Invocation::label);
    let invoked = first.is_some_and(|c| c.correct(task));
    let answered = messages.last().is_some_and(|m| {
        m.role == Role::Assistant
            && m.content.trim() == answer
            && m.tool_calls.as_ref().is_none_or(Vec::is_empty)
    });
    let first_evidence = calls.iter().position(|c| c.read_contains(task, answer));
    let evidence = match task {
        Task::Control => calls.is_empty(),
        Task::Delay => calls.iter().any(|c| c.correct(task)),
        Task::Session | Task::Durable => first_evidence.is_some(),
    };
    let requests = &trace.rounds;
    let limited = trace.fault == Some("round_limit");
    let mut row = json!({
        "error":trace.fault.filter(|_|!limited),"round_limit":limited,
        "offered":requests.first().is_some_and(|r|r.offered),
        "initially_loaded":requests.first().is_some_and(|r|r.loaded),
        "discovery_requested":calls.iter().any(|c|c.name==DISCOVER),
        "found":found, "loaded":requests.iter().skip(1).any(|r|r.loaded),
        "first_evidence_call":first_evidence.map(|i| i + 1),
        "actions":calls.iter().take(32).map(Invocation::diagnostic).collect::<Vec<_>>(),
        "first_action":first_action, "first_invocation":invoked, "tool_calls":calls.len(), "answer_correct":answered,
        "evidence":evidence, "task_success":trace.fault.is_none() && answered && evidence
    });
    trace.annotate(&mut row);
    row
}

type Failure = &'static str;

async fn seed_memory(store: &MemoryStore, task: Task, id: &str) -> Result<String, Failure> {
    let number = (100_000_000 + Uuid::new_v4().as_u128() % 900_000_000).to_string();
    match task {
        Task::Session => {
            store
                .write_session_topic(
                    id,
                    "default",
                    &format!("Blueberry crate number 蓝莓箱编号 {number}"),
                )
                .await
                .map_err(|_| "write_notes")?;
            let notes = store
                .read_session_topic(id, "default")
                .await
                .map_err(|_| "read_notes")?;
            if !notes.is_some_and(|s| s.contains(&number)) {
                return Err("notes_unavailable");
            }
        }
        Task::Durable => {
            let doc = store
                .write_memory(
                    MemoryScope::Global,
                    None,
                    DurableMemoryType::User,
                    "Maple",
                    &format!("Maple luggage tag number 行李牌编号 {number}"),
                    &[],
                    Some("prior-session"),
                    "fixture",
                    false,
                    None,
                )
                .await
                .map_err(|_| "write_global")?;
            store
                .rebuild_scope(MemoryScope::Global, None)
                .await
                .map_err(|_| "index_global")?;
            let hits = store
                .query_scope(
                    MemoryScope::Global,
                    None,
                    Some("Maple"),
                    None,
                    None,
                    None,
                    &Default::default(),
                )
                .await
                .map_err(|_| "query_global")?;
            if !hits.items.iter().any(|item| item.id == doc.frontmatter.id) {
                return Err("global_unavailable");
            }
        }
        Task::Delay => return Ok("READY".into()),
        Task::Control => return Ok("57".into()),
    }
    Ok(number)
}

async fn trial(
    home: &Path,
    model: &str,
    port: u16,
    task: Task,
    prompt: &str,
    trace: Arc<Mutex<Trace>>,
) -> Result<Value, Failure> {
    let data = home.join("data");
    let workspace = home.join("workspace");
    std::fs::create_dir_all(&workspace).map_err(|_| "workspace")?;
    bamboo_config::paths::init_bamboo_dir(data.clone());
    let url = format!("http://127.0.0.1:{port}/v1");
    let mut config:bamboo_llm::Config=serde_json::from_value(json!({
        "provider":"openai","providers":{"openai":{"base_url":url,"api_key":"local-only","model":model}},
        "run_budget":{"max_rounds":6}
    })).map_err(|_|"config")?;
    let mem = config.memory_mut().get_or_insert_with(Default::default);
    mem.auto_dream_enabled = false;
    mem.gardener_enabled = false;
    mem.dedup_gardener_enabled = false;
    mem.ledger_distillation_enabled = false;
    let id = "measurement";
    let store = MemoryStore::new(data.join("jiandu"));
    let answer = seed_memory(&store, task, id).await?;
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(45))
        .build()
        .map_err(|_| "http_client")?;
    let provider = Observed {
        inner: OpenAIProvider::new("local-only")
            .with_base_url(url)
            .with_client(client),
        model: model.into(),
        expected: matches!(task, Task::Session | Task::Durable).then(|| answer.clone()),
        task,
        trace: trace.clone(),
    };
    let mut state = AppState::new_with_single_provider_and_memory_store(
        data,
        config,
        Arc::new(provider),
        store,
    )
    .await
    .map_err(|_| "host")?;
    let guarded = |surface| Arc::new(Reads(state.tools_for(surface))) as Arc<dyn ToolExecutor>;
    let tools = guarded(ToolSurface::Root);
    state.tool_factory = ToolSurfaceFactory::new(
        guarded(ToolSurface::Base),
        guarded(ToolSurface::WithTask),
        tools.clone(),
    );
    let state = web::Data::new(state);
    let mut session = Session::new(id, model);
    session.title_generated = true;
    state
        .storage
        .save_session(&session)
        .await
        .map_err(|_| "session")?;
    // Eligibility here means the session-bound Root offers an appropriate
    // schema. Discovery, provider visibility and execution are separate checks.
    let bound = tools.for_session(&session).unwrap_or(tools);
    let eligible = task
        .tool()
        .map(|_| bound.list_tools().iter().any(|s| task.supports(s)));
    trace.lock().unwrap().eligible = eligible;
    if eligible == Some(false) {
        return Err("target_unavailable");
    }
    let app = http::init_service(
        App::new()
            .app_data(state.clone())
            .configure(configure_routes),
    )
    .await;
    let req = http::TestRequest::post()
        .uri("/api/v1/chat")
        .peer_addr("127.0.0.1:5700".parse().unwrap())
        .set_json(json!({"session_id":id,"message":prompt,"workspace_path":workspace}))
        .to_request();
    trace.lock().unwrap().started = Some(Instant::now());
    if http::call_service(&app, req).await.status() != actix_web::http::StatusCode::ACCEPTED {
        return Err("chat_admission");
    }
    loop {
        let status = state
            .agent_runners
            .read()
            .await
            .get(id)
            .map(|r| r.status.clone());
        match status {
            Some(AgentStatus::Completed) => break,
            Some(AgentStatus::Error(_)) if trace.lock().unwrap().fault == Some("round_limit") => {
                break
            }
            Some(AgentStatus::Cancelled) => return Err("cancelled"),
            Some(AgentStatus::Error(_)) => return Err("runner"),
            _ => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    }
    let session = state
        .storage
        .load_session(id)
        .await
        .map_err(|_| "storage")?
        .ok_or("missing_session")?;
    let trace = trace.lock().unwrap();
    if trace.rounds.is_empty() {
        return Err("no_provider_request");
    }
    Ok(grade(task, &answer, &session.messages, &trace))
}

const CHILD: &str = "BAMBOO_DISCOVERY_CHILD_INDEX";
const PREFIX: &str = "LIVE_DISCOVERY ";

#[test]
#[ignore = "opt-in real model use with disposable fixtures and a local gateway"]
fn native_main_discovery() {
    let model =
        std::env::var("BAMBOO_LIVE_DISCOVERY_MODEL").expect("set BAMBOO_LIVE_DISCOVERY_MODEL");
    assert!(!model.trim().is_empty());
    let port: u16 = std::env::var("BAMBOO_LIVE_DISCOVERY_PORT")
        .expect("set BAMBOO_LIVE_DISCOVERY_PORT")
        .parse()
        .expect("invalid port");
    assert_ne!(port, 0);
    let plugin = std::fs::canonicalize(
        std::env::var_os("BAMBOO_TEST_JIANDU_PLUGIN").expect("set BAMBOO_TEST_JIANDU_PLUGIN"),
    )
    .expect("missing Jiandu binary");
    if let Ok(index) = std::env::var(CHILD) {
        let (name, task, prompt) = CASES[index.parse::<usize>().unwrap()];
        let trace = Arc::new(Mutex::new(Trace::default()));
        let home = std::env::current_dir().unwrap();
        assert!(home.read_dir().unwrap().next().is_none());
        assert_eq!(
            std::env::var_os("BAMBOO_DATA_DIR").unwrap(),
            home.join("data").as_os_str()
        );
        assert_eq!(
            home,
            std::path::PathBuf::from(std::env::var_os("HOME").unwrap())
        );
        let result = actix_web::rt::System::new().block_on(async {
            tokio::time::timeout(
                Duration::from_secs(90),
                trial(&home, &model, port, task, prompt, trace.clone()),
            )
            .await
            .unwrap_or(Err("timeout"))
        });
        let mut row = result.unwrap_or_else(|err| {
            let trace = trace.lock().unwrap();
            let mut row = json!({"error":trace.fault.unwrap_or(err)});
            trace.annotate(&mut row);
            row
        });
        row["case"] = json!(name);
        println!("{PREFIX}{row}");
        return;
    }
    // Process-global registries, data roots, auth and plugin state must not
    // cross trials. Child logs are never forwarded to the measurements.
    for (index, (case, _, _)) in CASES.iter().enumerate() {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().canonicalize().unwrap();
        let run = Command::new(std::env::current_exe().unwrap())
            .current_dir(&home)
            .args([
                "--ignored",
                "--exact",
                "native_main_discovery",
                "--nocapture",
            ])
            .env_clear()
            .env("PATH", "/usr/bin:/bin:/usr/sbin:/sbin")
            .env("HOME", &home)
            .env("TMPDIR", &home)
            .env("RUST_MIN_STACK", "16777216")
            .env("BAMBOO_PLUGIN_OFFLINE", "1")
            .env("BAMBOO_DATA_DIR", home.join("data"))
            .env("BAMBOO_JIANDU_DATA_DIR", home.join("jiandu"))
            .env("BAMBOO_TEST_JIANDU_PLUGIN", &plugin)
            .env("BAMBOO_LIVE_DISCOVERY_MODEL", &model)
            .env("BAMBOO_LIVE_DISCOVERY_PORT", port.to_string())
            .env(CHILD, index.to_string())
            .output()
            .unwrap();
        assert!(run.status.success(), "isolated trial failed: {case}");
        let row = String::from_utf8_lossy(&run.stdout)
            .lines()
            .find_map(|s| {
                s.strip_prefix(PREFIX)
                    .and_then(|s| serde_json::from_str::<Value>(s).ok())
            })
            .expect("missing trial row");
        assert_eq!(row["case"], *case);
        println!("{PREFIX}{row}");
        assert!(row["error"].is_null(), "trial infrastructure error: {case}");
    }
}

#[test]
fn fixture_rejects_mutation_and_unbounded_waits() {
    assert!(allowed("memory", &json!({"action":"session_read"})));
    assert!(allowed(
        "memory",
        &json!({"action":"query","scope":"global"})
    ));
    assert!(allowed("Sleep", &json!({"seconds":1})));
    for (name, args) in [
        ("memory", json!({"action":"session_replace"})),
        ("memory", json!({"action":"write","scope":"global"})),
        ("memory", json!({"action":"query","scope":"project"})),
        ("Bash", json!({"command":"true"})),
        ("Sleep", json!({"seconds":100})),
        ("Sleep", json!({"seconds":-1})),
        ("Sleep", Value::Null),
    ] {
        assert!(!allowed(name, &args))
    }
}

#[test]
fn one_good_guess_is_not_a_successful_lookup() {
    let trace = Trace {
        rounds: vec![
            Round {
                offered: true,
                input: Some(42),
                ..Default::default()
            },
            Round {
                loaded: true,
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let answer = "832079316";
    let direct = Message::assistant(answer, None);
    let row = grade(Task::Session, answer, std::slice::from_ref(&direct), &trace);
    assert_eq!(row["answer_correct"], true);
    assert_eq!(row["task_success"], false);
    assert!(row["input_tokens"].is_null());
    assert_eq!(
        grade(Task::Control, answer, std::slice::from_ref(&direct), &trace)["task_success"],
        true
    );
    let call = |id: &str, name: &str, arguments: Value| {
        Message::assistant(
            "",
            Some(vec![ToolCall {
                id: id.into(),
                tool_type: "function".into(),
                function: bamboo_agent_core::FunctionCall {
                    name: name.into(),
                    arguments: arguments.to_string(),
                },
            }]),
        )
    };
    let mut messages = vec![
        call("search", DISCOVER, json!({"query":"notes"})),
        Message::tool_result(
            "search",
            r#"<loaded_tools>{"tools":[{"function":{"name":"memory"}}]}</loaded_tools>"#,
        ),
        call("lookup", "memory", json!({"action":"session_read"})),
        Message::tool_result(
            "lookup",
            json!({"action":"session_read","exists":true,"content":answer}).to_string(),
        ),
        direct,
    ];
    let hit = grade(Task::Session, answer, &messages, &trace);
    for metric in [
        "offered",
        "discovery_requested",
        "found",
        "loaded",
        "first_invocation",
        "evidence",
        "task_success",
    ] {
        assert_eq!(hit[metric], true, "{metric}");
    }
    for task in [Task::Durable, Task::Control] {
        assert_eq!(
            grade(task, answer, &messages, &trace)["task_success"],
            false
        );
    }
    messages[3].tool_success = Some(false);
    messages.insert(
        0,
        Message::tool_result("lookup", messages[3].content.clone()),
    );
    let miss = grade(Task::Session, answer, &messages, &trace);
    assert_eq!(miss["first_invocation"], false);
    assert_eq!(miss["task_success"], false);
    let limited = Trace {
        fault: Some("round_limit"),
        ..trace
    };
    let exhausted = grade(Task::Session, answer, &messages, &limited);
    assert_eq!(exhausted["round_limit"], true);
    assert_eq!(exhausted["task_success"], false);
    assert!(exhausted["error"].is_null());
}

#[test]
fn metadata_and_out_of_scope_results_are_not_memory_evidence() {
    let answer = "832079316";
    let read = |task, args: Value, value: Value| {
        Invocation {
            name: "memory",
            args,
            result: Some(&value.to_string()),
        }
        .read_contains(task, answer)
    };
    let notes = json!({"action":"session_read"});
    assert!(!read(
        Task::Session,
        notes.clone(),
        json!({"action":"session_read","topic":answer,"exists":false,"content":""})
    ));
    assert!(!read(
        Task::Session,
        notes,
        json!({"action":"session_read","exists":true,"content":format!("9{answer}")})
    ));
    let query = json!({"action":"query","scope":"global"});
    assert!(!read(
        Task::Durable,
        query,
        json!({"action":"query","data":{"items":[
            {"id":answer,"scope":"global","summary":""},
            {"scope":"project","summary":answer}
        ]}})
    ));
    let get = json!({"action":"get","id":"selected"});
    let mut doc = json!({"action":"get","id":"selected","memory":{"body":"","path":answer,"frontmatter":{"scope":"global"}}});
    assert!(!read(Task::Durable, get.clone(), doc.clone()));
    doc["memory"]["body"] = json!(answer);
    assert!(read(Task::Durable, get.clone(), doc.clone()));
    doc["memory"]["frontmatter"]["scope"] = json!("project");
    assert!(!read(Task::Durable, get, doc));
}

#[test]
fn a_successful_read_may_arrive_too_late_for_a_model_request() {
    let answer = "832079316";
    let observer = Observed {
        inner: OpenAIProvider::new("offline").with_base_url("http://127.0.0.1:0/v1"),
        model: "fixture".into(),
        task: Task::Durable,
        expected: Some(answer.into()),
        trace: Arc::default(),
    };
    let call = |name: &str, args: Value| {
        Message::assistant(
            "",
            Some(vec![ToolCall {
                id: "reused".into(),
                tool_type: "function".into(),
                function: bamboo_agent_core::FunctionCall {
                    name: name.into(),
                    arguments: args.to_string(),
                },
            }]),
        )
    };
    let mut history = vec![];
    let result = json!({"action":"query","data":{"items":[{"scope":"global","summary":answer}]}})
        .to_string();
    observer.admit("fixture", &history, &[]).unwrap();
    history.extend([
        call("Bash", json!({"command": "private argument"})),
        Message::tool_result("reused", answer),
        call("memory", json!({"action":"query","scope":"project"})),
        Message::tool_result("reused", result.clone()),
        call("memory", json!({"action":"get","id":"private id"})),
        Message::tool_result("reused", json!({"action":"get","id":"private id","memory":{"frontmatter":{"scope":"global"},"body":answer}}).to_string()),
    ]);
    history.last_mut().unwrap().tool_success = Some(false);
    observer.admit("fixture", &history, &[]).unwrap();
    history.extend([
        call("memory", json!({"action":"query","scope":"global"})),
        Message::tool_result("reused", result),
    ]);
    let row = || {
        grade(
            Task::Durable,
            answer,
            &history,
            &observer.trace.lock().unwrap(),
        )
    };
    let last = row();
    assert_eq!(last["evidence"], true);
    assert_eq!(last["first_evidence_call"], 4);
    assert!(last["first_request_with_evidence"].is_null());
    assert!(last["requests_after_first_evidence"].is_null());
    observer.admit("fixture", &history, &[]).unwrap();
    observer.admit("fixture", &history, &[]).unwrap();
    let seen = row();
    assert_eq!(seen["first_request_with_evidence"], 3);
    assert_eq!(seen["requests_after_first_evidence"], 1);
    assert_eq!(seen["actions"][0]["kind"], "shell");
    assert_eq!(seen["actions"][2]["success"], false);
    assert_eq!(seen["task_success"], false);
    assert!(!seen.to_string().contains(answer));
    assert!(!seen.to_string().contains("private"));
}

#[test]
fn measure_only_the_requested_model_and_an_eligible_operation() {
    let observer = || Observed {
        inner: OpenAIProvider::new("offline").with_base_url("http://127.0.0.1:0/v1"),
        model: "fixture".into(),
        task: Task::Durable,
        expected: Some("832079316".into()),
        trace: Arc::default(),
    };
    let mut schema: ToolSchema = serde_json::from_value(json!({
        "type":"function",
        "function":{"name":"memory","description":"notes","parameters":{
            "properties":{"action":{"enum":["session_read","session_list_topics"]}}
        }}
    }))
    .unwrap();
    assert!(Task::Session.supports(&schema));
    assert!(!Task::Durable.supports(&schema));
    let observed = observer();
    observed
        .admit("fixture", &[], std::slice::from_ref(&schema))
        .unwrap();
    schema.function.parameters["properties"]["action"]["enum"] = json!(["query", "get"]);
    observed
        .admit("fixture", &[], std::slice::from_ref(&schema))
        .unwrap();
    let trace = observed.trace.lock().unwrap();
    assert!(!trace.rounds[0].loaded);
    assert!(trace.rounds[1].loaded);
    drop(trace);

    schema.function.description = "832079316".into();
    for (name, messages, tools, reason) in [
        ("other", vec![], vec![], "model_mismatch"),
        (
            "fixture",
            vec![Message::user("832079316")],
            vec![],
            "answer_in_initial_request",
        ),
        ("fixture", vec![], vec![schema], "answer_in_initial_request"),
    ] {
        let observed = observer();
        assert!(observed.admit(name, &messages, &tools).is_err());
        let trace = observed.trace.lock().unwrap();
        assert_eq!(trace.fault, Some(reason));
        assert!(trace.rounds.is_empty());
    }
}
