use super::*;
use crate::AgentStatus;
use actix_web::{http::StatusCode, test, App};
use bamboo_agent_core::tools::{FunctionCall, ToolSchema};
use bamboo_agent_core::{Message, Role};
use bamboo_llm::{LLMChunk, LLMError, LLMProvider, LLMStream};
use bamboo_llm::{ProviderModelRouter, ProviderRegistry};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

// Each real HTTP proof creates a complete AppState and pages a 15k-byte
// Source through durable Root checkpoints. Bound this fixture family's own
// I/O concurrency; the normal workspace test runner and Root leases stay intact.
static HTTP_PROOF: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Default)]
pub(crate) struct Trace {
    pub(crate) requests: Vec<Vec<Message>>,
    schemas: Vec<Vec<String>>,
    packages: BTreeMap<String, String>,
    pub(crate) contents: BTreeMap<(String, String), String>,
    pub(crate) eof: Vec<(String, String)>,
    pending: Option<(String, String)>,
    index: usize,
    reference: bool,
    pub(crate) task_started: bool,
    pub(crate) task_completed: bool,
    pub(crate) failures: Vec<String>,
    pub(crate) main_pages: usize,
}
static NEXT_PROVIDER_CALL: AtomicU64 = AtomicU64::new(0);
pub(crate) struct SkillsProvider {
    wanted: Vec<String>,
    task: PathBuf,
    read_references: bool,
    cap: u32,
    pub(crate) trace: Mutex<Trace>,
}
impl SkillsProvider {
    fn call(trace: &mut Trace, name: &str, args: Value) -> LLMChunk {
        let id = format!(
            "native-http-call-{}",
            NEXT_PROVIDER_CALL.fetch_add(1, Ordering::Relaxed)
        );
        trace.pending = Some((id.clone(), name.to_owned()));
        LLMChunk::ToolCalls(vec![ToolCall {
            id,
            tool_type: "function".into(),
            function: FunctionCall {
                name: name.to_owned(),
                arguments: args.to_string(),
            },
        }])
    }
    pub(crate) fn has_warm_page(&self, messages: &[Message]) -> bool {
        let trace = self.trace.lock().unwrap();
        trace.pending.as_ref().is_some_and(|(id, name)| {
            name == "skills_read"
                && messages.iter().any(|m| {
                    m.tool_call_id.as_deref() == Some(id)
                        && m.tool_success == Some(true)
                        && serde_json::from_str::<Value>(&m.content)
                            .is_ok_and(|p| p["next_cursor"].is_string())
                })
        })
    }
    fn next(&self, messages: &[Message], tools: &[ToolSchema]) -> Vec<LLMChunk> {
        let mut trace = self.trace.lock().unwrap();
        trace.requests.push(messages.to_vec());
        trace.schemas.push(
            tools
                .iter()
                .map(|tool| tool.function.name.clone())
                .collect(),
        );
        assert!(tools.iter().any(|tool| tool.function.name == "skills_read"));
        assert!(!tools.iter().any(|tool| matches!(
            tool.function.name.as_str(),
            "load_skill" | "read_skill_resource"
        )));
        if let Some((call_id, name)) = trace.pending.take() {
            let message = messages
                .iter()
                .rev()
                .find(|message| message.tool_call_id.as_deref() == Some(call_id.as_str()))
                .unwrap();
            if message.tool_success != Some(true) {
                trace.failures.push(message.content.clone());
                return vec![
                    LLMChunk::Token("Skill unavailable; bounded fallback".into()),
                    LLMChunk::Done,
                ];
            }
            if name == "Read" {
                assert!(message.content.contains("NORMAL_TASK_ACTION"));
                trace.task_completed = true;
                return vec![
                    LLMChunk::Token("Normal task completed after complete Skill EOF".into()),
                    LLMChunk::Done,
                ];
            }
            let page: Value = serde_json::from_str(&message.content).unwrap();
            let chat = bamboo_llm::providers::common::openai_compat::messages_to_openai_compat_json(
                messages,
            );
            let actual = chat
                .iter()
                .find(|block| block["tool_call_id"] == call_id)
                .unwrap();
            assert_eq!(actual["content"], message.content);
            let ceiling = if self.cap == 0 {
                RESPONSE_BYTES
            } else {
                self.cap as usize
            };
            assert!(
                serde_json::to_vec(actual).unwrap().len() <= ceiling,
                "actual provider page envelope exceeded current dispatch cap"
            );
            if name == "skills_list" {
                for skill in page["skills"].as_array().unwrap() {
                    if self
                        .wanted
                        .iter()
                        .any(|wanted| skill["name"].as_str() == Some(wanted.as_str()))
                    {
                        trace.packages.insert(
                            skill["name"].as_str().unwrap().to_owned(),
                            skill["package"].as_str().unwrap().to_owned(),
                        );
                    }
                }
                if trace.packages.len() != self.wanted.len() {
                    if let Some(cursor) = page["next_cursor"].as_str() {
                        return vec![
                            Self::call(
                                &mut trace,
                                "skills_list",
                                json!({"cursor":cursor,"limit":20}),
                            ),
                            LLMChunk::Done,
                        ];
                    }
                    trace
                        .failures
                        .push("wanted Skill absent from current catalog".into());
                    return vec![
                        LLMChunk::Token("No matching Skill; ordinary fallback".into()),
                        LLMChunk::Done,
                    ];
                }
            } else {
                let wanted = self.wanted[trace.index].clone();
                let resource = if trace.reference {
                    "references/proof.txt"
                } else {
                    "SKILL.md"
                };
                trace
                    .contents
                    .entry((wanted.clone(), resource.to_owned()))
                    .or_default()
                    .push_str(page["contents"].as_str().unwrap());
                if !trace.reference {
                    trace.main_pages += 1;
                }
                if let Some(cursor) = page["next_cursor"].as_str() {
                    let package = trace.packages[&wanted].clone();
                    return vec![
                        Self::call(
                            &mut trace,
                            "skills_read",
                            json!({"package":package,"resource":resource,"cursor":cursor}),
                        ),
                        LLMChunk::Done,
                    ];
                }
                trace.eof.push((wanted, resource.to_owned()));
                if !trace.reference && self.read_references {
                    trace.reference = true;
                } else {
                    trace.reference = false;
                    trace.index += 1;
                }
            }
        } else {
            return vec![
                LLMChunk::Token("Reading the selected Skills.".into()),
                Self::call(&mut trace, "skills_list", json!({"limit":20})),
                LLMChunk::Done,
            ];
        }
        if trace.index < self.wanted.len() {
            let package = trace.packages[&self.wanted[trace.index]].clone();
            let resource = if trace.reference {
                "references/proof.txt"
            } else {
                "SKILL.md"
            };
            return vec![
                Self::call(
                    &mut trace,
                    "skills_read",
                    json!({"package":package,"resource":resource}),
                ),
                LLMChunk::Done,
            ];
        }
        assert_eq!(
            trace.eof.len(),
            self.wanted.len() * if self.read_references { 2 } else { 1 }
        );
        trace.task_started = true;
        vec![
            Self::call(&mut trace, "Read", json!({"file_path":self.task})),
            LLMChunk::Done,
        ]
    }
}
#[async_trait]
impl LLMProvider for SkillsProvider {
    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        _: Option<u32>,
        _: &str,
    ) -> Result<LLMStream, LLMError> {
        Ok(Box::pin(futures::stream::iter(
            self.next(messages, tools).into_iter().map(Ok),
        )))
    }
}

pub(crate) fn write_skill(home: &Path, id: &str, automatic: bool) -> String {
    let root = home.join("skills").join(id);
    std::fs::create_dir_all(root.join("references")).unwrap();
    std::fs::create_dir_all(root.join("agents")).unwrap();
    let body = format!("---\nname: {id}\ndescription: Inspect the proof task carefully and then perform the normal action.\n---\nRead references/proof.txt when proof is requested.\n{}\nMAIN_EOF_{id}\n", "quoted \"界\" slash \\ content\n".repeat(450));
    std::fs::write(root.join("SKILL.md"), &body).unwrap();
    std::fs::write(
        root.join("references/proof.txt"),
        format!("REFERENCE_EOF_{id}\n"),
    )
    .unwrap();
    std::fs::write(
        root.join("agents/bamboo.yaml"),
        format!("invocation_policy:\n  explicit: true\n  automatic: {automatic}\n"),
    )
    .unwrap();
    body
}

async fn state(home: &Path, provider: Arc<dyn LLMProvider>) -> web::Data<AppState> {
    web::Data::new(app_state(home, provider).await)
}

// The scripted provider belongs to the foreground HTTP request. Background
// memory passes must not consume its recorded calls or release notifications.
fn foreground_model_config(home: &Path) -> bamboo_llm::Config {
    let mut config = bamboo_llm::Config::from_data_dir(Some(home.into()));
    let memory = config.memory_mut().get_or_insert_with(Default::default);
    memory.auto_dream_enabled = false;
    memory.gardener_enabled = false;
    memory.dedup_gardener_enabled = false;
    memory.ledger_distillation_enabled = false;
    config
}

async fn app_state(home: &Path, provider: Arc<dyn LLMProvider>) -> AppState {
    let mut config = foreground_model_config(home);
    config.provider = "openai".into();
    config.providers_mut().openai = Some(bamboo_config::OpenAIConfig {
        model: Some("test-model".into()),
        ..Default::default()
    });
    let mut state = AppState::new_with_provider(home.into(), config, provider.clone())
        .await
        .unwrap();
    state.provider_registry.replace_with(ProviderRegistry::new(
        std::collections::HashMap::from([("openai".into(), provider)]),
        "openai".into(),
    ));
    state.provider_router = Arc::new(ProviderModelRouter::new(state.provider_registry.clone()));
    state
}
async fn http(state: &web::Data<AppState>, path: &str, body: Value) -> (StatusCode, Value) {
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .route(
                "/__test/chat/admit",
                web::post().to(crate::handlers::agent::chat::handler),
            )
            .configure(crate::configure_routes),
    )
    .await;
    let req = test::TestRequest::post()
        .uri(path)
        .peer_addr("127.0.0.1:5700".parse().unwrap())
        .set_json(body)
        .to_request();
    let response = test::call_service(&app, req).await;
    let status = response.status();
    (status, test::read_body_json(response).await)
}
async fn seed(state: &web::Data<AppState>, id: &str) {
    let mut session = Session::new(id, "test-model");
    session.title_generated = true;

    state.storage.save_session(&session).await.unwrap();
}
async fn selection(state: &web::Data<AppState>, name: &str) -> bamboo_skills::WorkflowSelection {
    let catalog = state.skill_manager.store().skill_catalog_snapshot().await;
    let entry = catalog
        .entries
        .iter()
        .find(|e| e.id == name && e.winner)
        .unwrap();
    bamboo_skills::WorkflowSelection {
        id: entry.id.clone(),
        source: entry.source,
        revision: entry.revision,
        args: json!({}),
    }
}
async fn done(state: &web::Data<AppState>, id: &str) -> AgentStatus {
    tokio::time::timeout(std::time::Duration::from_secs(60), async {
        loop {
            if let Some(status) = state
                .agent_runners
                .read()
                .await
                .get(id)
                .map(|r| r.status.clone())
            {
                if matches!(
                    status,
                    AgentStatus::Completed | AgentStatus::Error(_) | AgentStatus::Cancelled
                ) {
                    if matches!(status, AgentStatus::Error(_)) {
                        eprintln!("actual Native terminal {id}: {status:?}");
                    }
                    return status;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("real HTTP execution must terminate")
}
pub(crate) fn provider(home: &Path, cap: u32, references: bool) -> Arc<SkillsProvider> {
    let task = home.join("task.txt");
    std::fs::write(&task, "NORMAL_TASK_ACTION").unwrap();
    Arc::new(SkillsProvider {
        wanted: vec!["native-proof".into()],
        task,
        read_references: references,
        cap,
        trace: Mutex::default(),
    })
}

#[actix_web::test]
async fn native_http_typed_main_reads_complete_pages_reference_then_actual_task() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let expected = write_skill(home.path(), "native-proof", false);
    let provider = provider(home.path(), 4096, true);
    let state = state(home.path(), provider.clone()).await;
    let id = "native-typed-pages";
    seed(&state, id).await;
    let selection = selection(&state, "native-proof").await;
    let image = "data:image/png;base64,aGVsbG8=";
    let (status, receipt) = http(
        &state,
        "/__test/chat/admit",
        json!({
            "session_id":id,"message":"Perform the proof task", "workspace_path":home.path(),
            "workflow_selection":selection,"images":[{"base64":image},{"base64":image}]
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{receipt}");
    let input_id = receipt["message_id"].as_str().unwrap();
    let before = state.storage.load_session(id).await.unwrap().unwrap();
    assert!(!before.messages.iter().any(|m| m.id == input_id));
    assert!(state
        .session_inbox
        .inspect(id)
        .await
        .unwrap()
        .activation_pending());
    let (status, response) = http(
        &state,
        "/api/v1/chat",
        json!({"action":"resume","session_id":id,"execution":{"skill_mode":"code"}}),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{response}");
    assert!(matches!(done(&state, id).await, AgentStatus::Completed));
    let stored = state.storage.load_session(id).await.unwrap().unwrap();
    let user = stored.messages.iter().find(|m| m.id == input_id).unwrap();
    assert_eq!(
        stored.messages.iter().filter(|m| m.id == input_id).count(),
        1
    );
    assert!(user.content.contains("Explicit Skill") && user.content.contains("native-proof"));
    {
        let trace = provider.trace.lock().unwrap();
        assert!(trace.failures.is_empty(), "{:?}", trace.failures);
        assert!(trace.main_pages > 2 && trace.task_completed);
        assert_eq!(
            trace.contents[&("native-proof".into(), "SKILL.md".into())],
            expected
        );
        assert_eq!(
            trace.contents[&("native-proof".into(), "references/proof.txt".into())],
            "REFERENCE_EOF_native-proof\n"
        );
        let actual_user = trace.requests[0].iter().find(|m| m.id == input_id).unwrap();
        // Existing Server attachment materialization replaces only stored URLs.
        let mut expected_user = user.clone();
        for part in expected_user.content_parts.as_mut().unwrap() {
            if let bamboo_domain::MessagePart::ImageUrl { image_url } = part {
                image_url.url = image.into();
            }
        }
        let actual = serde_json::to_value(actual_user).unwrap();
        let expected_user = serde_json::to_value(expected_user).unwrap();
        let differences: Vec<_> = actual
            .as_object()
            .unwrap()
            .keys()
            .filter(|key| actual[*key] != expected_user[*key])
            .collect();
        assert!(
            differences.is_empty(),
            "unexpected provider User changes: {differences:?}"
        );
        assert_eq!(
            actual_user
                .content_parts
                .as_ref()
                .unwrap()
                .iter()
                .filter(|p| matches!(p, bamboo_domain::MessagePart::ImageUrl { .. }))
                .count(),
            2
        );
        assert!(trace.requests[0]
            .iter()
            .any(|m| m.content.contains("Using Skills") && m.content.contains("native-proof")));
    }
    assert_eq!(state.session_inbox.inspect(id).await.unwrap().pending, 0);
    assert!(state
        .session_inbox
        .was_admitted(
            id,
            &bamboo_domain::SessionMessageId::parse(input_id).unwrap()
        )
        .await
        .unwrap());
}

#[actix_web::test]
async fn native_http_implicit_main_retains_current_user_across_nonew_pages() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let expected = write_skill(home.path(), "native-proof", true);
    write_skill(home.path(), "manual-only", false);
    let provider = provider(home.path(), 4096, false);
    let state = state(home.path(), provider.clone()).await;
    let id = "native-implicit-pages";
    seed(&state, id).await;
    let (status, receipt) = http(&state, "/api/v1/chat", json!({
        "session_id":id,"message":"Inspect proof and perform its normal action", "workspace_path":home.path()
    })).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{receipt}");
    assert_eq!(receipt["status"], "started", "{receipt}");
    assert!(matches!(done(&state, id).await, AgentStatus::Completed));
    let trace = provider.trace.lock().unwrap();
    assert!(trace.failures.is_empty(), "{:?}", trace.failures);
    assert!(trace.requests.len() > 4 && trace.main_pages > 2 && trace.task_completed);
    assert_eq!(
        trace.contents[&("native-proof".into(), "SKILL.md".into())],
        expected
    );
    let user = trace.requests[0]
        .iter()
        .find(|m| m.id == receipt["message_id"].as_str().unwrap())
        .unwrap();
    assert_eq!(user.role, Role::User);
    assert_eq!(user.content, "Inspect proof and perform its normal action");
    assert!(!trace.packages.contains_key("manual-only"));
    assert!(!trace.requests[0]
        .iter()
        .any(|m| m.content.contains("manual-only")));
}

#[actix_web::test]
async fn native_http_goal_skill_discovery_on_kickoff_and_first_continuation() {
    use bamboo_engine::model_config_helper::GOLD_CONFIG_METADATA_KEY;
    use bamboo_engine::runtime::goal_state::{read_goal_state, GoalRuntimeStatus};

    const OBJECTIVE: &str = "Check both sample sorting procedures";
    const NEXT: &str = "Check the second procedure";

    #[derive(Default)]
    struct GoalProvider(Mutex<Vec<Vec<String>>>);

    fn call(name: &str, args: Value) -> LLMChunk {
        LLMChunk::ToolCalls(vec![ToolCall {
            id: format!("goal-{name}"),
            tool_type: "function".into(),
            function: FunctionCall {
                name: name.into(),
                arguments: args.to_string(),
            },
        }])
    }

    #[async_trait]
    impl LLMProvider for GoalProvider {
        async fn chat_stream(
            &self,
            messages: &[Message],
            tools: &[ToolSchema],
            _: Option<u32>,
            _: &str,
        ) -> Result<LLMStream, LLMError> {
            let has = |name| tools.iter().any(|tool| tool.function.name == name);
            let mut rounds = self.0.lock().unwrap();
            let chunk = if has("report_gold_evaluation") {
                assert!(!has("skills_list") && !has("skills_read"));
                let verdict = if rounds.len() == 1 {
                    json!({"decision":"continue", "confidence":"high",
                        "reasoning":"one check remains", "next_action":NEXT})
                } else {
                    json!({"decision":"achieved", "confidence":"high", "reasoning":"both verified"})
                };
                call("report_gold_evaluation", verdict)
            } else if has("Read")
                && messages
                    .iter()
                    .any(|m| m.role == Role::User && m.content.contains(OBJECTIVE))
            {
                // The first foreground call in each phase is followed by its
                // tool-result round. A Gold verdict must separate the phases.
                let continuation = messages.iter().any(|m| {
                    m.metadata
                        .as_ref()
                        .is_some_and(|v| v["runtime_kind"] == "goal_continue")
                });
                if rounds.len() == usize::from(continuation) {
                    rounds.push(tools.iter().map(|t| t.function.name.clone()).collect());
                    if continuation && has("skills_read") {
                        call("skills_read", json!({"package":"sample-sort"}))
                    } else if !continuation && has("skills_list") {
                        call("skills_list", json!({"limit":20}))
                    } else {
                        LLMChunk::Token("No discovery tool".into())
                    }
                } else {
                    LLMChunk::Token(format!("Verified procedure {}", rounds.len()))
                }
            } else {
                LLMChunk::Token("Background".into())
            };
            Ok(Box::pin(futures::stream::iter([
                Ok(chunk),
                Ok(LLMChunk::Done),
            ])))
        }
    }

    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    write_skill(home.path(), "sample-sort", true);
    write_skill(home.path(), "manual-only", false);
    std::fs::write(
        home.path().join("skills/sample-sort/SKILL.md"),
        "---\nname: sample-sort\ndescription: Check sample sorting procedures\n---\nSORT_PROOF\n",
    )
    .unwrap();
    let provider = Arc::new(GoalProvider::default());
    let state = state(home.path(), provider.clone()).await;
    for (id, message) in [
        ("chat-with-goal", OBJECTIVE.to_owned()),
        ("cold-goal", format!("/goal {OBJECTIVE}")),
        ("activated-goal", format!("/goal {OBJECTIVE}")),
    ] {
        let mut session = Session::new(id, "test-model");
        session.title_generated = true;
        if message == OBJECTIVE {
            session.metadata.insert(
                GOLD_CONFIG_METADATA_KEY.into(),
                json!({"enabled":true, "auto_answer_enabled":true,
                    "auto_continue_enabled":true, "goal":OBJECTIVE})
                .to_string(),
            );
        }
        if id == "activated-goal" {
            retry_tests::own_interrupted_root(&state, &session)
                .await
                .abandon()
                .await;
        } else {
            state.storage.save_session(&session).await.unwrap();
        }
        assert_eq!(
            state
                .session_store
                .root_actor_input_required(&session)
                .await
                .unwrap(),
            id == "activated-goal"
        );
        let (status, receipt) = http(
            &state,
            "/api/v1/chat",
            json!({"session_id":id, "message":message, "execution":{"run_budget":{"max_rounds":6}}}),
        ).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{receipt}");
        assert_eq!(receipt["status"], "started", "{receipt}");
        assert!(matches!(done(&state, id).await, AgentStatus::Completed));
        let saved = state.storage.load_session(id).await.unwrap().unwrap();
        let goal = read_goal_state(&saved).unwrap();
        assert_eq!(goal.status, GoalRuntimeStatus::Complete);
        assert_eq!(goal.continuation_count, 1);
        assert_eq!(goal.eval_history[0].decision, "continue");
        assert_eq!(goal.eval_history[1].decision, "achieved");
        let rounds = std::mem::take(&mut *provider.0.lock().unwrap());
        assert_eq!(rounds.len(), 2, "{id}");
        for (phase, names) in ["initial", "first continuation"].into_iter().zip(rounds) {
            assert!(
                !names
                    .iter()
                    .any(|n| matches!(n.as_str(), "load_skill" | "read_skill_resource")),
                "{id} {phase} used legacy tools: {names:?}"
            );
            if message != OBJECTIVE {
                // The hidden prompt cannot supply a Human Inbox receipt.
                assert!(!names.iter().any(|n| n == "session_loop"));
            }
            for name in ["skills_list", "skills_read"] {
                assert!(
                    names.iter().any(|n| n == name),
                    "{id} {phase}: {name} missing from {names:?}"
                );
            }
        }
        for (call, expected) in [
            ("goal-skills_list", "sample-sort"),
            ("goal-skills_read", "SORT_PROOF"),
        ] {
            let result = saved
                .messages
                .iter()
                .find(|m| m.tool_call_id.as_deref() == Some(call))
                .unwrap();
            assert_eq!(result.tool_success, Some(true), "{id} {}", result.content);
            assert!(result.content.contains(expected), "{id} {}", result.content);
            assert!(!result.content.contains("manual-only"));
        }
    }
}

#[actix_web::test]
async fn native_http_automatic_skill_prompt_is_task_bounded_and_metadata_only() {
    #[derive(Default)]
    struct Provider(Mutex<Vec<(Vec<Message>, Vec<String>)>>);

    #[async_trait]
    impl LLMProvider for Provider {
        async fn chat_stream(
            &self,
            messages: &[Message],
            tools: &[ToolSchema],
            _: Option<u32>,
            _: &str,
        ) -> Result<LLMStream, LLMError> {
            self.0.lock().unwrap().push((
                messages.to_vec(),
                tools
                    .iter()
                    .map(|tool| tool.function.name.clone())
                    .collect(),
            ));
            Ok(Box::pin(futures::stream::iter([
                Ok(LLMChunk::Token("Fixture completion".into())),
                Ok(LLMChunk::Done),
            ])))
        }
    }

    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    for (id, description, automatic) in [
        ("pdf", "Generate portable documents with PDF pages", true),
        ("docx", "Generate portable documents with Word pages", true),
        ("manual-only", "Generate portable documents", false),
    ] {
        write_skill(home.path(), id, automatic);
        std::fs::write(
            home.path().join("skills").join(id).join("SKILL.md"),
            format!("---\nname: {id}\ndescription: {description}\n---\nPRIVATE_SKILL_BODY_{id}\n"),
        )
        .unwrap();
    }
    let provider = Arc::new(Provider::default());
    let state = state(home.path(), provider.clone()).await;
    for (id, request, expected) in [
        ("native-mixed-pdf", "请帮我生成PDF文档", vec!["pdf"]),
        (
            "native-tied-formats",
            "Generate portable documents",
            vec!["pdf", "docx"],
        ),
        ("native-unrelated-skill", "with this", Vec::new()),
        ("native-denied-skill", "manual-only", Vec::new()),
    ] {
        seed(&state, id).await;
        let (status, receipt) = http(
            &state,
            "/api/v1/chat",
            json!({"session_id":id,"message":request}),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{receipt}");
        assert_eq!(receipt["status"], "started", "{receipt}");
        assert!(matches!(done(&state, id).await, AgentStatus::Completed));

        let mut requests = provider.0.lock().unwrap();
        assert_eq!(requests.len(), 1, "{id}");
        let (messages, tools) = requests.pop().unwrap();
        assert!(tools.iter().any(|name| name == "skills_list"));
        assert!(tools.iter().any(|name| name == "skills_read"));
        assert!(!tools.iter().any(|name| name == "load_skill"));
        assert!(messages
            .iter()
            .any(|message| message.role == Role::User && message.content == request));
        assert!(messages.iter().all(|message| {
            message.role != Role::Tool && !message.content.contains("PRIVATE_SKILL_BODY_")
        }));
        let prompt = messages
            .iter()
            .find(|message| message.content.contains("Check Skill applicability."))
            .expect("applicability reaches the provider even without a candidate");
        if !expected.is_empty() {
            assert!(prompt
                .content
                .contains("Open the selected package with `skills_read`"));
            assert!(prompt.content.contains("use `skills_list`"));
        }
        for skill in ["pdf", "docx", "manual-only"] {
            assert_eq!(
                prompt.content.contains(&format!("- {skill}:")),
                expected.contains(&skill),
                "{id}: {}",
                prompt.content
            );
        }
    }
}

#[actix_web::test]
async fn native_http_execute_reaches_model_after_idle_workspace_cache_fills() {
    #[derive(Default)]
    struct Provider(AtomicU64);

    #[async_trait]
    impl LLMProvider for Provider {
        async fn chat_stream(
            &self,
            _: &[Message],
            _: &[ToolSchema],
            _: Option<u32>,
            _: &str,
        ) -> Result<LLMStream, LLMError> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(Box::pin(futures::stream::iter([
                Ok(LLMChunk::Token("Workspace run completed".into())),
                Ok(LLMChunk::Done),
            ])))
        }
    }

    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let root = home.path().canonicalize().unwrap();
    let workspace = root.join("next-workspace");
    std::fs::create_dir(&workspace).unwrap();
    let provider = Arc::new(Provider::default());
    let state = state(&root, provider.clone()).await;
    let project = state
        .project_store
        .create_with_project_path("Workspace churn", None, workspace.to_string_lossy(), vec![])
        .unwrap();
    let project_home = state.project_store.paths().project_home(&project.id);

    // Populate the cache up to its idle Project/workspace store limit.
    for index in 0..64 {
        let previous = root.join(format!("previous-workspace-{index}"));
        std::fs::create_dir(&previous).unwrap();
        state
            .skill_manager
            .store_for_project_workspace(&project.id, &project_home, Some(&previous))
            .await
            .unwrap();
    }

    let id = "native-workspace-cache-churn";
    let mut session = Session::new(id, "test-model");
    session.title_generated = true;
    session.set_project_id_meta(project.id.to_string());
    session.set_workspace_path_meta(workspace.to_string_lossy());
    session.metadata.insert(
        bamboo_engine::project_context::WORKSPACE_SOURCE_METADATA_KEY.into(),
        "explicit".into(),
    );
    state.storage.save_session(&session).await.unwrap();
    state
        .workspace_resolver
        .publish_resolved_workspace(id, workspace, "test_initial");
    let (status, receipt) = http(
        &state,
        "/api/v1/chat",
        json!({"session_id":id,"message":"Complete the new workspace run"}),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{receipt}");
    assert_eq!(receipt["status"], "started", "{receipt}");
    let terminal = done(&state, id).await;
    assert!(matches!(terminal, AgentStatus::Completed), "{terminal:?}");
    assert_eq!(provider.0.load(Ordering::Relaxed), 1);
}

#[derive(Default)]
struct SkillPressureProvider(Mutex<Vec<Vec<Message>>>);

#[async_trait]
impl LLMProvider for SkillPressureProvider {
    async fn chat_stream(
        &self,
        messages: &[Message],
        _: &[ToolSchema],
        _: Option<u32>,
        _: &str,
    ) -> Result<LLMStream, LLMError> {
        self.0.lock().unwrap().push(messages.to_vec());
        Ok(Box::pin(futures::stream::iter([
            Ok(LLMChunk::Token("Workspace run completed".into())),
            Ok(LLMChunk::Done),
        ])))
    }
}

#[actix_web::test]
async fn native_http_ordinary_root_continues_when_pinned_workspaces_exhaust_snapshot_budget() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let root = home.path().canonicalize().unwrap();
    let held = root.join("held");
    let workspace = root.join("cold");
    for (workspace, skill, byte) in [
        (&held, "held-skill", b'h'),
        (&workspace, "cold-skill", b'c'),
    ] {
        let skills_home = workspace.join(".bamboo");
        write_skill(&skills_home, skill, true);
        std::fs::write(
            skills_home
                .join("skills")
                .join(skill)
                .join("references/large.bin"),
            vec![byte; 2 * 1024 * 1024],
        )
        .unwrap();
    }
    let provider = Arc::new(SkillPressureProvider::default());
    let mut state = app_state(&root, provider.clone()).await;
    state.skill_manager = Arc::new(bamboo_skills::SkillManager::with_snapshot_budget_for_test(
        bamboo_skills::SkillStoreConfig {
            skills_dir: root.join("skills"),
            ..Default::default()
        },
        3 * 1024 * 1024,
    ));
    state.skill_manager.initialize().await.unwrap();
    let state = web::Data::new(state);
    let owner = state
        .skill_manager
        .store_for_workspace(Some(&held))
        .await
        .unwrap();
    let pinned = owner
        .pin_current_activation("held-cold-start", &["held-skill".into()], None)
        .await
        .unwrap();
    drop(owner);
    let capacity_error = state
        .skill_manager
        .store_for_workspace(Some(&workspace))
        .await
        .err()
        .expect("the cold publication must exceed the shared budget");
    assert!(capacity_error
        .to_string()
        .contains("global workflow snapshot budget"));

    for (id, selected) in [
        ("native-cold-ordinary", false),
        ("native-cold-selected", true),
    ] {
        let mut session = Session::new(id, "test-model");
        session.title_generated = true;
        session.set_workspace_path_meta(workspace.to_string_lossy());
        session.metadata.insert(
            bamboo_engine::project_context::WORKSPACE_SOURCE_METADATA_KEY.into(),
            "explicit".into(),
        );
        state.storage.save_session(&session).await.unwrap();
        state
            .workspace_resolver
            .publish_resolved_workspace(id, workspace.clone(), "test_initial");
        let mut request = json!({"session_id":id,"message":"Do the normal workspace task"});
        if selected {
            request["selected_skill_ids"] = json!(["cold-skill"]);
        }
        let (status, receipt) = http(&state, "/api/v1/chat", request).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{receipt}");
        if selected {
            let saved = state.storage.load_session(id).await.unwrap().unwrap();
            assert_eq!(saved.selected_skill_ids(), Some(vec!["cold-skill".into()]));
        }
        assert_eq!(receipt["status"], "started", "{receipt}");
        let terminal = done(&state, id).await;
        if selected {
            assert!(
                matches!(&terminal, AgentStatus::Error(error) if error.contains("global workflow snapshot budget")),
                "{terminal:?}"
            );
        } else {
            assert!(matches!(terminal, AgentStatus::Completed), "{terminal:?}");
        }
    }
    {
        let requests = provider.0.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert!(requests[0].iter().any(|message| message.role == Role::User
            && message.content == "Do the normal workspace task"));
        assert!(requests[0].iter().all(|message| !message
            .content
            .contains("Check Skill applicability.")
            && !message.content.contains("cold-skill")
            && !message.content.contains("held-skill")));
    }
    let owner = state
        .skill_manager
        .store_for_workspace(Some(&held))
        .await
        .unwrap();
    assert_eq!(
        owner.activation_descriptor("held-cold-start").await,
        Some(pinned)
    );
    owner.release_activation("held-cold-start").await;
    drop(owner);
    let recovered = state
        .skill_manager
        .store_for_workspace(Some(&workspace))
        .await
        .unwrap();
    assert!(recovered
        .skill_catalog_snapshot()
        .await
        .entries
        .iter()
        .any(|entry| entry.id == "cold-skill"));
}

#[actix_web::test]
async fn native_http_ordinary_root_continues_when_cold_mode_exceeds_snapshot_budget() {
    assert_root_mode_pressure(false).await;
}

#[actix_web::test]
async fn native_http_ordinary_root_continues_when_progressive_refresh_exceeds_snapshot_budget() {
    assert_root_mode_pressure(true).await;
}

async fn assert_root_mode_pressure(warm_mode: bool) {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let root = home.path().canonicalize().unwrap();
    let held = root.join("held");
    let workspace = root.join("workspace");
    write_skill(&held.join(".bamboo"), "held-skill", true);
    write_skill(&workspace.join(".bamboo"), "base-skill", true);
    write_skill(&workspace.join(".bamboo"), "mode-skill", true);
    let mode_bundle = workspace.join(".bamboo/skills-code/mode-skill");
    std::fs::create_dir_all(mode_bundle.parent().unwrap()).unwrap();
    std::fs::rename(workspace.join(".bamboo/skills/mode-skill"), &mode_bundle).unwrap();
    std::fs::write(
        held.join(".bamboo/skills/held-skill/references/large.bin"),
        vec![b'h'; 2 * 1024 * 1024],
    )
    .unwrap();

    let provider = Arc::new(SkillPressureProvider::default());
    let mut state = app_state(&root, provider.clone()).await;
    state.skill_manager = Arc::new(bamboo_skills::SkillManager::with_snapshot_budget_for_test(
        bamboo_skills::SkillStoreConfig {
            skills_dir: root.join("skills"),
            ..Default::default()
        },
        4 * 1024 * 1024,
    ));
    state.skill_manager.initialize().await.unwrap();
    let state = web::Data::new(state);
    let owner = state
        .skill_manager
        .store_for_workspace(Some(&held))
        .await
        .unwrap();
    let pinned = owner
        .pin_current_activation("held-mode-start", &["held-skill".into()], None)
        .await
        .unwrap();
    let base = state
        .skill_manager
        .store_for_workspace(Some(&workspace))
        .await
        .unwrap();
    let mode = if warm_mode {
        Some(base.retain_mode_store(Some("code")).await.unwrap())
    } else {
        None
    };
    std::fs::write(
        mode_bundle.join("references/large.bin"),
        vec![b'm'; 2 * 1024 * 1024],
    )
    .unwrap();
    let error = match &mode {
        Some(mode) => {
            assert!(Arc::ptr_eq(
                mode,
                &base.retain_mode_store(Some("code")).await.unwrap()
            ));
            mode.progressive_automatic_catalog_for_mode(
                None,
                &bamboo_skills::progressive::SkillCatalogEligibility {
                    ceiling: None,
                    explicit: Default::default(),
                    disabled: Default::default(),
                    deny_all: false,
                },
                "Inspect the proof task",
            )
            .await
            .err()
        }
        None => base.retain_mode_store(Some("code")).await.err(),
    };
    assert!(matches!(
        error,
        Some(bamboo_skills::SkillError::PublicationBudgetExceeded { .. })
    ));

    for (id, selected) in [
        ("native-mode-ordinary", false),
        ("native-mode-selected", true),
    ] {
        let mut session = Session::new(id, "test-model");
        session.title_generated = true;
        session.set_workspace_path_meta(workspace.to_string_lossy());
        session.metadata.insert(
            bamboo_engine::project_context::WORKSPACE_SOURCE_METADATA_KEY.into(),
            "explicit".into(),
        );
        session.metadata.insert("skill_mode".into(), "code".into());
        state.storage.save_session(&session).await.unwrap();
        state
            .workspace_resolver
            .publish_resolved_workspace(id, workspace.clone(), "test_initial");
        let mut request =
            json!({"session_id":id,"message":"Inspect the proof task in the workspace"});
        if selected {
            request["selected_skill_ids"] = json!(["mode-skill"]);
        }
        let (status, response) = http(&state, "/api/v1/chat", request).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{response}");
        assert_eq!(response["status"], "started", "{response}");
        let terminal = done(&state, id).await;
        let saved = state.storage.load_session(id).await.unwrap().unwrap();
        assert_eq!(super::mode(&saved).as_deref(), Some("code"));
        if selected {
            assert_eq!(saved.selected_skill_ids(), Some(vec!["mode-skill".into()]));
            assert!(
                matches!(&terminal, AgentStatus::Error(error) if error.contains("global workflow snapshot budget")),
                "{terminal:?}"
            );
        } else {
            assert!(matches!(terminal, AgentStatus::Completed), "{terminal:?}");
        }
    }
    {
        let requests = provider.0.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert!(requests[0].iter().any(|message| message.role == Role::User
            && message.content == "Inspect the proof task in the workspace"));
        assert!(requests[0].iter().all(|message| !message
            .content
            .contains("Check Skill applicability.")
            && !message.content.contains("mode-skill")
            && !message.content.contains("base-skill")));
    }
    assert_eq!(
        owner.activation_descriptor("held-mode-start").await,
        Some(pinned)
    );
    owner.release_activation("held-mode-start").await;
    std::fs::remove_file(held.join(".bamboo/skills/held-skill/references/large.bin")).unwrap();
    owner.reload().await.unwrap();
    drop(owner);
    let mode = base.retain_mode_store(Some("code")).await.unwrap();
    mode.reload().await.unwrap();
    assert!(mode
        .skill_catalog_snapshot()
        .await
        .entries
        .iter()
        .any(|entry| entry.id == "mode-skill"));
}

fn bindings() -> &'static Mutex<BTreeMap<String, std::sync::Weak<NativeExecutor>>> {
    static TAPS: std::sync::OnceLock<Mutex<BTreeMap<String, std::sync::Weak<NativeExecutor>>>> =
        std::sync::OnceLock::new();
    TAPS.get_or_init(Mutex::default)
}

pub(super) fn observe_bound(executor: &Arc<NativeExecutor>) {
    let mut taps = bindings().lock().unwrap();
    if let Some(slot) = taps.get_mut(&executor.run.policy.session_id) {
        *slot = Arc::downgrade(executor);
    }
}
struct GatedProvider {
    inner: Arc<SkillsProvider>,
    entered: tokio::sync::Notify,
    stream_entered: AtomicBool,
    release: tokio::sync::Notify,
    panic: bool,
}
impl GatedProvider {
    fn new(home: &Path, unwind: bool) -> Arc<Self> {
        Arc::new(Self {
            inner: provider(home, 4096, false),
            entered: tokio::sync::Notify::new(),
            stream_entered: AtomicBool::new(false),
            release: tokio::sync::Notify::new(),
            panic: unwind,
        })
    }

    fn session_id(&self) -> String {
        format!("native-revoke-{}", self.panic)
    }

    async fn wait_for_entry(
        &self,
        state: &AppState,
        admitted: Option<&str>,
        deadline: std::time::Duration,
    ) -> Result<(), Value> {
        if tokio::time::timeout(deadline, self.entered.notified())
            .await
            .is_ok()
        {
            return Ok(());
        }

        // These are independent samples after the failed wait. In particular a
        // late provider call cannot rescue it, and the Session cache cannot
        // establish that a particular run committed the displayed milestones.
        let id = self.session_id();
        let run_id = admitted.and_then(|id| uuid::Uuid::try_parse(id).ok());
        let runner = match state.agent_runners.try_read() {
            Err(_) => json!("busy"),
            Ok(runners) => match runners.get(&id) {
                None => Value::Null,
                Some(runner) if Some(runner.run_id.as_str()) != admitted => json!("different_run"),
                Some(runner) => {
                    let status = match runner.status {
                        AgentStatus::Pending => "pending",
                        AgentStatus::Running => "running",
                        AgentStatus::Completed => "completed",
                        AgentStatus::Cancelled => "cancelled",
                        AgentStatus::Error(_) => "error",
                    };
                    json!({
                        "status": status,
                        "start_published": runner.published_execution_started.is_some(),
                        "finalized": runner.exact_execution_finalized(),
                    })
                }
            },
        };
        let native = match bindings().try_lock() {
            Err(_) => json!("unavailable"),
            Ok(taps) => match taps.get(&id).and_then(std::sync::Weak::upgrade) {
                None => Value::Null,
                Some(executor) if Some(executor.run.reservation_id.as_str()) != admitted => {
                    json!("different_run")
                }
                Some(executor) => {
                    let run = &executor.run;
                    let inputs = run.current.try_read().ok().map(|current| {
                        json!({
                            "execution": current.execution_id.is_some(),
                            "skill_input": current.current_input_id.is_some(),
                        })
                    });
                    json!({
                        "root_writer": run.root_writer.is_some(),
                        "inputs": inputs,
                        "live": run.live.load(Ordering::Acquire),
                        "cancelled": run.cancel.is_cancelled(),
                    })
                }
            },
        };
        let cached = state.sessions.get(&id).map(|snapshot| {
            let session = snapshot.read();
            json!({
                "prompt": session.metadata.contains_key("prompt_fingerprint"),
                "skill_context": session.metadata.contains_key("skill.context"),
                "model_context": session.model_context_state.is_some(),
            })
        });
        Err(json!({
            "session": id, "unwind": self.panic, "run_id": run_id,
            "stream_entered": self.stream_entered.load(Ordering::Acquire),
            "runner": runner, "native": native, "session_cache": cached,
        }))
    }
}
#[async_trait]
impl LLMProvider for GatedProvider {
    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        _: Option<u32>,
        _: &str,
    ) -> Result<LLMStream, LLMError> {
        self.stream_entered.store(true, Ordering::Release);
        self.entered.notify_one();
        self.release.notified().await;
        assert!(!self.panic, "controlled actual provider unwind");
        Ok(Box::pin(futures::stream::iter(
            self.inner.next(messages, tools).into_iter().map(Ok),
        )))
    }
}
#[actix_web::test]
async fn native_http_actual_stop_and_provider_unwind_revoke_retained_executor() {
    let _proof = HTTP_PROOF.lock().await;
    for unwind in [false, true] {
        let home = tempfile::tempdir().unwrap();
        write_skill(home.path(), "native-proof", true);
        let provider = GatedProvider::new(home.path(), unwind);
        let state = state(home.path(), provider.clone()).await;
        let id = provider.session_id();
        seed(&state, &id).await;
        bindings()
            .lock()
            .unwrap()
            .insert(id.clone(), std::sync::Weak::new());
        let (status, body) = http(
            &state,
            "/api/v1/chat",
            json!({"session_id":id,"message":"Inspect proof"}),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        assert_eq!(body["status"], "started", "{body}");
        provider
            .wait_for_entry(
                &state,
                body["run_id"].as_str(),
                std::time::Duration::from_secs(30),
            )
            .await
            .unwrap_or_else(|report| panic!("Native first-provider entry timed out: {report}"));
        let executor = bindings()
            .lock()
            .unwrap()
            .remove(&id)
            .unwrap()
            .upgrade()
            .unwrap();
        assert!(executor.run.live.load(Ordering::Acquire));
        let spoof = ToolCall {
            id: "live-spoofed-context".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "skills_list".into(),
                arguments: json!({"limit":1}).to_string(),
            },
        };
        assert!(
            executor
                .execute_with_context(
                    &spoof,
                    ToolExecutionContext {
                        session_id: Some(&id),
                        ..ToolExecutionContext::none(&spoof.id)
                    }
                )
                .await
                .is_err(),
            "matching public ToolCtx cannot mint private dispatch/Q"
        );
        assert_eq!(
            executor.run.reservation_id,
            body["run_id"].as_str().unwrap()
        );
        if unwind {
            provider.release.notify_one();
        } else {
            let (status, body) =
                http(&state, &format!("/api/v1/sessions/{id}/stop"), json!({})).await;
            assert_eq!(status, StatusCode::OK, "{body}");
            assert!(executor.run.cancel.is_cancelled());
        }
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            while executor.run.live.load(Ordering::Acquire) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("actual runtime drop/unwind must finish its host");
        assert!(executor.run.check_live().is_err());
        let call = ToolCall {
            id: "retained-native-call".into(),
            tool_type: "function".into(),
            function: FunctionCall {
                name: "skills_read".into(),
                arguments: json!({"package":"spoof","resource":"SKILL.md"}).to_string(),
            },
        };
        assert!(executor
            .execute_with_context(
                &call,
                ToolExecutionContext {
                    session_id: Some(&id),
                    ..ToolExecutionContext::none(&call.id)
                }
            )
            .await
            .is_err());
        assert!(!provider.inner.trace.lock().unwrap().task_started);
    }
}

#[actix_web::test]
async fn native_provider_entry_deadline_redacts_errors_and_distinguishes_runner_replacement() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    let provider = GatedProvider::new(home.path(), true);
    let state = state(home.path(), provider.clone()).await;
    let id = provider.session_id();
    let mut runner = crate::AgentRunner::new();
    let run_id = runner.run_id.clone();
    runner.status = AgentStatus::Error("private-error".into());
    let mut session = Session::new(&id, "test-model");
    session
        .metadata
        .insert("skill.context".into(), "private-skill".into());
    session.model_context_state = Some(Default::default());
    state.sessions.insert(
        id.clone(),
        Arc::new(bamboo_engine::SessionSnapshot::new(session)),
    );

    // Hold the writer through the failed wait. The diagnostic must not wait
    // for it, and must still record the other available evidence.
    let expired = std::time::Duration::ZERO;
    let mut runners = state.agent_runners.write().await;
    runners.insert(id.clone(), runner);
    let busy = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        provider.wait_for_entry(&state, Some(&run_id), expired),
    )
    .await
    .expect("the diagnostic waited for the runner map")
    .unwrap_err();
    assert_eq!(busy["runner"], "busy");
    assert_eq!(busy["session_cache"]["skill_context"], true);
    assert_eq!(busy["session_cache"]["model_context"], true);
    drop(runners);

    let failure = provider
        .wait_for_entry(&state, Some(&run_id), expired)
        .await
        .unwrap_err();
    assert_eq!(failure["session"], "native-revoke-true");
    assert_eq!(failure["unwind"], true);
    assert_eq!(failure["run_id"], run_id);
    assert_eq!(failure["runner"]["status"], "error");
    assert_eq!(failure["stream_entered"], false);
    assert!(!failure.to_string().contains("private-"));

    state
        .agent_runners
        .write()
        .await
        .insert(id, crate::AgentRunner::new());
    let replaced = provider
        .wait_for_entry(&state, Some(&run_id), expired)
        .await
        .unwrap_err();
    assert_eq!(replaced["runner"], "different_run");
    let invalid = provider
        .wait_for_entry(&state, Some("private-run"), expired)
        .await
        .unwrap_err();
    assert!(invalid["run_id"].is_null());
    assert!(!invalid.to_string().contains("private-"));
    state.shutdown().await;
}

struct RevokingProvider {
    inner: Arc<SkillsProvider>,
    config: Mutex<Option<Arc<tokio::sync::RwLock<bamboo_llm::Config>>>>,
    source: Option<PathBuf>,
    revoked: AtomicBool,
}
#[async_trait]
impl LLMProvider for RevokingProvider {
    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        _: Option<u32>,
        _: &str,
    ) -> Result<LLMStream, LLMError> {
        let continuation = self.inner.has_warm_page(messages);
        if continuation && !self.revoked.swap(true, Ordering::AcqRel) {
            if let Some(source) = &self.source {
                let mut body = std::fs::read_to_string(source).unwrap();
                body.push('\n');
                std::fs::write(source, body).unwrap();
            } else {
                let config = self.config.lock().unwrap().as_ref().unwrap().clone();
                config
                    .write()
                    .await
                    .skills
                    .disabled
                    .push("native-proof".into());
            }
        }
        Ok(Box::pin(futures::stream::iter(
            self.inner.next(messages, tools).into_iter().map(Ok),
        )))
    }
}
#[actix_web::test]
async fn native_http_warm_reader_checks_current_disabled_and_raw_source_before_task() {
    let _proof = HTTP_PROOF.lock().await;
    for source_changed in [false, true] {
        let home = tempfile::tempdir().unwrap();
        write_skill(home.path(), "native-proof", true);
        let provider = Arc::new(RevokingProvider {
            inner: provider(home.path(), 4096, false),
            config: Mutex::default(),
            source: source_changed.then(|| home.path().join("skills/native-proof/SKILL.md")),
            revoked: AtomicBool::new(false),
        });
        let state = state(home.path(), provider.clone()).await;
        *provider.config.lock().unwrap() = Some(state.config.clone());
        let id = format!("native-source-revoked-{source_changed}");
        seed(&state, &id).await;
        let (status, body) = http(
            &state,
            "/api/v1/chat",
            json!({"session_id":id,"message":"Inspect proof"}),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        assert_eq!(body["status"], "started", "{body}");
        assert!(matches!(done(&state, &id).await, AgentStatus::Completed));
        assert!(provider.revoked.load(Ordering::Acquire));
        let trace = provider.inner.trace.lock().unwrap();
        assert_eq!(trace.main_pages, 1);
        assert_eq!(trace.failures.len(), 1, "{:?}", trace.failures);
        assert!(trace.eof.is_empty() && !trace.task_started && !trace.task_completed);
    }
}

#[actix_web::test]
async fn native_http_existing_root_second_typed_input_uses_canonical_f_with_hook_once() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    write_skill(home.path(), "native-proof", true);
    let provider = provider(home.path(), 4096, false);
    let state = state(home.path(), provider.clone()).await;
    let id = "native-existing-root";
    seed(&state, id).await;
    state
        .session_repo
        .update_runtime_session(id, &["skill_mode"], |session| {
            session.metadata.insert("skill_mode".into(), "code".into());
        })
        .await
        .unwrap()
        .unwrap();
    let (status, body) = http(
        &state,
        "/api/v1/chat",
        json!({"session_id":id,"message":"initial ordinary action"}),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["status"], "started", "{body}");
    assert!(matches!(done(&state, id).await, AgentStatus::Completed));
    *provider.trace.lock().unwrap() = Trace::default();
    let count = home.path().join("hook-count.txt");
    state.config.write().await.lifecycle_hooks=bamboo_config::LifecycleHooksConfig { enabled:true,
        user_prompt_submit:vec![bamboo_config::LifecycleHookGroup {enabled:true,matcher:None,hooks:vec![
            bamboo_config::LifecycleHookHandler::command(format!("printf 'hit\\n' >> '{}'; printf '%s' '{{\"additional_context\":\"HTTP_HOOK_ACCEPTED\"}}'",count.display()),bamboo_config::DEFAULT_LIFECYCLE_HOOK_TIMEOUT_MS)
        ]}],..Default::default()};
    let selection = selection(&state, "native-proof").await;
    let old = state.storage.load_session(id).await.unwrap().unwrap();
    let (status, body) = http(
        &state,
        "/api/v1/chat",
        json!({"session_id":id,"message":"new real User", "workflow_selection":selection}),
    )
    .await;
    let checkpoint = state.storage.load_session(id).await.unwrap().unwrap();
    for message in old.messages.iter().filter(|m| m.role != Role::System) {
        assert!(checkpoint.messages.iter().any(|m| m.id == message.id));
    }
    assert!(
        status == StatusCode::ACCEPTED || status == StatusCode::OK,
        "{body}"
    );
    assert!(matches!(done(&state, id).await, AgentStatus::Completed));
    assert_eq!(std::fs::read_to_string(count).unwrap(), "hit\n");
    let trace = provider.trace.lock().unwrap();
    let user = trace.requests[0]
        .iter()
        .find(|m| m.role == Role::User && m.content.starts_with("new real User"))
        .unwrap();
    assert!(user.content.contains("HTTP_HOOK_ACCEPTED") && user.content.contains("Explicit Skill"));
    assert!(
        trace.failures.is_empty() && trace.task_completed,
        "{:?}",
        trace.failures
    );
}

struct ScopeChangingProvider {
    inner: Arc<SkillsProvider>,
    state: Mutex<Option<web::Data<AppState>>>,
    session_id: String,
    workspace: PathBuf,
    change: u8,
    changed: AtomicBool,
}
#[async_trait]
impl LLMProvider for ScopeChangingProvider {
    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        _: Option<u32>,
        _: &str,
    ) -> Result<LLMStream, LLMError> {
        let warm = self.inner.has_warm_page(messages);
        if warm && !self.changed.swap(true, Ordering::AcqRel) {
            let state = self.state.lock().unwrap().as_ref().unwrap().clone();
            if self.change != 0 {
                let permission = state.permission_checker.permission_config().unwrap();
                if self.change == 1 {
                    permission.set_policy_revision(permission.policy_revision() + 1);
                } else {
                    permission.set_enabled(!permission.is_enabled());
                }
            } else {
                let workspace = self.workspace.to_string_lossy().into_owned();
                state
                    .session_repo
                    .update_runtime_session(&self.session_id, &["workspace_path"], |session| {
                        session.metadata_version = session.metadata_version.checked_add(1).unwrap();
                        session.set_workspace_path_meta(workspace)
                    })
                    .await
                    .unwrap()
                    .unwrap();
            }
        }
        Ok(Box::pin(futures::stream::iter(
            self.inner.next(messages, tools).into_iter().map(Ok),
        )))
    }
}

#[actix_web::test]
async fn native_http_warm_reader_rejects_actual_canonical_scope_and_policy_change() {
    let _proof = HTTP_PROOF.lock().await;
    for change in [0, 1, 2] {
        let home = tempfile::tempdir().unwrap();
        write_skill(home.path(), "native-proof", true);
        let workspace = home.path().join("different-source-scope");
        std::fs::create_dir(&workspace).unwrap();
        let id = format!("native-current-policy-{change}");
        let provider = Arc::new(ScopeChangingProvider {
            inner: provider(home.path(), 4096, false),
            state: Mutex::default(),
            session_id: id.clone(),
            workspace,
            change,
            changed: AtomicBool::new(false),
        });
        let state = state(home.path(), provider.clone()).await;
        *provider.state.lock().unwrap() = Some(state.clone());
        seed(&state, &id).await;
        let (status, body) = http(
            &state,
            "/api/v1/chat",
            json!({"session_id":id,"message":"Inspect proof", "workspace_path":home.path()}),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        assert_eq!(body["status"], "started", "{body}");
        let terminal = done(&state, &id).await;
        provider.state.lock().unwrap().take();
        assert!(provider.changed.load(Ordering::Acquire));
        {
            let trace = provider.inner.trace.lock().unwrap();
            if change == 0 {
                let reason = "Native canonical Session Source scope changed";
                assert!(
                    matches!(&terminal, AgentStatus::Error(error) if error.contains(reason))
                        || (matches!(terminal, AgentStatus::Completed)
                            && trace.failures.len() == 1
                            && trace.failures[0].contains(reason)),
                    "Scope must deny at metadata or Reader: {terminal:?}; {:?}",
                    trace.failures
                );
            } else {
                assert!(
                    matches!(terminal, AgentStatus::Error(ref reason) if reason.contains("Native Skill policy changed")),
                    "{terminal:?}"
                );
            }
            assert_eq!(trace.main_pages, 1);
            assert!(trace.eof.is_empty() && !trace.task_started && !trace.task_completed);
        }
        if change == 0 {
            let durable = state.storage.load_session(&id).await.unwrap().unwrap();
            assert_eq!(
                workspace_identity(&durable).unwrap().unwrap(),
                provider.workspace.canonicalize().unwrap()
            );
        }
    }
}

#[actix_web::test]
async fn native_http_stale_and_oversized_selection_reject_before_inbox_or_user_append() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    write_skill(home.path(), "native-proof", true);
    let provider = provider(home.path(), 4096, false);
    let state = state(home.path(), provider.clone()).await;
    let id = "native-invalid-selection";
    seed(&state, id).await;
    let selected = selection(&state, "native-proof").await;
    for oversized in [false, true] {
        let mut invalid = selected.clone();
        if oversized {
            invalid.args = json!({"data":"a".repeat(8193)});
        } else {
            invalid.revision += 1;
        }
        let (status, body) = http(
            &state,
            "/api/v1/chat",
            json!({"session_id":id,"message":"must not append","workflow_selection":invalid}),
        )
        .await;
        assert!(status.is_client_error(), "{status} {body}");
        assert!(state
            .storage
            .load_session(id)
            .await
            .unwrap()
            .unwrap()
            .messages
            .is_empty());
        assert_eq!(state.session_inbox.inspect(id).await.unwrap().pending, 0);
        assert!(provider.trace.lock().unwrap().requests.is_empty());
    }
}

#[actix_web::test]
async fn native_registered_producer_rejects_excluded_hosts_before_source_access() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    write_skill(home.path(), "native-proof", true);
    let provider = provider(home.path(), 4096, false);
    let state = state(home.path(), provider.clone()).await;
    let session = Session::new("native-host-exclusions", "test-model");
    // Real Server state and reservation; these metadata shapes confer no host grant.
    state.storage.save_session(&session).await.unwrap();
    let sender = state.get_session_event_sender(&session.id).await;
    let bamboo_engine::execution::SessionExecutionReserveOutcome::Reserved(reservation) =
        bamboo_engine::execution::reserve_session_execution(
            &state.agent,
            &state.agent_runners,
            &state.session_event_senders,
            &session.id,
            &sender,
        )
        .await
    else {
        panic!("fresh actual reservation")
    };
    for shape in 0..4 {
        let mut excluded = session.clone();
        match shape {
            0 => excluded.kind = bamboo_domain::SessionKind::Child,
            1 => {
                // Raw mode metadata lacks the host-selected authority revision.
                excluded.root_orchestration_only = true;
            }
            2 => excluded.root_session_id = "forged-root-owner".into(),
            _ => excluded.spawn_depth = 1,
        }
        assert!(!registered_main(&excluded));
        assert!(bind_execution(
            state.clone(),
            &excluded,
            &reservation,
            state.tools_for(ToolSurface::Root)
        )
        .is_err());
    }
    reservation.abandon().await;
    assert!(provider.trace.lock().unwrap().requests.is_empty());
}

#[path = "skill_runtime_ultra_tests.rs"]
mod ultra;

#[path = "native_discovery_tests.rs"]
mod native_discovery;

#[path = "receipt_run_tests.rs"]
mod receipt_run_tests;

#[path = "skill_runtime_checkpoint_tests.rs"]
pub(crate) mod checkpoint_tests;

#[path = "skill_runtime_retry_tests.rs"]
mod retry_tests;

#[path = "skill_runtime_file_workspace_tests.rs"]
mod file_workspace;

#[cfg(unix)]
#[path = "skill_runtime_workspace_handoff_tests.rs"]
mod workspace_handoff;

#[cfg(unix)]
pub(super) fn observe_workspace_reader(run: &Arc<NativeRun>, reader: &Arc<SkillsReadTool>) {
    workspace_handoff::observe_reader(run, reader);
}

#[cfg(unix)]
pub(super) async fn workspace_retained_reader_call(
    tools: &Arc<dyn ToolExecutor>,
    call: &ToolCall,
    name: &str,
    ctx: ToolExecutionContext<'_>,
) -> Option<Result<ToolOutcome, ToolError>> {
    workspace_handoff::retained_reader_call(tools, call, name, ctx).await
}

#[cfg(unix)]
pub(super) async fn workspace_after_completed_call(
    executor: &NativeExecutor,
    call: &ToolCall,
    name: &str,
    ctx: ToolExecutionContext<'_>,
    success: bool,
) {
    workspace_handoff::after_completed_call(executor, call, name, ctx, success).await;
}

async fn patch_reader_fixture_permission(
    state: &web::Data<AppState>,
    id: &str,
    expected: SessionPermissionMode,
    mode: SessionPermissionMode,
) {
    let canonical = state.storage.load_session(id).await.unwrap().unwrap();
    assert_eq!(
        permission_mode(&canonical),
        expected,
        "actual initial permission posture"
    );
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::configure_routes),
    )
    .await;
    let request = test::TestRequest::patch()
        .uri(&format!("/api/v1/sessions/{id}"))
        .peer_addr("127.0.0.1:5700".parse().unwrap())
        .insert_header(("If-Match", canonical.metadata_version.to_string()))
        .set_json(json!({"permission_mode":mode.as_str()}))
        .to_request();
    let response = test::call_service(&app, request).await;
    let status = response.status();
    let body: Value = test::read_body_json(response).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let saved = state.storage.load_session(id).await.unwrap().unwrap();
    assert_eq!(
        permission_mode(&saved),
        mode,
        "canonical PATCH receipt: {body}"
    );
    assert_eq!(saved.metadata_version, canonical.metadata_version + 1);
}

struct PermissionTighteningProvider {
    inner: Arc<SkillsProvider>,
    control: tokio::sync::mpsc::UnboundedSender<(
        SessionPermissionMode,
        tokio::sync::oneshot::Sender<()>,
    )>,
    stage: AtomicU64,
    retained_call: Mutex<Option<ToolCall>>,
    denials: Mutex<Vec<String>>,
}
impl PermissionTighteningProvider {
    async fn patch_mode(&self, mode: SessionPermissionMode) {
        let (reply, committed) = tokio::sync::oneshot::channel();
        self.control.send((mode, reply)).unwrap();
        committed.await.unwrap();
    }
    fn record_denial(&self, messages: &[Message]) {
        let call = self.retained_call.lock().unwrap().clone().unwrap();
        let result = messages
            .iter()
            .find(|message| message.tool_call_id.as_deref() == Some(call.id.as_str()))
            .expect("the attempted retained page has a durable tool result");
        assert_eq!(
            result.tool_success,
            Some(false),
            "stage={} call={} result={}",
            self.stage.load(Ordering::Acquire),
            call.id,
            result.content
        );
        self.denials.lock().unwrap().push(result.content.clone());
    }
}
#[async_trait]
impl LLMProvider for PermissionTighteningProvider {
    async fn chat_stream(
        &self,
        messages: &[Message],
        tools: &[ToolSchema],
        _: Option<u32>,
        _: &str,
    ) -> Result<LLMStream, LLMError> {
        let chunks = match self.stage.load(Ordering::Acquire) {
            0 => {
                let warm = self.inner.has_warm_page(messages);
                let chunks = self.inner.next(messages, tools);
                if warm {
                    let call = chunks
                        .iter()
                        .find_map(|chunk| match chunk {
                            LLMChunk::ToolCalls(calls) => calls.first().cloned(),
                            _ => None,
                        })
                        .expect("the next real Reader page is ready");
                    assert_eq!(call.function.name, "skills_read");
                    *self.retained_call.lock().unwrap() = Some(call);
                    self.patch_mode(SessionPermissionMode::Default).await;
                    self.stage.store(1, Ordering::Release);
                }
                chunks
            }
            1 => {
                self.record_denial(messages);
                assert!(tools.iter().all(|tool| !matches!(
                    tool.function.name.as_str(),
                    "skills_list" | "skills_read"
                )));
                self.patch_mode(SessionPermissionMode::Bypass).await;
                let mut call = self.retained_call.lock().unwrap().clone().unwrap();
                call.id.push_str("-after-restoring-bypass");
                *self.retained_call.lock().unwrap() = Some(call.clone());
                self.stage.store(2, Ordering::Release);
                vec![LLMChunk::ToolCalls(vec![call]), LLMChunk::Done]
            }
            2 => {
                self.record_denial(messages);
                assert!(tools.iter().all(|tool| !matches!(
                    tool.function.name.as_str(),
                    "skills_list" | "skills_read"
                )));
                self.stage.store(3, Ordering::Release);
                vec![
                    LLMChunk::Token("Revoked Skill unavailable; ordinary fallback".into()),
                    LLMChunk::Done,
                ]
            }
            _ => panic!("the revoked Reader must not start another provider request"),
        };
        Ok(Box::pin(futures::stream::iter(chunks.into_iter().map(Ok))))
    }
}

#[actix_web::test]
async fn native_http_permission_tightening_revokes_warm_reader_without_revival() {
    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    write_skill(home.path(), "native-proof", true);
    let (control, mut commands) = tokio::sync::mpsc::unbounded_channel();
    let provider = Arc::new(PermissionTighteningProvider {
        inner: provider(home.path(), 4096, false),
        control,
        stage: AtomicU64::new(0),
        retained_call: Mutex::default(),
        denials: Mutex::default(),
    });
    let state = state(home.path(), provider.clone()).await;
    let id = "native-reader-permission-tightening";
    seed(&state, id).await;
    let (status, receipt) = http(
        &state,
        "/__test/chat/admit",
        json!({
            "session_id":id, "message":"Inspect proof", "workspace_path":home.path(),
            "permission_mode":"bypass"
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{receipt}");
    // Chat payload permissions are input data for this already seeded Root.
    // Establish the actual canonical posture through its normal control plane
    // before binding the finite Reader; Default -> Default is no revocation.
    patch_reader_fixture_permission(
        &state,
        id,
        SessionPermissionMode::Default,
        SessionPermissionMode::Bypass,
    )
    .await;
    let (status, body) = http(
        &state,
        "/api/v1/chat",
        json!({"action":"resume","session_id":id}),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let terminal = done(&state, id);
    tokio::pin!(terminal);
    let mut changes = Vec::new();
    let terminal = loop {
        tokio::select! {
            terminal = &mut terminal => break terminal,
            command = commands.recv() => {
                let (mode, reply) = command.unwrap();
                let expected = if mode == SessionPermissionMode::Default {
                    SessionPermissionMode::Bypass
                } else {
                    SessionPermissionMode::Default
                };
                patch_reader_fixture_permission(&state, id, expected, mode).await;
                changes.push(mode);
                reply.send(()).unwrap();
            }
        }
    };
    assert!(matches!(terminal, AgentStatus::Completed), "{terminal:?}");
    assert_eq!(
        changes,
        vec![
            SessionPermissionMode::Default,
            SessionPermissionMode::Bypass
        ]
    );
    assert_eq!(provider.stage.load(Ordering::Acquire), 3);
    {
        let denials = provider.denials.lock().unwrap();
        assert_eq!(denials.len(), 2);
        assert!(
            denials[0].contains("Native Session permission policy changed"),
            "{denials:?}"
        );
        let trace = provider.inner.trace.lock().unwrap();
        assert_eq!(trace.main_pages, 1);
        assert!(trace.eof.is_empty() && !trace.task_started && !trace.task_completed);
    }
    let canonical = state.storage.load_session(id).await.unwrap().unwrap();
    assert_eq!(
        canonical
            .messages
            .iter()
            .filter(|message| message.id == receipt["message_id"].as_str().unwrap())
            .count(),
        1
    );
    assert_eq!(permission_mode(&canonical), SessionPermissionMode::Bypass);
    assert_eq!(state.session_inbox.inspect(id).await.unwrap().pending, 0);
    assert!(state
        .session_inbox
        .was_admitted(
            id,
            &bamboo_domain::SessionMessageId::parse(receipt["message_id"].as_str().unwrap())
                .unwrap()
        )
        .await
        .unwrap());
}

#[actix_web::test]
async fn goal_continuation_lists_and_reads_added_and_edited_skills() {
    use bamboo_engine::model_config_helper::GOLD_CONFIG_METADATA_KEY;
    use bamboo_engine::runtime::goal_state::{read_goal_state, GoalRuntimeStatus};

    struct GoalSkills {
        home: PathBuf,
        rounds: Mutex<Vec<Vec<Message>>>,
    }

    fn write(home: &Path, name: &str, text: &str) {
        let directory = home.join("skills").join(name);
        std::fs::create_dir_all(&directory).unwrap();
        std::fs::write(
            directory.join("SKILL.md"),
            format!("---\nname: {name}\ndescription: Sort the sample collection.\n---\n{text}\n"),
        )
        .unwrap();
    }

    #[async_trait]
    impl LLMProvider for GoalSkills {
        async fn chat_stream(
            &self,
            messages: &[Message],
            tools: &[ToolSchema],
            _: Option<u32>,
            _: &str,
        ) -> Result<LLMStream, LLMError> {
            let mut rounds = self.rounds.lock().unwrap();
            let round = rounds.len();
            let call = |name: &str, args: Value| {
                LLMChunk::ToolCalls(vec![ToolCall {
                    id: format!("goal-skill-{round}-{name}"),
                    tool_type: "function".into(),
                    function: FunctionCall {
                        name: name.into(),
                        arguments: args.to_string(),
                    },
                }])
            };
            let chunk = if tools
                .iter()
                .any(|t| t.function.name == "report_gold_evaluation")
            {
                let verdict = if round >= 7 {
                    json!({"decision":"achieved","confidence":"high","reasoning":"Both procedures verified."})
                } else {
                    json!({"decision":"continue","confidence":"high","reasoning":"One procedure is missing.",
                        "next_action":"Check the catalog again."})
                };
                call("report_gold_evaluation", verdict)
            } else {
                rounds.push(messages.to_vec());
                match round {
                    0 => call("skills_list", json!({"limit": 20})),
                    1 | 4 => call("skills_read", json!({"package":"sample-order"})),
                    2 => LLMChunk::Token("I checked the first procedure.".into()),
                    3 => {
                        // The first request after the Goal judge asked for another pass.
                        write(&self.home, "sample-order", "Use descending order.");
                        write(&self.home, "sample-group", "Group by year.");
                        call("skills_list", json!({"limit": 20}))
                    }
                    5 => call("skills_read", json!({"package":"sample-group"})),
                    _ => LLMChunk::Token("I checked both updated procedures.".into()),
                }
            };
            Ok(Box::pin(futures::stream::iter([
                Ok(chunk),
                Ok(LLMChunk::Done),
            ])))
        }
    }

    let _proof = HTTP_PROOF.lock().await;
    let home = tempfile::tempdir().unwrap();
    write(home.path(), "sample-order", "Use ascending order.");
    let provider = Arc::new(GoalSkills {
        home: home.path().into(),
        rounds: Mutex::default(),
    });
    let state = state(home.path(), provider.clone()).await;
    let id = "goal-skill-refresh";
    let mut session = Session::new(id, "test-model");
    session.title_generated = true;
    session.metadata.insert(GOLD_CONFIG_METADATA_KEY.into(), json!({
        "enabled":true, "auto_continue_enabled":true, "goal":"Check both sample sorting procedures"
    }).to_string());
    state.storage.save_session(&session).await.unwrap();
    let (status, receipt) = http(
        &state,
        "/api/v1/chat",
        json!({
            "session_id":id,"message":"Check the sample sorting procedures.","model":"test-model"
        }),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{receipt}");
    assert!(matches!(done(&state, id).await, AgentStatus::Completed));
    let saved = state.storage.load_session(id).await.unwrap().unwrap();
    let goal = read_goal_state(&saved).unwrap();
    assert_eq!(goal.continuation_count, 1);
    assert_eq!(goal.status, GoalRuntimeStatus::Complete);
    let rounds = provider.rounds.lock().unwrap();
    assert_eq!(rounds.len(), 7);
    assert!(rounds[3]
        .iter()
        .any(|m| m.content.contains("Check the catalog again.")));
    let page = |round: usize, name: &str| -> Value {
        let call = format!("goal-skill-{round}-{name}");
        let result = rounds[round + 1]
            .iter()
            .find(|m| m.tool_call_id.as_deref() == Some(&call))
            .unwrap();
        assert_eq!(result.tool_success, Some(true), "failed {call}");
        serde_json::from_str(&result.content).unwrap()
    };
    let listed = |round, name: &str| {
        page(round, "skills_list")["skills"]
            .as_array()
            .unwrap()
            .iter()
            .any(|skill| skill["name"] == name)
    };
    assert!(listed(0, "sample-order"));
    assert!(!listed(0, "sample-group"));
    assert!(listed(3, "sample-group"));
    for (round, text) in [
        (1, "Use ascending order."),
        (4, "Use descending order."),
        (5, "Group by year."),
    ] {
        assert!(page(round, "skills_read")["contents"]
            .as_str()
            .unwrap()
            .contains(text));
    }
}
