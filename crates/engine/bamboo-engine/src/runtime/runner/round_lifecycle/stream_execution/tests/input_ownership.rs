use super::*;
use crate::runtime::managers::lifecycle::{
    project_input_request_batch, scope_input_request_data, BorrowedInputRequestRecord,
    InputRequestProjection,
};
use bamboo_domain::{CapabilityLoadingMode, RootActorRuntimeWrite, SessionMessageEnvelope};

const MARKER: &str = "let each owner read their inputs first";
const BRANCH: &str = "when savings exceed handoff and recheck costs";
const LOCAL: &str = "If you need every entry again";
const ENTRIES: &str = "Trace both entry points.\nalpha /vault/src/a.rs\nbeta /vault/src/b.rs";

struct Checkpoint(RootActorRuntimeWrite);

#[async_trait]
impl bamboo_domain::RuntimeSessionPersistence for Checkpoint {
    fn root_actor_writer(&self) -> Option<RootActorRuntimeWrite> {
        Some(self.0.clone())
    }
    async fn save_runtime_session(&self, session: &mut Session) -> std::io::Result<()> {
        assert!(!serde_json::to_string(session).unwrap().contains(MARKER));
        assert!(!serde_json::to_string(session).unwrap().contains(BRANCH));
        assert!(!serde_json::to_string(session).unwrap().contains(LOCAL));
        Ok(())
    }
}

async fn dispatch(case: &str, reserve: u32) -> bool {
    request(case, reserve, 1, "Assess the proposal.", MARKER).await
}

fn previous_turns(case: &str, generation: u64) -> Session {
    let mut root = Session::new("ownership", "test-model");
    root.set_root_orchestration_prompt_enabled(case != "off");
    for i in 1..generation {
        let previous = SessionMessageEnvelope::user_input(&root.id, ENTRIES);
        root.add_message(previous.to_provider_message().unwrap());
        root.session_inbox_admission_mut().record(previous.id, i);
        if case.starts_with("read_") && (i == 1 || case != "read_old") {
            let mut calls = vec![];
            let mut results = vec![];
            for file in ["a.rs", "b.rs"] {
                let id = format!("{i}-{file}");
                let name = if case == "read_partial" { "a.rs" } else { file };
                calls.push(ToolCall {
                    id: id.clone(),
                    tool_type: "function".into(),
                    function: FunctionCall {
                        name: "Read".into(),
                        arguments: serde_json::json!({"file_path":format!("/vault/src/{name}")})
                            .to_string(),
                    },
                });
                let mut result = Message::tool_result(&id, "data");
                result.metadata = Some(serde_json::json!({"tool_name":"Read","success":true}));
                if file == "b.rs" {
                    match case {
                        "read_failed" => result.tool_success = Some(false),
                        "read_duplicate" => {
                            calls[1].id = format!("{i}-a.rs");
                            result.tool_call_id = Some(format!("{i}-a.rs"));
                        }
                        "read_mismatch" => result.tool_call_id = Some("other".into()),
                        "read_compressed" => result.compressed = true,
                        _ => {}
                    }
                }
                results.push(result);
            }
            root.add_message(Message::assistant("", Some(calls)));
            for result in results {
                root.add_message(result);
            }
        }
        root.add_message(Message::assistant("Complete", None));
    }
    root
}

// Invalid transcripts can independently reset the provider prefix during
// reconciliation. Exercise the eligibility decision before that repair.
#[test]
fn incomplete_or_ambiguous_history_cannot_select_local_allocation() {
    for case in [
        "read_both",
        "read_partial",
        "read_failed",
        "read_compressed",
        "read_mismatch",
        "read_duplicate",
        "read_old",
    ] {
        let root = previous_turns(case, 6);
        assert_eq!(
            super::super::input_ownership::covered_locally(&root, &root.messages, 2),
            case == "read_both",
            "{case}"
        );
    }
}

async fn request(case: &str, reserve: u32, generation: u64, text: &str, marker: &str) -> bool {
    let mut root = previous_turns(case, generation);
    let mut config = test_config("system");
    let input = SessionMessageEnvelope::user_input(&root.id, text);
    root.add_message(input.to_provider_message().unwrap());
    if case != "unadmitted" {
        root.session_inbox_admission_mut()
            .record(input.id.clone(), generation);
    }
    let mut tools = vec![
        provider_visible_schema(
            "Read",
            "read",
            serde_json::json!({
                "properties":{"file_path":{"type":"string"}},"required":["file_path"]
            }),
        ),
        provider_visible_schema(
            "SubAgent",
            "team",
            serde_json::json!({"properties":{"intent":{"enum":["chat","wait"]},"message":{"type":"string"}}}),
        ),
    ];
    match case {
        "ultra" => root.set_root_orchestration_only(true).unwrap(),
        "worker" => config.capability_observations.project_worker = true,
        "plan_mode" => config.permission_mode = Some(bamboo_domain::PermissionMode::Plan),
        "depth" => config.capability_observations.max_spawn_depth = Some(0),
        "mismatch" => root.messages[0].content.push('!'),
        "prior" => root.messages.insert(0, Message::user("earlier input")),
        "next" => root.add_message(Message::assistant("advance", None)),
        "pending" => root.session_inbox_admission_mut().observe(generation + 1),
        "reuse" => config.prior_team.push(
            crate::session_app::child_completion_coordinator::team_continuity::TeamMember {
                target: "prior/1".into(),
                role: "explorer",
            },
        ),
        "late_delivery" => {
            let old = SessionMessageEnvelope::user_input(&root.id, "Late");
            root.session_inbox_admission_mut()
                .record(old.id, generation - 1);
        }
        "unfinished" => {
            let n = root.messages.len();
            root.messages[n - 2] = Message::user("Still processing");
        }
        "superseded" => {
            *root.session_inbox_admission_mut() = Default::default();
            root.session_inbox_admission_mut()
                .record(input.id.clone(), 2);
        }
        "foreign" => {
            root.messages[0].metadata.as_mut().unwrap()["session_message"]["target_session_id"] =
                "foreign".into()
        }
        "no_capacity" => config.run_budget.max_subagents = Some(0),
        "task" => root.set_task_list(TaskList {
            session_id: root.id.clone(),
            created_at: Utc::now(),
            updated_at: Utc::now(),
            title: "active".into(),
            items: vec![TaskItem::default()],
        }),
        "member" => {
            let mut state = bamboo_domain::AgentRuntimeState::new("run");
            state.round.total_subagents_spawned = 1;
            root.agent_runtime_state = Some(state);
        }
        "no_read" => {
            tools.remove(0);
        }
        "no_chat" => {
            tools.pop();
        }
        "target_required" => {
            tools[1].function.parameters["required"] = serde_json::json!(["target"])
        }
        "wait_only" => {
            tools[1].function.parameters["properties"]["intent"]["enum"] =
                serde_json::json!(["wait"])
        }
        "initial" | "off" | "unadmitted" | "unscoped" | "other_hint" => {}
        case if case.starts_with("read_") => {}
        _ => panic!("unknown fixture"),
    }
    config.persistence = Some(Arc::new(Checkpoint(RootActorRuntimeWrite {
        fence: bamboo_domain::ActorActivationFence {
            schema_version: bamboo_domain::ACTOR_DIRECTORY_SCHEMA_VERSION,
            actor_id: root.id.clone(),
            activation_id: "activation".into(),
            attempt: 1,
            run_id: "run".into(),
            lease_owner: "host".into(),
            lease_epoch: 1,
        },
        created_at: root.created_at,
        conversation_generation: root.conversation_generation_observation(),
    })));
    let InputRequestProjection::Available(batch) = project_input_request_batch(
        &root.id,
        "exec",
        &[BorrowedInputRequestRecord {
            input_id: input.id.as_str(),
            source: &input.source,
            kind: input.kind,
            wrapper: None,
            created_at: input.created_at,
            request: None,
        }],
    ) else {
        panic!("valid input")
    };
    let prepared = PreparedContext {
        messages: std::iter::once(Message::system("system"))
            .chain(root.messages.clone())
            .collect(),
        ..workspace_prepared_context()
    };
    let mut expected = root.clone();
    let mode = CapabilityLoadingMode::StickyFallback;
    let mut llm = mock_llm(vec![LLMChunk::Done]);
    Arc::get_mut(&mut llm).unwrap().loading_mode = mode;
    let baseline = super::super::build_request_envelope_reconciled_for_loading_mode(
        &mut expected,
        &prepared,
        &config,
        &tools,
        &tools,
        "test-model",
        mode,
        None,
        false,
        None,
    );
    let footprint = llm
        .provider_visible_tool_footprint(&baseline.ir, &tools, "test-model", None)
        .await
        .unwrap();
    let usage = super::super::measure_request_usage(&expected, &baseline, &footprint);
    let provider: Arc<dyn LLMProvider> = llm.clone();
    let (events, _rx) = mpsc::channel(16);
    let (result, _) = scope_input_request_data(
        (case != "unscoped").then_some(batch),
        execute_llm_stream(
            &mut root,
            &config,
            &provider,
            &prepared,
            &tools,
            &LlmStreamFrame {
                event_tx: &events,
                cancel_token: &CancellationToken::new(),
                session_id: "ownership",
                model: "test-model",
                provider_name: None,
                provider_type: None,
                reasoning_effort: None,
                output_limit_recovery: None,
                budget: &TokenBudget::with_safety_margin(
                    usage.input_tokens + 128 + reserve,
                    128,
                    Default::default(),
                    0,
                ),
                observation_progress_hint: (case == "other_hint").then_some("progress"),
                prompt_memory_exposure: None,
            },
        ),
    )
    .await;
    result.unwrap();
    assert_eq!(
        llm.ir_call_count.load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert_eq!(root.model_context_state, expected.model_context_state);
    assert_eq!(root.messages, expected.messages);
    let wire = llm.requested_messages.lock().unwrap();
    let mut notes = wire.iter().filter(|row| row.content.contains(marker));
    if let Some(note) = notes.next() {
        assert!(notes.next().is_none());
        if marker == MARKER {
            assert!(note.content.contains("saves time or context"));
            assert!(note.content.contains("If authorized"));
            assert!(note.content.contains("discovery and verification"));
        } else if marker == LOCAL {
            assert!(note.content.contains("Follow user limits and assignments"));
            assert!(note.content.contains("batch parallel Reads locally"));
            assert!(!note.content.contains("/vault/"));
            assert!(!wire.iter().any(|row| row.content.contains(BRANCH)));
        } else {
            for condition in [
                "Follow user limits and assignments. Keep one-batch Reads local.",
                "authorized SubAgent chat within budget",
                "one independent chain you can use without retracing",
                "Reuse a suitable member",
                "Give its entry and exact reply fields",
                "when savings exceed handoff and recheck costs",
            ] {
                assert!(note.content.contains(condition), "{condition}");
            }
            assert!(!note.content.contains("batch parallel Reads locally"));
            assert!(!note.content.contains("start one SubAgent chat"));
            assert!(!note.content.contains("/vault/"));
            assert!(!wire.iter().any(|row| row.content.contains(MARKER)));
        }
        let original = wire
            .iter()
            .position(|row| row.id == input.id.as_str())
            .unwrap();
        assert!(wire[original + 1..]
            .iter()
            .any(|row| row.role == Role::User && row.content.contains(marker)));
        let body = llm.requested_responses_body.lock().unwrap();
        assert_eq!(
            body.as_ref().unwrap()["input"]
                .to_string()
                .matches(marker)
                .count(),
            1
        );
        true
    } else {
        false
    }
}

#[tokio::test]
async fn separate_entries_compare_local_batches_and_delegation_on_each_new_input() {
    let _env = isolate_prompt_safe_env_cache().await;
    for generation in [1, 2, 6] {
        assert!(request("initial", 4096, generation, ENTRIES, BRANCH).await);
        assert!(!request("initial", 0, generation, ENTRIES, BRANCH).await);
    }
    assert!(request("reuse", 4096, 2, ENTRIES, BRANCH).await);
    // The same cost comparison defers to the user's explicit scope. Input
    // words alone neither grant permission nor select a member.
    for direction in [
        "Read these locally. Do not delegate.",
        "Have an explorer independently review the second package.",
    ] {
        let text = format!("{direction}\n{ENTRIES}");
        assert!(request("initial", 4096, 2, &text, BRANCH).await);
        assert!(!request("no_capacity", 4096, 2, &text, BRANCH).await);
    }
    for case in [
        "pending",
        "late_delivery",
        "unfinished",
        "member",
        "next",
        "target_required",
        "wait_only",
        "task",
        "no_read",
        "off",
        "ultra",
        "no_capacity",
        "unscoped",
        "unadmitted",
    ] {
        assert!(!request(case, 4096, 2, ENTRIES, BRANCH).await, "{case}");
    }
    for text in [
        "Same input again",
        "/a/file.rs\n/a/file.rs",
        "/a/file.rs /a/info.toml\n/b/file.rs /b/info.toml",
        "https://a.org/file.rs\nhttps://b.org/file.rs",
    ] {
        assert!(!request("initial", 4096, 2, text, BRANCH).await, "{text}");
        assert!(!request("initial", 4096, 2, text, MARKER).await, "{text}");
    }
}

#[tokio::test]
async fn allocation_follows_current_entry_shape_without_inferring_intent_from_words() {
    let _env = isolate_prompt_safe_env_cache().await;
    // Prior turns in this fixture each had separate entries. New inputs
    // with known files in one batch must not inherit the chain advice.
    let flat = "Trace the imports.\n/vault/a.rs /vault/b.rs\n/vault/c.rs /vault/d.rs";
    for generation in [1, 6] {
        assert!(!request("initial", 4096, generation, flat, BRANCH).await);
        assert_eq!(
            request("initial", 4096, generation, flat, MARKER).await,
            generation == 1
        );
    }
    let separate = "分别检查两个包\n甲 /vault/a.rs\n乙 /vault/b.rs";
    assert!(request("initial", 4096, 6, separate, BRANCH).await);
    assert!(!request("no_chat", 4096, 6, separate, BRANCH).await);
}

#[tokio::test]
async fn consider_recent_local_coverage_without_assuming_the_new_inputs_are_the_same() {
    let _env = isolate_prompt_safe_env_cache().await;
    let next = "Follow imports\n/vault/new/c.rs\n/vault/new/d.rs";
    assert!(request("read_both", 4096, 2, next, LOCAL).await);
    assert!(!request("read_both", 0, 2, next, LOCAL).await);
    assert!(!request("read_both", 4096, 2, "Single /vault/c.rs", LOCAL).await);
    let wider = format!("{next}\n/vault/new/e.rs");
    assert!(request("read_both", 4096, 2, &wider, BRANCH).await);
    for case in ["read_partial", "read_failed", "read_old"] {
        assert!(request(case, 4096, 6, next, BRANCH).await, "{case}");
    }
}

#[tokio::test]
async fn initial_owner_guidance_only_reaches_the_live_request_when_it_fits() {
    let _env = isolate_prompt_safe_env_cache().await;
    assert!(dispatch("initial", 4096).await);
    assert!(!dispatch("initial", 0).await);
}

#[tokio::test]
async fn skip_when_input_or_routes_are_ineligible() {
    let _env = isolate_prompt_safe_env_cache().await;
    for case in [
        "off",
        "ultra",
        "worker",
        "plan_mode",
        "depth",
        "mismatch",
        "prior",
        "next",
        "pending",
        "superseded",
        "foreign",
        "no_capacity",
        "task",
        "member",
        "no_read",
        "no_chat",
        "target_required",
        "wait_only",
        "unadmitted",
        "unscoped",
        "other_hint",
    ] {
        assert!(!dispatch(case, 4096).await, "{case}");
    }
}
