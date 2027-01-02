use super::*;
use crate::runtime::managers::lifecycle::{
    project_input_request_batch, scope_input_request_data, BorrowedInputRequestRecord,
    InputRequestProjection,
};
use bamboo_domain::{CapabilityLoadingMode, RootActorRuntimeWrite, SessionMessageEnvelope};

const MARKER: &str = "let each owner read their inputs first";
const BRANCH: &str = "[Work split]";
const MULTI_ROUND: &str = "last investigation took multiple follow-up rounds";
const ALLOCATION: &str = "Consider the work beyond each entry";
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
        assert!(!serde_json::to_string(session).unwrap().contains(ALLOCATION));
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
            if matches!(
                case,
                "read_parallel" | "read_one_batch" | "read_partial_batch"
            ) {
                for (left, right) in [("c.rs", "d.rs"), ("e.rs", "f.rs")] {
                    let calls = [left, right].map(|name| {
                        ToolCall::function(
                            format!("{i}-{name}"),
                            "Read",
                            serde_json::json!({"file_path":format!("/vault/src/{name}")})
                                .to_string(),
                        )
                    });
                    root.add_message(Message::assistant("", Some(calls.to_vec())));
                    for call in calls {
                        let mut row = Message::tool_result(&call.id, "data");
                        row.metadata = Some(serde_json::json!({"tool_name":"Read","success":true}));
                        if case == "read_partial_batch" && call.id.ends_with("-f.rs") {
                            row.tool_success = Some(false);
                        }
                        root.add_message(row);
                    }
                    if case == "read_one_batch" {
                        break;
                    }
                }
            }
            if matches!(
                case,
                "read_deep"
                    | "read_old"
                    | "read_retry"
                    | "read_mixed"
                    | "read_short"
                    | "read_range"
                    | "read_chat"
            ) {
                for file in ["c.rs", "d.rs"] {
                    let path = if case == "read_retry" { "c.rs" } else { file };
                    let name = match case {
                        "read_mixed" => "Bash",
                        "read_chat" => "SubAgent",
                        _ => "Read",
                    };
                    let id = format!("{i}-{file}");
                    let mut args = serde_json::json!({"file_path":format!("/vault/src/{path}")});
                    if case == "read_range" {
                        args["limit"] = 20.into();
                    }
                    if case == "read_chat" {
                        args = serde_json::json!({"message":"review"});
                    }
                    root.add_message(Message::assistant(
                        "",
                        Some(vec![ToolCall::function(&id, name, args.to_string())]),
                    ));
                    let mut receipt = Message::tool_result(&id, "data");
                    receipt.metadata = Some(serde_json::json!({"tool_name":name,"success":true}));
                    root.add_message(receipt);
                    if case == "read_short" {
                        break;
                    }
                }
            }
        }
        root.add_message(Message::assistant("Complete", None));
    }
    root
}

// Invalid transcripts can independently reset the provider prefix during
// reconciliation. Exercise the eligibility decision before that repair.
fn next_turn(case: &str) -> (Session, PreparedContext) {
    let mut root = previous_turns(case, 6);
    let input = SessionMessageEnvelope::user_input(&root.id, ENTRIES);
    root.add_message(input.to_provider_message().unwrap());
    root.session_inbox_admission_mut().record(input.id, 6);
    let context = PreparedContext {
        messages: root.messages.clone(),
        ..workspace_prepared_context()
    };
    (root, context)
}

#[test]
fn require_a_complete_answer_before_recommending_another_split() {
    use super::super::input_ownership::followup_rounds;
    for case in ["read_deep", "read_parallel"] {
        for (flag, expected) in [
            (serde_json::json!(true), None),
            (serde_json::json!("false"), None),
            (serde_json::json!(false), Some(2)),
        ] {
            let (mut root, mut context) = next_turn(case);
            let index = root.messages.len() - 2;
            root.messages[index].metadata = Some(serde_json::json!({"output_truncated":flag}));
            context.messages.clone_from(&root.messages);
            assert_eq!(followup_rounds(&root, &context, 2), expected, "{case}");
        }
    }
}

#[test]
fn count_verified_followup_rounds_once_per_batch() {
    use super::super::input_ownership::followup_rounds;
    for case in [
        "read_both",
        "read_partial",
        "read_failed",
        "read_compressed",
        "read_mismatch",
        "read_duplicate",
        "read_old",
        "read_deep",
        "read_short",
        "read_retry",
        "read_mixed",
        "read_parallel",
        "read_one_batch",
        "read_partial_batch",
        "read_range",
        "read_chat",
    ] {
        let (root, context) = next_turn(case);
        assert_eq!(
            followup_rounds(&root, &context, 2),
            match case {
                "read_both" => Some(0),
                "read_short" | "read_one_batch" => Some(1),
                "read_deep" | "read_parallel" => Some(2),
                _ => None,
            },
            "{case}"
        );
    }
}

fn last_batch(root: &Session, name: &str) -> usize {
    root.messages
        .iter()
        .rposition(|row| {
            row.tool_calls
                .as_ref()
                .is_some_and(|calls| calls.iter().any(|call| call.id.ends_with(name)))
        })
        .expect("Read batch in the preceding turn")
}

#[test]
fn discard_retracing_and_incomplete_reads_but_keep_full_read_defaults() {
    use super::super::input_ownership::followup_rounds;
    for (path, params, body, expected) in [
        ("c.rs", r#","offset":0"#, "data", Some(2)),
        ("c.rs", r#","offset":null,"limit":null"#, "data", Some(2)),
        ("c.rs", r#","offset":1"#, "data", None),
        ("c.rs", r#","limit":0"#, "data", None),
        ("c.rs", r#","extra":null"#, "data", None),
        ("a.rs ", "", "data", None),
        ("./a.rs", "", "data", None),
        ("/b.rs", "", "data", None),
        ("../a.rs", "", "data", None),
        ("directory/", "", "item", None),
        ("c.rs", "", "[Binary file omitted]", None),
        ("c.rs", "", "data\n[TRUNCATED] Showing lines", None),
        (
            "c.rs",
            "",
            "data\n[... tool output truncated: 900 tokens ...]",
            None,
        ),
    ] {
        let (mut root, mut context) = next_turn("read_deep");
        let batch = last_batch(&root, "-c.rs");
        let call = &mut root.messages[batch].tool_calls.as_mut().unwrap()[0];
        call.function.arguments = format!(r#"{{"file_path":"/vault/src/{path}"{params}}}"#);
        root.messages[batch + 1].content = body.into();
        context.messages.clone_from(&root.messages);
        assert_eq!(
            followup_rounds(&root, &context, 2),
            expected,
            "{path} {params} {body}"
        );
    }
}

#[test]
fn mixing_a_dependency_into_the_entry_batch_invalidates_round_count() {
    use super::super::input_ownership::followup_rounds;
    let (mut root, mut context) = next_turn("read_deep");
    let first_followup = last_batch(&root, "-c.rs");
    let entries = last_batch(&root, "-a.rs");
    let calls = root.messages[entries].tool_calls.as_mut().unwrap();
    let args = serde_json::json!({"file_path":"/vault/src/dependency.rs"});
    calls.push(ToolCall::function("mixed", "Read", args.to_string()));
    let mut result = Message::tool_result("mixed", "data");
    result.metadata = Some(serde_json::json!({"tool_name":"Read","success":true}));
    root.messages.insert(first_followup, result);
    context.messages.clone_from(&root.messages);
    assert_eq!(followup_rounds(&root, &context, 2), None);
}

#[test]
fn gaps_in_either_projection_or_admissions_erase_the_serial_estimate() {
    use super::super::input_ownership::followup_rounds;
    let (mut root, mut context) = next_turn("read_deep");
    assert_eq!(followup_rounds(&root, &context, 2), Some(2));
    assert_eq!(followup_rounds(&root, &context, 3), None);
    context.messages.remove(last_batch(&root, "-d.rs") + 1);
    assert_eq!(followup_rounds(&root, &context, 2), None);
    context.messages.clone_from(&root.messages);
    let previous = root
        .messages
        .iter()
        .rev()
        .filter(|m| bamboo_domain::is_new_user_request(m))
        .nth(1)
        .unwrap()
        .id
        .clone();
    let current = root.messages.last().unwrap().id.clone();
    let skipped = SessionMessageEnvelope::user_input(&root.id, "deferred");
    let cursor = root.session_inbox_admission_mut();
    let prev_id = cursor.receipt_for(&previous).unwrap().id;
    let curr_id = cursor.receipt_for(&current).unwrap().id;
    *cursor = Default::default();
    cursor.record(prev_id, 5);
    cursor.record(skipped.id, 6);
    cursor.record(curr_id, 7);
    assert_eq!(followup_rounds(&root, &context, 2), None);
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
    if marker == RECHECK {
        add_investigation(&mut root, &mut config, case);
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
        "archived" => {
            // Legacy summaries have no exact-history source. Exercise a real
            // summary session without disabling the retrieval-window guard.
            config.context_management.strategy = bamboo_config::ContextManagementStrategy::Summary;
            root.conversation_summary = Some(ConversationSummary::new("old context", 2, 100))
        }
        "archived_other" | "archived_current" | "archived_previous" => {}
        "no_capacity" => config.run_budget.max_subagents = Some(0),
        "one_call_batch" => config.max_tool_calls_per_round = 1,
        "low_calls" => config.run_budget.max_tool_calls = Some(2),
        "low_rounds" => config.run_budget.max_rounds = Some(2),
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
        _ if marker == RECHECK => {}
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
        compressed_message_ids: match case {
            "archived_current" => vec![root.messages.last().unwrap().id.clone()],
            "archived_previous" => vec![root.messages[root.messages.len() - 2].id.clone()],
            "archived_other" => vec!["another-id".into()],
            _ => vec![],
        },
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
    if !prepared.compressed_message_ids.is_empty() {
        // These archive markers belong to the prepared view. Start from an
        // already reconciled prefix, as a first checkpoint would rebuild the
        // view from the fixture's intentionally uncompressed source messages.
        root.model_context_state
            .clone_from(&expected.model_context_state);
    }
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
                observation_progress_hint: (case == "other_hint").then_some("progress"),
                ..LlmStreamFrame::test(
                    &events,
                    &CancellationToken::new(),
                    "ownership",
                    &TokenBudget::with_safety_margin(
                        usage.input_tokens + 128 + reserve,
                        128,
                        Default::default(),
                        0,
                    ),
                )
            },
        ),
    )
    .await;
    result.unwrap();
    assert_eq!(
        llm.ir_call_count.load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert_eq!(
        root.model_context_state, expected.model_context_state,
        "{case}"
    );
    assert_eq!(root.messages, expected.messages);
    let wire = llm.requested_messages.lock().unwrap();
    let mut notes = wire.iter().filter(|row| row.content.contains(marker));
    if let Some(note) = notes.next() {
        assert!(notes.next().is_none());
        if marker == RECHECK {
            assert!(note.content.contains("authorized SubAgent chat"));
            assert!(note.content.contains("within budget"));
            assert!(!note.content.contains("/vault"));
        } else if marker == MARKER {
            assert!(note.content.contains("saves time or context"));
            assert!(note.content.contains("If authorized"));
            assert!(note.content.contains("discovery and verification"));
        } else {
            for phrase in [
                "Follow user limits and assignments",
                "within budget",
                "Ask for a brief answer with key evidence.",
            ] {
                assert!(note.content.contains(phrase), "{phrase}");
            }
            if marker == ALLOCATION {
                assert!(note.content.contains("For independent investigations"));
                assert!(note.content.contains("authorized SubAgent chat"));
                assert!(note.content.contains("Keep simple lookups local"));
                assert!(!note.content.contains("Batch independent Reads locally"));
                assert!(!wire.iter().any(|row| row.content.contains(BRANCH)));
            } else {
                assert!(note.content.contains(BRANCH));
                assert!(note.content.contains(MULTI_ROUND));
                assert!(note.content.contains("authorized SubAgent chat"));
                assert!(note.content.contains("Pass scope and entry."));
                assert!(note.content.contains("Reuse a suitable member"));
                assert!(note.content.contains("Check gaps or conflicts"));
                assert!(!wire.iter().any(|row| row.content.contains(ALLOCATION)));
            }
            assert!(!note.content.contains("exact reply fields"));
            assert!(!note.content.contains("only those fields"));
            assert!(!note.content.contains("delegate one now"));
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
async fn separate_entries_distinguish_investigations_from_simple_lookups() {
    let _env = isolate_prompt_safe_env_cache().await;
    for generation in [1, 2, 6] {
        assert!(request("initial", 4096, generation, ENTRIES, ALLOCATION).await);
        assert!(!request("initial", 0, generation, ENTRIES, ALLOCATION).await);
    }
    assert!(request("reuse", 4096, 2, ENTRIES, ALLOCATION).await);
    // The same allocation advice defers to the user's explicit scope. Input
    // words alone neither grant permission nor select a member.
    for direction in [
        "Read these locally. Do not delegate.",
        "Have an explorer independently review the second package.",
    ] {
        let text = format!("{direction}\n{ENTRIES}");
        assert!(request("initial", 4096, 2, &text, ALLOCATION).await);
        assert!(!request("no_capacity", 4096, 2, &text, ALLOCATION).await);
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
        assert!(!request(case, 4096, 2, ENTRIES, ALLOCATION).await, "{case}");
    }
    for text in [
        "Same input again",
        "/a/file.rs\n/a/file.rs",
        "/a/file.rs /a/info.toml\n/b/file.rs /b/info.toml",
        "https://a.org/file.rs\nhttps://b.org/file.rs",
    ] {
        assert!(
            !request("initial", 4096, 2, text, ALLOCATION).await,
            "{text}"
        );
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
        assert!(!request("initial", 4096, generation, flat, ALLOCATION).await);
        assert_eq!(
            request("initial", 4096, generation, flat, MARKER).await,
            generation == 1
        );
    }
    let separate = "分别检查两个包\n甲 /vault/a.rs\n乙 /vault/b.rs";
    assert!(request("initial", 4096, 6, separate, ALLOCATION).await);
    assert!(!request("no_chat", 4096, 6, separate, ALLOCATION).await);
}

#[tokio::test]
async fn visible_new_work_can_use_a_team_after_unrelated_archives() {
    let _env = isolate_prompt_safe_env_cache().await;
    for case in ["archived", "archived_other"] {
        assert!(request(case, 4096, 6, ENTRIES, ALLOCATION).await, "{case}");
        assert!(!request(case, 4096, 1, ENTRIES, ALLOCATION).await, "{case}");
    }
    for case in ["archived_current", "archived_previous"] {
        assert!(!request(case, 4096, 6, ENTRIES, ALLOCATION).await, "{case}");
    }
    for list in [
        "- Check billing\n- Trace startup",
        "1. 核对上游接口\n2. 检查回归测试",
    ] {
        assert!(request("initial", 4096, 6, list, MARKER).await);
        assert!(!request("initial", 4096, 6, list, ALLOCATION).await);
        assert!(!request("initial", 4096, 6, list, BRANCH).await);
        assert!(!request("no_capacity", 4096, 6, list, MARKER).await);
    }
    for text in ["- single", "- Same\n- Same", "```\n- a\n- b\n```"] {
        assert!(!request("initial", 4096, 6, text, MARKER).await);
    }
}

#[tokio::test]
async fn consider_recent_local_coverage_without_assuming_the_new_inputs_are_the_same() {
    let _env = isolate_prompt_safe_env_cache().await;
    let next = "Follow imports\n/vault/new/c.rs\n/vault/new/d.rs";
    assert!(request("read_both", 4096, 2, next, ALLOCATION).await);
    for case in ["read_deep", "read_parallel"] {
        assert!(request(case, 4096, 6, next, MULTI_ROUND).await);
        assert!(!request(case, 0, 6, next, MULTI_ROUND).await);
    }
    assert!(!request("read_deep", 4096, 6, next, ALLOCATION).await);
    for case in [
        "read_retry",
        "read_mixed",
        "read_short",
        "read_one_batch",
        "read_partial_batch",
        "read_range",
        "read_chat",
    ] {
        assert!(request(case, 4096, 2, next, ALLOCATION).await, "{case}");
    }
    for case in ["low_calls", "low_rounds", "one_call_batch"] {
        assert!(!request(case, 4096, 1, next, ALLOCATION).await);
    }
    assert!(!request("read_both", 0, 2, next, ALLOCATION).await);
    assert!(!request("read_both", 4096, 2, "Single /vault/c.rs", ALLOCATION).await);
    let wider = format!("{next}\n/vault/new/e.rs");
    assert!(request("read_deep", 4096, 2, &wider, ALLOCATION).await);
    for case in ["read_partial", "read_failed", "read_old"] {
        assert!(request(case, 4096, 6, next, ALLOCATION).await, "{case}");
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

const RECHECK: &str = "If independent checks remain";

fn add_investigation(root: &mut Session, config: &mut crate::config::AgentLoopConfig, case: &str) {
    let rounds = match case {
        "early" => 2,
        "late" => 4,
        _ => 3,
    };
    config.tool_projection_usage = (rounds, rounds);
    for i in 0..rounds {
        let id = format!("call-{i}");
        let name = match (case, i) {
            ("assigned", 0) => "SubAgent",
            ("mixed", 0) => "Read",
            _ => "exec_command",
        };
        let path = if case == "repeats" { 0 } else { i };
        let args = if name == "Read" {
            serde_json::json!({"file_path":"/vault/input.txt"})
        } else {
            serde_json::json!({"cmd":format!("cat /vault/{path}")})
        };
        let mut batch = vec![ToolCall::function(&id, name, args.to_string())];
        let partial = i == 0 && matches!(case, "partial" | "wrong_receipt");
        if partial {
            config.tool_projection_usage.1 += 1;
            batch.push(ToolCall::function(
                "missing",
                "Read",
                r#"{"file_path":"missing.txt"}"#,
            ));
        }
        root.add_message(Message::assistant("", Some(batch)));
        let mut result = Message::tool_result(&id, "ok");
        result.metadata = Some(serde_json::json!({"tool_name":name,"success":true}));
        if i == 1 {
            match case {
                "failure" => result.tool_success = Some(false),
                "gap" => result.tool_call_id = None,
                _ => {}
            }
        }
        root.add_message(result);
        if partial {
            let mut error = Message::tool_result_with_status("missing", "not found", false);
            let tool = if case == "wrong_receipt" {
                "SubAgent"
            } else {
                "Read"
            };
            error.metadata = Some(serde_json::json!({"tool_name":tool,"success":false}));
            root.add_message(error);
        }
    }
    match case {
        "no_room" => config.run_budget.max_tool_calls = Some(4),
        "no_time" => config.run_budget.max_rounds = Some(5),
        "last_spawn" => config.run_budget.max_subagents = Some(1),
        "no_spawn" => config.run_budget.max_subagents = Some(0),
        _ => {}
    }
}

#[tokio::test]
async fn reconsider_only_a_live_solo_investigation_with_room_to_delegate() {
    for case in ["mixed", "shell", "ultra", "partial"] {
        assert!(
            request(case, 512, 1, "Investigate.", RECHECK).await,
            "{case}"
        );
    }
    assert!(!request("shell", 0, 1, "Investigate.", RECHECK).await);
    for case in [
        "early",
        "late",
        "off",
        "assigned",
        "wrong_receipt",
        "member",
        "reuse",
        "repeats",
        "failure",
        "no_room",
        "no_time",
        "last_spawn",
        "no_spawn",
        "other_hint",
        "no_chat",
        "target_required",
        "worker",
        "depth",
        "wait_only",
        "pending",
        "unadmitted",
        "plan_mode",
        "task",
        "unscoped",
    ] {
        assert!(
            !request(case, 512, 1, "Investigate.", RECHECK).await,
            "{case}"
        );
    }
}

// Provider preflight repairs orphaned calls independently. Check the original
// gap before that repair can legitimately reset the transcript prefix.
#[test]
fn missing_receipt_cannot_count_as_investigation() {
    let mut root = previous_turns("gap", 1);
    add_investigation(&mut root, &mut test_config("system"), "gap");
    assert!(!super::super::investigation::local_progress(
        &root.messages,
        3
    ));
}
