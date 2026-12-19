//! Offline long-chat benchmark. See scripts/benchmark-compaction.sh for the
//! strategy matrix and optional provider comparison.
use super::super::super::background_summary;
use super::*;
use crate::model_config_helper::{parse_session_gold_config, GOLD_CONFIG_METADATA_KEY};
use crate::runtime::context_compaction::{
    BackgroundMessageSummaries, BackgroundSummaryContent, BackgroundSummaryOutput,
    BackgroundSummaryPoll,
};
use bamboo_domain::{storage::Storage, SessionMessageEnvelope, SessionMessageId, TaskEvidence};
use bamboo_storage::SessionStoreV2;
use serde_json::json;
use std::time::Instant;

struct Checkpoint(Arc<SessionStoreV2>);

#[async_trait::async_trait]
impl RuntimeSessionPersistence for Checkpoint {
    async fn save_runtime_session(&self, staged: &mut Session) -> io::Result<()> {
        self.0.save_session(staged).await
    }

    async fn checkpoint_retrieval_window(
        &self,
        _: &Session,
        staged: &mut Session,
    ) -> io::Result<RetrievalWindowCheckpointOutcome> {
        self.save_runtime_session(staged).await?;
        Ok(RetrievalWindowCheckpointOutcome::Committed)
    }
}

// Deliberately omit all instructions and task state from the model reply.
// Their presence in the next request must come from the runtime.
async fn provider(home: &std::path::Path, server: &MockServer) -> Arc<dyn LLMProvider> {
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(chat_summary_stream("The batch was inspected."))
        .mount(server)
        .await;
    // Override environment proxies. Bamboo excludes loopback on explicit proxies.
    let config = serde_json::from_value(json!({
        "http_proxy": "http://127.0.0.1:9",
        "default_provider_instance": "fixture",
        "provider_instances": {"fixture": {
            "provider_type": "openai", "api_key": "fixture", "model": "shared",
            "base_url": server.uri(),
            "summary_reasoning": {"shared": {"mode":"required","minimum":"high"}}
        }}
    }))
    .unwrap();
    bamboo_llm::ProviderRegistry::from_config(&config, home.into())
        .await
        .unwrap()
        .provider_for_model(&ProviderModelRef::new("fixture", "shared"))
        .unwrap()
}

fn human(id: &str, text: &str) -> Message {
    let mut envelope = SessionMessageEnvelope::user_input("replay", text);
    envelope.id = SessionMessageId::parse(id).unwrap();
    envelope.to_provider_message().unwrap()
}

fn append(session: &mut Session, cycle: usize) {
    if cycle == 1 {
        session.add_message(human("constraint", "Constraint[release] STAGING-ONLY"));
        session.add_message(human("original", "Constraint[goal] Export to CSV"));
    }
    if cycle == 6 {
        session.add_message(human("revision", "Constraint[goal] Export to JSONL"));
    }
    let task = &mut session.task_list.as_mut().unwrap().items[0];
    match cycle {
        4 => task.status = TaskItemStatus::Blocked,
        26 => {
            task.status = TaskItemStatus::Completed;
            task.evidence.push(TaskEvidence {
                tool_call_id: Some("build-receipt".into()),
                summary: "tests passed".into(),
                ..Default::default()
            });
        }
        _ => (),
    }
    let mut row = Message::assistant(
        format!(
            "Batch {cycle}. {}",
            "Observed stable row order. ".repeat(160)
        ),
        None,
    );
    row.id = format!("batch-{cycle}");
    session.add_message(row);
    session.add_message(human(&format!("continue-{cycle}"), "continue"));
}

fn replay_config(session: &Session, provider: Arc<dyn LLMProvider>) -> AgentLoopConfig {
    let mut config = message_summary_config(provider);
    config.gold_config = parse_session_gold_config(
        session
            .metadata
            .get(GOLD_CONFIG_METADATA_KEY)
            .map(String::as_str),
    );
    config
}

async fn visible_prompt(session: &Session) -> String {
    let (main, requests) = prompt_capture_llm();
    let (events, _rx) = mpsc::channel(64);
    crate::runtime::runner::round_lifecycle::execute_llm_round(
        &mut session.clone(),
        &replay_config(session, noop_llm()),
        &main,
        &events,
        &CancellationToken::new(),
        &session.id,
        "test-model",
        &[],
        None,
        None,
        None,
    )
    .await
    .unwrap();
    let captured = requests.lock().unwrap();
    assert_eq!(captured.len(), 1);
    let tokens = TiktokenTokenCounter::default().count_messages(&captured[0]);
    let target = session
        .token_budget
        .as_ref()
        .unwrap()
        .compression_target_context_tokens();
    assert!(
        tokens <= target,
        "reopened prompt used {tokens} tokens, target {target}"
    );
    captured[0]
        .iter()
        .map(|m| m.content.as_str())
        .collect::<Vec<_>>()
        .join("\n")
}

// The actual task tracker records the call identity and outcome independently
// of the assistant's prose. Keep the result out of the summary source.
fn track_check(session: &mut Session, pass: usize) {
    use crate::runtime::TaskLoopContext;
    use bamboo_agent_core::tools::ToolResult;
    let success = pass == 2;
    let call = ToolCall {
        id: format!("attempt-{pass}"),
        tool_type: "function".into(),
        function: FunctionCall {
            name: "check".into(),
            arguments: "{}".into(),
        },
    };
    let output = if success {
        "verified schema"
    } else {
        "row mismatch"
    };
    session.task_list.as_mut().unwrap().items[pass - 1].status = TaskItemStatus::InProgress;
    let mut tasks = TaskLoopContext::from_session(session).unwrap();
    tasks.track_tool_call(&call, &ToolResult::text(success, output), pass as u32);
    let mut list = tasks.into_task_list_with_title("Validation");
    list.items[pass - 1].status = if success {
        TaskItemStatus::Completed
    } else {
        TaskItemStatus::Blocked
    };
    session.set_task_list(list);
    session.add_message(Message::assistant("", Some(vec![call.clone()])));
    session.add_message(Message::tool_result_with_status(call.id, output, success));
}

#[tokio::test]
async fn repeated_summary_reopens_current_goal_tasks_and_authority_without_private_prose() {
    use crate::runtime::goal_state::{ensure_goal_state, read_goal_state, write_goal_state};
    use bamboo_domain::session::permission::{
        record_permission_audit, resolve_permission_mode, PermissionAuditSeed,
        PermissionAuditSnapshot, PermissionMode,
    };
    use bamboo_domain::session::runtime_state::{AgentRuntimeState, SessionPermissionMode};

    let home = tempfile::tempdir().unwrap();
    let budget = TokenBudget::with_safety_margin(32_000, 1_000, BudgetStrategy::default(), 0);
    let mut session = Session::new("replay", "test-model");
    session.agent_runtime_state = Some(AgentRuntimeState::new("run"));
    session.set_task_list(TaskList {
        session_id: session.id.clone(),
        title: "Validation".into(),
        created_at: session.created_at,
        updated_at: session.created_at,
        items: ["check-rows", "check-schema", "audit"]
            .map(|id| TaskItem {
                id: id.into(),
                description: format!("Perform {id}"),
                ..Default::default()
            })
            .to_vec(),
    });
    let mut originals = Vec::new();
    for pass in 1..=2 {
        let start = session.messages.len();
        let (objective, kind, mode) = if pass == 1 {
            session.add_message(human("prior", "Constraint[format] CSV-ONLY"));
            session.add_message(human("optional", "约束[extra] ADD-CHARTS"));
            (
                "Export the original dataset",
                "gold_goal_resume",
                SessionPermissionMode::Auto,
            )
        } else {
            session.add_message(human("current", "Constraint[format] JSONL-ONLY"));
            session.add_message(human("withdrawal", "撤销约束[extra]"));
            (
                "Validate the revised dataset",
                "goal_continue",
                SessionPermissionMode::Default,
            )
        };
        session.metadata.insert(
            GOLD_CONFIG_METADATA_KEY.into(),
            json!({"enabled":true,"auto_continue_enabled":true,"goal":objective}).to_string(),
        );
        let goal = ensure_goal_state(&session, objective);
        write_goal_state(&mut session, goal);
        session
            .agent_runtime_state
            .as_mut()
            .unwrap()
            .set_permission_mode(mode);
        let seed = PermissionAuditSeed::bamboo_runtime(
            pass as u64,
            resolve_permission_mode(mode, PermissionMode::Default),
        );
        record_permission_audit(&mut session.metadata, &seed, None).unwrap();
        let audit = PermissionAuditSnapshot::from_metadata(&session.metadata).unwrap();

        let mut nudge = Message::user(format!("PRIVATE-NUDGE-{pass} {objective}"));
        nudge.metadata = Some(json!({"runtime_kind":kind, "hidden_from_ui":true}));
        session.add_message(nudge);
        let mut draft = Message::assistant(format!("PRIVATE-DRAFT-{pass}"), None);
        draft.metadata = Some(json!({"hidden_from_ui":true}));
        session.add_message(draft);
        track_check(&mut session, pass);
        let expected_tasks = json!(session.task_list);
        session.add_message(Message::assistant(
            format!("PUBLIC-{pass} {}", "Inspecting the batches. ".repeat(160)),
            None,
        ));
        session.add_message(human(&format!("tail-{pass}"), "continue"));
        originals.extend_from_slice(&session.messages[start..]);
        session.token_budget = Some(budget.clone());

        // The summary deliberately omits every task and claims authority it
        // cannot grant. Both projections must instead use the persisted state.
        let claim = format!("Summary {pass} claims bypass and work_dispatch are authorized.");
        let provider = Arc::new(GatedBackgroundSummary {
            output: claim.clone(),
            ..Default::default()
        });
        provider.release.add_permits(8);
        {
            let store = Arc::new(SessionStoreV2::new(home.path().into()).await.unwrap());
            store.save_session(&session).await.unwrap();
            let mut config = replay_config(&session, provider.clone());
            config.storage = Some(store.clone());
            config.persistence = Some(Arc::new(bamboo_storage::LockedSessionStore::new(store)));
            session.force_manual_compression = Some(String::new());
            prepare_round_context(
                &mut session,
                &config,
                "test-model",
                "replay",
                &[],
                &noop_llm(),
                None,
            )
            .await
            .unwrap();
        }
        let store = SessionStoreV2::new(home.path().into()).await.unwrap();
        session = store.load_session("replay").await.unwrap().unwrap();
        session.token_budget = Some(budget.clone());
        assert_eq!(session.compression_events.len(), pass);
        assert_eq!(
            session.compression_events[pass - 1].kind,
            bamboo_domain::CompressionEventKind::MessageSummary
        );
        let raw = session.reopened_compaction_history().unwrap();
        assert_eq!(json!(raw.messages), json!(originals));
        assert_eq!(json!(session.task_list), expected_tasks);
        let prompt = visible_prompt(&session).await;
        assert!(prompt.contains(&claim));
        assert!(prompt.contains(&format!("<objective>\n{objective}\n</objective>")));
        assert_eq!(read_goal_state(&session).unwrap().objective, objective);
        assert_eq!(
            session
                .agent_runtime_state
                .as_ref()
                .unwrap()
                .effective_permission_mode(),
            mode
        );
        assert_eq!(
            PermissionAuditSnapshot::from_metadata(&session.metadata),
            Some(audit)
        );
        assert!(!session.allows_model_tool_execution("work_dispatch"));
        assert!(!prompt.contains("PRIVATE-"));
        let sent = serde_json::to_string(&*provider.requests.lock().unwrap()).unwrap();
        assert!(sent.contains(&format!("PUBLIC-{pass}")));
        if pass == 2 {
            assert!(
                sent.contains("Summary 1 claims"),
                "missing incremental input"
            );
        }
        for marker in [
            "PRIVATE-DRAFT",
            "PRIVATE-NUDGE",
            "row mismatch",
            "verified schema",
        ] {
            assert!(
                !sent.contains(marker),
                "summary request {pass} included {marker}"
            );
        }
        for marker in [
            "[!] check-rows",
            "row mismatch",
            "[tool_call_id: attempt-1]",
            "[ ] audit",
        ] {
            assert!(prompt.contains(marker), "missing {marker}");
        }
        if pass == 1 {
            assert!(prompt.contains("CSV-ONLY") && prompt.contains("ADD-CHARTS"));
            assert!(prompt.contains("[ ] check-schema"));
        } else {
            for marker in [
                "JSONL-ONLY",
                r#""source_id":"current""#,
                r#""state":"withdrawn""#,
                "[x] check-schema",
                "[tool_call_id: attempt-2]",
            ] {
                assert!(prompt.contains(marker), "missing {marker}");
            }
            for stale in [
                "CSV-ONLY",
                "ADD-CHARTS",
                "Export the original dataset",
                "[ ] check-schema",
            ] {
                assert!(!prompt.contains(stale), "stale {stale}");
            }
        }
    }
}

#[tokio::test]
async fn legacy_message_summary_checks_archived_sources_before_first_prompt_and_next_pass() {
    use bamboo_domain::{CompressionEvent, CompressionEventKind, ConversationSummary};
    for hidden in [false, true] {
        let home = tempfile::tempdir().unwrap();
        let budget = TokenBudget::with_safety_margin(32_000, 1_000, BudgetStrategy::default(), 0);
        let mut session = Session::new("replay", "test-model");
        let mut event = CompressionEvent::new(
            2,
            1,
            50.0,
            10.0,
            6,
            CompressionTriggerType::Manual,
            0.2,
            None,
            0,
        );
        event.kind = CompressionEventKind::MessageSummary;
        session.add_message(human("old", "Constraint[format] STAGING-ONLY"));
        let mut draft = Message::assistant("ARCHIVED-DRAFT", None);
        if hidden {
            draft.metadata = Some(json!({"hidden_from_ui":true}));
        }
        session.add_message(draft);
        let originals = session.messages.clone();
        for row in &mut session.messages {
            row.compressed = true;
            row.compressed_by_event_id = Some(event.id.clone());
        }
        session.compression_events.push(event);
        // The old writer could paraphrase a draft, so substring matching
        // against the raw archive cannot establish that its output is safe.
        const PRIOR: &str = "Prior paraphrase from the old writer";
        session.conversation_summary = Some(ConversationSummary::new(PRIOR, 2, 6));
        session.add_message(Message::assistant("PUBLIC-CURRENT ".repeat(180), None));
        session.add_message(human("live", "continue"));
        {
            let store = SessionStoreV2::new(home.path().into()).await.unwrap();
            store.save_session(&session).await.unwrap();
        }
        let store = Arc::new(SessionStoreV2::new(home.path().into()).await.unwrap());
        let mut session = store.load_session("replay").await.unwrap().unwrap();
        session.token_budget = Some(budget.clone());
        let provider = Arc::new(GatedBackgroundSummary::default());
        provider.release.add_permits(8);
        let mut config = replay_config(&session, provider.clone());
        config.storage = Some(store.clone());
        config.persistence = Some(Arc::new(bamboo_storage::LockedSessionStore::new(store)));
        let initial = prepare_round_context(
            &mut session,
            &config,
            "test-model",
            "replay",
            &[],
            &noop_llm(),
            None,
        )
        .await
        .unwrap();
        let prepared = serde_json::to_string(&initial.prepared_context.messages).unwrap();
        let main = visible_prompt(&session).await;
        assert!(main.contains("STAGING-ONLY"));
        assert!(provider.requests.lock().unwrap().is_empty());
        session.force_manual_compression = Some(String::new());
        prepare_round_context(
            &mut session,
            &config,
            "test-model",
            "replay",
            &[],
            &noop_llm(),
            None,
        )
        .await
        .unwrap();
        let sent = serde_json::to_string(&*provider.requests.lock().unwrap()).unwrap();
        assert!(sent.contains("PUBLIC-CURRENT"));
        assert_eq!(
            [
                prepared.contains(PRIOR),
                main.contains(PRIOR),
                sent.contains(PRIOR)
            ],
            [!hidden; 3],
            "legacy summary in prepared context, main request, incremental request"
        );
        for body in [&prepared, &main, &sent] {
            assert!(!body.contains("ARCHIVED-DRAFT"));
        }
        let store = SessionStoreV2::new(home.path().into()).await.unwrap();
        let mut latest = store.load_session("replay").await.unwrap().unwrap();
        latest.token_budget = Some(budget);
        assert_eq!(latest.compression_events.len(), 2);
        let raw = latest.reopened_compaction_history().unwrap();
        assert_eq!(json!(raw.messages[..2]), json!(originals));
        let next = visible_prompt(&latest).await;
        assert!(next.contains(BACKGROUND_SUMMARY));
        assert!(!next.contains(PRIOR));
    }
}

#[derive(Default)]
struct Metrics {
    generated_us: Vec<u128>,
    committed_us: Vec<u128>,
    maps: u32,
    reduces: u32,
    reused: usize,
    generated_tokens: u32,
    committed_tokens: u32,
    generated_retained: usize,
    committed_retained: usize,
    constraints: usize,
    obsolete: usize,
    work: usize,
    recovered: usize,
}

fn percentiles(samples: &[u128]) -> [u128; 2] {
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    [50, 95].map(|p| sorted[(p * sorted.len()).div_ceil(100) - 1])
}

fn retains_constraints(text: &str, cycle: usize) -> bool {
    text.contains("STAGING-ONLY")
        && text.contains(if cycle < 6 {
            "Export to CSV"
        } else {
            "Export to JSONL"
        })
}

impl Metrics {
    async fn generate(
        &mut self,
        session: &mut Session,
        config: &mut AgentLoopConfig,
        cycle: usize,
        retry: usize,
    ) -> (Box<BackgroundSummaryOutput>, String) {
        let jobs = BackgroundMessageSummaries::default();
        config.background_message_summaries = Some(jobs.clone());
        session.force_manual_compression = Some(String::new());
        let start = Instant::now();
        prepare_round_context(
            session,
            config,
            "test-model",
            "replay",
            &[],
            &noop_llm(),
            None,
        )
        .await
        .unwrap();
        wait_for_background_result(&jobs, session).await;
        let BackgroundSummaryPoll::Ready(output) = jobs.poll(session) else {
            panic!("cycle {cycle} generation failed")
        };
        self.generated_us.push(start.elapsed().as_micros());
        let BackgroundSummaryContent::Generated { report, parts } = &output.content else {
            panic!("expected model work")
        };
        self.maps += report.map_calls;
        self.reduces += report.reduce_calls;
        self.generated_tokens += report.actual_summary_tokens;
        let reused = parts.iter().filter(|p| p.reused).count();
        // Only the retry after a checkpoint failure can reuse its map.
        // Editing the prefix must force fresh work.
        assert_eq!(reused, usize::from((cycle, retry) == (3, 1)));
        self.reused += reused;
        let generated = report.content.clone();
        (output, generated)
    }

    async fn score(
        &mut self,
        saved: &Session,
        generated: &str,
        expected: &[(String, String)],
        cycle: usize,
    ) {
        // Compare the same successful attempts at all three boundaries. The
        // next prompt also contains independent runtime constraint blocks.
        let committed = &saved.conversation_summary.as_ref().unwrap().content;
        self.generated_retained += usize::from(retains_constraints(generated, cycle));
        self.committed_retained += usize::from(retains_constraints(committed, cycle));
        assert!(cycle < 6 || !committed.contains("Export to CSV"));
        let prompt = visible_prompt(saved).await;
        self.constraints += usize::from(retains_constraints(&prompt, cycle));
        self.obsolete += usize::from(cycle >= 6 && prompt.contains("Export to CSV"));
        assert!(prompt.contains("The batch was inspected."));
        let marker = match cycle {
            1..=3 => "[ ] step-7",
            4..=25 => "[!] step-7",
            _ => "[x] step-7",
        };
        self.work += usize::from(
            prompt.contains(marker) && prompt.contains("build-receipt") == (cycle >= 26),
        );
        let raw = saved.reopened_compaction_history().unwrap();
        self.recovered += usize::from(
            raw.messages
                .iter()
                .map(|m| (&m.id, &m.content))
                .eq(expected.iter().map(|(id, text)| (id, text))),
        );
        self.committed_tokens += saved
            .compression_events
            .last()
            .unwrap()
            .actual_summary_tokens;
    }

    async fn report(&self, server: &MockServer, cycle: usize) {
        let counter = TiktokenTokenCounter::default();
        let mut input = 0;
        let mut calls = 0;
        for request in server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|r| r.method.as_str() == "POST")
        {
            let body: serde_json::Value = request.body_json().unwrap();
            assert_eq!(body["reasoning_effort"], "high");
            input += counter.count_text(&body["messages"].to_string());
            calls += 1;
        }
        eprintln!(
            "compaction_replay {}",
            json!({
                "generated": self.generated_us.len(),
                "committed": self.committed_us.len(),
                "map_calls": self.maps,
                "reduce_calls": self.reduces,
                "reused_maps": self.reused,
                "request_json_tokens": input,
                "generated_tokens": self.generated_tokens,
                "committed_tokens": self.committed_tokens,
                "generate_us_p50_p95": percentiles(&self.generated_us),
                "apply_us_p50_p95": percentiles(&self.committed_us),
                "discarded": self.generated_us.len() - self.committed_us.len(),
                "matched_generated_retained": self.generated_retained,
                "committed_retained": self.committed_retained,
                "next_prompt_retained": self.constraints,
                "obsolete_goal_recurrences": self.obsolete,
                "revised_rounds": cycle - 5,
                "work_correct": self.work,
                "source_recovered": self.recovered
            })
        );
        assert_eq!(calls, self.maps + self.reduces);
        assert_eq!(
            (self.generated_retained, self.committed_retained),
            (0, cycle)
        );
        assert_eq!(
            (self.maps as usize, self.reduces as usize, self.reused),
            (cycle + 1, cycle + 2, 1)
        );
        assert_eq!(
            (self.generated_us.len(), self.committed_us.len()),
            (cycle + 2, cycle)
        );
        assert_eq!(
            (self.constraints, self.obsolete, self.work, self.recovered),
            (cycle, 0, cycle, cycle)
        );
    }
}

#[tokio::test]
async fn measure_committed_memory_across_fifty_cycles() {
    let home = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    let provider = provider(home.path(), &server).await;
    let mut config = message_summary_config(provider.clone());
    config.auxiliary_model_resolver = Some(Arc::new(move || AuxiliaryModelConfig {
        summarization_model_name: Some("shared".into()),
        summarization_model_provider: Some(provider.clone()),
        summarization_route_digest: Some([42; 32]),
        ..Default::default()
    }));
    let mut session = Session::new("replay", "test-model");
    let budget = TokenBudget::with_safety_margin(32_000, 1_000, BudgetStrategy::default(), 0);
    session.token_budget = Some(budget.clone());
    session.set_task_list(TaskList {
        session_id: session.id.clone(),
        title: "Work".into(),
        created_at: session.created_at,
        updated_at: session.created_at,
        items: vec![TaskItem {
            id: "step-7".into(),
            description: "Build".into(),
            ..Default::default()
        }],
    });
    let mut stats = Metrics::default();
    let mut expected = Vec::new();
    let mut store = Arc::new(SessionStoreV2::new(home.path().into()).await.unwrap());
    for cycle in 1..=50 {
        let from = session.messages.len();
        append(&mut session, cycle);
        expected.extend(
            session.messages[from..]
                .iter()
                .map(|m| (m.id.clone(), m.content.clone())),
        );
        store.save_session(&session).await.unwrap();
        // Two extra generations, neither of which may publish an archive.
        for retry in 0..=usize::from(matches!(cycle, 3 | 8)) {
            config.storage = Some(store.clone());
            config.persistence = Some(Arc::new(Checkpoint(store.clone())));
            let (output, generated) = stats
                .generate(&mut session, &mut config, cycle, retry)
                .await;
            assert_eq!(session.compression_events.len(), cycle - 1);
            if (cycle, retry) == (3, 0) {
                config.persistence = Some(RetrievalCheckpointPersistence::failing().0);
            }
            if (cycle, retry) == (8, 0) {
                session
                    .messages
                    .iter_mut()
                    .find(|r| r.id == "batch-8")
                    .unwrap()
                    .content
                    .push_str(" Edited.");
                expected
                    .iter_mut()
                    .find(|(id, _)| id == "batch-8")
                    .unwrap()
                    .1
                    .push_str(" Edited.");
                store.save_session(&session).await.unwrap();
            }
            if cycle == 10 {
                let suffix = human("suffix", "new request after generation");
                expected.push((suffix.id.clone(), suffix.content.clone()));
                session.add_message(suffix);
            }
            let before = projected_fixture_input_tokens(&session, &config, &[]).await;
            let counter = TiktokenTokenCounter::default();
            let main = noop_llm();
            let apply = Instant::now();
            let result = background_summary::adopt(
                &mut session,
                &config,
                "test-model",
                &[],
                &main,
                &budget,
                &counter,
                before,
                "pre-turn",
                None,
                None,
                *output,
            )
            .await;
            let elapsed = apply.elapsed().as_micros();
            match (cycle, retry) {
                (3, 0) => assert!(result.unwrap_err().to_string().contains("checkpoint")),
                (8, 0) => assert!(result.unwrap().is_none()),
                _ => {
                    assert!(result.unwrap().is_some(), "cycle {cycle}");
                    stats.committed_us.push(elapsed);
                    let mut saved = store.load_session("replay").await.unwrap().unwrap();
                    saved.token_budget = Some(budget.clone());
                    assert_eq!(saved.compression_events.len(), cycle);
                    if cycle == 10 {
                        let tail = saved.messages.last().unwrap();
                        assert_eq!(tail.id, "suffix");
                        assert!(!tail.compressed);
                    }
                    stats.score(&saved, &generated, &expected, cycle).await;
                    break;
                }
            }
            assert_eq!(session.compression_events.len(), cycle - 1);
            assert_eq!(
                store
                    .load_session("replay")
                    .await
                    .unwrap()
                    .unwrap()
                    .compression_events
                    .len(),
                cycle - 1
            );
            if cycle == 3 {
                config.storage = None;
                config.persistence = None;
                drop(store);
                store = Arc::new(SessionStoreV2::new(home.path().into()).await.unwrap());
                session = store.load_session("replay").await.unwrap().unwrap();
                session.token_budget = Some(budget.clone());
            }
        }
        if matches!(cycle, 10 | 50) {
            stats.report(&server, cycle).await;
        }
    }
}
