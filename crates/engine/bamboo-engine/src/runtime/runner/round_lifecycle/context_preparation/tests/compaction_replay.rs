//! Offline long-chat benchmark. See scripts/benchmark-compaction.sh for the
//! strategy matrix and optional provider comparison.
use super::super::super::background_summary;
use super::*;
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

async fn visible_prompt(session: &Session) -> String {
    let (main, requests) = prompt_capture_llm();
    let (events, _rx) = mpsc::channel(64);
    crate::runtime::runner::round_lifecycle::execute_llm_round(
        &mut session.clone(),
        &message_summary_config(noop_llm()),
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
    captured[0]
        .iter()
        .map(|m| m.content.as_str())
        .collect::<Vec<_>>()
        .join("\n")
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
