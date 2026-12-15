//! End-to-end map, idle work, restart, adoption and source invalidation.
use super::*;
use bamboo_domain::{storage::Storage, Session};
use bamboo_storage::SessionStoreV2;
use std::path::Path;

#[tokio::test(start_paused = true)]
async fn idle_packing_yields_to_foreground_and_never_queues_a_permit() {
    static SLOTS: Semaphore = Semaphore::const_new(2);
    let foreground = SLOTS.try_acquire().unwrap();
    let idle = idle_packing_slot(&SLOTS);
    tokio::pin!(idle);
    assert!(futures::poll!(&mut idle).is_pending());
    // Taking the second permit must succeed even while speculation waits.
    drop(SLOTS.try_acquire().unwrap());
    assert!(idle.await.is_none());
    drop(foreground);
    let warm = idle_packing_slot(&SLOTS).await.unwrap();
    assert_eq!(SLOTS.available_permits(), 1);
    drop(warm);
    assert_eq!(SLOTS.available_permits(), 2);
}

async fn open(
    home: &Path,
    session: &Session,
    route: u8,
    provider: Arc<SourceCaptureProvider>,
) -> LlmSummarizer {
    let store = Arc::new(SessionStoreV2::new(home.into()).await.unwrap());
    store.save_session(session).await.unwrap();
    let mut model = LlmSummarizer::new(
        provider,
        "summary-model".into(),
        None,
        Some("LIVE TASKS".into()),
    )
    .with_request_budget(bounded_budget(64_000, 8_000, 100, 500));
    model.segments = SegmentHistory::new(Some(store), session, Some([route; 32]), false, None);
    model
}

fn append(session: &mut Session, n: usize) {
    session.add_message(Message::user(format!("constraint-{n:03}")));
    session.add_message(Message::assistant(format!("completed-{n:03}"), None));
}

async fn warm(home: &Path, session: &Session) -> Vec<Vec<Message>> {
    warm_with(home, session, &IdlePolicy::measure()).await
}

async fn warm_with(home: &Path, session: &Session, policy: &IdlePolicy) -> Vec<Vec<Message>> {
    let provider = Arc::new(SourceCaptureProvider::default());
    let model = open(home, session, 1, provider.clone()).await;
    static SLOTS: Semaphore = Semaphore::const_new(2);
    model
        .warm_segment(&session.messages, policy, &SLOTS)
        .await
        .unwrap();
    let calls = provider.requests.lock().unwrap().clone();
    assert!(calls.len() <= 1);
    assert!(calls
        .iter()
        .all(|m| m[0].content.contains("intermediate reduce stage")
            && !m[1].content.contains("LIVE TASKS")));
    calls
}

#[tokio::test]
async fn persisted_segments_recheck_instructions_and_request_limits_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let mut session = Session::new("segment-policy", "chat");
    append(&mut session, 1);
    for (instructions, safety_margin, expected_maps) in [
        (None, 100, 1),
        (Some("Retain evidence"), 100, 1),
        (Some("Retain evidence"), 100, 0),
        (Some("Retain evidence"), 80, 1),
        (Some("Retain evidence"), 80, 0),
        (None, 100, 0),
    ] {
        let provider = Arc::new(SourceCaptureProvider::default());
        let model = open(dir.path(), &session, 1, provider.clone())
            .await
            .with_custom_instructions(instructions.map(str::to_owned))
            .with_request_budget(bounded_budget(64_000, 8_000, safety_margin, 500));
        let report = model
            .summarize_with_report(&session.messages)
            .await
            .unwrap();
        assert_eq!((report.map_calls, report.reduce_calls), (expected_maps, 1));
        assert_eq!(
            provider.requests.lock().unwrap().len(),
            expected_maps as usize + 1
        );
        let receipts = model.take_map_receipts();
        assert_eq!(receipts.len(), 1);
        assert_eq!(receipts[0].reused, expected_maps == 0);
    }
}

#[tokio::test]
async fn idle_parent_reopens_without_replacing_receipts_and_revalidates_each_child() {
    let dir = tempfile::tempdir().unwrap();
    let mut session = Session::new("rollup-reopen", "chat");
    for n in 1..=8 {
        append(&mut session, n);
        persisted_pass(dir.path(), &session, 1, false, 500).await;
    }
    let (_, _, plain) = persisted_pass(dir.path(), &session, 1, false, 500).await;
    assert_eq!(warm(dir.path(), &session).await.len(), 1);
    assert!(warm(dir.path(), &session).await.is_empty());
    let provider = Arc::new(SourceCaptureProvider::default());
    let mut model = open(dir.path(), &session, 1, provider.clone())
        .await
        .with_summary_mode(SummaryMode::IncrementalMerge);
    model.existing_summary = Some("FRESH PRIOR".into());
    let report = model
        .summarize_with_report(&session.messages)
        .await
        .unwrap();
    assert_eq!((report.map_calls, report.reduce_calls), (0, 1));
    let leaves = model.take_map_receipts();
    assert_eq!(leaves.len(), 8);
    assert!(leaves.iter().all(|r| r.reused));
    let final_input = provider.requests.lock().unwrap()[0][1].content.clone();
    assert!(final_input.contains("LIVE TASKS"));
    assert!(final_input.contains("FRESH PRIOR"));
    assert!(provider.requests.lock().unwrap()[0][0]
        .content
        .contains("incremental final"));
    assert!(final_input.len() < plain[0][1].content.len());
    assert!(!final_input.contains("### Partial 2"));
    for row in &session.messages {
        assert!(final_input.contains(&row.content) && final_input.contains(&row.id));
    }
    // Identical regenerated text must not accidentally re-adopt an old parent.
    model.rebuild_part = Some(leaves[0].key.clone());
    let report = model
        .summarize_with_report(&session.messages)
        .await
        .unwrap();
    assert_eq!(report.map_calls, 1);
    assert!(provider.requests.lock().unwrap().last().unwrap()[1]
        .content
        .contains("### Partial 8"));
    session.messages[1].content = "withdrawn-001".into();
    let (edit, hits, requests) = persisted_pass(dir.path(), &session, 1, false, 500).await;
    assert_eq!((edit.map_calls, hits), (1, 7));
    let prompt = &requests.last().unwrap()[1].content;
    assert!(prompt.contains("withdrawn-001") && !prompt.contains("completed-001"));
    assert!(prompt.contains("### Partial 8"));
    assert_eq!(warm(dir.path(), &session).await.len(), 1);
    let (_, _, requests) = persisted_pass(dir.path(), &session, 1, false, 500).await;
    let prompt = &requests.last().unwrap()[1].content;
    assert!(prompt.contains("withdrawn-001") && !prompt.contains("completed-001"));
    assert!(!prompt.contains("### Partial 2"));
    let (other, hits, _) = persisted_pass(dir.path(), &session, 2, false, 500).await;
    assert_eq!((other.map_calls, hits), (1, 0));
}

#[tokio::test]
async fn mandatory_intermediate_reduction_checks_source_and_result_even_if_text_repeats() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new("rollup-identity", "chat");
    let provider = Arc::new(SourceCaptureProvider::default());
    let model = open(dir.path(), &session, 1, provider.clone()).await;
    let budget = model.request_budget.as_ref().unwrap();
    let history = model.segments.as_ref().unwrap();
    let mut pair = [test_summary_part(), test_summary_part()];
    for (i, p) in pair.iter_mut().enumerate() {
        p.lineage = Some([i as u8; 32]);
        p.content = format!("constraint-{i:03}");
    }
    let reduce = async |parts: [SummaryPart; 2]| {
        let cache = history.load(&model, budget).await.unwrap();
        model
            .reduce_group(&parts, Some(&cache), budget, 1, 1)
            .await
            .unwrap()
    };
    let (parent, generated) = reduce(pair.clone()).await;
    assert!(generated);
    assert!(!reduce(pair.clone()).await.1);
    pair[0].lineage = Some([42; 32]);
    let (next, generated) = reduce(pair.clone()).await;
    assert!(generated);
    assert_eq!(next.content, parent.content);
    assert_ne!(next.lineage, parent.lineage);
    pair[0].content = "withdrawn-001".into();
    assert!(reduce(pair.clone()).await.1);
    pair.reverse();
    assert!(reduce(pair).await.1);
}

fn synthetic_leaves(count: u8) -> Vec<SummaryPart> {
    (0..count)
        .map(|i| SummaryPart {
            lineage: Some([i; 32]),
            content: format!(
                "constraint-{i:03}{}\n{}",
                " keep".repeat(30),
                " filler".repeat(100)
            ),
            first_message_id: format!("first-{i}"),
            last_message_id: format!("last-{i}"),
            represented_source_tokens: 100,
        })
        .collect()
}

#[tokio::test]
async fn rejected_idle_result_does_not_retry_or_block_later_groups() {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new("rollup-reject", "chat");
    let provider = Arc::new(SourceCaptureProvider::default());
    let model = open(dir.path(), &session, 1, provider.clone()).await;
    let budget = model.request_budget.as_ref().unwrap();
    let history = model.segments.as_ref().unwrap();
    let mut parts = synthetic_leaves(16);
    for part in &mut parts[..8] {
        part.content = format!("constraint-short\n{}", " filler".repeat(100));
    }
    for expected in [1, 2, 2] {
        let cache = history.load(&model, budget).await.unwrap();
        model
            .fold_ready(
                parts.clone(),
                Some(&cache),
                budget,
                Some((&IdlePolicy::measure(), &[[0; 32]; 65])),
            )
            .await
            .unwrap();
        assert_eq!(provider.requests.lock().unwrap().len(), expected);
    }
    let cache = history.load(&model, budget).await.unwrap();
    let folded = model
        .fold_ready(parts.clone(), Some(&cache), budget, None)
        .await
        .unwrap();
    assert_eq!(folded.len(), 9);
    assert_eq!(folded[0].content, parts[0].content);
    assert_eq!(folded[8].first_message_id, parts[8].first_message_id);
    assert!(
        model
            .reduce_group(&parts[..8], Some(&cache), budget, 1, 1)
            .await
            .unwrap()
            .1
    );
}

#[tokio::test]
async fn nested_parent_respects_child_edits_and_keeps_suffix_ordered() {
    check_tree(false).await;
    check_tree(true).await;
}

async fn check_tree(can_reduce_twice: bool) {
    let dir = tempfile::tempdir().unwrap();
    let session = Session::new("rollup-tree", "chat");
    let provider = Arc::new(SourceCaptureProvider::default());
    let model = open(dir.path(), &session, 1, provider.clone()).await;
    let budget = model.request_budget.as_ref().unwrap();
    let history = model.segments.as_ref().unwrap();
    let mut parts = synthetic_leaves(65);
    if can_reduce_twice {
        for part in &mut parts {
            part.content =
                part.content
                    .replacen('\n', " [redundant padding] [redundant padding]\n", 1);
        }
    }
    for expected in 1..=9 {
        let cache = history.load(&model, budget).await.unwrap();
        model
            .fold_ready(
                parts.clone(),
                Some(&cache),
                budget,
                Some((&IdlePolicy::measure(), &[[0; 32]; 65])),
            )
            .await
            .unwrap();
        assert_eq!(provider.requests.lock().unwrap().len(), expected);
    }
    let cache = history.load(&model, budget).await.unwrap();
    let folded = model
        .fold_ready(parts.clone(), Some(&cache), budget, None)
        .await
        .unwrap();
    let prefix = if can_reduce_twice { 1 } else { 8 };
    assert_eq!(folded.len(), prefix + 1);
    assert_eq!(
        folded[prefix - 1].last_message_id,
        parts[63].last_message_id
    );
    assert_eq!(folded[prefix].content, parts[64].content);
    for i in 0..64 {
        assert!(folded[if can_reduce_twice { 0 } else { i / 8 }]
            .content
            .contains(&format!("constraint-{i:03}")));
    }
    parts[0].lineage = Some([200; 32]);
    let expanded = model
        .fold_ready(parts, Some(&cache), budget, None)
        .await
        .unwrap();
    assert_eq!(expanded.len(), 8 + 7 + 1);
    assert_eq!(expanded[8].first_message_id, "first-8");
    assert_eq!(provider.requests.lock().unwrap().len(), 9);
}

#[tokio::test]
#[ignore = "synthetic comparison with real V2 sidecar and instrumented idle work"]
async fn hierarchy_replay_benchmark() {
    compare_history(50, false).await;
}

#[tokio::test]
#[ignore = "longer source, idle worker after reaching the source size threshold"]
async fn large_source_replay_benchmark() {
    compare_history(16, true).await;
}

async fn compare_history(cycles: usize, large: bool) {
    let dirs: [_; 3] = std::array::from_fn(|_| tempfile::tempdir().unwrap());
    let mut observations = Vec::new();
    let mut session = Session::new("hierarchy-replay", "chat");
    let mut tokens = [[0u64; 3]; 3];
    let mut calls = [[0usize; 3]; 3];
    let mut latency: [_; 3] = std::array::from_fn(|_| Vec::new());
    let counter = TiktokenTokenCounter::default();
    for cycle in 1usize..=cycles {
        append(&mut session, cycle);
        if large {
            // Keep all payload in the deterministic reducer so savings
            // cannot come from dropping a user's long requirement.
            let idx = session.messages.len() - 2;
            session.messages[idx]
                .content
                .push_str(&" detail".repeat(288));
        }
        if cycle == 26 {
            session.messages[1].content = "withdrawn-001".into();
        }
        // Rotate flat, unconditional and adaptive arms to share cold-start cost.
        for mode in [cycle % 3, (cycle + 1) % 3, (cycle + 2) % 3] {
            let home = dirs[mode].path();
            let start = std::time::Instant::now();
            let provider = Arc::new(SourceCaptureProvider::default());
            let mut model = open(home, &session, 1, provider.clone()).await;
            model.context_blocks.clear();
            let report = model
                .summarize_with_report(&session.messages)
                .await
                .unwrap();
            let elapsed = start.elapsed().as_millis();
            latency[mode].push(elapsed);
            let requests = provider.requests.lock().unwrap().clone();
            assert_eq!(
                requests.len(),
                (report.map_calls + report.reduce_calls) as usize
            );
            if mode == 2 {
                let mut event = bamboo_domain::CompressionEvent::new(
                    session.messages.len(),
                    0,
                    0.0,
                    0.0,
                    report.actual_summary_tokens,
                    Default::default(),
                    0.2,
                    Some("summary-model".into()),
                    elapsed as u64,
                );
                event.summary_parts = model.take_map_receipts();
                event.summarization_map_calls = report.map_calls;
                event.summarization_reduce_calls = report.reduce_calls;
                event.actual_summary_tokens = report.actual_summary_tokens;
                event.target_summary_tokens = report.target_summary_tokens;
                event.summary_target_ratio = 0.2;
                observations.push(event);
            }
            assert_eq!(report.reduce_calls, 1);
            let body = &requests.last().unwrap()[1].content;
            let mut cursor = 0;
            for row in &session.messages {
                let pos = body[cursor..]
                    .find(&row.content)
                    .expect("missing or out-of-order evidence");
                cursor += pos + row.content.len();
                assert!(body.contains(&row.id));
            }
            assert_eq!(body.contains("completed-001"), cycle < 26);
            for request in requests {
                let stage = usize::from(!request[0].content.starts_with("You are the map stage"));
                calls[mode][stage] += 1;
                tokens[mode][stage] += u64::from(counter.count_messages(&request));
            }
            // Exercise the worker explicitly, counting all idle input.
            // The longer fixture also checks the source-size gate. Neither
            // fixture simulates the scheduler's live pressure or queue state.
            if mode != 0 && (!large || counter.count_messages(&session.messages) >= 2048) {
                let policy = if mode == 2 {
                    IdlePolicy::recent(&observations, "summary-model", false, 0.2)
                } else {
                    IdlePolicy::measure()
                };
                for request in warm_with(home, &session, &policy).await {
                    calls[mode][2] += 1;
                    tokens[mode][2] += u64::from(counter.count_messages(&request));
                }
            }
            if cycle == 10 || cycle == cycles {
                let mut sorted = latency[mode].clone();
                sorted.sort();
                println!("ROLLUP_BENCH large={large} cycles={cycle} hierarchy={mode} calls={:?} tokens={:?} p50_ms={} p95_ms={}",calls[mode],tokens[mode],sorted[(cycle-1)/2],sorted[(cycle*95).div_ceil(100)-1]);
            }
        }
    }
    if large {
        assert_eq!(calls[0], [16, 16, 0]);
        assert_eq!(calls[1], [16, 16, 2]);
        assert_eq!(calls[2], [16, 16, 1]);
        assert!(tokens[1][1] < tokens[0][1]);
    } else {
        assert_eq!(calls[0], [51, 50, 0]);
        assert_eq!(calls[1], [51, 50, 7]);
        assert!(calls[2][2] > 0 && calls[2][2] <= calls[1][2]);
        assert!(tokens[2].iter().sum::<u64>() < tokens[0].iter().sum::<u64>());
        assert!(tokens[1].iter().sum::<u64>() < tokens[0].iter().sum::<u64>());
    }
}

#[tokio::test]
async fn paid_idle_merge_waits_for_repeated_foreground_evidence() {
    let dir = tempfile::tempdir().unwrap();
    let mut session = Session::new("adaptive-parent", "chat");
    for i in 1..=8 {
        append(&mut session, i);
        persisted_pass(dir.path(), &session, 1, false, 500).await;
    }
    let provider = Arc::new(SourceCaptureProvider::default());
    let model = open(dir.path(), &session, 1, provider.clone()).await;
    let mut events = Vec::new();
    let measure = async |e: &[bamboo_domain::CompressionEvent]| {
        static SLOTS: Semaphore = Semaphore::const_new(2);
        let policy = IdlePolicy::recent(e, "summary-model", false, 0.2);
        provider.requests.lock().unwrap().clear();
        model
            .warm_segment(&session.messages, &policy, &SLOTS)
            .await
            .unwrap();
        provider.requests.lock().unwrap().len()
    };
    assert_eq!(measure(&events).await, 0);
    for _ in 0..4 {
        let report = model
            .summarize_with_report(&session.messages)
            .await
            .unwrap();
        assert_eq!(report.map_calls, 0);
        let mut event = bamboo_domain::CompressionEvent::new(
            16,
            0,
            80.0,
            20.0,
            100,
            Default::default(),
            0.2,
            Some("summary-model".into()),
            10_000,
        );
        event.summary_parts = model.take_map_receipts();
        assert_eq!(event.summary_parts.len(), 8);
        event.summarization_reduce_calls = report.reduce_calls;
        event.actual_summary_tokens = 100;
        event.target_summary_tokens = 100;
        event.summary_target_ratio = 0.2;
        events.push(event);
    }
    assert_eq!(measure(&events[..1]).await, 0);
    let mut slow = events.clone();
    slow.last_mut().unwrap().latency_ms = 100_000;
    assert_eq!(measure(&slow).await, 0);
    assert_eq!(measure(&events).await, 1);
    assert_eq!(measure(&events).await, 0);
    model
        .summarize_with_report(&session.messages)
        .await
        .unwrap();
    let calls = provider.requests.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert!(!calls[0][1].content.contains("### Partial 2"));
}
