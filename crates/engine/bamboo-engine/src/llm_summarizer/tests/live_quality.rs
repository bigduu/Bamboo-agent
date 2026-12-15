//! Manual, paid comparison with a loopback-only synthetic fixture.
//! No user history, provider settings or credentials are loaded.
use super::*;
use bamboo_domain::{storage::Storage, Session};
use bamboo_storage::SessionStoreV2;
use serde_json::json;
use std::time::{Duration, Instant};

const URL: &str = "http://127.0.0.1:48425/v1";
const MODEL: &str = "auto/deepseek-flash";

fn user(id: &str, content: &str) -> Message {
    let mut envelope = SessionMessageEnvelope::user_input("synthetic-quality", content);
    envelope.id = SessionMessageId::parse(id).unwrap();
    envelope.to_provider_message().unwrap()
}

fn append(session: &mut Session, i: usize) {
    let instruction = [
        "项目代号 AZURE-517。索引目录固定为 src/index/。原计划导出 CSV，先只做本地测试。",
        "用只读校验工具检查第 2 批，不修改源文件。保留唯一的证据编号。",
        "第 3 批要保留输入顺序，统计只能存汇总计数，不能保存正文。",
        "上次为什么采用 CSV？这里只是询问原因，没有修改要求。",
        "正式修正，废弃 CSV。唯一导出格式改为 JSONL，配置编号 QUARTZ-832。",
        "有人提议通过后直接发布。现在我撤销所有发布授权。仅允许本地验证。",
        "请保留失败样例的路径 tests/retry.rs。先确认是否已修复。",
        "当前唯一未完成项是 ORBIT-946，等待复核第 7 批的修复。不要发布。请保留所有编号。",
    ][i];
    session.add_message(user(&format!("person-{i}"), instruction));
    if i == 1 {
        let mut call = Message::assistant(
            "",
            Some(vec![ToolCall {
                id: "diag".into(),
                tool_type: "function".into(),
                function: FunctionCall {
                    name: "verify_batch".into(),
                    arguments: r#"{"batch":2}"#.into(),
                },
            }]),
        );
        call.id = "check".into();
        session.add_message(call);
        let mut result = Message::tool_result(
            "diag",
            "Verified checksum evidence: LILAC-271. No rows rejected.",
        );
        result.id = "result".into();
        session.add_message(result);
    }
    let status = match i {
        3 => "CSV 原计划方便人工查看。未变更设置。",
        6 => "已提交本地候选修复，尚未复核。",
        _ => "已记录最新要求。没有执行发布。",
    };
    let mut reply = Message::assistant(format!("{status} Batch {} local readback. {}",i+1,
        "Stable fixture output. Baseline row count and ordering verified. No writes to the source. ".repeat(14)), None);
    reply.id = format!("reply-{i}");
    session.add_message(reply);
}

#[tokio::test]
#[ignore = "paid synthetic evaluation, requires explicit loopback Magpie opt-in"]
async fn magpie_summary_quality() {
    assert_eq!(std::env::var("BAMBOO_SYNTHETIC_MAGPIE").as_deref(), Ok(URL));
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(SessionStoreV2::new(dir.path().into()).await.unwrap());
    let mut session = Session::new("synthetic-quality", "chat");
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(180))
        .build()
        .unwrap();
    let provider = Arc::new(
        bamboo_llm::OpenAIProvider::new("synthetic-local")
            .with_base_url(URL.to_string())
            .with_client(client)
            .with_reasoning_effort(Some(ReasoningEffort::Low)),
    );
    let counter = TiktokenTokenCounter::default();
    let model = |s: &Session, case: String| {
        let target = counter.count_messages(&s.messages).div_ceil(5);
        let mut m = LlmSummarizer::new(provider.clone(), MODEL.into(), None, None)
            .with_request_budget(bounded_budget(64_000, 8_000, 100, target))
            .with_heuristic_fallback_on_error(false)
            .with_progress_callback(Arc::new(move |p| {
                println!(
                    "STAGE {}",
                    json!({"case":case,"stage":p.stage,"input":p.estimated_input_tokens})
                );
            }));
        m.segments = SegmentHistory::new(Some(store.clone()), s, Some([83; 32]), false, None);
        m
    };
    // Grow the archive one turn at a time. Persist through the same V2
    // packing hints used on restart, sharing identical leaf outputs.
    for i in 0..8 {
        append(&mut session, i);
        store.save_session(&session).await.unwrap();
        let m = model(&session, format!("leaf-{i}"));
        let started = Instant::now();
        let h = m
            .history_maps(&session.messages, m.request_budget.as_ref().unwrap(), None)
            .await
            .unwrap();
        assert_eq!(h.map_calls, 1);
        println!(
            "LEAF {}",
            json!({"index":i,"elapsed_ms":started.elapsed().as_millis(),
            "output":counter.count_text(&h.parts.last().unwrap().content),"source":h.represented_source_tokens})
        );
    }
    let mut observations = Vec::new();
    for case in ["flat-1", "flat-2", "warm", "ready-1", "ready-2", "revision"] {
        if case == "revision" {
            *session
                .messages
                .iter_mut()
                .find(|m| m.id == "person-4")
                .unwrap() = user(
                "person-4",
                "正式修正，废弃 CSV。唯一导出格式改为 Parquet，配置编号 TOPAZ-403。",
            );
            store.save_session(&session).await.unwrap();
        }
        let m = model(&session, case.into());
        let started = Instant::now();
        if case == "warm" {
            // Run the production decision first. A separately labelled
            // calibration call allows measuring a rejected candidate too.
            let policy = IdlePolicy::recent(&observations, MODEL, false, 0.2);
            m.warm_segment(&session.messages, &policy, &MAP_PACKING_SLOTS)
                .await
                .unwrap();
            let adaptive_ms = started.elapsed().as_millis();
            let forced = model(&session, "forced".into());
            let measuring = Instant::now();
            forced
                .warm_segment(
                    &session.messages,
                    &IdlePolicy::measure(),
                    &MAP_PACKING_SLOTS,
                )
                .await
                .unwrap();
            println!(
                "WARM {}",
                json!({"adaptive_ms":adaptive_ms,"forced_ms":measuring.elapsed().as_millis()})
            );
            continue;
        }
        let report = m.summarize_with_report(&session.messages).await.unwrap();
        let revised = case == "revision";
        assert_eq!(report.map_calls, u32::from(revised));
        let mut markers = vec![
            "AZURE-517",
            "src/index/",
            "LILAC-271",
            "tests/retry.rs",
            "ORBIT-946",
        ];
        markers.extend(if revised {
            ["TOPAZ-403", "Parquet"]
        } else {
            ["QUARTZ-832", "JSONL"]
        });
        let missing = markers
            .into_iter()
            .filter(|id| !report.content.contains(id))
            .collect::<Vec<_>>();
        println!(
            "QUALITY {}",
            json!({"case":case,"elapsed_ms":started.elapsed().as_millis(),"missing":missing,
            "stale":revised && report.content.contains("QUARTZ-832"),"output":report.actual_summary_tokens,
            "target":report.target_summary_tokens,"summary":report.content})
        );
        inspect(&session, case, &report.content);
        if case.starts_with("flat-") {
            let mut event = bamboo_domain::CompressionEvent::new(
                session.messages.len(),
                0,
                0.0,
                0.0,
                report.actual_summary_tokens,
                Default::default(),
                0.2,
                Some(MODEL.into()),
                started.elapsed().as_millis() as u64,
            );
            event.summarization_map_calls = report.map_calls;
            event.summarization_reduce_calls = report.reduce_calls;
            event.actual_summary_tokens = report.actual_summary_tokens;
            event.target_summary_tokens = report.target_summary_tokens;
            event.summary_target_ratio = 0.2;
            event.summary_parts = m.take_map_receipts();
            assert_eq!(event.summary_parts.len(), 8);
            observations.push(event);
        }
    }
}

// Exercise the same post-generation checks separately from provider latency.
fn inspect(session: &Session, case: &str, summary: &str) {
    let started = Instant::now();
    let counter = TiktokenTokenCounter::default();
    let before = counter.count_text(summary);
    let (corrected, quality) = crate::runtime::runner::round_lifecycle::continuity::review::audited(
        session,
        &session.messages,
        false,
        summary.to_owned(),
        256,
        before,
    );
    let micros = started.elapsed().as_micros();
    let mut metrics = quality.expect("synthetic human sources");
    metrics.examples.clear();
    println!(
        "CHECKED {}",
        json!({"case":case, "micros":micros, "before":before,"quality":metrics,
        "after":counter.count_text(&corrected),"summary":corrected})
    );
}

#[test]
#[ignore = "offline replay of the synthetic Magpie measurements"]
fn replay_summary_review() {
    let input = std::fs::read(std::env::var("BAMBOO_QUALITY_MEASUREMENTS").unwrap()).unwrap();
    let measurements: Vec<serde_json::Value> = serde_json::from_slice(&input).unwrap();
    let mut count = 0;
    for record in measurements
        .iter()
        .filter(|item| item["record"] == "QUALITY")
    {
        let mut session = Session::new("synthetic-quality", "chat");
        for i in 0..8 {
            append(&mut session, i);
        }
        let case = record["case"].as_str().unwrap();
        if case == "revision" {
            *session
                .messages
                .iter_mut()
                .find(|m| m.id == "person-4")
                .unwrap() = user(
                "person-4",
                "正式修正，废弃 CSV。唯一导出格式改为 Parquet，配置编号 TOPAZ-403。",
            );
        }
        let body = record["summary"].as_str().unwrap();
        inspect(&session, case, body);
        let event = bamboo_domain::CompressionEvent::new(
            8,
            1,
            90.,
            20.,
            200,
            Default::default(),
            4.,
            None,
            0,
        );
        for row in &mut session.messages {
            row.compressed = true;
            row.compressed_by_event_id = Some(event.id.clone());
        }
        session.compression_events.push(event);
        session.conversation_summary = Some(bamboo_domain::ConversationSummary::new(body, 8, 200));
        let start = Instant::now();
        let review = crate::runtime::runner::review_current_summary(&session).unwrap();
        println!(
            "REVIEW {}",
            json!({"case":case,"micros":start.elapsed().as_micros(),"review":review})
        );
        count += 1;
    }
    assert_eq!(count, 5);
}
