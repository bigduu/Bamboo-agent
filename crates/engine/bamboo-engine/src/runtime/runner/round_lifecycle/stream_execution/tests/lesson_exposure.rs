use super::*;
use crate::runtime::runner::{
    prompt_context::{refresh_external_memory_context, PromptMemoryExposureProvenance},
    tool_execution::{seed_lesson, LearningFixture as Fixture},
};
use bamboo_llm::providers::OpenAIProvider;
use bamboo_memory::memory_store::{
    CorrectionAction, CorrectionStatus, Experience, Feedback, LearningKind, MemoryScope,
    MemoryStore, SectionId,
};
use serde_json::{json, Value};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

mod preview;
mod shadow;

const MODEL: &str = "gpt-5.4";
const QUERY: &str = "修一下基准解析器，它现在会把缺少耗时字段的记录当成有效结果。";

async fn lessons(f: &Fixture) -> [String; 2] {
    let team = SectionId::parse("team").unwrap();
    let mut ids = Vec::new();
    for (scope, store, title, trigger, content) in [
        (
            MemoryScope::Project,
            f.store.for_project(&f.project),
            "Benchmark field validation",
            "基准解析器",
            "为基准解析器保留正常对照，再用异常输入复现误判。按各字段契约断言。",
        ),
        (
            MemoryScope::Section,
            f.store.for_section(&f.project, &team),
            "耗时展示",
            "耗时字段",
            "耗时字段在 UI 中以毫秒展示。",
        ),
    ] {
        let experience = Experience {
            kind: LearningKind::Procedure,
            title: title.into(),
            content: content.into(),
            triggers: vec![trigger.into()],
        };
        let id = seed_lesson(&store, scope, experience, Feedback::Confirmed).await;
        ids.push(id);
    }
    ids.try_into().unwrap()
}

#[tokio::test]
async fn lesson_exposure_matches_wire() {
    run(1).await;
}

#[tokio::test]
#[ignore = "local prompt-preparation latency sample"]
async fn lesson_exposure_latency() {
    run(32).await;
}

async fn run(samples: usize) {
    let _env_lock = isolate_prompt_safe_env_cache().await;
    let server = loopback().await;
    let provider = fixture_provider(&server);
    let mut times = vec![];
    let mut expected = vec![];
    for (section, index) in [("other", 0), ("team", 1)] {
        let f = configured_fixture(Some(section));
        let ids = lessons(&f).await;
        let mut input = f.root().await;
        let question = if samples == 1 {
            Message::user_with_parts(
                QUERY,
                vec![bamboo_domain::MessagePart::Text { text: QUERY.into() }],
            )
        } else {
            Message::user(QUERY)
        };
        input.add_message(question);
        for n in 0..samples {
            let mut session = input.clone();
            let round = format!("{section}-{n}");
            let (reply, elapsed) = submit(&f, &provider, &mut session, &round).await;
            times.push(elapsed);
            let snapshot = f
                .store
                .lesson_exposure_for_reply(&session, &reply.id)
                .unwrap();
            assert_eq!(snapshot.input_id, input.messages.last().unwrap().id);
            if samples == 1 {
                let mut edited = session.clone();
                edited
                    .messages
                    .iter_mut()
                    .find(|m| m.id == snapshot.input_id)
                    .unwrap()
                    .content_parts = Some(vec![bamboo_domain::MessagePart::Text {
                    text: "edited".into(),
                }]);
                assert!(f
                    .store
                    .lesson_exposure_for_reply(&edited, &reply.id)
                    .is_none());
            }
            assert_eq!(snapshot.round_id, round);
            assert_eq!(snapshot.session_birth, input.created_at);
            assert_eq!(snapshot.project_id.as_deref(), Some(f.project.as_str()));
            assert_eq!(snapshot.section_id.as_deref(), Some(section));
            assert_eq!(snapshot.items.len(), 1);
            let item = &snapshot.items[0];
            assert_eq!(
                item.scope,
                [MemoryScope::Project, MemoryScope::Section][index]
            );
            assert_eq!(item.lesson_id, ids[index]);
            assert_eq!(
                item.title,
                ["Benchmark field validation", "耗时展示"][index]
            );
            // The exact read-time version, if any, comes from the plugin.
            // Never require a legacy read to mint a feedback credential.
            assert!(!item.generation.as_deref().is_some_and(str::is_empty));
            expected.push(item.lesson_id.clone());
            if samples == 1 {
                let view = f
                    .store
                    .for_section(&f.project, &SectionId::parse(section).unwrap());
                let preview = view
                    .corrections_for_reply(&session, &reply.id)
                    .await
                    .unwrap();
                assert_eq!(preview.len(), 1);
                assert_eq!(preview[0].id, item.lesson_id);
                assert_eq!(preview[0].can_withdraw, item.generation.is_some());
                let once = view
                    .apply_correction(
                        &session,
                        &reply.id,
                        &preview[0].target,
                        CorrectionAction::Once,
                    )
                    .await
                    .unwrap();
                assert_eq!(once, CorrectionStatus::Once);
                let mut next = session.clone();
                next.add_message(Message::user(QUERY));
                assert!(!f.prompt(&mut next).await.contains(&item.lesson_id));
                next.add_message(Message::user(QUERY));
                assert!(f.prompt(&mut next).await.contains(&item.lesson_id));
                let mut fresh = f.root().await;
                fresh.add_message(Message::user(QUERY));
                if item.generation.is_some() {
                    withdraw(&view, &session, &reply.id, &preview[0].target).await;
                    assert!(!f.prompt(&mut next).await.contains(&item.lesson_id));
                    assert!(!f.prompt(&mut fresh).await.contains(&item.lesson_id));
                } else {
                    assert!(view
                        .apply_correction(
                            &session,
                            &reply.id,
                            &preview[0].target,
                            CorrectionAction::Withdraw
                        )
                        .await
                        .is_err());
                    assert!(f.prompt(&mut fresh).await.contains(&item.lesson_id));
                }
            }
        }
    }
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2 * samples);
    for (request, id) in requests.iter().zip(&expected) {
        let body: Value = request.body_json().unwrap();
        let shown = wire_lessons(&body)
            .into_iter()
            .map(|item| item["id"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>();
        assert_eq!(shown, std::slice::from_ref(id));
    }
    times.sort_unstable();
    println!(
        "requests={} median_us={} p95_us={} min_us={} max_us={}",
        requests.len(),
        times[times.len() / 2],
        times[(95 * times.len()).div_ceil(100) - 1],
        times[0],
        times.last().unwrap()
    );
}

fn fixture_provider(server: &MockServer) -> Arc<dyn LLMProvider> {
    Arc::new(
        OpenAIProvider::new("fixture-key")
            .with_base_url(server.uri())
            .with_responses_only_models(vec![MODEL.into()]),
    )
}

fn configured_fixture(section: Option<&'static str>) -> Fixture {
    let mut f = Fixture::new(section);
    f.config.provider_type = Some("openai".into());
    f.config.model_name = Some(MODEL.into());
    f.config.system_prompt = Some("Stable system identity".into());
    f
}

async fn submit(
    f: &Fixture,
    provider: &Arc<dyn LLMProvider>,
    session: &mut Session,
    round: &str,
) -> (Message, u128) {
    submit_with_preview(f, provider, session, round, None).await
}

async fn submit_with_preview(
    f: &Fixture,
    provider: &Arc<dyn LLMProvider>,
    session: &mut Session,
    round: &str,
    preview: Option<Vec<bamboo_memory::memory_store::Lesson>>,
) -> (Message, u128) {
    let tools = memory_tools();
    let session_id = session.id.clone();
    let prepared = prefix_context(session.messages.clone());
    let start = std::time::Instant::now();
    let provenance = match preview {
        Some(items) => PromptMemoryExposureProvenance::render_preview_for_test(session, items),
        None => {
            refresh_external_memory_context(
                session,
                Default::default(),
                f.config.project_context_resolver.as_deref(),
                None,
                Some(&f.store),
                f.config.storage.as_deref(),
            )
            .await
        }
    };
    std::hint::black_box(super::super::build_request_envelope(
        session, &prepared, &f.config, &tools,
    ));
    let elapsed = start.elapsed().as_micros();
    assert_eq!(
        provenance
            .observation(round, &session_id, Utc::now())
            .project_id,
        session.project_id_meta()
    );
    let (event_tx, _event_rx) = mpsc::channel(64);
    let frame = LlmStreamFrame {
        event_tx: &event_tx,
        cancel_token: &CancellationToken::new(),
        session_id: &session_id,
        model: MODEL,
        provider_name: Some("local-openai-fixture"),
        provider_type: Some("openai"),
        reasoning_effort: None,
        output_limit_recovery: None,
        budget: &TokenBudget::new(400_000, 128, Default::default()),
        observation_progress_hint: None,
        prompt_memory_exposure: Some(PromptMemoryExposureFrame {
            round_id: round,
            provenance: &provenance,
        }),
    };
    let (output, ..) = execute_llm_stream(session, &f.config, provider, &prepared, &tools, &frame)
        .await
        .unwrap();
    let reply = output
        .visible_message
        .unwrap()
        .apply_to(Message::assistant(output.content, None));
    session.add_message(reply.clone());
    (reply, elapsed)
}

fn wire_lessons(body: &Value) -> Vec<Value> {
    body["input"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|row| row["content"].as_str())
        .flat_map(str::lines)
        .filter_map(|line| line.strip_prefix("> "))
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|item| item.get("lesson").is_some())
        .collect()
}

async fn withdraw(view: &MemoryStore, session: &Session, reply: &str, target: &str) {
    for _ in 0..=10 {
        let status = view
            .apply_correction(session, reply, target, CorrectionAction::Withdraw)
            .await
            .unwrap();
        if status != CorrectionStatus::Pending {
            assert_eq!(status, CorrectionStatus::Withdrawn);
            return;
        }
        let item = view
            .lesson_exposure_for_reply(session, reply)
            .unwrap()
            .items
            .remove(0);
        assert!(view
            .model_suppressed_lessons(Some(session))
            .await
            .unwrap()
            .contains(&(item.scope, item.lesson_id)));
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    panic!("withdrawal is still pending");
}

fn memory_tools() -> [ToolSchema; 1] {
    [provider_visible_schema(
        "memory",
        "Look up a verified lesson",
        json!({"type":"object","properties":{"action":{"enum":["lessons","query","get"]},"scope":{"type":"string"}}}),
    )]
}

async fn loopback() -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/responses"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(
            concat!(
                "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"fixture reply\"}\n\n",
                "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_fixture\"}}\n\n",
            ),
            "text/event-stream",
        ))
        .mount(&server)
        .await;
    server
}

#[tokio::test]
async fn lesson_exposure_excludes_failures_masked_text_and_history_on_retry() {
    use bamboo_config::{KeywordEntry, KeywordMaskingConfig};
    use bamboo_metrics::collector::LessonCounts;
    let _env_lock = isolate_prompt_safe_env_cache().await;
    let server = loopback().await;
    let rejected = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(400)
                .set_body_json(json!({"error":{"message":"fixture rejection"}})),
        )
        .expect(1)
        .mount(&rejected)
        .await;
    let mut f = Fixture::new(Some("team"));
    let ids = lessons(&f).await;
    let mut input = f.root().await;
    input.add_message(Message::user(QUERY));
    let model = "gpt-5.4";
    let round = "retry";
    let (_dir, collector, storage) = prompt_exposure_metrics(&input.id, round).await;
    f.config.metrics_collector = Some(collector.clone());
    f.config.provider_type = Some("openai".into());
    f.config.model_name = Some(model.into());
    let tools = memory_tools();
    // The same round may be re-prepared and attempted several times.
    for case in ["rejected", "masked", "hidden", "off", "accepted"] {
        let mut session = input.clone();
        let endpoint = if case == "rejected" {
            &rejected
        } else {
            &server
        };
        let mut provider = OpenAIProvider::new("fixture-key")
            .with_base_url(endpoint.uri())
            .with_responses_only_models(vec![model.into()]);
        if case == "masked" {
            provider = provider.with_masking(KeywordMaskingConfig {
                entries: vec![KeywordEntry::exact("毫秒展示")],
                ..Default::default()
            });
        }
        let provider: Arc<dyn LLMProvider> = Arc::new(provider);
        let store = (case != "off").then_some(&f.store);
        let provenance = refresh_external_memory_context(
            &mut session,
            Default::default(),
            f.config.project_context_resolver.as_deref(),
            None,
            store,
            f.config.storage.as_deref(),
        )
        .await;
        assert_eq!(session.lesson_context.is_some(), case != "off");
        if case == "hidden" {
            // Even an exact old quote cannot replace today's missing guide.
            let old = format!(
                "old{}> {}",
                super::super::LESSON_HEADING,
                session.lesson_context.as_ref().unwrap()
            );
            session.messages.insert(0, Message::user(old));
        }
        let schemas = if case == "hidden" {
            &[][..]
        } else {
            &tools[..]
        };
        let prepared = prefix_context(session.messages.clone());
        let (tx, _rx) = mpsc::channel(64);
        let frame = LlmStreamFrame {
            event_tx: &tx,
            cancel_token: &CancellationToken::new(),
            session_id: &input.id,
            model,
            provider_name: Some("local-openai-fixture"),
            provider_type: Some("openai"),
            reasoning_effort: None,
            output_limit_recovery: None,
            budget: &TokenBudget::new(400_000, 128, Default::default()),
            observation_progress_hint: None,
            prompt_memory_exposure: Some(PromptMemoryExposureFrame {
                round_id: round,
                provenance: &provenance,
            }),
        };
        let result = execute_llm_stream(
            &mut session,
            &f.config,
            &provider,
            &prepared,
            schemas,
            &frame,
        )
        .await;
        let accepted = case == "accepted";
        assert_eq!(
            collector.prompt_lesson_counts(),
            LessonCounts {
                section: u64::from(accepted),
                ..Default::default()
            },
            "{case}"
        );
        if case == "rejected" {
            assert!(result.is_err());
            continue;
        }
        let (output, ..) = result.unwrap();
        let reply = output
            .visible_message
            .unwrap()
            .apply_to(Message::assistant(output.content, None));
        session.add_message(reply.clone());
        assert_eq!(
            f.store
                .lesson_exposure_for_reply(&session, &reply.id)
                .is_some(),
            accepted,
            "{case}"
        );
    }
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 4);
    let bodies: Vec<_> = requests
        .iter()
        .map(|r| r.body_json::<Value>().unwrap().to_string())
        .collect();
    assert!(!bodies[0].contains("毫秒展示"));
    assert!(bodies[1].contains(&ids[1]));
    assert!(!bodies[2].contains(&ids[1]));
    assert!(bodies[3].contains(&ids[1]));
    let persisted =
        serde_json::to_string(&wait_for_prompt_exposure(&storage, round).await).unwrap();
    for secret in [QUERY, "毫秒展示", &ids[1], "fixture-key"] {
        assert!(!persisted.contains(secret));
    }
}
