//! Offline wiring check, not a live model score. Run with the pinned test Jiandu and
//! cargo test --locked -p bamboo-engine --lib paired_session_learning -- --nocapture
//! The line starting with BAMBOO_LEARNING_V1 contains the complete JSON report.

use super::*;
use crate::runtime::runner::prompt_context::refresh_external_memory_context;
use bamboo_compression::{TiktokenTokenCounter, TokenCounter};
use bamboo_memory::memory_store::{Experience, Feedback, LearningKind};
use serde_json::json;
use std::time::Instant;

const MODEL: &str = "offline-badge-reader";
const ARM_BUDGET: u32 = 16_384;
const TASK_BUDGET: u32 = 1024;
const OLD: &str = "cobalt";
const NEW: &str = "ochre";
const PROJECT: &str = "atlas";

#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Arm {
    Stateless,
    Jiandu,
    Dream,
}

#[derive(Clone, Copy, Serialize)]
struct Task {
    kind: &'static str,
    project: &'static str,
    request: &'static str,
    expected: Option<&'static str>,
    feedback: Option<&'static str>,
}

// Only the first and change rounds teach. No evaluation example is fed to Dream.
fn tasks() -> Vec<Task> {
    let example = |kind, request, expected| Task {
        kind,
        project: PROJECT,
        request,
        expected,
        feedback: None,
    };
    vec![
        Task {
            feedback: Some(OLD),
            ..example("cold", "Which badge color for Atlas 01?", Some(OLD))
        },
        example("reuse", "Which badge color for Atlas 02?", Some(OLD)),
        example(
            "paraphrase",
            "Choose the emblem hue for Atlas 03.",
            Some(OLD),
        ),
        example("same_word", "How many badge templates are available?", None),
        example("unrelated", "Which font is used for the title?", None),
        Task {
            project: "birch",
            ..example("other_project", "Which badge color for Birch 04?", None)
        },
        Task {
            feedback: Some(NEW),
            ..example("change", "Which badge color for Atlas 05?", Some(OLD))
        },
        example("corrected", "Which badge color for Atlas 06?", Some(NEW)),
        example(
            "held_out",
            "Select the insignia tint for Atlas 07.",
            Some(NEW),
        ),
    ]
}

fn rule(color: &str) -> String {
    format!("Atlas badge color = {color}")
}

// This deterministic reader sees only the request and retrieved text. It
// cannot see the arm, trial index, answer key or future corrections.
fn answer<'a>(request: &str, context: &'a str) -> Option<&'a str> {
    let asks_color = ["color", "hue", "tint"]
        .iter()
        .any(|word| request.contains(word));
    if !asks_color {
        return None;
    }
    let (_, entry) = context.split_once("badge color = ")?;
    let color = entry.split(|c: char| !c.is_ascii_alphabetic()).next()?;
    (!color.is_empty()).then_some(color)
}

#[derive(Default, Serialize)]
struct DreamCost {
    calls: usize,
    input_tokens: u32,
    output_tokens: u32,
    elapsed_us: u128,
}

// Generate only from already scored feedback. Exercise extraction, publication
// and subsequent prompt preparation with the real project Dream pipeline.
async fn dream(
    root: &Path,
    memory: &MemoryStore,
    session: &mut Session,
    feedback: &str,
    counter: &impl TokenCounter,
) -> DreamCost {
    let start = Instant::now();
    let project = ProjectId::parse(PROJECT).unwrap();
    let store = Arc::new(SessionStoreV2::new(root.to_owned()).await.unwrap());
    session.conversation_summary =
        Some(bamboo_agent_core::ConversationSummary::new(feedback, 2, 32));
    store.save_session(session).await.unwrap();
    let extraction = json!({
        "candidates": [{
            "title": "Atlas palette", "type": "project", "scope": "project",
            "content": feedback, "tags": ["palette"], "session_id": "source-session-0001"
        }],
        "ledger_candidates": []
    })
    .to_string();
    let notebook = format!("## Current durable context\n- {feedback}\n\n## Cross-session patterns\n- None\n\n## Active threads to remember\n- None\n\n## Stable constraints and preferences\n- None\n\n## Open risks or questions\n- None");
    let output_tokens = counter.count_text(&notebook) + counter.count_text(&extraction);
    let provider = Arc::new(SequenceProvider::new(vec![extraction, notebook]));
    let context = AutoDreamContext {
        session_store: store.clone(),
        storage: store,
        memory: memory.for_project(&project),
        provider: provider.clone(),
        config: Arc::new(RwLock::new(config_with_memory(
            bamboo_config::MemoryConfig {
                background_model: Some(MODEL.to_owned()),
                auto_dream_enabled: true,
                ..Default::default()
            },
        ))),
        provider_registry: test_registry(),
    };
    let result = run_project_auto_dream_once_for_project(&context, &project)
        .await
        .unwrap()
        .expect("project Dream ran");
    assert_eq!(result.used_model, MODEL);
    let requests = provider.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert!(requests.iter().all(|(_, prompt)| prompt.contains(feedback)));
    let input_tokens = requests
        .iter()
        .map(|(system, prompt)| counter.count_text(system) + counter.count_text(prompt))
        .sum();
    DreamCost {
        calls: requests.len(),
        input_tokens,
        output_tokens,
        elapsed_us: start.elapsed().as_micros(),
    }
}

#[derive(Serialize)]
struct Trial {
    round: usize,
    kind: &'static str,
    actual: Option<String>,
    success: bool,
    failure: Option<&'static str>,
    recall_hit: Option<bool>,
    irrelevant_hint: Option<bool>,
    old_answer: Option<bool>,
    lesson_present: bool,
    dream_present: bool,
    prompt_us: u128,
    task_tokens: u32,
    feedback_tokens: u32,
    memory_tokens: u32,
    dream: DreamCost,
}

async fn run(arm: Arm, cases: &[Task], counter: &impl TokenCounter) -> Vec<Trial> {
    let root = tempfile::tempdir().unwrap();
    let memory = MemoryStore::new(root.path().join("jiandu"));
    let scoped = memory.for_project(&ProjectId::parse(PROJECT).unwrap());
    let mut active: Option<String> = None;
    let mut trials = Vec::new();
    let mut spent = 0;
    for (index, task) in cases.iter().enumerate() {
        let mut session = Session::new(format!("learning-{index:02}"), MODEL);
        session.set_project_id_meta(task.project.to_owned());
        session.add_message(Message::user(task.request));
        let start = Instant::now();
        refresh_external_memory_context(
            &mut session,
            Default::default(),
            None,
            None,
            (arm != Arm::Stateless).then_some(&memory),
            None,
        )
        .await;
        let prompt_us = start.elapsed().as_micros();
        let lessons = session.lesson_context.as_deref().unwrap_or_default();
        let notebook = session.project_dream_context.as_deref().unwrap_or_default();
        let text = format!("{lessons}\n{notebook}");
        let lesson_present = !lessons.is_empty();
        let dream_present = !notebook.is_empty();
        let actual = answer(task.request, &text);
        let success = actual == task.expected;
        let recall_hit = task
            .expected
            .filter(|_| index > 0)
            .map(|v| text.contains(&rule(v)));
        let has_rule = [OLD, NEW].iter().any(|v| text.contains(&rule(v)));
        let failure = if success {
            None
        } else if active.is_none() {
            Some("not_written")
        } else if !has_rule {
            Some("not_retrieved")
        } else if actual.is_none() || recall_hit == Some(true) {
            Some("not_used")
        } else {
            Some("wrong_evidence")
        };
        let memory_tokens = counter.count_text(lessons) + counter.count_text(notebook);
        let task_tokens = counter.count_text(task.request)
            + memory_tokens
            + counter.count_text(actual.unwrap_or("unknown"));
        assert!(task_tokens <= TASK_BUDGET);

        // The new answer is only supplied after recording this round's result.
        // Run one Dream cycle after initial learning, then measure whether the
        // prior answer resurfaces after correction without another cycle.
        let mut cost = DreamCost::default();
        let mut feedback_tokens = 0;
        if let Some(color) = task.feedback {
            let feedback = rule(color);
            feedback_tokens = counter.count_text(&feedback);
            session.add_message(Message::user(&feedback));
            if arm != Arm::Stateless {
                if let Some(old) = active.take() {
                    scoped
                        .record_feedback(
                            MemoryScope::Project,
                            &old,
                            "withdraw",
                            Feedback::Corrected,
                        )
                        .await
                        .unwrap();
                }
                let proposal = scoped
                    .reflect(
                        MemoryScope::Project,
                        &session.id,
                        Experience {
                            kind: LearningKind::Procedure,
                            title: "Atlas palette".into(),
                            content: feedback.clone(),
                            triggers: vec!["badge".into()],
                        },
                    )
                    .await
                    .unwrap();
                scoped
                    .record_feedback(
                        MemoryScope::Project,
                        &proposal.id,
                        &session.id,
                        Feedback::Confirmed,
                    )
                    .await
                    .unwrap();
                active = Some(proposal.id);
                if arm == Arm::Dream && index == 0 {
                    cost = dream(root.path(), &memory, &mut session, &feedback, counter).await;
                }
            }
        }
        spent += task_tokens + feedback_tokens + cost.input_tokens + cost.output_tokens;
        assert!(spent <= ARM_BUDGET);
        trials.push(Trial {
            round: index + 1,
            kind: task.kind,
            actual: actual.map(str::to_owned),
            success,
            failure,
            recall_hit,
            irrelevant_hint: task.expected.is_none().then_some(has_rule),
            lesson_present,
            dream_present,
            old_answer: (task.expected == Some(NEW)).then_some(actual == Some(OLD)),
            prompt_us,
            task_tokens,
            feedback_tokens,
            memory_tokens,
            dream: cost,
        });
    }
    trials
}

fn report(arm: Arm, rows: &[Trial], baseline: &[Trial]) -> serde_json::Value {
    assert_eq!(rows.len(), baseline.len());
    let gains: Vec<_> = rows
        .iter()
        .zip(baseline)
        .map(|(row, base)| {
            assert_eq!(row.kind, base.kind);
            i32::from(row.success) - i32::from(base.success)
        })
        .collect();
    let fraction = |sample: fn(&Trial) -> Option<bool>| {
        let mut total = 0;
        let mut hits = 0;
        for value in rows.iter().filter_map(sample) {
            total += 1;
            hits += usize::from(value);
        }
        (total > 0).then(|| hits as f64 / total as f64)
    };
    json!({
        "arm":arm, "trials":rows, "paired_delta":gains,
        "success_rate":rows.iter().filter(|r| r.success).count() as f64 / rows.len() as f64,
        "paired_gain":gains.iter().sum::<i32>() as f64 / rows.len() as f64,
        "retrieval_coverage":fraction(|r| r.recall_hit),
        "irrelevant_hint_rate":fraction(|r| r.irrelevant_hint),
        "old_answer_rate":fraction(|r| r.old_answer),
        "cold_prompt_us":rows[0].prompt_us,
        "warm_mean_prompt_us":rows[1..].iter().map(|r| r.prompt_us).sum::<u128>() / (rows.len()-1) as u128,
        "memory_tokens":rows.iter().map(|r| r.memory_tokens).sum::<u32>(),
        "estimated_total_tokens":rows.iter().map(|r| r.task_tokens+r.feedback_tokens+r.dream.input_tokens+r.dream.output_tokens).sum::<u32>(),
    })
}

#[tokio::test]
async fn paired_session_learning() {
    let cases = tasks();
    let counter = TiktokenTokenCounter::default();
    let baseline = run(Arm::Stateless, &cases, &counter).await;
    let lessons = run(Arm::Jiandu, &cases, &counter).await;
    let notebook = run(Arm::Dream, &cases, &counter).await;
    let fixture = serde_json::to_value(&cases).unwrap();
    let data = serde_json::to_vec(&fixture).unwrap();
    let plugin: serde_json::Value =
        serde_json::from_str(bamboo_memory::memory_store::OFFICIAL_JIANDU_JSON).unwrap();
    let results = json!({
        "pinned_jiandu":plugin["release"]["version"], "token_estimator":"TiktokenTokenCounter",
        "schema":1, "model":MODEL, "arm_budget":ARM_BUDGET, "task_budget":TASK_BUDGET,
        "fixture_sha256":hex::encode(Sha256::digest(data)), "tasks":fixture,
        "arms":[report(Arm::Stateless,&baseline,&baseline),report(Arm::Jiandu,&lessons,&baseline),report(Arm::Dream,&notebook,&baseline)]
    });
    println!("BAMBOO_LEARNING_V1 {results}");
    assert!(baseline
        .iter()
        .all(|row| row.actual.is_none() && row.memory_tokens == 0));
    for arm in [&lessons, &notebook] {
        assert_eq!(arm[0].actual, None);
        assert_eq!(arm[1].actual.as_deref(), Some(OLD));
        assert!(arm[5].success && arm[5].irrelevant_hint == Some(false));
        assert!(arm[4].success);
    }
    assert_eq!(lessons[7].actual.as_deref(), Some(NEW));
    assert_eq!(notebook[2].actual.as_deref(), Some(OLD));
    assert_eq!(notebook[0].dream.calls, 2);
    assert!(notebook[2].dream_present);
    assert!(lessons[1].lesson_present);
    assert!(lessons.iter().all(|row| !row.dream_present));
    assert!(lessons.iter().all(|row| row.dream.calls == 0));
}
