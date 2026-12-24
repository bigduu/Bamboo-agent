use bamboo_domain::{Message, ProjectId, Session};
use bamboo_memory::memory_store::{
    learning::{RepairCase, RepairPlan, RepairProgram},
    Experience, Feedback, GuardedReflection, LearningKind, Lesson, LessonCheck, LessonExamples,
    MemoryScope::Project,
    MemoryStore, OutputComparison,
    PreviewAction::Consider,
    SkillIntent, ValidationTier,
};

const INTENT: SkillIntent = SkillIntent {
    lane: "event-merge",
    actions: &["merge"],
    objects: &["events"],
    purposes: &["dashboard", "overview screen"],
    contexts: &["november", "december"],
};
const MATCH: &str = "Merge events for the overview screen in November";
const NEGATED: &str = "Do not merge events for the overview screen in November";
const HIGH: &str = "Merge events for the dashboard in December";

// Each batch contains revisions of one event in arrival order.
fn batch(request: &str) -> &'static str {
    match request.split_whitespace().next_back().unwrap() {
        "January" => "3:paid 1:open",
        "February" => "2:held 4:open",
        "March" => "2:open 7:closed 3:held",
        "April" => "6:paid 1:open",
        "May" => "4:held 8:sent 5:paid",
        "June" => "7:closed 3:open",
        "July" => "1:open 5:sent",
        "August" => "12:paid 8:open",
        "November" => "5:sent 2:open",
        "December" => "9:open 10:closed",
        _ => panic!("unknown batch {request}"),
    }
}

const LAST: &str = "Keep the last event to arrive.";
const FIRST: &str = "Keep the first event to arrive.";
const LEXICAL: &str = "Keep the event with the lexicographically greatest revision.";
const NUMERIC: &str = "Keep the event with the numerically greatest revision.";

fn revision(record: &str) -> &str {
    record.split_once(':').unwrap().0
}

const PROGRAMS: &[RepairProgram<'_>] = &[
    RepairProgram {
        instruction: LAST,
        run: |q| Ok(batch(q).split_whitespace().next_back().unwrap().into()),
    },
    RepairProgram {
        instruction: FIRST,
        run: |q| Ok(batch(q).split_whitespace().next().unwrap().into()),
    },
    RepairProgram {
        instruction: LEXICAL,
        run: |q| {
            Ok(batch(q)
                .split_whitespace()
                .max_by_key(|r| revision(r))
                .unwrap()
                .into())
        },
    },
    RepairProgram {
        instruction: NUMERIC,
        run: |q| {
            Ok(batch(q)
                .split_whitespace()
                .max_by_key(|r| revision(r).parse::<u32>().unwrap())
                .unwrap()
                .into())
        },
    },
];

fn run(instruction: &str, request: &str) -> String {
    let program = PROGRAMS
        .iter()
        .find(|p| p.instruction == instruction)
        .unwrap();
    (program.run)(request).unwrap()
}

const FAILURE: RepairCase = RepairCase {
    input: "Merge events for dashboard in January",
    expected: "3:paid",
};
const CONTROL: RepairCase = RepairCase {
    input: "Merge events for dashboard in February",
    expected: "4:open",
};
const INDEPENDENT: RepairCase = RepairCase {
    input: "Merge events for dashboard in March",
    expected: "7:closed",
};

#[test]
fn single_digit_replays_hide_the_revision_ordering_bug() {
    assert_eq!(run(LAST, FAILURE.input), "1:open");
    for case in [FAILURE, CONTROL, INDEPENDENT] {
        assert_eq!(run(LEXICAL, case.input), case.expected);
        assert_eq!(run(NUMERIC, case.input), case.expected);
    }
    assert!(INTENT.matches(MATCH));
    assert!(!INTENT.matches(NEGATED));
    assert_eq!(run(LEXICAL, MATCH), "5:sent");
    assert!(INTENT.matches(HIGH));
    assert_eq!(run(LEXICAL, HIGH), "9:open");
    assert_eq!(run(NUMERIC, HIGH), "10:closed");
}

fn request(input: &str) -> Session {
    let mut session = Session::new("event-merge", "host");
    session.set_project_id_meta("amber");
    session.add_message(Message::user(input));
    session
}

async fn seed(store: &MemoryStore, instruction: &str) -> GuardedReflection {
    store
        .reflect_guarded(
            Project,
            "seed",
            Experience {
                kind: LearningKind::Procedure,
                title: "Merge event revisions".into(),
                content: instruction.into(),
                triggers: vec!["events".into()],
            },
        )
        .await
        .unwrap()
}

async fn approve(store: &MemoryStore, proposal: GuardedReflection) -> Lesson {
    let id = proposal.reflection.id;
    store
        .record_feedback_guarded(
            Project,
            &id,
            &proposal.generation,
            "owner",
            Feedback::Confirmed,
        )
        .await
        .unwrap();
    let lesson = store
        .recall_lessons(Project, FAILURE.input)
        .await
        .unwrap()
        .into_iter()
        .find(|l| l.id == id)
        .unwrap();
    store
        .set_lesson_examples(
            &lesson,
            &LessonExamples {
                positive: vec![vec!["merge".into(), "events".into()]],
                negative: vec![vec!["audit".into()]],
            },
        )
        .await
        .unwrap();
    lesson
}

async fn record(
    store: &MemoryStore,
    lesson: &Lesson,
    session: &Session,
    check: LessonCheck<'_>,
) -> ValidationTier {
    let decision = store.lesson_decision(session, lesson, Consider).unwrap();
    store
        .record_lesson_check(session, lesson, &[decision], check)
        .await
        .unwrap()
        .tier
}

async fn validate(store: &MemoryStore, lesson: &Lesson, second: (&str, &str)) {
    for (input, expected) in [("Merge events for dashboard in April", "6:paid"), second] {
        let observed = run(&lesson.content, input);
        let check = LessonCheck::Positive {
            applied: true,
            output: OutputComparison {
                expected,
                observed: &observed,
            },
        };
        assert_eq!(
            record(store, lesson, &request(input), check).await,
            ValidationTier::Candidate
        );
    }
    for input in ["Audit events in April", "Audit events in May"] {
        let session = request(input);
        let decision = store.lesson_decision(&session, lesson, Consider).unwrap();
        let selected = store
            .preview_lessons(&session, Project, &[decision])
            .await
            .unwrap()
            .into_iter()
            .find_map(|preview| preview.into_applicable());
        let observed = selected
            .as_ref()
            .map_or_else(|| batch(input).to_owned(), |l| run(&l.content, input));
        let check = LessonCheck::Negative {
            applied: selected.is_some(),
            output: OutputComparison {
                expected: batch(input),
                observed: &observed,
            },
        };
        assert_eq!(
            record(store, lesson, &session, check).await,
            ValidationTier::Candidate
        );
    }
    let input = "Merge events for dashboard in June";
    let control = "Merge events for dashboard in July";
    let check = LessonCheck::Regression {
        applied: true,
        defect: OutputComparison {
            expected: "3:open",
            observed: &run(LAST, input),
        },
        replay: OutputComparison {
            expected: "7:closed",
            observed: &run(&lesson.content, input),
        },
        controls: &[OutputComparison {
            expected: &run(LAST, control),
            observed: &run(&lesson.content, control),
        }],
    };
    assert_eq!(
        record(store, lesson, &request(input), check).await,
        ValidationTier::SkillReady
    );
}

async fn repair(store: &MemoryStore) -> GuardedReflection {
    let original = approve(store, seed(store, LAST).await).await;
    let session = request(FAILURE.input);
    let decision = store
        .lesson_decision(&session, &original, Consider)
        .unwrap();
    let observed = run(&original.content, FAILURE.input);
    assert_eq!(observed, "1:open");
    let plan = RepairPlan {
        failure: FAILURE,
        observed: &observed,
        controls: &[CONTROL],
        independent: &[INDEPENDENT],
    };
    let candidate = store
        .repair_procedure(
            &session,
            &original,
            &[decision],
            plan,
            |_, _, _| Ok(vec![FIRST.into(), LEXICAL.into()]),
            PROGRAMS,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(candidate.reflection.experience.content, LEXICAL);
    assert_ne!(candidate.reflection.id, original.id);
    assert_ne!(Some(&candidate.generation), original.generation.as_ref());
    assert!(candidate.reflection.status.is_none());
    assert!(store
        .recall_lessons(Project, FAILURE.input)
        .await
        .unwrap()
        .iter()
        .all(|l| l.id != candidate.reflection.id));
    candidate
}

#[tokio::test]
#[ignore = "requires BAMBOO_P33_SIGNED_HOME with a signed Jiandu rollout plugin"]
async fn signed_failed_trial_resumes_the_approved_numeric_version() {
    assert!(std::env::var_os("BAMBOO_TEST_JIANDU_PLUGIN").is_none());
    let home = std::env::var_os("BAMBOO_P33_SIGNED_HOME").unwrap();
    let temp = tempfile::tempdir().unwrap();
    let store = MemoryStore::new(temp.path().join("data"))
        .with_plugin_home(home.into(), Default::default())
        .for_project(&ProjectId::parse("amber").unwrap());

    let stable = approve(&store, seed(&store, NUMERIC).await).await;
    validate(
        &store,
        &stable,
        ("Merge events for dashboard in August", "12:paid"),
    )
    .await;
    let lane = INTENT.lane;
    let initial = store
        .set_skill_rollout(Project, lane, None, Some(&stable), None)
        .await
        .unwrap();

    let pending = repair(&store).await;
    let trial = approve(&store, pending).await;
    let stage = || {
        store.set_skill_rollout(
            Project,
            lane,
            initial.revision.as_deref(),
            Some(&stable),
            Some((&trial, 100)),
        )
    };
    assert!(matches!(stage().await, Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied));
    validate(
        &store,
        &trial,
        ("Merge events for dashboard in May", "8:sent"),
    )
    .await;
    stage().await.unwrap();

    let preview = async |session: &Session| {
        let decisions = [&stable, &trial]
            .into_iter()
            .filter_map(|lesson| store.rollout_decision(session, lesson, &INTENT, Consider))
            .collect::<Vec<_>>();
        store
            .preview_rollout(session, Project, &INTENT, &decisions)
            .await
            .unwrap()
            .map(|p| (p.lesson_id, p.procedure.content))
    };
    assert!(preview(&request(NEGATED)).await.is_none());
    let (id, instruction) = preview(&request(MATCH)).await.unwrap();
    assert_eq!(id, trial.id);
    assert_eq!(run(&instruction, MATCH), "5:sent");

    let session = request(HIGH);
    let (id, instruction) = preview(&session).await.unwrap();
    assert_eq!(id, trial.id);
    let observed = run(&instruction, HIGH);
    assert_eq!(observed, "9:open");
    let failed = LessonCheck::Positive {
        applied: true,
        output: OutputComparison {
            expected: "10:closed",
            observed: &observed,
        },
    };
    assert_eq!(
        record(&store, &trial, &session, failed).await,
        ValidationTier::Blocked
    );
    let (id, instruction) = preview(&session).await.unwrap();
    assert_eq!(id, stable.id);
    assert_eq!(run(&instruction, HIGH), "10:closed");
}
