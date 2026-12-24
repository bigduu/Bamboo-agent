use super::*;
use crate::memory_store::{
    CorrectionAction, CorrectionStatus, DurableMemoryStatus, ExposedLesson, Feedback, LessonCheck,
    LessonExamples, LessonExposure, OutputComparison, ProcedureCorrection, ValidationTier,
};
use bamboo_domain::{Message, ProjectId};
use MemoryScope::Project;
use PreviewAction::*;

const POLICY: SkillIntent = SkillIntent {
    lane: "shipping",
    actions: &["export"],
    objects: &["ledger"],
    purposes: &["receiving", "intake team"],
    contexts: &[],
};
const QUERY: &str = "Export the ledger for the intake team.";
const FIX: OutputComparison = OutputComparison {
    expected: "ABC",
    observed: "ABC",
};
const RAW: OutputComparison = OutputComparison {
    expected: "abc",
    observed: "abc",
};

fn request(text: &str) -> Session {
    let mut session = Session::new("training", "host");
    session.set_project_id_meta("amber");
    session.add_message(Message::user(text));
    session
}

fn signed(temp: &tempfile::TempDir) -> MemoryStore {
    assert!(std::env::var_os("BAMBOO_TEST_JIANDU_PLUGIN").is_none());
    let home = std::env::var_os("BAMBOO_P33_SIGNED_HOME").unwrap();
    MemoryStore::new(temp.path().join("data"))
        .with_plugin_home(home.into(), Default::default())
        .for_project(&ProjectId::parse("amber").unwrap())
}

fn negative() -> LessonCheck<'static> {
    LessonCheck::Negative {
        applied: false,
        output: RAW,
    }
}

async fn record(
    store: &MemoryStore,
    lesson: &Lesson,
    query: &str,
    check: LessonCheck<'_>,
) -> ValidationTier {
    let session = request(query);
    let decision = store.lesson_decision(&session, lesson, Consider).unwrap();
    store
        .record_lesson_check(&session, lesson, &[decision], check)
        .await
        .unwrap()
        .tier
}

async fn procedure(store: &MemoryStore, instruction: &str) -> Lesson {
    let proposed = store
        .propose_correction(
            &request(QUERY),
            Project,
            ProcedureCorrection {
                title: "Ledger export",
                instruction,
                triggers: vec!["ledger".into()],
                original: "abc",
                fix: FIX,
            },
        )
        .await
        .unwrap();
    let id = proposed.reflection.id;
    store
        .record_feedback_guarded(
            Project,
            &id,
            &proposed.generation,
            "owner",
            Feedback::Confirmed,
        )
        .await
        .unwrap();
    let lesson = store
        .recall_lessons(Project, QUERY)
        .await
        .unwrap()
        .into_iter()
        .find(|l| l.id == id)
        .unwrap();
    store
        .set_lesson_examples(
            &lesson,
            &LessonExamples {
                positive: vec![vec!["ledger".into(), "export".into()]],
                negative: vec![vec!["font".into()]],
            },
        )
        .await
        .unwrap();
    let positive = || LessonCheck::Positive {
        applied: true,
        output: FIX,
    };
    for (query, check) in [
        (QUERY, positive()),
        ("Export ledger to receiving", positive()),
        ("Export font", negative()),
        ("Export ledger font", negative()),
    ] {
        record(store, &lesson, query, check).await;
    }
    assert!(store
        .set_skill_rollout(Project, "unready", None, Some(&lesson), None)
        .await
        .is_err());
    let regression = LessonCheck::Regression {
        applied: true,
        defect: RAW,
        replay: FIX,
        controls: &[RAW],
    };
    assert_eq!(
        record(store, &lesson, "Export the ledger to receiving", regression).await,
        ValidationTier::SkillReady
    );
    lesson
}

#[test]
fn percentage_sampling_keeps_a_session_on_the_same_revision_as_messages_change() {
    let mut state = SkillRollout::decode(json!({
        "revision":"r",
        "stable":{"id":"stable","generation":"one"},
        "trial":{"id":"trial","generation":"two"},
        "percent":50,
    }))
    .unwrap();
    let mut selections = std::collections::HashSet::new();
    for n in 0..64 {
        let mut input = PreviewInput {
            root: "memory".into(),
            birth: format!("session-{n}"),
            input_id: "before".into(),
            input_digest: [0; 32],
            locator: "amber".into(),
        };
        state.percent = 50;
        let selected = state.select(&input, POLICY.lane).unwrap().id.clone();
        input.input_id = "after".into();
        input.input_digest = [1; 32];
        assert_eq!(state.select(&input, POLICY.lane).unwrap().id, selected);
        state.percent = if selected == "trial" { 75 } else { 25 };
        assert_eq!(state.select(&input, POLICY.lane).unwrap().id, selected);
        selections.insert(selected);
    }
    assert!(selections.contains("stable") && selections.contains("trial"));
}

#[test]
fn malformed_rollout_cannot_select_a_revision() {
    let item = json!({"id":"one","generation":"current"});
    for bad in [
        json!({"revision":null,"stable":item,"trial":null,"percent":0}),
        json!({"revision":"","stable":null,"trial":null,"percent":0}),
        json!({"revision":"r","stable":item,"percent":0}),
        json!({"revision":"r","stable":null,"trial":item,"percent":42}),
        json!({"revision":"r","stable":item,"trial":item,"percent":100}),
        json!({"revision":"r","stable":item,"trial":null,"percent":1}),
        json!({"revision":"r","stable":["one","current"],"trial":null,"percent":0}),
        json!({"revision":"r","stable":{"id":"one","generation":" "},"trial":null,"percent":0}),
        json!({"revision":"r","stable":item,"trial":{"id":"two","generation":"new"},"percent":101}),
    ] {
        assert!(SkillRollout::decode(bad).is_err());
    }
}

#[tokio::test]
#[ignore = "requires a signed P3.2 registry without skill rollout"]
async fn signed_pre_rollout_plugin() {
    let temp = tempfile::tempdir().unwrap();
    let store = signed(&temp);
    let session = request(QUERY);
    let lesson = procedure(&store, "Uppercase ledger codes.").await;
    let allow = store.lesson_decision(&session, &lesson, Consider).unwrap();
    assert!(store
        .preview_skill(&session, &lesson, &[allow])
        .await
        .unwrap()
        .is_some());
    assert!(
        matches!(store.set_skill_rollout(Project,POLICY.lane,None,Some(&lesson),None).await,Err(e) if e.kind()==io::ErrorKind::Unsupported)
    );
    let decision = store
        .rollout_decision(&session, &lesson, &POLICY, Consider)
        .unwrap();
    assert!(store
        .preview_rollout(&session, Project, &POLICY, &[decision])
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
#[ignore = "requires an isolated signed P3.3 registry"]
async fn signed_skill_rollout() {
    let temp = tempfile::tempdir().unwrap();
    let store = signed(&temp);
    let stable = procedure(&store, "Uppercase ledger codes.").await;
    let trial = procedure(&store, "Uppercase ledger codes and trim whitespace.").await;
    let lane = POLICY.lane;
    let session = request(QUERY);
    let approve = |lesson| {
        store
            .rollout_decision(&session, lesson, &POLICY, Consider)
            .unwrap()
    };
    let preview = async |choices: &[LessonDecision]| {
        store
            .preview_rollout(&session, Project, &POLICY, choices)
            .await
            .unwrap()
            .map(|s| s.lesson_id)
    };
    assert_eq!(preview(&[approve(&stable)]).await, None);
    let first = store
        .set_skill_rollout(Project, lane, None, Some(&stable), None)
        .await
        .unwrap();
    assert_eq!(
        preview(&[approve(&stable)]).await.as_ref(),
        Some(&stable.id)
    );
    assert!(store
        .set_skill_rollout(Project, lane, None, Some(&trial), None)
        .await
        .is_err());
    let full = store
        .set_skill_rollout(
            Project,
            lane,
            first.revision.as_deref(),
            Some(&stable),
            Some((&trial, 100)),
        )
        .await
        .unwrap();
    assert_ne!(first.revision, full.revision);
    assert_eq!(preview(&[approve(&stable)]).await, None);
    assert_eq!(
        preview(&[approve(&stable), approve(&trial)]).await.as_ref(),
        Some(&trial.id)
    );
    let other = SkillIntent {
        lane: "other",
        ..POLICY
    };
    store
        .set_skill_rollout(Project, other.lane, None, Some(&trial), None)
        .await
        .unwrap();
    assert!(store
        .preview_rollout(&session, Project, &other, &[approve(&trial)])
        .await
        .unwrap()
        .is_none());
    assert!(store
        .preview_skill(&session, &trial, &[approve(&trial)])
        .await
        .unwrap()
        .is_none());
    assert!(
        matches!(store.record_lesson_check(&session,&trial,&[approve(&trial)],negative()).await,Err(e) if e.kind()==io::ErrorKind::PermissionDenied)
    );
    assert_eq!(
        preview(&[store.lesson_decision(&session, &trial, Consider).unwrap()]).await,
        None
    );
    let mut newer = session.clone();
    newer.add_message(Message::user(QUERY));
    assert!(store
        .preview_rollout(&newer, Project, &POLICY, &[approve(&trial)])
        .await
        .unwrap()
        .is_none());
    for veto in [Correction, TemporaryOverride, Reversal] {
        let deny = store.lesson_decision(&session, &trial, veto).unwrap();
        assert_eq!(
            preview(&[approve(&stable), approve(&trial), deny]).await,
            None
        );
    }
    let restarted = signed(&temp);
    assert_eq!(
        record(
            &restarted,
            &trial,
            "export ledger with lowercase code",
            negative()
        )
        .await,
        ValidationTier::Blocked
    );
    assert_eq!(preview(&[approve(&trial)]).await, None);
    assert_eq!(
        preview(&[approve(&stable)]).await.as_ref(),
        Some(&stable.id)
    );
    let revision = full.revision.as_deref();
    assert!(store
        .set_skill_rollout(Project, lane, revision, Some(&stable), Some((&trial, 1)))
        .await
        .is_err());
    let disabled = disable_while_withdrawing(&store, &restarted, &session, &stable).await;
    assert_ne!(disabled.revision, full.revision);
    assert_eq!(preview(&[approve(&stable)]).await, None);
}

async fn disable_while_withdrawing(
    store: &MemoryStore,
    other: &MemoryStore,
    session: &Session,
    lesson: &Lesson,
) -> SkillRollout {
    let mut session = session.clone();
    let input = session.messages.last().unwrap();
    let reply = Message::assistant("Done", None);
    store.record_lesson_exposure(LessonExposure {
        session_id: session.id.clone(),
        session_birth: session.created_at,
        input_id: input.id.clone(),
        reply_id: reply.id.clone(),
        input_sha256: LessonExposure::message_digest(input),
        reply_sha256: LessonExposure::message_digest(&reply),
        round_id: "round".into(),
        project_id: session.project_id_meta(),
        section_id: None,
        items: vec![ExposedLesson {
            lesson_id: lesson.id.clone(),
            title: lesson.title.clone(),
            generation: lesson.generation.clone(),
            scope: Project,
        }],
    });
    session.add_message(reply.clone());
    let target = store
        .corrections_for_reply(&session, &reply.id)
        .await
        .unwrap()
        .remove(0)
        .target;
    let blocked = store.store.block_exchanges().await;
    let withdraw =
        || store.apply_correction(&session, &reply.id, &target, CorrectionAction::Withdraw);
    assert_eq!(withdraw().await.unwrap(), CorrectionStatus::Pending);
    let masked = other.skill_rollout(Project, POLICY.lane).await.unwrap();
    assert!(masked.stable.is_none());
    let disabled = other
        .set_skill_rollout(Project, POLICY.lane, masked.revision.as_deref(), None, None)
        .await
        .unwrap();
    drop(blocked);
    let delivered = tokio::time::timeout(std::time::Duration::from_secs(20), async {
        loop {
            let status = withdraw().await.unwrap();
            if status != CorrectionStatus::Pending {
                break status;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(delivered, CorrectionStatus::Withdrawn);
    let current = other.read_lesson(Project, &lesson.id).await.unwrap();
    assert_eq!(
        current.reflection.status,
        Some(DurableMemoryStatus::Contradicted)
    );
    disabled
}
