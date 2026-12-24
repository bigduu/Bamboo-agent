use super::*;
use crate::memory_store::{Feedback, LessonExamples, PreviewAction::*};
use bamboo_domain::{Message, ProjectId};
use MemoryScope::{Project, Section};
use ValidationTier::*;

const FIX: OutputComparison<'static> = OutputComparison {
    expected: "reject",
    observed: "reject",
};
const ACCEPT: OutputComparison<'static> = OutputComparison {
    expected: "accept",
    observed: "accept",
};
const QUERY: &str = "import missing key";

fn correction() -> ProcedureCorrection<'static> {
    ProcedureCorrection {
        title: "Required data",
        instruction: "Reject an import with missing required fields.",
        triggers: vec!["import".into()],
        original: "accept",
        fix: FIX,
    }
}

fn request(text: &str) -> Session {
    let mut session = Session::new("training", "host");
    session.set_project_id_meta("amber");
    session.add_message(Message::user(text));
    session
}

fn positive() -> LessonCheck<'static> {
    LessonCheck::Positive {
        applied: true,
        output: FIX,
    }
}

fn negative() -> LessonCheck<'static> {
    LessonCheck::Negative {
        applied: false,
        output: ACCEPT,
    }
}

fn regression() -> LessonCheck<'static> {
    LessonCheck::Regression {
        applied: true,
        defect: ACCEPT,
        replay: FIX,
        controls: &[ACCEPT],
    }
}

#[test]
fn case_identity_depends_only_on_input_and_failures_never_pass() {
    use PreviewOutcome::*;
    let success = positive().evaluate(QUERY, Applicable).unwrap();
    assert!(success.passed);
    let failed = OutputComparison {
        observed: "accept",
        ..FIX
    };
    for case in [
        negative(),
        LessonCheck::Positive {
            applied: false,
            output: FIX,
        },
        LessonCheck::Positive {
            applied: true,
            output: failed,
        },
        LessonCheck::Regression {
            applied: true,
            defect: failed,
            replay: FIX,
            controls: &[ACCEPT],
        },
        LessonCheck::Regression {
            applied: true,
            defect: ACCEPT,
            replay: FIX,
            controls: &[failed],
        },
        LessonCheck::Regression {
            applied: true,
            defect: ACCEPT,
            replay: FIX,
            controls: &[],
        },
    ] {
        let result = case.evaluate(QUERY, Applicable).unwrap();
        assert!(!result.passed);
        assert_eq!(result.case_id, success.case_id);
    }
    assert!(!negative().evaluate(QUERY, Unknown).unwrap().passed);
    assert!(
        !LessonCheck::Negative {
            applied: false,
            output: failed
        }
        .evaluate(QUERY, Excluded)
        .unwrap()
        .passed
    );
    assert!(positive().evaluate(QUERY, Vetoed).is_err());
    let wire = serde_json::to_value(success).unwrap();
    assert_eq!(wire.as_object().unwrap().len(), 3);
    assert!(!wire.to_string().contains(QUERY));
    assert!(!wire.to_string().contains("reject"));
}

#[test]
fn invalid_grades_cannot_authorize_display() {
    for value in [
        r#"["skill_ready",2,2,1]"#,
        r#"{"tier":{"skill_ready":null},"positive":2,"negative":2,"regression":1}"#,
        r#"{"tier":"skill_ready"}"#,
        r#"{"tier":"skill_ready","positive":2,"negative":2,"regression":0}"#,
        r#"{"tier":"skill_ready","positive":254,"negative":2,"regression":1}"#,
        r#"{"tier":"skill_ready","positive":4294967295,"negative":2,"regression":1}"#,
        r#"{"tier":"verified","positive":2,"negative":0,"regression":1}"#,
        r#"{"tier":"future","positive":2,"negative":2,"regression":1}"#,
    ] {
        assert!(LessonValidation::decode(serde_json::from_str(value).unwrap()).is_err());
    }
}

#[tokio::test]
async fn proposal_requires_a_valid_scope_request_and_corrected_result() {
    let temp = tempfile::tempdir().unwrap();
    let store = MemoryStore::new(temp.path()).for_project(&ProjectId::parse("amber").unwrap());
    let session = request(QUERY);
    for scope in [MemoryScope::Session, MemoryScope::Global, Section] {
        assert!(
            matches!(store.propose_correction(&session, scope, correction()).await,
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied)
        );
    }
    for bad in [
        ProcedureCorrection {
            fix: ACCEPT,
            ..correction()
        },
        ProcedureCorrection {
            fix: OutputComparison {
                observed: "incorrect",
                ..FIX
            },
            ..correction()
        },
        ProcedureCorrection {
            title: " ",
            ..correction()
        },
        ProcedureCorrection {
            title: &"a".repeat(161),
            ..correction()
        },
        ProcedureCorrection {
            instruction: &"a".repeat(1001),
            ..correction()
        },
        ProcedureCorrection {
            triggers: vec![" ".into()],
            ..correction()
        },
    ] {
        assert!(
            matches!(store.propose_correction(&session, Project, bad).await,
            Err(e) if e.kind() == io::ErrorKind::InvalidInput)
        );
    }
}

fn signed_store(temp: &tempfile::TempDir) -> MemoryStore {
    assert!(std::env::var_os("BAMBOO_TEST_JIANDU_PLUGIN").is_none());
    let home = std::env::var_os("BAMBOO_B8_SIGNED_HOME").unwrap();
    MemoryStore::new(temp.path().join("data"))
        .with_plugin_home(home.into(), Default::default())
        .for_section(
            &ProjectId::parse("amber").unwrap(),
            &SectionId::parse("team").unwrap(),
        )
}

async fn confirm(store: &MemoryStore, proposal: GuardedReflection) -> Lesson {
    let id = proposal.reflection.id;
    assert!(proposal.reflection.status.is_none());
    assert!(store
        .recall_lessons(Section, QUERY)
        .await
        .unwrap()
        .is_empty());
    store
        .record_feedback_guarded(
            Section,
            &id,
            &proposal.generation,
            "owner",
            Feedback::Confirmed,
        )
        .await
        .unwrap();
    store
        .recall_lessons(Section, QUERY)
        .await
        .unwrap()
        .remove(0)
}

async fn examples(store: &MemoryStore, lesson: &Lesson) {
    store
        .set_lesson_examples(
            lesson,
            &LessonExamples {
                positive: vec![vec!["import".into(), "missing".into()]],
                negative: vec![vec!["font".into()]],
            },
        )
        .await
        .unwrap();
}

async fn run(
    store: &MemoryStore,
    lesson: &Lesson,
    query: &str,
    check: LessonCheck<'_>,
) -> io::Result<LessonValidation> {
    let session = request(query);
    let allow = store.lesson_decision(&session, lesson, Consider).unwrap();
    store
        .record_lesson_check(&session, lesson, &[allow], check)
        .await
}

#[tokio::test]
#[ignore = "requires an isolated signed registry with applicability but no lesson validation"]
async fn signed_pre_validation_plugin() {
    let temp = tempfile::tempdir().unwrap();
    let store = signed_store(&temp);
    let session = request(QUERY);
    assert!(
        matches!(store.propose_correction(&session, Section, correction()).await,
        Err(e) if e.kind() == io::ErrorKind::Unsupported)
    );
    let proposal = store
        .reflect_guarded(
            Section,
            "seed",
            Experience {
                title: correction().title.into(),
                content: correction().instruction.into(),
                kind: LearningKind::Procedure,
                triggers: correction().triggers,
            },
        )
        .await
        .unwrap();
    let lesson = confirm(&store, proposal).await;
    examples(&store, &lesson).await;
    let decisions = [store.lesson_decision(&session, &lesson, Consider).unwrap()];
    assert_eq!(
        store
            .preview_lessons(&session, Section, &decisions)
            .await
            .unwrap()[0]
            .outcome(),
        PreviewOutcome::Applicable
    );
    assert_eq!(
        run(&store, &lesson, QUERY, positive())
            .await
            .unwrap_err()
            .kind(),
        io::ErrorKind::Unsupported
    );
    assert!(store
        .preview_skill(&session, &lesson, &decisions)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
#[ignore = "requires an isolated signed registry with lesson validation"]
async fn signed_skill_preview() {
    let temp = tempfile::tempdir().unwrap();
    let store = signed_store(&temp);
    let session = request(QUERY);
    let proposal = store
        .propose_correction(&session, Section, correction())
        .await
        .unwrap();
    let lesson = confirm(&store, proposal).await;
    assert!(store
        .propose_correction(&session, Section, correction())
        .await
        .is_err());
    assert!(run(&store, &lesson, QUERY, positive()).await.is_err());
    examples(&store, &lesson).await;
    let allow = || store.lesson_decision(&session, &lesson, Consider).unwrap();
    for (query, check, tier) in [
        (QUERY, positive(), Candidate),
        (QUERY, positive(), Candidate),
        ("import font", negative(), Candidate),
        ("import missing name", regression(), Verified),
        ("import missing id", positive(), Verified),
        ("import missing font", negative(), SkillReady),
    ] {
        let report = run(&store, &lesson, query, check).await.unwrap();
        assert_eq!(report.tier, tier);
        let preview = store
            .preview_skill(&session, &lesson, &[allow()])
            .await
            .unwrap();
        assert_eq!(preview.is_some(), tier == SkillReady);
    }
    let restarted = signed_store(&temp);
    let mut edited = lesson.clone();
    edited.content = "untrusted".into();
    let draft = restarted
        .preview_skill(&session, &edited, &[allow()])
        .await
        .unwrap()
        .unwrap();
    assert_eq!(draft.project, "amber");
    assert_eq!(draft.section.unwrap().as_str(), "team");
    assert_eq!(draft.procedure.content, correction().instruction);
    assert_eq!(draft.validation.positive, 2);
    assert!(store
        .preview_skill(&session, &lesson, &[])
        .await
        .unwrap()
        .is_none());
    for veto in [TemporaryOverride, Reversal, Correction] {
        let decisions = [
            allow(),
            store.lesson_decision(&session, &lesson, veto).unwrap(),
        ];
        assert!(store
            .preview_skill(&session, &lesson, &decisions)
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            store
                .record_lesson_check(&session, &lesson, &decisions, negative())
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::PermissionDenied
        );
    }
    let mut newer = session.clone();
    newer.add_message(Message::user(QUERY));
    assert!(store
        .preview_skill(&newer, &lesson, &[allow()])
        .await
        .unwrap()
        .is_none());
    let mut stale = lesson.clone();
    stale.generation = Some("stale".into());
    assert!(store
        .preview_skill(&session, &stale, &[allow()])
        .await
        .unwrap()
        .is_none());
    for query in ["import missing font", "import"] {
        let other = request(query);
        let allow = store.lesson_decision(&other, &lesson, Consider).unwrap();
        assert!(store
            .preview_skill(&other, &lesson, &[allow])
            .await
            .unwrap()
            .is_none());
    }
    let blocked = run(&store, &lesson, "import missing optional field", negative())
        .await
        .unwrap();
    assert_eq!(blocked.tier, Blocked);
    assert!(restarted
        .preview_skill(&session, &lesson, &[allow()])
        .await
        .unwrap()
        .is_none());
    assert_eq!(store.recall_lessons(Section, QUERY).await.unwrap().len(), 1);
    store
        .record_feedback_guarded(
            Section,
            &lesson.id,
            lesson.generation.as_ref().unwrap(),
            "withdraw",
            Feedback::Corrected,
        )
        .await
        .unwrap();
    assert!(store
        .preview_skill(&session, &lesson, &[allow()])
        .await
        .unwrap()
        .is_none());
    assert!(run(&store, &lesson, QUERY, positive()).await.is_err());
}
