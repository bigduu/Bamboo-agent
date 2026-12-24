use super::*;
use crate::memory_store::{
    Feedback, LessonExamples, MemoryScope::Project, PreviewAction, ValidationTier,
};
use bamboo_domain::{Message, ProjectId};

const FAILURE: RepairCase<'static> = RepairCase {
    input: "sort 2 10",
    expected: "2 10",
};
const CONTROL: RepairCase<'static> = RepairCase {
    input: "sort 4 1 1",
    expected: "1 1 4",
};
const INDEPENDENT: RepairCase<'static> = RepairCase {
    input: "sort 11 3 9",
    expected: "3 9 11",
};

fn plan() -> RepairPlan<'static> {
    RepairPlan {
        failure: FAILURE,
        observed: "10 2",
        controls: &[CONTROL],
        independent: &[INDEPENDENT],
    }
}

fn numeric(input: &str) -> io::Result<String> {
    let mut values = input.split_whitespace().skip(1).collect::<Vec<_>>();
    values.sort_by_key(|s| s.parse::<u32>().unwrap());
    Ok(values.join(" "))
}

const LEXICAL: &str = "Sort tokens alphabetically.";
const NUMERIC: &str = "Sort integers by value.";
const PROGRAMS: &[RepairProgram<'_>] = &[
    RepairProgram {
        instruction: LEXICAL,
        run: |input| {
            let mut values = input.split_whitespace().skip(1).collect::<Vec<_>>();
            values.sort();
            Ok(values.join(" "))
        },
    },
    RepairProgram {
        instruction: NUMERIC,
        run: numeric,
    },
    RepairProgram {
        instruction: "Sort from smallest to largest.",
        run: numeric,
    },
    RepairProgram {
        instruction: "Sort and deduplicate.",
        run: |input| {
            let sorted = numeric(input)?;
            let mut values = sorted.split_whitespace().collect::<Vec<_>>();
            values.dedup();
            Ok(values.join(" "))
        },
    },
    RepairProgram {
        instruction: "Sort pairs numerically and longer lists alphabetically.",
        run: |input| {
            if input.split_whitespace().count() == 3 {
                numeric(input)
            } else {
                (PROGRAMS[0].run)(input)
            }
        },
    },
];

fn suggest(indices: &[usize]) -> Vec<String> {
    indices
        .iter()
        .map(|&i| PROGRAMS[i].instruction.to_owned())
        .collect()
}

#[test]
fn repair_requires_distinct_inputs_and_a_real_difference() {
    plan().validate().unwrap();
    for invalid in [
        RepairPlan {
            controls: &[],
            ..plan()
        },
        RepairPlan {
            independent: &[],
            ..plan()
        },
        RepairPlan {
            independent: &[FAILURE],
            ..plan()
        },
        RepairPlan {
            controls: &[INDEPENDENT],
            ..plan()
        },
        RepairPlan {
            observed: FAILURE.expected,
            ..plan()
        },
        RepairPlan {
            observed: " ",
            ..plan()
        },
    ] {
        assert_eq!(
            invalid.validate().unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }
}

#[test]
fn only_one_registered_fix_can_pass_all_replays() {
    let repair = |suggestions| unique_repair(&plan(), &PROGRAMS[0], suggestions, PROGRAMS);
    assert_eq!(
        repair(suggest(&[0, 3, 1, 4])).unwrap(),
        Some((NUMERIC, "2 10".into()))
    );
    assert!(repair(suggest(&[1, 2])).unwrap().is_none());
    assert!(repair(suggest(&[3, 4])).unwrap().is_none());
    assert!(repair(vec![]).unwrap().is_none());
    for invalid in [
        vec![NUMERIC.to_owned(); MAX_CANDIDATES + 1],
        vec![NUMERIC.to_owned(), "run external command".into()],
    ] {
        assert_eq!(
            repair(invalid).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }
}

#[tokio::test]
#[ignore = "requires an isolated signed Jiandu registry with lesson validation"]
async fn signed_procedure_repair() {
    assert!(std::env::var_os("BAMBOO_TEST_JIANDU_PLUGIN").is_none());
    let home = std::env::var_os("BAMBOO_P33_SIGNED_HOME").unwrap();
    let temp = tempfile::tempdir().unwrap();
    let store = MemoryStore::new(temp.path().join("data"))
        .with_plugin_home(home.into(), Default::default())
        .for_project(&ProjectId::parse("amber").unwrap());
    let mut session = Session::new("replay", "host");
    session.set_project_id_meta("amber");
    session.add_message(Message::user(FAILURE.input));
    let proposal = store
        .reflect_guarded(
            Project,
            "seed",
            Experience {
                kind: LearningKind::Procedure,
                title: "Sorting".into(),
                content: LEXICAL.into(),
                triggers: vec!["sort".into()],
            },
        )
        .await
        .unwrap();
    let confirm = async |p: &GuardedReflection| {
        store
            .record_feedback_guarded(
                Project,
                &p.reflection.id,
                &p.generation,
                "owner",
                Feedback::Confirmed,
            )
            .await
            .unwrap();
    };
    confirm(&proposal).await;
    let mut lesson = store
        .recall_lessons(Project, FAILURE.input)
        .await
        .unwrap()
        .remove(0);
    let examples = LessonExamples {
        positive: vec![vec!["sort".into()]],
        negative: vec![vec!["names".into()]],
    };
    store.set_lesson_examples(&lesson, &examples).await.unwrap();
    lesson.content = NUMERIC.into();
    let allow = || {
        store
            .lesson_decision(&session, &lesson, PreviewAction::Consider)
            .unwrap()
    };
    let veto = store
        .lesson_decision(&session, &lesson, PreviewAction::Reversal)
        .unwrap();
    for decisions in [vec![], vec![allow(), veto]] {
        assert!(store
            .repair_procedure(
                &session,
                &lesson,
                &decisions,
                plan(),
                |_, _, _| panic!("no current permission"),
                PROGRAMS
            )
            .await
            .unwrap()
            .is_none());
    }
    let decisions = [allow()];
    let wrong = RepairPlan {
        observed: "unseen",
        ..plan()
    };
    assert!(store
        .repair_procedure(
            &session,
            &lesson,
            &decisions,
            wrong,
            |_, _, _| panic!("unreproduced failure"),
            PROGRAMS
        )
        .await
        .unwrap()
        .is_none());
    let mut control = session.clone();
    control.add_message(Message::user(CONTROL.input));
    assert!(store
        .repair_procedure(
            &control,
            &lesson,
            &decisions,
            plan(),
            |_, _, _| panic!("wrong request"),
            PROGRAMS
        )
        .await
        .unwrap()
        .is_none());
    let check = async |l: &Lesson| -> io::Result<_> {
        let current = store.read_lesson(Project, &l.id).await?;
        let program = lookup(PROGRAMS, &current.reflection.experience.content)?;
        let observed = (program.run)(CONTROL.input)?;
        let decision = store
            .lesson_decision(&control, l, PreviewAction::Consider)
            .unwrap();
        store
            .record_lesson_check(
                &control,
                l,
                &[decision],
                LessonCheck::Positive {
                    applied: true,
                    output: OutputComparison {
                        expected: CONTROL.expected,
                        observed: &observed,
                    },
                },
            )
            .await
    };
    assert_eq!(
        check(&lesson).await.unwrap().tier,
        ValidationTier::Candidate
    );
    let result = store
        .repair_procedure(
            &session,
            &lesson,
            &decisions,
            plan(),
            |_, _, _| Err(io::ErrorKind::TimedOut.into()),
            PROGRAMS,
        )
        .await;
    assert!(matches!(result, Err(e) if e.kind() == io::ErrorKind::TimedOut));
    assert_eq!(check(&lesson).await.unwrap().tier, ValidationTier::Blocked);
    for choices in [[1, 2], [3, 4]] {
        assert!(store
            .repair_procedure(
                &session,
                &lesson,
                &decisions,
                plan(),
                |_, _, _| Ok(suggest(&choices)),
                PROGRAMS
            )
            .await
            .unwrap()
            .is_none());
    }
    let fix = store
        .repair_procedure(
            &session,
            &lesson,
            &decisions,
            plan(),
            |source, failure, observed| {
                assert_eq!(source.content, LEXICAL);
                assert_eq!((failure.input, observed), ("sort 2 10", "10 2"));
                Ok(suggest(&[3, 1, 4]))
            },
            PROGRAMS,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fix.reflection.experience.content, NUMERIC);
    assert_ne!(fix.reflection.id, lesson.id);
    assert_ne!(Some(&fix.generation), lesson.generation.as_ref());
    assert!(fix.reflection.status.is_none());
    assert_eq!(
        store
            .recall_lessons(Project, FAILURE.input)
            .await
            .unwrap()
            .len(),
        1
    );
    confirm(&fix).await;
    let new = store
        .recall_lessons(Project, FAILURE.input)
        .await
        .unwrap()
        .into_iter()
        .find(|l| l.id == fix.reflection.id)
        .unwrap();
    assert!(check(&new).await.is_err());
    store.set_lesson_examples(&new, &examples).await.unwrap();
    let report = check(&new).await.unwrap();
    assert_eq!(report.tier, ValidationTier::Candidate);
    assert_eq!(
        (report.positive, report.negative, report.regression),
        (1, 0, 0)
    );
    assert_eq!(check(&lesson).await.unwrap().tier, ValidationTier::Blocked);
}
