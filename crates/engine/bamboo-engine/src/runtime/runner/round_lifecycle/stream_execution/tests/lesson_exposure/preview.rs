use super::*;
use bamboo_memory::memory_store::{
    Lesson, LessonExamples, LessonPreview, PreviewAction, PreviewOutcome,
};
use MemoryScope::Project;
use PreviewAction::{Consider, Correction, Reversal, TemporaryOverride};
use PreviewOutcome::{Applicable, Excluded, Unbound, Unknown, Unsupported, Vetoed};

const UI: &str = "基准解析器的界面展示要用什么字号？";

#[tokio::test]
async fn applicability_preview_matches_wire() {
    let _env_lock = isolate_prompt_safe_env_cache().await;
    let server = loopback().await;
    let provider = fixture_provider(&server);
    let f = configured_fixture(None);
    let project = f.store.for_project(&f.project);
    let ids = lessons(&f).await;
    let lesson = project
        .prompt_lessons(Project, QUERY)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(lesson.id, ids[0]);

    let examples = LessonExamples {
        positive: vec![vec!["基准解析器".into(), "缺少".into()]],
        negative: vec![vec!["字号".into()], vec!["never-send-example".into()]],
    };
    let supported = match project.set_lesson_examples(&lesson, &examples).await {
        Ok(()) => true,
        Err(e) => {
            assert_eq!(e.kind(), std::io::ErrorKind::Unsupported);
            assert!(std::env::var_os("BAMBOO_EXPECT_APPLICABILITY").is_none());
            false
        }
    };
    let mut session = f.root().await;
    session.add_message(Message::user(UI));
    let (reply, _) = Box::pin(submit(&f, &provider, &mut session, "ordinary")).await;
    assert!(project
        .lesson_exposure_for_reply(&session, &reply.id)
        .is_some());
    if supported {
        check_binding(&project, &session, &lesson).await;
    }

    for (round, query, action, expected) in [
        ("same-word", UI, Consider, Some(Excluded)),
        ("uncertain", "基准解析器是什么？", Consider, Some(Unknown)),
        ("correction", QUERY, Correction, Some(Vetoed)),
        ("override", QUERY, TemporaryOverride, Some(Vetoed)),
        ("reversal", QUERY, Reversal, Some(Vetoed)),
        ("direct", QUERY, Consider, Some(Applicable)),
        ("once", QUERY, Consider, None),
        ("resumed", QUERY, Consider, Some(Applicable)),
        ("withdrawn", QUERY, Consider, None),
    ] {
        if round == "withdrawn" {
            if !supported {
                break;
            }
            session = f.root().await;
        }
        session.add_message(Message::user(query));
        let decisions = [Consider, action]
            .into_iter()
            .filter_map(|choice| project.lesson_decision(&session, &lesson, choice))
            .collect::<Vec<_>>();
        let previews = project
            .preview_lessons(&session, Project, &decisions)
            .await
            .unwrap();
        let outcome = if supported || (lesson.generation.is_some() && action != Consider) {
            expected
        } else {
            Some(Unsupported)
        };
        assert_eq!(previews.len(), usize::from(outcome.is_some()), "{round}");
        if let Some(preview) = previews.first() {
            assert_eq!(preview.id(), lesson.id);
            assert_eq!(Some(preview.outcome()), outcome, "{round}");
        }
        let items = previews
            .into_iter()
            .filter_map(LessonPreview::into_applicable)
            .collect();
        let (reply, _) = Box::pin(submit_with_preview(
            &f,
            &provider,
            &mut session,
            round,
            Some(items),
        ))
        .await;
        let requests = server.received_requests().await.unwrap();
        let body: Value = requests.last().unwrap().body_json().unwrap();
        let shown = wire_lessons(&body);
        let wire = body.to_string();
        let receipt = project.lesson_exposure_for_reply(&session, &reply.id);
        let accepted = outcome == Some(Applicable);
        assert_eq!(shown.len(), usize::from(accepted), "{round}");
        assert_eq!(wire.contains(&lesson.content), accepted, "{round}");
        assert_eq!(receipt.is_some(), accepted, "{round}");
        assert!(!wire.contains("never-send-example"));
        if let Some(generation) = &lesson.generation {
            assert!(!wire.contains(generation));
        }
        println!("preview {round} {outcome:?} accepted={accepted}");
        if let Some(receipt) = receipt {
            assert_eq!(shown[0]["id"], lesson.id);
            assert_eq!(receipt.round_id, round);
            assert_eq!(receipt.items.len(), 1);
            assert_eq!(receipt.items[0].lesson_id, lesson.id);
            assert_eq!(receipt.items[0].generation, lesson.generation);
            let target = &project
                .corrections_for_reply(&session, &reply.id)
                .await
                .unwrap()[0]
                .target;
            if round == "direct" {
                let result = project
                    .apply_correction(&session, &reply.id, target, CorrectionAction::Once)
                    .await
                    .unwrap();
                assert_eq!(result, CorrectionStatus::Once);
            } else {
                withdraw(&project, &session, &reply.id, target).await;
            }
        }
    }
}

async fn check_binding(project: &MemoryStore, original: &Session, lesson: &Lesson) {
    let mut session = original.clone();
    let prior = project.lesson_decision(&session, lesson, Consider).unwrap();
    session.add_message(Message::user(QUERY));
    let mut stale = lesson.clone();
    stale.generation = Some("obsolete".into());
    let mut other = lesson.clone();
    other.id.push_str("-other");
    let mut edited = session.clone();
    edited.messages.last_mut().unwrap().content.push(' ');
    let decisions = [
        prior,
        project.lesson_decision(&session, &stale, Consider).unwrap(),
        project.lesson_decision(&session, &other, Consider).unwrap(),
        project.lesson_decision(&edited, lesson, Consider).unwrap(),
    ];
    let previews = project
        .preview_lessons(&session, Project, &decisions)
        .await
        .unwrap();
    assert_eq!(previews.len(), 1);
    assert_eq!(previews[0].outcome(), Unbound);
    let allow = project.lesson_decision(&session, lesson, Consider).unwrap();
    session.add_message(Message::user(format!("{QUERY}{}字号", "x".repeat(512))));
    assert!(project
        .preview_lessons(&session, Project, &[allow])
        .await
        .unwrap()
        .is_empty());
}
