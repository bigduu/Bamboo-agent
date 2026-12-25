use super::super::shadow::tests::fixture;
use super::*;
use actix_web::{test, App};
use bamboo_domain::{Message, ProjectId};
use bamboo_memory::memory_store::{
    Feedback, LessonCheck, LessonExamples, MemoryScope::Project, MemoryStore, OutputComparison,
    PreviewAction::Consider, ProcedureCorrection, ValidationTier::*,
};

const URL: &str = "/api/v1/sessions/format-review/correction-skill-draft";
const QUERY: &str = "import missing key";
const TITLE: &str = "Required data";
const INSTRUCTION: &str = "Reject an import with missing required fields.";
const ACCEPT: OutputComparison<'static> = OutputComparison {
    expected: "accept",
    observed: "accept",
};
const REJECT: OutputComparison<'static> = OutputComparison {
    expected: "reject",
    observed: "reject",
};

fn get() -> test::TestRequest {
    test::TestRequest::get()
        .uri(URL)
        .peer_addr("127.0.0.1:1234".parse().unwrap())
}

fn post(body: Value) -> test::TestRequest {
    test::TestRequest::post()
        .uri(URL)
        .peer_addr("127.0.0.1:1234".parse().unwrap())
        .set_json(body)
}

#[actix_web::test]
async fn only_owner_can_list_or_select_and_only_a_revision_is_accepted() {
    let root = tempfile::tempdir().unwrap();
    let store = MemoryStore::new(root.path().join("data"));
    let (state, mut session) = fixture(root.path(), store).await;
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;
    for request in [get(), post(json!({"revision":"bogus"}))] {
        let worker = request
            .insert_header(("Authorization", "Bearer bcx1_worker"))
            .to_request();
        assert_eq!(
            test::call_service(&app, worker).await.status(),
            StatusCode::UNAUTHORIZED
        );
    }
    for field in [
        "tools",
        "instruction",
        "scope",
        "generation",
        "activate",
        "readiness",
    ] {
        let forged = post(json!({"revision":"bogus", (field):"forged"})).to_request();
        assert_eq!(
            test::call_service(&app, forged).await.status(),
            StatusCode::BAD_REQUEST
        );
    }
    session.set_workspace_path_meta(root.path().to_string_lossy());
    state.storage.save_session(&session).await.unwrap();
    assert_eq!(
        test::call_service(&app, get().to_request()).await.status(),
        StatusCode::CONFLICT
    );
}

#[actix_web::test]
#[ignore = "requires BAMBOO_P34_SIGNED_HOME with a signed validation-capable plugin"]
async fn signed_skill_draft() {
    assert!(std::env::var_os("BAMBOO_TEST_JIANDU_PLUGIN").is_none());
    let root = tempfile::tempdir().unwrap();
    let home = std::env::var_os("BAMBOO_P34_SIGNED_HOME").unwrap();
    let store = MemoryStore::new(root.path().join("data"))
        .with_plugin_home(home.into(), Default::default());
    let (state, mut session) = fixture(root.path(), store.clone()).await;
    session.add_message(Message::user(QUERY));
    state.storage.save_session(&session).await.unwrap();
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;
    let project = ProjectId::parse(session.project_id_meta().unwrap()).unwrap();
    let store = store.for_project(&project);
    let pending = store
        .propose_correction(
            &session,
            Project,
            ProcedureCorrection {
                title: TITLE,
                instruction: INSTRUCTION,
                triggers: vec!["import".into()],
                original: "accept",
                fix: REJECT,
            },
        )
        .await
        .unwrap();
    store
        .record_feedback_guarded(
            Project,
            &pending.reflection.id,
            &pending.generation,
            "owner",
            Feedback::Confirmed,
        )
        .await
        .unwrap();
    let lesson = store
        .recall_lessons(Project, QUERY)
        .await
        .unwrap()
        .remove(0);
    store
        .set_lesson_examples(
            &lesson,
            &LessonExamples {
                positive: vec![vec!["import".into(), "missing".into()]],
                negative: vec![vec!["font".into()]],
            },
        )
        .await
        .unwrap();
    let positive = || LessonCheck::Positive {
        applied: true,
        output: REJECT,
    };
    let negative = || LessonCheck::Negative {
        applied: false,
        output: ACCEPT,
    };
    let regression = LessonCheck::Regression {
        applied: true,
        defect: ACCEPT,
        replay: REJECT,
        controls: &[ACCEPT],
    };
    for (input, check, tier) in [
        (QUERY, positive(), Candidate),
        ("import font", negative(), Candidate),
        ("import missing name", regression, Verified),
        ("import missing id", positive(), Verified),
        ("import missing font", negative(), SkillReady),
    ] {
        let mut trial = session.clone();
        trial.add_message(Message::user(input));
        let allow = store.lesson_decision(&trial, &lesson, Consider).unwrap();
        let validation = store
            .record_lesson_check(&trial, &lesson, &[allow], check)
            .await
            .unwrap();
        assert_eq!(validation.tier, tier);
        if tier != SkillReady {
            let view: Value = test::call_and_read_body_json(&app, get().to_request()).await;
            assert_eq!(view, json!({"items":[]}));
        }
    }

    let view: Value = test::call_and_read_body_json(&app, get().to_request()).await;
    let revision = view["items"][0]["revision"].as_str().unwrap();
    assert_eq!(
        view,
        json!({"items":[{"revision":revision, "title":TITLE}]})
    );
    let generate = || post(json!({"revision":revision})).to_request();
    for _ in 0..2 {
        let response = test::call_service(&app, generate()).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers().get("cache-control").unwrap(), "no-store");
        let body: Value = test::read_body_json(response).await;
        assert_eq!(
            body,
            json!({
                "draft":{"project":session.project_id_meta(),"section":null,"title":TITLE,
                    "instruction":INSTRUCTION,"triggers":["import"]},
                "readiness":{"positive":2,"negative":2,"regression":1}
            })
        );
    }
    for input in [QUERY, "import missing font", "import"] {
        let mut changed = session.clone();
        changed.add_message(Message::user(input));
        state.storage.save_session(&changed).await.unwrap();
        assert_eq!(
            test::call_service(&app, generate()).await.status(),
            StatusCode::CONFLICT
        );
        let view: Value = test::call_and_read_body_json(&app, get().to_request()).await;
        assert_eq!(
            view["items"].as_array().unwrap().len(),
            usize::from(input == QUERY)
        );
    }
    state.storage.save_session(&session).await.unwrap();
    assert_eq!(
        test::call_service(&app, generate()).await.status(),
        StatusCode::OK
    );
    store
        .record_feedback_guarded(
            Project,
            &lesson.id,
            lesson.generation.as_deref().unwrap(),
            "withdraw",
            Feedback::Corrected,
        )
        .await
        .unwrap();
    assert_eq!(
        test::call_service(&app, generate()).await.status(),
        StatusCode::CONFLICT
    );
    let view: Value = test::call_and_read_body_json(&app, get().to_request()).await;
    assert_eq!(view, json!({"items":[]}));
}
