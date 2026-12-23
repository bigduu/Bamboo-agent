use super::*;
use actix_web::{test, App};
use bamboo_domain::Message;
use bamboo_memory::memory_store::{ExposedLesson, LessonExposure, MemoryScope};
use serde_json::Value;
use sha2::{Digest, Sha256};

#[actix_web::test]
async fn host_owner_only_rejects_forged_feedback_and_edited_replies() {
    let home = tempfile::tempdir().unwrap();
    let state = web::Data::new(
        AppState::new_with_memory_store(
            home.path().join("host"),
            MemoryStore::new(home.path().join("jiandu")),
        )
        .await
        .unwrap(),
    );
    let mut session = Session::new("correction-root", "test-model");
    let question = Message::user("question");
    let reply = Message::assistant("answer", None);
    session.add_message(question.clone());
    session.add_message(reply.clone());
    session.metadata.insert("lessons".into(), "forged".into());
    state.storage.save_session(&session).await.unwrap();
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;
    let url = format!(
        "/api/v1/sessions/{}/messages/{}/corrections",
        session.id, reply.id
    );
    let get = || {
        test::TestRequest::get()
            .uri(&url)
            .peer_addr("127.0.0.1:1234".parse().unwrap())
    };
    let post = |body: Value| {
        test::TestRequest::post()
            .uri(&url)
            .peer_addr("127.0.0.1:1234".parse().unwrap())
            .set_json(body)
    };
    macro_rules! request {
        ($req:expr, $expected:expr) => {{
            let response = test::call_service(&app, $req.to_request()).await;
            let status = response.status();
            let bytes = test::read_body(response).await;
            assert_eq!(status, $expected, "{}", String::from_utf8_lossy(&bytes));
            serde_json::from_slice::<Value>(&bytes).unwrap_or_default()
        }};
    }
    request!(
        test::TestRequest::get()
            .uri("/api/v1/sessions/missing-session/messages/unknown/corrections")
            .peer_addr("127.0.0.1:1234".parse().unwrap()),
        StatusCode::NOT_FOUND
    );
    assert_eq!(request!(get(), StatusCode::OK), json!({"items":[]}));
    state.memory_store.record_lesson_exposure(LessonExposure {
        session_id: session.id.clone(),
        session_birth: session.created_at,
        input_id: question.id,
        input_sha256: Sha256::digest(question.content.as_bytes()).into(),
        reply_id: reply.id.clone(),
        reply_sha256: Sha256::digest(reply.content.as_bytes()).into(),
        project_id: None,
        section_id: None,
        round_id: "round".into(),
        items: vec![ExposedLesson {
            lesson_id: "A".into(),
            title: "Title A".into(),
            scope: MemoryScope::Global,
            generation: None,
        }],
    });
    request!(
        get().insert_header(("Authorization", "Bearer bcx1_worker")),
        StatusCode::UNAUTHORIZED
    );
    let body = request!(get(), StatusCode::OK);
    let item = &body["items"][0];
    assert_eq!(item["can_withdraw"], false);
    assert_eq!(item["can_skip"], true);
    assert_eq!(item["id"], "A");
    let target = item["target"].as_str().unwrap();
    let once = json!({"target": target, "action":"once"});
    request!(
        post(once.clone()).peer_addr("203.0.113.9:1234".parse().unwrap()),
        StatusCode::UNAUTHORIZED
    );
    request!(
        post(json!({"target":target, "action":"once","generation":"forged"})),
        StatusCode::BAD_REQUEST
    );
    request!(
        post(json!({"target":target, "action":"confirmed"})),
        StatusCode::BAD_REQUEST
    );
    request!(
        post(json!({"target":target, "action":"withdraw"})),
        StatusCode::CONFLICT
    );
    assert_eq!(
        request!(post(once.clone()), StatusCode::OK),
        json!({"status":"once"})
    );
    state
        .config
        .write()
        .await
        .memory_mut()
        .get_or_insert_with(Default::default)
        .project_dream_on_start = false;
    request!(post(once.clone()), StatusCode::CONFLICT);
    state
        .config
        .write()
        .await
        .memory_mut()
        .as_mut()
        .unwrap()
        .project_dream_on_start = true;
    session.messages.last_mut().unwrap().content.push('!');
    state.storage.save_session(&session).await.unwrap();
    request!(post(once), StatusCode::CONFLICT);
}

#[actix_web::test]
#[ignore = "requires an isolated registry containing a verified generation-aware plugin"]
async fn signed_correction_http() {
    use bamboo_memory::memory_store::{Experience, Feedback, LearningKind};
    let home = tempfile::tempdir().unwrap();
    let fixture = std::path::PathBuf::from(std::env::var_os("BAMBOO_B3_SIGNED_HOME").unwrap());
    let store =
        MemoryStore::new(home.path().join("jiandu")).with_plugin_home(fixture, Default::default());
    let mut app_state = AppState::new_with_memory_store(home.path().join("host"), store.clone())
        .await
        .unwrap();
    app_state.memory_store = store.clone();
    let state = web::Data::new(app_state);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;
    let scope = MemoryScope::Global;
    let mut times = Vec::new();
    for n in 0..10 {
        let query = format!("parser{n}");
        let claim = store
            .reflect_guarded(
                scope,
                "seed",
                Experience {
                    kind: LearningKind::Procedure,
                    title: query.clone(),
                    content: format!("Check procedure {n}"),
                    triggers: vec![query.clone()],
                },
            )
            .await
            .unwrap();
        let id = claim.reflection.id;
        store
            .record_feedback_guarded(scope, &id, &claim.generation, "seed", Feedback::Confirmed)
            .await
            .unwrap();
        let lesson = store
            .prompt_lessons(scope, &query)
            .await
            .unwrap()
            .into_iter()
            .find(|l| l.id == id)
            .unwrap();
        let generation = lesson.generation.unwrap();
        let mut session = Session::new(format!("correction-{n}"), "model");
        let question = Message::user(&query);
        let reply = Message::assistant("answer", None);
        session.add_message(question.clone());
        session.add_message(reply.clone());
        state.storage.save_session(&session).await.unwrap();
        store.record_lesson_exposure(LessonExposure {
            session_id: session.id.clone(),
            session_birth: session.created_at,
            input_id: question.id,
            input_sha256: Sha256::digest(question.content.as_bytes()).into(),
            reply_id: reply.id.clone(),
            reply_sha256: Sha256::digest(reply.content.as_bytes()).into(),
            project_id: None,
            section_id: None,
            round_id: format!("round-{n}"),
            items: vec![ExposedLesson {
                lesson_id: id.clone(),
                title: lesson.title,
                scope,
                generation: Some(generation.clone()),
            }],
        });
        let url = format!(
            "/api/v1/sessions/{}/messages/{}/corrections",
            session.id, reply.id
        );
        let peer = "127.0.0.1:1234".parse().unwrap();
        let preview: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::get()
                .uri(&url)
                .peer_addr(peer)
                .to_request(),
        )
        .await;
        assert_eq!(preview["items"][0]["can_withdraw"], true);
        let post = || {
            test::TestRequest::post()
                .uri(&url)
                .peer_addr(peer)
                .set_json(json!({"target":preview["items"][0]["target"],"action":"withdraw"}))
                .to_request()
        };
        let start = std::time::Instant::now();
        let mut response: Value = test::call_and_read_body_json(&app, post()).await;
        times.push(start.elapsed().as_micros());
        for _ in 0..10 {
            if response["status"] != "pending" {
                break;
            }
            println!("sample {n} pending, retrying the original target");
            assert!(store
                .model_suppressed_lessons(Some(&session))
                .await
                .unwrap()
                .contains(&(scope, id.clone())));
            assert!(store
                .recall_lessons(scope, &query)
                .await
                .unwrap()
                .iter()
                .all(|l| l.id != id));
            response = test::call_and_read_body_json(&app, post()).await;
        }
        assert_eq!(response["status"], "withdrawn");
        assert!(store
            .record_feedback_guarded(scope, &id, &generation, "delayed", Feedback::Confirmed)
            .await
            .is_err());
        assert!(store
            .prompt_lessons(scope, &query)
            .await
            .unwrap()
            .iter()
            .all(|l| l.id != id));
    }
    times.sort_unstable();
    println!(
        "withdraw_us={times:?} p95_us={}",
        times[(95 * times.len()).div_ceil(100) - 1]
    );
}
