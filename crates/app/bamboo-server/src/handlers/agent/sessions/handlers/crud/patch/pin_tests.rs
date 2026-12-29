use crate::{routes::configure_routes, AppState};
use actix_web::{
    http::{header, StatusCode},
    test, web, App,
};
use bamboo_domain::{Message, Session, Storage as _};
use bamboo_storage::SessionStoreV2;
use serde_json::{json, Value};
use tempfile::tempdir;

#[derive(Debug, Copy, Clone, PartialEq)]
enum Fault {
    Precondition,
    SearchRevision,
    Workflow,
}

async fn exercise(fault: Fault, initial: bool) {
    let home = tempdir().unwrap();
    bamboo_config::paths::init_bamboo_dir(home.path().to_path_buf());
    let id = "pin-receipt";
    let uri = format!("/api/v1/sessions/{id}");
    let state = web::Data::new(AppState::new(home.path().to_path_buf()).await.unwrap());
    let mut session = Session::new(id, "model");
    session.pinned = initial;
    session.add_message(Message::user("Retain this question"));
    session.add_message(Message::assistant("Retain this answer", None));
    if fault == Fault::Workflow {
        session.metadata.insert(
            bamboo_skills::ACTIVE_WORKFLOW_METADATA_KEY.into(),
            r#"{"id":"private-workflow","args":"private-value""#.into(),
        );
    }
    state.save_and_cache_session(&mut session).await;
    let load = || async { state.storage.load_session(id).await.unwrap().unwrap() };
    let original = load().await;
    let history = serde_json::to_value(&original.messages).unwrap();
    assert_eq!(original.metadata_version, 0);
    assert_eq!(original.pinned, initial);
    let mut events = state.get_session_event_sender(id).await.subscribe();
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(configure_routes),
    )
    .await;
    let marker = home
        .path()
        .join("sessions")
        .join(id)
        .join(".search-index-revision");
    let backup = marker.with_extension("previous");
    if fault == Fault::SearchRevision {
        std::fs::rename(&marker, &backup).unwrap();
        std::fs::create_dir(&marker).unwrap();
    }

    let patch = || {
        test::TestRequest::patch()
            .uri(&uri)
            .set_json(json!({"pinned": !initial}))
            .to_request()
    };
    let first_request = if fault == Fault::Precondition {
        test::TestRequest::patch()
            .uri(&uri)
            .insert_header((header::IF_MATCH, "\"7\""))
            .set_json(json!({"pinned": !initial}))
            .to_request()
    } else {
        patch()
    };
    let first = test::call_service(&app, first_request).await;
    let first_status = first.status();
    let body: Value = test::read_body_json(first).await;
    assert!(!body.to_string().contains("private-"));
    let after = load().await;
    assert_eq!(serde_json::to_value(&after.messages).unwrap(), history);
    if fault == Fault::SearchRevision {
        assert_eq!(
            state
                .session_store
                .get_index_entry(id)
                .await
                .unwrap()
                .pinned,
            !initial
        );
        let detail =
            test::call_service(&app, test::TestRequest::get().uri(&uri).to_request()).await;
        assert_eq!(detail.headers().get(header::ETAG).unwrap(), "\"1\"");
        let detail: Value = test::read_body_json(detail).await;
        assert_eq!(detail["session"]["pinned"], !initial);
        assert!(test::call_service(&app, patch())
            .await
            .status()
            .is_server_error());
        std::fs::remove_dir(&marker).unwrap();
        std::fs::rename(&backup, &marker).unwrap();
        assert!(first_status.is_server_error(), "{first_status} {body}");
        assert_eq!(after.pinned, !initial);
        assert_eq!(after.metadata_version, 1);
    } else {
        if fault == Fault::Workflow {
            assert_eq!(first_status, StatusCode::CONFLICT);
            assert!(body.to_string().contains("session_pin_workflow_unreadable"));
        } else {
            assert_eq!(first_status, StatusCode::PRECONDITION_FAILED);
        }
        assert_eq!((after.pinned, after.metadata_version), (initial, 0));
    }
    assert!(events.try_recv().is_err());
    let expected = if fault == Fault::Workflow {
        initial
    } else {
        !initial
    };
    let version = u64::from(fault != Fault::Workflow);
    let before_retry = std::fs::read(&marker).unwrap();
    let mut published = None;
    let etag = format!("\"{version}\"");
    for (attempt, request) in [
        patch(),
        patch(),
        test::TestRequest::get().uri(&uri).to_request(),
    ]
    .into_iter()
    .enumerate()
    {
        let response = test::call_service(&app, request).await;
        if fault == Fault::Workflow {
            let code = if attempt == 2 {
                StatusCode::INTERNAL_SERVER_ERROR
            } else {
                StatusCode::CONFLICT
            };
            assert_eq!(response.status(), code);
            assert!(response.headers().get(header::ETAG).is_none());
            let error: Value = test::read_body_json(response).await;
            assert!(!error.to_string().contains("private-"));
        } else {
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers().get(header::ETAG).unwrap(), etag.as_str());
            let detail: Value = test::read_body_json(response).await;
            assert_eq!(detail["session"]["pinned"], expected);
            let marker = std::fs::read(&marker).unwrap();
            assert_ne!(marker, before_retry);
            assert_eq!(&marker, published.get_or_insert_with(|| marker.clone()));
            if fault == Fault::Precondition && attempt == 0 {
                events
                    .try_recv()
                    .expect("successful edit publishes one event");
            }
        }
    }
    let list = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/sessions")
            .to_request(),
    )
    .await;
    assert_eq!(list.status(), StatusCode::OK);
    let page: Value = test::read_body_json(list).await;
    let row = page["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == id)
        .unwrap();
    assert_eq!(row["pinned"], expected);
    assert!(!page.to_string().contains("private-"));
    assert!(
        events.try_recv().is_err(),
        "retries must not publish duplicate events"
    );
    drop(app);
    drop(state);
    let reopened = SessionStoreV2::new(home.path().to_path_buf())
        .await
        .unwrap();
    let retained = reopened.load_session(id).await.unwrap().unwrap();
    assert_eq!(
        (retained.pinned, retained.metadata_version),
        (expected, version)
    );
    assert_eq!(serde_json::to_value(&retained.messages).unwrap(), history);
    assert_eq!(
        retained
            .metadata
            .get(bamboo_skills::ACTIVE_WORKFLOW_METADATA_KEY),
        original
            .metadata
            .get(bamboo_skills::ACTIVE_WORKFLOW_METADATA_KEY)
    );
    assert_eq!(reopened.get_index_entry(id).await.unwrap().pinned, expected);
}

#[actix_web::test]
async fn pin_retry_after_early_rejection() {
    for initial in [false, true] {
        Box::pin(exercise(Fault::Precondition, initial)).await;
    }
}

#[actix_web::test]
async fn pin_retry_after_search_revision_failure() {
    for initial in [false, true] {
        Box::pin(exercise(Fault::SearchRevision, initial)).await;
    }
}

#[actix_web::test]
async fn pin_rejects_malformed_workflow_before_commit() {
    for initial in [false, true] {
        Box::pin(exercise(Fault::Workflow, initial)).await;
    }
}
