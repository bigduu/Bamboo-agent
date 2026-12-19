//! Project moves change a Root's authority without rewriting existing Children.
use actix_web::{
    http::{header, StatusCode},
    test, web, App,
};
use bamboo_domain::{
    ActorSession, Session, SessionMessageDeliveryIntent::QueueOnly, SessionMessageEnvelope,
    SessionMessageKind, SessionMessageSource,
};
use bamboo_engine::{
    project_context::WorkspaceSource,
    session_app::child_session::{create_child_action, CreateChildInput},
    SessionMessengerError,
};
use serde_json::{json, Value};

use crate::{routes::configure_routes, AppState};

async fn load(state: &AppState, id: &str) -> Session {
    state.storage.load_session(id).await.unwrap().unwrap()
}

async fn create_child(state: &AppState, parent: &Session) -> Session {
    let created = create_child_action(
        state.child_adapter.as_ref(),
        CreateChildInput {
            parent_session: parent.clone(),
            child_id: format!("child-{}", parent.id),
            title: "Peer".into(),
            responsibility: "Review".into(),
            assignment_prompt: "Review the draft".into(),
            subagent_type: "workspace-probe".into(),
            workspace: parent.workspace_path_meta().unwrap(),
            workspace_source: WorkspaceSource::Explicit,
            model_override: None,
            model_ref_override: None,
            runtime_metadata: Default::default(),
            read_only: false,
            auto_run: false,
            reasoning_effort: None,
            lifecycle: None,
            resident_name: None,
            resident_context: None,
            disabled_tools: None,
            context_fork: None,
        },
    )
    .await
    .unwrap();
    load(state, &created.child_session_id).await
}

// Use real received proof so rejection after the move cannot be a missing reply edge.
async fn receive(state: &AppState, id: &str) -> SessionMessageEnvelope {
    let claims = state.session_inbox.claim(id, 2).await.unwrap();
    assert_eq!(claims.len(), 1);
    let claim = &claims[0];
    let mut session = load(state, id).await;
    session.add_message(claim.envelope.to_provider_message().unwrap());
    state.storage.save_session(&session).await.unwrap();
    state.session_inbox.ack(id, claim).await.unwrap();
    claim.envelope.clone()
}

async fn exchange(state: &AppState, root: &str, child: &str) -> SessionMessageEnvelope {
    let peers = &state.session_messenger;
    let targets = peers.list_peer_targets(root).await.unwrap();
    assert_eq!(targets.targets.len(), 1);
    assert_eq!(targets.targets[0].session_id, child);
    let sent = peers
        .send_peer_with_intent(root, child, "ask", "Question", QueueOnly)
        .await
        .unwrap();
    let question = receive(state, child).await;
    assert_eq!(sent.delivery.id, question.id);
    peers
        .reply_peer_with_intent(child, question.id.as_str(), "reply", "Answer", QueueOnly)
        .await
        .unwrap();
    let answer = receive(state, root).await;
    assert_eq!(answer.thread_id, question.thread_id);
    assert_eq!(answer.in_reply_to.as_ref(), Some(&question.id));
    question
}

fn assert_denied<T>(result: Result<T, SessionMessengerError>) {
    assert!(matches!(
        result,
        Err(SessionMessengerError::Unauthorized { .. })
    ));
}

#[actix_web::test]
async fn peer_authority_tracks_project_reassignment_without_rebinding_children() {
    let home = tempfile::tempdir().unwrap();
    let workspace = tempfile::tempdir().unwrap();
    let state = web::Data::new(
        Box::pin(AppState::new(home.path().to_owned()))
            .await
            .unwrap(),
    );
    let a = state.project_store.create("Alpha", None).unwrap().id;
    let b = state.project_store.create("Beta", None).unwrap().id;
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(configure_routes),
    )
    .await;
    let peers = &state.session_messenger;
    let inbox = &state.session_inbox;
    for (initial, destination) in [(None, Some(&a)), (Some(&a), None), (Some(&a), Some(&b))] {
        let body: Value = test::call_and_read_body_json(
            &app,
            test::TestRequest::post()
                .uri("/api/v1/sessions")
                .set_json(json!({
                    "title": "Peer source",
                    "project_id": initial,
                    "workspace_path": workspace.path()
                }))
                .to_request(),
        )
        .await;
        let id = body["session"]["id"].as_str().expect("created Root");
        let root = load(&state, id).await;
        let child = create_child(&state, &root).await;
        assert_eq!(
            root.project_id_meta().as_deref(),
            initial.map(|p| p.as_str())
        );
        assert_eq!(child.project_id_meta(), root.project_id_meta());

        let question = exchange(&state, id, &child.id).await;
        let from = ActorSession::from_session(&root).unwrap();
        let to = ActorSession::from_session(&child).unwrap();
        let replay =
            || inbox.deliver_peer_message_with_intent(&question, &from, &to, None, QueueOnly);
        assert!(!replay().await.unwrap().pending);

        let response = test::call_service(
            &app,
            test::TestRequest::patch()
                .uri(&format!("/api/v1/sessions/{id}"))
                .insert_header((header::IF_MATCH, format!("\"{}\"", root.metadata_version)))
                .set_json(json!({"project_id": destination}))
                .to_request(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let moved = load(&state, id).await;
        let retained = load(&state, &child.id).await;
        assert_eq!(moved.created_at, root.created_at);
        assert_eq!(retained.created_at, child.created_at);
        assert_eq!(retained.project_id_meta(), child.project_id_meta());
        assert_eq!(
            moved.project_id_meta().as_deref(),
            destination.map(|p| p.as_str())
        );

        let targets = peers.list_peer_targets(id).await.unwrap();
        assert!(targets.targets.is_empty());
        assert_denied(peers.list_peer_targets(&child.id).await);
        assert_denied(
            peers
                .send_peer_with_intent(id, &child.id, "again", "Question", QueueOnly)
                .await,
        );
        assert_denied(
            peers
                .reply_peer_with_intent(
                    &child.id,
                    question.id.as_str(),
                    "again",
                    "Answer",
                    QueueOnly,
                )
                .await,
        );
        // Exact retry at the storage boundary must recheck both frozen observations.
        assert!(matches!(
            replay().await,
            Err(bamboo_domain::SessionInboxError::Storage(_))
        ));
        for target in [id, child.id.as_str()] {
            assert_eq!(inbox.inspect(target).await.unwrap().pending, 0);
        }

        // Compare generic admission of a legacy, unthreaded envelope.
        let legacy = SessionMessageEnvelope {
            source: SessionMessageSource::Session {
                session_id: id.into(),
            },
            kind: SessionMessageKind::PeerMessage,
            ..SessionMessageEnvelope::user_input(&child.id, "Legacy instruction")
        };
        let admission = peers.admit(legacy).await;
        if initial.is_none() || destination.is_none() {
            admission.unwrap();
            assert_eq!(inbox.inspect(&child.id).await.unwrap().pending, 1);
        } else {
            assert_denied(admission);
            assert_eq!(inbox.inspect(&child.id).await.unwrap().pending, 0);
        }
    }
}
