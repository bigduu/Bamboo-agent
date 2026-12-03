use super::*;
use actix_web::{http::StatusCode, test, App};
use bamboo_domain::{RootChatModePrecondition, Session};
use bamboo_engine::execution::{reserve_session_execution, SessionExecutionReserveOutcome};
use serde_json::{json, Value};
use std::time::Duration;

fn expectation(root: &Session) -> RootChatModePrecondition {
    RootChatModePrecondition {
        birth_token: root.root_mode_birth_token(),
        epoch: root.root_mode_transition_epoch,
        tool_authority_revision: root.root_tool_authority_revision,
    }
}

fn chat_request(root: &Session, mode: &RootChatModePrecondition) -> test::TestRequest {
    test::TestRequest::post()
        .uri("/api/v1/chat")
        .peer_addr("127.0.0.1:5700".parse().unwrap())
        .set_json(json!({
            "session_id": root.id, "message": "Mode checked input", "model": root.model,
            "expected_root_mode": mode,
        }))
}

fn select_ultra(id: &str, mode: &RootChatModePrecondition) -> test::TestRequest {
    test::TestRequest::post()
        .uri(&format!(
            "/api/v1/sessions/{id}/root-mode-operations/{}:{}",
            mode.epoch,
            uuid::Uuid::new_v4()
        ))
        .set_json(json!({
            "birth_token": mode.birth_token, "expected_epoch": mode.epoch, "enabled": true,
        }))
}

async fn assert_no_input(state: &AppState, id: &str, previous_run: Option<&str>) {
    let backlog = state.session_inbox.inspect(id).await.unwrap();
    assert_eq!(backlog.generation, 0);
    assert_eq!(backlog.pending + backlog.claimed, 0);
    let root = state.storage.load_session(id).await.unwrap().unwrap();
    assert!(root
        .messages
        .iter()
        .all(|message| message.role != bamboo_domain::Role::User));
    let runners = state.agent_runners.read().await;
    assert_eq!(
        runners.get(id).map(|runner| runner.run_id.as_str()),
        previous_run
    );
}

#[actix_web::test]
async fn root_chat_mode_changes_after_preparation_return_conflict_across_hosts() {
    for id in [
        "mode-guarded-chat",
        "mode-guarded-reference",
        "mode-guarded-actor",
    ] {
        let home = tempfile::tempdir().unwrap();
        let first = web::Data::new(AppState::new(home.path().into()).await.unwrap());
        let mut root = Session::new(id, "test-model");
        root.set_workspace_path_meta(home.path().canonicalize().unwrap().to_string_lossy());
        first.storage.save_session(&root).await.unwrap();
        let root = first.storage.load_session(id).await.unwrap().unwrap();
        if id == "mode-guarded-actor" {
            let sender = first.get_session_event_sender(id).await;
            let SessionExecutionReserveOutcome::Reserved(mut owner) = reserve_session_execution(
                &first.agent,
                &first.agent_runners,
                &first.session_event_senders,
                id,
                &sender,
            )
            .await
            else {
                panic!("idle Root reservation");
            };
            owner.bind_root_actor(&first.agent, &root).await.unwrap();
            owner.abandon().await;
            assert!(first
                .session_store
                .root_actor_input_required(&root)
                .await
                .unwrap());
        }
        // Both Hosts open this existing Root before racing the two writers.
        let second = web::Data::new(AppState::new(home.path().into()).await.unwrap());
        let mode = expectation(&root);
        let second_root = second.storage.load_session(id).await.unwrap().unwrap();
        assert_eq!(expectation(&second_root), mode);
        let previous_run = first
            .agent_runners
            .read()
            .await
            .get(id)
            .map(|runner| runner.run_id.clone());
        let app = test::init_service(
            App::new()
                .app_data(first.clone())
                .configure(crate::routes::configure_routes),
        )
        .await;
        let other_app = test::init_service(
            App::new()
                .app_data(second.clone())
                .configure(crate::routes::configure_routes),
        )
        .await;
        let barrier = install_workflow_commit_test_barrier(id);
        let mut body = json!({
            "session_id": id, "message": "A message composed in Standard", "model": root.model,
            "expected_root_mode": &mode,
        });
        if id == "mode-guarded-reference" {
            body["message_id"] = json!("mode-guarded-input");
        }
        let chat = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/api/v1/chat")
                .peer_addr("127.0.0.1:5700".parse().unwrap())
                .set_json(&body)
                .to_request(),
        );
        tokio::pin!(chat);
        let response = tokio::time::timeout(Duration::from_secs(15), async {
            tokio::select! {
                permit = barrier.reached.acquire() => permit.unwrap().forget(),
                early = &mut chat => {
                    let status = early.status();
                    let body: Value = test::read_body_json(early).await;
                    panic!("{id}: unexpected response before preparation barrier {status}: {body}");
                }
            }
            let changed =
                test::call_service(&other_app, select_ultra(id, &mode).to_request()).await;
            let status = changed.status();
            let changed: Value = test::read_body_json(changed).await;
            assert_eq!(status, StatusCode::OK, "{id}: {changed}");
            barrier.resume.add_permits(1);
            chat.await
        })
        .await
        .expect("the competing Host can select a mode while the chat is being prepared");
        let status = response.status();
        let body: Value = test::read_body_json(response).await;
        assert_eq!(status, StatusCode::CONFLICT, "{id}: {body}");
        assert_eq!(body["error"]["code"], "root_chat_mode_conflict");
        assert_eq!(body["session_id"], id);
        assert_no_input(&first, id, previous_run.as_deref()).await;
        let current = second.storage.load_session(id).await.unwrap().unwrap();
        assert!(current.root_orchestration_only_enabled());
        assert_eq!(current.root_mode_transition_epoch, 1);
    }
}

#[actix_web::test]
async fn root_chat_mode_reopened_host_rejects_old_birth_and_accepts_the_current_mode() {
    let home = tempfile::tempdir().unwrap();
    let old_host = AppState::new(home.path().into()).await.unwrap();
    let root = Session::new("mode-guarded-recreation", "test-model");
    old_host.storage.save_session(&root).await.unwrap();
    old_host.storage.delete_session(&root.id).await.unwrap();
    let replacement = old_host
        .storage
        .recreate_root_session(&root.id, "test-model")
        .await
        .unwrap();
    assert_ne!(
        root.root_mode_birth_token(),
        replacement.root_mode_birth_token()
    );
    assert_eq!(
        root.root_mode_transition_epoch,
        replacement.root_mode_transition_epoch
    );
    assert_eq!(
        root.root_tool_authority_revision,
        replacement.root_tool_authority_revision
    );
    drop(old_host);

    let state = web::Data::new(AppState::new(home.path().into()).await.unwrap());
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(crate::routes::configure_routes),
    )
    .await;
    let rejected =
        test::call_service(&app, chat_request(&root, &expectation(&root)).to_request()).await;
    assert_eq!(rejected.status(), StatusCode::CONFLICT);
    let rejected: Value = test::read_body_json(rejected).await;
    assert_eq!(rejected["error"]["code"], "root_chat_mode_conflict");
    assert_no_input(&state, &root.id, None).await;

    let detail = test::call_service(
        &app,
        test::TestRequest::get()
            .uri(&format!("/api/v1/sessions/{}", root.id))
            .to_request(),
    )
    .await;
    assert_eq!(detail.status(), StatusCode::OK);
    let detail: Value = test::read_body_json(detail).await;
    let detail = &detail["session"];
    let observed: RootChatModePrecondition = serde_json::from_value(json!({
        "birth_token": detail["root_mode_birth_token"],
        "epoch": detail["root_mode_transition_epoch"],
        "tool_authority_revision": detail["root_tool_authority_revision"],
    }))
    .unwrap();
    assert_eq!(observed, expectation(&replacement));
    let accepted =
        test::call_service(&app, chat_request(&replacement, &observed).to_request()).await;
    let status = accepted.status();
    let accepted: Value = test::read_body_json(accepted).await;
    assert_eq!(status, StatusCode::CREATED, "{accepted}");
    assert_eq!(accepted["ingress_seq"], 1);
    assert!(accepted["message_id"].is_string());
    assert_eq!(
        state.session_inbox.inspect(&root.id).await.unwrap().pending,
        1
    );
}

#[actix_web::test]
async fn root_chat_mode_referenced_input_preserves_the_publication_boundary() {
    for id in ["mode-guarded-deletion", "mode-guarded-receipt"] {
        let home = tempfile::tempdir().unwrap();
        let first = web::Data::new(AppState::new(home.path().into()).await.unwrap());
        let root = Session::new(id, "test-model");
        first.storage.save_session(&root).await.unwrap();
        let second = web::Data::new(AppState::new(home.path().into()).await.unwrap());
        let mode = expectation(&root);
        let app = test::init_service(
            App::new()
                .app_data(first.clone())
                .configure(crate::routes::configure_routes),
        )
        .await;
        let other_app = test::init_service(
            App::new()
                .app_data(second.clone())
                .configure(crate::routes::configure_routes),
        )
        .await;
        let deleted = id == "mode-guarded-deletion";
        let barrier = if deleted {
            install_workflow_commit_test_barrier(id)
        } else {
            ingress::install_native_post_save(id)
        };
        let body = json!({
            "session_id": id, "message_id": "known-input", "message": "Mode checked input",
            "model": root.model, "expected_root_mode": &mode,
        });
        let chat = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/api/v1/chat")
                .peer_addr("127.0.0.1:5700".parse().unwrap())
                .set_json(&body)
                .to_request(),
        );
        tokio::pin!(chat);
        let response = tokio::time::timeout(Duration::from_secs(15), async {
            tokio::select! {
                permit = barrier.reached.acquire() => permit.unwrap().forget(),
                early = &mut chat => {
                    let status = early.status();
                    let body: Value = test::read_body_json(early).await;
                    panic!("{id}: unexpected response before barrier {status}: {body}");
                }
            }
            if deleted {
                second.storage.delete_session(id).await.unwrap();
            } else {
                let backlog = second.session_inbox.inspect(id).await.unwrap();
                assert_eq!((backlog.generation, backlog.pending), (1, 1));
                let changed =
                    test::call_service(&other_app, select_ultra(id, &mode).to_request()).await;
                let status = changed.status();
                let changed: Value = test::read_body_json(changed).await;
                assert_eq!(status, StatusCode::OK, "{changed}");
            }
            barrier.resume.add_permits(1);
            chat.await
        })
        .await
        .expect("the second Host can change canonical state while referenced chat waits");
        let status = response.status();
        let body: Value = test::read_body_json(response).await;
        if deleted {
            assert_eq!(status, StatusCode::CONFLICT, "{body}");
            assert_eq!(body["error"]["code"], "root_chat_mode_conflict");
            assert!(second.storage.load_session(id).await.unwrap().is_none());
            second
                .storage
                .recreate_root_session(id, "test-model")
                .await
                .unwrap();
            assert_no_input(&second, id, None).await;
        } else {
            assert_eq!(status, StatusCode::CREATED, "{body}");
            assert_eq!(body["message_id"], "known-input");
            assert_eq!(body["ingress_seq"], 1);
            let backlog = second.session_inbox.inspect(id).await.unwrap();
            assert_eq!((backlog.generation, backlog.pending), (1, 1));
            let current = second.storage.load_session(id).await.unwrap().unwrap();
            assert!(current.root_orchestration_only_enabled());
        }
    }
}
